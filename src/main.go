package main

import (
    "bytes"
    "errors"
    "fmt"
    "io"
    "log"
    "net"
    "net/http"
    "os"
    "strings"
    "time"

    "github.com/hashicorp/raft"
    "github.com/makotonakai/nbd/constants"
    "github.com/makotonakai/nbd/nbdinterpreter"
    "github.com/makotonakai/nbd/repl"
)

const RaftPort = "2001"

// ForwardPort serves writes that followers forward to the leader.
const ForwardPort = "2002"

// BlockDevice is satisfied by both *os.File and *repl.ReplBlocks.
type BlockDevice interface {
    io.ReaderAt
    io.WriterAt
    Sync() error
}

func HandleConnection(cxn net.Conn, device BlockDevice) {
    defer cxn.Close()

    ni, err := nbdinterpreter.NewNBDInterpreter(cxn)
    if err != nil {
        fmt.Println("Handshake failed:", err)
        return
    }

    options, err := ni.GetClientOptions()
    if err != nil {
        fmt.Println("Option negotiation failed:", err)
        return
    }

    for _, opt := range options {
        fmt.Printf("Ignored client option: %x\n", opt.Kind)
    }

    if err := ni.SendExportResponse(); err != nil {
        fmt.Println("Export response failed:", err)
        return
    }

    fmt.Println("Entering transmission phase")

    for {
        req, err := ni.GetTransmissionRequest()
        if err != nil {
            if err != io.EOF {
                fmt.Println("Request failed:", err)
            }
            return
        }

        start := int(req.Offset)
        end := start + int(req.Length)

        switch {
        case bytes.Equal(req.Kind, constants.RequestKindRead):
            fmt.Printf("Reading bytes %d - %d\n", start, end)

            data := make([]byte, req.Length)
            if _, err := device.ReadAt(data, int64(req.Offset)); err != nil {
                fmt.Println("Read failed:", err)
                if err := ni.SendTransmissionError(
                    req.Handle, constants.ErrorIO,
                ); err != nil {
                    fmt.Println("Error response failed:", err)
                    return
                }
                continue
            }

            if err := ni.SendTransmissionResponse(
                req.Handle, data,
            ); err != nil {
                fmt.Println("Read response failed:", err)
                return
            }

        case bytes.Equal(req.Kind, constants.RequestKindWrite):
            fmt.Printf("Writing bytes %d - %d\n", start, end)

            if _, err := device.WriteAt(req.Data, int64(req.Offset)); err != nil {
                fmt.Println("Write failed:", err)
                if err := ni.SendTransmissionError(
                    req.Handle, constants.ErrorIO,
                ); err != nil {
                    fmt.Println("Error response failed:", err)
                    return
                }
                continue
            }

            if err := ni.SendTransmissionResponse(
                req.Handle, nil,
            ); err != nil {
                fmt.Println("Write response failed:", err)
                return
            }

        case bytes.Equal(req.Kind, constants.RequestKindFlush):
            fmt.Println("Flushing device")

            if err := device.Sync(); err != nil {
                fmt.Println("Flush failed:", err)
                if err := ni.SendTransmissionError(
                    req.Handle, constants.ErrorIO,
                ); err != nil {
                    fmt.Println("Error response failed:", err)
                    return
                }
                continue
            }

            if err := ni.SendTransmissionResponse(
                req.Handle, nil,
            ); err != nil {
                fmt.Println("Flush response failed:", err)
                return
            }
            
        case bytes.Equal(req.Kind, constants.RequestKindClose):
            return

        default:
            fmt.Printf("Unknown request type: %x\n", req.Kind)
            return
        }
    }
}

// NewRaft is the Go counterpart of PySyncObj's
// SyncObj(self_address, peer_addresses, consumers=[...]).
func NewRaft(fsm raft.FSM, self string, peers []string) (*raft.Raft, error) {
    config := raft.DefaultConfig()
    config.LocalID = raft.ServerID(self)

    advertise, err := net.ResolveTCPAddr("tcp", self)
    if err != nil {
        return nil, err
    }

    transport, err := raft.NewTCPTransport(
        "0.0.0.0:"+RaftPort, advertise, 3, 10*time.Second, os.Stderr,
    )
    if err != nil {
        return nil, err
    }

    // In-memory log and snapshots, like PySyncObj's defaults.
    store := raft.NewInmemStore()
    snapshots := raft.NewInmemSnapshotStore()

    r, err := raft.NewRaft(config, fsm, store, store, snapshots, transport)
    if err != nil {
        return nil, err
    }

    // Every node bootstraps with the same membership, which raft allows.
    servers := []raft.Server{{ID: config.LocalID, Address: raft.ServerAddress(self)}}
    for _, peer := range peers {
        servers = append(servers, raft.Server{
            ID:      raft.ServerID(peer),
            Address: raft.ServerAddress(peer),
        })
    }

    err = r.BootstrapCluster(raft.Configuration{Servers: servers}).Error()
    if err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
        return nil, err
    }

    return r, nil
}

func main() {
    // The log package writes to stderr by default, which compose shows.
    var peers []string
    if np, exist := os.LookupEnv("NBDD_PEERS"); exist {
        peers = strings.Split(np, ",")
    }

    listener, err := net.Listen("tcp", ":2000")
    if err != nil {
        log.Fatalln("Server start error:", err)
    }
    defer listener.Close()

    var device BlockDevice

    if peers != nil {
        state := repl.NewNBDDState(make([]byte, constants.DefaultDeviceSize), nil)

        self := net.JoinHostPort(os.Getenv("NBDD_HOSTNAME"), RaftPort)
        peerAddresses := make([]string, len(peers))
        for i, peer := range peers {
            peerAddresses[i] = net.JoinHostPort(peer, RaftPort)
        }

        r, err := NewRaft(state, self, peerAddresses)
        if err != nil {
            log.Fatalln("Raft start error:", err)
        }
        state.AttachRaft(r, ForwardPort)

        go func() {
            log.Fatalln("Forwarding server error:",
                http.ListenAndServe(":"+ForwardPort, state.ForwardHandler()))
        }()

        device = repl.NewReplBlocks(state)
    } else {
        // One fixed-size file-backed device.
        file, err := os.OpenFile(constants.DefaultDevicePath, os.O_RDWR|os.O_CREATE, 0644)
        if err != nil {
            log.Fatalln("Device open error:", err)
        }
        defer file.Close()

        // Grow or shrink the file to the advertised export size.
        if err := file.Truncate(constants.DefaultDeviceSize); err != nil {
            log.Fatalln("Device resize error:", err)
        }

        device = file
    }

    log.Printf("NBD server starting with peers %v...", peers)

    for {
        conn, err := listener.Accept()
        if err != nil {
            log.Println("Connection error:", err)
            continue
        }

        go func() {
            log.Printf("Connection accepted from client %s", conn.RemoteAddr())
            HandleConnection(conn, device)
            log.Printf("Connection closed by client %s", conn.RemoteAddr())
        }()
    }
}
