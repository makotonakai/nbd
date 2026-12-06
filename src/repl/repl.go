
package repl

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

const ChunkSize = 1 << 12 // 4096 bytes

const ApplyTimeout = 10 * time.Second

// ------------------------------------------------------------
// Replicated commands
// ------------------------------------------------------------

type Command struct {
	Operation string   `json:"operation"`
	Start     int      `json:"start,omitempty"`
	End       int      `json:"end,omitempty"`
	Data      []byte   `json:"data,omitempty"`
	Values    []string `json:"values,omitempty"`
	Value     string   `json:"value,omitempty"`
}

const (
	OpBlocksSetSlice = "blocks_set_slice"

	OpVolumesSetSlice = "volumes_set_slice"
	OpVolumesAppend   = "volumes_append"
	OpVolumesDelete   = "volumes_delete"
)

// ------------------------------------------------------------
// Snapshot
// ------------------------------------------------------------

type snapshotData struct {
	Blocks  []byte   `json:"blocks"`
	Volumes []string `json:"volumes"`
}

// ------------------------------------------------------------
// NBDDState: the single HashiCorp Raft FSM
// ------------------------------------------------------------

type NBDDState struct {
	mu sync.RWMutex

	blocks  []byte
	volumes []string

	raft        *raft.Raft
	forwardPort string
}

func NewNBDDState(
	initialBlocks []byte,
	initialVolumes []string,
) *NBDDState {
	return &NBDDState{
		blocks:  append([]byte(nil), initialBlocks...),
		volumes: append([]string(nil), initialVolumes...),
	}
}

// AttachRaft attaches the Raft instance after raft.NewRaft().
// forwardPort is the port every node serves ForwardHandler on.
func (s *NBDDState) AttachRaft(r *raft.Raft, forwardPort string) {
	s.raft = r
	s.forwardPort = forwardPort
}

// Apply implements raft.FSM.
func (s *NBDDState) Apply(log *raft.Log) interface{} {
	var cmd Command

	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		return fmt.Errorf("decode command: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	switch cmd.Operation {

	case OpBlocksSetSlice:
		if cmd.Start < 0 || cmd.Start > len(s.blocks) {
			return errors.New("invalid block start index")
		}

		if len(cmd.Data) > len(s.blocks)-cmd.Start {
			return errors.New("block slice exceeds bounds")
		}

		end := cmd.Start + len(cmd.Data)
		copy(s.blocks[cmd.Start:end], cmd.Data)

	case OpVolumesSetSlice:
		if cmd.Start < 0 ||
			cmd.End < cmd.Start ||
			cmd.End > len(s.volumes) {
			return errors.New("invalid volume slice")
		}

		// Python-like slice replacement, including insertion
		// and deletion when replacement length differs.
		newVolumes := make(
			[]string,
			0,
			len(s.volumes)-(cmd.End-cmd.Start)+len(cmd.Values),
		)

		newVolumes = append(newVolumes, s.volumes[:cmd.Start]...)
		newVolumes = append(newVolumes, cmd.Values...)
		newVolumes = append(newVolumes, s.volumes[cmd.End:]...)

		s.volumes = newVolumes

	case OpVolumesAppend:
		s.volumes = append(s.volumes, cmd.Value)

	case OpVolumesDelete:
		if cmd.Start < 0 || cmd.Start >= len(s.volumes) {
			return errors.New("volume index out of range")
		}

		s.volumes = append(
			s.volumes[:cmd.Start],
			s.volumes[cmd.Start+1:]...,
		)

	default:
		return fmt.Errorf("unknown operation: %s", cmd.Operation)
	}

	return nil
}

// ------------------------------------------------------------
// Raft command submission
// ------------------------------------------------------------

func (s *NBDDState) submit(cmd Command) error {
	payload, err := json.Marshal(cmd)
	if err != nil {
		return fmt.Errorf("encode command: %w", err)
	}

	// Standalone mode: no Raft cluster configured.
	if s.raft == nil {
		if err, ok := s.Apply(&raft.Log{Data: payload}).(error); ok {
			return err
		}
		return nil
	}

	return s.apply([][]byte{payload})
}

// apply commits payloads through the leader, in order.
// An empty batch acts as a barrier for everything submitted before it.
func (s *NBDDState) apply(payloads [][]byte) error {
	if s.raft.State() == raft.Leader {
		_, err := s.applyLocal(payloads)
		return err
	}

	// Followers forward to the leader, then wait until they have applied
	// the write themselves, so a read on this node sees it.
	index, err := s.forward(payloads)
	if err != nil {
		return err
	}

	return s.waitApplied(index)
}

// applyLocal submits every payload before waiting on any of them, and
// returns the log index the caller must reach to observe the result.
func (s *NBDDState) applyLocal(payloads [][]byte) (uint64, error) {
	if len(payloads) == 0 {
		if err := s.raft.Barrier(ApplyTimeout).Error(); err != nil {
			return 0, err
		}
		return s.raft.AppliedIndex(), nil
	}

	futures := make([]raft.ApplyFuture, 0, len(payloads))

	for _, payload := range payloads {
		futures = append(futures, s.raft.Apply(payload, ApplyTimeout))
	}

	var firstErr error
	var lastIndex uint64

	for _, future := range futures {
		if err := future.Error(); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}

		lastIndex = future.Index()

		if response := future.Response(); response != nil {
			if err, ok := response.(error); ok && firstErr == nil {
				firstErr = err
			}
		}
	}

	return lastIndex, firstErr
}

// ------------------------------------------------------------
// Forwarding writes from followers to the leader
// ------------------------------------------------------------

type forwardRequest struct {
	Payloads [][]byte `json:"payloads"`
}

type forwardResponse struct {
	Index uint64 `json:"index"`
	Error string `json:"error,omitempty"`
}

var forwardClient = &http.Client{Timeout: 2 * ApplyTimeout}

func (s *NBDDState) forward(payloads [][]byte) (uint64, error) {
	leader, _ := s.raft.LeaderWithID()
	if leader == "" {
		return 0, errors.New("no leader elected")
	}

	host, _, err := net.SplitHostPort(string(leader))
	if err != nil {
		return 0, err
	}

	body, err := json.Marshal(forwardRequest{Payloads: payloads})
	if err != nil {
		return 0, err
	}

	url := "http://" + net.JoinHostPort(host, s.forwardPort) + "/apply"

	resp, err := forwardClient.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("forward to leader: %w", err)
	}
	defer resp.Body.Close()

	var result forwardResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return 0, fmt.Errorf("decode leader response: %w", err)
	}

	if result.Error != "" {
		return 0, errors.New(result.Error)
	}

	return result.Index, nil
}

func (s *NBDDState) waitApplied(index uint64) error {
	deadline := time.Now().Add(ApplyTimeout)

	for s.raft.AppliedIndex() < index {
		if time.Now().After(deadline) {
			return errors.New("timed out waiting for local apply")
		}
		time.Sleep(5 * time.Millisecond)
	}

	return nil
}

// ForwardHandler serves writes forwarded by followers. Only the leader
// can commit them; on any other node raft returns ErrNotLeader.
func (s *NBDDState) ForwardHandler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /apply", func(w http.ResponseWriter, r *http.Request) {
		var req forwardRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		var result forwardResponse

		index, err := s.applyLocal(req.Payloads)
		if err != nil {
			result.Error = err.Error()
		}
		result.Index = index

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(result)
	})

	return mux
}

// ------------------------------------------------------------
// Read operations
// ------------------------------------------------------------

func (s *NBDDState) BlocksLen() int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return len(s.blocks)
}

func (s *NBDDState) ReadBlocks(start, end int) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if start < 0 || end < start || end > len(s.blocks) {
		return nil, errors.New("invalid block range")
	}

	return append([]byte(nil), s.blocks[start:end]...), nil
}

func (s *NBDDState) VolumeLen() int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return len(s.volumes)
}

func (s *NBDDState) ReadVolumes() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return append([]string(nil), s.volumes...)
}

func (s *NBDDState) ReadVolume(index int) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if index < 0 || index >= len(s.volumes) {
		return "", errors.New("volume index out of range")
	}

	return s.volumes[index], nil
}

// ------------------------------------------------------------
// Snapshot and Restore
// ------------------------------------------------------------

func (s *NBDDState) Snapshot() (raft.FSMSnapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	data := snapshotData{
		Blocks:  append([]byte(nil), s.blocks...),
		Volumes: append([]string(nil), s.volumes...),
	}

	return &stateSnapshot{data: data}, nil
}

func (s *NBDDState) Restore(reader io.ReadCloser) error {
	var data snapshotData

	if err := json.NewDecoder(reader).Decode(&data); err != nil {
		return fmt.Errorf("restore snapshot: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.blocks = append([]byte(nil), data.Blocks...)
	s.volumes = append([]string(nil), data.Volumes...)

	return nil
}

type stateSnapshot struct {
	data snapshotData
}

func (s *stateSnapshot) Persist(sink raft.SnapshotSink) error {
	var buf bytes.Buffer

	if err := json.NewEncoder(&buf).Encode(s.data); err != nil {
		_ = sink.Cancel()
		return err
	}

	if _, err := sink.Write(buf.Bytes()); err != nil {
		_ = sink.Cancel()
		return err
	}

	if err := sink.Close(); err != nil {
		_ = sink.Cancel()
		return err
	}

	return nil
}

func (s *stateSnapshot) Release() {}

// ------------------------------------------------------------
// ReplBlocks
// ------------------------------------------------------------

type ReplBlocks struct {
	state *NBDDState
}

func NewReplBlocks(state *NBDDState) *ReplBlocks {
	return &ReplBlocks{state: state}
}

func (b *ReplBlocks) Len() int {
	return b.state.BlocksLen()
}

func (b *ReplBlocks) Read(start, end int) ([]byte, error) {
	return b.state.ReadBlocks(start, end)
}

// ReadAt, WriteAt and Sync let ReplBlocks stand in for an *os.File device.

func (b *ReplBlocks) ReadAt(p []byte, off int64) (int, error) {
	data, err := b.Read(int(off), int(off)+len(p))
	if err != nil {
		return 0, err
	}
	return copy(p, data), nil
}

func (b *ReplBlocks) WriteAt(p []byte, off int64) (int, error) {
	if err := b.SetSlice(int(off), int(off)+len(p), p); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Sync waits until every previously submitted command has been applied.
func (b *ReplBlocks) Sync() error {
	if b.state.raft == nil {
		return nil
	}
	return b.state.apply(nil)
}

// SetSlice replaces blocks[start:end] with data.
//
// The replacement must have exactly the same length.
// Commands are submitted before their completion is awaited.
func (b *ReplBlocks) SetSlice(
	start, end int,
	data []byte,
) error {
	if start < 0 || end < start || end > b.Len() {
		return errors.New("invalid block slice")
	}

	if len(data) != end-start {
		return fmt.Errorf(
			"expected %d bytes, got %d",
			end-start,
			len(data),
		)
	}

	if start == end {
		return nil
	}

	if b.state.raft == nil {
		return b.state.submit(Command{
			Operation: OpBlocksSetSlice,
			Start:     start,
			Data:      append([]byte(nil), data...),
		})
	}

	// Prepare all commands first.
	var payloads [][]byte

	for offset := start; offset < end; offset += ChunkSize {
		chunkEnd := min(offset+ChunkSize, end)

		cmd := Command{
			Operation: OpBlocksSetSlice,
			Start:     offset,
			Data: append(
				[]byte(nil),
				data[offset-start:chunkEnd-start]...,
			),
		}

		payload, err := json.Marshal(cmd)
		if err != nil {
			return err
		}

		payloads = append(payloads, payload)
	}

	return b.state.apply(payloads)
}

// ------------------------------------------------------------
// ReplList
// ------------------------------------------------------------

type ReplList struct {
	state *NBDDState
}

func NewReplList(state *NBDDState) *ReplList {
	return &ReplList{state: state}
}

func (l *ReplList) Len() int {
	return l.state.VolumeLen()
}

func (l *ReplList) Get(index int) (string, error) {
	return l.state.ReadVolume(index)
}

func (l *ReplList) Values() []string {
	return l.state.ReadVolumes()
}

// SetSlice replaces volumes[start:end] with values.
//
// Unlike ReplBlocks, this supports changes in list length.
func (l *ReplList) SetSlice(
	start, end int,
	values []string,
) error {
	if start < 0 || end < start || end > l.Len() {
		return errors.New("invalid volume slice")
	}

	return l.state.submit(Command{
		Operation: OpVolumesSetSlice,
		Start:     start,
		End:       end,
		Values:    append([]string(nil), values...),
	})
}

func (l *ReplList) Append(value string) error {
	return l.state.submit(Command{
		Operation: OpVolumesAppend,
		Value:     value,
	})
}

func (l *ReplList) Delete(index int) error {
	return l.state.submit(Command{
		Operation: OpVolumesDelete,
		Start:     index,
	})
}

var _ raft.FSM = (*NBDDState)(nil)
var _ raft.FSMSnapshot = (*stateSnapshot)(nil)
