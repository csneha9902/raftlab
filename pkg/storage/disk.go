package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"

	"github.com/csneha9902/raftlab/pkg/raft"
)

const (
	stateFileName = "raft_state.bin"
	tempFileName  = "raft_state.bin.tmp"
	stateMagic    = "RFT1"
	formatVersion = uint8(1)
	headerSize    = 4 + 1 + 4 + 4 // magic + version + crc32 + payloadLen
)

var (
	ErrCorruptState   = errors.New("storage: corrupted state file")
	ErrSimulatedCrash = errors.New("storage: simulated crash point")
)

// CrashPoint identifies deterministic crash injection points in the write path.
type CrashPoint int

const (
	CrashNone CrashPoint = iota
	CrashBeforeWrite
	CrashPartialWrite
	CrashAfterWriteBeforeSync
	CrashAfterSyncBeforeRename
	CrashAfterRenameBeforeDirSync
)

// DiskStorage persists Raft's non-volatile state using atomic temp-write + fsync + rename.
type DiskStorage struct {
	mu         sync.Mutex
	dir        string
	crashPoint CrashPoint
}

// NewDiskStorage creates a DiskStorage backed by dir (creating dir if needed).
func NewDiskStorage(dir string) (*DiskStorage, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create storage dir: %w", err)
	}
	return &DiskStorage{dir: dir}, nil
}

// SetCrashPoint configures a one-shot simulated crash hook for testing recovery.
func (s *DiskStorage) SetCrashPoint(cp CrashPoint) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.crashPoint = cp
}

// Save atomically persists state to disk before returning.
func (s *DiskStorage) Save(state raft.PersistedState) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	payload := encodeState(state)
	checksum := crc32.ChecksumIEEE(payload)

	buf := make([]byte, headerSize+len(payload))
	copy(buf[0:4], stateMagic)
	buf[4] = formatVersion
	binary.BigEndian.PutUint32(buf[5:9], checksum)
	binary.BigEndian.PutUint32(buf[9:13], uint32(len(payload)))
	copy(buf[headerSize:], payload)

	tmpPath := filepath.Join(s.dir, tempFileName)
	finalPath := filepath.Join(s.dir, stateFileName)

	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("open temp state: %w", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = f.Close()
		}
	}()

	if s.consumeCrashLocked(CrashBeforeWrite) {
		return ErrSimulatedCrash
	}

	if s.consumeCrashLocked(CrashPartialWrite) {
		half := len(buf) / 2
		if half == 0 {
			half = 1
		}
		_, _ = f.Write(buf[:half])
		return ErrSimulatedCrash
	}

	if err := writeAll(f, buf); err != nil {
		return fmt.Errorf("write temp state: %w", err)
	}

	if s.consumeCrashLocked(CrashAfterWriteBeforeSync) {
		return ErrSimulatedCrash
	}

	if err := syncFile(f); err != nil {
		return fmt.Errorf("sync temp state: %w", err)
	}

	if err := f.Close(); err != nil {
		closed = true
		return fmt.Errorf("close temp state: %w", err)
	}
	closed = true

	if s.consumeCrashLocked(CrashAfterSyncBeforeRename) {
		return ErrSimulatedCrash
	}

	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("rename state file: %w", err)
	}

	if s.consumeCrashLocked(CrashAfterRenameBeforeDirSync) {
		return ErrSimulatedCrash
	}

	if err := syncDir(s.dir); err != nil {
		return fmt.Errorf("sync dir: %w", err)
	}
	return nil
}

// Load recovers the latest durably persisted state, or returns clean initial state if absent.
func (s *DiskStorage) Load() (raft.PersistedState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Remove any orphaned temp file from an interrupted write.
	tmpPath := filepath.Join(s.dir, tempFileName)
	_ = os.Remove(tmpPath)

	finalPath := filepath.Join(s.dir, stateFileName)
	data, err := os.ReadFile(finalPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return raft.PersistedState{
				Log: []raft.LogEntry{{Index: 0, Term: 0}},
			}, nil
		}
		return raft.PersistedState{}, fmt.Errorf("read state file: %w", err)
	}

	return decodeAndVerifyState(data)
}

func (s *DiskStorage) consumeCrashLocked(target CrashPoint) bool {
	if s.crashPoint == target {
		s.crashPoint = CrashNone
		return true
	}
	return false
}

func writeAll(f *os.File, b []byte) error {
	for len(b) > 0 {
		n, err := f.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

func encodeState(state raft.PersistedState) []byte {
	votedBytes := []byte(state.VotedFor)
	size := 8 + 4 + len(votedBytes) + 4
	for _, e := range state.Log {
		size += 8 + 8 + 4 + len(e.Command)
	}

	out := make([]byte, size)
	off := 0
	binary.BigEndian.PutUint64(out[off:], state.CurrentTerm)
	off += 8
	binary.BigEndian.PutUint32(out[off:], uint32(len(votedBytes)))
	off += 4
	copy(out[off:], votedBytes)
	off += len(votedBytes)
	binary.BigEndian.PutUint32(out[off:], uint32(len(state.Log)))
	off += 4

	for _, e := range state.Log {
		binary.BigEndian.PutUint64(out[off:], e.Index)
		off += 8
		binary.BigEndian.PutUint64(out[off:], e.Term)
		off += 8
		binary.BigEndian.PutUint32(out[off:], uint32(len(e.Command)))
		off += 4
		copy(out[off:], e.Command)
		off += len(e.Command)
	}
	return out
}

func decodeAndVerifyState(data []byte) (raft.PersistedState, error) {
	if len(data) < headerSize {
		return raft.PersistedState{}, fmt.Errorf("%w: truncated header", ErrCorruptState)
	}
	if string(data[0:4]) != stateMagic {
		return raft.PersistedState{}, fmt.Errorf("%w: invalid magic", ErrCorruptState)
	}
	if data[4] != formatVersion {
		return raft.PersistedState{}, fmt.Errorf("%w: unsupported version %d", ErrCorruptState, data[4])
	}
	expectedCRC := binary.BigEndian.Uint32(data[5:9])
	payloadLen := binary.BigEndian.Uint32(data[9:13])
	if uint64(len(data)) != uint64(headerSize)+uint64(payloadLen) {
		return raft.PersistedState{}, fmt.Errorf("%w: length mismatch", ErrCorruptState)
	}
	payload := data[headerSize:]
	if crc32.ChecksumIEEE(payload) != expectedCRC {
		return raft.PersistedState{}, fmt.Errorf("%w: checksum mismatch", ErrCorruptState)
	}

	off := 0
	if len(payload) < 16 {
		return raft.PersistedState{}, fmt.Errorf("%w: truncated payload", ErrCorruptState)
	}
	term := binary.BigEndian.Uint64(payload[off:])
	off += 8
	votedLen := int(binary.BigEndian.Uint32(payload[off:]))
	off += 4
	if off+votedLen+4 > len(payload) {
		return raft.PersistedState{}, fmt.Errorf("%w: invalid votedFor length", ErrCorruptState)
	}
	votedFor := string(payload[off : off+votedLen])
	off += votedLen
	logCount := int(binary.BigEndian.Uint32(payload[off:]))
	off += 4

	entries := make([]raft.LogEntry, logCount)
	for i := 0; i < logCount; i++ {
		if off+20 > len(payload) {
			return raft.PersistedState{}, fmt.Errorf("%w: truncated log header", ErrCorruptState)
		}
		idx := binary.BigEndian.Uint64(payload[off:])
		off += 8
		eTerm := binary.BigEndian.Uint64(payload[off:])
		off += 8
		cmdLen := int(binary.BigEndian.Uint32(payload[off:]))
		off += 4
		if off+cmdLen > len(payload) {
			return raft.PersistedState{}, fmt.Errorf("%w: truncated command bytes", ErrCorruptState)
		}
		var cmd []byte
		if cmdLen > 0 {
			cmd = make([]byte, cmdLen)
			copy(cmd, payload[off:off+cmdLen])
		}
		off += cmdLen
		entries[i] = raft.LogEntry{
			Index:   idx,
			Term:    eTerm,
			Command: cmd,
		}
	}
	if off != len(payload) {
		return raft.PersistedState{}, fmt.Errorf("%w: trailing bytes", ErrCorruptState)
	}
	if len(entries) == 0 {
		entries = []raft.LogEntry{{Index: 0, Term: 0}}
	}

	return raft.PersistedState{
		CurrentTerm: term,
		VotedFor:    votedFor,
		Log:         entries,
	}, nil
}
