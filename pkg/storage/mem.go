package storage

import (
	"sync"

	"github.com/csneha9902/raftlab/pkg/raft"
)

// MemStorage is an in-memory raft.Storage implementation for fast fault-injection runs.
type MemStorage struct {
	mu    sync.Mutex
	state raft.PersistedState
}

// NewMemStorage initializes an empty MemStorage with the sentinel log entry at index 0.
func NewMemStorage() *MemStorage {
	return &MemStorage{
		state: raft.PersistedState{
			Log: []raft.LogEntry{{Index: 0, Term: 0}},
		},
	}
}

func (m *MemStorage) Save(state raft.PersistedState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = raft.PersistedState{
		CurrentTerm: state.CurrentTerm,
		VotedFor:    state.VotedFor,
		Log:         raft.CloneEntries(state.Log),
	}
	return nil
}

func (m *MemStorage) Load() (raft.PersistedState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return raft.PersistedState{
		CurrentTerm: m.state.CurrentTerm,
		VotedFor:    m.state.VotedFor,
		Log:         raft.CloneEntries(m.state.Log),
	}, nil
}
