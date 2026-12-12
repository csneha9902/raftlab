package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/csneha9902/raftlab/pkg/raft"
)

func TestDiskStorageSaveLoadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s, err := NewDiskStorage(dir)
	if err != nil {
		t.Fatalf("NewDiskStorage: %v", err)
	}

	// Empty load returns sentinel index 0.
	initState, err := s.Load()
	if err != nil {
		t.Fatalf("initial Load: %v", err)
	}
	if initState.CurrentTerm != 0 || initState.VotedFor != "" || len(initState.Log) != 1 || initState.Log[0].Index != 0 {
		t.Fatalf("unexpected initial state: %+v", initState)
	}

	want := raft.PersistedState{
		CurrentTerm: 7,
		VotedFor:    "node-2",
		Log: []raft.LogEntry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 2, Command: []byte("put a=1")},
			{Index: 2, Term: 7, Command: []byte("append a=2")},
		},
	}
	if err := s.Save(want); err != nil {
		t.Fatalf("Save: %v", err)
	}

	// Re-open storage from disk to ensure persistence across restart.
	s2, err := NewDiskStorage(dir)
	if err != nil {
		t.Fatalf("reopen NewDiskStorage: %v", err)
	}
	got, err := s2.Load()
	if err != nil {
		t.Fatalf("Load after reopen: %v", err)
	}
	if got.CurrentTerm != want.CurrentTerm || got.VotedFor != want.VotedFor || len(got.Log) != len(want.Log) {
		t.Fatalf("state mismatch: got=%+v want=%+v", got, want)
	}
	for i := range want.Log {
		if got.Log[i].Index != want.Log[i].Index || got.Log[i].Term != want.Log[i].Term || string(got.Log[i].Command) != string(want.Log[i].Command) {
			t.Fatalf("entry %d mismatch: got=%+v want=%+v", i, got.Log[i], want.Log[i])
		}
	}
}

func TestDiskStorageCrashPointsAtEveryWriteStep(t *testing.T) {
	crashPoints := []struct {
		name      string
		cp        CrashPoint
		expectNew bool
	}{
		{"CrashBeforeWrite", CrashBeforeWrite, false},
		{"CrashPartialWrite", CrashPartialWrite, false},
		{"CrashAfterWriteBeforeSync", CrashAfterWriteBeforeSync, false},
		{"CrashAfterSyncBeforeRename", CrashAfterSyncBeforeRename, false},
		{"CrashAfterRenameBeforeDirSync", CrashAfterRenameBeforeDirSync, true},
	}

	for _, tc := range crashPoints {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s, err := NewDiskStorage(dir)
			if err != nil {
				t.Fatalf("NewDiskStorage: %v", err)
			}

			prior := raft.PersistedState{
				CurrentTerm: 3,
				VotedFor:    "n1",
				Log: []raft.LogEntry{
					{Index: 0, Term: 0},
					{Index: 1, Term: 3, Command: []byte("prior")},
				},
			}
			if err := s.Save(prior); err != nil {
				t.Fatalf("Save prior: %v", err)
			}

			next := raft.PersistedState{
				CurrentTerm: 4,
				VotedFor:    "n2",
				Log: []raft.LogEntry{
					{Index: 0, Term: 0},
					{Index: 1, Term: 3, Command: []byte("prior")},
					{Index: 2, Term: 4, Command: []byte("next")},
				},
			}

			s.SetCrashPoint(tc.cp)
			err = s.Save(next)
			if !errors.Is(err, ErrSimulatedCrash) {
				t.Fatalf("expected ErrSimulatedCrash, got %v", err)
			}

			// Simulate node restart recovering from disk.
			restarted, err := NewDiskStorage(dir)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			got, err := restarted.Load()
			if err != nil {
				t.Fatalf("Load after crash %s: %v", tc.name, err)
			}

			expected := prior
			if tc.expectNew {
				expected = next
			}
			if got.CurrentTerm != expected.CurrentTerm || got.VotedFor != expected.VotedFor || len(got.Log) != len(expected.Log) {
				t.Fatalf("after %s: got=%+v want=%+v", tc.name, got, expected)
			}

			// Verify temp file was cleaned up on Load.
			if _, statErr := os.Stat(filepath.Join(dir, tempFileName)); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("expected temp file removed after Load, statErr=%v", statErr)
			}
		})
	}
}

func TestDiskStorageDetectsCorruption(t *testing.T) {
	dir := t.TempDir()
	s, err := NewDiskStorage(dir)
	if err != nil {
		t.Fatalf("NewDiskStorage: %v", err)
	}
	if err := s.Save(raft.PersistedState{
		CurrentTerm: 1,
		Log:         []raft.LogEntry{{Index: 0, Term: 0}, {Index: 1, Term: 1, Command: []byte("abc")}},
	}); err != nil {
		t.Fatalf("Save: %v", err)
	}

	path := filepath.Join(dir, stateFileName)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	raw[len(raw)-1] ^= 0xff // flip last byte
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	if _, err := s.Load(); !errors.Is(err, ErrCorruptState) {
		t.Fatalf("expected ErrCorruptState on flipped byte, got %v", err)
	}
}
