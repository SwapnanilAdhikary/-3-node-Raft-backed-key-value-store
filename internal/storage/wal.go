package storage

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"

	"raftkv/internal/raft"
)

type FileWAL struct {
	path string
	mu   sync.Mutex
}

func NewFileWAL(dataDir string) *FileWAL {
	return &FileWAL{path: filepath.Join(dataDir, "raft-wal.log")}
}

func (w *FileWAL) Load() (*MemoryLog, error) {
	log := NewMemoryLog(w)
	f, err := os.Open(w.path)
	if err != nil {
		if os.IsNotExist(err) {
			return log, nil
		}
		return nil, err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var e raft.LogEntry
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			return nil, err
		}
		log.entries = append(log.entries, e)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return log, nil
}

func (w *FileWAL) appendEntry(e raft.LogEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	f, err := os.OpenFile(w.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		return err
	}
	return nil
}

type MemoryLog struct {
	wal *FileWAL

	mu      sync.Mutex
	entries []raft.LogEntry // index starts at 1
}

func NewMemoryLog(wal *FileWAL) *MemoryLog {
	return &MemoryLog{wal: wal, entries: []raft.LogEntry{}}
}

func (m *MemoryLog) LastIndex() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.entries) == 0 {
		return 0
	}
	return m.entries[len(m.entries)-1].Index
}

func (m *MemoryLog) LastTerm() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.entries) == 0 {
		return 0
	}
	return m.entries[len(m.entries)-1].Term
}

func (m *MemoryLog) Term(index uint64) (uint64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if index == 0 || int(index) > len(m.entries) {
		return 0, false
	}
	return m.entries[index-1].Term, true
}

func (m *MemoryLog) Entry(index uint64) (raft.LogEntry, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if index == 0 || int(index) > len(m.entries) {
		return raft.LogEntry{}, false
	}
	return m.entries[index-1], true
}

func (m *MemoryLog) Slice(from uint64) []raft.LogEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	if from == 0 {
		from = 1
	}
	if int(from) > len(m.entries) {
		return nil
	}
	out := make([]raft.LogEntry, len(m.entries[from-1:]))
	copy(out, m.entries[from-1:])
	return out
}

func (m *MemoryLog) Append(entries ...raft.LogEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range entries {
		expected := uint64(len(m.entries)) + 1
		if e.Index == 0 {
			e.Index = expected
		}
		if e.Index != expected {
			return errors.New("non-contiguous log append")
		}
		m.entries = append(m.entries, e)
		if m.wal != nil {
			if err := m.wal.appendEntry(e); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *MemoryLog) DeleteFrom(index uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if index == 0 || int(index) > len(m.entries)+1 {
		return nil
	}
	// Truncate in-memory only; WAL compaction is out of scope (we keep it append-only).
	m.entries = m.entries[:index-1]
	return nil
}

