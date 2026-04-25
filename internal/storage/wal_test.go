package storage

import (
	"testing"

	"raftkv/internal/raft"
)

func TestMemoryLog_AppendRequiresContiguousIndex(t *testing.T) {
	l := NewMemoryLog(nil)
	if err := l.Append(raft.LogEntry{Index: 1, Term: 1, Command: "{}"}); err != nil {
		t.Fatalf("append 1: %v", err)
	}
	if err := l.Append(raft.LogEntry{Index: 3, Term: 1, Command: "{}"}); err == nil {
		t.Fatalf("expected error for non-contiguous append")
	}
}

func TestMemoryLog_DeleteFromTruncates(t *testing.T) {
	l := NewMemoryLog(nil)
	_ = l.Append(raft.LogEntry{Index: 1, Term: 1, Command: "{}"})
	_ = l.Append(raft.LogEntry{Index: 2, Term: 1, Command: "{}"})
	_ = l.Append(raft.LogEntry{Index: 3, Term: 1, Command: "{}"})

	if err := l.DeleteFrom(2); err != nil {
		t.Fatalf("delete from: %v", err)
	}
	if got := l.LastIndex(); got != 1 {
		t.Fatalf("last index = %d, want 1", got)
	}
}

