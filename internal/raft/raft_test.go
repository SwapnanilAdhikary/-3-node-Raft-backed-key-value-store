package raft_test

import (
	"context"
	"testing"
	"time"

	"raftkv/internal/raft"
	"raftkv/internal/storage"
)

type memMeta struct{ st raft.MetaState }

func (m *memMeta) Load() (raft.MetaState, error) { return m.st, nil }
func (m *memMeta) Save(s raft.MetaState) error   { m.st = s; return nil }

type localRPC struct {
	nodes map[string]*raft.Node
	addrs map[string]string
}

func (l *localRPC) RequestVote(peerAddr string, req raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	n := l.nodes[peerAddr]
	return n.HandleRequestVote(req), nil
}
func (l *localRPC) AppendEntries(peerAddr string, req raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	n := l.nodes[peerAddr]
	return n.HandleAppendEntries(req), nil
}

func TestLeaderElection_OneLeaderEventually(t *testing.T) {
	peers := map[string]string{"n1": "n1", "n2": "n2", "n3": "n3"}

	rpc := &localRPC{nodes: map[string]*raft.Node{}}

	makeNode := func(id string) *raft.Node {
		log := storage.NewMemoryLog(nil)
		n := raft.NewNode(raft.Config{
			ID:            id,
			Peers:         peers,
			Meta:          &memMeta{},
			Log:           log,
			RPC:           rpc,
			ElectionMin:   20 * time.Millisecond,
			ElectionMax:   40 * time.Millisecond,
			Heartbeat:     10 * time.Millisecond,
			ApplyTimeout:  200 * time.Millisecond,
			LeaderAPIAddr: "127.0.0.1:0",
		})
		return n
	}

	n1 := makeNode("n1")
	n2 := makeNode("n2")
	n3 := makeNode("n3")

	rpc.nodes["n1"] = n1
	rpc.nodes["n2"] = n2
	rpc.nodes["n3"] = n3

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	go n1.Run(ctx)
	go n2.Run(ctx)
	go n3.Run(ctx)

	deadline := time.Now().Add(450 * time.Millisecond)
	for time.Now().Before(deadline) {
		leaders := 0
		for _, n := range []*raft.Node{n1, n2, n3} {
			if n.Status().Role == raft.RoleLeader {
				leaders++
			}
		}
		if leaders == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected exactly one leader within deadline")
}

func TestReplication_CommitAndApply(t *testing.T) {
	peers := map[string]string{"n1": "n1", "n2": "n2", "n3": "n3"}
	rpc := &localRPC{nodes: map[string]*raft.Node{}}

	makeNode := func(id string) *raft.Node {
		log := storage.NewMemoryLog(nil)
		return raft.NewNode(raft.Config{
			ID:            id,
			Peers:         peers,
			Meta:          &memMeta{},
			Log:           log,
			RPC:           rpc,
			ElectionMin:   20 * time.Millisecond,
			ElectionMax:   40 * time.Millisecond,
			Heartbeat:     10 * time.Millisecond,
			ApplyTimeout:  500 * time.Millisecond,
			LeaderAPIAddr: "127.0.0.1:0",
		})
	}

	n1 := makeNode("n1")
	n2 := makeNode("n2")
	n3 := makeNode("n3")
	rpc.nodes["n1"] = n1
	rpc.nodes["n2"] = n2
	rpc.nodes["n3"] = n3

	ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
	defer cancel()
	go n1.Run(ctx)
	go n2.Run(ctx)
	go n3.Run(ctx)

	var leader *raft.Node
	deadline := time.Now().Add(600 * time.Millisecond)
	for time.Now().Before(deadline) {
		for _, n := range []*raft.Node{n1, n2, n3} {
			if n.Status().Role == raft.RoleLeader {
				leader = n
				break
			}
		}
		if leader != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leader == nil {
		t.Fatalf("no leader elected")
	}

	if err := leader.Propose(raft.KVCommand{Op: "put", Key: "a", Value: "1"}); err != nil {
		t.Fatalf("propose: %v", err)
	}

	// Leader read should be linearizable.
	v, found, err := leader.Get("a")
	if err != nil || !found || v != "1" {
		t.Fatalf("leader get: v=%q found=%v err=%v", v, found, err)
	}
}

