package raft

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"sync"
	"time"
)

var ErrNotLeader = errors.New("not leader")

type applyWaiter struct {
	index uint64
	ch    chan error
}

type Node struct {
	cfg Config

	mu sync.Mutex

	role     Role
	leaderID string

	currentTerm uint64
	votedFor    string

	commitIndex uint64
	lastApplied uint64

	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	kv *KVStateMachine

	applyCh     chan LogEntry
	applyWaitMu sync.Mutex
	waiters     map[uint64][]chan error

	electionReset time.Time

	rng *rand.Rand
}

func NewNode(cfg Config) *Node {
	n := &Node{
		cfg:      cfg,
		role:     RoleFollower,
		leaderID: "",
		nextIndex: map[string]uint64{}, matchIndex: map[string]uint64{},
		kv:     NewKV(),
		applyCh: make(chan LogEntry, 1024),
		waiters: map[uint64][]chan error{},
		rng:     rand.New(rand.NewSource(time.Now().UnixNano())),
	}

	meta, err := cfg.Meta.Load()
	if err == nil {
		n.currentTerm = meta.CurrentTerm
		n.votedFor = meta.VotedFor
		n.leaderID = meta.LeaderID
	}
	n.electionReset = time.Now()
	return n
}

func (n *Node) Run(ctx context.Context) error {
	go n.applyLoop(ctx)
	go n.tickerLoop(ctx)
	<-ctx.Done()
	return ctx.Err()
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:         n.cfg.ID,
		Role:       n.role,
		Term:       n.currentTerm,
		LeaderID:   n.leaderID,
		Commit:     n.commitIndex,
		LastApplied: n.lastApplied,
		LeaderAPI:  n.cfg.LeaderAPIAddr,
	}
}

type Status struct {
	ID          string `json:"id"`
	Role        Role   `json:"role"`
	Term        uint64 `json:"term"`
	LeaderID    string `json:"leaderId"`
	Commit      uint64 `json:"commitIndex"`
	LastApplied uint64 `json:"lastApplied"`
	LeaderAPI   string `json:"leaderApi"`
}

func (n *Node) Get(key string) (string, bool, error) {
	n.mu.Lock()
	isLeader := n.role == RoleLeader
	n.mu.Unlock()
	if !isLeader {
		return "", false, ErrNotLeader
	}
	return n.kv.Get(key), n.kv.Has(key), nil
}

func (n *Node) Propose(cmd KVCommand) error {
	b, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	n.mu.Lock()
	if n.role != RoleLeader {
		n.mu.Unlock()
		return ErrNotLeader
	}
	term := n.currentTerm
	index := n.cfg.Log.LastIndex() + 1
	entry := LogEntry{Index: index, Term: term, Command: string(b)}
	if err := n.cfg.Log.Append(entry); err != nil {
		n.mu.Unlock()
		return err
	}
	n.mu.Unlock()

	ch := make(chan error, 1)
	n.applyWaitMu.Lock()
	n.waiters[index] = append(n.waiters[index], ch)
	n.applyWaitMu.Unlock()

	// Kick replication quickly (heartbeats are also running).
	go n.replicateToAll(context.Background())

	select {
	case err := <-ch:
		return err
	case <-time.After(n.cfg.ApplyTimeout):
		return errors.New("timeout waiting for commit/apply")
	}
}

func (n *Node) LeaderHint() (leaderID, leaderAPI string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID, "" // leader API is learned via /status; keep empty for now
}

func (n *Node) tickerLoop(ctx context.Context) {
	hb := time.NewTicker(n.cfg.Heartbeat)
	defer hb.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-hb.C:
			n.mu.Lock()
			role := n.role
			n.mu.Unlock()
			if role == RoleLeader {
				go n.replicateToAll(ctx)
			}
			n.maybeStartElection()
		}
	}
}

func (n *Node) maybeStartElection() {
	n.mu.Lock()
	role := n.role
	since := time.Since(n.electionReset)
	timeout := n.electionTimeoutLocked()
	if role == RoleLeader || since < timeout {
		n.mu.Unlock()
		return
	}
	n.mu.Unlock()

	go n.startElection()
}

func (n *Node) electionTimeoutLocked() time.Duration {
	if n.cfg.ElectionMax <= n.cfg.ElectionMin {
		return n.cfg.ElectionMin
	}
	delta := n.cfg.ElectionMax - n.cfg.ElectionMin
	return n.cfg.ElectionMin + time.Duration(n.rng.Int63n(int64(delta)))
}

func (n *Node) persistLocked() {
	_ = n.cfg.Meta.Save(MetaState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		LeaderID:    n.leaderID,
	})
}

func (n *Node) becomeFollowerLocked(term uint64, leaderID string) {
	n.role = RoleFollower
	n.currentTerm = term
	n.votedFor = ""
	n.leaderID = leaderID
	n.electionReset = time.Now()
	n.persistLocked()
}

func (n *Node) becomeLeaderLocked() {
	n.role = RoleLeader
	n.leaderID = n.cfg.ID
	last := n.cfg.Log.LastIndex()
	n.nextIndex = map[string]uint64{}
	n.matchIndex = map[string]uint64{}
	for pid := range n.cfg.Peers {
		if pid == n.cfg.ID {
			continue
		}
		n.nextIndex[pid] = last + 1
		n.matchIndex[pid] = 0
	}
	n.persistLocked()
}

func (n *Node) startElection() {
	n.mu.Lock()
	n.role = RoleCandidate
	n.currentTerm++
	term := n.currentTerm
	n.votedFor = n.cfg.ID
	n.leaderID = ""
	n.electionReset = time.Now()
	n.persistLocked()

	lastIndex := n.cfg.Log.LastIndex()
	lastTerm := n.cfg.Log.LastTerm()
	n.mu.Unlock()

	votes := 1
	var mu sync.Mutex
	wg := sync.WaitGroup{}

	for pid, addr := range n.cfg.Peers {
		if pid == n.cfg.ID {
			continue
		}
		wg.Add(1)
		go func(peerID, peerAddr string) {
			defer wg.Done()
			resp, err := n.cfg.RPC.RequestVote(peerAddr, RequestVoteRequest{
				Term:         term,
				CandidateID:  n.cfg.ID,
				LastLogIndex: lastIndex,
				LastLogTerm:  lastTerm,
			})
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if resp.Term > n.currentTerm {
				n.becomeFollowerLocked(resp.Term, "")
				return
			}
			if n.role != RoleCandidate || n.currentTerm != term {
				return
			}
			if resp.VoteGranted {
				mu.Lock()
				votes++
				mu.Unlock()
			}
		}(pid, addr)
	}

	wg.Wait()

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != RoleCandidate || n.currentTerm != term {
		return
	}
	if votes >= n.majorityLocked() {
		n.becomeLeaderLocked()
	}
}

func (n *Node) majorityLocked() int {
	return (len(n.cfg.Peers) / 2) + 1
}

func (n *Node) replicateToAll(ctx context.Context) {
	n.mu.Lock()
	if n.role != RoleLeader {
		n.mu.Unlock()
		return
	}
	term := n.currentTerm
	leaderCommit := n.commitIndex
	n.mu.Unlock()

	wg := sync.WaitGroup{}
	for pid, addr := range n.cfg.Peers {
		if pid == n.cfg.ID {
			continue
		}
		wg.Add(1)
		go func(peerID, peerAddr string) {
			defer wg.Done()
			n.replicateToPeer(ctx, peerID, peerAddr, term, leaderCommit)
		}(pid, addr)
	}
	wg.Wait()

	n.advanceCommit()
}

func (n *Node) replicateToPeer(ctx context.Context, peerID, peerAddr string, term uint64, leaderCommit uint64) {
	for {
		n.mu.Lock()
		if n.role != RoleLeader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}
		next := n.nextIndex[peerID]
		prevIndex := next - 1
		prevTerm := uint64(0)
		if prevIndex > 0 {
			if t, ok := n.cfg.Log.Term(prevIndex); ok {
				prevTerm = t
			} else {
				prevTerm = 0
			}
		}
		entries := n.cfg.Log.Slice(next)
		n.mu.Unlock()

		resp, err := n.cfg.RPC.AppendEntries(peerAddr, AppendEntriesRequest{
			Term:         term,
			LeaderID:     n.cfg.ID,
			PrevLogIndex: prevIndex,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: leaderCommit,
		})
		if err != nil {
			return
		}

		n.mu.Lock()
		if resp.Term > n.currentTerm {
			n.becomeFollowerLocked(resp.Term, "")
			n.mu.Unlock()
			return
		}
		if n.role != RoleLeader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}
		if resp.Success {
			if len(entries) > 0 {
				lastSent := entries[len(entries)-1].Index
				n.matchIndex[peerID] = lastSent
				n.nextIndex[peerID] = lastSent + 1
			} else {
				// heartbeat success: nothing to update
			}
			n.mu.Unlock()
			return
		}
		if n.nextIndex[peerID] > 1 {
			n.nextIndex[peerID]--
		}
		n.mu.Unlock()
		// retry
	}
}

func (n *Node) advanceCommit() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != RoleLeader {
		return
	}

	last := n.cfg.Log.LastIndex()
	for idx := n.commitIndex + 1; idx <= last; idx++ {
		entry, ok := n.cfg.Log.Entry(idx)
		if !ok {
			break
		}
		if entry.Term != n.currentTerm {
			continue
		}
		count := 1 // leader itself
		for pid := range n.cfg.Peers {
			if pid == n.cfg.ID {
				continue
			}
			if n.matchIndex[pid] >= idx {
				count++
			}
		}
		if count >= n.majorityLocked() {
			n.commitIndex = idx
		}
	}

	n.applyCommittedLocked()
}

func (n *Node) applyCommittedLocked() {
	for n.lastApplied < n.commitIndex {
		next := n.lastApplied + 1
		entry, ok := n.cfg.Log.Entry(next)
		if !ok {
			return
		}
		n.lastApplied = next
		select {
		case n.applyCh <- entry:
		default:
			// best-effort; apply loop drains quickly
		}
	}
}

func (n *Node) applyLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case entry := <-n.applyCh:
			var cmd KVCommand
			if err := json.Unmarshal([]byte(entry.Command), &cmd); err != nil {
				n.resolveWaiters(entry.Index, err)
				continue
			}
			if err := n.kv.Apply(cmd); err != nil {
				n.resolveWaiters(entry.Index, err)
				continue
			}
			n.resolveWaiters(entry.Index, nil)
		}
	}
}

func (n *Node) resolveWaiters(index uint64, err error) {
	n.applyWaitMu.Lock()
	ws := n.waiters[index]
	delete(n.waiters, index)
	n.applyWaitMu.Unlock()
	for _, ch := range ws {
		ch <- err
	}
}

func (n *Node) HandleRequestVote(req RequestVoteRequest) RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < n.currentTerm {
		return RequestVoteResponse{Term: n.currentTerm, VoteGranted: false}
	}
	if req.Term > n.currentTerm {
		n.becomeFollowerLocked(req.Term, "")
	}

	// Candidate's log must be at least as up-to-date.
	lastIdx := n.cfg.Log.LastIndex()
	lastTerm := n.cfg.Log.LastTerm()
	upToDate := req.LastLogTerm > lastTerm || (req.LastLogTerm == lastTerm && req.LastLogIndex >= lastIdx)

	if upToDate && (n.votedFor == "" || n.votedFor == req.CandidateID) {
		n.votedFor = req.CandidateID
		n.electionReset = time.Now()
		n.persistLocked()
		return RequestVoteResponse{Term: n.currentTerm, VoteGranted: true}
	}

	n.persistLocked()
	return RequestVoteResponse{Term: n.currentTerm, VoteGranted: false}
}

func (n *Node) HandleAppendEntries(req AppendEntriesRequest) AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < n.currentTerm {
		return AppendEntriesResponse{Term: n.currentTerm, Success: false}
	}
	if req.Term > n.currentTerm {
		n.becomeFollowerLocked(req.Term, req.LeaderID)
	}

	n.role = RoleFollower
	n.leaderID = req.LeaderID
	n.electionReset = time.Now()
	n.persistLocked()

	// Consistency check.
	if req.PrevLogIndex > n.cfg.Log.LastIndex() {
		return AppendEntriesResponse{Term: n.currentTerm, Success: false}
	}
	if req.PrevLogIndex > 0 {
		if t, ok := n.cfg.Log.Term(req.PrevLogIndex); !ok || t != req.PrevLogTerm {
			return AppendEntriesResponse{Term: n.currentTerm, Success: false}
		}
	}

	// Merge entries.
	if len(req.Entries) > 0 {
		// Delete conflicts.
		firstNew := req.Entries[0].Index
		if existingTerm, ok := n.cfg.Log.Term(firstNew); ok && existingTerm != req.Entries[0].Term {
			_ = n.cfg.Log.DeleteFrom(firstNew)
		}
		// Append any missing.
		for _, e := range req.Entries {
			if _, ok := n.cfg.Log.Entry(e.Index); ok {
				continue
			}
			if err := n.cfg.Log.Append(e); err != nil {
				return AppendEntriesResponse{Term: n.currentTerm, Success: false}
			}
		}
	}

	if req.LeaderCommit > n.commitIndex {
		last := n.cfg.Log.LastIndex()
		if req.LeaderCommit < last {
			n.commitIndex = req.LeaderCommit
		} else {
			n.commitIndex = last
		}
	}

	n.applyCommittedLocked()
	return AppendEntriesResponse{Term: n.currentTerm, Success: true}
}

