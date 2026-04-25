package raft

import "time"

type Role string

const (
	RoleFollower  Role = "follower"
	RoleCandidate Role = "candidate"
	RoleLeader    Role = "leader"
)

type LogEntry struct {
	Index   uint64 `json:"index"`
	Term    uint64 `json:"term"`
	Command string `json:"command"`
}

type RequestVoteRequest struct {
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidateId"`
	LastLogIndex uint64 `json:"lastLogIndex"`
	LastLogTerm  uint64 `json:"lastLogTerm"`
}

type RequestVoteResponse struct {
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"voteGranted"`
}

type AppendEntriesRequest struct {
	Term         uint64     `json:"term"`
	LeaderID     string     `json:"leaderId"`
	PrevLogIndex uint64     `json:"prevLogIndex"`
	PrevLogTerm  uint64     `json:"prevLogTerm"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit uint64     `json:"leaderCommit"`
}

type AppendEntriesResponse struct {
	Term    uint64 `json:"term"`
	Success bool   `json:"success"`
}

type MetaStore interface {
	Load() (MetaState, error)
	Save(MetaState) error
}

type MetaState struct {
	CurrentTerm uint64 `json:"currentTerm"`
	VotedFor    string `json:"votedFor"`
	LeaderID    string `json:"leaderId"`
}

type LogStore interface {
	LastIndex() uint64
	LastTerm() uint64
	Term(index uint64) (uint64, bool)
	Entry(index uint64) (LogEntry, bool)
	Slice(from uint64) []LogEntry
	Append(entries ...LogEntry) error
	DeleteFrom(index uint64) error
}

type RPC interface {
	RequestVote(peerAddr string, req RequestVoteRequest) (RequestVoteResponse, error)
	AppendEntries(peerAddr string, req AppendEntriesRequest) (AppendEntriesResponse, error)
}

type Config struct {
	ID            string
	Peers         map[string]string // includes self
	Meta          MetaStore
	Log           LogStore
	RPC           RPC
	ElectionMin   time.Duration
	ElectionMax   time.Duration
	Heartbeat     time.Duration
	ApplyTimeout  time.Duration
	LeaderAPIAddr string // used for client redirects
}

