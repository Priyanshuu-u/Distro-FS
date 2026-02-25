package raft

import (
	"context"
	"time"
)

type State string

const (
	StateFollower  State = "follower"
	StateCandidate State = "candidate"
	StateLeader    State = "leader"
)

type LogEntry struct {
	Index       uint64
	Term        uint64
	CommandType string
	Data        []byte
}

type SnapshotMeta struct {
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
}

type VoteRequest struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
}

type VoteResponse struct {
	Term        uint64
	VoteGranted bool
}

type AppendEntriesRequest struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

type AppendEntriesResponse struct {
	Term       uint64
	Success    bool
	MatchIndex uint64
}

type ApplyMsg struct {
	Index uint64
	Data  []byte
}

type StateMachine interface {
	Apply(commandType string, data []byte) error
	Snapshot() ([]byte, error)
	Restore(snapshot []byte) error
}

type Transport interface {
	RequestVote(ctx context.Context, peerID string, req *VoteRequest) (*VoteResponse, error)
	AppendEntries(ctx context.Context, peerID string, req *AppendEntriesRequest) (*AppendEntriesResponse, error)
	InstallSnapshot(ctx context.Context, peerID string, meta SnapshotMeta, data []byte) error
}

type Storage interface {
	LoadHardState() (term uint64, votedFor string, err error)
	SaveHardState(term uint64, votedFor string) error

	FirstIndex() (uint64, error)
	LastIndex() (uint64, error)
	GetEntry(index uint64) (LogEntry, error)
	Append(entries []LogEntry) error
	TruncateSuffix(from uint64) error
	TruncatePrefix(to uint64) error

	SaveSnapshot(meta SnapshotMeta, data []byte) error
	LoadSnapshot() (SnapshotMeta, []byte, error)
	Close() error
}

type Config struct {
	NodeID            string
	Peers             []string
	ElectionMin       time.Duration
	ElectionMax       time.Duration
	HeartbeatInterval time.Duration
	Storage           Storage
	SnapshotThreshold uint64
}

func (c Config) withDefaults() Config {
	if c.ElectionMin == 0 {
		c.ElectionMin = 150 * time.Millisecond
	}
	if c.ElectionMax == 0 {
		c.ElectionMax = 300 * time.Millisecond
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 50 * time.Millisecond
	}
	if c.SnapshotThreshold == 0 {
		c.SnapshotThreshold = 2048
	}
	return c
}
