// Package raft implements the Raft consensus algorithm with durable storage,
// snapshots and linearizable reads.
package raft

import "errors"

// Role is a node's Raft role.
type Role string

const (
	Follower  Role = "follower"
	Candidate Role = "candidate"
	Leader    Role = "leader"
)

// LogEntry is one replicated log entry. An empty Command marks a leader no-op
// entry used to commit entries from previous terms.
type LogEntry struct {
	Index   uint64 `json:"index"`
	Term    uint64 `json:"term"`
	Command []byte `json:"command,omitempty"`
}

// RequestVoteRequest is the Raft RequestVote RPC payload.
type RequestVoteRequest struct {
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
}

// RequestVoteResponse is the Raft RequestVote RPC reply.
type RequestVoteResponse struct {
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
}

// AppendEntriesRequest is the Raft AppendEntries RPC payload.
type AppendEntriesRequest struct {
	Term         uint64     `json:"term"`
	LeaderID     string     `json:"leader_id"`
	PrevLogIndex uint64     `json:"prev_log_index"`
	PrevLogTerm  uint64     `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries,omitempty"`
	LeaderCommit uint64     `json:"leader_commit"`
}

// AppendEntriesResponse is the Raft AppendEntries RPC reply.
type AppendEntriesResponse struct {
	Term    uint64 `json:"term"`
	Success bool   `json:"success"`
	// MatchIndex is the follower's last log index after a successful append.
	MatchIndex uint64 `json:"match_index,omitempty"`
	// Conflict hints let the leader back up nextIndex quickly.
	ConflictIndex uint64 `json:"conflict_index,omitempty"`
	ConflictTerm  uint64 `json:"conflict_term,omitempty"`
}

// InstallSnapshotRequest is the Raft InstallSnapshot RPC payload.
type InstallSnapshotRequest struct {
	Term              uint64 `json:"term"`
	LeaderID          string `json:"leader_id"`
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
	Data              []byte `json:"data"`
}

// InstallSnapshotResponse is the Raft InstallSnapshot RPC reply.
type InstallSnapshotResponse struct {
	Term uint64 `json:"term"`
}

// ErrNotLeader is returned when a write or linearizable read reaches a node
// that is not the current leader. LeaderID may be empty during an election.
type NotLeaderError struct {
	LeaderID string
}

func (e *NotLeaderError) Error() string {
	if e.LeaderID == "" {
		return "not leader: no leader elected"
	}
	return "not leader: leader is " + e.LeaderID
}

// ErrLeadershipLost is returned to waiting proposers when the node steps down
// before their entry is applied.
var ErrLeadershipLost = errors.New("leadership lost before entry committed")

// ErrStopped is returned after the node has been stopped.
var ErrStopped = errors.New("node stopped")

// Status is a JSON-friendly snapshot of a node's state.
type Status struct {
	ID            string `json:"id"`
	Role          Role   `json:"role"`
	Term          uint64 `json:"term"`
	LeaderID      string `json:"leader_id"`
	CommitIndex   uint64 `json:"commit_index"`
	LastApplied   uint64 `json:"last_applied"`
	LastLogIndex  uint64 `json:"last_log_index"`
	LastLogTerm   uint64 `json:"last_log_term"`
	SnapshotIndex uint64 `json:"snapshot_index"`
	VotedFor      string `json:"voted_for,omitempty"`
}
