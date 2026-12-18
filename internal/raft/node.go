package raft

import (
	"context"
	"errors"
	"hash/fnv"
	"log"
	"math/rand"
	"sync"
	"time"
)

// Config configures a Raft node.
type Config struct {
	// ID is this node's ID. Peers lists every node ID in the cluster, including ID.
	ID    string
	Peers []string

	Transport Transport
	Store     *Store

	// ApplyFunc applies a committed command to the state machine. Its return
	// value is handed back to the proposer. It must be deterministic.
	ApplyFunc func(index uint64, cmd []byte) any
	// SnapshotFunc captures state machine state. RestoreFunc replaces it.
	SnapshotFunc func() ([]byte, error)
	RestoreFunc  func(data []byte) error
	// ElectionTimeout is the base election timeout; each node randomizes
	// between [ElectionTimeout, 2*ElectionTimeout).
	ElectionTimeout time.Duration
	// HeartbeatInterval is how often a leader sends AppendEntries.
	HeartbeatInterval time.Duration
	// SnapshotThreshold triggers an automatic snapshot every N applied entries.
	// Zero disables automatic snapshots.
	SnapshotThreshold uint64
	Logger            *log.Logger
}

type applyResult struct {
	value any
	err   error
}

// Node is one Raft consensus participant.
type Node struct {
	mu   sync.Mutex
	cfg  Config
	id   string
	role Role

	others []string
	store  *Store

	currentTerm uint64
	votedFor    string
	leaderID    string
	commitIndex uint64
	lastApplied uint64

	snapshotIndex uint64
	snapshotTerm  uint64

	nextIndex  map[string]uint64
	matchIndex map[string]uint64
	peerLocks  map[string]*sync.Mutex

	electionDeadline     time.Time
	lastHeartbeat        time.Time
	appliedSinceSnapshot uint64
	waiters              map[uint64]chan applyResult
	rng                  *rand.Rand

	stopped bool
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

// NewNode opens the Raft state from cfg.Store, restores any snapshot, and
// starts the election/heartbeat loop.
func NewNode(cfg Config) (*Node, error) {
	if cfg.ID == "" {
		return nil, errors.New("raft: ID is required")
	}
	if cfg.Transport == nil {
		return nil, errors.New("raft: Transport is required")
	}
	if cfg.Store == nil {
		return nil, errors.New("raft: Store is required")
	}
	if cfg.ElectionTimeout <= 0 {
		cfg.ElectionTimeout = 300 * time.Millisecond
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = cfg.ElectionTimeout / 5
		if cfg.HeartbeatInterval < 5*time.Millisecond {
			cfg.HeartbeatInterval = 5 * time.Millisecond
		}
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}

	peers := cfg.Peers
	if len(peers) == 0 {
		peers = []string{cfg.ID}
	}
	seen := map[string]bool{}
	others := make([]string, 0, len(peers))
	for _, p := range peers {
		if p == cfg.ID {
			continue
		}
		if !seen[p] {
			seen[p] = true
			others = append(others, p)
		}
	}

	h := fnv.New64a()
	_, _ = h.Write([]byte(cfg.ID))
	seed := time.Now().UnixNano() ^ int64(h.Sum64())

	meta := cfg.Store.Meta()
	n := &Node{
		cfg:           cfg,
		id:            cfg.ID,
		role:          Follower,
		others:        others,
		store:         cfg.Store,
		currentTerm:   meta.CurrentTerm,
		votedFor:      meta.VotedFor,
		commitIndex:   meta.SnapshotIndex,
		lastApplied:   meta.SnapshotIndex,
		snapshotIndex: meta.SnapshotIndex,
		snapshotTerm:  meta.SnapshotTerm,
		nextIndex:     make(map[string]uint64),
		matchIndex:    make(map[string]uint64),
		peerLocks:     make(map[string]*sync.Mutex),
		waiters:       make(map[uint64]chan applyResult),
		rng:           rand.New(rand.NewSource(seed)),
		stopCh:        make(chan struct{}),
	}
	for _, p := range others {
		n.nextIndex[p] = n.store.LastIndex() + 1
		n.matchIndex[p] = 0
		n.peerLocks[p] = &sync.Mutex{}
	}

	if meta.SnapshotIndex > 0 && cfg.RestoreFunc != nil {
		data, idx, _ := cfg.Store.Snapshot()
		if idx > 0 && len(data) > 0 {
			if err := cfg.RestoreFunc(data); err != nil {
				return nil, err
			}
		}
	}

	n.electionDeadline = time.Now().Add(n.randomTimeout())

	n.wg.Add(1)
	go n.run()
	return n, nil
}

// ID returns the node ID.
func (n *Node) ID() string { return n.id }

// Stop halts the node, fails pending proposals and closes the store.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		n.wg.Wait()
		return
	}
	n.stopped = true
	n.failWaitersLocked(ErrStopped)
	close(n.stopCh)
	n.mu.Unlock()
	n.wg.Wait()
	_ = n.store.Close()
}

func (n *Node) quorum() int {
	return (len(n.others)+1)/2 + 1
}

func (n *Node) randomTimeout() time.Duration {
	base := n.cfg.ElectionTimeout
	return base + time.Duration(n.rng.Int63n(int64(base)))
}

func (n *Node) resetElectionDeadlineLocked() {
	n.electionDeadline = time.Now().Add(n.randomTimeout())
}

// run drives election timeouts and leader heartbeats.
func (n *Node) run() {
	defer n.wg.Done()
	interval := n.cfg.HeartbeatInterval / 3
	if interval > 5*time.Millisecond {
		interval = 5 * time.Millisecond
	}
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case now := <-ticker.C:
			n.mu.Lock()
			if n.stopped {
				n.mu.Unlock()
				return
			}
			if n.role == Leader {
				if now.Sub(n.lastHeartbeat) >= n.cfg.HeartbeatInterval {
					n.lastHeartbeat = now
					n.mu.Unlock()
					n.broadcastAppend()
					continue
				}
			} else if !now.Before(n.electionDeadline) {
				n.startElectionLocked()
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) startElectionLocked() {
	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.leaderID = ""
	n.persistMetaLocked()
	n.resetElectionDeadlineLocked()

	term := n.currentTerm
	req := &RequestVoteRequest{
		Term:         term,
		CandidateID:  n.id,
		LastLogIndex: n.store.LastIndex(),
		LastLogTerm:  n.store.LastTerm(),
	}
	votes := 1
	if votes >= n.quorum() {
		n.becomeLeaderLocked()
		return
	}
	for _, peer := range n.others {
		n.wg.Add(1)
		go func(peer string) {
			defer n.wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*n.cfg.ElectionTimeout)
			defer cancel()
			resp, err := n.cfg.Transport.SendRequestVote(ctx, peer, req)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.stopped {
				return
			}
			if resp.Term > n.currentTerm {
				n.becomeFollowerLocked(resp.Term, "")
				return
			}
			if n.role != Candidate || n.currentTerm != term {
				return
			}
			if resp.VoteGranted {
				votes++
				if votes >= n.quorum() {
					n.becomeLeaderLocked()
				}
			}
		}(peer)
	}
}

func (n *Node) persistMetaLocked() {
	if err := n.store.SaveMeta(n.currentTerm, n.votedFor); err != nil {
		n.cfg.Logger.Printf("raft %s: persist meta: %v", n.id, err)
	}
}

func (n *Node) failWaitersLocked(err error) {
	for idx, ch := range n.waiters {
		delete(n.waiters, idx)
		select {
		case ch <- applyResult{err: err}:
		default:
		}
	}
}

func (n *Node) becomeFollowerLocked(term uint64, leader string) {
	wasLeader := n.role == Leader || n.role == Candidate
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
		n.persistMetaLocked()
	}
	if wasLeader {
		n.failWaitersLocked(ErrLeadershipLost)
	}
	n.role = Follower
	n.leaderID = leader
	n.resetElectionDeadlineLocked()
}

func (n *Node) becomeLeaderLocked() {
	n.role = Leader
	n.leaderID = n.id
	last := n.store.LastIndex()
	for _, p := range n.others {
		n.nextIndex[p] = last + 1
		n.matchIndex[p] = 0
	}
	n.lastHeartbeat = time.Time{}
	// A no-op entry from the new term lets the leader commit entries from
	// earlier terms once a majority acknowledges it (Raft section 5.4.2).
	noop := LogEntry{Index: last + 1, Term: n.currentTerm}
	if err := n.store.AppendEntries([]LogEntry{noop}); err != nil {
		n.cfg.Logger.Printf("raft %s: append no-op: %v", n.id, err)
	}
	if n.quorum() == 1 {
		n.advanceCommitLocked()
	}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		n.broadcastAppend()
	}()
}

// HandleRequestVote processes a RequestVote RPC.
func (n *Node) HandleRequestVote(req *RequestVoteRequest) *RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return &RequestVoteResponse{Term: n.currentTerm}
	}
	if req.Term < n.currentTerm {
		return &RequestVoteResponse{Term: n.currentTerm, VoteGranted: false}
	}
	if req.Term > n.currentTerm {
		n.becomeFollowerLocked(req.Term, "")
	}

	lastTerm := n.store.LastTerm()
	lastIndex := n.store.LastIndex()
	upToDate := req.LastLogTerm > lastTerm ||
		(req.LastLogTerm == lastTerm && req.LastLogIndex >= lastIndex)

	resp := &RequestVoteResponse{Term: n.currentTerm}
	if (n.votedFor == "" || n.votedFor == req.CandidateID) && upToDate {
		n.votedFor = req.CandidateID
		n.persistMetaLocked()
		n.resetElectionDeadlineLocked()
		resp.VoteGranted = true
	}
	return resp
}

// HandleAppendEntries processes an AppendEntries RPC (also used as heartbeat).
func (n *Node) HandleAppendEntries(req *AppendEntriesRequest) *AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return &AppendEntriesResponse{Term: n.currentTerm}
	}
	if req.Term < n.currentTerm {
		return &AppendEntriesResponse{Term: n.currentTerm, Success: false}
	}
	if req.Term > n.currentTerm {
		n.becomeFollowerLocked(req.Term, req.LeaderID)
	} else {
		if n.role != Follower {
			n.failWaitersLocked(ErrLeadershipLost)
		}
		n.role = Follower
		n.leaderID = req.LeaderID
		n.resetElectionDeadlineLocked()
	}

	resp := &AppendEntriesResponse{Term: n.currentTerm}
	lastIndex := n.store.LastIndex()
	snapIdx := n.snapshotIndex

	if req.PrevLogIndex > lastIndex {
		resp.ConflictIndex = lastIndex + 1
		return resp
	}
	if req.PrevLogIndex >= snapIdx && req.PrevLogIndex > 0 {
		term, ok := n.store.TermAt(req.PrevLogIndex)
		if !ok || term != req.PrevLogTerm {
			resp.ConflictTerm = term
			first := req.PrevLogIndex
			if first <= snapIdx {
				first = snapIdx + 1
			}
			for first > snapIdx+1 {
				prevTerm, ok := n.store.TermAt(first - 1)
				if !ok || prevTerm != term {
					break
				}
				first--
			}
			resp.ConflictIndex = first
			return resp
		}
	}

	// Find the first entry that is new or conflicts with the local log.
	for i, e := range req.Entries {
		if e.Index <= snapIdx {
			continue
		}
		if e.Index <= n.store.LastIndex() {
			if term, ok := n.store.TermAt(e.Index); ok && term == e.Term {
				continue
			}
			if err := n.store.TruncateFrom(e.Index); err != nil {
				n.cfg.Logger.Printf("raft %s: truncate log: %v", n.id, err)
				resp.ConflictIndex = n.store.LastIndex() + 1
				return resp
			}
		}
		if err := n.store.AppendEntries(req.Entries[i:]); err != nil {
			n.cfg.Logger.Printf("raft %s: append entries: %v", n.id, err)
			resp.ConflictIndex = n.store.LastIndex() + 1
			return resp
		}
		break
	}

	resp.Success = true
	resp.MatchIndex = req.PrevLogIndex + uint64(len(req.Entries))
	if resp.MatchIndex < snapIdx {
		resp.MatchIndex = snapIdx
	}

	if req.LeaderCommit > n.commitIndex {
		newCommit := req.LeaderCommit
		if last := n.store.LastIndex(); newCommit > last {
			newCommit = last
		}
		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
			n.applyCommittedLocked()
		}
	}
	return resp
}

// HandleInstallSnapshot processes an InstallSnapshot RPC.
func (n *Node) HandleInstallSnapshot(req *InstallSnapshotRequest) *InstallSnapshotResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	resp := &InstallSnapshotResponse{Term: n.currentTerm}
	if n.stopped || req.Term < n.currentTerm {
		return resp
	}
	if req.Term > n.currentTerm {
		n.becomeFollowerLocked(req.Term, req.LeaderID)
	} else {
		if n.role != Follower {
			n.failWaitersLocked(ErrLeadershipLost)
		}
		n.role = Follower
		n.leaderID = req.LeaderID
		n.resetElectionDeadlineLocked()
	}
	resp.Term = n.currentTerm
	if req.LastIncludedIndex <= n.snapshotIndex {
		return resp
	}
	if err := n.store.SaveSnapshot(req.LastIncludedIndex, req.LastIncludedTerm, req.Data); err != nil {
		n.cfg.Logger.Printf("raft %s: save snapshot: %v", n.id, err)
		return resp
	}
	n.snapshotIndex = req.LastIncludedIndex
	n.snapshotTerm = req.LastIncludedTerm
	if n.cfg.RestoreFunc != nil {
		if err := n.cfg.RestoreFunc(req.Data); err != nil {
			n.cfg.Logger.Printf("raft %s: restore snapshot: %v", n.id, err)
		}
	}
	if n.commitIndex < req.LastIncludedIndex {
		n.commitIndex = req.LastIncludedIndex
	}
	if n.lastApplied < req.LastIncludedIndex {
		n.lastApplied = req.LastIncludedIndex
	}
	n.appliedSinceSnapshot = 0
	return resp
}

// Propose appends cmd to the leader's log and waits for it to be committed and
// applied. It returns the log index and the ApplyFunc result.
func (n *Node) Propose(ctx context.Context, cmd []byte) (uint64, any, error) {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return 0, nil, ErrStopped
	}
	if n.role != Leader {
		leader := n.leaderID
		n.mu.Unlock()
		return 0, nil, &NotLeaderError{LeaderID: leader}
	}
	idx := n.store.LastIndex() + 1
	entry := LogEntry{Index: idx, Term: n.currentTerm, Command: append([]byte(nil), cmd...)}
	ch := make(chan applyResult, 1)
	if err := n.store.AppendEntries([]LogEntry{entry}); err != nil {
		n.mu.Unlock()
		return 0, nil, err
	}
	n.waiters[idx] = ch
	if n.quorum() == 1 {
		n.advanceCommitLocked()
	}
	n.mu.Unlock()

	go n.broadcastAppend()

	select {
	case <-ctx.Done():
		n.mu.Lock()
		delete(n.waiters, idx)
		n.mu.Unlock()
		return idx, nil, ctx.Err()
	case res := <-ch:
		return idx, res.value, res.err
	}
}

// ReadIndex returns a log index that is safe to read at on the leader after
// confirming leadership with a heartbeat quorum. It waits until the local state
// machine has applied at least that index.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return 0, ErrStopped
	}
	if n.role != Leader {
		leader := n.leaderID
		n.mu.Unlock()
		return 0, &NotLeaderError{LeaderID: leader}
	}
	term := n.currentTerm
	readIndex := n.commitIndex
	lastIdx := n.store.LastIndex()
	lastTerm, ok := n.store.TermAt(lastIdx)
	if !ok {
		n.mu.Unlock()
		return 0, errors.New("raft: last log term unavailable")
	}
	peers := append([]string(nil), n.others...)
	need := n.quorum() - 1
	n.mu.Unlock()

	if need > 0 {
		results := make(chan bool, len(peers))
		for _, p := range peers {
			go func(peer string) {
				req := &AppendEntriesRequest{
					Term:         term,
					LeaderID:     n.id,
					PrevLogIndex: lastIdx,
					PrevLogTerm:  lastTerm,
					LeaderCommit: readIndex,
				}
				rctx, cancel := context.WithTimeout(ctx, n.cfg.ElectionTimeout)
				defer cancel()
				resp, err := n.cfg.Transport.SendAppendEntries(rctx, peer, req)
				if err != nil || resp == nil {
					results <- false
					return
				}
				if resp.Term > term {
					n.mu.Lock()
					if resp.Term > n.currentTerm {
						n.becomeFollowerLocked(resp.Term, "")
					}
					n.mu.Unlock()
					results <- false
					return
				}
				results <- resp.Term == term
			}(p)
		}
		got, failed := 0, 0
		maxFail := len(peers) - need
		for got < need {
			if failed > maxFail {
				return 0, &NotLeaderError{LeaderID: ""}
			}
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case ok := <-results:
				if ok {
					got++
				} else {
					failed++
				}
			}
		}
	}

	for {
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return 0, ErrStopped
		}
		if n.role != Leader || n.currentTerm != term {
			leader := n.leaderID
			n.mu.Unlock()
			return 0, &NotLeaderError{LeaderID: leader}
		}
		applied := n.lastApplied
		n.mu.Unlock()
		if applied >= readIndex {
			return readIndex, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

// TakeSnapshot forces a snapshot of the applied state and compacts the log.
// It returns the snapshot index.
func (n *Node) TakeSnapshot() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return n.snapshotIndex
	}
	if n.lastApplied > n.snapshotIndex {
		n.takeSnapshotLocked()
	}
	return n.snapshotIndex
}

func (n *Node) takeSnapshotLocked() {
	if n.cfg.SnapshotFunc == nil || n.lastApplied <= n.snapshotIndex {
		return
	}
	term, ok := n.store.TermAt(n.lastApplied)
	if !ok {
		return
	}
	data, err := n.cfg.SnapshotFunc()
	if err != nil {
		n.cfg.Logger.Printf("raft %s: snapshot state: %v", n.id, err)
		return
	}
	if err := n.store.SaveSnapshot(n.lastApplied, term, data); err != nil {
		n.cfg.Logger.Printf("raft %s: save snapshot: %v", n.id, err)
		return
	}
	n.snapshotIndex = n.lastApplied
	n.snapshotTerm = term
	n.appliedSinceSnapshot = 0
}

// Status returns a copy of the node's state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:            n.id,
		Role:          n.role,
		Term:          n.currentTerm,
		LeaderID:      n.leaderID,
		CommitIndex:   n.commitIndex,
		LastApplied:   n.lastApplied,
		LastLogIndex:  n.store.LastIndex(),
		LastLogTerm:   n.store.LastTerm(),
		SnapshotIndex: n.snapshotIndex,
		VotedFor:      n.votedFor,
	}
}

// LeaderID returns the currently known leader ID.
func (n *Node) LeaderID() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

// Role returns the node's current role.
func (n *Node) Role() Role {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role
}

func (n *Node) broadcastAppend() {
	n.mu.Lock()
	if n.stopped || n.role != Leader {
		n.mu.Unlock()
		return
	}
	peers := append([]string(nil), n.others...)
	n.wg.Add(len(peers))
	n.mu.Unlock()

	for _, peer := range peers {
		go func(peer string) {
			defer n.wg.Done()
			n.replicatePeer(peer)
		}(peer)
	}
}

func (n *Node) peerLock(peer string) *sync.Mutex {
	n.mu.Lock()
	defer n.mu.Unlock()
	l, ok := n.peerLocks[peer]
	if !ok {
		l = &sync.Mutex{}
		n.peerLocks[peer] = l
	}
	return l
}

const (
	maxReplicationAttempts = 16
	maxEntriesPerAppend    = 128
)

// replicatePeer brings one follower up to date. Calls for the same peer are
// serialized so nextIndex/matchIndex never move backwards.
func (n *Node) replicatePeer(peer string) {
	lock := n.peerLock(peer)
	lock.Lock()
	defer lock.Unlock()

	for attempt := 0; attempt < maxReplicationAttempts; attempt++ {
		n.mu.Lock()
		if n.stopped || n.role != Leader {
			n.mu.Unlock()
			return
		}
		term := n.currentTerm
		next := n.nextIndex[peer]
		snapData, snapIdx, snapTerm := n.store.Snapshot()

		if next <= snapIdx {
			req := &InstallSnapshotRequest{
				Term:              term,
				LeaderID:          n.id,
				LastIncludedIndex: snapIdx,
				LastIncludedTerm:  snapTerm,
				Data:              snapData,
			}
			n.mu.Unlock()
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeout)
			resp, err := n.cfg.Transport.SendInstallSnapshot(ctx, peer, req)
			cancel()
			if err != nil {
				return
			}
			n.mu.Lock()
			if n.stopped {
				n.mu.Unlock()
				return
			}
			if resp.Term > n.currentTerm {
				n.becomeFollowerLocked(resp.Term, "")
				n.mu.Unlock()
				return
			}
			if n.role != Leader || n.currentTerm != term {
				n.mu.Unlock()
				return
			}
			if n.matchIndex[peer] < snapIdx {
				n.matchIndex[peer] = snapIdx
			}
			if n.nextIndex[peer] <= snapIdx {
				n.nextIndex[peer] = snapIdx + 1
			}
			done := n.nextIndex[peer] > n.store.LastIndex()
			n.mu.Unlock()
			if done {
				return
			}
			continue
		}

		prevIndex := next - 1
		var prevTerm uint64
		if prevIndex > 0 {
			t, ok := n.store.TermAt(prevIndex)
			if !ok {
				// The entry was compacted; install the snapshot instead.
				n.nextIndex[peer] = snapIdx
				n.mu.Unlock()
				continue
			}
			prevTerm = t
		}
		entries := n.store.EntriesFrom(next, maxEntriesPerAppend)
		req := &AppendEntriesRequest{
			Term:         term,
			LeaderID:     n.id,
			PrevLogIndex: prevIndex,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: n.commitIndex,
		}
		n.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeout)
		resp, err := n.cfg.Transport.SendAppendEntries(ctx, peer, req)
		cancel()
		if err != nil {
			return
		}

		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return
		}
		if resp.Term > n.currentTerm {
			n.becomeFollowerLocked(resp.Term, "")
			n.mu.Unlock()
			return
		}
		if n.role != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}
		if resp.Success {
			if resp.MatchIndex > n.matchIndex[peer] {
				n.matchIndex[peer] = resp.MatchIndex
			}
			n.nextIndex[peer] = n.matchIndex[peer] + 1
			n.advanceCommitLocked()
			more := len(entries) > 0 && n.nextIndex[peer] <= n.store.LastIndex()
			n.mu.Unlock()
			if !more {
				return
			}
			continue
		}

		// Follower rejected the append; use its conflict hints to back up.
		newNext := uint64(0)
		if resp.ConflictTerm > 0 {
			newNext = resp.ConflictIndex
			for i := n.store.LastIndex(); i > 0; i-- {
				t, ok := n.store.TermAt(i)
				if !ok {
					break
				}
				if t == resp.ConflictTerm {
					newNext = i + 1
					break
				}
				if t < resp.ConflictTerm {
					break
				}
			}
		} else if resp.ConflictIndex > 0 {
			newNext = resp.ConflictIndex
		} else if next > 1 {
			newNext = next - 1
		} else {
			newNext = 1
		}
		if newNext < 1 {
			newNext = 1
		}
		if maxNext := n.store.LastIndex() + 1; newNext > maxNext {
			newNext = maxNext
		}
		if newNext == next && newNext > 1 {
			newNext = next - 1
		}
		n.nextIndex[peer] = newNext
		n.mu.Unlock()
	}
}

// advanceCommitLocked advances commitIndex to the highest index replicated on a
// majority, but only for entries from the current term.
func (n *Node) advanceCommitLocked() {
	if n.role != Leader {
		return
	}
	for idx := n.store.LastIndex(); idx > n.commitIndex; idx-- {
		term, ok := n.store.TermAt(idx)
		if !ok || term != n.currentTerm {
			continue
		}
		count := 1
		for _, p := range n.others {
			if n.matchIndex[p] >= idx {
				count++
			}
		}
		if count >= n.quorum() {
			n.commitIndex = idx
			n.applyCommittedLocked()
			return
		}
	}
}

func (n *Node) applyCommittedLocked() {
	for n.commitIndex > n.lastApplied {
		idx := n.lastApplied + 1
		if idx <= n.snapshotIndex {
			n.lastApplied = n.snapshotIndex
			continue
		}
		entry, ok := n.store.EntryAt(idx)
		if !ok {
			return
		}
		var result any
		if len(entry.Command) > 0 && n.cfg.ApplyFunc != nil {
			result = n.cfg.ApplyFunc(idx, entry.Command)
		}
		n.lastApplied = idx
		if ch, ok := n.waiters[idx]; ok {
			delete(n.waiters, idx)
			select {
			case ch <- applyResult{value: result}:
			default:
			}
		}
		n.appliedSinceSnapshot++
		if n.cfg.SnapshotThreshold > 0 && n.appliedSinceSnapshot >= n.cfg.SnapshotThreshold {
			n.takeSnapshotLocked()
		}
	}
}
