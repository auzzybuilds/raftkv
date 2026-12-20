package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/verkstaddev/raftkv/internal/kv"
)

func kvCmd(t *testing.T, c kv.Command) []byte {
	t.Helper()
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}
	return raw
}

func TestSingleNodeElectsItselfAndCommits(t *testing.T) {
	c := newSimCluster(t, 1, defaultTestOpts())
	leader := waitLeader(t, c.nodes, 2*time.Second)
	if leader.id != "n1" {
		t.Fatalf("leader = %s", leader.id)
	}
	res, idx, err := proposePut(t, leader, "hello", "world", 2*time.Second)
	if err != nil || !res.OK {
		t.Fatalf("propose: res=%+v err=%v", res, err)
	}
	if idx < 2 {
		t.Fatalf("index = %d, want >= 2 (no-op + put)", idx)
	}
	if v, ok := leader.kv.Get("hello"); !ok || v != "world" {
		t.Fatalf("kv get = %q, %v", v, ok)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	readIndex, err := leader.node.ReadIndex(ctx)
	if err != nil || readIndex < idx {
		t.Fatalf("read index = %d, err = %v", readIndex, err)
	}
}

func TestThreeNodeElectionAndReplication(t *testing.T) {
	c := newSimCluster(t, 3, defaultTestOpts())
	leader := waitLeader(t, c.nodes, 3*time.Second)

	var lastIdx uint64
	for i := 0; i < 5; i++ {
		key := "k" + string(rune('a'+i))
		res, idx, err := proposePut(t, leader, key, "v"+string(rune('0'+i)), 3*time.Second)
		if err != nil || !res.OK {
			t.Fatalf("put %s: res=%+v err=%v", key, res, err)
		}
		lastIdx = idx
	}
	waitApplied(t, c.nodes, lastIdx, 3*time.Second)
	for _, sn := range c.nodes {
		for i := 0; i < 5; i++ {
			key := "k" + string(rune('a'+i))
			want := "v" + string(rune('0'+i))
			if v, ok := sn.kv.Get(key); !ok || v != want {
				t.Fatalf("%s has %s=%q (%v), want %q", sn.id, key, v, ok, want)
			}
		}
		if st := sn.node.Status(); st.LeaderID != leader.id {
			t.Fatalf("%s leader = %q, want %q", sn.id, st.LeaderID, leader.id)
		}
	}
}

func TestProposeOnFollowerReturnsLeader(t *testing.T) {
	c := newSimCluster(t, 3, defaultTestOpts())
	leader := waitLeader(t, c.nodes, 3*time.Second)
	var follower *simNode
	waitCondition(t, 2*time.Second, "follower knows leader", func() bool {
		for _, sn := range c.nodes {
			if sn.id != leader.id && sn.node.Status().LeaderID == leader.id {
				follower = sn
				return true
			}
		}
		return false
	})
	_, _, err := proposePut(t, follower, "x", "y", 200*time.Millisecond)
	var notLeader *NotLeaderError
	if !errors.As(err, &notLeader) {
		t.Fatalf("expected NotLeaderError, got %v", err)
	}
	if notLeader.LeaderID != leader.id {
		t.Fatalf("leader hint = %q, want %q", notLeader.LeaderID, leader.id)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := follower.node.ReadIndex(ctx); err == nil {
		t.Fatal("ReadIndex succeeded on follower")
	}
}

func TestRequestVoteRulesAndPersistence(t *testing.T) {
	net := NewSimNetwork()
	dir := t.TempDir()
	store, err := OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SaveMeta(2, ""); err != nil {
		t.Fatal(err)
	}
	if err := store.AppendEntries([]LogEntry{
		{Index: 1, Term: 1, Command: []byte("x")},
		{Index: 2, Term: 2, Command: []byte("y")},
	}); err != nil {
		t.Fatal(err)
	}
	state := kv.New()
	node := newQuietNode(t, "n1", store, state, net.Transport("n1"), []string{"n1", "n2"}, 0)

	// Stale term is rejected.
	resp := node.HandleRequestVote(&RequestVoteRequest{Term: 1, CandidateID: "n2", LastLogIndex: 99, LastLogTerm: 99})
	if resp.VoteGranted || resp.Term != 2 {
		t.Fatalf("stale term response = %+v", resp)
	}
	// Higher term but stale log (older last-log term) is rejected, term advances.
	resp = node.HandleRequestVote(&RequestVoteRequest{Term: 2, CandidateID: "n2", LastLogIndex: 99, LastLogTerm: 1})
	if resp.VoteGranted {
		t.Fatal("granted vote to candidate with older last log term")
	}
	if resp.Term != 2 {
		t.Fatalf("term = %d, want 2", resp.Term)
	}
	// Same last-log term but shorter log is rejected.
	resp = node.HandleRequestVote(&RequestVoteRequest{Term: 2, CandidateID: "n2", LastLogIndex: 1, LastLogTerm: 2})
	if resp.VoteGranted {
		t.Fatal("granted vote to candidate with shorter log")
	}
	// Up-to-date log wins the vote.
	resp = node.HandleRequestVote(&RequestVoteRequest{Term: 2, CandidateID: "n2", LastLogIndex: 2, LastLogTerm: 2})
	if !resp.VoteGranted {
		t.Fatal("did not grant vote to up-to-date candidate")
	}
	// A second candidate in the same term cannot get the vote.
	resp = node.HandleRequestVote(&RequestVoteRequest{Term: 2, CandidateID: "n3", LastLogIndex: 5, LastLogTerm: 2})
	if resp.VoteGranted {
		t.Fatal("granted a second vote in the same term")
	}
	// Same candidate retrying is idempotent.
	resp = node.HandleRequestVote(&RequestVoteRequest{Term: 2, CandidateID: "n2", LastLogIndex: 2, LastLogTerm: 2})
	if !resp.VoteGranted {
		t.Fatal("idempotent retry was rejected")
	}
	// New term resets the vote.
	resp = node.HandleRequestVote(&RequestVoteRequest{Term: 3, CandidateID: "n3", LastLogIndex: 2, LastLogTerm: 2})
	if !resp.VoteGranted || resp.Term != 3 {
		t.Fatalf("new term response = %+v", resp)
	}

	node.Stop()
	reopened, err := OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	meta := reopened.Meta()
	if meta.CurrentTerm != 3 || meta.VotedFor != "n3" {
		t.Fatalf("persisted meta = %+v, want term 3 votedFor n3", meta)
	}
}

func TestAppendEntriesMergeConflictsAndCommit(t *testing.T) {
	net := NewSimNetwork()
	store, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SaveMeta(1, ""); err != nil {
		t.Fatal(err)
	}
	state := kv.New()
	node := newQuietNode(t, "n1", store, state, net.Transport("n1"), []string{"n1", "n2"}, 0)

	// Reject a leader whose term is stale.
	resp := node.HandleAppendEntries(&AppendEntriesRequest{Term: 0, LeaderID: "n2"})
	if resp.Success {
		t.Fatal("accepted AppendEntries with stale term")
	}

	// Leader in term 1 sends three entries but only commits index 1.
	resp = node.HandleAppendEntries(&AppendEntriesRequest{
		Term: 1, LeaderID: "n2", PrevLogIndex: 0, PrevLogTerm: 0,
		Entries: []LogEntry{
			{Index: 1, Term: 1, Command: kvCmd(t, kv.Command{Op: kv.OpPut, Key: "a", Value: "1"})},
			{Index: 2, Term: 1, Command: kvCmd(t, kv.Command{Op: kv.OpPut, Key: "b", Value: "1"})},
			{Index: 3, Term: 1, Command: kvCmd(t, kv.Command{Op: kv.OpPut, Key: "c", Value: "1"})},
		},
		LeaderCommit: 1,
	})
	if !resp.Success || resp.MatchIndex != 3 {
		t.Fatalf("append response = %+v", resp)
	}
	if v, _ := state.Get("a"); v != "1" {
		t.Fatalf("a = %q", v)
	}
	if _, ok := state.Get("b"); ok {
		t.Fatal("uncommitted entry b was applied")
	}

	// A gap is rejected with a hint pointing at the missing index.
	resp = node.HandleAppendEntries(&AppendEntriesRequest{Term: 1, LeaderID: "n2", PrevLogIndex: 5, PrevLogTerm: 1})
	if resp.Success || resp.ConflictIndex != 4 {
		t.Fatalf("gap response = %+v", resp)
	}

	// New leader (term 2) overwrites the uncommitted entries from index 2.
	resp = node.HandleAppendEntries(&AppendEntriesRequest{
		Term: 2, LeaderID: "n3", PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []LogEntry{
			{Index: 2, Term: 2, Command: kvCmd(t, kv.Command{Op: kv.OpPut, Key: "b", Value: "2"})},
			{Index: 3, Term: 2, Command: kvCmd(t, kv.Command{Op: kv.OpPut, Key: "c", Value: "3"})},
		},
		LeaderCommit: 3,
	})
	if !resp.Success || resp.MatchIndex != 3 {
		t.Fatalf("overwrite response = %+v", resp)
	}
	if term, _ := store.TermAt(2); term != 2 {
		t.Fatalf("term at 2 = %d, want 2", term)
	}
	if v, _ := state.Get("b"); v != "2" {
		t.Fatalf("b after overwrite = %q", v)
	}
	if v, _ := state.Get("c"); v != "3" {
		t.Fatalf("c after overwrite = %q", v)
	}
	if st := node.Status(); st.CommitIndex != 3 || st.LastApplied != 3 {
		t.Fatalf("status = %+v", st)
	}

	// A mismatched PrevLogTerm is rejected with conflict hints.
	resp = node.HandleAppendEntries(&AppendEntriesRequest{Term: 2, LeaderID: "n3", PrevLogIndex: 2, PrevLogTerm: 1})
	if resp.Success {
		t.Fatal("accepted append with mismatched prev term")
	}
	if resp.ConflictTerm != 2 || resp.ConflictIndex != 2 {
		t.Fatalf("conflict hints = %+v", resp)
	}

	// Idempotent re-send of an already-matching entry succeeds and does not
	// re-apply the command.
	resp = node.HandleAppendEntries(&AppendEntriesRequest{
		Term: 2, LeaderID: "n3", PrevLogIndex: 1, PrevLogTerm: 1,
		Entries:      []LogEntry{{Index: 2, Term: 2, Command: kvCmd(t, kv.Command{Op: kv.OpPut, Key: "ignored", Value: "x"})}},
		LeaderCommit: 3,
	})
	if !resp.Success || resp.MatchIndex != 2 {
		t.Fatalf("idempotent append response = %+v", resp)
	}
	if _, ok := state.Get("ignored"); ok {
		t.Fatal("already-replicated entry was re-applied")
	}
	if v, _ := state.Get("b"); v != "2" {
		t.Fatalf("b changed after idempotent re-send: %q", v)
	}
}

func TestInstallSnapshotDirect(t *testing.T) {
	net := NewSimNetwork()
	store, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state := kv.New()
	node := newQuietNode(t, "n1", store, state, net.Transport("n1"), []string{"n1", "n2"}, 0)

	src := kv.New()
	src.Apply(1, kvCmd(t, kv.Command{Op: kv.OpPut, Key: "a", Value: "1"}))
	src.Apply(2, kvCmd(t, kv.Command{Op: kv.OpPut, Key: "b", Value: "2"}))
	snap, err := src.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	resp := node.HandleInstallSnapshot(&InstallSnapshotRequest{Term: 1, LeaderID: "n2", LastIncludedIndex: 5, LastIncludedTerm: 1, Data: snap})
	if resp.Term != 1 {
		t.Fatalf("install response = %+v", resp)
	}
	st := node.Status()
	if st.SnapshotIndex != 5 || st.CommitIndex != 5 || st.LastApplied != 5 || st.LastLogIndex != 5 {
		t.Fatalf("status after snapshot = %+v", st)
	}
	if v, _ := state.Get("a"); v != "1" {
		t.Fatalf("restored a = %q", v)
	}
	if v, _ := state.Get("b"); v != "2" {
		t.Fatalf("restored b = %q", v)
	}

	// An older snapshot must be ignored.
	resp = node.HandleInstallSnapshot(&InstallSnapshotRequest{Term: 1, LeaderID: "n2", LastIncludedIndex: 3, LastIncludedTerm: 1, Data: snap})
	if resp.Term != 1 || node.Status().SnapshotIndex != 5 {
		t.Fatalf("stale snapshot changed state: %+v, %+v", resp, node.Status())
	}
	// A stale-term snapshot is rejected.
	resp = node.HandleInstallSnapshot(&InstallSnapshotRequest{Term: 0, LeaderID: "n2", LastIncludedIndex: 9, LastIncludedTerm: 0, Data: snap})
	if resp.Term != 1 || node.Status().SnapshotIndex != 5 {
		t.Fatalf("stale term snapshot changed state: %+v, %+v", resp, node.Status())
	}
}

func TestCommitOnlyCurrentTermEntries(t *testing.T) {
	store, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.AppendEntries([]LogEntry{
		{Index: 1, Term: 1, Command: kvCmd(t, kv.Command{Op: kv.OpPut, Key: "old", Value: "1"})},
		{Index: 2, Term: 1, Command: kvCmd(t, kv.Command{Op: kv.OpPut, Key: "old2", Value: "2"})},
		{Index: 3, Term: 2, Command: kvCmd(t, kv.Command{Op: kv.OpPut, Key: "new", Value: "3"})},
	}); err != nil {
		t.Fatal(err)
	}
	state := kv.New()
	n := &Node{
		id:            "n1",
		role:          Leader,
		others:        []string{"n2"},
		store:         store,
		currentTerm:   2,
		matchIndex:    map[string]uint64{"n2": 2},
		waiters:       map[uint64]chan applyResult{},
		cfg:           Config{Logger: quietLogger(), ApplyFunc: state.Apply},
		snapshotIndex: 0,
	}
	// Entry 2 (term 1) is on a majority, but no term-2 entry is committed yet.
	n.advanceCommitLocked()
	if n.commitIndex != 0 {
		t.Fatalf("commitIndex = %d, want 0 when only old-term entries are replicated", n.commitIndex)
	}
	// Once the current-term entry 3 is on a majority, everything up to 3 commits.
	n.matchIndex["n2"] = 3
	n.advanceCommitLocked()
	if n.commitIndex != 3 || n.lastApplied != 3 {
		t.Fatalf("commitIndex=%d lastApplied=%d, want 3/3", n.commitIndex, n.lastApplied)
	}
	if _, ok := state.Get("new"); !ok {
		t.Fatal("current term entry not applied")
	}
	if v, _ := state.Get("old"); v != "1" {
		t.Fatalf("old entry not applied: %q", v)
	}
}

func TestFailoverAfterLeaderIsolated(t *testing.T) {
	c := newSimCluster(t, 3, defaultTestOpts())
	oldLeader := waitLeader(t, c.nodes, 3*time.Second)
	_, idx1, err := proposePut(t, oldLeader, "before", "yes", 2*time.Second)
	if err != nil {
		t.Fatalf("initial put: %v", err)
	}
	waitApplied(t, c.nodes, idx1, 2*time.Second)

	// Isolate the old leader from both followers.
	c.net.Isolate(oldLeader.id)

	majority := c.activeNodes(oldLeader.id)
	newLeader := waitLeader(t, majority, 3*time.Second)
	if newLeader.id == oldLeader.id {
		t.Fatal("isolated node remained leader")
	}
	if newLeader.node.Status().Term <= oldLeader.node.Status().Term {
		// oldLeader might have stepped down? It cannot while isolated, so its
		// term should be lower than the new leader's term.
		t.Fatalf("new leader term %d not greater than old leader term %d",
			newLeader.node.Status().Term, oldLeader.node.Status().Term)
	}

	// The old leader cannot commit or serve linearizable reads without a quorum.
	if res, _, err := proposePut(t, oldLeader, "ghost", "no", 150*time.Millisecond); err == nil {
		t.Fatalf("isolated leader committed a write: %+v", res)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := oldLeader.node.ReadIndex(ctx); err == nil {
		t.Fatal("isolated leader served a linearizable read")
	}

	// The majority keeps serving writes.
	res, idx2, err := proposePut(t, newLeader, "after", "yes", 2*time.Second)
	if err != nil || !res.OK {
		t.Fatalf("majority put: res=%+v err=%v", res, err)
	}
	waitApplied(t, majority, idx2, 2*time.Second)

	// Heal the partition; the old leader must step down and catch up.
	c.net.HealLink(oldLeader.id, newLeader.id)
	for _, sn := range majority {
		if sn.id != newLeader.id {
			c.net.HealLink(oldLeader.id, sn.id)
		}
	}
	waitApplied(t, c.nodes, idx2, 4*time.Second)
	waitCondition(t, 3*time.Second, "old leader steps down", func() bool {
		st := oldLeader.node.Status()
		return st.Role != Leader && st.LeaderID == newLeader.id
	})
	if v, ok := oldLeader.kv.Get("after"); !ok || v != "yes" {
		t.Fatalf("old leader did not catch up: %q, %v", v, ok)
	}
	if _, ok := oldLeader.kv.Get("ghost"); ok {
		t.Fatal("uncommitted ghost write appeared after heal")
	}
}

func TestPersistenceAcrossRestart(t *testing.T) {
	c := newSimCluster(t, 3, defaultTestOpts())
	leader := waitLeader(t, c.nodes, 3*time.Second)

	// Pick a follower and stop it before writing.
	var followerIdx, leaderIdx int
	for i, sn := range c.nodes {
		if sn.id == leader.id {
			leaderIdx = i
		} else {
			followerIdx = i
			break
		}
	}
	stoppedID := c.nodes[followerIdx].id
	c.nodes[followerIdx].stop()
	_ = leaderIdx

	_, idx, err := proposePut(t, leader, "restart-key", "value-1", 2*time.Second)
	if err != nil {
		t.Fatalf("put while follower down: %v", err)
	}
	waitApplied(t, c.activeNodes(), idx, 2*time.Second)

	restarted := c.restart(followerIdx)
	if restarted.id != stoppedID {
		t.Fatalf("restarted wrong node: %s", restarted.id)
	}
	waitApplied(t, c.nodes, idx, 4*time.Second)
	if v, ok := restarted.kv.Get("restart-key"); !ok || v != "value-1" {
		t.Fatalf("restarted follower value = %q, %v", v, ok)
	}
	if st := restarted.node.Status(); st.LeaderID == "" {
		t.Fatalf("restarted node has no leader: %+v", st)
	}
}

func TestSnapshotCompactionAndInstallSnapshot(t *testing.T) {
	opts := defaultTestOpts()
	opts.snapshotThreshold = 5
	c := newSimCluster(t, 3, opts)
	leader := waitLeader(t, c.nodes, 3*time.Second)

	var followerIdx int = -1
	for i, sn := range c.nodes {
		if sn.id != leader.id {
			followerIdx = i
			break
		}
	}
	lagging := c.nodes[followerIdx]
	c.net.Isolate(lagging.id)
	lagging.stop()

	// Write enough entries that the leader snapshots and compacts its log.
	var lastIdx uint64
	for i := 0; i < 12; i++ {
		res, idx, err := proposePut(t, leader, "snap"+string(rune('a'+i)), "v"+string(rune('0'+i%10)), 2*time.Second)
		if err != nil || !res.OK {
			t.Fatalf("put %d: res=%+v err=%v", i, res, err)
		}
		lastIdx = idx
	}
	waitApplied(t, c.activeNodes(), lastIdx, 3*time.Second)
	leaderStatus := leader.node.Status()
	if leaderStatus.SnapshotIndex == 0 {
		t.Fatalf("leader did not snapshot: %+v", leaderStatus)
	}
	if leaderStatus.LastLogIndex-leaderStatus.SnapshotIndex >= opts.snapshotThreshold+2 {
		t.Fatalf("log was not compacted: %+v", leaderStatus)
	}

	// Restart the lagging follower. Its log is behind the leader's snapshot, so
	// the leader must send InstallSnapshot and then catch it up.
	c.net.HealAll()
	restarted := c.restart(followerIdx)
	if restarted.id != lagging.id {
		t.Fatal("wrong node restarted")
	}
	waitApplied(t, c.nodes, lastIdx, 5*time.Second)
	st := restarted.node.Status()
	if st.SnapshotIndex < leaderStatus.SnapshotIndex {
		t.Fatalf("follower snapshot index %d < leader %d", st.SnapshotIndex, leaderStatus.SnapshotIndex)
	}
	for i := 0; i < 12; i++ {
		key := "snap" + string(rune('a'+i))
		want := "v" + string(rune('0'+i%10))
		if v, ok := restarted.kv.Get(key); !ok || v != want {
			t.Fatalf("follower missing %s=%q (got %q, %v)", key, want, v, ok)
		}
	}
}

func TestConcurrentProposals(t *testing.T) {
	c := newSimCluster(t, 3, defaultTestOpts())
	leader := waitLeader(t, c.nodes, 3*time.Second)

	const (
		workers = 6
		perWork = 8
	)
	var wg sync.WaitGroup
	errCh := make(chan error, workers*perWork)
	indexCh := make(chan uint64, workers*perWork)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWork; i++ {
				key := "c:" + string(rune('a'+w)) + ":" + string(rune('a'+i))
				res, idx, err := proposePut(t, leader, key, "v", 4*time.Second)
				if err != nil {
					errCh <- err
					continue
				}
				if !res.OK {
					errCh <- errors.New("put not ok: " + res.Error)
					continue
				}
				indexCh <- idx
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	close(indexCh)
	for err := range errCh {
		t.Fatalf("concurrent put failed: %v", err)
	}
	var maxIdx uint64
	count := 0
	for idx := range indexCh {
		count++
		if idx > maxIdx {
			maxIdx = idx
		}
	}
	if count != workers*perWork {
		t.Fatalf("completed %d writes, want %d", count, workers*perWork)
	}
	waitApplied(t, c.nodes, maxIdx, 5*time.Second)
	for _, sn := range c.nodes {
		if got := sn.kv.Len(); got != workers*perWork {
			t.Fatalf("%s has %d keys, want %d", sn.id, got, workers*perWork)
		}
	}
}

func TestApplyErrorsDoNotBlockReplication(t *testing.T) {
	c := newSimCluster(t, 3, defaultTestOpts())
	leader := waitLeader(t, c.nodes, 3*time.Second)
	raw := []byte(`{"op":"bogus","key":"x"}`)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, result, err := leader.node.Propose(ctx, raw)
	if err != nil {
		t.Fatalf("propose invalid command errored at raft layer: %v", err)
	}
	res, ok := result.(kv.Result)
	if !ok || res.OK {
		t.Fatalf("invalid command result = %+v (%T)", result, result)
	}
	// A valid command after a rejected one still commits.
	res2, idx, err := proposePut(t, leader, "good", "yes", 2*time.Second)
	if err != nil || !res2.OK {
		t.Fatalf("put after invalid command: %+v, %v", res2, err)
	}
	waitApplied(t, c.nodes, idx, 2*time.Second)
}

func TestCASThroughConsensus(t *testing.T) {
	c := newSimCluster(t, 3, defaultTestOpts())
	leader := waitLeader(t, c.nodes, 3*time.Second)
	create := "v1"
	res, _, err := proposeCommand(t, leader, kv.Command{Op: kv.OpCAS, Key: "cas", Value: create}, 2*time.Second)
	if err != nil || !res.OK {
		t.Fatalf("create CAS: %+v, %v", res, err)
	}
	wrong := "nope"
	next := "v2"
	res, _, err = proposeCommand(t, leader, kv.Command{Op: kv.OpCAS, Key: "cas", Old: &wrong, Value: next}, 2*time.Second)
	if err != nil {
		t.Fatalf("conflicting CAS errored: %v", err)
	}
	if res.OK || res.Error != "conflict" {
		t.Fatalf("conflicting CAS = %+v", res)
	}
	old := "v1"
	res, idx, err := proposeCommand(t, leader, kv.Command{Op: kv.OpCAS, Key: "cas", Old: &old, Value: next}, 2*time.Second)
	if err != nil || !res.OK {
		t.Fatalf("matching CAS: %+v, %v", res, err)
	}
	waitApplied(t, c.nodes, idx, 2*time.Second)
	for _, sn := range c.nodes {
		if v, _ := sn.kv.Get("cas"); v != "v2" {
			t.Fatalf("%s cas value = %q", sn.id, v)
		}
	}
}

func TestSimulatedDelayStillElectsAndReplicates(t *testing.T) {
	c := newSimCluster(t, 3, testOpts{election: 80 * time.Millisecond, heartbeat: 20 * time.Millisecond})
	c.net.SetDelay("n1", "n2", 3*time.Millisecond)
	c.net.SetDelay("n2", "n3", 3*time.Millisecond)
	c.net.SetDelay("n3", "n1", 3*time.Millisecond)
	leader := waitLeader(t, c.nodes, 4*time.Second)
	res, idx, err := proposePut(t, leader, "delayed", "ok", 3*time.Second)
	if err != nil || !res.OK {
		t.Fatalf("put: %+v, %v", res, err)
	}
	waitApplied(t, c.nodes, idx, 3*time.Second)
	for _, sn := range c.nodes {
		if v, ok := sn.kv.Get("delayed"); !ok || v != "ok" {
			t.Fatalf("%s missing delayed key", sn.id)
		}
	}
}

func TestStopUnblocksProposer(t *testing.T) {
	c := newSimCluster(t, 3, defaultTestOpts())
	leader := waitLeader(t, c.nodes, 3*time.Second)
	// Isolating the leader leaves it believing it is leader, but it cannot get
	// a quorum, so a proposal stays pending until the node is stopped.
	c.net.Isolate(leader.id)
	raw := kvCmd(t, kv.Command{Op: kv.OpPut, Key: "stop", Value: "x"})
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, _, err := leader.node.Propose(ctx, raw)
		done <- err
	}()
	time.Sleep(40 * time.Millisecond)
	leader.node.Stop()
	leader.stopped = true
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("proposal unexpectedly succeeded")
		}
		if !errors.Is(err, ErrStopped) && !errors.Is(err, ErrLeadershipLost) && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unexpected propose error after Stop: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Propose did not return after Stop")
	}
}

func TestStorageRoundTripRaw(t *testing.T) {
	// Keep bytes imported for future binary command tests and verify commands
	// survive storage without mutation.
	dir := t.TempDir()
	s, err := OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	cmdRaw := []byte{0x00, 0x01, 0xff, 'x'}
	if err := s.AppendEntries([]LogEntry{{Index: 1, Term: 1, Command: cmdRaw}}); err != nil {
		t.Fatal(err)
	}
	got, ok := s.EntryAt(1)
	if !ok || !bytes.Equal(got.Command, cmdRaw) {
		t.Fatalf("entry = %+v, %v", got, ok)
	}
	_ = s.Close()
}
