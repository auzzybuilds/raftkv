package raft

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"testing"
	"time"

	"github.com/verkstaddev/raftkv/internal/kv"
)

type testOpts struct {
	election          time.Duration
	heartbeat         time.Duration
	snapshotThreshold uint64
}

type simNode struct {
	id      string
	dir     string
	kv      *kv.Store
	node    *Node
	stopped bool
}

type simCluster struct {
	t     *testing.T
	net   *SimNetwork
	peers []string
	nodes []*simNode
	opts  testOpts
}

func quietLogger() *log.Logger { return log.New(io.Discard, "", 0) }

func defaultTestOpts() testOpts {
	return testOpts{election: 40 * time.Millisecond, heartbeat: 12 * time.Millisecond}
}

func newSimCluster(t *testing.T, n int, opts testOpts) *simCluster {
	t.Helper()
	if opts.election == 0 {
		opts.election = 40 * time.Millisecond
	}
	if opts.heartbeat == 0 {
		opts.heartbeat = 12 * time.Millisecond
	}
	net := NewSimNetwork()
	peers := make([]string, n)
	for i := range peers {
		peers[i] = fmt.Sprintf("n%d", i+1)
	}
	c := &simCluster{t: t, net: net, peers: peers, opts: opts}
	for i := 0; i < n; i++ {
		c.nodes = append(c.nodes, c.startNode(i))
	}
	t.Cleanup(func() {
		for _, sn := range c.nodes {
			sn.stop()
		}
	})
	return c
}

func (c *simCluster) startNode(i int) *simNode {
	dir := c.t.TempDir()
	store, err := OpenStore(dir)
	if err != nil {
		c.t.Fatalf("open store: %v", err)
	}
	state := kv.New()
	node, err := NewNode(Config{
		ID:                c.peers[i],
		Peers:             c.peers,
		Transport:         c.net.Transport(c.peers[i]),
		Store:             store,
		ApplyFunc:         state.Apply,
		SnapshotFunc:      state.Snapshot,
		RestoreFunc:       state.Restore,
		ElectionTimeout:   c.opts.election,
		HeartbeatInterval: c.opts.heartbeat,
		SnapshotThreshold: c.opts.snapshotThreshold,
		Logger:            quietLogger(),
	})
	if err != nil {
		c.t.Fatalf("new node: %v", err)
	}
	sn := &simNode{id: c.peers[i], dir: dir, kv: state, node: node}
	c.net.Register(node)
	return sn
}

func (sn *simNode) stop() {
	if sn == nil || sn.stopped {
		return
	}
	sn.stopped = true
	sn.node.Stop()
}

// restart stops node i if needed and starts a new node from the same data dir.
func (c *simCluster) restart(i int) *simNode {
	c.t.Helper()
	old := c.nodes[i]
	old.stop()
	dir := old.dir
	store, err := OpenStore(dir)
	if err != nil {
		c.t.Fatalf("reopen store: %v", err)
	}
	state := kv.New()
	node, err := NewNode(Config{
		ID:                c.peers[i],
		Peers:             c.peers,
		Transport:         c.net.Transport(c.peers[i]),
		Store:             store,
		ApplyFunc:         state.Apply,
		SnapshotFunc:      state.Snapshot,
		RestoreFunc:       state.Restore,
		ElectionTimeout:   c.opts.election,
		HeartbeatInterval: c.opts.heartbeat,
		SnapshotThreshold: c.opts.snapshotThreshold,
		Logger:            quietLogger(),
	})
	if err != nil {
		c.t.Fatalf("restart node: %v", err)
	}
	fresh := &simNode{id: c.peers[i], dir: dir, kv: state, node: node}
	c.net.Register(node)
	c.nodes[i] = fresh
	return fresh
}

func (c *simCluster) activeNodes(exclude ...string) []*simNode {
	skip := map[string]bool{}
	for _, id := range exclude {
		skip[id] = true
	}
	var out []*simNode
	for _, sn := range c.nodes {
		if sn.stopped || skip[sn.id] {
			continue
		}
		out = append(out, sn)
	}
	return out
}

func waitLeader(t *testing.T, nodes []*simNode, timeout time.Duration) *simNode {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leaders []*simNode
		for _, sn := range nodes {
			if sn.stopped {
				continue
			}
			st := sn.node.Status()
			if st.Role == Leader {
				leaders = append(leaders, sn)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(5 * time.Millisecond)
	}
	var dump []Status
	for _, sn := range nodes {
		if !sn.stopped {
			dump = append(dump, sn.node.Status())
		}
	}
	t.Fatalf("no single leader within %s: %+v", timeout, dump)
	return nil
}

func proposePut(t *testing.T, sn *simNode, key, value string, timeout time.Duration) (kv.Result, uint64, error) {
	t.Helper()
	raw, err := json.Marshal(kv.Command{Op: kv.OpPut, Key: key, Value: value})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	idx, result, err := sn.node.Propose(ctx, raw)
	if err != nil {
		return kv.Result{}, idx, err
	}
	res, ok := result.(kv.Result)
	if !ok {
		t.Fatalf("propose result type = %T", result)
	}
	return res, idx, nil
}

func proposeCommand(t *testing.T, sn *simNode, cmd kv.Command, timeout time.Duration) (kv.Result, uint64, error) {
	t.Helper()
	raw, err := json.Marshal(cmd)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	idx, result, err := sn.node.Propose(ctx, raw)
	if err != nil {
		return kv.Result{}, idx, err
	}
	res, _ := result.(kv.Result)
	return res, idx, nil
}

func waitApplied(t *testing.T, nodes []*simNode, index uint64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ok := true
		for _, sn := range nodes {
			if sn.stopped {
				continue
			}
			if sn.node.Status().LastApplied < index {
				ok = false
				break
			}
		}
		if ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	var dump []Status
	for _, sn := range nodes {
		if !sn.stopped {
			dump = append(dump, sn.node.Status())
		}
	}
	t.Fatalf("nodes did not apply index %d within %s: %+v", index, timeout, dump)
}

func waitCondition(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %s", timeout, desc)
}

func newQuietNode(t *testing.T, id string, store *Store, state *kv.Store, transport Transport, peers []string, election time.Duration) *Node {
	t.Helper()
	if election == 0 {
		election = time.Hour // keep manual RPC tests from timing out into elections
	}
	node, err := NewNode(Config{
		ID:              id,
		Peers:           peers,
		Transport:       transport,
		Store:           store,
		ApplyFunc:       state.Apply,
		SnapshotFunc:    state.Snapshot,
		RestoreFunc:     state.Restore,
		ElectionTimeout: election,
		Logger:          quietLogger(),
	})
	if err != nil {
		t.Fatalf("new node: %v", err)
	}
	t.Cleanup(node.Stop)
	return node
}
