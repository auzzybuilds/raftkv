package server_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/auzzybuilds/raftkv/internal/kv"
	"github.com/auzzybuilds/raftkv/internal/raft"
	"github.com/auzzybuilds/raftkv/internal/server"
)

type httpNode struct {
	id     string
	url    string
	dir    string
	kv     *kv.Store
	node   *raft.Node
	srv    *http.Server
	ln     net.Listener
	closed bool
}

type httpCluster struct {
	t       *testing.T
	peers   map[string]string
	nodes   []*httpNode
	client  *http.Client
	peerIDs []string
}

func startHTTPCluster(t *testing.T, n int, snapshotThreshold uint64) *httpCluster {
	t.Helper()
	peers := make(map[string]string, n)
	ids := make([]string, n)
	listeners := make([]net.Listener, n)
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		listeners[i] = ln
		ids[i] = fmt.Sprintf("n%d", i+1)
		peers[ids[i]] = "http://" + ln.Addr().String()
	}
	c := &httpCluster{
		t:       t,
		peers:   peers,
		client:  &http.Client{Timeout: 10 * time.Second},
		peerIDs: ids,
	}
	quiet := log.New(io.Discard, "", 0)
	for i := 0; i < n; i++ {
		dir := t.TempDir()
		store, err := raft.OpenStore(dir)
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		state := kv.New()
		node, err := raft.NewNode(raft.Config{
			ID:                ids[i],
			Peers:             ids,
			Transport:         raft.NewHTTPTransport(peers),
			Store:             store,
			ApplyFunc:         state.Apply,
			SnapshotFunc:      state.Snapshot,
			RestoreFunc:       state.Restore,
			ElectionTimeout:   70 * time.Millisecond,
			HeartbeatInterval: 20 * time.Millisecond,
			SnapshotThreshold: snapshotThreshold,
			Logger:            quiet,
		})
		if err != nil {
			t.Fatalf("new node: %v", err)
		}
		api := server.New(server.Config{ID: ids[i], Peers: peers, Node: node, KV: state})
		httpSrv := &http.Server{Handler: api.Handler(), ReadHeaderTimeout: 5 * time.Second}
		hn := &httpNode{id: ids[i], url: peers[ids[i]], dir: dir, kv: state, node: node, srv: httpSrv, ln: listeners[i]}
		c.nodes = append(c.nodes, hn)
		go func() { _ = httpSrv.Serve(listeners[i]) }()
	}
	t.Cleanup(func() {
		for _, hn := range c.nodes {
			hn.stop()
		}
	})
	return c
}

func (hn *httpNode) stop() {
	if hn == nil || hn.closed {
		return
	}
	hn.closed = true
	_ = hn.srv.Close()
	hn.node.Stop()
}

type statusBody struct {
	ID            string `json:"id"`
	Role          string `json:"role"`
	Term          uint64 `json:"term"`
	LeaderID      string `json:"leader_id"`
	LeaderAddr    string `json:"leader_addr"`
	CommitIndex   uint64 `json:"commit_index"`
	LastApplied   uint64 `json:"last_applied"`
	SnapshotIndex uint64 `json:"snapshot_index"`
}

func (c *httpCluster) active() []*httpNode {
	var out []*httpNode
	for _, hn := range c.nodes {
		if !hn.closed {
			out = append(out, hn)
		}
	}
	return out
}

func (c *httpCluster) status(hn *httpNode) (statusBody, error) {
	var st statusBody
	resp, err := c.client.Get(hn.url + "/status")
	if err != nil {
		return st, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return st, fmt.Errorf("status %d", resp.StatusCode)
	}
	err = json.NewDecoder(resp.Body).Decode(&st)
	return st, err
}

func (c *httpCluster) waitLeader(timeout time.Duration) *httpNode {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leaders []*httpNode
		var dump []statusBody
		for _, hn := range c.active() {
			st, err := c.status(hn)
			if err != nil {
				continue
			}
			dump = append(dump, st)
			if st.Role == "leader" {
				leaders = append(leaders, hn)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("no single HTTP leader within %s", timeout)
	return nil
}

func (c *httpCluster) do(method, url string, body []byte, contentType string) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		return 0, nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, err
}

func (c *httpCluster) waitCond(timeout time.Duration, desc string, fn func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("condition not met within %s: %s", timeout, desc)
}

func TestHTTPClusterEndToEnd(t *testing.T) {
	c := startHTTPCluster(t, 3, 0)
	leader := c.waitLeader(4 * time.Second)

	// Find a follower that already knows the leader (so it can redirect).
	var follower *httpNode
	c.waitCond(3*time.Second, "follower knows leader", func() bool {
		for _, hn := range c.active() {
			if hn.id == leader.id {
				continue
			}
			st, err := c.status(hn)
			if err == nil && st.LeaderID == leader.id && st.LeaderAddr != "" {
				follower = hn
				return true
			}
		}
		return false
	})

	// PUT through a follower: the client follows the 307 redirect to the leader.
	code, body, err := c.do(http.MethodPut, follower.url+"/kv/greeting", []byte("hello"), "text/plain")
	if err != nil || code != http.StatusOK {
		t.Fatalf("PUT via follower: code=%d err=%v body=%s", code, err, body)
	}
	var putResp struct {
		Key   string `json:"key"`
		Value string `json:"value"`
		Index uint64 `json:"index"`
	}
	if err := json.Unmarshal(body, &putResp); err != nil || putResp.Value != "hello" || putResp.Index == 0 {
		t.Fatalf("PUT response = %s", body)
	}

	// GET through the follower, following the redirect.
	code, body, err = c.do(http.MethodGet, follower.url+"/kv/greeting", nil, "")
	if err != nil || code != http.StatusOK || string(body) != "hello" {
		t.Fatalf("GET via follower: code=%d err=%v body=%q", code, err, body)
	}
	code, _, _ = c.do(http.MethodGet, leader.url+"/kv/missing", nil, "")
	if code != http.StatusNotFound {
		t.Fatalf("GET missing: code=%d, want 404", code)
	}

	// CAS create-if-absent (old omitted), conflict, then matching swap.
	code, body, err = c.do(http.MethodPost, leader.url+"/kv/counter/cas", []byte(`{"new":"1"}`), "application/json")
	if err != nil || code != http.StatusOK {
		t.Fatalf("CAS create: code=%d err=%v body=%s", code, err, body)
	}
	code, body, _ = c.do(http.MethodPost, leader.url+"/kv/counter/cas", []byte(`{"old":"wrong","new":"2"}`), "application/json")
	if code != http.StatusConflict || !strings.Contains(string(body), `"value":"1"`) {
		t.Fatalf("CAS conflict: code=%d body=%s", code, body)
	}
	code, body, _ = c.do(http.MethodPost, leader.url+"/kv/counter/cas", []byte(`{"old":"1","new":"2"}`), "application/json")
	if code != http.StatusOK {
		t.Fatalf("CAS swap: code=%d body=%s", code, body)
	}
	code, body, _ = c.do(http.MethodDelete, leader.url+"/kv/greeting", nil, "")
	if code != http.StatusOK || !strings.Contains(string(body), `"deleted":true`) {
		t.Fatalf("DELETE: code=%d body=%s", code, body)
	}
	code, _, _ = c.do(http.MethodGet, leader.url+"/kv/greeting", nil, "")
	if code != http.StatusNotFound {
		t.Fatalf("GET after DELETE: code=%d, want 404", code)
	}

	// Health and snapshot endpoints.
	code, body, _ = c.do(http.MethodGet, leader.url+"/healthz", nil, "")
	if code != http.StatusOK || !strings.Contains(string(body), `"ok"`) {
		t.Fatalf("healthz: %d %s", code, body)
	}
	code, body, _ = c.do(http.MethodGet, leader.url+"/readyz", nil, "")
	if code != http.StatusOK || !strings.Contains(string(body), `"ready":true`) {
		t.Fatalf("readyz: %d %s", code, body)
	}
	code, body, _ = c.do(http.MethodPost, leader.url+"/admin/snapshot", nil, "")
	if code != http.StatusOK || !strings.Contains(string(body), "snapshot_index") {
		t.Fatalf("snapshot: %d %s", code, body)
	}

	// Wait until every node has applied the final state.
	c.waitCond(4*time.Second, "all nodes converge", func() bool {
		for _, hn := range c.active() {
			if v, ok := hn.kv.Get("counter"); !ok || v != "2" {
				return false
			}
			if _, ok := hn.kv.Get("greeting"); ok {
				return false
			}
		}
		return true
	})
}

func TestHTTPClusterLeaderFailover(t *testing.T) {
	c := startHTTPCluster(t, 3, 0)
	leader := c.waitLeader(4 * time.Second)

	code, body, err := c.do(http.MethodPut, leader.url+"/kv/failover", []byte("v1"), "text/plain")
	if err != nil || code != http.StatusOK {
		t.Fatalf("initial put: %d %v %s", code, err, body)
	}

	// Kill the leader. The two surviving nodes must elect a new leader.
	leader.stop()
	newLeader := c.waitLeader(5 * time.Second)
	if newLeader.id == leader.id {
		t.Fatal("stopped leader elected again")
	}
	remaining := c.active()
	if len(remaining) != 2 {
		t.Fatalf("active nodes = %d, want 2", len(remaining))
	}
	other := remaining[0]
	if other.id == newLeader.id {
		other = remaining[1]
	}
	code, body, err = c.do(http.MethodPut, newLeader.url+"/kv/failover", []byte("v2"), "text/plain")
	if err != nil || code != http.StatusOK {
		t.Fatalf("put after failover: %d %v %s", code, err, body)
	}
	code, body, err = c.do(http.MethodGet, other.url+"/kv/failover", nil, "")
	if err != nil || code != http.StatusOK || string(body) != "v2" {
		t.Fatalf("get via follower after failover: %d %v %q", code, err, body)
	}

	// Stop the other follower so only one node remains. Without a quorum it
	// must not commit and must report a timeout instead.
	other.stop()
	before, err := c.status(newLeader)
	if err != nil {
		t.Fatalf("status before minority write: %v", err)
	}
	code, body, err = c.do(http.MethodPut, newLeader.url+"/kv/minority", []byte("nope"), "text/plain")
	if err != nil {
		t.Fatalf("minority write request failed: %v", err)
	}
	if code != http.StatusGatewayTimeout && code != http.StatusServiceUnavailable {
		t.Fatalf("minority write: code=%d body=%s, want 504 or 503", code, body)
	}
	after, err := c.status(newLeader)
	if err != nil {
		t.Fatalf("status after minority write: %v", err)
	}
	if after.CommitIndex != before.CommitIndex {
		t.Fatalf("commit index advanced without quorum: %d -> %d", before.CommitIndex, after.CommitIndex)
	}
	if _, ok := newLeader.kv.Get("minority"); ok {
		t.Fatal("minority write was applied")
	}
}
