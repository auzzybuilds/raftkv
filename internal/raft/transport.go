package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"time"
)

// Transport sends Raft RPCs to peers. Implementations must be safe for
// concurrent use.
type Transport interface {
	SendRequestVote(ctx context.Context, peerID string, req *RequestVoteRequest) (*RequestVoteResponse, error)
	SendAppendEntries(ctx context.Context, peerID string, req *AppendEntriesRequest) (*AppendEntriesResponse, error)
	SendInstallSnapshot(ctx context.Context, peerID string, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error)
}

// RPC paths exposed by the node's HTTP server.
const (
	PathRequestVote     = "/raft/request-vote"
	PathAppendEntries   = "/raft/append-entries"
	PathInstallSnapshot = "/raft/install-snapshot"
)

// HTTPTransport sends Raft RPCs as JSON over HTTP.
type HTTPTransport struct {
	Client *http.Client
	peers  map[string]string
}

// NewHTTPTransport creates a transport from a peer ID to base URL map.
func NewHTTPTransport(peers map[string]string) *HTTPTransport {
	cp := make(map[string]string, len(peers))
	for id, addr := range peers {
		cp[id] = addr
	}
	return &HTTPTransport{Client: &http.Client{Timeout: 2 * time.Second}, peers: cp}
}

func (t *HTTPTransport) post(ctx context.Context, peerID, path string, req, out any) error {
	base, ok := t.peers[peerID]
	if !ok {
		return fmt.Errorf("unknown peer %q", peerID)
	}
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := t.Client.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("rpc %s to %s: status %d: %s", path, peerID, resp.StatusCode, string(raw))
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// SendRequestVote implements Transport.
func (t *HTTPTransport) SendRequestVote(ctx context.Context, peerID string, req *RequestVoteRequest) (*RequestVoteResponse, error) {
	var resp RequestVoteResponse
	if err := t.post(ctx, peerID, PathRequestVote, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// SendAppendEntries implements Transport.
func (t *HTTPTransport) SendAppendEntries(ctx context.Context, peerID string, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	var resp AppendEntriesResponse
	if err := t.post(ctx, peerID, PathAppendEntries, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// SendInstallSnapshot implements Transport.
func (t *HTTPTransport) SendInstallSnapshot(ctx context.Context, peerID string, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error) {
	var resp InstallSnapshotResponse
	if err := t.post(ctx, peerID, PathInstallSnapshot, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ErrPartitioned is returned by the simulated transport when a link is cut.
var ErrPartitioned = errors.New("network partition")

// SimNetwork is an in-process network for deterministic tests. It supports
// symmetric link cuts between any pair of nodes.
type SimNetwork struct {
	mu     sync.RWMutex
	nodes  map[string]*Node
	cut    map[string]map[string]bool
	delays map[string]map[string]time.Duration
}

// NewSimNetwork returns an empty simulated network.
func NewSimNetwork() *SimNetwork {
	return &SimNetwork{
		nodes:  make(map[string]*Node),
		cut:    make(map[string]map[string]bool),
		delays: make(map[string]map[string]time.Duration),
	}
}

// Register adds a node to the network.
func (n *SimNetwork) Register(node *Node) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nodes[node.ID()] = node
}

// CutLink blocks traffic in both directions between a and b.
func (n *SimNetwork) CutLink(a, b string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.setCutLocked(a, b, true)
	n.setCutLocked(b, a, true)
}

// HealLink restores traffic between a and b.
func (n *SimNetwork) HealLink(a, b string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.setCutLocked(a, b, false)
	n.setCutLocked(b, a, false)
}

// Isolate blocks all traffic to and from id.
func (n *SimNetwork) Isolate(id string) {
	n.mu.Lock()
	peers := make([]string, 0, len(n.nodes))
	for p := range n.nodes {
		peers = append(peers, p)
	}
	n.mu.Unlock()
	for _, p := range peers {
		if p != id {
			n.CutLink(id, p)
		}
	}
}

// HealAll restores all links.
func (n *SimNetwork) HealAll() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut = make(map[string]map[string]bool)
}

// SetDelay sets a one-way delay for calls from a to b.
func (n *SimNetwork) SetDelay(a, b string, d time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.delays[a] == nil {
		n.delays[a] = make(map[string]time.Duration)
	}
	n.delays[a][b] = d
}

func (n *SimNetwork) setCutLocked(a, b string, v bool) {
	if n.cut[a] == nil {
		n.cut[a] = make(map[string]bool)
	}
	if v {
		n.cut[a][b] = true
	} else {
		delete(n.cut[a], b)
	}
}

func (n *SimNetwork) target(from, to string) (*Node, time.Duration, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.cut[from][to] {
		return nil, 0, ErrPartitioned
	}
	node, ok := n.nodes[to]
	if !ok {
		return nil, 0, fmt.Errorf("unknown node %q", to)
	}
	return node, n.delays[from][to], nil
}

// Transport returns a Transport bound to the given sender.
func (n *SimNetwork) Transport(from string) Transport {
	return &simTransport{net: n, from: from}
}

// ConnectedPeers returns the IDs reachable from id (for tests).
func (n *SimNetwork) ConnectedPeers(id string) []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	var out []string
	for p := range n.nodes {
		if p != id && !n.cut[id][p] {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

type simTransport struct {
	net  *SimNetwork
	from string
}

func (t *simTransport) wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (t *simTransport) SendRequestVote(ctx context.Context, peerID string, req *RequestVoteRequest) (*RequestVoteResponse, error) {
	target, delay, err := t.net.target(t.from, peerID)
	if err != nil {
		return nil, err
	}
	if err := t.wait(ctx, delay); err != nil {
		return nil, err
	}
	return target.HandleRequestVote(req), nil
}

func (t *simTransport) SendAppendEntries(ctx context.Context, peerID string, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	target, delay, err := t.net.target(t.from, peerID)
	if err != nil {
		return nil, err
	}
	if err := t.wait(ctx, delay); err != nil {
		return nil, err
	}
	return target.HandleAppendEntries(req), nil
}

func (t *simTransport) SendInstallSnapshot(ctx context.Context, peerID string, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error) {
	target, delay, err := t.net.target(t.from, peerID)
	if err != nil {
		return nil, err
	}
	if err := t.wait(ctx, delay); err != nil {
		return nil, err
	}
	return target.HandleInstallSnapshot(req), nil
}
