// Package server exposes the Raft node's HTTP API, Raft RPC endpoints and the
// key-value routes.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/auzzybuilds/raftkv/internal/kv"
	"github.com/auzzybuilds/raftkv/internal/raft"
)

// Config configures the HTTP server.
type Config struct {
	ID    string
	Peers map[string]string // node ID -> base URL, including this node
	Node  *raft.Node
	KV    *kv.Store
}

// Server is the raftkv HTTP surface.
type Server struct {
	cfg   Config
	node  *raft.Node
	kv    *kv.Store
	peers map[string]string
	mux   *http.ServeMux
}

const (
	maxCommandBody  = 1 << 20 // 1 MiB
	maxSnapshotBody = 64 << 20
)

// New creates a Server and registers its routes.
func New(cfg Config) *Server {
	peers := make(map[string]string, len(cfg.Peers))
	for k, v := range cfg.Peers {
		peers[k] = strings.TrimRight(v, "/")
	}
	s := &Server{cfg: cfg, node: cfg.Node, kv: cfg.KV, peers: peers, mux: http.NewServeMux()}

	// Client API.
	s.mux.HandleFunc("GET /kv/{key}", s.handleGet)
	s.mux.HandleFunc("PUT /kv/{key}", s.handlePut)
	s.mux.HandleFunc("DELETE /kv/{key}", s.handleDelete)
	s.mux.HandleFunc("POST /kv/{key}/cas", s.handleCAS)
	s.mux.HandleFunc("GET /status", s.handleStatus)
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /readyz", s.handleReadyz)
	s.mux.HandleFunc("POST /admin/snapshot", s.handleSnapshot)

	// Internal Raft RPCs.
	s.mux.HandleFunc("POST "+raft.PathRequestVote, s.handleRequestVote)
	s.mux.HandleFunc("POST "+raft.PathAppendEntries, s.handleAppendEntries)
	s.mux.HandleFunc("POST "+raft.PathInstallSnapshot, s.handleInstallSnapshot)

	return s
}

// Handler returns the HTTP handler.
func (s *Server) Handler() http.Handler { return s.mux }

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// redirectOrUnavailable sends the client to the known leader. It returns true
// when it has written a response and the handler should stop.
func (s *Server) redirectOrUnavailable(w http.ResponseWriter, r *http.Request, leaderID string) bool {
	if leaderID != "" && leaderID != s.cfg.ID {
		if base, ok := s.peers[leaderID]; ok {
			http.Redirect(w, r, base+r.URL.RequestURI(), http.StatusTemporaryRedirect)
			return true
		}
	}
	w.Header().Set("X-Leader-ID", leaderID)
	writeJSON(w, http.StatusServiceUnavailable, map[string]any{
		"error":     "no leader available",
		"leader_id": leaderID,
	})
	return true
}

func (s *Server) handleNodeError(w http.ResponseWriter, r *http.Request, err error) {
	var notLeader *raft.NotLeaderError
	switch {
	case errors.As(err, &notLeader):
		s.redirectOrUnavailable(w, r, notLeader.LeaderID)
	case errors.Is(err, context.DeadlineExceeded):
		writeJSON(w, http.StatusGatewayTimeout, map[string]any{"error": "timed out waiting for a leader quorum"})
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
	}
}

func (s *Server) requireLeader(w http.ResponseWriter, r *http.Request) bool {
	status := s.node.Status()
	if status.Role == raft.Leader {
		return true
	}
	s.redirectOrUnavailable(w, r, status.LeaderID)
	return false
}

func (s *Server) propose(r *http.Request, cmd kv.Command) (uint64, any, error) {
	raw, err := json.Marshal(cmd)
	if err != nil {
		return 0, nil, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	return s.node.Propose(ctx, raw)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	if !s.requireLeader(w, r) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if _, err := s.node.ReadIndex(ctx); err != nil {
		s.handleNodeError(w, r, err)
		return
	}
	key := r.PathValue("key")
	value, ok := s.kv.Get(key)
	if !ok {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, value)
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	if !s.requireLeader(w, r) {
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxCommandBody))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "request body too large"})
		return
	}
	key := r.PathValue("key")
	idx, result, err := s.propose(r, kv.Command{Op: kv.OpPut, Key: key, Value: string(body)})
	if err != nil {
		s.handleNodeError(w, r, err)
		return
	}
	res, _ := result.(kv.Result)
	if !res.OK {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": res.Error})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"key": key, "value": res.Value, "index": idx})
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	if !s.requireLeader(w, r) {
		return
	}
	key := r.PathValue("key")
	idx, result, err := s.propose(r, kv.Command{Op: kv.OpDelete, Key: key})
	if err != nil {
		s.handleNodeError(w, r, err)
		return
	}
	res, _ := result.(kv.Result)
	writeJSON(w, http.StatusOK, map[string]any{"key": key, "deleted": res.Found, "index": idx})
}

func (s *Server) handleCAS(w http.ResponseWriter, r *http.Request) {
	if !s.requireLeader(w, r) {
		return
	}
	var req struct {
		Old *string `json:"old"`
		New *string `json:"new"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxCommandBody)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON body"})
		return
	}
	if req.New == nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "new value is required"})
		return
	}
	key := r.PathValue("key")
	idx, result, err := s.propose(r, kv.Command{Op: kv.OpCAS, Key: key, Value: *req.New, Old: req.Old})
	if err != nil {
		s.handleNodeError(w, r, err)
		return
	}
	res, _ := result.(kv.Result)
	if !res.OK {
		writeJSON(w, http.StatusConflict, map[string]any{
			"error":  res.Error,
			"exists": res.Found,
			"value":  res.Value,
			"index":  idx,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"key": key, "value": res.Value, "index": idx})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	status := s.node.Status()
	writeJSON(w, http.StatusOK, struct {
		*raft.Status
		LeaderAddr string `json:"leader_addr,omitempty"`
	}{Status: &status, LeaderAddr: s.peers[status.LeaderID]})
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "id": s.cfg.ID})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	status := s.node.Status()
	ready := status.Role == raft.Leader || status.LeaderID != ""
	code := http.StatusOK
	if !ready {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]any{"ready": ready, "role": status.Role, "leader_id": status.LeaderID})
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	idx := s.node.TakeSnapshot()
	writeJSON(w, http.StatusOK, map[string]any{"snapshot_index": idx})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, limit int64, out any) bool {
	if r.Body == nil {
		http.Error(w, "empty body", http.StatusBadRequest)
		return false
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	if err := dec.Decode(out); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func (s *Server) handleRequestVote(w http.ResponseWriter, r *http.Request) {
	var req raft.RequestVoteRequest
	if !decodeJSON(w, r, maxCommandBody, &req) {
		return
	}
	writeJSON(w, http.StatusOK, s.node.HandleRequestVote(&req))
}

func (s *Server) handleAppendEntries(w http.ResponseWriter, r *http.Request) {
	var req raft.AppendEntriesRequest
	if !decodeJSON(w, r, maxCommandBody, &req) {
		return
	}
	writeJSON(w, http.StatusOK, s.node.HandleAppendEntries(&req))
}

func (s *Server) handleInstallSnapshot(w http.ResponseWriter, r *http.Request) {
	var req raft.InstallSnapshotRequest
	if !decodeJSON(w, r, maxSnapshotBody, &req) {
		return
	}
	writeJSON(w, http.StatusOK, s.node.HandleInstallSnapshot(&req))
}
