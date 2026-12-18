// Package kv implements the deterministic key-value state machine replicated by Raft.
package kv

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// Op identifies a replicated command.
const (
	OpPut    = "put"
	OpDelete = "delete"
	OpCAS    = "cas"
)

// Command is a state machine command stored in the Raft log.
type Command struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
	// Old is the expected current value for CAS. A nil Old means the key must not exist.
	Old *string `json:"old,omitempty"`
}

// Result is the deterministic outcome of applying a command.
type Result struct {
	OK    bool   `json:"ok"`
	Found bool   `json:"found,omitempty"`
	Value string `json:"value,omitempty"`
	Error string `json:"error,omitempty"`
}

// Store is an in-memory key-value map driven only by committed log entries.
// Apply is idempotent per log index, so replaying an entry never changes state twice.
type Store struct {
	mu        sync.RWMutex
	data      map[string]string
	lastIndex uint64
}

// New returns an empty store.
func New() *Store {
	return &Store{data: make(map[string]string)}
}

// Apply executes the command at log index. Applying an index at or below the last
// applied index is a no-op, which makes snapshot replay and retries safe.
func (s *Store) Apply(index uint64, raw []byte) any {
	var cmd Command
	if err := json.Unmarshal(raw, &cmd); err != nil {
		return Result{OK: false, Error: "invalid command: " + err.Error()}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if index <= s.lastIndex {
		return Result{OK: true}
	}
	var res Result
	switch cmd.Op {
	case OpPut:
		if cmd.Key == "" {
			res = Result{OK: false, Error: "key is required"}
			break
		}
		s.data[cmd.Key] = cmd.Value
		res = Result{OK: true, Value: cmd.Value}
	case OpDelete:
		_, found := s.data[cmd.Key]
		delete(s.data, cmd.Key)
		res = Result{OK: true, Found: found}
	case OpCAS:
		if cmd.Key == "" {
			res = Result{OK: false, Error: "key is required"}
			break
		}
		current, found := s.data[cmd.Key]
		switch {
		case cmd.Old == nil && found:
			res = Result{OK: false, Found: true, Value: current, Error: "conflict"}
		case cmd.Old != nil && !found:
			res = Result{OK: false, Found: false, Error: "conflict"}
		case cmd.Old != nil && current != *cmd.Old:
			res = Result{OK: false, Found: true, Value: current, Error: "conflict"}
		default:
			s.data[cmd.Key] = cmd.Value
			res = Result{OK: true, Value: cmd.Value}
		}
	default:
		res = Result{OK: false, Error: fmt.Sprintf("unknown op %q", cmd.Op)}
	}
	s.lastIndex = index
	return res
}

// Get returns the current value for a key. It must only be called after the
// read has been linearized through Raft (or on a follower for diagnostics).
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// Keys returns the sorted list of keys. Used by tests and diagnostics.
func (s *Store) Keys() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// Len returns the number of keys.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Snapshot serializes the full state deterministically.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.Marshal(struct {
		Data      map[string]string `json:"data"`
		LastIndex uint64            `json:"last_index"`
	}{Data: s.data, LastIndex: s.lastIndex})
}

// Restore replaces the state with a snapshot produced by Snapshot.
func (s *Store) Restore(raw []byte) error {
	if len(raw) == 0 {
		return nil
	}
	var snap struct {
		Data      map[string]string `json:"data"`
		LastIndex uint64            `json:"last_index"`
	}
	if err := json.Unmarshal(raw, &snap); err != nil {
		return err
	}
	if snap.Data == nil {
		snap.Data = make(map[string]string)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = snap.Data
	s.lastIndex = snap.LastIndex
	return nil
}

// ErrNotFound is returned by helpers that require an existing key.
var ErrNotFound = errors.New("key not found")
