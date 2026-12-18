package raft

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Meta is durable Raft metadata. It is fsynced before a node answers any RPC
// that depends on a term or vote change.
type Meta struct {
	CurrentTerm   uint64 `json:"current_term"`
	VotedFor      string `json:"voted_for"`
	SnapshotIndex uint64 `json:"snapshot_index"`
	SnapshotTerm  uint64 `json:"snapshot_term"`
}

type snapshotFile struct {
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
	Data              []byte `json:"data"`
}

// Store is a durable Raft log with snapshot support.
//
// Directory layout:
//
//	meta.json     term, vote and snapshot position (atomic replace + fsync)
//	snapshot.json last state machine snapshot (atomic replace + fsync)
//	entries.wal   append-only JSON lines of log entries (fsync on append)
//
// AppendEntries is O(new entries) rather than rewriting the whole log. Conflict
// truncation and snapshot compaction rewrite the WAL atomically.
type Store struct {
	mu           sync.Mutex
	dir          string
	meta         Meta
	snapshotData []byte
	entries      []LogEntry // entries[i].Index == meta.SnapshotIndex+1+i
	wal          *os.File
}

const (
	metaFile     = "meta.json"
	snapshotName = "snapshot.json"
	walFile      = "entries.wal"
)

// OpenStore opens or creates a durable store in dir.
func OpenStore(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{dir: dir}

	if raw, err := os.ReadFile(filepath.Join(dir, metaFile)); err == nil {
		if err := json.Unmarshal(raw, &s.meta); err != nil {
			return nil, fmt.Errorf("read meta: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}

	if raw, err := os.ReadFile(filepath.Join(dir, snapshotName)); err == nil {
		var snap snapshotFile
		if err := json.Unmarshal(raw, &snap); err != nil {
			return nil, fmt.Errorf("read snapshot: %w", err)
		}
		s.snapshotData = snap.Data
		if s.meta.SnapshotIndex == 0 && snap.LastIncludedIndex > 0 {
			s.meta.SnapshotIndex = snap.LastIncludedIndex
			s.meta.SnapshotTerm = snap.LastIncludedTerm
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}

	if err := s.loadWAL(); err != nil {
		return nil, err
	}
	// Rewriting on load drops any torn tail and keeps the WAL contiguous.
	if err := s.rewriteWALLocked(); err != nil {
		return nil, err
	}
	return s, nil
}

// loadWAL reads contiguous entries after the snapshot. It stops at the first
// invalid or out-of-sequence line, which repairs a torn final append.
func (s *Store) loadWAL() error {
	f, err := os.Open(filepath.Join(s.dir, walFile))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	reader := bufio.NewReader(f)
	expected := s.meta.SnapshotIndex + 1
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			var e LogEntry
			if jerr := json.Unmarshal(line, &e); jerr != nil {
				break
			}
			if e.Index != expected {
				if e.Index <= s.meta.SnapshotIndex {
					// Old pre-snapshot line; skip it.
					if err == io.EOF {
						break
					}
					continue
				}
				break
			}
			s.entries = append(s.entries, e)
			expected++
		}
		if err != nil {
			break
		}
	}
	return nil
}

// Close releases the WAL file handle.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wal != nil {
		err := s.wal.Close()
		s.wal = nil
		return err
	}
	return nil
}

// Meta returns the current durable metadata.
func (s *Store) Meta() Meta {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.meta
}

// SaveMeta persists the current term and votedFor. Snapshot fields are kept.
func (s *Store) SaveMeta(currentTerm uint64, votedFor string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.meta.CurrentTerm = currentTerm
	s.meta.VotedFor = votedFor
	return s.writeMetaLocked()
}

// Snapshot returns the latest snapshot bytes and its position.
func (s *Store) Snapshot() ([]byte, uint64, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data := append([]byte(nil), s.snapshotData...)
	return data, s.meta.SnapshotIndex, s.meta.SnapshotTerm
}

// SaveSnapshot writes a snapshot and compacts the log up to lastIndex.
func (s *Store) SaveSnapshot(lastIndex, lastTerm uint64, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lastIndex <= s.meta.SnapshotIndex {
		return nil
	}
	snap := snapshotFile{LastIncludedIndex: lastIndex, LastIncludedTerm: lastTerm, Data: data}
	if err := writeJSONAtomic(filepath.Join(s.dir, snapshotName), snap); err != nil {
		return err
	}
	s.snapshotData = append([]byte(nil), data...)
	s.meta.SnapshotIndex = lastIndex
	s.meta.SnapshotTerm = lastTerm
	if err := s.writeMetaLocked(); err != nil {
		return err
	}
	// Drop entries at or below the snapshot index.
	kept := make([]LogEntry, 0, len(s.entries))
	for _, e := range s.entries {
		if e.Index > lastIndex {
			kept = append(kept, e)
		}
	}
	s.entries = kept
	return s.rewriteWALLocked()
}

// LastIndex returns the last log index, including the snapshot position.
func (s *Store) LastIndex() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.entries) > 0 {
		return s.entries[len(s.entries)-1].Index
	}
	return s.meta.SnapshotIndex
}

// LastTerm returns the term of the last log index, or the snapshot term.
func (s *Store) LastTerm() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.entries) > 0 {
		return s.entries[len(s.entries)-1].Term
	}
	return s.meta.SnapshotTerm
}

// TermAt returns the term of the entry at index, if the index is available.
func (s *Store) TermAt(index uint64) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index == 0 {
		return 0, true
	}
	if index == s.meta.SnapshotIndex {
		return s.meta.SnapshotTerm, true
	}
	if index < s.meta.SnapshotIndex {
		return 0, false
	}
	pos := int(index - s.meta.SnapshotIndex - 1)
	if pos < 0 || pos >= len(s.entries) {
		return 0, false
	}
	return s.entries[pos].Term, true
}

// EntryAt returns the entry at index, if it is still in the log.
func (s *Store) EntryAt(index uint64) (LogEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index <= s.meta.SnapshotIndex {
		return LogEntry{}, false
	}
	pos := int(index - s.meta.SnapshotIndex - 1)
	if pos < 0 || pos >= len(s.entries) {
		return LogEntry{}, false
	}
	return cloneEntry(s.entries[pos]), true
}

// EntriesFrom returns up to maxEntries entries starting at start (inclusive),
// skipping anything covered by the snapshot. maxEntries <= 0 means no limit.
func (s *Store) EntriesFrom(start uint64, maxEntries int) []LogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	if start <= s.meta.SnapshotIndex {
		start = s.meta.SnapshotIndex + 1
	}
	pos := int(start - s.meta.SnapshotIndex - 1)
	if pos < 0 || pos >= len(s.entries) {
		return nil
	}
	end := len(s.entries)
	if maxEntries > 0 && pos+maxEntries < end {
		end = pos + maxEntries
	}
	out := make([]LogEntry, 0, end-pos)
	for _, e := range s.entries[pos:end] {
		out = append(out, cloneEntry(e))
	}
	return out
}

// AppendEntries appends contiguous entries at the end of the log and fsyncs.
// Entries with an index at or below the existing log are skipped; a gap is an error.
func (s *Store) AppendEntries(entries []LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	expected := s.meta.SnapshotIndex + uint64(len(s.entries)) + 1
	pending := make([]LogEntry, 0, len(entries))
	for _, e := range entries {
		if e.Index < expected {
			continue
		}
		if e.Index != expected {
			return fmt.Errorf("raft store: non-contiguous append: got index %d, want %d", e.Index, expected)
		}
		e = cloneEntry(e)
		s.entries = append(s.entries, e)
		pending = append(pending, e)
		expected++
	}
	if len(pending) == 0 {
		return nil
	}
	if s.wal == nil {
		if err := s.openWALLocked(); err != nil {
			return err
		}
	}
	for _, e := range pending {
		line, err := json.Marshal(e)
		if err != nil {
			return err
		}
		if _, err := s.wal.Write(append(line, '\n')); err != nil {
			return err
		}
	}
	return s.wal.Sync()
}

// TruncateFrom removes entries with index >= from and rewrites the WAL.
func (s *Store) TruncateFrom(from uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if from <= s.meta.SnapshotIndex {
		return nil
	}
	pos := int(from - s.meta.SnapshotIndex - 1)
	if pos >= len(s.entries) {
		return nil
	}
	if pos < 0 {
		pos = 0
	}
	s.entries = append([]LogEntry(nil), s.entries[:pos]...)
	return s.rewriteWALLocked()
}

func (s *Store) writeMetaLocked() error {
	return writeJSONAtomic(filepath.Join(s.dir, metaFile), s.meta)
}

func (s *Store) openWALLocked() error {
	f, err := os.OpenFile(filepath.Join(s.dir, walFile), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	s.wal = f
	return nil
}

func (s *Store) rewriteWALLocked() error {
	if s.wal != nil {
		_ = s.wal.Close()
		s.wal = nil
	}
	tmp := filepath.Join(s.dir, walFile+".tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	writer := bufio.NewWriter(f)
	for _, e := range s.entries {
		line, err := json.Marshal(e)
		if err != nil {
			f.Close()
			return err
		}
		if _, err := writer.Write(append(line, '\n')); err != nil {
			f.Close()
			return err
		}
	}
	if err := writer.Flush(); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(s.dir, walFile)); err != nil {
		return err
	}
	if err := syncDir(s.dir); err != nil {
		return err
	}
	return s.openWALLocked()
}

func writeJSONAtomic(path string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func cloneEntry(e LogEntry) LogEntry {
	e.Command = append([]byte(nil), e.Command...)
	return e
}
