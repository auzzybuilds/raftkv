package raft

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestStoreMetaAndLogPersistence(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenStore(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := s.SaveMeta(3, "n2"); err != nil {
		t.Fatalf("save meta: %v", err)
	}
	entries := []LogEntry{
		{Index: 1, Term: 1, Command: []byte("a")},
		{Index: 2, Term: 1, Command: []byte("b")},
		{Index: 3, Term: 3, Command: []byte("c")},
	}
	if err := s.AppendEntries(entries); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	reopened, err := OpenStore(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	meta := reopened.Meta()
	if meta.CurrentTerm != 3 || meta.VotedFor != "n2" {
		t.Fatalf("meta = %+v", meta)
	}
	if reopened.LastIndex() != 3 || reopened.LastTerm() != 3 {
		t.Fatalf("last = %d/%d", reopened.LastIndex(), reopened.LastTerm())
	}
	if term, ok := reopened.TermAt(2); !ok || term != 1 {
		t.Fatalf("termAt(2) = %d, %v", term, ok)
	}
	got := reopened.EntriesFrom(2, 10)
	if len(got) != 2 || got[0].Index != 2 || string(got[1].Command) != "c" {
		t.Fatalf("entries from 2 = %+v", got)
	}
}

func TestStoreTornWALRepair(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenStore(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := s.AppendEntries([]LogEntry{
		{Index: 1, Term: 1, Command: []byte("one")},
		{Index: 2, Term: 1, Command: []byte("two")},
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	_ = s.Close()

	// Simulate a crash in the middle of appending entry 3.
	f, err := os.OpenFile(filepath.Join(dir, walFile), os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	partial := []byte(`{"index":3,"term":1,"command":"dGhy`)
	if _, err := f.Write(partial); err != nil {
		t.Fatalf("write partial: %v", err)
	}
	_ = f.Close()

	reopened, err := OpenStore(dir)
	if err != nil {
		t.Fatalf("reopen torn wal: %v", err)
	}
	defer reopened.Close()
	if reopened.LastIndex() != 2 {
		t.Fatalf("last index after repair = %d, want 2", reopened.LastIndex())
	}
	// The store must accept a clean append of entry 3 after repair.
	if err := reopened.AppendEntries([]LogEntry{{Index: 3, Term: 2, Command: []byte("three")}}); err != nil {
		t.Fatalf("append after repair: %v", err)
	}
	if reopened.LastIndex() != 3 || reopened.LastTerm() != 2 {
		t.Fatalf("last after append = %d/%d", reopened.LastIndex(), reopened.LastTerm())
	}
	raw, err := os.ReadFile(filepath.Join(dir, walFile))
	if err != nil {
		t.Fatalf("read wal: %v", err)
	}
	lines := splitLines(raw)
	if len(lines) != 3 {
		t.Fatalf("wal has %d lines, want 3", len(lines))
	}
	var last LogEntry
	if err := json.Unmarshal(lines[2], &last); err != nil || string(last.Command) != "three" {
		t.Fatalf("last wal entry = %+v, err %v", last, err)
	}
}

func splitLines(raw []byte) [][]byte {
	var out [][]byte
	start := 0
	for i, b := range raw {
		if b == '\n' {
			if i > start {
				out = append(out, raw[start:i])
			}
			start = i + 1
		}
	}
	if start < len(raw) {
		out = append(out, raw[start:])
	}
	return out
}

func TestStoreTruncateConflict(t *testing.T) {
	s, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer s.Close()
	if err := s.AppendEntries([]LogEntry{
		{Index: 1, Term: 1, Command: []byte("a")},
		{Index: 2, Term: 2, Command: []byte("b")},
		{Index: 3, Term: 2, Command: []byte("c")},
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := s.TruncateFrom(2); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	if s.LastIndex() != 1 {
		t.Fatalf("last index = %d, want 1", s.LastIndex())
	}
	if err := s.AppendEntries([]LogEntry{{Index: 2, Term: 3, Command: []byte("new")}}); err != nil {
		t.Fatalf("append after truncate: %v", err)
	}
	if term, _ := s.TermAt(2); term != 3 {
		t.Fatalf("term at 2 = %d, want 3", term)
	}
	if _, ok := s.TermAt(3); ok {
		t.Fatal("stale entry 3 still present")
	}
	// Out-of-order append must fail.
	if err := s.AppendEntries([]LogEntry{{Index: 5, Term: 3}}); err == nil {
		t.Fatal("expected error for non-contiguous append")
	}
}

func TestStoreSnapshotAndCompaction(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenStore(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	entries := make([]LogEntry, 5)
	for i := range entries {
		entries[i] = LogEntry{Index: uint64(i + 1), Term: 1, Command: []byte{byte('a' + i)}}
	}
	if err := s.AppendEntries(entries); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := s.SaveSnapshot(3, 1, []byte("snapshot-data")); err != nil {
		t.Fatalf("save snapshot: %v", err)
	}
	if s.LastIndex() != 5 {
		t.Fatalf("last index after snapshot = %d, want 5", s.LastIndex())
	}
	if s.LastTerm() != 1 {
		t.Fatalf("last term = %d", s.LastTerm())
	}
	if _, ok := s.EntryAt(2); ok {
		t.Fatal("compacted entry still readable")
	}
	if term, ok := s.TermAt(3); !ok || term != 1 {
		t.Fatalf("snapshot term at 3 = %d, %v", term, ok)
	}
	got := s.EntriesFrom(1, 0)
	if len(got) != 2 || got[0].Index != 4 || got[1].Index != 5 {
		t.Fatalf("entries after compaction = %+v", got)
	}
	_ = s.Close()

	reopened, err := OpenStore(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	data, idx, term := reopened.Snapshot()
	if idx != 3 || term != 1 || string(data) != "snapshot-data" {
		t.Fatalf("snapshot = idx %d term %d data %q", idx, term, data)
	}
	if reopened.LastIndex() != 5 {
		t.Fatalf("last index after reopen = %d", reopened.LastIndex())
	}
}
