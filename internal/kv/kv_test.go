package kv

import (
	"encoding/json"
	"errors"
	"testing"
)

func cmd(t *testing.T, c Command) []byte {
	t.Helper()
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}
	return raw
}

func TestPutGetDelete(t *testing.T) {
	s := New()
	res := s.Apply(1, cmd(t, Command{Op: OpPut, Key: "a", Value: "1"})).(Result)
	if !res.OK || res.Value != "1" {
		t.Fatalf("put result = %+v", res)
	}
	if v, ok := s.Get("a"); !ok || v != "1" {
		t.Fatalf("get = %q, %v", v, ok)
	}
	res = s.Apply(2, cmd(t, Command{Op: OpDelete, Key: "a"})).(Result)
	if !res.OK || !res.Found {
		t.Fatalf("delete result = %+v", res)
	}
	if _, ok := s.Get("a"); ok {
		t.Fatal("key still present after delete")
	}
	res = s.Apply(3, cmd(t, Command{Op: OpDelete, Key: "a"})).(Result)
	if !res.OK || res.Found {
		t.Fatalf("second delete result = %+v", res)
	}
}

func TestApplyIsIdempotentByIndex(t *testing.T) {
	s := New()
	put := cmd(t, Command{Op: OpPut, Key: "k", Value: "first"})
	s.Apply(1, put)
	// Replaying index 1 with a different command must not change state.
	res := s.Apply(1, cmd(t, Command{Op: OpPut, Key: "k", Value: "second"})).(Result)
	if !res.OK {
		t.Fatalf("replay result = %+v", res)
	}
	if v, _ := s.Get("k"); v != "first" {
		t.Fatalf("state changed on duplicate index: %q", v)
	}
}

func TestCAS(t *testing.T) {
	s := New()
	old := "v1"
	// Case 1: create only when absent (Old == nil).
	res := s.Apply(1, cmd(t, Command{Op: OpCAS, Key: "k", Old: nil, Value: old})).(Result)
	if !res.OK {
		t.Fatalf("create-if-absent failed: %+v", res)
	}
	// Case 2: second create-if-absent conflicts.
	res = s.Apply(2, cmd(t, Command{Op: OpCAS, Key: "k", Old: nil, Value: old})).(Result)
	if res.OK || res.Error != "conflict" || res.Value != "v1" {
		t.Fatalf("expected conflict with current value, got %+v", res)
	}
	// Case 3: wrong expected value conflicts.
	wrong := "nope"
	next := "v2"
	res = s.Apply(3, cmd(t, Command{Op: OpCAS, Key: "k", Old: &wrong, Value: next})).(Result)
	if res.OK || res.Error != "conflict" || res.Value != "v1" {
		t.Fatalf("expected conflict, got %+v", res)
	}
	// Case 4: matching expected value swaps.
	res = s.Apply(4, cmd(t, Command{Op: OpCAS, Key: "k", Old: &old, Value: next})).(Result)
	if !res.OK || res.Value != "v2" {
		t.Fatalf("expected swap, got %+v", res)
	}
	if v, _ := s.Get("k"); v != "v2" {
		t.Fatalf("value = %q", v)
	}
	// Case 5: CAS on missing key with non-nil Old conflicts.
	res = s.Apply(5, cmd(t, Command{Op: OpCAS, Key: "missing", Old: &old, Value: next})).(Result)
	if res.OK || res.Error != "conflict" || res.Found {
		t.Fatalf("expected conflict on missing key, got %+v", res)
	}
}

func TestInvalidCommands(t *testing.T) {
	s := New()
	res := s.Apply(1, []byte("not json")).(Result)
	if res.OK {
		t.Fatal("invalid JSON accepted")
	}
	res = s.Apply(2, cmd(t, Command{Op: "bogus", Key: "k"})).(Result)
	if res.OK {
		t.Fatal("unknown op accepted")
	}
	res = s.Apply(3, cmd(t, Command{Op: OpPut, Key: ""})).(Result)
	if res.OK {
		t.Fatal("empty key accepted")
	}
}

func TestSnapshotRestore(t *testing.T) {
	s := New()
	s.Apply(1, cmd(t, Command{Op: OpPut, Key: "a", Value: "1"}))
	s.Apply(2, cmd(t, Command{Op: OpPut, Key: "b", Value: "2"}))
	raw, err := s.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	restored := New()
	if err := restored.Restore(raw); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if restored.Len() != 2 {
		t.Fatalf("restored len = %d", restored.Len())
	}
	if v, _ := restored.Get("b"); v != "2" {
		t.Fatalf("restored b = %q", v)
	}
	// Snapshot replays up to the saved index, so duplicate indexes are no-ops.
	res := restored.Apply(2, cmd(t, Command{Op: OpPut, Key: "b", Value: "changed"})).(Result)
	if !res.OK {
		t.Fatalf("replay result = %+v", res)
	}
	if v, _ := restored.Get("b"); v != "2" {
		t.Fatalf("duplicate index mutated restored value: %q", v)
	}
}

func TestKeysSorted(t *testing.T) {
	s := New()
	for i, k := range []string{"c", "a", "b"} {
		s.Apply(uint64(i+1), cmd(t, Command{Op: OpPut, Key: k, Value: "v"}))
	}
	keys := s.Keys()
	if len(keys) != 3 || keys[0] != "a" || keys[1] != "b" || keys[2] != "c" {
		t.Fatalf("keys = %v", keys)
	}
}

func TestErrNotFoundExists(t *testing.T) {
	if !errors.Is(ErrNotFound, ErrNotFound) {
		t.Fatal("sentinel error broken")
	}
}
