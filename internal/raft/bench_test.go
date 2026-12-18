package raft

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/auzzybuilds/raftkv/internal/kv"
)

func benchCommand(b *testing.B, key, value string) []byte {
	b.Helper()
	raw, err := json.Marshal(kv.Command{Op: kv.OpPut, Key: key, Value: value})
	if err != nil {
		b.Fatal(err)
	}
	return raw
}

func BenchmarkKVApply(b *testing.B) {
	state := kv.New()
	raw := benchCommand(b, "bench-key", "bench-value")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		state.Apply(uint64(i+1), raw)
	}
}

func BenchmarkStoreAppendSync(b *testing.B) {
	store, err := OpenStore(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()
	raw := benchCommand(b, "bench-key", "bench-value")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := store.AppendEntries([]LogEntry{{Index: uint64(i + 1), Term: 1, Command: raw}}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProposeSingleNode(b *testing.B) {
	dir := b.TempDir()
	store, err := OpenStore(dir)
	if err != nil {
		b.Fatal(err)
	}
	state := kv.New()
	net := NewSimNetwork()
	node, err := NewNode(Config{
		ID:                "n1",
		Peers:             []string{"n1"},
		Transport:         net.Transport("n1"),
		Store:             store,
		ApplyFunc:         state.Apply,
		SnapshotFunc:      state.Snapshot,
		RestoreFunc:       state.Restore,
		ElectionTimeout:   40 * time.Millisecond,
		HeartbeatInterval: 12 * time.Millisecond,
		Logger:            quietLogger(),
	})
	if err != nil {
		b.Fatal(err)
	}
	defer node.Stop()
	deadline := time.Now().Add(2 * time.Second)
	for node.Status().Role != Leader {
		if time.Now().After(deadline) {
			b.Fatal("single node did not become leader")
		}
		time.Sleep(2 * time.Millisecond)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		raw := benchCommand(b, fmt.Sprintf("key-%d", i%64), "value")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _, err := node.Propose(ctx, raw)
		cancel()
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReadIndexSingleNode(b *testing.B) {
	dir := b.TempDir()
	store, err := OpenStore(dir)
	if err != nil {
		b.Fatal(err)
	}
	state := kv.New()
	net := NewSimNetwork()
	node, err := NewNode(Config{
		ID:                "n1",
		Peers:             []string{"n1"},
		Transport:         net.Transport("n1"),
		Store:             store,
		ApplyFunc:         state.Apply,
		SnapshotFunc:      state.Snapshot,
		RestoreFunc:       state.Restore,
		ElectionTimeout:   40 * time.Millisecond,
		HeartbeatInterval: 12 * time.Millisecond,
		Logger:            quietLogger(),
	})
	if err != nil {
		b.Fatal(err)
	}
	defer node.Stop()
	deadline := time.Now().Add(2 * time.Second)
	for node.Status().Role != Leader {
		if time.Now().After(deadline) {
			b.Fatal("single node did not become leader")
		}
		time.Sleep(2 * time.Millisecond)
	}
	ctx := context.Background()
	if _, _, err := node.Propose(ctx, benchCommand(b, "warm", "value")); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rctx, cancel := context.WithTimeout(ctx, time.Second)
		_, err := node.ReadIndex(rctx)
		cancel()
		if err != nil {
			b.Fatal(err)
		}
	}
}
