// Command raftkv runs one Raft consensus node and its HTTP API.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/verkstaddev/raftkv/internal/kv"
	"github.com/verkstaddev/raftkv/internal/raft"
	"github.com/verkstaddev/raftkv/internal/server"
)

func main() {
	var (
		id                = flag.String("id", "", "unique node ID (required)")
		addr              = flag.String("addr", "127.0.0.1:8081", "HTTP listen address")
		peersFlag         = flag.String("peers", "", "comma-separated id=url list for every node, e.g. 1=http://127.0.0.1:8081,2=http://127.0.0.1:8082,3=http://127.0.0.1:8083")
		dataDir           = flag.String("data", "", "data directory (default ./data/<id>)")
		electionTimeout   = flag.Duration("election-timeout", 300*time.Millisecond, "base election timeout; randomized to [E, 2E)")
		heartbeatInterval = flag.Duration("heartbeat", 60*time.Millisecond, "leader heartbeat interval")
		snapshotEvery     = flag.Uint64("snapshot-threshold", 1000, "take a snapshot after this many applied entries (0 disables)")
	)
	flag.Parse()
	if *id == "" {
		fmt.Fprintln(os.Stderr, "raftkv: --id is required")
		os.Exit(2)
	}

	peers := map[string]string{}
	if *peersFlag != "" {
		for _, item := range strings.Split(*peersFlag, ",") {
			item = strings.TrimSpace(item)
			if item == "" {
				continue
			}
			parts := strings.SplitN(item, "=", 2)
			if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
				fmt.Fprintf(os.Stderr, "raftkv: invalid peer %q (want id=url)\n", item)
				os.Exit(2)
			}
			peers[parts[0]] = strings.TrimRight(parts[1], "/")
		}
	}
	if _, ok := peers[*id]; !ok {
		peers[*id] = "http://" + *addr
	}
	peerIDs := make([]string, 0, len(peers))
	for pid := range peers {
		peerIDs = append(peerIDs, pid)
	}

	dir := *dataDir
	if dir == "" {
		dir = filepath.Join("data", *id)
	}
	store, err := raft.OpenStore(dir)
	if err != nil {
		log.Fatalf("raftkv: open store: %v", err)
	}
	kvStore := kv.New()
	transport := raft.NewHTTPTransport(peers)
	node, err := raft.NewNode(raft.Config{
		ID:                *id,
		Peers:             peerIDs,
		Transport:         transport,
		Store:             store,
		ApplyFunc:         kvStore.Apply,
		SnapshotFunc:      kvStore.Snapshot,
		RestoreFunc:       kvStore.Restore,
		ElectionTimeout:   *electionTimeout,
		HeartbeatInterval: *heartbeatInterval,
		SnapshotThreshold: *snapshotEvery,
		Logger:            log.New(os.Stderr, fmt.Sprintf("[node %s] ", *id), log.LstdFlags|log.Lmicroseconds),
	})
	if err != nil {
		log.Fatalf("raftkv: start node: %v", err)
	}

	srv := server.New(server.Config{ID: *id, Peers: peers, Node: node, KV: kvStore})
	httpServer := &http.Server{
		Addr:              *addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		log.Printf("raftkv node %s listening on http://%s (data: %s, peers: %d)", *id, *addr, dir, len(peers))
		errCh <- httpServer.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		log.Printf("raftkv node %s shutting down", *id)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = httpServer.Shutdown(shutdownCtx)
		cancel()
		node.Stop()
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			node.Stop()
			log.Fatalf("raftkv: listen: %v", err)
		}
	}
}
