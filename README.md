# raftkv

[![CI](https://github.com/verkstaddev/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/verkstaddev/raftkv/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.23-00ADD8?logo=go&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-blue.svg)

**A Raft-replicated key-value store in Go, with leader election, a durable WAL, snapshots, linearizable reads and an HTTP API — standard library only.**

`raftkv` runs as three small nodes that agree on a single ordered log. Clients send `PUT`, `GET`, `DELETE` and compare-and-swap requests to any node; followers redirect to the leader, and only committed entries touch the state machine. Everything here runs locally: there is no hosted live URL. Start a cluster with one command and talk to it with `curl` or the included `raftctl` client.

## Architecture

```mermaid
flowchart LR
  C["curl / raftctl / benchload"] -->|"HTTP :8081"| API

  subgraph N1["Node 1 (leader)"]
    API[HTTP API + /raft/* RPCs] --> R1[Raft core]
    R1 --> W1[("meta.json<br/>snapshot.json<br/>entries.wal")]
    R1 --> KV1[KV state machine]
  end

  subgraph N2["Node 2 (follower)"]
    F2[Raft core] --> W2[("WAL + snapshots")]
    F2 --> KV2[KV state machine]
  end

  subgraph N3["Node 3 (follower)"]
    F3[Raft core] --> W3[("WAL + snapshots")]
    F3 --> KV3[KV state machine]
  end

  R1 <-->|"AppendEntries, InstallSnapshot"| F2
  R1 <-->|"AppendEntries, InstallSnapshot"| F3
  F2 <-->|"RequestVote"| F3
```

- **Election** — randomized timeouts (100–200% of the base), one vote per term, persisted before answering. A new leader appends a no-op entry so entries from older terms can commit.
- **Replication** — `AppendEntries` with conflict hints so a lagging follower converges quickly. Commit only counts replicas for entries from the leader's current term.
- **Durability** — term/vote metadata and every new log entry are `fsync`ed before the node answers. Snapshots atomically replace metadata and compact the WAL; torn trailing WAL lines are repaired on open.
- **Snapshots** — automatic after `--snapshot-threshold` applied entries (default 1000) or via `POST /admin/snapshot`. A follower behind the leader's snapshot gets `InstallSnapshot` and then resumes normal replication.
- **Linearizable reads** — `ReadIndex` confirms leadership with a heartbeat quorum in the current term, then waits for the state machine to apply at least that index. `GET /kv/{key}` uses it.
- **Client routing** — followers answer `307 Temporary Redirect` to the known leader, or `503` with a leader hint when there is no leader. A write that cannot reach a quorum times out with `504`.

## Quick start

### Docker Compose (3 nodes)

```bash
docker compose up -d --build
```

That starts `raftkv1` on `http://127.0.0.1:8081`, `raftkv2` on `:8082` and `raftkv3` on `:8083`, each with its own volume. Data and metadata live in `/data` inside the container.

```bash
# Find the leader
curl -s http://127.0.0.1:8081/status

# Write and read (follow the redirect from any node with curl -L)
curl -sL -X PUT http://127.0.0.1:8081/kv/greeting -d 'hello raft'
curl -sL http://127.0.0.1:8082/kv/greeting           # -> hello raft

# Create only if absent, then compare-and-swap
curl -sL -X POST http://127.0.0.1:8081/kv/counter/cas -d '{"new":"1"}'
curl -sL -X POST http://127.0.0.1:8081/kv/counter/cas -d '{"old":"1","new":"2"}'
curl -sL -X POST http://127.0.0.1:8081/kv/counter/cas -d '{"old":"wrong","new":"3"}'  # 409 conflict
curl -sL -X DELETE http://127.0.0.1:8081/kv/greeting
```

### Plain binaries (no Docker)

```bash
go build -o bin/raftkv ./cmd/raftkv
go build -o bin/raftctl ./cmd/raftctl
go build -o bin/benchload ./cmd/benchload

PEERS='1=http://127.0.0.1:8081,2=http://127.0.0.1:8082,3=http://127.0.0.1:8083'
./bin/raftkv --id=1 --addr=127.0.0.1:8081 --peers="$PEERS" --data=./data/1 &
./bin/raftkv --id=2 --addr=127.0.0.1:8082 --peers="$PEERS" --data=./data/2 &
./bin/raftkv --id=3 --addr=127.0.0.1:8083 --peers="$PEERS" --data=./data/3 &

./bin/raftctl --addr http://127.0.0.1:8081 put hello world
./bin/raftctl --addr http://127.0.0.1:8081 get hello
./bin/raftctl --addr http://127.0.0.1:8081 cas counter --old 1 --new 2
./bin/raftctl --addr http://127.0.0.1:8081 status
```

Failover demo: stop the leader (Ctrl-C or `kill`), wait about half a second, then run `status` on another node or retry `raftctl put`. A quorum of two nodes elects a new leader and keeps serving.

## API

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/kv/{key}` | Linearizable read. Returns the raw value (`text/plain`), `404` when missing. |
| `PUT` | `/kv/{key}` | Set the value to the request body (max 1 MiB). Returns `{"key","value","index"}`. |
| `DELETE` | `/kv/{key}` | Delete the key. Returns `{"key","deleted","index"}`. |
| `POST` | `/kv/{key}/cas` | JSON `{"old": "...", "new": "..."}`. Omit `old` to require the key is absent. Returns `409` with the current value on conflict. |
| `GET` | `/status` | Node role, term, leader, commit/applied index, snapshot index. Also includes `leader_addr` when known. |
| `GET` | `/healthz` | Liveness: `{"status":"ok","id":"..."}`. |
| `GET` | `/readyz` | `200` when this node is leader or knows a leader; `503` during an election. |
| `POST` | `/admin/snapshot` | Snapshot the applied state and compact the log now. |
| `POST` | `/raft/request-vote` | Internal Raft RPC (JSON). |
| `POST` | `/raft/append-entries` | Internal Raft RPC (JSON). |
| `POST` | `/raft/install-snapshot` | Internal Raft RPC (JSON). |

Errors from the client API are JSON: `404` key not found, `409` CAS conflict, `503` no leader (with `leader_id` header/body), `504` timed out waiting for a leader quorum, `400` invalid input.

## Measured results

Recorded on 2026-12-18 in a Linux x86_64 cloud VM (2 vCPU, AMD Ryzen 7 3800X host CPU), Go 1.23.6, three `raftkv` processes on loopback, default election timeout 300 ms / heartbeat 60 ms, snapshot threshold 1000, 64-byte values. Full commands, raw output and context are in [docs/BENCHMARKS.md](docs/BENCHMARKS.md). These are single runs on a shared VM, not tuned capacity numbers.

**3-node HTTP cluster (`benchload`, 0 errors in every run):**

| Workload | Workers / ops | Throughput | p50 | p95 | p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| PUT sequential | 1 / 200 | 353.0 ops/s | 1.989 ms | 7.020 ms | 9.154 ms |
| PUT concurrent | 16 / 2000 | 1,055.5 ops/s | 14.423 ms | 24.108 ms | 31.180 ms |
| GET concurrent | 16 / 2000 | 2,214.3 ops/s | 6.280 ms | 14.759 ms | 19.860 ms |
| Mixed PUT+GET | 16 / 2000 | 1,561.4 ops/s | 9.356 ms | 19.348 ms | 24.786 ms |

**Failover** (`kill -9` the leader, then wait for a new leader to accept a committed write via HTTP):

| Round | Failover time |
| --- | ---: |
| 1 | 419 ms |
| 2 | 383 ms |

During the benchmark run the leader auto-compacted at index 3000 and reported `snapshot_index: 3000` while serving log index 3209; `POST /admin/snapshot` then returned `{"snapshot_index":3209}`.

**Go benchmarks (`go test -bench . -benchmem ./internal/raft`):**

| Benchmark | Result |
| --- | ---: |
| `BenchmarkKVApply` | 1,389 ns/op, 368 B/op, 9 allocs/op |
| `BenchmarkStoreAppendSync` (fsync per entry) | 601,375 ns/op |
| `BenchmarkProposeSingleNode` (log append + fsync + apply) | 595,935 ns/op |
| `BenchmarkReadIndexSingleNode` | 555.1 ns/op |

Writes are fsync-bound: every node fsyncs its WAL before acknowledging. That is the main reason sequential PUT is slower than reads. The single-node benchmark numbers are noisy because they share the VM with the race-enabled test builds; rerun locally for your own hardware.

## Testing

```bash
go test -race -count=1 ./...
```

29 test functions across three packages, all passing under the race detector (also verified with `-count=3`):

- `internal/kv` — put/get/delete, CAS paths, idempotent apply by index, invalid commands, snapshot/restore.
- `internal/raft` — durable store round-trips, torn WAL repair, conflict truncation, snapshot compaction, election and vote rules, log merging and conflict hints, snapshot install, commit-only-current-term rule, leader isolation and failover, old leader catch-up, persistence across restart, automatic snapshot plus `InstallSnapshot` catch-up, concurrent proposals, delayed links, stop unblocking pending proposals.
- `internal/server` — full 3-node HTTP cluster: leader election, follower redirects, PUT/GET/DELETE/CAS, 404/409 handling, health/ready/snapshot routes, leader kill and re-election, minority write refused with `504` and no commit.

## Design tradeoffs

- **fsync on every append** keeps the "answered means durable" property simple. The cost is visible in the throughput table; batching multiple client writes into one WAL sync would raise write throughput without changing the consensus logic.
- **Full-state snapshots over JSON** are easy to inspect and test but base64-encode snapshot bytes inside the RPC envelope. For large data sets, streaming snapshots would be the next step.
- **Fixed membership** keeps the core small and testable. Dynamic membership changes are a separate, error-prone feature and are not implemented.
- **ReadIndex with a fresh heartbeat quorum** avoids stale reads from a deposed leader without a leader lease. It costs one extra round trip per read, which is why GET is still fast on loopback but not free.
- **Locking model**: one mutex per node protects Raft state, and per-peer replication locks keep `nextIndex`/`matchIndex` monotonic. RPCs always run outside the node mutex to avoid deadlocks.
- **What I learned**: most of the bugs in a Raft implementation live at the edges — conflict hints after compaction, committing entries from old terms, and making sure a follower that receives a snapshot does not regress its applied index. Writing tests that isolate the leader and then heal it caught more than reading the paper a second time.

## Limitations

- No dynamic cluster membership (add/remove node) and no joint consensus.
- Raft RPCs are plain HTTP JSON without TLS or authentication; run nodes on a private network or put a TLS proxy in front.
- Single-node tests/benchmarks are loopback; WAN latency and packet loss are not modelled beyond the simulated delay tests.
- No client-side request deduplication; retried `CAS` calls are safe because of the expected value check, but retried `PUT`s are applied twice.
- `GET` returns the raw value; binary values are supported by the API but large values are limited to 1 MiB.
- Docker Compose and image builds were validated by CI, not in the environment where the benchmark numbers were recorded (Docker was not installed there).

## Documentation

- [docs/DESIGN.md](docs/DESIGN.md) — Raft invariants, persistence format, ReadIndex, snapshot flow and failure modes.
- [docs/BENCHMARKS.md](docs/BENCHMARKS.md) — exact commands, environment and raw output for every number above.

## License

MIT — see [LICENSE](LICENSE).
