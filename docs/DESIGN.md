# Design notes

`raftkv` implements the Raft consensus algorithm from Ongaro and Ousterhout (2014) for a small key-value state machine. The goal is a complete, readable implementation with real durability and tests, not a production database.

## Components

| Package | Responsibility |
| --- | --- |
| `internal/raft` | Raft roles, elections, log replication, persistence, snapshots, ReadIndex, transports |
| `internal/kv` | Deterministic state machine: `put`, `delete`, `cas`, snapshot/restore, idempotent apply by log index |
| `internal/server` | HTTP client API, status/health routes, Raft RPC endpoints, follower redirects |
| `cmd/raftkv` | Node process and flags |
| `cmd/raftctl` | CLI client |
| `cmd/benchload` | Leader-discovering load generator |

## Raft state and invariants

Persistent state (`meta.json` + `entries.wal` + `snapshot.json`):

- `currentTerm`, `votedFor` — saved and fsynced before a vote response or term change is visible.
- `log[]` — entries `{index, term, command}` after the snapshot position.
- `snapshot` — state machine bytes at `(lastIncludedIndex, lastIncludedTerm)`.

Volatile state:

- `role`, `leaderID`, `commitIndex`, `lastApplied`.
- On leaders: `nextIndex[peer]`, `matchIndex[peer]`.

Key invariants enforced by the code:

1. **Election safety** — at most one leader per term. A node grants one vote per term and persists it.
2. **Log matching** — if two logs contain an entry with the same index and term, all preceding entries are identical. `AppendEntries` checks `(prevLogIndex, prevLogTerm)` before appending.
3. **Leader completeness** — a candidate's log must be at least as up to date (last term, then last index) to receive a vote. Leaders only advance `commitIndex` for entries from their own term; a no-op entry appended on election lets older entries commit safely.
4. **State machine safety** — entries are applied exactly once in index order. The KV store also ignores duplicate indexes defensively.

## Elections

Each follower picks a new deadline uniformly in `[E, 2E)` where `E` is `--election-timeout` (default 300 ms). On expiry it becomes a candidate, increments its term, votes for itself, persists metadata, and sends `RequestVote` with its last log position to all peers. A majority (including itself) makes it leader.

A leader sends `AppendEntries` heartbeats every `--heartbeat` (default 60 ms), and immediately after a new proposal. Any RPC carrying a higher term makes the receiver a follower and updates its persisted term.

## Replication and conflict repair

For each peer the leader keeps `nextIndex` and `matchIndex`. `replicatePeer` is serialized per peer by a mutex, so concurrent triggers (new proposals and heartbeats) cannot move `nextIndex` backwards out of order.

- If `nextIndex <= snapshotIndex`, the leader sends `InstallSnapshot`.
- Otherwise it sends up to 128 entries starting at `nextIndex`, with `prevLogIndex = nextIndex - 1` and the corresponding term.
- A rejecting follower returns `conflictIndex`/`conflictTerm`. The leader skips back over the conflicting term if it has it, or jumps to `conflictIndex` otherwise.
- A successful append returns `matchIndex = prevLogIndex + len(entries)` (clamped up to the follower's snapshot index). The leader advances `nextIndex`, updates `matchIndex`, and checks whether a current-term entry is replicated on a majority.

On `AppendEntries`, a follower truncates only when an incoming entry conflicts with its local entry at the same index. Matching prefixes are left untouched, which makes retried and reordered RPCs idempotent.

## Linearizable reads

`ReadIndex`:

1. Only a leader proceeds. It records `readIndex = commitIndex` and the current term.
2. It sends a heartbeat round (`AppendEntries` with no entries) to all peers and waits for enough responses from the same term to form a quorum. A follower that has moved to a higher term causes the leader to step down.
3. Once a quorum confirms, it waits until `lastApplied >= readIndex` and returns.

This is the ReadIndex protocol without batching. It guarantees that a `GET` cannot be served by an isolated former leader: without a quorum the call fails with a not-leader or timeout error, and the HTTP layer returns `503`/`504`.

## Persistence and crash recovery

Data directory layout:

```text
meta.json      {"current_term","voted_for","snapshot_index","snapshot_term"}
snapshot.json  {"last_included_index","last_included_term","data": "<base64>"}
entries.wal    one JSON LogEntry per line, append-only
```

Write paths:

- `SaveMeta` — marshal to a temp file, `fsync`, rename, `fsync` directory.
- `AppendEntries` — append JSON lines to the WAL, then `fsync` before returning.
- `TruncateFrom` / snapshot compaction — rewrite the WAL to a temp file, `fsync`, rename, `fsync` directory.

On open, the WAL is scanned line by line. Decoding stops at the first malformed or out-of-sequence line, so a torn final write from a crash is dropped, and the WAL is rewritten cleanly. Entries at or below `snapshot_index` are skipped. `NewNode` restores the snapshot into the state machine and initializes `commitIndex` and `lastApplied` to the snapshot index; uncommitted tail entries are re-committed by the next leader.

## Snapshots

A node takes a snapshot of its applied state when `appliedSinceSnapshot >= --snapshot-threshold`, or on demand through `POST /admin/snapshot` and `TakeSnapshot()`.

1. Capture the state machine at `lastApplied` with term `TermAt(lastApplied)`.
2. Write `snapshot.json` atomically, update `meta.json`, drop log entries at or below the snapshot index, rewrite the WAL.
3. Keep `lastApplied`/`commitIndex` unchanged; the KV snapshot already includes those effects.

A follower that is behind the leader's snapshot receives `InstallSnapshot`. The follower saves the snapshot, restores the state machine, sets `commitIndex`/`lastApplied` to the snapshot index, drops entries covered by the snapshot, and keeps later entries. Subsequent `AppendEntries` from the leader reconcile any conflicting tail.

## Failure modes exercised by tests

| Scenario | Expected behaviour |
| --- | --- |
| Leader isolated from both followers | Old leader cannot commit or serve `ReadIndex`; majority elects a new leader and serves writes |
| Old leader healed | Old leader sees the higher term, becomes follower, and catches up |
| Follower stopped and restarted | Reopens WAL/snapshot, applies entries it missed |
| Follower far behind after compaction | Leader sends `InstallSnapshot`, follower catches up and has the full key set |
| Torn WAL tail | Store opens with the valid prefix and accepts new appends |
| Concurrent proposals | All complete exactly once; all nodes converge |
| Leader killed mid-proposal | Waiting proposer gets `ErrStopped`/`ErrLeadershipLost`; a new leader serves new writes |

## Tradeoffs and future work

- **No pre-vote.** A partitioned node keeps incrementing its term and disrupts the cluster when it reconnects. Adding a pre-vote round would avoid that; it is the first thing I would add next.
- **RPC transport.** HTTP JSON is simple to debug with curl and works across processes; a binary RPC or gRPC would reduce overhead and support streaming snapshots.
- **Snapshot size.** Snapshot bytes are base64-encoded inside a JSON RPC body. That is fine for a demo-sized KV store, not for gigabytes of state.
- **Read batching.** Each read uses its own heartbeat round. Batching concurrent ReadIndex requests would help read-heavy workloads.
- **Membership.** Fixed peer lists keep the code focused. Dynamic membership needs the single-server-change protocol and careful joint-consensus tests.
- **Observability.** `/status` and structured logs exist; Prometheus metrics and tracing are not included.
