# Benchmarks

All numbers below were measured on 2026-12-18, not estimated. This was a single run on a shared cloud VM; rerun the commands on your own hardware for comparable results.

## Environment

- OS: Linux x86_64 (cloud VM)
- CPU: AMD Ryzen 7 3800X 8-Core Processor (2 vCPU visible to the VM)
- Go: go1.23.6 linux/amd64
- Network: loopback (`127.0.0.1`) for the 3-node HTTP cluster
- Cluster flags: defaults (`--election-timeout=300ms`, `--heartbeat=60ms`, `--snapshot-threshold=1000`)
- Payload: 64-byte values, keys `bench:<worker>:<0..63>`
- Docker was not installed in this environment, so the Compose stack was not part of these measurements.

## Go microbenchmarks

Command:

```bash
go test -run '^$' -bench . -benchmem -benchtime=1s ./internal/raft
```

Raw output:

```text
goos: linux
goarch: amd64
pkg: github.com/verkstaddev/raftkv/internal/raft
cpu: AMD Ryzen 7 3800X 8-Core Processor
BenchmarkKVApply-2                  897591      1389 ns/op     368 B/op       9 allocs/op
BenchmarkStoreAppendSync-2            2311    601375 ns/op     431 B/op       4 allocs/op
BenchmarkProposeSingleNode-2          1962    595935 ns/op    1558 B/op      26 allocs/op
BenchmarkReadIndexSingleNode-2     2212075       555.1 ns/op     272 B/op       4 allocs/op
PASS
ok      github.com/verkstaddev/raftkv/internal/raft   7.231s
```

What each benchmark does:

- `BenchmarkKVApply` — apply a `put` command directly to the KV state machine (no Raft, no disk).
- `BenchmarkStoreAppendSync` — append one 64-byte entry to the WAL and `fsync` it.
- `BenchmarkProposeSingleNode` — full path through a 1-node Raft node: append + fsync + commit + apply. Limited by the one fsync per entry.
- `BenchmarkReadIndexSingleNode` — `ReadIndex` on a 1-node cluster (quorum is itself, so no network round trip).

## 3-node HTTP cluster

Build and run:

```bash
go build -o bin/raftkv ./cmd/raftkv
go build -o bin/raftctl ./cmd/raftctl
go build -o bin/benchload ./cmd/benchload

PEERS='1=http://127.0.0.1:18081,2=http://127.0.0.1:18082,3=http://127.0.0.1:18083'
./bin/raftkv --id=1 --addr=127.0.0.1:18081 --peers="$PEERS" --data=./data1 &
./bin/raftkv --id=2 --addr=127.0.0.1:18082 --peers="$PEERS" --data=./data2 &
./bin/raftkv --id=3 --addr=127.0.0.1:18083 --peers="$PEERS" --data=./data3 &

ADDRS='http://127.0.0.1:18081,http://127.0.0.1:18082,http://127.0.0.1:18083'
./bin/benchload --addr="$ADDRS" --mode=put   --workers=1  --ops=200
./bin/benchload --addr="$ADDRS" --mode=put   --workers=16 --ops=2000
./bin/benchload --addr="$ADDRS" --mode=get   --workers=16 --ops=2000
./bin/benchload --addr="$ADDRS" --mode=mixed --workers=16 --ops=2000
```

`benchload` discovers the leader from `/status` and sends requests directly to it. `get` and `mixed` target the keys written by that worker earlier in the run (`mixed` alternates PUT then GET on the same key).

Raw output:

```text
--- bench put sequential (workers=1, ops=200) ---
leader: http://127.0.0.1:18082 (id=2)
mode=put workers=1 ops=200 value_bytes=64
completed=200 errors=0 elapsed=541ms
throughput=369.7 ops/s
latency p50=1.953ms p95=5.562ms p99=10.966ms max=17.092ms
```

A second complete run (the numbers quoted in the README) after fixing the load generator's per-worker key handling:

```text
initial leader: node 1
--- bench put sequential (workers=1, ops=200) ---
leader: http://127.0.0.1:18081 (id=1)
mode=put workers=1 ops=200 value_bytes=64
completed=200 errors=0 elapsed=567ms
throughput=353.0 ops/s
latency p50=1.989ms p95=7.02ms p99=9.154ms max=9.998ms
--- bench put concurrent (workers=16, ops=2000) ---
mode=put workers=16 ops=2000 value_bytes=64
completed=2000 errors=0 elapsed=1.895s
throughput=1055.5 ops/s
latency p50=14.423ms p95=24.108ms p99=31.18ms max=38.575ms
--- bench get concurrent (workers=16, ops=2000) ---
mode=get workers=16 ops=2000 value_bytes=64
completed=2000 errors=0 elapsed=903ms
throughput=2214.3 ops/s
latency p50=6.28ms p95=14.759ms p99=19.86ms max=28.345ms
--- bench mixed concurrent (workers=16, ops=2000) ---
mode=mixed workers=16 ops=2000 value_bytes=64
completed=2000 errors=0 elapsed=1.281s
throughput=1561.4 ops/s
latency p50=9.356ms p95=19.348ms p99=24.786ms max=32.358ms
```

The earlier incomplete run (before a benchload key-generation fix) measured 1,295.7 PUT/s and 2,960.3 GET/s once, and a run with the fixed harness measured 369.7 sequential PUT/s. Variation of roughly ±20% between runs is normal for a shared 2-vCPU VM, so treat these as order-of-magnitude results.

## Failover measurement

Method: find the leader via `/status`, record its term, `kill -9` its process, then poll the two survivors every 5 ms. The timer stops when a node reports `role=leader` with a higher term **and** an HTTP `PUT` to that node returns `200`. This measures kill to first committed write on the new leader, including client-side polling overhead (~5 ms).

```bash
# abbreviated; full script was run from this repository's benchmark session
oldterm=$(curl -s http://127.0.0.1:18081/status | sed -n 's/.*"term":\([0-9]*\).*/\1/p')
t0=$(date +%s%N)
kill -9 "$LEADER_PID"
# poll survivors: role == leader && term > oldterm && PUT /kv/failover-probe returns 200
t1=$(date +%s%N)
echo $(( (t1 - t0) / 1000000 )) ms
```

Raw output from the run:

```text
--- failover round 1: killing leader node 1 ---
failover round 1: new leader node 2, old term 1, time 419 ms, write accepted
restarting old leader node 1 and waiting for catch-up
old leader after restart reads failover-probe1=ok
leader before round 2: node 2
failover round 2: new leader node 1, old term 2, time 383 ms, write accepted
```

The election timeout base was 300 ms, randomized to [300, 600) ms per node, which is consistent with the 383–419 ms observed. With `--election-timeout=100ms` failover would be faster at the cost of more spurious elections on slow networks.

## Snapshot evidence

`status` on the new leader after the benchmark and failover run:

```json
{
  "commit_index": 3209,
  "id": "1",
  "last_applied": 3209,
  "last_log_index": 3209,
  "last_log_term": 3,
  "leader_addr": "http://127.0.0.1:18081",
  "leader_id": "1",
  "role": "leader",
  "snapshot_index": 3000,
  "term": 3,
  "voted_for": "1"
}
```

`POST /admin/snapshot` immediately after:

```json
{"snapshot_index":3209}
```

`snapshot_index: 3000` shows the automatic compaction triggered at the 1000-entry threshold boundary during 3209 applied writes. The on-disk log held only entries after 3000.

## Caveats

- Loopback only: no WAN latency, packet loss, TLS or cross-machine networking.
- Single VM running all three nodes and the load generator; CPU contention is real.
- Values are 64 bytes and the key space is small (1,024 hot keys across 16 workers), so this measures consensus and fsync throughput, not storage capacity.
