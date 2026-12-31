# 38. Performance and cost benchmarks

> *A Chinese version is available in [38-performance.zh.md](38-performance.zh.md).*

This document describes how to measure Wild AgentOS runtime cost on one
machine: cold start, request latency, concurrent throughput, memory, storage
growth, and estimated token counts for the golden evaluation fixtures. It does
not call a model, deploy anything, or use credentials.

Storage-only Oxigraph / redb / Hyperspace numbers remain in the
[private-deployment benchmark](19-private-deploy-benchmark.md).

## Run

```bash
./scripts/bench_runtime.sh
```

The command writes:

- `target/runtime-perf-bench/report.json`
- `target/runtime-perf-bench/report.md`

For CI or a quicker local smoke run:

```bash
./scripts/bench_runtime.sh --micro
./scripts/check_perf_regression.sh
```

Set `RUNTIME_BENCH_OUTPUT_DIR` to keep reports elsewhere under `target/`.
Set `AGENTOS_PERF_SERVER_BIN` to point at an already built
`wild-agent-os-core` binary.

The existing graph Criterion bench is:

```bash
cargo bench --bench bench_graph_backend
```

SPARQL fixtures in that bench write through verified claims
(`write_quads_for_claims`). Unscoped graph writes stay closed outside unit
tests.

## What it measures

The runtime bench starts a fresh Core process with empty data directories,
an HS256 development token, and invocation execution enabled. The gateway
key stays empty, so the process does not send model HTTP.

| Metric | Meaning |
|---|---|
| Cold start | Time from process spawn until `GET /health` returns 200 |
| Health / create / get / cancel latency | p50 / p95 / p99 in milliseconds. Cancel is the store update path. |
| Concurrent throughput | Parallel `POST /v1/invocations` completions per second |
| Memory | Server RSS after ready, after load, and peak RSS |
| Storage growth | Data-directory and `invocations.json` bytes per created invocation |
| Golden token estimate | `ceil(chars/4)` over golden fixture inputs; not a live model bill |

The default profile creates 40 invocations and reads each one while the
execution bridge is writing, then 16 concurrent creates, then waits for those
records to finish, then creates 40 more and cancels each one to measure the
store update path.
The `ci-micro` profile uses 8 sequential creates, 8 concurrent creates, and 8
cancel updates.

## CI gate

Shared CI machines are not a stable performance baseline. The regression
check therefore uses generous bounds and structural invariants:

- cold start under 30 seconds
- health p95 under 250 ms
- invocation create/get/cancel p95 under 2 seconds
- p50 ≤ p95 ≤ p99
- concurrent throughput above 0.5 requests/second
- `invocations.json` growth under 64 KiB per invocation
- golden token cases present

Those bounds sit far above local measurements so a noisy disk does not fail
the build, while a hang or multi-second stall still fails.

## Reporting rule

Do not publish a speedup ratio from an unsourced run. Any performance
statement must link to a committed, durable `report.json` and
name the machine and profile.

## Baseline machine

Recorded on the agent VM used for this work:

| Item | Value |
|---|---|
| OS | Linux 6.12.120+, x86_64, KVM guest |
| CPU | 4 logical cores, Intel Xeon Processor |
| RAM | 15 GiB |
| Rust | 1.92.0 |
| Server binary | `target/release/wild-agent-os-core` |

Pre-optimization runtime sample on that machine (release binary, 40 creates):

| Metric | Value |
|---|---|
| Cold start | 74 ms |
| Health p50 / p95 / p99 | 0.18 / 0.22 / 0.44 ms |
| Create p50 / p95 / p99 | 0.84 / 2.08 / 57.6 ms |
| Get p50 / p95 / p99 | 10.0 / 90.5 / 218 ms |
| Concurrent create throughput | 26.2 req/s |
| RSS after ready / after load | 38.4 MiB / 189 MiB |
| `invocations.json` bytes / invocation | 815 |
| Data-dir growth / invocation | 21.4 KiB |
| Golden estimated tokens | 832 across 68 cases |

Get latency sat well above create latency because each invocation write
rewrote the whole JSON store on the Tokio worker while execution-bridge
state changes held the store lock.

After-optimization runtime sample on the same machine (release binary,
`runtime-local` profile):

| Metric | Value |
|---|---|
| Cold start | 56 ms |
| Health p50 / p95 / p99 | 0.049 / 0.110 / 0.115 ms |
| Create p50 / p95 / p99 | 10.4 / 37.8 / 56.0 ms |
| Get p50 / p95 / p99 | 0.67 / 39.1 / 81.4 ms |
| Cancel / update p50 / p95 / p99 | 0.62 / 0.73 / 0.79 ms |
| Concurrent create throughput | 50.7 req/s |
| RSS after ready / after load | 37.6 MiB / 168 MiB |
| `invocations.json` bytes / invocation | 942 |
| Data-dir growth / invocation | 46.2 KiB |
| Golden estimated tokens | 832 across 68 cases |

Create and get samples run while the execution bridge is still rewriting
`invocations.json`. Cancel samples run after those records reach a terminal
state, so they measure the store update path. JSON bytes per invocation rose
slightly because cancelled and completed records carry extra audit events.
Data-dir growth is higher than the baseline sample because this run waits
for executions to finish before measuring storage. Each write still rewrites
the whole JSON array; that serialization remains the create-path cost under
execution load.

Graph Criterion (`cargo bench --bench bench_graph_backend -- --sample-size 10`)
after the claims fix:

| Bench | Time |
|---|---:|
| Petgraph all_nodes (200) | 62.3 µs |
| Sparql all_nodes (200) | 237 µs |
| Sparql node_count (200) | 238 µs |

Private-deployment micro profile on the same machine:

| Store | p50 | p95 | p99 |
|---|---:|---:|---:|
| SPARQL SELECT | 16.3 µs | 23.8 µs | 29.8 µs |
| redb get | 0.45 µs | 0.57 µs | 0.62 µs |
| HNSW top-10 | 19.2 µs | 19.9 µs | 43.4 µs |

## Optimizations in this change

- Invocation store writes serialize on the caller and write on a blocking
  thread, so a whole-file replace does not stall the async runtime. The
  records lock is released during that replace, so `GET` and the 100 ms SSE
  poll can read the last published snapshot. The on-disk format stays a JSON
  array, and durability stays write-then-rename.
- `GET` and the 100 ms SSE store poll look up records by id instead of
  scanning the whole vector.
- Each store write still rewrites the whole `invocations.json` array, capped
  at 10,000 records. That rewrite remains the update-path cost.
- SPARQL `node_count` uses `COUNT(DISTINCT …)` instead of materializing
  every node IRI.
- `SparqlBackend` can bind verified claims and query the minted tenant
  graph, which also makes the Criterion SPARQL benches runnable.

The after-optimization table above is from the same VM class as the
baseline.
