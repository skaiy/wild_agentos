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
The path must be relative, must not contain `..`, must not contain a symlink
on `target/` or any later component, and must stay below the repository
`target/` directory. Trailing slashes are stripped before that check.
Absolute paths and values such as `target/../../x` are rejected before any
deletion. The repository root is resolved to its real path first. Deletion then opens
that real root and each path component with `openat` and
`O_NOFOLLOW | O_DIRECTORY`, and renames and removes the target subdirectory
through that directory file descriptor. The temporary delete name is unique,
and a name that already exists is retried with `renameat2` and
`RENAME_NOREPLACE` so the existing entry is left in place. A symlink that
points at the repository root itself is allowed. Symlinks outside the
repository and inside `target/` are still rejected. The same rule applies to
`runtime-perf-bench --output`.
Set `AGENTOS_PERF_SERVER_BIN` to point at an already built
`wild-agent-os-core` binary.

`./scripts/test_perf_gates.sh` checks that `target/../../x`, symlink paths,
and trailing-slash escapes combined with symlinks are rejected, that invoking
through a symlink to the repository root still succeeds, that a pre-existing
temporary delete directory is left in place, and that a report missing a
latency field or containing NaN or a negative value fails the CI gate.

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

The default `runtime-local` profile creates 40 invocations and reads each one
while the execution bridge is writing, then 16 concurrent creates, then waits
for those records to finish, then creates 40 more and cancels each one to
measure the store update path. Storage is counted after every create,
including the cancel loop, so the default profile records 96 invocations.

The `ci-micro` profile uses 8 sequential creates, 8 concurrent creates, and 8
cancel updates (24 invocations).

Compare two binaries only when they use this same harness, the same build
profile, the same workload, and the same machine. A change in when storage is
sampled, or in how many records the run creates, changes bytes per invocation
and data-dir growth even when the store format is unchanged.

## CI gate

Shared CI machines are not a stable performance baseline. The regression
check therefore runs the debug `ci-micro` profile three times, takes the
median of each gated metric, and applies hang/stall bounds plus structural
invariants:

- median cold start under 30 seconds
- median health p95 under 250 ms
- median invocation create/get/cancel p95 under 2 seconds
- median p50 ≤ p95 ≤ p99
- median concurrent throughput above 0.5 requests/second
- median `invocations.json` growth under 64 KiB per invocation
- golden token cases present

These bounds come from five debug `ci-micro` repetitions on the recording VM
(see below): cold start 117–118 ms, health p95 at most 0.59 ms, create p95 at
most 7.6 ms, get p95 at most 60 ms, cancel p95 at most 2.3 ms, throughput at
least 38.7 req/s, and 958 JSON bytes per invocation. Concurrent throughput on
that VM also jumped to 721–795 req/s on two runs because eight creates can
finish in a few milliseconds, so the throughput floor stays a hang detector.

GitHub-hosted runners are slower and noisier than the recording VM. The
bounds sit far above the local debug maxima (about 250× cold start, 400×
health p95, 33× get p95, and 68× JSON bytes) so a noisy disk does not fail
the build, while a hang or multi-second stall still fails. The median of
three runs keeps one noisy sample from failing CI.

## Reporting rule

Do not publish a speedup ratio from an unsourced run. Any performance
statement must name the machine, profile, harness, and repetition count, and
must compare only runs collected under those same conditions.

## Baseline machine

Recorded on the agent VM used for this work:

| Item | Value |
|---|---|
| OS | Linux 6.12.120+, x86_64, KVM guest |
| CPU | 4 logical cores, Intel Xeon Processor |
| RAM | 15 GiB |
| Rust | 1.92.0 |
| Harness | `runtime-perf-bench` release binary from this branch |
| Workload | `runtime-local`, 96 created invocations |
| Server profile | `target/release/wild-agent-os-core` |
| Repetitions | 5 per binary, after one discarded warmup |

Comparable release runs of `main` (`fe5a395`) and this branch. Each cell is
median (min–max) across five repetitions:

| Metric | main `fe5a395` | this branch |
|---|---|---|
| Cold start (ms) | 53.8 (53.7–54.1) | 53.8 (53.2–54.0) |
| Health p50 / p95 / p99 (ms) | 0.049 / 0.071 / 0.126 | 0.049 / 0.067 / 0.113 |
| Create p50 (ms) | 0.512 (0.488–0.536) | 0.536 (0.492–0.573) |
| Create p95 (ms) | 2.56 (0.86–3.21) | 1.67 (1.18–2.38) |
| Create p99 (ms) | 3.94 (3.30–37.7) | 3.87 (2.43–4.92) |
| Get p50 (ms) | 8.46 (4.18–10.5) | 8.07 (6.05–9.85) |
| Get p95 (ms) | 67.4 (64.3–70.4) | 80.2 (50.2–82.4) |
| Cancel p50 (ms) | 0.706 (0.689–0.927) | 0.726 (0.683–0.891) |
| Concurrent create throughput (req/s) | 7.95 (6.64–10.1) | 6.69 (6.09–8.01) |
| RSS after ready / after load (MiB) | 36.5 / 175 | 36.5 / 171 |
| `invocations.json` bytes / invocation | 941.6 (identical) | 941.6 (identical) |
| Data-dir growth / invocation (KiB) | 46.23 (46.228–46.229) | 46.23 (46.228–46.229) |
| Golden estimated tokens | 832 across 68 cases | 832 across 68 cases |

Create p50, get p50, cancel p50, and storage per invocation overlap across
the two binaries. Create p95/p99 and concurrent throughput move around from
run to run on both binaries. These numbers are a same-condition snapshot,
not a speedup or regression claim.

An earlier table compared a 40-create sample that counted storage before
executions finished (815 JSON bytes / invocation, 21.4 KiB data-dir growth,
create p50 0.84 ms) with a later run of a different harness (942 bytes,
46.2 KiB, create p50 10.4 ms). Those two runs used different workloads, so
they are not results.

The same harness on `main` `11141d08` versus commit `1cb6f884` showed create
p50 0.56 ms versus 7.65 ms, with identical 941.6 JSON bytes per invocation.
That create-path cost came from the invocation-store write serialization in
`1cb6f884`. This branch restores `src/api/http/invocations_store.rs` to
`main`. Persistence stays `std::fs::write` of a temp file plus rename, with
no fsync added or removed.

Debug `ci-micro` on this branch, five repetitions, same VM:

| Metric | Median (min–max) |
|---|---|
| Cold start | 118 ms (117–118) |
| Health p95 | 0.48 ms (0.28–0.59) |
| Create p95 | 5.05 ms (3.55–7.60) |
| Get p95 | 47.4 ms (23.2–59.9) |
| Cancel p95 | 1.95 ms (1.87–2.25) |
| Concurrent throughput | 51.0 req/s (38.7–795) |
| JSON bytes / invocation | 958.4 |

## Changes in this branch

- `src/api/http/invocations_store.rs` matches `main`. Each store write still
  rewrites the whole `invocations.json` array, capped at 10,000 records, with
  write-then-rename.
- SPARQL `node_count` uses `COUNT(DISTINCT …)` instead of materializing
  every node IRI.
- `SparqlBackend` can bind verified claims and query the minted tenant
  graph, which also makes the Criterion SPARQL benches runnable.
