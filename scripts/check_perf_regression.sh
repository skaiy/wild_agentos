#!/usr/bin/env bash
# CI performance gate. Shared runners are noisy, so this check uses the median
# of three debug ci-micro runs and hang/stall bounds rather than a tight
# historical baseline. See docs/38-performance.md.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

# The Rust workflow builds a debug server (`cargo build --locked --workspace`).
# Pin that binary so a leftover release build cannot mix profiles.
if [[ -z "${AGENTOS_PERF_SERVER_BIN:-}" && -x target/debug/wild-agent-os-core ]]; then
  export AGENTOS_PERF_SERVER_BIN="$repo_root/target/debug/wild-agent-os-core"
fi

reps="${PERF_CHECK_REPS:-3}"
base_dir="${RUNTIME_BENCH_OUTPUT_DIR:-target/runtime-perf-bench}"
case "$base_dir" in
  target/*) ;;
  *)
    echo "RUNTIME_BENCH_OUTPUT_DIR must be below target/ to prevent accidental deletion." >&2
    exit 64
    ;;
esac

reports=()
for i in $(seq 1 "$reps"); do
  export RUNTIME_BENCH_OUTPUT_DIR="$base_dir/rep$i"
  ./scripts/bench_runtime.sh --micro
  reports+=("$RUNTIME_BENCH_OUTPUT_DIR/report.json")
done

python3 - "$reps" "${reports[@]}" <<'PY'
import json, statistics, sys
from pathlib import Path

reps = int(sys.argv[1])
paths = sys.argv[2:]
reports = [json.loads(Path(path).read_text()) for path in paths]
errors = []

def need(cond, message):
    if not cond:
        errors.append(message)

def median(values):
    return statistics.median(values)

need(len(reports) == reps, f"expected {reps} reports, got {len(reports)}")
for report in reports:
    need(report.get("benchmark") == "wild-agentos-runtime-perf", "unexpected benchmark id")
    need(report.get("schema_version") == 1, "unexpected schema_version")
    need(report.get("profile") == "ci-micro", "CI must run the ci-micro profile")

# Local debug ci-micro on the recording VM, five repetitions:
#   cold start 117-118 ms
#   health p95 <= 0.59 ms
#   create p95 <= 7.6 ms
#   get p95 <= 60 ms
#   cancel p95 <= 2.3 ms
#   concurrent throughput >= 38.7 req/s (and as high as 795 req/s when 8
#   creates finish in a few milliseconds)
#   invocations.json 958 bytes/invocation
# GitHub-hosted runners are slower and noisier than that VM. The bounds
# below sit far above the local debug maxima so disk or CPU noise does not
# fail the build, while a hang or multi-second stall still fails. The gate
# uses the median of three runs so one noisy sample cannot fail CI.
cold = median(float(report.get("cold_start_ms") or 0) for report in reports)
need(0 < cold < 30_000, f"median cold_start_ms {cold} outside (0, 30000)")

for name in ("health", "invocation_create", "invocation_get", "invocation_cancel"):
    samples = []
    p50s = []
    p95s = []
    p99s = []
    for report in reports:
        metric = (report.get("latency_ms") or {}).get(name) or {}
        samples.append(int(metric.get("samples") or 0))
        p50s.append(float(metric.get("p50") or 0))
        p95s.append(float(metric.get("p95") or 0))
        p99s.append(float(metric.get("p99") or 0))
    need(all(sample > 0 for sample in samples), f"{name} has no samples")
    p50 = median(p50s)
    p95 = median(p95s)
    p99 = median(p99s)
    need(p50 <= p95 <= p99, f"{name} median percentiles are not ordered: {p50} {p95} {p99}")
    bound = 250.0 if name == "health" else 2_000.0
    need(p95 < bound, f"{name} median p95 {p95} ms exceeds {bound} ms")

ok = median(int((report.get("concurrent") or {}).get("ok") or 0) for report in reports)
rps = median(float((report.get("concurrent") or {}).get("throughput_rps") or 0) for report in reports)
need(ok > 0, "concurrent creates all failed")
need(rps > 0.5, f"median concurrent throughput {rps} below 0.5 req/s")

per = median(
    float((report.get("storage") or {}).get("invocations_json_bytes_per_invocation") or 0)
    for report in reports
)
need(0 < per < 65_536, f"median invocations JSON bytes/invocation {per} outside (0, 65536)")

tokens = reports[0].get("golden_token_usage") or {}
cases = tokens.get("cases") or []
need(len(cases) >= 10, f"expected golden token cases, got {len(cases)}")
need(int(tokens.get("total_est_tokens") or 0) > 0, "golden token estimate is empty")

if errors:
    print("perf regression check failed:")
    for error in errors:
        print(f"  - {error}")
    sys.exit(1)
print(f"perf regression check passed (median of {reps} ci-micro runs)")
PY
