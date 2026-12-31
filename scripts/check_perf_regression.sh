#!/usr/bin/env bash
# Lightweight CI performance gate. Shared runners are noisy, so this check
# uses generous absolute bounds and structural invariants rather than a tight
# historical baseline. See docs/38-performance.md.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

output_dir="${RUNTIME_BENCH_OUTPUT_DIR:-target/runtime-perf-bench}"
./scripts/bench_runtime.sh --micro

python3 - "$output_dir/report.json" <<'PY'
import json, sys
from pathlib import Path

report = json.loads(Path(sys.argv[1]).read_text())
errors = []

def need(cond, message):
    if not cond:
        errors.append(message)

need(report.get("benchmark") == "wild-agentos-runtime-perf", "unexpected benchmark id")
need(report.get("schema_version") == 1, "unexpected schema_version")
need(report.get("profile") == "ci-micro", "CI must run the ci-micro profile")

cold = float(report.get("cold_start_ms") or 0)
# Debug CI binaries plus a cold page cache routinely take a few seconds.
# 30s is far above the measured ~1.5s smoke start and still catches a hang.
need(0 < cold < 30_000, f"cold_start_ms {cold} outside (0, 30000)")

latency = report.get("latency_ms") or {}
for name in ("health", "invocation_create", "invocation_get", "invocation_cancel"):
    metric = latency.get(name) or {}
    samples = int(metric.get("samples") or 0)
    p50 = float(metric.get("p50") or 0)
    p95 = float(metric.get("p95") or 0)
    p99 = float(metric.get("p99") or 0)
    need(samples > 0, f"{name} has no samples")
    need(p50 <= p95 <= p99, f"{name} percentiles are not ordered: {p50} {p95} {p99}")
    # 2s p95 is two orders of magnitude above local measurements and absorbs
    # noisy shared CI disks without hiding a multi-second stall.
    bound = 250.0 if name == "health" else 2_000.0
    need(p95 < bound, f"{name} p95 {p95} ms exceeds {bound} ms")

conc = report.get("concurrent") or {}
need(int(conc.get("ok") or 0) > 0, "concurrent creates all failed")
need(float(conc.get("throughput_rps") or 0) > 0.5, "concurrent throughput below 0.5 req/s")

storage = report.get("storage") or {}
per = float(storage.get("invocations_json_bytes_per_invocation") or 0)
need(0 < per < 65_536, f"invocations JSON bytes/invocation {per} outside (0, 65536)")

tokens = report.get("golden_token_usage") or {}
cases = tokens.get("cases") or []
need(len(cases) >= 10, f"expected golden token cases, got {len(cases)}")
need(int(tokens.get("total_est_tokens") or 0) > 0, "golden token estimate is empty")

if errors:
    print("perf regression check failed:")
    for error in errors:
        print(f"  - {error}")
    sys.exit(1)
print("perf regression check passed")
PY
