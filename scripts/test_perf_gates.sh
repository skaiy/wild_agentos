#!/usr/bin/env bash
# Proves the runtime benchmark gates reject path escape and missing latency fields.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
mkdir -p target

fail() {
  echo "perf gate self-check failed: $*" >&2
  exit 1
}

escape_name="perf-gate-sentinel-$$"
sentinel="$(dirname "$repo_root")/$escape_name"
cleanup() {
  rm -rf -- "$sentinel"
}
trap cleanup EXIT
mkdir -p "$sentinel"
echo keep >"$sentinel/keep"

assert_rejected() {
  local label="$1"
  shift
  if "$@" >/tmp/perf-gate-selfcheck.out 2>/tmp/perf-gate-selfcheck.err; then
    fail "$label accepted an escaping output path"
  fi
  [[ -f "$sentinel/keep" ]] || fail "$label deleted the sentinel outside target/"
}

assert_rejected "bench_runtime.sh" \
  env RUNTIME_BENCH_OUTPUT_DIR="target/../../$escape_name" ./scripts/bench_runtime.sh --micro
assert_rejected "check_perf_regression.sh" \
  env RUNTIME_BENCH_OUTPUT_DIR="target/../../$escape_name" ./scripts/check_perf_regression.sh
assert_rejected "absolute RUNTIME_BENCH_OUTPUT_DIR" \
  env RUNTIME_BENCH_OUTPUT_DIR="$sentinel" ./scripts/bench_runtime.sh --micro

cargo build --locked --bin runtime-perf-bench
bench_bin="target/debug/runtime-perf-bench"
assert_rejected "runtime-perf-bench --output" \
  "$bench_bin" --micro --output "target/../../$escape_name"

python3 - "$repo_root" <<'PY'
import json, subprocess, sys, tempfile
from pathlib import Path

repo = Path(sys.argv[1])
checker = repo / "scripts" / "check_perf_report.py"

def metric():
    return {"samples": 8, "p50": 1.0, "p95": 2.0, "p99": 3.0}

def report():
    return {
        "benchmark": "wild-agentos-runtime-perf",
        "schema_version": 1,
        "profile": "ci-micro",
        "cold_start_ms": 100.0,
        "latency_ms": {
            "health": {"samples": 30, "p50": 0.1, "p95": 0.2, "p99": 0.3},
            "invocation_create": metric(),
            "invocation_get": metric(),
            "invocation_cancel": metric(),
        },
        "concurrent": {"ok": 8, "throughput_rps": 10.0},
        "storage": {"invocations_json_bytes_per_invocation": 900.0},
        "golden_token_usage": {
            "cases": [{"id": str(i)} for i in range(10)],
            "total_est_tokens": 100,
        },
    }

def run(reports):
    with tempfile.TemporaryDirectory(dir=repo / "target") as tmp:
        paths = []
        for index, item in enumerate(reports, start=1):
            path = Path(tmp) / f"report{index}.json"
            path.write_text(json.dumps(item))
            paths.append(str(path))
        return subprocess.run(
            [sys.executable, str(checker), str(len(reports)), *paths],
            check=False,
            capture_output=True,
            text=True,
        )

ok = run([report(), report(), report()])
if ok.returncode != 0:
    raise SystemExit(f"valid reports failed the gate:\n{ok.stdout}\n{ok.stderr}")

missing_p95 = report()
del missing_p95["latency_ms"]["invocation_get"]["p95"]
bad = run([missing_p95, report(), report()])
if bad.returncode == 0:
    raise SystemExit("missing latency p95 passed the gate")
if "missing report 1 latency_ms.invocation_get.p95" not in bad.stdout:
    raise SystemExit(f"missing p95 was not reported as missing:\n{bad.stdout}")

missing_cold = report()
del missing_cold["cold_start_ms"]
bad_cold = run([missing_cold, report(), report()])
if bad_cold.returncode == 0:
    raise SystemExit("missing cold_start_ms passed the gate")
if "missing report 1 cold_start_ms" not in bad_cold.stdout:
    raise SystemExit(f"missing cold_start_ms was not reported as missing:\n{bad_cold.stdout}")

print("perf gate self-check passed")
PY
