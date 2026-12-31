#!/usr/bin/env bash
# Proves the runtime benchmark gates reject path escape and invalid latency fields.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$repo_root"
mkdir -p target

fail() {
  echo "perf gate self-check failed: $*" >&2
  exit 1
}

escape_name="perf-gate-sentinel-$$"
sentinel="$(dirname "$repo_root")/$escape_name"
selfcheck_out="$(mktemp)"
selfcheck_err="$(mktemp)"
target_backup_parent=""
external_target=""
mid_link="target/perf-gate-midlink-$$"

cleanup() {
  rm -f -- "$selfcheck_out" "$selfcheck_err"
  rm -rf -- "$sentinel" "$external_target"
  rm -f -- "$mid_link"
  if [[ -n "$target_backup_parent" && -d "$target_backup_parent" ]]; then
    if [[ -L target ]]; then
      rm -f -- target
    fi
    if [[ ! -e target && -d "$target_backup_parent/target-backup" ]]; then
      mv -- "$target_backup_parent/target-backup" target
    fi
    rm -rf -- "$target_backup_parent"
  fi
}
trap cleanup EXIT

mkdir -p "$sentinel/out"
echo keep >"$sentinel/keep"
echo keep >"$sentinel/out/keep"

assert_rejected() {
  local label="$1"
  local sentinel_file="$2"
  shift 2
  if "$@" >"$selfcheck_out" 2>"$selfcheck_err"; then
    fail "$label accepted an escaping output path"
  fi
  [[ -f "$sentinel_file" ]] || fail "$label deleted the sentinel outside target/"
}

assert_rejected "bench_runtime.sh" "$sentinel/keep" \
  env RUNTIME_BENCH_OUTPUT_DIR="target/../../$escape_name" ./scripts/bench_runtime.sh --micro
assert_rejected "check_perf_regression.sh" "$sentinel/keep" \
  env RUNTIME_BENCH_OUTPUT_DIR="target/../../$escape_name" ./scripts/check_perf_regression.sh
assert_rejected "absolute RUNTIME_BENCH_OUTPUT_DIR" "$sentinel/keep" \
  env RUNTIME_BENCH_OUTPUT_DIR="$sentinel" ./scripts/bench_runtime.sh --micro
assert_rejected "trailing slash" "$sentinel/keep" \
  env RUNTIME_BENCH_OUTPUT_DIR="target/../../$escape_name/" ./scripts/bench_runtime.sh --micro

cargo build --locked --bin runtime-perf-bench
bench_bin="$repo_root/target/debug/runtime-perf-bench"
assert_rejected "runtime-perf-bench --output" "$sentinel/keep" \
  "$bench_bin" --micro --output "target/../../$escape_name"
assert_rejected "runtime-perf-bench trailing slash" "$sentinel/keep" \
  "$bench_bin" --micro --output "target/../../$escape_name/"

ln -s "$sentinel" "$mid_link"
assert_rejected "intermediate symlink" "$sentinel/out/keep" \
  env RUNTIME_BENCH_OUTPUT_DIR="$mid_link/out" ./scripts/bench_runtime.sh --micro
assert_rejected "intermediate symlink trailing slash" "$sentinel/out/keep" \
  env RUNTIME_BENCH_OUTPUT_DIR="$mid_link/out/" ./scripts/bench_runtime.sh --micro
assert_rejected "runtime-perf-bench intermediate symlink" "$sentinel/out/keep" \
  "$bench_bin" --micro --output "$mid_link/out"
assert_rejected "runtime-perf-bench intermediate symlink trailing slash" "$sentinel/out/keep" \
  "$bench_bin" --micro --output "$mid_link/out/"
rm -f -- "$mid_link"

external_target="$(mktemp -d)"
mkdir -p "$external_target/runtime-perf-bench"
echo keep >"$external_target/runtime-perf-bench/keep"
target_backup_parent="$(mktemp -d)"
mv -- target "$target_backup_parent/target-backup"
ln -s "$external_target" target
assert_rejected "target symlink" "$external_target/runtime-perf-bench/keep" \
  env RUNTIME_BENCH_OUTPUT_DIR="target/runtime-perf-bench" ./scripts/bench_runtime.sh --micro
assert_rejected "target symlink trailing slash" "$external_target/runtime-perf-bench/keep" \
  env RUNTIME_BENCH_OUTPUT_DIR="target/runtime-perf-bench/" ./scripts/bench_runtime.sh --micro
assert_rejected "runtime-perf-bench target symlink" "$external_target/runtime-perf-bench/keep" \
  "$bench_bin" --micro --output "target/runtime-perf-bench"
assert_rejected "runtime-perf-bench target symlink trailing slash" "$external_target/runtime-perf-bench/keep" \
  "$bench_bin" --micro --output "target/runtime-perf-bench/"
rm -f -- target
mv -- "$target_backup_parent/target-backup" target
rm -rf -- "$target_backup_parent"
target_backup_parent=""

root_link_parent="$(mktemp -d)"
ln -s "$repo_root" "$root_link_parent/repo"
if ! python3 "$root_link_parent/repo/scripts/require_target_output_dir.py" \
  "$root_link_parent/repo" "target/perf-gate-via-rootlink" \
  >"$selfcheck_out" 2>"$selfcheck_err"; then
  rm -rf -- "$root_link_parent"
  fail "invocation through a repository-root symlink was rejected"
fi
server_bin=""
if [[ -x "$repo_root/target/debug/wild-agent-os-core" ]]; then
  server_bin="$repo_root/target/debug/wild-agent-os-core"
elif [[ -x "$repo_root/target/release/wild-agent-os-core" ]]; then
  server_bin="$repo_root/target/release/wild-agent-os-core"
fi
if [[ -n "$server_bin" ]]; then
  if ! RUNTIME_BENCH_OUTPUT_DIR="target/perf-gate-via-rootlink" \
    AGENTOS_PERF_SERVER_BIN="$server_bin" \
    "$root_link_parent/repo/scripts/bench_runtime.sh" --micro \
    >"$selfcheck_out" 2>"$selfcheck_err"; then
    rm -rf -- "$root_link_parent"
    fail "bench_runtime.sh failed when invoked through a repository-root symlink"
  fi
fi
[[ -f "$sentinel/keep" ]] || fail "repository-root symlink invocation deleted the external sentinel"
python3 "$repo_root/scripts/require_target_output_dir.py" --delete \
  "$repo_root" "target/perf-gate-via-rootlink"
rm -rf -- "$root_link_parent"

python3 - "$repo_root" "$sentinel/keep" <<'PY'
import importlib.util
import os
import sys
from pathlib import Path

repo = Path(sys.argv[1])
sentinel = Path(sys.argv[2])
spec = importlib.util.spec_from_file_location(
    "require_target_output_dir",
    repo / "scripts" / "require_target_output_dir.py",
)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

fixed_ns = 1_700_000_000_000_000_000
module.time.time_ns = lambda: fixed_ns
collision = repo / "target" / f".perf-delete-{os.getpid()}-{fixed_ns}-0"
source = repo / "target" / "perf-gate-noreplace"
collision.mkdir()
(collision / "keep").write_text("keep\n")
source.mkdir()
(source / "gone").write_text("gone\n")
module.delete_output_dir(repo, "target/perf-gate-noreplace")
if source.exists():
    raise SystemExit("delete left the output directory in place")
if not collision.is_dir() or (collision / "keep").read_text() != "keep\n":
    raise SystemExit("delete replaced or removed the existing temporary directory")
if not sentinel.is_file():
    raise SystemExit("delete collision test removed the external sentinel")
(collision / "keep").unlink()
collision.rmdir()
PY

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

nan_report = report()
nan_report["latency_ms"]["invocation_get"]["p95"] = float("nan")
bad_nan = run([nan_report, report(), report()])
if bad_nan.returncode == 0:
    raise SystemExit("NaN latency passed the gate")
if "not finite" not in bad_nan.stdout:
    raise SystemExit(f"NaN latency was not rejected as non-finite:\n{bad_nan.stdout}")

negative_report = report()
negative_report["latency_ms"]["invocation_create"]["p50"] = -1.0
negative_report["latency_ms"]["invocation_create"]["samples"] = -3
bad_neg = run([negative_report, report(), report()])
if bad_neg.returncode == 0:
    raise SystemExit("negative latency or samples passed the gate")
if "negative" not in bad_neg.stdout:
    raise SystemExit(f"negative latency was not rejected:\n{bad_neg.stdout}")

for field, mutate in (
    ("concurrent.ok", lambda item: item["concurrent"].__setitem__("ok", -1)),
    ("concurrent.throughput_rps", lambda item: item["concurrent"].__setitem__("throughput_rps", -1.0)),
    (
        "storage.invocations_json_bytes_per_invocation",
        lambda item: item["storage"].__setitem__("invocations_json_bytes_per_invocation", -1.0),
    ),
):
    bad_report = report()
    mutate(bad_report)
    result = run([bad_report, report(), report()])
    if result.returncode == 0:
        raise SystemExit(f"negative {field} passed the gate")
    if "negative" not in result.stdout:
        raise SystemExit(f"negative {field} was not rejected:\n{result.stdout}")

print("perf gate self-check passed")
PY
