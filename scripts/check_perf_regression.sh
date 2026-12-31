#!/usr/bin/env bash
# CI performance gate. Shared runners are noisy, so this check uses the median
# of three debug ci-micro runs and hang/stall bounds rather than a tight
# historical baseline. See docs/38-performance.md.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$repo_root"

# The Rust workflow builds a debug server (`cargo build --locked --workspace`).
# Pin that binary so a leftover release build cannot mix profiles.
if [[ -z "${AGENTOS_PERF_SERVER_BIN:-}" && -x target/debug/wild-agent-os-core ]]; then
  export AGENTOS_PERF_SERVER_BIN="$repo_root/target/debug/wild-agent-os-core"
fi

reps="${PERF_CHECK_REPS:-3}"
base_dir="${RUNTIME_BENCH_OUTPUT_DIR:-target/runtime-perf-bench}"
python3 "$repo_root/scripts/require_target_output_dir.py" "$repo_root" "$base_dir"

reports=()
for i in $(seq 1 "$reps"); do
  export RUNTIME_BENCH_OUTPUT_DIR="$base_dir/rep$i"
  ./scripts/bench_runtime.sh --micro
  reports+=("$RUNTIME_BENCH_OUTPUT_DIR/report.json")
done

python3 "$repo_root/scripts/check_perf_report.py" "$reps" "${reports[@]}"
