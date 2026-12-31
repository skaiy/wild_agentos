#!/usr/bin/env bash
# Reproducible runtime benchmark. See docs/38-performance.md.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

profile_args=()
if [[ "${1:-}" == "--micro" ]]; then
  profile_args+=(--micro)
  shift
fi
if [[ $# -ne 0 ]]; then
  echo "Usage: $0 [--micro]" >&2
  exit 64
fi

output_dir="${RUNTIME_BENCH_OUTPUT_DIR:-target/runtime-perf-bench}"
case "$output_dir" in
  target/*) ;;
  *)
    echo "RUNTIME_BENCH_OUTPUT_DIR must be below target/ to prevent accidental deletion." >&2
    exit 64
    ;;
esac

server_bin="${AGENTOS_PERF_SERVER_BIN:-}"
if [[ -z "$server_bin" ]]; then
  if [[ -x target/release/wild-agent-os-core ]]; then
    server_bin="target/release/wild-agent-os-core"
  elif [[ -x target/debug/wild-agent-os-core ]]; then
    server_bin="target/debug/wild-agent-os-core"
  else
    cargo build --locked --release --bin wild-agent-os-core
    server_bin="target/release/wild-agent-os-core"
  fi
fi

rm -rf -- "$output_dir"
AGENTOS_PERF_SERVER_BIN="$server_bin" \
  cargo run --release --locked --bin runtime-perf-bench -- --output "$output_dir" "${profile_args[@]}"
echo "Reports written to $output_dir/report.json and $output_dir/report.md"
