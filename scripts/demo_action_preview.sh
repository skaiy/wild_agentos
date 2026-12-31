#!/usr/bin/env bash
# Run the in-process ontology action preview demo.
# Uses an in-memory graph and fictional EV-repair objects only.
set -euo pipefail
cd "$(dirname "$0")/.."
export CXX="${CXX:-g++}"
export CC="${CC:-gcc}"
if [ -d /usr/lib/gcc/x86_64-linux-gnu/13 ]; then
  export LIBRARY_PATH="/usr/lib/gcc/x86_64-linux-gnu/13${LIBRARY_PATH:+:$LIBRARY_PATH}"
fi
cargo run --locked --quiet --bin action-preview-demo
