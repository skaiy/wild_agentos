#!/usr/bin/env bash
# Add SemVer, declared capabilities/permissions, schemas, and a content-hash
# lockfile to Skill packages that still use the v1 manifest.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TARGET="${1:-}"
if [[ -z "$TARGET" ]]; then
  echo "Usage: $0 <skill-dir-or-parent>" >&2
  exit 2
fi
cd "$ROOT"
cargo run --locked --quiet --bin skill-migrate -- "$TARGET"
