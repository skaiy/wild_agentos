#!/usr/bin/env bash
# Check that local token minting writes private files and never prints the token.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK="$(mktemp -d)"
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

# Missing secret must fail closed.
set +e
env -u AGENTOS_JWT_SECRET "$REPO_ROOT/scripts/mint_local_token.sh" \
  --out "$WORK/missing.jwt" --header "$WORK/missing.header" >"$WORK/missing.out" 2>"$WORK/missing.err"
status=$?
set -e
if [[ "$status" -eq 0 ]]; then
  echo "test_mint_local_token: missing secret should fail" >&2
  exit 1
fi
grep -Fq "AGENTOS_JWT_SECRET" "$WORK/missing.err"

SECRET="$(python3 -c 'import os; print(os.urandom(32).hex())')"
export AGENTOS_JWT_SECRET="$SECRET"
"$REPO_ROOT/scripts/mint_local_token.sh" \
  --out "$WORK/local-agent.jwt" --header "$WORK/auth.header" >"$WORK/mint.out"

python3 - "$WORK" "$SECRET" <<'PY'
import os, stat, sys
from pathlib import Path
work, secret = sys.argv[1:]
token_path = Path(work) / "local-agent.jwt"
header_path = Path(work) / "auth.header"
stdout = (Path(work) / "mint.out").read_text(encoding="utf-8")
token = token_path.read_text(encoding="ascii").strip()
header = header_path.read_text(encoding="ascii")
if token.count(".") != 2:
    raise SystemExit("minted token is not a JWT")
if secret in stdout or token in stdout:
    raise SystemExit("mint output leaked a secret or token")
if not header.startswith("Authorization: Bearer "):
    raise SystemExit("header file is missing the bearer prefix")
for path in (token_path, header_path):
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode != 0o600:
        raise SystemExit(f"{path} mode is {oct(mode)}, expected 0o600")
print("test_mint_local_token: passed")
PY

# A non-default token filename inside the repo must be ignored, and unrelated
# source files must stay visible to git.
CUSTOM_JWT="$REPO_ROOT/reviewer-local-token.jwt"
CUSTOM_HEADER="$REPO_ROOT/reviewer-local.auth.header"
cleanup_custom() {
  rm -f "$CUSTOM_JWT" "$CUSTOM_HEADER"
  rm -rf "$WORK"
}
trap cleanup_custom EXIT
"$REPO_ROOT/scripts/mint_local_token.sh" \
  --out "$CUSTOM_JWT" --header "$CUSTOM_HEADER" >"$WORK/custom.out"
if grep -Fq "$SECRET" "$WORK/custom.out"; then
  echo "test_mint_local_token: custom mint output leaked the secret" >&2
  exit 1
fi
git -C "$REPO_ROOT" check-ignore -q -- "$CUSTOM_JWT"
git -C "$REPO_ROOT" check-ignore -q -- "$CUSTOM_HEADER"
git -C "$REPO_ROOT" check-ignore -q -- "$REPO_ROOT/reviewer-local-token.JWT"
git -C "$REPO_ROOT" check-ignore -q -- "$REPO_ROOT/reviewer-local.AUTH.HEADER"
git -C "$REPO_ROOT" check-ignore -q -- "$REPO_ROOT/AUTH.HEADER"
if git -C "$REPO_ROOT" check-ignore -q -- "$REPO_ROOT/src/cli.rs"; then
  echo "test_mint_local_token: ignore patterns hid an unrelated source file" >&2
  exit 1
fi
set +e
"$REPO_ROOT/scripts/mint_local_token.sh" \
  --out "$REPO_ROOT/reviewer-local-token" --header "$CUSTOM_HEADER" >"$WORK/bad.out" 2>"$WORK/bad.err"
bad_status=$?
set -e
if [[ "$bad_status" -eq 0 ]]; then
  echo "test_mint_local_token: in-repo token without .jwt should be rejected" >&2
  exit 1
fi
grep -Fq ".jwt" "$WORK/bad.err"
echo "test_mint_local_token: ignore checks passed"
