#!/usr/bin/env bash
# Mint a local HS256 token for development. Writes mode-600 files and never
# prints the signing secret or the token.
set -euo pipefail

OUT="${LOCAL_TOKEN_FILE:-./local-agent.jwt}"
HEADER_OUT="${LOCAL_AUTH_HEADER_FILE:-./auth.header}"
TENANT="${LOCAL_TENANT:-local}"
PROJECT="${LOCAL_PROJECT:-dev}"
ACTOR="${LOCAL_ACTOR:-local-user}"
ROLES="${LOCAL_ROLES:-DA}"
EXP_SECONDS="${LOCAL_TOKEN_EXP_SECONDS:-3600}"

usage() {
  cat <<'EOF'
Usage: scripts/mint_local_token.sh [--out PATH] [--header PATH]

Requires AGENTOS_JWT_SECRET (at least 32 bytes), the same value Core was
started with. Writes a JWT file and a curl header file, both mode 600.
The token is not printed.

Optional environment:
  LOCAL_TENANT LOCAL_PROJECT LOCAL_ACTOR LOCAL_ROLES LOCAL_TOKEN_EXP_SECONDS
  LOCAL_TOKEN_FILE LOCAL_AUTH_HEADER_FILE

Inside the repository, token files must end with .jwt and header files must be
auth.header or end with .auth.header, so git ignores the generated credentials.
EOF
}

while (($#)); do
  case "$1" in
    --out) OUT="$2"; shift 2 ;;
    --header) HEADER_OUT="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

need() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "mint_local_token: missing $1. $2" >&2
    exit 2
  }
}
need python3 "Install Python 3."

# Keep generated credentials on ignored paths so a custom --out name cannot be committed.
require_ignored_credential_path() {
  local path="$1"
  local kind="$2"
  local resolved
  resolved="$(python3 - "$REPO_ROOT" "$path" <<'PY'
import os, sys
root, path = sys.argv[1:]
print(os.path.realpath(os.path.join(os.getcwd(), path) if not os.path.isabs(path) else path))
PY
)"
  case "$resolved" in
    "$REPO_ROOT"/*)
      case "$kind:$resolved" in
        token:*.jwt) ;;
        header:*/auth.header|header:*.auth.header) ;;
        token:*)
          echo "mint_local_token: token output inside the repo must end with .jwt so git ignores it. Next step: pass --out data/local-agent.jwt or another *.jwt path." >&2
          exit 2
          ;;
        header:*)
          echo "mint_local_token: header output inside the repo must be auth.header or end with .auth.header so git ignores it. Next step: pass --header data/auth.header or another *.auth.header path." >&2
          exit 2
          ;;
      esac
      ;;
  esac
}

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
require_ignored_credential_path "$OUT" token
require_ignored_credential_path "$HEADER_OUT" header

python3 - "$OUT" "$HEADER_OUT" "$TENANT" "$PROJECT" "$ACTOR" "$ROLES" "$EXP_SECONDS" <<'PY'
import base64
import hashlib
import hmac
import json
import os
import sys
import time

out, header_out, tenant, project, actor, role_string, exp_seconds = sys.argv[1:]
secret = os.environ.get("AGENTOS_JWT_SECRET", "")
if len(secret.encode()) < 32:
    raise SystemExit(
        "mint_local_token: AGENTOS_JWT_SECRET must be at least 32 bytes. "
        "Export the same secret Core was started with. "
        "Example: export AGENTOS_JWT_SECRET=\"$(openssl rand -hex 32)\""
    )
if tenant.strip() in {"", "default"} or project.strip() in {"", "default"}:
    raise SystemExit("mint_local_token: LOCAL_TENANT and LOCAL_PROJECT must be non-empty and not 'default'")
roles = [role.strip() for role in role_string.split(",") if role.strip()]
if not roles:
    raise SystemExit("mint_local_token: LOCAL_ROLES must name at least one role, usually DA")
try:
    ttl = int(exp_seconds)
except ValueError as error:
    raise SystemExit("mint_local_token: LOCAL_TOKEN_EXP_SECONDS must be an integer") from error
if ttl < 60 or ttl > 86400:
    raise SystemExit("mint_local_token: LOCAL_TOKEN_EXP_SECONDS must be between 60 and 86400")

def encode(value: bytes) -> bytes:
    return base64.urlsafe_b64encode(value).rstrip(b"=")

header = encode(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
claims = {
    "sub": actor,
    "tenant_id": tenant,
    "project_id": project,
    "roles": roles,
    "exp": int(time.time()) + ttl,
}
payload = encode(json.dumps(claims, separators=(",", ":")).encode())
signed = header + b"." + payload
signature = encode(hmac.new(secret.encode(), signed, hashlib.sha256).digest())
token = (signed + b"." + signature).decode("ascii")

def write_private(path: str, content: str) -> None:
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
    if os.path.islink(path):
        raise SystemExit(f"mint_local_token: refusing to write through symlink {path}")
    fd = os.open(path, flags, 0o600)
    with os.fdopen(fd, "w", encoding="ascii") as handle:
        handle.write(content)
    os.chmod(path, 0o600)

write_private(out, token + "\n")
write_private(header_out, "Authorization: Bearer " + token + "\n")
print(f"mint_local_token: wrote {out} and {header_out} (mode 600; token not printed)")
print(f"mint_local_token: tenant={tenant} project={project} roles={','.join(roles)} expires_in={ttl}s")
PY
