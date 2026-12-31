#!/usr/bin/env bash
# One-command local quickstart. Builds Core if needed, starts Core, creates one
# agent, and chats. If AGENT_OS_GATEWAY_BASE_URL and AGENT_OS_GATEWAY_API_KEY
# are both set, that real gateway is used and failures are not hidden. If
# neither is set, a clearly labeled local echo model is used instead.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KEEP_RUNNING=0
SKIP_BUILD=0
TIMEOUT_SECS="${WAO_QUICKSTART_TIMEOUT_SECS:-120}"

usage() {
  cat <<'EOF'
Usage: scripts/quickstart.sh [--keep-running] [--skip-build]

  --keep-running  Leave Core (and the local echo model, if used) running after the chat.
  --skip-build    Use an already built target/debug/wild-agent-os-core.

If both AGENT_OS_GATEWAY_BASE_URL and AGENT_OS_GATEWAY_API_KEY are set, the
quickstart uses that real gateway. Otherwise it starts a local echo model.
The echo model is labeled in every answer. It is not a language model.
EOF
}

while (($#)); do
  case "$1" in
    --keep-running) KEEP_RUNNING=1; shift ;;
    --skip-build) SKIP_BUILD=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

cd "$REPO_ROOT"

need() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "quickstart: missing $1. $2" >&2
    exit 2
  }
}

need python3 "Install Python 3."
need curl "Install curl."
need cargo "Install Rust from https://rustup.rs."
need rustc "Install Rust from https://rustup.rs."
need protoc "Install Protocol Buffers (Debian/Ubuntu: sudo apt-get install protobuf-compiler)."

# Prefer a C++ toolchain that can actually compile and link. Some machines
# point `cc`/`c++` at clang without a matching libstdc++.
# shellcheck source=scripts/native_build_env.sh
source "$REPO_ROOT/scripts/native_build_env.sh"
wao_prepare_native_build_env

free_port() {
  python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()'
}

BIN="$REPO_ROOT/target/debug/wild-agent-os-core"
if [[ "$SKIP_BUILD" -eq 0 || ! -x "$BIN" ]]; then
  echo "quickstart: building wild-agent-os-core"
  cargo build --locked --bin wild-agent-os-core
fi
if [[ ! -x "$BIN" ]]; then
  echo "quickstart: binary missing after build: $BIN" >&2
  exit 1
fi

WORK="$(mktemp -d)"
ECHO_PID=""
CORE_PID=""
stop_children() {
  for pid in "$CORE_PID" "$ECHO_PID"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
}
cleanup() {
  if [[ "$KEEP_RUNNING" -eq 1 ]]; then
    return
  fi
  stop_children
  rm -rf "$WORK"
}
trap cleanup EXIT
trap 'KEEP_RUNNING=0; cleanup; exit 130' INT TERM

HTTP_PORT="$(free_port)"
GRPC_PORT="$(free_port)"
ECHO_PORT="$(free_port)"
TOKEN_FILE="$WORK/quickstart.jwt"
HEADER_FILE="$WORK/auth.header"
SECRET_FILE="$WORK/jwt.secret"

umask 077
python3 - "$SECRET_FILE" <<'PY'
import os, sys
path = sys.argv[1]
secret = os.urandom(32).hex()
fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(fd, "w", encoding="ascii") as out:
    out.write(secret)
PY

USE_REAL_GATEWAY=0
GATEWAY_BASE="${AGENT_OS_GATEWAY_BASE_URL:-}"
GATEWAY_KEY="${AGENT_OS_GATEWAY_API_KEY:-}"
GATEWAY_MODEL="${AGENT_OS_GATEWAY_DEFAULT_MODEL:-local-echo}"
if [[ -n "$GATEWAY_BASE" || -n "$GATEWAY_KEY" ]]; then
  if [[ -z "$GATEWAY_BASE" || -z "$GATEWAY_KEY" ]]; then
    echo "quickstart: set both AGENT_OS_GATEWAY_BASE_URL and AGENT_OS_GATEWAY_API_KEY, or unset both to use the labeled local echo model." >&2
    exit 2
  fi
  USE_REAL_GATEWAY=1
  echo "quickstart: using the configured LLM gateway (API key not shown)"
else
  echo "quickstart: starting local echo model on 127.0.0.1:${ECHO_PORT} (not a real LLM)"
  python3 "$REPO_ROOT/scripts/local_echo_llm.py" --port "$ECHO_PORT" >"$WORK/echo.log" 2>&1 &
  ECHO_PID=$!

  deadline=$((SECONDS + 20))
  until curl -sf --max-time 1 "http://127.0.0.1:${ECHO_PORT}/health" >/dev/null; do
    if ! kill -0 "$ECHO_PID" 2>/dev/null; then
      echo "quickstart: local echo model exited" >&2
      cat "$WORK/echo.log" >&2
      exit 1
    fi
    if (( SECONDS >= deadline )); then
      echo "quickstart: local echo model did not become ready" >&2
      exit 1
    fi
    sleep 0.2
  done
  GATEWAY_BASE="http://127.0.0.1:${ECHO_PORT}"
  GATEWAY_KEY="local-echo-not-a-real-key"
  GATEWAY_MODEL="local-echo"
fi

# JWT secret is read from a mode-600 file into the child environment only.
# It is never printed.
set -a
# shellcheck disable=SC1090
AGENTOS_JWT_SECRET="$(cat "$SECRET_FILE")"
set +a

echo "quickstart: starting Core on HTTP ${HTTP_PORT}"
env \
  AGENTOS_JWT_SECRET="$AGENTOS_JWT_SECRET" \
  AGENTOS_DATA_DIR="$WORK/data" \
  AGENT_OS_HTTP_PORT="$HTTP_PORT" \
  AGENT_OS_API_GRPC_ADDR="127.0.0.1:${GRPC_PORT}" \
  AGENT_OS_OUTPUT_DIRECTORY="$WORK/output" \
  AGENT_OS_MEMORY_L0_PATH="$WORK/l0" \
  AGENT_OS_GATEWAY_BASE_URL="$GATEWAY_BASE" \
  AGENT_OS_GATEWAY_API_KEY="$GATEWAY_KEY" \
  AGENT_OS_GATEWAY_DEFAULT_MODEL="$GATEWAY_MODEL" \
  AGENT_OS_EMBEDDING_ENABLED="false" \
  "$BIN" >"$WORK/core.log" 2>&1 &
CORE_PID=$!

deadline=$((SECONDS + TIMEOUT_SECS))
status=""
while (( SECONDS < deadline )); do
  if ! kill -0 "$CORE_PID" 2>/dev/null; then
    echo "quickstart: Core exited before /health became ready" >&2
    tail -n 80 "$WORK/core.log" >&2
    exit 1
  fi
  status="$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:${HTTP_PORT}/health" || true)"
  [[ "$status" == "200" ]] && break
  sleep 0.5
done
if [[ "$status" != "200" ]]; then
  echo "quickstart: /health did not return 200 (last status: ${status:-none})" >&2
  tail -n 80 "$WORK/core.log" >&2
  exit 1
fi

python3 - "$SECRET_FILE" "$TOKEN_FILE" "$HEADER_FILE" <<'PY'
import base64, hashlib, hmac, json, os, sys, time
secret_file, token_file, header_file = sys.argv[1:]
secret = open(secret_file, encoding="ascii").read().strip().encode()

def encode(value: bytes) -> bytes:
    return base64.urlsafe_b64encode(value).rstrip(b"=")

header = encode(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
claims = {
    "sub": "quickstart-user",
    "tenant_id": "quickstart",
    "project_id": "local",
    "roles": ["DA"],
    "exp": int(time.time()) + 3600,
}
payload = encode(json.dumps(claims, separators=(",", ":")).encode())
signed = header + b"." + payload
signature = encode(hmac.new(secret, signed, hashlib.sha256).digest())
token = (signed + b"." + signature).decode("ascii")
for path, content in ((token_file, token + "\n"), (header_file, "Authorization: Bearer " + token + "\n")):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="ascii") as out:
        out.write(content)
PY

CREATE_BODY="$WORK/create.json"
CREATE_CODE="$(curl -sS -o "$CREATE_BODY" -w '%{http_code}' \
  -X POST "http://127.0.0.1:${HTTP_PORT}/api/v1/agents" \
  -H @"$HEADER_FILE" \
  -H 'Content-Type: application/json' \
  --data '{"name":"Quickstart agent","description":"Created by scripts/quickstart.sh"}')"
if [[ "$CREATE_CODE" != "201" ]]; then
  echo "quickstart: creating an agent failed (HTTP $CREATE_CODE)" >&2
  cat "$CREATE_BODY" >&2
  exit 1
fi
AGENT_ID="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["id"])' "$CREATE_BODY")"
echo "quickstart: created agent ${AGENT_ID}"

CHAT_BODY="$WORK/chat.json"
CHAT_CODE="$(curl -sS -o "$CHAT_BODY" -w '%{http_code}' \
  -X POST "http://127.0.0.1:${HTTP_PORT}/api/v1/agents/${AGENT_ID}/chat" \
  -H @"$HEADER_FILE" \
  -H 'Content-Type: application/json' \
  --data '{"message":"hello from quickstart"}')"
if [[ "$CHAT_CODE" != "200" ]]; then
  echo "quickstart: chat failed (HTTP $CHAT_CODE)" >&2
  cat "$CHAT_BODY" >&2
  if [[ "$USE_REAL_GATEWAY" -eq 1 ]]; then
    echo "quickstart: the configured gateway failed; the local echo model was not used as a fallback." >&2
  else
    echo "If this mentions llm_not_configured, the local echo model was not used." >&2
  fi
  exit 1
fi

python3 - "$CHAT_BODY" "$USE_REAL_GATEWAY" <<'PY'
import json, sys
body = json.load(open(sys.argv[1], encoding="utf-8"))
use_real = sys.argv[2] == "1"
answer = body.get("answer") or ""
if not answer.strip():
    raise SystemExit("quickstart: chat returned HTTP 200 but the answer was empty")
if use_real:
    if "[local-echo]" in answer:
        raise SystemExit("quickstart: a real gateway was configured, but the answer looks like the local echo model")
    print("quickstart: first agent chat succeeded with the configured gateway")
else:
    if "[local-echo]" not in answer:
        raise SystemExit("quickstart: chat succeeded but the answer was not labeled as the local echo model")
    if "hello from quickstart" not in answer:
        raise SystemExit("quickstart: local echo model did not echo the user message")
    print("quickstart: first agent chat succeeded")
print(answer)
PY

if [[ "$KEEP_RUNNING" -eq 1 ]]; then
  echo "quickstart: Core HTTP http://127.0.0.1:${HTTP_PORT}"
  if [[ "$USE_REAL_GATEWAY" -eq 1 ]]; then
    echo "quickstart: using the configured LLM gateway (API key not shown)"
  else
    echo "quickstart: local echo model http://127.0.0.1:${ECHO_PORT} (not a real LLM)"
  fi
  echo "quickstart: token file ${TOKEN_FILE} (mode 600; do not commit)"
  echo "quickstart: press Ctrl-C to stop"
  KEEP_RUNNING=0
  trap 'KEEP_RUNNING=0; cleanup; exit 130' INT TERM
  wait "$CORE_PID"
fi
