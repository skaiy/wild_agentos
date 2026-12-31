# Ten-minute quickstart

This is the shortest path from a fresh clone to one agent answering a message.
If `AGENT_OS_GATEWAY_BASE_URL` and `AGENT_OS_GATEWAY_API_KEY` are both set, the
quickstart uses that real gateway and does not hide a provider failure. If
neither is set, it uses a **local echo model**: a tiny local server that
repeats your message and labels every answer `[local-echo]`. That is not a
real language model. If the echo server is down, chat fails; the quickstart
does not invent a successful answer.

A Chinese version is in [00-quickstart.zh.md](00-quickstart.zh.md).

## What you need

| Need | Debian/Ubuntu | Fedora | Arch Linux | macOS |
| --- | --- | --- | --- | --- |
| Rust 1.92.0 | [rustup](https://rustup.rs); `rust-toolchain.toml` pins the version | same | same | same |
| C++ compiler and standard library | `sudo apt-get install -y build-essential cmake` | `sudo dnf install -y gcc gcc-c++ libstdc++-devel cmake` | `sudo pacman -S --needed base-devel cmake` | `xcode-select --install` |
| Protocol Buffers | `sudo apt-get install -y protobuf-compiler` | `sudo dnf install -y protobuf-compiler` | `sudo pacman -S --needed protobuf` | `brew install protobuf` |
| Python 3 and curl | usually preinstalled | usually preinstalled | usually preinstalled | usually preinstalled |

Native Windows is not a documented onboarding path. Use WSL with the
Debian/Ubuntu packages.

RocksDB and tree-sitter need a C++ compiler that can include `<memory>` and a
linker that can find the C++ standard library (`libstdc++` on Linux, `libc++`
on macOS). If `c++` is clang and those checks fail, `doctor` reports it.
Setting `CXX=g++` alone is not enough when the default linker still cannot
find `libstdc++`. The quickstart retries with gcc/g++ as compiler and linker.

## One command

```bash
git clone https://github.com/skaiy/wild_agentos.git
cd wild_agentos
./scripts/quickstart.sh
```

Or `make quickstart`.

To use a real model for that first reply, export both gateway variables first.
Do not put the key in git:

```bash
export AGENT_OS_GATEWAY_BASE_URL="https://your-gateway.example"
export AGENT_OS_GATEWAY_API_KEY="your-key"
./scripts/quickstart.sh
```

The script:

1. Checks that the C++ compiler and linker can build native dependencies.
2. Builds `wild-agent-os-core` if needed.
3. Uses the configured gateway, or starts the local echo model.
4. Starts Core with a throwaway local JWT secret (never printed).
5. Creates one agent and sends `hello from quickstart`.
6. Prints the answer and shuts down.

To keep the servers running:

```bash
./scripts/quickstart.sh --keep-running
```

## Check the machine first

After the first build, run the binary so the command does not recompile:

```bash
./target/debug/wild-agent-os-core --help
./target/debug/wild-agent-os-core doctor
```

`doctor` checks the toolchain, C++ headers and `libstdc++` linking,
`config.yaml`, HTTP/gRPC ports, embedding, the LLM gateway, and the auth mode
in `AGENTOS_AUTH_MODE`. Local HS256 requires `AGENTOS_JWT_SECRET`. OIDC
requires `AGENTOS_OIDC_JWKS_URL`, `AGENTOS_OIDC_ISSUER`, and
`AGENTOS_OIDC_AUDIENCE`. It never prints secret values. For the gateway URL
it drops the username, password, query, fragment, and credentials in path
parameters such as `;jsessionid=`. Ordinary path segments stay visible. A URL
that cannot be parsed is not printed verbatim. A missing local JWT secret is a
**FAIL** with the next command to run.

## Start Core yourself

Local development uses HS256. Startup refuses to run without an explicit
secret of at least 32 bytes. A missing secret is reported as an HS256 local
development error, not as an OIDC error.

```bash
export AGENTOS_JWT_SECRET="$(openssl rand -hex 32)"
./target/debug/wild-agent-os-core
```

`GET http://127.0.0.1:8080/health` should return 200.

A local Core process listens for gRPC on `127.0.0.1:50051`.
`docker-compose.yml` publishes that port and sets
`AGENT_OS_API_GRPC_ADDR=0.0.0.0:50051`.

The shipped `config.yaml` leaves the LLM gateway empty. Chat then fails closed
with `llm_not_configured` and a hint. Embedding is enabled by default and
expects Ollama on port 11434 unless you configure another provider. Chat can
still run when embedding is down; knowledge-base indexing cannot.

Copy `.env.example` only as a local checklist. Fill `AGENTOS_JWT_SECRET` with
a generated value. Leave gateway fields empty unless you have a real key.

## Talk to an agent

Agent routes need a verified JWT with `tenant_id`, `project_id`, and the `DA`
role. Mint one into mode-600 files; the token is not printed:

```bash
./scripts/mint_local_token.sh
```

The default files are `local-agent.jwt` and `auth.header`. Git ignores `*.jwt`,
`auth.header`, and `*.auth.header`, including uppercase suffixes such as
`.JWT` and `.AUTH.HEADER`. If you pass `--out` or `--header` inside the
repository, use those suffixes so the generated credentials stay ignored.

Then:

```bash
# Token stays in a mode-600 file; do not paste it into the command line.
curl -sS -X POST http://127.0.0.1:8080/api/v1/agents \
  -H @./auth.header \
  -H 'Content-Type: application/json' \
  --data '{"name":"My first agent"}'
```

Send `POST /api/v1/agents/<id>/chat` with `{"message":"..."}`.

The demo-tenant helper in [28-demo-tenant.md](28-demo-tenant.md) is a separate
path for the fictional demo tenant.

## If something fails

| Symptom | What to do |
| --- | --- |
| `protoc` not found | Install the Protocol Buffers package for your OS. |
| `fatal error: 'memory' file not found` | The default `c++` cannot compile the standard library. Install `build-essential` or the OS equivalent. |
| `unable to find library -lstdc++` | The default linker cannot find `libstdc++`. Install g++/`libstdc++`, or let quickstart/`make build` retry with gcc. |
| `AGENTOS_JWT_SECRET must be configured` | Export a 32+ byte secret, or run the quickstart. |
| Chat `llm_not_configured` | Configure a real gateway, or use the local echo model. |
| Port 8080 in use | Set `AGENT_OS_HTTP_PORT` to a free port. |
| Knowledge upload not indexed | Start Ollama on port 11434, configure another embedding provider, or set `AGENT_OS_EMBEDDING_ENABLED=false`. |

Production identity is OIDC, not HS256. See [17-isolation-contract.md](17-isolation-contract.md).
