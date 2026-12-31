# Wild AgentOS
<div align="center">

<img src="assets/logo_transparent.png" width="120" alt="Wild AgentOS Logo" />

**A governed operating system for teams that run multiple AI agents**

[![Star on GitHub](https://img.shields.io/github/stars/skaiy/wild_agentos?style=flat)](https://github.com/skaiy/wild_agentos)
[![Rust](https://img.shields.io/badge/Rust-2021-orange.svg)](https://www.rust-lang.org/)
[![License](https://img.shields.io/badge/license-AGPL--3.0-blue.svg)](LICENSE)
[![gRPC](https://img.shields.io/badge/gRPC-Protocol-green.svg)](https://grpc.io/)
[![Knowledge Graph](https://img.shields.io/badge/Knowledge%20Graph-Oxigraph-purple.svg)](https://oxigraph.org/)
[![Release](https://img.shields.io/badge/release-v0.7.0-blue)](https://github.com/skaiy/wild_agentos/releases)

---

[**English**](README.md) · [**中文**](README.zh.md) · [**Design detail →**](docs/13-DESIGN_DETAIL.md)

<img src="assets/github-readme.png" alt="Wild AgentOS" width="100%" />

</div>

---

## What is Wild AgentOS?

Wild AgentOS is a **governed operating system for multi-agent work**, built in
Rust (a systems programming language). It helps teams coordinate AI agents through PDCA (Plan, Do, Check, Act),
share knowledge, and keep an auditable record of work and decisions.

It is designed around tenant and project boundaries. A verified JWT (an
identity token) carries tenant/project isolation claims (`IsolationClaims`).
The system uses those claims to select the caller's graph, vector, file, and
work-record storage. Missing or invalid identity means access is refused; a
caller cannot select another tenant's storage. This applies to the
claims-scoped interfaces, not every legacy HTTP endpoint. The naming scheme
does not migrate historical data—see the [Isolation Contract](docs/17-isolation-contract.md).

Domain-specific conversation belongs in the client or an optional example pack
such as `ev-repair`, not in the core middleware.

## What you get

- **Coordinated work:** Rust-based PDCA workflows, task services, and an event
  audit trail for multi-agent Plan/Do/Check/Act work.
- **Shared knowledge and retrieval:** an Oxigraph knowledge graph (a structured
  store) queried with SPARQL, plus embedded vector retrieval for finding
  relevant information.
- **Controlled knowledge changes:** drafts from CSV, JSON Schema, OpenAPI, and
  SQL DDL can be checked, placed in a staging area, reviewed, and—when
  approved—written to production data. Drafts never become official
  definitions automatically.
- **Human oversight and evidence:** high-risk or approval-held Actions require
  a decision; low-risk Actions can commit only when their policy permits it.
  The system records checks, reviews, audit events, and read-back evidence.
  Entity-resolution suggestions (whether two records are the same entity) are
  staged and never merged automatically.
- **Identity and integrations:** production uses OIDC/JWKS identity validation;
  local development has a separate development signing mode. gRPC is available
  for service-to-service communication, and MCP (Model Context Protocol) can
  expose explicitly published, tenant-scoped Skills. The outbound A2A adapter
  is optional, off by default, and best-effort only.
- **Governed packages:** Logic and Skill packages have immutable versions,
  tenant-scoped visibility, and recorded install, upgrade, and rollback steps.
  Promotion requires defined gates, review evidence, and human approval.
- **Fact provenance:** a server-minted PROV-O companion graph records where
  staged facts and governance decisions came from. Scoped read APIs return
  links or a uniform not-found response; oversized scans fail closed instead
  of returning partial data.
- **Example knowledge packs:** a CI gate checks filesystem packs (anchors,
  SHACL, golden I/O, audit samples). The fictional `ev-repair-fault-kb`
  showcase pack exercises that gate without touching production data.
- **Server-held agent definitions:** scoped agents can store immutable
  definition revisions (prompt, model, optional output shape). Invocations can
  pin a revision at create time when execution is enabled.
- **Durable inputs and metering:** the artifact store accepts immutable
  `input_snapshot` JSON with kind filtering and strengthened secret detection
  (including disguised credentials inside JSON). Production invocation runs
  record token and cost usage when a cost source is configured; otherwise they
  fail closed rather than reporting success without usage.
- **Tenant memory bounds:** task completion archives into the run's own
  tenant L0 store, with per-process handle limits and registry bounds. Completed
  task records stay readable after restart.
- **Hardened service edges:** gRPC requires the same verified JWT as HTTP and
  blocks LLM gateway `base_url` redirects that would send configured API keys
  elsewhere. MCP skill exposure, publish gates, scoped core writes, event
  ingest allowlists, and gateway SSE paths follow the same tenant/project
  boundaries.

The companion Admin control-plane and online-job-list user interfaces are
separate products. They are not in this repository, and they are not available
to anonymous users. You can build, run, and try Core from this repository
alone.

## v0.6: Online corpus jobs, with people in control

v0.6.0 adds authenticated online-corpus jobs within the same tenant/project
boundary. Watchers are enabled by default but only watch configured source
versions and place one job in the queue for each new version. A deployment can
turn that polling and queueing off without deleting retained jobs, cursors,
reviews, or audit records. Watchers do not fetch source URLs, calculate content
changes, or run jobs.

An authenticated person or service manually runs a queued job with supplied
text, extraction method, candidates, and a quality-check request. The job standardizes
the candidates, keeps their evidence in a staging area, runs checks, creates an
approval-held entity-resolution suggestion, and then awaits review.

The system keeps limited source-tracing and operational records, including
source versions, content digests, checks, review status, retries, capacity
pressure, and job state. Temporary sidecar failures retry at most three times;
identity, validation, and policy failures stop the job. CI verifies that failed,
invalid, cross-boundary, or unauthenticated paths cannot write production data.

Crucially, these jobs do **not** automatically merge entities, make an ontology
official, or write staged results to production. Those are explicit,
human-governed, auditable decisions.

## Release highlights

| Version | Date | Business summary |
|---|---:|---|
| **main (2026-10)** | — | PROV-O fact provenance with bounded fail-closed reads; knowledge-pack CI gate and EV-repair showcase pack; runtime-managed agent definitions; `input_snapshot` artifacts and stronger upload secret guards; tenant L0 quotas and readable completed tasks; invocation usage/cost metering; gRPC auth and gateway redirect hardening; MCP skill exposure isolation and broader security gates. |
| **v0.7.0** | 2026-09-13 | Core chat stays general-purpose; optional example packs can add domain help when selected. Teams can also view only their own tasks, guard records, and blackboard data, with sensitive details removed from guard views. |
| **v0.6.1** | 2026-09-09 | Generic Agent chat and completions are domain-neutral by default; workload OIDC now defines short-lived JWTs for `IsolationClaims` without sharing BFF signing secrets. |
| **v0.6.0** | 2026-09-08 | Authenticated online-corpus job records, manual staging runner, queue-only watchers, bounded source tracing and operational records, retry/capacity controls, and CI-proven production-write isolation. |
| **v0.5.0** | 2026-09-07 | Governed knowledge-engineering flow: staged extraction, quality and review, approval-held identity suggestions, evidence, health reporting, and compatibility-gated ontology design. |
| **v0.3.0** | 2026-09-05 | Versioned Logic and Skill packages, production identity validation, human-gated emerging tools, and optional read-time knowledge expansion. |
| **v0.2.0–v0.2.2** | 2026-09-05 | Package verification and publishing controls, scoped knowledge drafts and integrations, artifact storage, an optional external sandbox adapter, and reproducible deployment benchmarks. |
| **v0.1.5–v0.1.8** | 2026-08-18–2026-09-04 | Causal analysis, graph and memory foundations, Action review and audit controls, and tenant/project isolation with diagnosis and migration tooling. |

See the full [changelog](CHANGELOG.md).

## How governance works

- **Knowledge stays explainable:** Oxigraph stores the knowledge graph; SPARQL
  is the query language used to inspect it. Separate knowledge-graph areas keep
  tenant/project data distinct.
- **Changes require the right decision:** candidates are standardized against
  approved definitions, checked, staged, and reviewed. Production promotion and
  writing production data require explicit governed steps.
- **Evidence is independent:** deterministic checks, frozen reference cases,
  audit records, and production read-backs mean a model or worker saying
  “complete” is not treated as proof.
- **Access is contained:** verified tenant/project claims choose the storage
  boundary, so claims-scoped interfaces do not write across boundaries.

## Ten-minute quickstart

From a fresh clone to one agent answering a message. No paid model key is
required. If you already have `AGENT_OS_GATEWAY_BASE_URL` and
`AGENT_OS_GATEWAY_API_KEY` exported, the quickstart uses that real gateway.
Otherwise it starts a **local echo model** that labels every answer
`[local-echo]`. That echo model is not a real language model.

### Prerequisites

| Need | Debian/Ubuntu | Fedora | Arch Linux | macOS |
| --- | --- | --- | --- | --- |
| Rust 1.92.0 | [rustup](https://rustup.rs); `rust-toolchain.toml` pins the version | same | same | same |
| C++ compiler and standard library | `sudo apt-get install -y build-essential cmake` | `sudo dnf install -y gcc gcc-c++ libstdc++-devel cmake` | `sudo pacman -S --needed base-devel cmake` | `xcode-select --install` |
| Protocol Buffers | `sudo apt-get install -y protobuf-compiler` | `sudo dnf install -y protobuf-compiler` | `sudo pacman -S --needed protobuf` | `brew install protobuf` |
| Python 3 and curl | usually preinstalled | usually preinstalled | usually preinstalled | usually preinstalled |

Native Windows is not a documented onboarding path. Use WSL with the
Debian/Ubuntu packages.

RocksDB and tree-sitter compile native C++ code. On some Linux images `cc` and
`c++` are clang and cannot find `<memory>` or `libstdc++`. Setting `CXX=g++`
alone is not enough if the default linker still cannot find `libstdc++`.
`doctor` reports that. `./scripts/quickstart.sh` and `make build` retry with
`gcc`/`g++` as both compiler and linker when those work.

```bash
git clone https://github.com/skaiy/wild_agentos.git
cd wild_agentos
./scripts/quickstart.sh
```

Details: [docs/00-quickstart.md](docs/00-quickstart.md).

After the first build you can inspect the machine without recompiling:

```bash
./target/debug/wild-agent-os-core --help
./target/debug/wild-agent-os-core doctor
```

## Build from source

```bash
git clone https://github.com/skaiy/wild_agentos.git
cd wild_agentos
# Install the prerequisites above before building.
make build
make test
```

## Run locally

### Runtime configuration

The server fails closed and exits non-zero if `config.yaml`, the runtime
override, or configuration environment variables cannot be parsed. For local
development only, explicitly opt into defaults with
`AGENT_OS_CONFIG_PROFILE=development` or `AGENT_OS_ALLOW_DEFAULT_CONFIG=true`;
do not set either in production.

Local HS256 startup also requires `AGENTOS_JWT_SECRET` of at least 32 random
bytes. The process prints a next step if it is missing, and that next step
matches the configured auth mode. `doctor` checks `AGENTOS_AUTH_MODE` without
printing secret values.

---

The default binary starts the HTTP/SSE server on port `8080` and gRPC on
`127.0.0.1:50051`. gRPC requires the same verified JWT as HTTP
(`authorization: Bearer`). Set `api.grpc_addr` or `AGENT_OS_API_GRPC_ADDR` to
listen on another interface; that override is explicit.
`docker-compose.yml` publishes gRPC and sets
`AGENT_OS_API_GRPC_ADDR=0.0.0.0:50051` so the published port can accept
connections. A local process keeps the loopback default. Prometheus metrics are
scraped as `GET /metrics` on that HTTP port (not on `api.metrics_port` / 9090,
which currently has no listener). Start it from a checkout with the provided
`config.yaml`:

```bash
export AGENTOS_JWT_SECRET="$(openssl rand -hex 32)"
./target/debug/wild-agent-os-core
```

Mint a local token into mode-600 files (the token is not printed):

```bash
./scripts/mint_local_token.sh
```

`cargo run --bin wild-agent-os-core` also works, but it recompiles when the
sources or toolchain changed. Prefer the built binary for a second start.

Configure an LLM gateway before using LLM-backed features. The supplied config
contains empty gateway credentials; keep deployment credentials outside version
control. An empty or blank `gateway.api_key` (or provider-mapped key) short-circuits
before any outbound LLM HTTP — no retries. For a no-key trial, use
`./scripts/quickstart.sh`. For production, set `AGENTOS_ENV=production` and configure the required
OIDC/JWKS environment values described in the
[Isolation Contract](docs/17-isolation-contract.md). The server refuses a
production HS256 configuration.

## Documentation

- [Ten-minute quickstart](docs/00-quickstart.md) — clone, doctor, first agent
- [Evolution roadmap](docs/18-evolution-roadmap.md) — shipped milestones,
  boundaries, and explicit non-goals
- [Isolation contract](docs/17-isolation-contract.md) — verified claims,
  fail-closed storage targeting, and historical-key status
- [Isolation matrix](docs/17-isolation-matrix.md) — CI-verified isolation
  behavior
- [Ontology KE pipeline](docs/21-ontology-knowledge-engineering-pipeline.md) —
  online corpus jobs/watchers and KE governance boundaries
- [Ontology Action data sandbox](docs/15-ontology-action-sandbox.md) — HITL
  staging, guardrails, and audit
- [Ontology KE golden-freeze policy](docs/22-ontology-ke-golden-freeze-policy.md)
- [Admin control-plane API matrix](docs/23-admin-control-plane-api-matrix.md) —
  current Admin-to-kernel API coverage and access boundaries
- [Ontology accountability](docs/27-ontology-accountability.md) — PROV-O
  companion graph, read API, and scan budgets
- [EV-repair example knowledge pack](docs/24-ev-repair-example-pack.md) —
  fictional showcase pack, SHACL, and pack-level CI gate
- [Invocations API](docs/29-invocations-api.md) — durable runs, usage/cost, and
  agent-definition pinning (partial; see status in doc)
- [Client audit events](docs/32-client-audit-events.md) — access-layer ingest
  and claims-scoped query of client login, session, upload, and review events
- [Outbound A2A adapter](docs/19-a2a-outbound.md)
- [Private-deployment benchmark](docs/19-private-deploy-benchmark.md)
- [Performance and cost benchmarks](docs/38-performance.md)
- [Design detail](docs/13-DESIGN_DETAIL.md)

## Contributing

- Report bugs in [GitHub Issues](https://github.com/skaiy/wild_agentos/issues).
- Propose ideas in [GitHub Discussions](https://github.com/skaiy/wild_agentos/discussions).
- Submit pull requests against `main`.

Before submitting, run the relevant checks:

```bash
cargo fmt --check
make build
cargo clippy --workspace --all-targets
make test
```

## License

Wild AgentOS is dual-licensed:

- **Community Edition** — [GNU AGPL v3.0](LICENSE) (see [NOTICE](NOTICE)).
- **Commercial Edition** — commercial use that cannot comply with AGPLv3
  requires a separate commercial license; see [LICENSE-COMMERCIAL.md](LICENSE-COMMERCIAL.md).

For commercial licensing, contact **diaoguoliang@gmail.com**. Contributions
require the [Contributor License Agreement](CLA.md).

Copyright (c) 2026 skaiy (diaoguoliang@gmail.com).
