# 17. Isolation Contract

`src/isolation/` is a kernel contract for scoped identity and storage names.
It is not an identity provider (IdP), an OIDC or Keycloak integration, a
17-state IAM workflow, or a storage migration.

This document describes the state of `main` as of 2026-09-14 (v0.7.0). It distinguishes
the storage paths that are wired today from historical paths that remain live.
Do not treat a minted name as proof that existing data has moved to it.

## Trusted claims boundary

The only trusted construction path is:

```rust
IsolationClaims::from_verified(tenant_id, project_id, actor_id)
```

The caller of this API is responsible for verifying those values at an
authentication boundary. The isolation module does not read HTTP requests,
parse JSON bodies, inspect headers, or validate credentials.

`X-Identity` is a development simulation only. It never creates
`IsolationClaims` and is not a production tenant identity source. JWT identities
verified by the HTTP boundary do create claims. `AGENTOS_ENV=production` requires
OIDC/JWKS mode (`AGENTOS_AUTH_MODE=oidc`) and refuses to boot if HS256 is
selected. OIDC mode requires
`AGENTOS_OIDC_JWKS_URL`, `AGENTOS_OIDC_ISSUER`, and
`AGENTOS_OIDC_AUDIENCE`; issuer and audience are required and verification
accepts only asymmetric OIDC algorithms. JWKS are retrieved from the configured
endpoint, cached briefly, and refreshed once for an unknown key ID. The default
`hs256` mode validates with `AGENTOS_JWT_SECRET` and is retained for local
development only. HS256 startup requires an explicitly configured, non-default
secret with at least 32 bytes of securely generated key material. Startup refuses
incomplete OIDC configuration, and OIDC/JWKS
configuration errors, missing keys, invalid signatures, and invalid
issuer/audience all fail closed. Unverified requests have no claims and cannot
use the claims-scoped graph or blob paths. The JWKS URL must be a valid HTTPS
URL; loopback HTTP is accepted only for local development and test fixtures,
never in production.
`JwtClaims.project_id` is an optional `Option<String>` field with a serde
default. A verified JWT without `project_id`, or with an empty `project_id`,
mints the `default` project. A non-empty value is passed to
`IsolationClaims::from_verified`; unsafe values such as `.`, `..`, or path
separators (for example `a/b`) fail closed there before graph, vector, L0, or
blob names are minted. In that case `verify_jwt` produces no identity.

gRPC uses that same verification. Every method requires
`authorization: Bearer <jwt>` metadata; `X-Identity` is not accepted. The
interceptor and each method both reject a missing or invalid token. Before a
method reads a task, subscribes to its events, or starts execution, the task's
persisted tenant and project must match the verified claims. An empty id, a
missing task, and a task outside that scope all return gRPC `NOT_FOUND` with
the message `not found`. The status does not include a `request_id`. Approval
results apply only when the event's task matches the waiting task.

The bearer is checked when the RPC is accepted, including the moment a stream
opens. It is not checked again for the life of that stream. A token that
expires while `ExecuteTaskStream` or `ChatStream` is open does not close the
stream.

`api.grpc_addr` defaults to `127.0.0.1:50051`. `AGENT_OS_API_GRPC_ADDR` overrides
it. Listening on another interface is explicit configuration; the shipped
`config.yaml` uses the loopback default. A value that is not a socket address
fails process startup.

This is deliberately not a Keycloak integration, a 17-state Temporal workflow,
or a StageExecutor feature.

## Platform-level configuration belongs to no tenant

`PUT /api/v1/config` (gateway, embedding, models, and admin policies) and
`POST /api/v1/embedding/activate` write shared process-wide state. Only a
`PLATFORM_ADMIN` may write it; a tenant `DA` cannot. The bearer JWT must be
verified by the configured auth mode, carry explicit non-empty `tenant_id` and
`project_id` claims, and include the exact case-sensitive `PLATFORM_ADMIN`
role. `tenant_id` must match the deployment's
`AGENTOS_PLATFORM_ADMIN_TENANT` exactly. An unset or blank value, or the
legacy `default` tenant, grants nobody this permission. The `DA` role is not
required in addition. This gate applies even in non-strict development mode:
requests without a verified JWT return `401`;
all other failures return `403` with only
`{"error":"platform_admin_required","message":"platform administrator required for <resource>"}`.
`GET /api/v1/config` requires control-plane DA or platform-tenant `PLATFORM_ADMIN` (#295).

### Local HS256 empirical check

For a running **local** kernel configured for HS256 with an explicitly set,
non-default `AGENTOS_JWT_SECRET` (at least 32 bytes), run:

```bash
AGENTOS_JWT_SECRET="$AGENTOS_JWT_SECRET" scripts/claims-smoke.sh
```

The script does not start or deploy a server. It mints two short-lived local
HS256 JWTs in-process and verifies anonymous rejection plus tenant/project
isolation for user agents and task detail/list endpoints. It never prints or
stores the secret. This is an empirical local-development check only;
production remains the OIDC/JWKS configuration described above.

## Honesty scope: fixtures vs production

Fixture checks, local empirical checks, and optional demo switches are useful
evidence for the behavior they exercise, but they are not production-cutover
evidence. In particular:

- Success against a fixture named graph does not prove live SPARQL behavior
  against a deployed service and its production data.
- A locally signed HS256 token or test fixture is not a live OIDC provider or
  identity-provider integration.
- Minting scoped names does not prove that data has been copied or migrated to
  those names.
- Describing an API as production-grade does not mean every historical HTTP
  path already requires verified claims; the current claims-enforced paths are
  listed in [Current wiring](#current-wiring).

## Workload OIDC contract for business BFFs

Business BFFs authenticate to AgentOS by
forwarding a short-lived workload OIDC access token in
`Authorization: Bearer <token>`. They do **not** sign a new AgentOS token.
Configure the AgentOS HTTP service:

```bash
AGENTOS_ENV=production
AGENTOS_AUTH_MODE=oidc
AGENTOS_OIDC_JWKS_URL=https://issuer.example.com/.well-known/jwks.json
AGENTOS_OIDC_ISSUER=https://issuer.example.com/
AGENTOS_OIDC_AUDIENCE=wild-agentos
```

The issuer must publish an asymmetric signing key at the configured JWKS URL.
The exact issuer and audience strings must match the token; AgentOS verifies
the signature, `exp`, `iss`, and `aud` before it mints any isolation scope.
This is a configuration checklist for a business BFF integration:

1. Obtain a short-lived workload token from the BFF's existing OIDC provider.
2. Set the token's audience to the configured `AGENTOS_OIDC_AUDIENCE`.
3. Include the required tenant and project claims below.
4. Forward the original token unchanged as a Bearer token to AgentOS HTTP
   APIs, including agent chat. Do not send tenant or project scope in request
   bodies as an authority substitute.

Minimum token claims:

```json
{
  "sub": "workload:example-bff",
  "tenant_id": "acme",
  "project_id": "capture-prod",
  "exp": 1798761600
}
```

After verification, AgentOS maps `sub` to `IsolationClaims.actor_id`,
`tenant_id` to `IsolationClaims.tenant_id`, and `project_id` to
`IsolationClaims.project_id`. The resulting claims mint
`graph://acme/capture-prod`, `vector://acme/capture-prod`, the `acme/` object
prefix, and the `/data/l0/acme` L0 path. `tenant_id` is mandatory; a missing,
empty, invalid, expired, wrong-issuer, or wrong-audience token produces no
`IsolationClaims` and is rejected. `project_id` is required for this BFF
contract; legacy AgentOS tokens that omit it retain the documented `default`
project compatibility behavior.

**Production ban:** a BFF must never hold `AGENTOS_JWT_SECRET` or self-sign
HS256 tokens. `AGENTOS_JWT_SECRET` is a local-development-only AgentOS
configuration. Production AgentOS refuses to boot in HS256 mode.

## Naming contract, not a migration

Claims mint the following isolated layout:

| Mint | Contract |
| --- | --- |
| graph IRI | `graph://{tenant}/{project}` |
| object prefix | `{tenant}/{project}/` |
| vector namespace | `vector://{tenant}/{project}` |
| L0 path | `/data/l0/{tenant}` |

Minting validates the tenant and project as safe identifier segments and fails
closed for empty values, `.` / `..`, path separators, and other unsafe
characters. It does not create a directory or access a backend.

Minting is **not** a data migration. Historical keys remain live until an
operator completes the explicit offline migration below:

- named graph: `graph:world`
- vector tag: `tenant:<id>`
- L0 storage: `./data/l0_store/l0.redb`
- local blob key: `tenant:default/kb/...`

Do not change, delete, or assume ownership of these historical paths as part of
new isolation work. Each migration requires a separately scoped change.

## 诊断工具

`scripts/isolation-diagnose` is a read-only, local filesystem diagnostic. It
does not require a JWT, HTTP endpoint, or secret, and it never opens, creates,
writes, merges, deletes, or migrates a graph, vector store, blob store, or L0
database.

```bash
# `data` is AGENTOS_DATA_DIR's default.
scripts/isolation-diagnose --data-root data

# Stable schema for a future migration inventory; Markdown remains the default.
scripts/isolation-diagnose --data-root data --json
```

The default output is an isolation-matrix Markdown snippet with `路径 | 身份 |
期望 | 实测` columns. It reports durable `graph://{tenant}/{project}` and
`vector://{tenant}/{project}` marker presence per tenant/project, local blob
object counts under `blobs/{tenant}/{project}/`, tenant L0 directory existence, and the
historical `graph:world`, `tenant:<id>`, `l0_store/l0.redb`, and
`tenant:<id>/kb/...` indicators.

The JSON output has schema version `1`:

```text
{
  "schema_version": 1,
  "data_root": "<path>",
  "read_only": true,
  "minted_namespaces": [{
    "tenant": "<safe tenant>", "project": "<safe project>",
    "graph_iri": "graph://<tenant>/<project>",
    "graph_artifact_count": 0,
    "vector_namespace": "vector://<tenant>/<project>",
    "vector_artifact_count": 0,
    "blob_prefix": "<tenant>/", "blob_object_count": 0,
    "l0_path": "l0/<tenant>", "l0_exists": false
  }],
  "historical": {
    "graph_world_present": false,
    "tenant_vector_tags": [],
    "shared_l0_redb_present": false,
    "legacy_blob_prefixes": []
  },
  "scan_warnings": []
}
```

`*_artifact_count` is a count of regular storage files that contain a durable
namespace marker, not a backend object count. This distinction makes the tool
safe even for backends whose open operation may initialize a WAL or take a
writer lock. Files larger than 32 MiB are not marker-scanned and appear in
`scan_warnings`; blob object counting still uses paths only. This is an
inventory for a future migration issue (such as #84), **not** a migration
tool: a positive minted result does not prove migration or complete
multi-tenant isolation.

The filesystem diagnostic does not make an HTTP request. API-key chat's
no-tenant-RAG invariant is instead covered by
`public_api_key_chat_context_performs_no_tenant_rag` in
`src/api/http/chat.rs`: public API-key requests have no claims and must
retrieve neither tenant graph nor tenant vectors.

## 历史键迁移工具

`scripts/isolation-migrate` is an explicit **offline** migration tool. It is
not an HTTP endpoint and no request hot path can invoke it. Schema version `1`
plans containing only `named_graphs` remain supported. New plans use version
`2`, which can migrate named graphs, checkpointed local Hyperspace vectors,
the shared local L0 database, and local filesystem blobs:

```json
{
  "schema_version": 2,
  "named_graphs": [{
    "source_graph": "graph:world",
    "target": { "tenant": "acme", "project": "research" }
  }],
  "vectors": [{"source_tag": "tenant:acme", "target": {"tenant": "acme", "project": "research"}}],
  "l0": [{"source_path": "l0_store/l0.redb", "target": {"tenant": "acme", "project": "research"}}],
  "blobs": [{"source_prefix": "tenant:default/kb", "target": {"tenant": "acme", "project": "research"}}]
}
```

Run a default, read-only plan first. When named graphs are planned it opens
`<data-root>/kg` read-only; it writes neither a graph, a RocksDB/WAL artifact,
nor an audit file:

```bash
scripts/isolation-migrate --data-root data --plan migration.json
```

After reviewing its source and target quad counts, execute the fixed sequence
`plan → copy → verify`:

```bash
scripts/isolation-migrate --data-root data --plan migration.json --execute
```

The tool rejects unsafe targets, duplicate targets, non-empty targets, and
invalid plans before it copies anything. Vectors require an existing,
checkpointed `vector_store/index.snapshot`; matching historical `tenant:<id>`
vectors are copied to `vector://{tenant}/{project}` and verified by count. L0
copies the declared shared `l0_store/l0.redb` to `l0/{tenant}/l0.redb`; local
blobs copy the declared `blobs/tenant:<id>/kb` tree to `blobs/{tenant}/kb`;
each verifies file counts. Remote object backends are intentionally not
migrated by this local filesystem tool. Graphs copy via Oxigraph SPARQL and
verify quad counts. A successful real run writes a local
`<data-root>/isolation-migrate-audit-<timestamp>.json`; the audit records the
plan/verify result but no secret. Source graphs are retained by default.

Deleting a verified source is a separate, destructive action requiring both
flags, and should only occur after a backup and an independent production
query check:

```bash
scripts/isolation-migrate --data-root data --plan migration.json --execute \
  --delete-source --confirm-delete-source
```

Rollback for a normal copy is to stop using the new target graph and clear it
with an operator-reviewed Oxigraph maintenance action; the original source
remains available. Deletion is not automatically reversible, which is why it
requires the two confirmations. There is deliberately no `UNION`, fallback,
or read-through from `graph:world` (and no equivalent behavior for vector,
L0, or blob keys). Until each historical backend is explicitly migrated and
verified, production queries must not claim that isolation is complete.

## Current wiring

### Runtime read lists

`GET /api/v1/tasks` requires verified tenant/project `IsolationClaims` and
lists only tasks with the caller's persisted scope. `GET /api/v1/guard/audit`
and `GET /api/v1/guard/stats` also require verified claims; audit entries and
statistics are scope-limited and sensitive values are redacted. Blackboard
`GET /api/v1/blackboard/tasks` and
`GET /api/v1/blackboard/nodes?task_iri=…` require verified claims and exclude
tasks without matching persisted scope.

Task detail paths (`GET /tasks/:iri`, status, details, and trends) share the
same verified-claims boundary: single-task reads require the caller's persisted
scope and return no out-of-scope task data, while trends aggregate only
checkpoints for tasks in that scope. Records without a complete persisted scope
remain excluded.

### Spend gate

The tenant tool-call spend gate is active only when
`AGENTOS_TENANT_TOOL_CALL_CAP` is set to a valid cap. When it is unset, callers
do not need `IsolationClaims`. When it is set, each metered tool call requires
verified claims and calls over the per-tenant cap are rejected. This is a
process-local counter, not a billing ledger.

### Graph

New production graph writes use `IsolationClaims::from_verified` and
`graph_iri()` to target `graph://{tenant}/{project}`. Production compatibility
write, query, entity-search, neighbour, and delete APIs reject calls without
verified claims; they do not silently read or write `graph:world`. The HTTP
knowledge-base graph import, stats, and catalog CRUD handlers now require
JWT-verified claims and use that claims-scoped graph. Catalog metadata is written
through claims-scoped store APIs; client graph/namespace fields are ignored as
write targets. Requests without claims receive `401`; these handlers do not
migrate historical `tenant:` graphs or read through `graph:world`. Graph queries
remain SPARQL 1.1 against Oxigraph.

### Runtime tools

SA execution passes boundary-verified `IsolationClaims` to graph and vector
builtins. Their `graph`, `named_graph`, and `namespace` arguments never select
storage targets: reads and writes use the graph or vector namespace minted from
claims, and calls without claims return an explicit error. No read-only public
ontology exception is wired for runtime tools. Historical `graph:world` data is
not migrated or read through by this path.

### Blob

`BlobStore::put`, `get`, `delete`, and `exists` take `IsolationClaims` and only
accept a relative key. The backend mints `{tenant}/{project}/` with
`object_key_prefix()`, so new objects use keys such as
`{tenant}/{project}/kb/<kbid>/<sha256>`. HTTP upload, raw-document retrieval, and
rebuild paths require JWT-verified claims before using the BlobStore.

Existing `tenant:default/kb/...` objects are still historical objects. No
read-through compatibility mapping or migration has moved them to the new
prefix.

Coding artifact upload, listing, and download also require JWT-verified claims.
Artifact bytes use the minted `{tenant}/artifacts/` blob prefix and their
replay metadata is stored in the minted claims graph. A task IRI links each
patch, run transcript, or reproduction script to its checkpoint execution.
See [Claims-Scoped Coding Artifacts](20-coding-artifacts.md).

### Vector

Claims-scoped vector upsert, search, and delete use the namespace minted by
`vector_namespace()` (`vector://{tenant}/{project}`); it scopes both the stored
IRI and the JSON-LD named-graph metadata. HTTP knowledge-base vector ingest,
search, upload, and reindex now require JWT-verified claims and use this
namespace; requests without claims receive `401`. Production unscoped upsert,
search, filtered search, hybrid search, and delete APIs fail closed because they
lack verified claims. Historical `tenant:<id>` rows have not been migrated and
are not returned by claims-scoped search.

### Chat RAG

The internal agent chat RAG endpoint requires JWT-verified `IsolationClaims`.
Its graph and vector retrieval targets are minted from those claims; client
`named_graph` and `vector_namespace` fields and agent knowledge-pack target
configuration are ignored. The requested agent record must explicitly have the
same tenant and project as the verified claims; missing or mismatched agent
scope is rejected, so legacy unscoped agents are not shared implicitly.
New user agents are stamped with that verified tenant/project scope at creation.
Retrieval errors are returned rather than being silently converted into an
empty result. Public API-key chat does not carry
tenant/project claims and therefore performs no tenant RAG at all—it never
falls back to a tenant graph or vector namespace.

### L0

`L0Store::open_for_claims` creates and writes only the tenant directory minted
from `l0_path()` under its supplied L0 root (the `/data/l0/{tenant}` contract).
Production HTTP task execution gets that tenant directory's handle from a
process-wide `TenantL0Registry` when JWT-verified claims are present, so PDCA
persistence uses that tenant directory. redb locks `l0.redb` exclusively, so
all concurrent runs of one tenant, in any of its projects, share one open
handle instead of each opening the file; the registry closes the handle once
no run uses it. The lock is per process: two Core processes must not share one
L0 root. Without claims it
keeps the startup L0 store, which `L0Store::new` opened read-only; writes through
that historical shared database fail closed. The historical
`./data/l0_store/l0.redb` database has not been migrated.

On a fresh install there is no historical `l0.redb` under `memory.l0.path`.
Startup then uses an empty, in-memory, read-only legacy view and creates no
file at that path; unclaimed writes still fail closed and tenant writes still
go through `open_for_claims`. An existing `l0.redb` that cannot be opened
(zero bytes or corrupt) stops startup with an error that names the file and how
to recover; the file is never overwritten.

When a task completes, its dirty L2 nodes are flushed into the run's own
claims-verified tenant L0 handle, never into the read-only startup store. Only
the completing task's subtree is flushed; dirty nodes of other runs, which may
belong to other tenants, stay in L2. A run without a writable tenant handle
still fails closed instead of dropping the write. The permission error names
the action and the resource `l0`. It does not include a filesystem path or a
tenant id. Session archive, experience archive, emphasis, and approval records
use that same tenant handle. A write with no verified claims returns that
permission error; the runner logs it and emits `L0_WRITE_REJECTED` with a kind
and a count. The count is process-wide: every rejected L0 write in the process
increments the same counter. The event does not include a path or the error text.

L0 isolation is per tenant. Projects of one tenant share one directory and one
open handle. Tenant ids that contain an ASCII uppercase letter are rejected
when that directory is minted, so two ids that differ only by case cannot land
on the same directory. The rejection is the same generic permission error.
`open_for_claims` is crate-private. Production opens go through
`TenantL0Registry`.

The registry map lock only inserts or looks up a slot. Creating the directory
and opening the database happen after that lock is released, and only that
path waits, so one tenant's open or repair does not block another tenant.
Each database cache is 64 MiB. The registry keeps at most 32 open tenant
handles (idle handles are closed first; a further open fails with a handle
limit and no path). A run holds a lease: when the run returns, panics, or
returns early, idle handles are released.

A node written once has `dirty=false`. Flush writes only dirty nodes, so that
node is not persisted. `release_subtree` then removes it from L2, including
the clean node. A later update sets `dirty=true`, and the next flush of that
node persists the update. Write-through consistency flushes only the node that
was just written, into the caller-supplied tenant handle. It does not flush
every dirty node in the process.

A run ends by flushing and releasing only that task's own subtree. The shared
blackboard is not prefix-filtered. Production task IRIs are `iri://task_<uuid>`,
so deleting every IRI that does not start with `iri://task/` would remove other
in-flight runs' dirty nodes. Session and memory nodes stay in L2 unless they
were recorded on the finishing task. They are not written into this tenant's
L0. If a run must drop orphans, it deletes only the IRIs it recorded. A run
that fails, times out, or is cancelled still flushes its own dirty task subtree
into its tenant L0 and then releases that subtree, including when the flush
itself fails, so L2 does not keep that subtree. The shared startup store stays
read-only.

## Graph interface

Wild AgentOS graph queries remain **SPARQL 1.1** queries against Oxigraph.
This contract does not introduce Cypher, replace Oxigraph, or alter the graph
query interface.
