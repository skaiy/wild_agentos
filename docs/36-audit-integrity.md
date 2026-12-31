# 36. Audit integrity and outbound egress

> *A Chinese version is available in [36-audit-integrity.zh.md](36-audit-integrity.zh.md).*

Wild AgentOS keeps several append-only logs: the API audit log, the client
event log, and the guard tool-call log. This document describes how those
logs are sealed so an edit, deletion, or reordering can be detected, and
how caller-influenced outbound HTTP is refused unless the destination is
allowed.

## Hash-chained audit log

Each successful persist appends one JSON line to `audit_chain.jsonl` under
`AGENTOS_DATA_DIR` (default `data`). The chain stores hashes only. Source
logs keep their previous query shape.

| Field | Meaning |
| --- | --- |
| `v` | Chain format version (`1`) |
| `seq` | Zero-based index; must increase by one |
| `source` | `api_audit`, `client_audit`, `guard_audit`, `action_audit`, `privileged_audit`, or `legacy:<source>` |
| `payload_hash` | SHA-256 of the redacted canonical JSON payload |
| `prev` | Previous entry hash, or `null` at genesis |
| `hash` | SHA-256 of the domain tag, `seq`, `source`, `payload_hash`, and `prev` |
| `sig` | Optional `hmac-sha256:…` over `hash` |

The optional signing key is read only from `AGENTOS_AUDIT_SIGNING_KEY`.
The key must be at least 32 bytes. It is never written to the log, the
verify report, or process output. When the key is set, every new entry is
signed and verification fails if a signature is missing or wrong. When the
key is unset, a signed chain cannot be verified and the check fails closed.

Records that already existed before chaining started are covered by one
`legacy:<source>` snapshot of the count and hash of that prefix. Later
records occupy the tail and are matched in chain order.

## Verify

```bash
scripts/audit-verify --data-root data
scripts/audit-verify --data-root data --json
```

`GET /api/v1/audit/integrity` runs the same check. The caller needs a
verified JWT with explicit tenant and project and the `DA` role. The
response reports `ok`, `signed`, entry counts, and an error name. It does
not return payloads or tenant identifiers. A broken chain returns HTTP
`409`.

`GET /api/v1/audit/actions` returns the caller's own `ACTION_AUDIT`
history. The caller needs verified isolation claims. Records are filtered
to that tenant and project. Query parameters `limit` (default 50, max 200)
and `offset` (default 0) page the result, newest first. The response is
`total`, `limit`, `offset`, and `events`. Another tenant or project sees
an empty page for records it does not own. Anonymous callers receive
`401`. Each persisted record is redacted and sealed on the audit chain as
`action_audit`.

Verification fails closed when:

- a chain line is missing, edited, or reordered;
- a sealed source line is edited, deleted, or reordered;
- a source has records that were never sealed and have no legacy snapshot;
- a signature is present and the environment key is missing or does not match;
- `AGENTOS_AUDIT_SIGNING_KEY` is set and shorter than 32 bytes.

## Threat boundary

Without `AGENTOS_AUDIT_SIGNING_KEY`, verification recomputes the SHA-256
chain. A rewrite that recomputes every hash is not detected.

Without an external anchor, verification cannot detect a chain and its
source logs that were truncated together, or a data directory that was
emptied.

The fail-closed check for a missing chain line covers a one-sided
truncation only. It does not cover the chain and the source logs being
shortened together.

## Secret redaction before persist

API audit records and guard tool-call records are redacted before they are
written. Credential-looking keys and recognizable credential values are
replaced with `[REDACTED]`. Session checkpoint history is redacted the same
way before it is stored, except that ordinary prose which only mentions a
credential word is kept. Client event ingest still rejects an item whose
attributes use a credential key; that rule is unchanged. Guard audit reads
reload the persisted log so a process restart does not hide earlier
tool-call records. Privileged action records are written to
`privileged_audit.jsonl` and sealed the same way, and a restart reloads
that chain before the next append.

## Outbound egress

Caller-influenced HTTP (`web_fetch`, `web_search`, `knowledge_import_url`,
runtime MCP HTTP, outbound A2A) goes through one policy:

- `AGENTOS_EGRESS_ALLOWED_ORIGINS` is a comma-separated exact origin list.
- When `AGENTOS_AUTH_STRICT=true` or `AGENTOS_ENV=production`, the list is
  required. An unset or invalid list denies every destination.
- Without that list, local development may reach public addresses.
  Private, loopback, and link-local addresses are refused, including a
  literal address and a hostname answer. List the origin to reach a local
  fixture. Cloud metadata and other never-permitted addresses stay blocked
  even when an origin is listed.
- The host is resolved once and the client is pinned to those answers.
  Proxies are disabled. Redirects are not followed.

Catalog MCP outbound calls use `MCP_OUTBOUND_ALLOWED_ORIGINS` in every
mode. An unset or empty list lets the process start and denies the
destination. Provider-probe routes keep
`PROVIDER_OUTBOUND_ALLOWED_ORIGINS`.

An API, guard, or privileged-action audit write that cannot be persisted
fails the request instead of continuing without a record.

## HTTP authentication

Every HTTP route except `GET /health` and `GET /ready` requires
credentials by default.
Anonymous callers receive `401` before the handler runs. A verified JWT,
a valid API key, or a non-strict `X-Identity` header counts as
authenticated.

`GET /metrics` is closed by default. A scraper can send
`X-Metrics-Token` matching `AGENTOS_METRICS_SCRAPE_TOKEN`, or an
authenticated caller can read the endpoint. Set
`AGENTOS_METRICS_PUBLIC=true` only when an unauthenticated scrape is
required. The default is closed.

Unsigned `X-Identity` and the anonymous identity fallback are accepted on a
loopback bind while strict mode is off. A non-loopback bind rejects them
unless `AGENTOS_ALLOW_DEV_IDENTITY=true`. The default HTTP bind is
`127.0.0.1:8080`. A published deployment sets
`AGENT_OS_API_HTTP_ADDR=0.0.0.0:8080` or another explicit address.

`AGENTOS_ALLOW_ANONYMOUS_READS=true` restores anonymous `GET` access for
`/api/v1/skills`, `/api/v1/prompts`, `/api/v1/ontology/types`, and
`/api/v1/memory/unified-stats`. The default is off. Leave it off after
clients send credentials.

## Strict authentication default

`AGENTOS_AUTH_STRICT` stays off unless it is set to `true`. Making strict
mode the default was evaluated and not changed. Strict mode rejects the
development `X-Identity` header. An unset
`MCP_OUTBOUND_ALLOWED_ORIGINS` does not refuse startup; catalog MCP
outbound calls are denied until the list is set. Clients that already
send a verified JWT or a valid API key keep working with the current default.

Production deployments should set `AGENTOS_AUTH_STRICT=true` together with
`MCP_OUTBOUND_ALLOWED_ORIGINS` and `AGENTOS_EGRESS_ALLOWED_ORIGINS`. Local
development that still needs the previous non-strict behavior can set
`AGENTOS_AUTH_STRICT=false` explicitly.

## Compatibility

Existing query APIs and JSONL field sets are unchanged. Extra files
`audit_chain.jsonl`, `guard_audit.jsonl`, `action_audit.jsonl`, and
`privileged_audit.jsonl` appear
after the first sealed write. Tool fetches that previously followed
redirects now stop at the redirect. Production and strict deployments
must list outbound origins. Local development that reached a literal
private or loopback address without listing it must add that origin to
`AGENTOS_EGRESS_ALLOWED_ORIGINS`.
Scrapers that previously read `GET /metrics`
without credentials must send a scrape token, use verified credentials,
or set `AGENTOS_METRICS_PUBLIC=true`. Clients that previously read the
skill list, prompt list, ontology types, or unified stats without
credentials must send a verified JWT, or temporarily set
`AGENTOS_ALLOW_ANONYMOUS_READS=true`.
