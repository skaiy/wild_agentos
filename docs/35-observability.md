# 35. Observability and cost attribution

> *A Chinese version is available in [35-observability.zh.md](35-observability.zh.md).*

Every invocation, plan step, LLM call, tool call, and skill execution can be
joined by `trace_id`, `span_id`, and `invocation_id`. The same ids appear on
the persisted step timeline, in JSON logs, and (when enabled) in OTLP traces.

This document describes the kernel on this branch. It does not replace the
invocation usage contract in [29-invocations-api.md](29-invocations-api.md) or
the client audit ingest in [32-client-audit-events.md](32-client-audit-events.md).

## What is recorded

| Kind | When | Stable attributes |
| --- | --- | --- |
| `invocation` | A run starts and when it reaches a terminal state | `tenant`, `project`, `invocation_id`, `agent` (`agent_id@revision` when both are known) |
| `step` | A plan or PDCA step finishes | plan id or `Role:step_id`, `latency_ms`, `outcome`, `error_class` |
| `llm` | A non-streaming call returns, or a stream ends, fails, or is dropped | `model`, `token_in`, `token_out`, `cost` (micro-USD when the gateway reported one), `latency_ms`, `outcome` |
| `tool` | A tool call finishes, including a policy denial | tool name, `latency_ms`, `outcome` (`ok` / `error` / `denied`) |
| `skill` | The tool resolved to a registered skill | `skill@version` |

`replay_ref` is the invocation id, plus the task IRI once the run binds one.
Use it to open the same run again from the invocation resource or the task.

Timelines are stored under `<data_dir>/invocation_timelines/<invocation_id>.json`.
Writes are atomic and owner-only. A timeline keeps at most 2,000 steps.
Timelines stay in memory only up to 256 runs; older runs are read back from
disk by invocation id. A still-running timeline whose original process is alive is
kept even when that bound is reached, and it is not deleted just because it
has been idle for 7 days. A running file left by a process that is gone, or
whose pid now belongs to a different process, is treated as finished for
retention. Finished timeline files older than 7 days
are removed, and finished in-memory timelines older than 7 days are dropped
with them. Reads look up one id and do not scan the directory.
Async work reads correlation context from the current task only. A spawned
task records under a tenant only when that context is passed in.

## Logs

The shipped `config.yaml` keeps `logging.format: text` so existing text-log
consumers stay unchanged. To turn on JSON logs, set the format and restart
the process:

```yaml
logging:
  format: "json"
```

The same key can be set in `<data_dir>/config_override.json`. There is no
environment mapping for `logging.format`.

JSON logs include `trace_id` and `span_id` when a correlation context is
active. `span_id` is the current step span. When that step has a parent, the
invocation span is also written as `parent_span_id`. Search the JSON logs for
the `trace_id` from `explain invocation`, then for the failing step's
`span_id`. Configured sensitive fields and credential-shaped values are
replaced with `[REDACTED]` before the line is written. Existing text logs
keep the same fields they had before; redaction still applies.

A missing gateway API key is a permanent configuration error
(`llm_not_configured`). The class is the typed error, not a substring match.
The run records that LLM failure once, does not fall back from streaming to
non-streaming, and does not start another PDCA cycle. That stop also applies
when the parent status is `partial` or `partial_failure`. Child failures keep
the `llm_not_configured` class on the parent result. The invocation stays
failed. A later call outside that invocation uses a key configured afterwards.

## Metrics

`GET /metrics` returns Prometheus text exposition
(`Content-Type: text/plain; version=0.0.4`). It includes:

- `wao_invocations_total{outcome}`
- `wao_invocation_duration_seconds`
- `wao_llm_calls_total{outcome}` and duration
- `wao_tool_calls_total{outcome}` and duration
- `wao_skill_executions_total{outcome}` and duration
- `wao_tokens_total{direction}` (`in` / `out`)
- `wao_cost_micro_usd_total`
- process gauges `wao_l2_nodes`, `wao_l2_bytes`, `wao_events_total`,
  `wao_event_subscribers`, `wao_skills`, `wao_checkpoints`

`wao_events_total` is `EventBus::event_count`: events emitted on the process
event bus. `wao_event_subscribers` is `EventBus::subscriber_count`: live
subscribers. Those two counters are different sources. A dashboard that
shows subscriber count will not match the emitted-event gauge. The JSON
snapshot keeps the same split as `events` and `subscribers`.

Tenant is not a Prometheus label. Per-tenant cost stays on the invocation
`result.usage` and on the timeline.

`GET /metrics` remains anonymously readable, the same as before this change.
Whether scrape endpoints should require credentials is left to the security
line; this document does not widen that access.

### Migration: JSON snapshot moved

The previous JSON body (`l2_nodes`, `events`, `skills`, …) is no longer
served by `GET /metrics`. Read it from
`GET /api/v1/runtime/metrics` with a verified JWT. That route requires
verified isolation claims.

Prometheus scrapers should keep using `GET /metrics` and parse the text
format.

## Traces (OTLP)

OTLP export is off until `observability.otlp.enabled` is `true`. The client
uses rustls and does not follow redirects. `endpoint` is the collector base
URL; spans are posted to `{endpoint}/v1/traces` as OTLP/HTTP JSON.
Loopback and private collector addresses remain allowed so a local or
in-cluster collector can be used. Link-local and cloud metadata hosts are
refused, including IPv4-mapped and IPv4-compatible IPv6, NAT64 forms,
trailing-dot metadata names, Azure metadata `168.63.129.16`, and hostnames
that resolve to those addresses. A hostname that does not resolve is also
refused. Export checks and connects with the same resolved addresses.

```yaml
observability:
  otlp:
    enabled: false
    endpoint: "http://127.0.0.1:4318"
    timeout_ms: 3000
```

## Explain one invocation

HTTP (verified JWT claims, same scope rules as `GET /v1/invocations/:id`):

```http
GET /v1/invocations/<id>/timeline
```

Cross-tenant, cross-project, and unknown ids return the same `404` as the
invocation read. The invocation resource body is unchanged.

CLI (reads the local data directory; no network):

```bash
wild-agent-os-core explain invocation <id> --data-dir ./data
wild-agent-os-core explain invocation <id> --data-dir ./data --json
```

The text report names the first failing step that is not the invocation
wrapper itself, then lists every step with `outcome`, `latency_ms`, and
`span_id`.

## Find the failing step in 60 seconds

This walkthrough is the same sequence as the test
`observability::tests::docs_35_walkthrough_finds_failing_step`.

1. Note the invocation id from the create response or from
   `GET /v1/invocations/<id>`.
2. Fetch the timeline:
   `GET /v1/invocations/<id>/timeline`, or
   `wild-agent-os-core explain invocation <id>`.
3. Read `failing_step`. In the tested fixture that line is
   `failing_step: tool … name=http_request error_class=upstream_5xx`.
4. Copy `span_id` from that step and search JSON logs for the same
   `trace_id` / `span_id`. JSON logs must be enabled first; the shipped
   config still writes text. The matching line carries that step `span_id`
   at the top level.
5. If OTLP is on, open the same `trace_id` in the collector.

The fixture timeline is: plan ok, LLM ok, skill `file_read@1.0.0` ok, tool
`http_request` error `upstream_5xx`. The explain report points at the tool
step, not at a generic invocation failure.

## Compatibility

- `GET /metrics` now returns Prometheus text. The previous JSON snapshot is
  at `GET /api/v1/runtime/metrics`.
- `/metrics` stays anonymously readable. The JSON path requires verified
  claims.
- Invocation create/get/list/cancel/events bodies are unchanged.
- Tenant pack format is unchanged.
- OTLP stays off by default.
- `GET /api/v1/guard/stats` returns `pass_rate: null` when there are zero
  samples, instead of `1.0`.
