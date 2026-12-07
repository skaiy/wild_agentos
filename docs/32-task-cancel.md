# 32. Task cancel

> *A Chinese version is available in [32-task-cancel.zh.md](32-task-cancel.zh.md).*

`POST /api/v1/tasks/{task_id}/cancel` stops one task. `task_id` is the task
IRI already returned as `id`, `iri`, and `task_iri` (for example
`iri://task_{uuid}`). Percent-encode the path segment the same way as
`GET /api/v1/tasks/{task_iri}`.

This route is not `POST /v1/invocations/{id}/cancel`. Invocations keep their
own lifecycle.

## Authentication and scope

The caller sends the same verified JWT used by the other task routes. The
tenant and the project come only from that token's isolation claims.

`tenant_id` and `project_id` in the JSON body or the query string are ignored.
A task outside the caller's tenant and project gets the same `404` body as a
task that does not exist.

| HTTP | Body | When |
| --- | --- | --- |
| 200 | `{"task_id","status"}` | The write was applied, or the task was already terminal |
| 400 | `{"error":"invalid_json"}` | The body is not a JSON object, is larger than 4096 bytes, or nests an array or object deeper than 8 levels |
| 400 | `{"error":"invalid_reason"}` | `reason` is present and is not a string |
| 400 | `{"error":"reason_too_long","max_chars":512}` | `reason` is longer than 512 Unicode scalar values after trimming |
| 401 | `{"error":"verified isolation claims are required"}` | The token is missing or has no verified claims |
| 404 | `{"error":"task not found"}` | The task is missing or outside the caller's tenant and project |
| 500 | `{"error":"failed to cancel task"}` | The store read or the terminal write failed |

## Request

```http
POST /api/v1/tasks/iri%3A%2F%2Ftask_018f.../cancel
Authorization: Bearer <jwt>
Content-Type: application/json

{"reason":"operator stop"}
```

`reason` is optional. An empty body, `{}`, `null`, `""`, and whitespace are
all "no reason". Extra JSON keys are ignored. A value nested deeper than 8
arrays or objects is `invalid_json`.

## Response

```json
{"task_id":"iri://task_018f...","status":"cancelled"}
```

`status` is the string stored on the task. A live task becomes `cancelled`
and read-only. A task that is already terminal (`completed`, `failed`,
`success`, `succeeded`, `cancelled`, `canceled`, or any read-only archive)
keeps that stored status and still returns `200`. Calling cancel again does
not change the status and does not publish another stream event.

The status vocabulary is unchanged. `cancelled` was already a terminal
status. List and status readers return the stored string, including a status
they do not recognize.

## What cancel stops

The cancel that wins the terminal write does four things:

1. It stores `status=cancelled`, `read_only=true`, `cancelled_at`,
   `cancelled_by` (the JWT subject), and `cancel_reason` (`null` when omitted).
2. It shares a lock with task completion, so cancel and completion cannot
   persist two different terminal statuses. The write that loses leaves the
   winner's status in place.
3. It cancels the execution token registered for that task and marks the task
   stopped. Later execution events for that task are dropped. Checkpoints in
   the plan loop, each wave, each sub-task, and the tool loop return before
   the next node write or tool call. A write to a closed task fails.
4. It publishes one bus event and appends one audit line.

A cancel that finds an already terminal task does not stop a run and does not
publish the stream event. It still appends an audit line.

## Stream termination

`POST /api/v1/tasks/stream` subscribers for that task receive one Server-Sent
Event and then the stream closes:

```text
event: task.cancelled
data: {"task_id":"iri://task_018f...","reason":"operator stop","ts":"2026-12-07T00:00:00Z"}
```

`reason` is JSON `null` when the caller omitted it. `ts` is RFC 3339 UTC.
The in-process bus type is `TASK_CANCELLED` and the source is
`kernel:task-cancel`. A caller-posted event cannot use that source.

`POST /api/v1/public/agents/{id}/chat/stream` watches the same event only when
the request includes `task_id` and that task's `tenant_id` equals the API
key's tenant. A missing or other-tenant `task_id` does not change the chat
and does not reveal whether the task exists. The OpenAI-compatible stream
does not take `task_id`. A chat stream that attaches after the event was
published still receives the same JSON, then closes, and does not append the
normal `done` tail.

## Audit

Each call appends one JSON line to the existing API audit log
(`data/api_audit.jsonl` via `append_audit`). The helper's signature is
unchanged.

| Field | Value |
| --- | --- |
| `ts` | RFC 3339 UTC |
| `action` | `task.cancel` |
| `sub` | JWT subject |
| `tenant_id` | verified tenant |
| `project_id` | verified project |
| `task_id` | task IRI |
| `reason` | trimmed reason, or JSON `null` |
| `result` | `cancelled` when this call changed the status, otherwise `already_<status>` |

`already_<status>` keeps only ASCII letters, digits, and `_` from the stored
status, at most 32 characters. An empty remainder is `already_terminal`.
