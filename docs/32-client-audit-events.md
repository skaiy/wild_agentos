# 32. Client audit events

> *A Chinese version is available in [32-client-audit-events.zh.md](32-client-audit-events.zh.md).*

External clients reach the kernel through an access-layer service. Login,
session, upload, human-review, forced-upgrade, and client-version events
from that path are stored in their own append-only log. They are not written
to the API audit log (`GET /api/v1/api-audit`) or the guard audit log
(`GET /api/v1/guard/audit`). Those two queries keep their previous records,
filters, and response shape.

## 1. Routes

| Method + path | Purpose |
| --- | --- |
| `POST /api/v1/audit/client-events` | Ingest a batch of client events |
| `GET /api/v1/audit/client-events` | Query events in the caller's tenant and project |

## 2. Authorization and scope

### Ingest

The caller is a **service token**, not an end user and not `X-Identity`.

| Check | Failure |
| --- | --- |
| Verified JWT (`Authorization: Bearer`) with explicit `tenant_id` and `project_id` | Missing or invalid token → `401 verified_isolation_claims_required`. Token with no `project_id` → `403 control_plane_claims_incomplete` (`missing_field: project_id`) |
| Scope `audit:client-events:write` (`scope` space-delimited string and/or `scopes` string array; duplicates ignored) | `403 missing_scope` with `required_scope` |
| If `gty` or `grant_type` is present, it must be `client_credentials` (also `client-credentials`, any case). `gty` wins when both are set. A token that omits both claims is accepted when the scope is present | Any other grant → `403 service_identity_required` |

Tenant and project on the stored row are copied from the token. The service
subject (`sub`) is stored as `service_id`. The proxied account is a separate
field on the event.

### Query

Same gate as `GET /api/v1/api-audit`:

- Verified JWT with explicit `tenant_id` and `project_id`
- Role `DA`
- Missing claims → `401 verified_isolation_claims_required`
- Defaulted project → `403 control_plane_claims_incomplete`
- Any other caller, including a service token that only has the write scope → `403 forbidden`

Results are limited to `tenant_id` and `project_id` from those claims.
Another tenant's rows are omitted. The response is an empty page (`count` 0, `total` 0), not an error.

## 3. Event types

The set is closed. Any other `type` is rejected on that array element only.

| `type` | When the access layer sends it |
| --- | --- |
| `login` | A proxied account signed in |
| `logout` | That account signed out on this device |
| `remote_logout` | A session was ended from another device |
| `device_revoked` | A device credential was revoked |
| `session_revoked` | A session was revoked |
| `upload` | A file upload completed or was attempted |
| `hitl_approve` | A human approved a pending review |
| `hitl_reject` | A human rejected a pending review |
| `app_upgrade_forced` | The client was required to upgrade |
| `app_version_released` | A client version was published. Other spellings, including `client_version_published`, are `unknown_type` |

## 4. Ingest body

`Content-Type` is not required. The body is a JSON array of objects, possibly empty.

```json
[
  {
    "type": "upload",
    "subject": "account-1",
    "device_id": "device-1",
    "session_id": "session-1",
    "ts": 1733500000,
    "attrs": {
      "task_id": "task-9",
      "file_id": "file-9",
      "version": 3
    }
  }
]
```

| Field | Rule |
| --- | --- |
| `type` | Required string. One of the types in §3 |
| `subject` | Proxied account. This is the field the access layer sends. `account_id` is an accepted alias. Either may also appear as a top-level key of `attrs`. If more than one non-empty value is present they must be equal. The service token `sub` is not used as the account. The stored row and the query record use `account_id` |
| `device_id` | Required identifier |
| `session_id` | Required identifier. Version-publish events still send one (the publish id is fine) |
| `ts` | Required. Unix seconds, Unix milliseconds (integer `>= 1000000000000`), a decimal string of either, or RFC 3339. Stored as Unix seconds. Window: 7 days in the past through 5 minutes in the future, relative to server time |
| `attrs` | Optional object. Missing or `null` becomes `{}`. Object references used by the query are the top-level keys `task_id`, `file_id`, and `version` (string, or a JSON number stored by its JSON text) |
| `tenant_id`, `project_id` | Optional. If present on the event or as a top-level `attrs` key, the value must equal the token. They are never the source of the stored scope |

Identifiers are 1–128 characters, must not be `.` or `..`, and must not contain whitespace, ASCII controls, `/`, or `\`.

Unknown top-level keys other than the scope keys above are ignored and not stored.

## 5. Ingest response

HTTP `200` means the batch was processed. It does not mean every element was stored. Read `results`. Accepted elements are appended; rejected elements are not. There is no idempotency key: retrying a batch can append duplicates.

```json
{
  "results": [
    { "index": 0, "status": "accepted", "id": "…" },
    { "index": 1, "status": "rejected", "error": "unknown_type", "field": "type" }
  ]
}
```

`index` is the position in the request array. `field`, when present, is a key name, never a value.

### Request errors (nothing is stored)

| HTTP | `error` | When |
| --- | --- | --- |
| 401 | `verified_isolation_claims_required` | No verified service JWT |
| 403 | `missing_scope` | Scope `audit:client-events:write` is absent |
| 403 | `service_identity_required` | Grant claim is present and is not `client_credentials` |
| 403 | `control_plane_claims_incomplete` | `project_id` was missing on the token |
| 400 | `invalid_body` | Body is not UTF-8 JSON or not a JSON array |
| 400 | `batch_too_large` | More than 100 elements. `limit` is `100` |
| 413 | `payload_too_large` | Body larger than 1 MiB. `limit_bytes` is `1048576` |
| 500 | `store_failed` | The log could not be appended |

### Element errors (`200`, that index only)

| `error` | When |
| --- | --- |
| `invalid_event` | Element is not a JSON object |
| `unknown_type` | `type` is not in §3 |
| `field_required` | `type`, `device_id`, or `session_id` is missing or empty |
| `field_invalid` | A field has the wrong JSON type, or an identifier is not allowed |
| `account_required` | No `account_id` or `subject` |
| `account_mismatch` | Those aliases disagree |
| `account_invalid` | The account identifier is not allowed |
| `ts_invalid` | `ts` is missing or not a supported timestamp |
| `ts_out_of_window` | `ts` is outside the window in §4 |
| `attrs_invalid` | `attrs` is present and is not an object |
| `attrs_too_large` | Compact JSON of `attrs` is larger than 8192 bytes |
| `attrs_too_deep` | `attrs` is nested more than 8 levels. A level is an object or an array. A value inside the eighth container is still 8 levels |
| `sensitive_attr` | A key looks like a credential. See §6 |
| `cross_tenant` | `tenant_id` or `project_id` does not match the token |

## 6. Sensitive keys

Before an item is stored, every key in `attrs` (any depth, up to the depth limit) is normalized with Unicode NFKC. Case is kept through that step, so a full-width or compatibility form cannot skip the check and a camelCase boundary is still visible. The key is then split into segments on every non-alphanumeric character, on a lowercase-to-uppercase boundary, on an acronym boundary (`JWTToken` becomes `jwt` and `token`), and on a letter/digit boundary (`password1`). Each segment is lowercased after the split.

A long needle (5 characters or more) matches when it occurs anywhere in the segments joined with the separators removed. CamelCase, PascalCase, snake_case, kebab-case, SCREAMING_SNAKE, and concatenated spellings all match. `credential` also matches `credentials`. `api` + `key` and `private` + `key` match because the join drops the separator. A bare `key` does not match, so `keyboard` and `user_key` are kept.

A short needle matches only when one whole segment is equal to it. `pin`, `otp`, `pwd`, and `jwt` do not match inside a longer segment: `pinned`, `spinner`, and `option` are kept.

`tokenizer_version` is rejected. The joined key is `tokenizerversion`, which contains the long needle `token`. The same rule rejects `tokens`.

Long needles:

`apikey`, `token`, `password`, `authorization`, `secret`, `credential`, `privatekey`, `accesskey`, `bearer`, `cookie`, `passwd`

Short needles:

`jwt`, `pwd`, `otp`, `pin`

Examples that match: `accessToken`, `refreshToken`, `authToken`, `bearerToken`, `jwtToken`, `clientSecret`, `userPassword`, `newPassword`, `password1`, `passwords`, `apiKey`, `privateKey`, `secretKey`, `sessionCookie`, `api_key`, `user_pin`, and the full-width spelling of `password`. Examples that do not match: `pinned`, `spinner`, `option`, `keyboard`. The value is not written to the log, the response, or the server log. The response `field` is the key name with control characters removed, truncated to 64 characters.

Client audit rejects the item instead of storing a redacted copy. The guard audit redactor uses a shorter substring list; this endpoint does not.

## 7. Query parameters

All filters are AND, then the matching rows are sorted and sliced into a page. Names are exact. `account_id` / `subject` must be equal when both are set; same for `from` / `start` and `to` / `end`. An empty string is `400 invalid_query`. A non-integer where a number is required is `400` with `error` `invalid query string` (the shared query parser). That includes a negative, fractional, or non-numeric `limit` or `offset`. `from` greater than `to` is `400 invalid_query`. Those error bodies contain the error name only. They do not repeat parameter values.

These parameters do not change the authorization in §2.

| Parameter | Alias | Meaning |
| --- | --- | --- |
| `account_id` | `subject` | Exact account |
| `from` | `start` | Inclusive lower bound on stored `ts` (Unix seconds) |
| `to` | `end` | Inclusive upper bound on stored `ts` |
| `task_id` | | Exact `attrs.task_id` |
| `file_id` | | Exact `attrs.file_id` |
| `version` | | Exact `attrs.version` (`3` matches JSON number `3`; `3.0` does not) |
| `device_id` | | Exact device |
| `session_id` | | Exact session |
| `type` | | Exact event type |
| `limit` | | Page size. Default 200. `0` returns an empty page (`count` 0, `next_offset` null) and still reports `total`. Values above 1000 are clamped to 1000. The applied size is returned as `limit` |
| `offset` | | Matching rows to skip after the sort. Default 0. An offset at or past `total` returns an empty page. The response `offset` is the requested skip |

Rows are ordered by `ts` descending, then `received_at` descending, then `id` descending. `offset` and `limit` apply after that order.

`count` is the number of records in this page. `total` is the number of rows in the caller's tenant and project that match the filters, before the page is cut. `next_offset` is the `offset` to request for the following page. It is `null` when `limit` is 0, when `offset` is at or past `total`, or when this page already includes the last match. Repeating the same filters and following `next_offset` visits each current match once. A row appended later can sort ahead of rows already read, because newer `ts` values come first.

```json
{
  "count": 1,
  "total": 1,
  "offset": 0,
  "limit": 200,
  "next_offset": null,
  "records": [
    {
      "id": "…",
      "type": "upload",
      "account_id": "account-1",
      "tenant_id": "tenant-a",
      "project_id": "project-a",
      "device_id": "device-1",
      "session_id": "session-1",
      "ts": 1733500000,
      "task_id": "task-9",
      "file_id": "file-9",
      "version": "3",
      "attrs": { "task_id": "task-9", "file_id": "file-9", "version": 3 },
      "service_id": "gateway",
      "received_at": 1733500001
    }
  ]
}
```

`tenant_id` and `project_id` in a record are the token values from ingest, not a client-supplied scope.

## 8. Storage and old rows

Events are appended to `data/client_audit_events.jsonl` under `AGENTOS_DATA_DIR` (default `data`). The file is created mode `0600` on Unix. A missing file is an empty result. A line that is not valid JSON, or that does not contain `id`, `type`, `account_id`, `tenant_id`, and `project_id`, is skipped. Extra JSON fields on a line are ignored. That keeps a partial or pre-existing line from failing the query.

A failed append is truncated back to the length from before that payload, and the batch is `500 store_failed` (those ids are not accepted). If the file does not already end in a newline, the next append writes one first, so a torn tail cannot merge with the next event. The torn tail itself stays skipped.

The API audit file and the guard audit log are not modified.
