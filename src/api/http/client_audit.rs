//! Client audit ingest and query.
//!
//! External clients (mobile and desktop apps, through an access-layer
//! service) emit login, session, upload, human-review, and version events.
//! Those events were not part of the API audit log or the guard audit log.
//! This module stores them in their own append-only file so those two
//! existing queries keep their current records and filters.
//!
//! # Write contract
//!
//! `POST /api/v1/audit/client-events` accepts a JSON array. The caller is a
//! verified service JWT, not an end-user token and not `X-Identity`.
//!
//! Required scope: `audit:client-events:write`.
//! When the token carries `gty` or `grant_type`, that grant must be
//! `client_credentials` (hyphen or underscore, any case). A token that omits
//! the grant claim is accepted when the scope is present, because a standard
//! JWT has no required grant field. An interactive grant is rejected.
//!
//! Tenant and project come only from the verified token. A `tenant_id` or
//! `project_id` on the event, or on the top level of `attrs`, must match
//! those claims or that item is rejected and not stored. A token whose
//! project was defaulted is rejected for the whole request so events are
//! not written into the shared `default` project.
//!
//! # Limits
//!
//! | Limit | Value |
//! | --- | --- |
//! | Batch size | 100 events |
//! | Body size | 1 MiB |
//! | `attrs` compact JSON | 8192 bytes |
//! | `attrs` nesting | 8 levels |
//! | Identifier length | 1–128 characters |
//! | `ts` window | 7 days in the past, 5 minutes in the future |
//! | Query page | default 200, max 1000 |
//!
//! `ts` may be Unix seconds, Unix milliseconds (integers `>= 1_000_000_000_000`),
//! a decimal string of either, or an RFC 3339 timestamp.
//!
//! # Sensitive keys
//!
//! A key whose alphanumeric characters contain a credential needle
//! (`password`, `token`, `secret`, and the same list the guard audit uses)
//! rejects that item. The value is not stored and is not copied into the
//! error body.
//!
//! # Query
//!
//! `GET /api/v1/audit/client-events` uses the existing control-plane DA gate
//! and returns only the caller's tenant and project. Filters are combined
//! with AND. Bad lines in the log are skipped so an older or partial line
//! cannot fail the read.
//!
//! # Compatibility
//!
//! Nothing in this module writes `api_audit.jsonl` or the in-memory guard
//! log. Ingest is not idempotent: a retried batch can append duplicates.

use std::{
    fs::OpenOptions,
    io::Write,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    body::Bytes,
    extract::RawQuery,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use super::{
    iam::{AuthMethod, UserIdentity},
    parse_verified_query,
};
use crate::isolation::{IsolationClaims, IsolationScopeField, IsolationScopeProvenance};

/// OAuth scope the access layer must present on ingest.
const WRITE_SCOPE: &str = "audit:client-events:write";
/// Normalized grant stored by IAM for a client-credentials token.
const CLIENT_CREDENTIALS: &str = "client_credentials";

/// Maximum events in one request. Larger batches are refused as a whole.
const MAX_BATCH: usize = 100;
/// Maximum raw body. Checked after authentication so anonymous callers
/// still receive 401 for a body the default parser accepts.
const MAX_BODY_BYTES: usize = 1024 * 1024;
/// Maximum compact JSON size of one `attrs` object.
const MAX_ATTRS_BYTES: usize = 8 * 1024;
/// Maximum nesting under `attrs`. Deeper trees are rejected so a walk
/// cannot blow the stack.
const MAX_ATTR_DEPTH: u8 = 8;
/// Maximum characters in an account, device, or session identifier.
const MAX_ID_LEN: usize = 128;
/// How far in the past `ts` may sit. Clocks on devices drift, but a week
/// is enough for an offline queue to drain.
const TS_PAST_SECS: i64 = 7 * 24 * 60 * 60;
/// How far in the future `ts` may sit. Five minutes covers skew only.
const TS_FUTURE_SECS: i64 = 5 * 60;
/// Millisecond timestamps are at least this large. Unix seconds will not
/// reach it for many millennia, so the two forms do not overlap.
const TS_MILLIS_THRESHOLD: i64 = 1_000_000_000_000;
/// Default and maximum page sizes. Same ceiling as the API audit query.
const DEFAULT_LIMIT: usize = 200;
const MAX_LIMIT: usize = 1000;

const FIELD_TYPE: &str = "type";
const FIELD_ACCOUNT: &str = "account_id";
const FIELD_SUBJECT: &str = "subject";
const FIELD_DEVICE: &str = "device_id";
const FIELD_SESSION: &str = "session_id";
const FIELD_TS: &str = "ts";
const FIELD_ATTRS: &str = "attrs";
const FIELD_TENANT: &str = "tenant_id";
const FIELD_PROJECT: &str = "project_id";
const FIELD_TASK: &str = "task_id";
const FIELD_FILE: &str = "file_id";
const FIELD_VERSION: &str = "version";

const ERR_UNKNOWN_TYPE: &str = "unknown_type";
const ERR_ACCOUNT_REQUIRED: &str = "account_required";
const ERR_ACCOUNT_MISMATCH: &str = "account_mismatch";
const ERR_ACCOUNT_INVALID: &str = "account_invalid";
const ERR_FIELD_REQUIRED: &str = "field_required";
const ERR_FIELD_INVALID: &str = "field_invalid";
const ERR_TS_INVALID: &str = "ts_invalid";
const ERR_TS_OUT_OF_WINDOW: &str = "ts_out_of_window";
const ERR_ATTRS_INVALID: &str = "attrs_invalid";
const ERR_ATTRS_TOO_LARGE: &str = "attrs_too_large";
const ERR_ATTRS_TOO_DEEP: &str = "attrs_too_deep";
const ERR_SENSITIVE_ATTR: &str = "sensitive_attr";
const ERR_CROSS_TENANT: &str = "cross_tenant";
const ERR_INVALID_EVENT: &str = "invalid_event";
const ERR_MISSING_SCOPE: &str = "missing_scope";
const ERR_SERVICE_IDENTITY: &str = "service_identity_required";
const ERR_INVALID_BODY: &str = "invalid_body";
const ERR_BATCH_TOO_LARGE: &str = "batch_too_large";
const ERR_PAYLOAD_TOO_LARGE: &str = "payload_too_large";
const ERR_STORE_FAILED: &str = "store_failed";
const ERR_INVALID_QUERY: &str = "invalid_query";

// Event types are a closed set so a typo cannot open a new audit category.
// `login` — the proxied account authenticated on this device and session.
// `logout` — that account ended the session on this device itself.
// `remote_logout` — the session was ended from a different device.
// `device_revoked` — a device credential was revoked; `device_id` names it.
// `session_revoked` — one session was revoked; `session_id` names it.
// `upload` — a file transfer finished or failed. Put `file_id` in `attrs`
// when the query needs to find that file later.
// `hitl_approve` — a person approved a pending review. `task_id` in `attrs`
// is the usual object key for the thing that was approved.
// `hitl_reject` — a person rejected a pending review. Same object keys.
// `app_upgrade_forced` — the client was told it must upgrade before continuing.
// `app_version_released` — a client build was published. `version` in
// `attrs` is the build label the query filters on. `device_id` and
// `session_id` are still required; a publish id may be used for either.
//
// Anything else, including a different case or a blank string, is
// `unknown_type` on that element. The rest of the batch is still stored.
//
// Request-level failures write nothing:
// `verified_isolation_claims_required` — no verified JWT (401).
// `missing_scope` — JWT is valid but lacks `audit:client-events:write` (403).
// `service_identity_required` — a grant claim is present and is not
// client credentials (403). An omitted grant is not this error.
// `control_plane_claims_incomplete` — `project_id` was absent, so the
// verifier would have filled `default`. Ingest refuses that (403).
// `invalid_body` — not UTF-8, not JSON, or not a JSON array (400).
// `batch_too_large` — more than `MAX_BATCH` elements (400).
// `payload_too_large` — body longer than `MAX_BODY_BYTES` (413).
// `store_failed` — the append or the read hit an I/O error (500).
// `invalid_query` — empty filter, disagreeing aliases, or `from` > `to` (400).
// `invalid query string` — the shared parser rejected the query (400).
// `forbidden` — query caller failed the DA role check (403).
//
// Element-level failures leave siblings untouched:
// `invalid_event` — the element is not a JSON object.
// `unknown_type` — `type` is not in the list above.
// `field_required` — `type`, `device_id`, or `session_id` is missing or empty.
// `field_invalid` — wrong JSON type, or an identifier fails the charset rule.
// `account_required` — no `account_id` and no `subject` on the element or
// on the top level of `attrs`.
// `account_mismatch` — two of those aliases are both set and differ.
// `account_invalid` — the chosen account fails the identifier rule.
// `ts_invalid` — `ts` is missing, negative, or not a supported form.
// `ts_out_of_window` — outside seven days past or five minutes future.
// `attrs_invalid` — `attrs` is present and is not a JSON object.
// `attrs_too_large` — compact JSON of `attrs` exceeds 8192 bytes.
// `attrs_too_deep` — nesting under `attrs` exceeds eight levels.
// `sensitive_attr` — a key matches the credential needle list.
// `cross_tenant` — `tenant_id` or `project_id` on the element or on the
// top level of `attrs` is a string that does not equal the token.
//
// Identifier rule, applied to account, device, and session:
// one to 128 Unicode scalar values; not `.` or `..`; no whitespace,
// no ASCII control character, no `/` and no `\`. The value is not used
// as a filesystem path. The check exists so a later operator cannot
// confuse the label with a path.
//
// Timestamp rule:
// a JSON integer, or a string of digits, below 1_000_000_000_000 is seconds;
// at or above that threshold it is milliseconds and is divided by 1000.
// An RFC 3339 string is converted with chrono and then the same window
// is applied. The stored `ts` is always seconds. `received_at` is the
// server clock at accept time and is not taken from the client.
//
// Sensitive-key rule:
// walk `attrs` iteratively. For each object key, drop every character
// that is not ASCII alphanumeric and lowercase the rest. If that string
// contains `apikey`, `token`, `password`, `authorization`, `secret`,
// `credential`, `privatekey`, `accesskey`, or `bearer`, reject the item.
// The value is never copied into the response or the tracing fields.
// `field` in the result is the original key with controls removed,
// truncated to 64 characters. Nested arrays are walked. Depth is the
// number of container steps from the `attrs` object itself.
//
// Scope rule:
// stored `tenant_id` and `project_id` are `IsolationClaims` from the
// verified token. A client-supplied copy is checked and then discarded
// as a source. Account ids are unique only inside that tenant and
// project; the same account string may exist under another tenant.
// There is no separate account directory. The legal mapping is: the
// service credential is already bound to one tenant and project, and
// the account label is recorded inside that scope.
//
// Query rule:
// filters are AND. `account_id` aliases `subject`. `from` aliases
// `start`. `to` aliases `end`. Bounds are inclusive Unix seconds.
// `task_id`, `file_id`, and `version` compare the extracted attr, not
// a deep search. A JSON number version is stored with `Display` of the
// serde number (`3` stays `3`). `limit` defaults to 200 and clamps at
// 1000. Order is `ts`, then `received_at`, then `id`, all descending.
// Rows whose tenant or project differ from the caller are dropped
// before filters run, so a filter cannot be used to probe another scope.
//
// Read-compat rule:
// each line is decoded on its own. Invalid UTF-8 bytes in the file are
// replaced only for the lossy view of a bad line, and a line that is
// not JSON is skipped. A JSON object that deserializes but lacks `id`,
// `type`, `account_id`, `tenant_id`, or `project_id` is skipped. Unknown
// JSON fields are ignored by serde. That is what "old rows read loosely"
// means: a partial or foreign line cannot fail the query.
//
// Concurrency rule:
// one process mutex covers append and read. The append writes every
// accepted line of the request in a single `write_all`, then `sync_all`.
// A query waits for that write so it does not observe a torn line.
// The mutex is process-local. Two OS processes sharing the data dir
// are not coordinated; the deployment runs one kernel process.
//
// What this module deliberately does not do:
// it does not append to `api_audit.jsonl`, does not push the guard
// audit vec, does not mint isolation claims from the body, does not
// accept `X-Identity` or an API key, and does not treat HTTP 200 as
// "every element was stored".

/// Closed set of client event types. Unknown values are rejected per item.
const EVENT_TYPES: &[&str] = &[
    "login",
    "logout",
    "remote_logout",
    "device_revoked",
    "session_revoked",
    "upload",
    "hitl_approve",
    "hitl_reject",
    "app_upgrade_forced",
    "app_version_released",
];

/// One stored client event. Every field defaults so a short older line
/// still deserializes; [`record_is_readable`] then drops lines that are
/// not actually events.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ClientAuditRecord {
    #[serde(default)]
    id: String,
    #[serde(default, rename = "type")]
    event_type: String,
    #[serde(default)]
    account_id: String,
    #[serde(default)]
    tenant_id: String,
    #[serde(default)]
    project_id: String,
    #[serde(default)]
    device_id: String,
    #[serde(default)]
    session_id: String,
    #[serde(default)]
    ts: i64,
    #[serde(default)]
    task_id: Option<String>,
    #[serde(default)]
    file_id: Option<String>,
    #[serde(default)]
    version: Option<String>,
    #[serde(default)]
    attrs: Value,
    #[serde(default)]
    service_id: String,
    #[serde(default)]
    received_at: i64,
}

/// Why one array element was not stored. `field` is a key name, never a value.
struct ItemError {
    code: &'static str,
    field: Option<String>,
}

impl ItemError {
    fn code(code: &'static str) -> Self {
        Self { code, field: None }
    }

    fn field(code: &'static str, field: impl Into<String>) -> Self {
        Self {
            code,
            field: Some(field.into()),
        }
    }
}

/// Query string after alias resolution. All `Some` filters are required.
struct EventFilter {
    account_id: Option<String>,
    from: Option<i64>,
    to: Option<i64>,
    task_id: Option<String>,
    file_id: Option<String>,
    version: Option<String>,
    device_id: Option<String>,
    session_id: Option<String>,
    event_type: Option<String>,
    limit: usize,
}

/// Raw query. Aliases exist so either spelling from the proposal hits.
#[derive(Debug, Deserialize)]
struct ClientEventQuery {
    account_id: Option<String>,
    subject: Option<String>,
    from: Option<i64>,
    to: Option<i64>,
    start: Option<i64>,
    end: Option<i64>,
    task_id: Option<String>,
    file_id: Option<String>,
    version: Option<String>,
    device_id: Option<String>,
    session_id: Option<String>,
    #[serde(rename = "type")]
    event_type: Option<String>,
    limit: Option<usize>,
}

/// Append-only log. Kept out of `api_audit.jsonl` on purpose.
fn events_path() -> PathBuf {
    super::data_dir().join("client_audit_events.jsonl")
}

/// Serializes readers and writers of the log.
///
/// The API audit append is unlocked. This log also updates nothing else,
/// but a query must not observe a torn line from an in-flight append, so
/// both paths share one process lock. Poison means a previous holder
/// panicked; the file is still the source of truth, so the lock is recovered.
fn with_client_audit_lock<T>(body: impl FnOnce() -> T) -> T {
    static CLIENT_AUDIT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = CLIENT_AUDIT_LOCK
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    body()
}

/// Current Unix time in seconds. A clock before the epoch yields 0, which
/// then fails the timestamp window closed rather than panicking.
fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_secs()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Same needle list as the guard-audit redactor, after stripping
/// non-alphanumeric characters. Substring match is deliberate: `api_key`
/// and `access_token` both have to be caught.
fn is_sensitive_field(key: &str) -> bool {
    let normalized: String = key
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .map(|character| character.to_ascii_lowercase())
        .collect();
    [
        "apikey",
        "token",
        "password",
        "authorization",
        "secret",
        "credential",
        "privatekey",
        "accesskey",
        "bearer",
    ]
    .iter()
    .any(|needle| normalized.contains(needle))
}

/// A key name safe to echo. Control characters are dropped and the rest is
/// capped so a hostile key cannot fill the error body.
fn display_field(key: &str) -> String {
    key.chars()
        .filter(|character| !character.is_control())
        .take(64)
        .collect()
}

/// Identifiers are labels, not paths. Whitespace, controls, and slashes
/// are rejected so a value cannot be mistaken for a path segment later.
fn valid_identifier(value: &str) -> bool {
    if value == "." || value == ".." {
        return false;
    }
    let count = value.chars().count();
    (1..=MAX_ID_LEN).contains(&count)
        && value.chars().all(|character| {
            !character.is_control()
                && !character.is_whitespace()
                && character != '/'
                && character != '\\'
        })
}

/// `POST /api/v1/audit/client-events`.
///
/// Authentication runs before the body is interpreted. A non-array body,
/// a batch over [`MAX_BATCH`], or a body over [`MAX_BODY_BYTES`] fails the
/// whole request and writes nothing. Item errors stay in `results` and do
/// not roll back the items that passed.
pub(crate) async fn ingest_client_events_handler(identity: UserIdentity, body: Bytes) -> Response {
    let claims = match authorize_ingest(&identity) {
        Ok(claims) => claims.clone(),
        Err(response) => return *response,
    };
    if body.len() > MAX_BODY_BYTES {
        return payload_too_large();
    }
    let items = match parse_batch(&body) {
        Ok(items) => items,
        Err(response) => return *response,
    };
    let now = unix_now();
    let mut outcomes = Vec::with_capacity(items.len());
    let mut pending = Vec::new();
    for item in &items {
        match prepare_item(item, &claims, &identity.user_id, now) {
            Ok(record) => {
                // The id is fixed before the append so a successful write
                // can be named in the per-item result without a second read.
                outcomes.push(Outcome::Stored(record.id.clone()));
                pending.push(record);
            }
            Err(error) => outcomes.push(Outcome::Reject(error)),
        }
    }
    if !pending.is_empty() {
        if let Err(error) = store_accepted(&pending) {
            // The message is the I/O error only. Event bodies are not logged.
            tracing::warn!(error = %error, "client audit append failed");
            return store_failed();
        }
    }
    let results: Vec<Value> = outcomes
        .iter()
        .enumerate()
        .map(|(index, outcome)| match outcome {
            Outcome::Reject(error) => rejected_result(index, error),
            Outcome::Stored(id) => accepted_result(index, id),
        })
        .collect();
    Json(json!({ "results": results })).into_response()
}

/// Per-item fate. The stored id is allocated before the append so the
/// response can name the row. A failed append returns 500 instead of these.
enum Outcome {
    Reject(ItemError),
    Stored(String),
}

/// `GET /api/v1/audit/client-events`.
///
/// The gate is the same DA check as `GET /api/v1/api-audit`: verified JWT,
/// explicit tenant and project, and the DA role. The write scope is not
/// sufficient to read. The query string is parsed only after that gate.
pub(crate) async fn list_client_events_handler(
    identity: UserIdentity,
    RawQuery(raw): RawQuery,
) -> Response {
    if let Err(error) = identity.require_control_plane_da("client audit query") {
        return error.into_response();
    }
    let parsed: ClientEventQuery = match parse_verified_query(raw.as_deref()) {
        Ok(query) => query,
        Err(response) => return *response,
    };
    let filter = match EventFilter::from_query(parsed) {
        Ok(filter) => filter,
        Err(response) => return *response,
    };
    let Some(claims) = identity.isolation_claims() else {
        return unauthorized("client audit query");
    };
    let records = match with_client_audit_lock(|| query_records(claims, &filter)) {
        Ok(records) => records,
        Err(error) => {
            tracing::warn!(error = %error, "client audit read failed");
            return store_failed();
        }
    };
    let body = match serde_json::to_value(&records) {
        Ok(value) => value,
        Err(error) => {
            tracing::warn!(error = %error, "client audit response encode failed");
            return store_failed();
        }
    };
    Json(json!({ "count": records.len(), "records": body })).into_response()
}

/// Service-token gate for ingest.
///
/// Order is the acceptance order: missing identity, incomplete project,
/// missing scope, then a non-service grant. Scope is checked before the
/// grant so a token that has neither reports `missing_scope`.
///
/// The error is boxed. `Response` is larger than Clippy's `Result` error
/// budget, and these failures are rare compared with a stored event.
fn authorize_ingest(identity: &UserIdentity) -> Result<&IsolationClaims, Box<Response>> {
    if identity.auth_method != AuthMethod::Jwt {
        return Err(Box::new(unauthorized("client audit ingest")));
    }
    let Some(claims) = identity.isolation_claims() else {
        return Err(Box::new(unauthorized("client audit ingest")));
    };
    if claims.provenance() != IsolationScopeProvenance::VerifiedExplicit {
        return Err(Box::new(incomplete_claims(claims)));
    }
    if !identity.has_scope(WRITE_SCOPE) {
        return Err(Box::new(missing_scope()));
    }
    if !identity.grant_type.is_empty() && identity.grant_type != CLIENT_CREDENTIALS {
        return Err(Box::new(service_identity_required()));
    }
    Ok(claims)
}

fn unauthorized(resource: &str) -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({
            "error": "verified_isolation_claims_required",
            "message": format!("verified isolation claims required for {resource}"),
        })),
    )
        .into_response()
}

fn missing_scope() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({
            "error": ERR_MISSING_SCOPE,
            "required_scope": WRITE_SCOPE,
        })),
    )
        .into_response()
}

fn service_identity_required() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({
            "error": ERR_SERVICE_IDENTITY,
            "message": "client audit ingest requires a client_credentials service token",
        })),
    )
        .into_response()
}

/// Same error code the control-plane DA gate uses for a defaulted project,
/// so callers handle one incomplete-claims response.
fn incomplete_claims(claims: &IsolationClaims) -> Response {
    let missing_field = claims
        .missing_scope_field()
        .map(IsolationScopeField::as_str)
        .unwrap_or(FIELD_PROJECT);
    (
        StatusCode::FORBIDDEN,
        Json(json!({
            "error": "control_plane_claims_incomplete",
            "missing_field": missing_field,
        })),
    )
        .into_response()
}

fn invalid_body() -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": ERR_INVALID_BODY })),
    )
        .into_response()
}

fn batch_too_large() -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": ERR_BATCH_TOO_LARGE, "limit": MAX_BATCH })),
    )
        .into_response()
}

fn payload_too_large() -> Response {
    (
        StatusCode::PAYLOAD_TOO_LARGE,
        Json(json!({ "error": ERR_PAYLOAD_TOO_LARGE, "limit_bytes": MAX_BODY_BYTES })),
    )
        .into_response()
}

fn store_failed() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": ERR_STORE_FAILED })),
    )
        .into_response()
}

fn invalid_query() -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": ERR_INVALID_QUERY })),
    )
        .into_response()
}

/// Parses a JSON array. Anything else, including an object, is `invalid_body`.
/// The batch ceiling is enforced here so oversized input never reaches item checks.
fn parse_batch(body: &[u8]) -> Result<Vec<Value>, Box<Response>> {
    let text = std::str::from_utf8(body).map_err(|_| Box::new(invalid_body()))?;
    let value: Value = serde_json::from_str(text).map_err(|_| Box::new(invalid_body()))?;
    let Some(items) = value.as_array() else {
        return Err(Box::new(invalid_body()));
    };
    if items.len() > MAX_BATCH {
        return Err(Box::new(batch_too_large()));
    }
    Ok(items.clone())
}

/// Validates one element and builds the row the log will store.
///
/// The row's tenant and project are copied from `claims`. The service id
/// is the token subject. Neither is taken from the element.
fn prepare_item(
    value: &Value,
    claims: &IsolationClaims,
    service_id: &str,
    now: i64,
) -> Result<ClientAuditRecord, ItemError> {
    let Some(object) = value.as_object() else {
        return Err(ItemError::code(ERR_INVALID_EVENT));
    };
    let event_type = require_type(object)?;
    check_scope_map(object, claims)?;
    let device_id = require_identifier(object, FIELD_DEVICE)?;
    let session_id = require_identifier(object, FIELD_SESSION)?;
    let ts = parse_ts(object.get(FIELD_TS))?;
    let attrs = attrs_object(object)?;
    check_scope_map(&attrs, claims)?;
    inspect_attrs(&attrs)?;
    let account_id = account_from(object, &attrs)?;
    Ok(ClientAuditRecord {
        id: uuid::Uuid::new_v4().to_string(),
        event_type: event_type.to_string(),
        account_id,
        tenant_id: claims.tenant_id().to_string(),
        project_id: claims.project_id().to_string(),
        device_id,
        session_id,
        ts,
        task_id: object_attr(&attrs, FIELD_TASK),
        file_id: object_attr(&attrs, FIELD_FILE),
        version: object_attr(&attrs, FIELD_VERSION),
        attrs: Value::Object(attrs),
        service_id: service_id.to_string(),
        received_at: now,
    })
}

/// Returns the canonical type string from the closed set.
fn require_type(object: &Map<String, Value>) -> Result<&'static str, ItemError> {
    match object.get(FIELD_TYPE) {
        Some(Value::String(text)) => EVENT_TYPES
            .iter()
            .copied()
            .find(|known| *known == text.as_str())
            .ok_or_else(|| ItemError::field(ERR_UNKNOWN_TYPE, FIELD_TYPE)),
        Some(_) => Err(ItemError::field(ERR_FIELD_INVALID, FIELD_TYPE)),
        None => Err(ItemError::field(ERR_FIELD_REQUIRED, FIELD_TYPE)),
    }
}

/// Requires a present, non-empty, path-safe identifier.
fn require_identifier(object: &Map<String, Value>, key: &str) -> Result<String, ItemError> {
    match object.get(key) {
        None | Some(Value::Null) => Err(ItemError::field(ERR_FIELD_REQUIRED, key)),
        Some(Value::String(text)) if text.is_empty() => {
            Err(ItemError::field(ERR_FIELD_REQUIRED, key))
        }
        Some(Value::String(text)) if valid_identifier(text) => Ok(text.clone()),
        Some(Value::String(_)) => Err(ItemError::field(ERR_FIELD_INVALID, key)),
        Some(_) => Err(ItemError::field(ERR_FIELD_INVALID, key)),
    }
}

/// Resolves the proxied account.
///
/// Top-level `account_id` and `subject` win over the same keys inside
/// `attrs`. Two different non-empty values are a mismatch. A missing
/// account is not inferred from the service subject.
fn account_from(
    object: &Map<String, Value>,
    attrs: &Map<String, Value>,
) -> Result<String, ItemError> {
    let mut chosen: Option<String> = None;
    for (map, key) in [
        (object, FIELD_ACCOUNT),
        (object, FIELD_SUBJECT),
        (attrs, FIELD_ACCOUNT),
        (attrs, FIELD_SUBJECT),
    ] {
        match map.get(key) {
            None | Some(Value::Null) => {}
            Some(Value::String(text)) if text.is_empty() => {}
            Some(Value::String(text)) => match &chosen {
                Some(existing) if existing != text => {
                    return Err(ItemError::code(ERR_ACCOUNT_MISMATCH));
                }
                Some(_) => {}
                None => chosen = Some(text.clone()),
            },
            Some(_) => return Err(ItemError::field(ERR_FIELD_INVALID, key)),
        }
    }
    let Some(account) = chosen else {
        return Err(ItemError::code(ERR_ACCOUNT_REQUIRED));
    };
    if !valid_identifier(&account) {
        return Err(ItemError::field(ERR_ACCOUNT_INVALID, FIELD_ACCOUNT));
    }
    Ok(account)
}

/// `attrs` is optional and must be an object when present.
fn attrs_object(object: &Map<String, Value>) -> Result<Map<String, Value>, ItemError> {
    match object.get(FIELD_ATTRS) {
        None | Some(Value::Null) => Ok(Map::new()),
        Some(Value::Object(map)) => Ok(map.clone()),
        Some(_) => Err(ItemError::field(ERR_ATTRS_INVALID, FIELD_ATTRS)),
    }
}

/// Rejects a caller-supplied tenant or project that disagrees with the token.
///
/// Absent keys are fine. The stored scope is still the token, so a matching
/// copy is redundant and is not treated as the source of the scope.
fn check_scope_map(map: &Map<String, Value>, claims: &IsolationClaims) -> Result<(), ItemError> {
    check_scope_key(map, FIELD_TENANT, claims.tenant_id())?;
    check_scope_key(map, FIELD_PROJECT, claims.project_id())
}

fn check_scope_key(map: &Map<String, Value>, key: &str, expected: &str) -> Result<(), ItemError> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(()),
        Some(Value::String(text)) if text == expected => Ok(()),
        Some(Value::String(_)) => Err(ItemError::field(ERR_CROSS_TENANT, key)),
        Some(_) => Err(ItemError::field(ERR_FIELD_INVALID, key)),
    }
}

/// Rejects credential-like keys and trees that are too deep or too large.
///
/// The size check uses compact JSON, which is what a client would send for
/// the object itself, ignoring surrounding whitespace in the batch.
fn inspect_attrs(attrs: &Map<String, Value>) -> Result<(), ItemError> {
    let value = Value::Object(attrs.clone());
    let bytes = serde_json::to_vec(&value).map_err(|_| ItemError::code(ERR_ATTRS_INVALID))?;
    if bytes.len() > MAX_ATTRS_BYTES {
        return Err(ItemError::code(ERR_ATTRS_TOO_LARGE));
    }
    let mut stack = vec![(&value, 0u8)];
    while let Some((node, depth)) = stack.pop() {
        if depth > MAX_ATTR_DEPTH {
            return Err(ItemError::code(ERR_ATTRS_TOO_DEEP));
        }
        match node {
            Value::Object(map) => {
                for (key, child) in map {
                    if is_sensitive_field(key) {
                        return Err(ItemError::field(ERR_SENSITIVE_ATTR, display_field(key)));
                    }
                    stack.push((child, depth.saturating_add(1)));
                }
            }
            Value::Array(items) => {
                for child in items {
                    stack.push((child, depth.saturating_add(1)));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Reads `ts` and folds milliseconds or RFC 3339 into Unix seconds.
fn parse_ts(value: Option<&Value>) -> Result<i64, ItemError> {
    let Some(value) = value else {
        return Err(ItemError::field(ERR_TS_INVALID, FIELD_TS));
    };
    let raw = match value {
        Value::Number(number) => number
            .as_i64()
            .ok_or_else(|| ItemError::field(ERR_TS_INVALID, FIELD_TS))?,
        Value::String(text) => parse_ts_string(text)?,
        _ => return Err(ItemError::field(ERR_TS_INVALID, FIELD_TS)),
    };
    normalize_ts(raw)
}

fn parse_ts_string(text: &str) -> Result<i64, ItemError> {
    if let Ok(parsed) = text.trim().parse::<i64>() {
        return Ok(parsed);
    }
    chrono::DateTime::parse_from_rfc3339(text.trim())
        .map(|parsed| parsed.timestamp())
        .map_err(|_| ItemError::field(ERR_TS_INVALID, FIELD_TS))
}

fn normalize_ts(raw: i64) -> Result<i64, ItemError> {
    if raw < 0 {
        return Err(ItemError::field(ERR_TS_INVALID, FIELD_TS));
    }
    let seconds = if raw >= TS_MILLIS_THRESHOLD {
        raw / 1000
    } else {
        raw
    };
    let now = unix_now();
    if seconds < now.saturating_sub(TS_PAST_SECS) || seconds > now.saturating_add(TS_FUTURE_SECS) {
        return Err(ItemError::field(ERR_TS_OUT_OF_WINDOW, FIELD_TS));
    }
    Ok(seconds)
}

/// Copies a top-level attr used as a queryable object reference.
///
/// Numbers are stored with their JSON number text (`3`, not `3.0` unless
/// the JSON said `3.0`) so a query string can compare exactly.
fn object_attr(attrs: &Map<String, Value>, key: &str) -> Option<String> {
    match attrs.get(key)? {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

/// Appends every accepted row or none of the response claims success.
///
/// The handler has already decided which items are valid. This function
/// does not re-check them. If the write fails, the caller returns 500 and
/// does not report those ids as accepted, even when a partial write may
/// have reached the disk. Callers retry the batch; duplicates are possible.
///
/// The lock is taken here, not in the handler, so a rejected-only batch
/// does not wait on the file. A query takes the same lock and therefore
/// sees either the previous file or the full new lines.
fn store_accepted(records: &[ClientAuditRecord]) -> std::io::Result<()> {
    with_client_audit_lock(|| append_records(records))
}

fn append_records(records: &[ClientAuditRecord]) -> std::io::Result<()> {
    if records.is_empty() {
        return Ok(());
    }
    let mut buffer = Vec::new();
    for record in records {
        serde_json::to_writer(&mut buffer, record).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
        })?;
        buffer.push(b'\n');
    }
    let path = events_path();
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    // Owner-read only. The file holds account identifiers.
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&path)?;
    file.write_all(&buffer)?;
    file.sync_all()?;
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        if let Ok(dir) = std::fs::File::open(parent) {
            let _ = dir.sync_all();
        }
    }
    Ok(())
}

/// Reads the log. A missing file is an empty audit. Invalid JSON and rows
/// that are not client events are skipped; other I/O errors propagate.
fn read_records() -> std::io::Result<Vec<ClientAuditRecord>> {
    let bytes = match std::fs::read(events_path()) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
        Ok(bytes) => bytes,
    };
    let text = String::from_utf8_lossy(&bytes);
    Ok(text
        .lines()
        .filter_map(|line| {
            let line = line.trim();
            if line.is_empty() {
                return None;
            }
            serde_json::from_str::<ClientAuditRecord>(line)
                .ok()
                .filter(record_is_readable)
        })
        .collect())
}

/// A readable row has the identity fields ingest always writes.
/// Older or foreign JSON that happens to parse is ignored.
fn record_is_readable(record: &ClientAuditRecord) -> bool {
    !record.event_type.is_empty()
        && !record.account_id.is_empty()
        && !record.tenant_id.is_empty()
        && !record.project_id.is_empty()
        && !record.id.is_empty()
}

/// Filters to the caller's scope, applies the query, and returns the newest page.
fn query_records(
    claims: &IsolationClaims,
    filter: &EventFilter,
) -> std::io::Result<Vec<ClientAuditRecord>> {
    let mut records = read_records()?;
    records.retain(|record| in_scope(record, claims) && matches_filter(record, filter));
    records.sort_by(|left, right| {
        right
            .ts
            .cmp(&left.ts)
            .then(right.received_at.cmp(&left.received_at))
            .then(right.id.cmp(&left.id))
    });
    records.truncate(filter.limit);
    Ok(records)
}

/// A row is visible only when both tenant and project match the caller.
///
/// Matching the tenant alone is not enough. Two projects in one tenant
/// must not read each other's client events. A query filter cannot widen
/// this check: the scope test runs before `matches_filter`.
///
/// The stored values were copied from the writer's token at ingest time.
/// They are not re-derived from the account id, so an account string that
/// also exists in another project stays invisible here.
///
/// Comparison is exact and case-sensitive, the same way isolation claims
/// compare path segments. A blank stored project cannot match a verified
/// project, and `record_is_readable` already dropped blank rows.
///
/// This is stricter than the API audit query, which filters by tenant
/// only. The extra project check is local to this file so the older
/// query does not change.
fn in_scope(record: &ClientAuditRecord, claims: &IsolationClaims) -> bool {
    record.tenant_id == claims.tenant_id() && record.project_id == claims.project_id()
}

/// Every set filter must match. Object filters compare the extracted
/// attr, not a deep search of `attrs`.
fn matches_filter(record: &ClientAuditRecord, filter: &EventFilter) -> bool {
    if filter
        .account_id
        .as_ref()
        .is_some_and(|account| account != &record.account_id)
    {
        return false;
    }
    if filter.from.is_some_and(|from| record.ts < from) {
        return false;
    }
    if filter.to.is_some_and(|to| record.ts > to) {
        return false;
    }
    if filter
        .task_id
        .as_ref()
        .is_some_and(|task| record.task_id.as_ref() != Some(task))
    {
        return false;
    }
    if filter
        .file_id
        .as_ref()
        .is_some_and(|file| record.file_id.as_ref() != Some(file))
    {
        return false;
    }
    if filter
        .version
        .as_ref()
        .is_some_and(|version| record.version.as_ref() != Some(version))
    {
        return false;
    }
    if filter
        .device_id
        .as_ref()
        .is_some_and(|device| device != &record.device_id)
    {
        return false;
    }
    if filter
        .session_id
        .as_ref()
        .is_some_and(|session| session != &record.session_id)
    {
        return false;
    }
    if filter
        .event_type
        .as_ref()
        .is_some_and(|event_type| event_type != &record.event_type)
    {
        return false;
    }
    true
}

impl EventFilter {
    fn from_query(query: ClientEventQuery) -> Result<Self, Box<Response>> {
        let account_id = resolve_text_alias(query.account_id, query.subject)?;
        let from = resolve_bound(query.from, query.start)?;
        let to = resolve_bound(query.to, query.end)?;
        if from.is_some_and(|start| to.is_some_and(|end| start > end)) {
            return Err(Box::new(invalid_query()));
        }
        let device_id = require_query_text(query.device_id)?;
        let session_id = require_query_text(query.session_id)?;
        let task_id = require_query_text(query.task_id)?;
        let file_id = require_query_text(query.file_id)?;
        let version = require_query_text(query.version)?;
        let event_type = require_query_text(query.event_type)?;
        Ok(Self {
            account_id,
            from,
            to,
            task_id,
            file_id,
            version,
            device_id,
            session_id,
            event_type,
            limit: query.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT),
        })
    }
}

/// One of the two names may be set. Both set means they must be equal.
/// An empty string is a bad query, not "match everything".
fn resolve_text_alias(
    primary: Option<String>,
    alias: Option<String>,
) -> Result<Option<String>, Box<Response>> {
    if primary.as_ref().is_some_and(|value| value.is_empty())
        || alias.as_ref().is_some_and(|value| value.is_empty())
    {
        return Err(Box::new(invalid_query()));
    }
    match (primary, alias) {
        (Some(left), Some(right)) if left != right => Err(Box::new(invalid_query())),
        (Some(left), _) => Ok(Some(left)),
        (None, Some(right)) => Ok(Some(right)),
        (None, None) => Ok(None),
    }
}

fn resolve_bound(primary: Option<i64>, alias: Option<i64>) -> Result<Option<i64>, Box<Response>> {
    match (primary, alias) {
        (Some(left), Some(right)) if left != right => Err(Box::new(invalid_query())),
        (Some(left), _) => Ok(Some(left)),
        (None, Some(right)) => Ok(Some(right)),
        (None, None) => Ok(None),
    }
}

fn require_query_text(value: Option<String>) -> Result<Option<String>, Box<Response>> {
    match value {
        Some(text) if text.is_empty() => Err(Box::new(invalid_query())),
        other => Ok(other),
    }
}

fn rejected_result(index: usize, error: &ItemError) -> Value {
    let mut body = json!({
        "index": index,
        "status": "rejected",
        "error": error.code,
    });
    if let Some(field) = &error.field {
        body["field"] = json!(field);
    }
    body
}

fn accepted_result(index: usize, id: &str) -> Value {
    json!({
        "index": index,
        "status": "accepted",
        "id": id,
    })
}

#[cfg(test)]
// The env lock is held across `.await` so another test cannot retarget
// `AGENTOS_DATA_DIR` while a request is in flight. The code under test
// does not take this lock.
//
// Acceptance map for these tests:
// `ingest_is_queryable_by_account_time_object_device_and_session`
// writes two rows and reads each filter back: account, subject alias,
// inclusive time window, task_id, file_id, numeric version, device_id,
// session_id, and type. A reader in another tenant gets count 0 and
// the body does not contain the other account id.
// `missing_scope_anonymous_and_interactive_grant_are_rejected`
// checks 401 with no token, 401 before a non-array body is interpreted,
// 403 when the scope is absent, 403 when the grant is authorization_code,
// 403 when project_id was omitted, and 403 when a write token calls GET.
// The log file must not be created by any of those rejections.
// `cross_tenant_sensitive_keys_and_oversized_batches_do_not_store`
// rejects a foreign tenant_id, a foreign project_id inside attrs, and a
// nested api_key. The secret value must be absent from the response.
// A batch of MAX_BATCH+1 is 400 and still creates no file.
// `unknown_type_is_per_item_and_siblings_still_store` keeps the neighbors
// of an unknown type. `client_version_published` is that unknown type:
// the closed set uses `app_version_released`. The published row is sent
// with `subject` and no `account_id`. The test also checks that
// api_audit.jsonl was not created.
// `timestamp_window_attr_size_and_loose_reads` rejects ts=1 and an attrs
// object over 8192 bytes, accepts a millisecond timestamp stored as
// seconds, then appends a non-JSON line and a foreign JSON object and
// still finds the stored row.
// `real_router_accepts_subject_alias_and_keeps_token_scope` mounts the
// handler on `build_router`, sends `subject` instead of `account_id`,
// echoes a tenant_id that matches the token, and reads the row back
// with the token's tenant, project, and service subject.
//
// Each test uses its own temp directory and holds `TEST_ENV_LOCK` so
// `AGENTOS_DATA_DIR` and the HS256 secret cannot be swapped mid-request.
// Tokens are minted with the test secret only. No production secret is
// read or printed. Account labels are synthetic (`account-1`, `tenant-a`).
#[allow(clippy::await_holding_lock)]
mod tests {
    // Helper notes, kept next to the tests they support.
    // `TestEnv` sets HS256 mode, a non-strict auth flag, the well-known
    // test secret, and a private data directory. Non-strict mode is
    // intentional: `X-Identity` would be parsed by the extractor, and the
    // handler must still reject it because the method is not JWT. Strict
    // mode would hide that by failing in the extractor first.
    // Field drop order on `TestEnv` restores the environment before the
    // lock is released, so the next test cannot observe this test's
    // directory or secret.
    // `token` builds an HS256 JWT with optional `scope` and `gty`. Omitting
    // `project_id` is how the defaulted-project case is produced. The
    // expiry is one hour ahead of `unix_now`, which is the same clock the
    // handler uses for the `ts` window.
    // `service_token` is the happy-path writer: subject `gateway`, the
    // write scope, and grant `client_credentials`. It has no DA role.
    // `reader_token` is the happy-path reader: role DA, no write scope.
    // `event` builds one object with empty or caller-supplied attrs.
    // Tests that need a bad tenant mutate the object after `event` returns
    // so the helper itself stays a valid row.
    // `send` JSON-encodes a `Value` when one is provided. Anonymous calls
    // pass `None` for the bearer. The response body is parsed as JSON when
    // it is JSON and becomes `Null` otherwise, so a status assertion still
    // runs if a handler forgot the JSON envelope.
    // `accepted_ids` collects ids only from elements whose status is
    // `accepted`, which is the signal that a row was named for storage.
    // A 200 with an empty id list means every element was rejected.
    // The small `router()` does not call `build_router`, so it does not
    // spawn the corpus watcher. The last test does call `build_router`
    // and cancels that test's shutdown token before returning.
    // None of the fixtures use a customer or product name. Tenants are
    // `tenant-a` and `tenant-b`. Projects are `project-a` and `project-b`.
    // The sensitive fixture value is the literal `rejected-secret-value`
    // and the assertions require it to be absent from the response and,
    // because the file is not created, absent from disk.
    //
    // Clock: the window tests capture `unix_now` once and put that value,
    // or that value minus a small offset, into `ts`. The handler compares
    // against its own clock a few milliseconds later. Offsets of 40 and
    // 120 seconds stay inside the seven-day window and on the intended
    // side of the query bounds, so the assertions are not timing-sensitive
    // at the scale of a test process.
    // Version `3` is a JSON number on purpose. The stored field must be
    // the string `3`, and the query `version=3` must hit it. A query of
    // `3.0` is a different string and is not what this test sends.
    // Millisecond input is `unix_now * 1000`, which is above the threshold
    // and must come back as seconds below that threshold.
    // The loose-read append happens after a successful ingest so the file
    // exists. The extra lines are one non-JSON line and one JSON object
    // that has none of the required identity fields.
    // Cross-tenant cases are per item: the HTTP status stays 200 and the
    // element error is `cross_tenant`. The batch-size case is different:
    // the whole request is 400 and the file is absent.
    // Query without the DA role is 403 even when the bearer is a valid
    // writer. That keeps the write scope from becoming a read scope.
    // The real-router test cancels the shutdown token so the watcher
    // spawned by `build_router` does not outlive the assertion.
    use std::{io::Write, path::Path, sync::MutexGuard};

    use axum::{
        body::{to_bytes, Body},
        http::{Request, StatusCode},
        routing::get,
        Router,
    };
    use jsonwebtoken::{encode, EncodingKey, Header};
    use serde::Serialize;
    use serde_json::{json, Value};
    use tower::ServiceExt;

    use super::*;
    use crate::api::http::{control_plane_route_auth_tests::EnvGuard, TEST_ENV_LOCK};

    const SECRET: &[u8] = b"test-hs256-secret-at-least-32-bytes-long";

    /// `_env` is declared first so it restores variables while `_lock` is
    /// still held. Struct fields drop in declaration order.
    struct TestEnv {
        _env: EnvGuard,
        _lock: MutexGuard<'static, ()>,
    }

    impl TestEnv {
        fn acquire(dir: &Path) -> Self {
            let lock = TEST_ENV_LOCK
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let env = EnvGuard::set(&[
                ("AGENTOS_AUTH_MODE", "hs256".into()),
                ("AGENTOS_AUTH_STRICT", "false".into()),
                (
                    "AGENTOS_JWT_SECRET",
                    "test-hs256-secret-at-least-32-bytes-long".into(),
                ),
                ("AGENTOS_DATA_DIR", dir.to_string_lossy().into_owned()),
            ]);
            Self {
                _env: env,
                _lock: lock,
            }
        }
    }

    fn router() -> Router {
        Router::new().route(
            "/api/v1/audit/client-events",
            get(list_client_events_handler).post(ingest_client_events_handler),
        )
    }

    fn exp() -> usize {
        (unix_now() + 3600) as usize
    }

    fn token(
        sub: &str,
        tenant: &str,
        project: Option<&str>,
        roles: &[&str],
        scope: Option<&str>,
        grant: Option<&str>,
    ) -> String {
        #[derive(Serialize)]
        struct Claims<'a> {
            sub: &'a str,
            tenant_id: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            project_id: Option<&'a str>,
            roles: Vec<&'a str>,
            exp: usize,
            #[serde(skip_serializing_if = "Option::is_none")]
            scope: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            gty: Option<&'a str>,
        }
        encode(
            &Header::default(),
            &Claims {
                sub,
                tenant_id: tenant,
                project_id: project,
                roles: roles.to_vec(),
                exp: exp(),
                scope,
                gty: grant,
            },
            &EncodingKey::from_secret(SECRET),
        )
        .unwrap()
    }

    fn service_token(tenant: &str, project: &str) -> String {
        token(
            "gateway",
            tenant,
            Some(project),
            &[],
            Some(WRITE_SCOPE),
            Some("client_credentials"),
        )
    }

    fn reader_token(tenant: &str, project: &str) -> String {
        token("reader", tenant, Some(project), &["DA"], None, None)
    }

    fn event(
        event_type: &str,
        account: &str,
        device: &str,
        session: &str,
        ts: i64,
        attrs: Value,
    ) -> Value {
        json!({
            "type": event_type,
            "account_id": account,
            "device_id": device,
            "session_id": session,
            "ts": ts,
            "attrs": attrs,
        })
    }

    async fn send(
        router: &Router,
        method: &str,
        uri: &str,
        bearer: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(bearer) = bearer {
            builder = builder.header("authorization", format!("Bearer {bearer}"));
        }
        let request_body = match body {
            Some(value) => Body::from(serde_json::to_vec(&value).unwrap()),
            None => Body::empty(),
        };
        let response = router
            .clone()
            .oneshot(builder.body(request_body).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap();
        let parsed = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, parsed)
    }

    fn accepted_ids(body: &Value) -> Vec<String> {
        body["results"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["status"] == "accepted")
            .map(|item| item["id"].as_str().unwrap().to_string())
            .collect()
    }

    #[tokio::test]
    async fn ingest_is_queryable_by_account_time_object_device_and_session() {
        let dir = tempfile::tempdir().unwrap();
        let _env = TestEnv::acquire(dir.path());
        let app = router();
        let now = unix_now();
        let writer = service_token("tenant-a", "project-a");
        let batch = json!([
            event(
                "login",
                "account-1",
                "device-1",
                "session-1",
                now - 120,
                json!({})
            ),
            event(
                "upload",
                "account-2",
                "device-2",
                "session-2",
                now - 40,
                json!({"task_id": "task-9", "file_id": "file-9", "version": 3}),
            ),
        ]);
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/audit/client-events",
            Some(&writer),
            Some(batch),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(accepted_ids(&body).len(), 2);

        let reader = reader_token("tenant-a", "project-a");
        let cases = [
            ("account_id=account-2", "account-2"),
            ("subject=account-1", "account-1"),
            (&format!("from={}&to={}", now - 80, now), "account-2"),
            ("task_id=task-9", "account-2"),
            ("file_id=file-9", "account-2"),
            ("version=3", "account-2"),
            ("device_id=device-1", "account-1"),
            ("session_id=session-2", "account-2"),
            ("type=login", "account-1"),
        ];
        for (query, account) in cases {
            let (status, found) = send(
                &app,
                "GET",
                &format!("/api/v1/audit/client-events?{query}"),
                Some(&reader),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{query}");
            assert_eq!(found["count"], 1, "{query} -> {found}");
            assert_eq!(found["records"][0]["account_id"], account, "{query}");
        }

        // Another tenant's DA sees an empty page, not the rows above.
        let other = reader_token("tenant-b", "project-a");
        let (status, found) = send(
            &app,
            "GET",
            "/api/v1/audit/client-events",
            Some(&other),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(found["count"], 0);
        assert!(!found.to_string().contains("account-1"));
    }

    #[tokio::test]
    async fn missing_scope_anonymous_and_interactive_grant_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let _env = TestEnv::acquire(dir.path());
        let app = router();
        let item = event(
            "login",
            "account-1",
            "device-1",
            "session-1",
            unix_now(),
            json!({}),
        );

        let (status, _) = send(
            &app,
            "POST",
            "/api/v1/audit/client-events",
            None,
            Some(json!([item.clone()])),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        // Invalid JSON must not surface a parser error to an anonymous caller.
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/audit/client-events",
            None,
            Some(json!({"not": "an array"})),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(!body.to_string().contains("missing field"));

        let no_scope = token(
            "gateway",
            "tenant-a",
            Some("project-a"),
            &[],
            None,
            Some("client_credentials"),
        );
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/audit/client-events",
            Some(&no_scope),
            Some(json!([item.clone()])),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["error"], ERR_MISSING_SCOPE);
        assert_eq!(body["required_scope"], WRITE_SCOPE);

        let interactive = token(
            "user",
            "tenant-a",
            Some("project-a"),
            &[],
            Some(WRITE_SCOPE),
            Some("authorization_code"),
        );
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/audit/client-events",
            Some(&interactive),
            Some(json!([item.clone()])),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["error"], ERR_SERVICE_IDENTITY);

        // A legacy token with no project must not land in the shared default project.
        let defaulted = token(
            "gateway",
            "tenant-a",
            None,
            &[],
            Some(WRITE_SCOPE),
            Some("client_credentials"),
        );
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/audit/client-events",
            Some(&defaulted),
            Some(json!([item])),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["error"], "control_plane_claims_incomplete");
        assert_eq!(body["missing_field"], "project_id");

        // The write scope does not grant the DA read.
        let writer = service_token("tenant-a", "project-a");
        let (status, _) = send(
            &app,
            "GET",
            "/api/v1/audit/client-events",
            Some(&writer),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(!events_path().exists());
    }

    #[tokio::test]
    async fn cross_tenant_sensitive_keys_and_oversized_batches_do_not_store() {
        let dir = tempfile::tempdir().unwrap();
        let _env = TestEnv::acquire(dir.path());
        let app = router();
        let now = unix_now();
        let writer = service_token("tenant-a", "project-a");
        let mut foreign = event(
            "login",
            "account-1",
            "device-1",
            "session-1",
            now,
            json!({}),
        );
        foreign["tenant_id"] = json!("tenant-b");
        let mut other_project = event(
            "logout",
            "account-1",
            "device-1",
            "session-1",
            now,
            json!({}),
        );
        other_project["attrs"] = json!({"project_id": "project-b"});
        let sensitive = event(
            "login",
            "account-1",
            "device-1",
            "session-1",
            now,
            json!({"profile": {"api_key": "rejected-secret-value"}}),
        );
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/audit/client-events",
            Some(&writer),
            Some(json!([foreign, other_project, sensitive])),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["results"][0]["error"], ERR_CROSS_TENANT);
        assert_eq!(body["results"][1]["error"], ERR_CROSS_TENANT);
        assert_eq!(body["results"][2]["error"], ERR_SENSITIVE_ATTR);
        assert_eq!(body["results"][2]["field"], "api_key");
        let encoded = body.to_string();
        assert!(!encoded.contains("rejected-secret-value"));
        assert!(!events_path().exists());

        let mut huge = Vec::new();
        for index in 0..=MAX_BATCH {
            huge.push(event(
                "login",
                &format!("account-{index}"),
                "device-1",
                "session-1",
                now,
                json!({}),
            ));
        }
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/audit/client-events",
            Some(&writer),
            Some(Value::Array(huge)),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], ERR_BATCH_TOO_LARGE);
        assert!(!events_path().exists());
    }

    #[tokio::test]
    async fn unknown_type_is_per_item_and_siblings_still_store() {
        let dir = tempfile::tempdir().unwrap();
        let _env = TestEnv::acquire(dir.path());
        let app = router();
        let now = unix_now();
        let writer = service_token("tenant-a", "project-a");
        // Access-layer shape: `subject`, not `account_id`, and the version
        // type the stub sends. `client_version_published` is not that type.
        let mut published = event(
            "app_version_released",
            "account-1",
            "device-1",
            "session-1",
            now,
            json!({"version": "1.2.3"}),
        );
        published.as_object_mut().unwrap().remove("account_id");
        published["subject"] = json!("account-1");
        let batch = json!([
            event(
                "login",
                "account-1",
                "device-1",
                "session-1",
                now,
                json!({})
            ),
            event(
                "client_version_published",
                "account-1",
                "device-1",
                "session-1",
                now,
                json!({})
            ),
            published,
        ]);
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/audit/client-events",
            Some(&writer),
            Some(batch),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["results"][0]["status"], "accepted");
        assert_eq!(body["results"][1]["status"], "rejected");
        assert_eq!(body["results"][1]["error"], ERR_UNKNOWN_TYPE);
        assert_eq!(body["results"][2]["status"], "accepted");

        let reader = reader_token("tenant-a", "project-a");
        let (status, found) = send(
            &app,
            "GET",
            "/api/v1/audit/client-events?version=1.2.3",
            Some(&reader),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(found["count"], 1);
        assert_eq!(found["records"][0]["type"], "app_version_released");
        assert_eq!(found["records"][0]["account_id"], "account-1");
        // The API audit log is a different file and stays untouched.
        // `tests` is nested in this module, so the sibling module is reached
        // through the crate path rather than `super::api_gov`.
        assert!(!crate::api::http::api_gov::api_audit_path().exists());
    }

    #[tokio::test]
    async fn timestamp_window_attr_size_and_loose_reads() {
        let dir = tempfile::tempdir().unwrap();
        let _env = TestEnv::acquire(dir.path());
        let app = router();
        let writer = service_token("tenant-a", "project-a");
        let stale = event("login", "account-1", "device-1", "session-1", 1, json!({}));
        let fat = event(
            "upload",
            "account-1",
            "device-1",
            "session-1",
            unix_now(),
            json!({"blob": "x".repeat(MAX_ATTRS_BYTES)}),
        );
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/audit/client-events",
            Some(&writer),
            Some(json!([stale, fat])),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["results"][0]["error"], ERR_TS_OUT_OF_WINDOW);
        assert_eq!(body["results"][1]["error"], ERR_ATTRS_TOO_LARGE);

        // Millisecond timestamps inside the window are stored as seconds.
        let millis = unix_now() * 1000;
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/audit/client-events",
            Some(&writer),
            Some(json!([event(
                "hitl_approve",
                "account-9",
                "device-9",
                "session-9",
                millis,
                json!({})
            )])),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["results"][0]["status"], "accepted");

        // A broken line and a foreign object must not hide the real row.
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(events_path())
            .unwrap();
        // One unreadable line and one JSON object that is not a client event.
        writeln!(file, "not-json").unwrap();
        writeln!(file, "{}", r#"{"client_id":"legacy-only"}"#).unwrap();
        let reader = reader_token("tenant-a", "project-a");
        let (status, found) = send(
            &app,
            "GET",
            "/api/v1/audit/client-events?account_id=account-9",
            Some(&reader),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(found["count"], 1);
        assert_eq!(found["records"][0]["type"], "hitl_approve");
        let stored_ts = found["records"][0]["ts"].as_i64().unwrap();
        assert!(stored_ts < TS_MILLIS_THRESHOLD);
    }

    #[tokio::test]
    async fn real_router_accepts_subject_alias_and_keeps_token_scope() {
        let dir = tempfile::tempdir().unwrap();
        let _env = TestEnv::acquire(dir.path());
        let state = crate::api::http::control_plane_route_auth_tests::test_state(dir.path());
        let shutdown = state.shutdown.clone();
        let app = crate::api::http::build_router(
            state.core.clone(),
            state.gateway.clone(),
            state.kg_store.clone(),
            json!({}),
            state.agents_info.clone(),
            state.vector_store.clone(),
            None,
            None,
            crate::config::OnlineCorpusWatcherSettings::default(),
            shutdown.clone(),
        );
        let writer = service_token("tenant-a", "project-a");
        let mut item = event(
            "session_revoked",
            "ignored",
            "device-1",
            "session-1",
            unix_now(),
            json!({}),
        );
        item.as_object_mut().unwrap().remove("account_id");
        item["subject"] = json!("account-subject");
        // A matching tenant copy is ignored as a source; the token wins.
        item["tenant_id"] = json!("tenant-a");
        let (status, body) = send(
            &app,
            "POST",
            "/api/v1/audit/client-events",
            Some(&writer),
            Some(json!([item])),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["results"][0]["status"], "accepted");

        let reader = reader_token("tenant-a", "project-a");
        let (status, found) = send(
            &app,
            "GET",
            "/api/v1/audit/client-events?subject=account-subject",
            Some(&reader),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(found["count"], 1);
        assert_eq!(found["records"][0]["tenant_id"], "tenant-a");
        assert_eq!(found["records"][0]["project_id"], "project-a");
        assert_eq!(found["records"][0]["service_id"], "gateway");
        shutdown.cancel();
    }
}
