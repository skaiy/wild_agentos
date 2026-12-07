//! `POST /api/v1/tasks/{task_id}/cancel`
//!
//! Generic task cancellation. Scope comes only from verified
//! [`IsolationClaims`](crate::isolation::IsolationClaims). The body may carry
//! an optional `reason`; `tenant_id` and `project_id` in the body or the
//! query string are ignored so a caller cannot retarget the write.
//!
//! A live task becomes `cancelled` and read-only, the same closed shape
//! completion already uses, so later node writes and re-runs fail closed.
//! A task that is already terminal keeps its stored status and still
//! answers HTTP 200. The terminal write shares a lock with completion so
//! the two cannot persist different final statuses.
//!
//! Audit records are appended through the existing API-audit log
//! (`action = "task.cancel"`). The append helper is unchanged so a
//! neighbouring client-event audit change can land beside this call.
//!
//! HTTP contract, matching the task routes that already exist:
//!
//! * `200 {"task_id","status"}` when the write is applied or the stored
//!   status was already terminal. `status` is copied, not rewritten to
//!   `cancelled`, so a completed task stays `completed`.
//! * `400 invalid_json` for a non-object body or a body over 4096 bytes.
//! * `400 invalid_reason` when `reason` is present and is not a string.
//! * `400 reason_too_long` with `max_chars: 512` when the trimmed reason
//!   exceeds 512 Unicode scalar values.
//! * `401` when the caller has no verified isolation claims. This is decided
//!   before the body is parsed.
//! * `404 {"error":"task not found"}` for a missing task and for a task
//!   outside the caller's tenant and project. The bytes are the same, so
//!   the route is not an existence oracle.
//! * `500 {"error":"failed to cancel task"}` with no store detail.
//!
//! Stream contract: one SSE event named `task.cancelled` whose `data` is
//! `{"task_id","reason","ts"}`. Omitted reason is JSON null. The bus type is
//! `TASK_CANCELLED` and the source is `kernel:task-cancel`. Caller-posted
//! events cannot use that source (`external:http:…`), so a stream will not
//! treat a client event as cancellation.
//!
//! Audit contract: one JSON line per call, including the idempotent call.
//! Fields are `ts`, `action` (`task.cancel`), `sub`, `tenant_id`,
//! `project_id`, `task_id`, `reason`, and `result` (`cancelled` or
//! `already_<status>`). Query parameters are not added; a later client-event
//! audit route can filter this log without this module changing shape.

use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    response::{sse::Event as SseEvent, IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};

use super::core_ops::task_is_in_scope;
use super::iam::UserIdentity;
use super::AppState;
use crate::core::event_bus::{Event as BusEvent, TASK_CANCELLED_EVENT, TASK_CANCEL_SOURCE};

/// Longest accepted `reason`, counted in Unicode scalar values.
pub(crate) const CANCEL_REASON_MAX_CHARS: usize = 512;

/// Bodies larger than this are rejected before JSON parsing.
const CANCEL_BODY_MAX_BYTES: usize = 4096;

/// Audit action name stored on each cancel attempt.
const AUDIT_ACTION: &str = "task.cancel";

/// JSON error used for both a missing task and a task outside the caller's
/// tenant and project. The bytes match `GET /api/v1/tasks/{task_iri}`.
fn not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({"error": "task not found"})),
    )
        .into_response()
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({"error": "verified isolation claims are required"})),
    )
        .into_response()
}

fn bad_request(error: &'static str) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({"error": error}))).into_response()
}

fn reason_too_long() -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({
            "error": "reason_too_long",
            "max_chars": CANCEL_REASON_MAX_CHARS,
        })),
    )
        .into_response()
}

/// Read the optional reason. Isolation fields are not consulted.
///
/// Empty and whitespace-only bodies mean "no reason". A JSON object may
/// contain extra keys; only `reason` is read. `null` and `""` are omitted.
///
/// The error is an HTTP response. Clippy's size lint is the same one the
/// other task routes allow: the response is returned immediately.
#[allow(clippy::result_large_err)]
fn parse_reason(body: &[u8]) -> Result<Option<String>, Response> {
    if body.iter().all(|byte| byte.is_ascii_whitespace()) {
        return Ok(None);
    }
    if body.len() > CANCEL_BODY_MAX_BYTES {
        return Err(bad_request("invalid_json"));
    }
    let value: Value = match serde_json::from_slice(body) {
        Ok(value) => value,
        Err(_) => return Err(bad_request("invalid_json")),
    };
    let Some(object) = value.as_object() else {
        return Err(bad_request("invalid_json"));
    };
    match object.get("reason") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => bounded_reason(text),
        Some(_) => Err(bad_request("invalid_reason")),
    }
}

/// Trim `text` and enforce [`CANCEL_REASON_MAX_CHARS`].
#[allow(clippy::result_large_err)]
fn bounded_reason(text: &str) -> Result<Option<String>, Response> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > CANCEL_REASON_MAX_CHARS {
        return Err(reason_too_long());
    }
    Ok(Some(trimmed.to_string()))
}

/// `result` stored on an idempotent cancel of an already terminal task.
///
/// The status is copied into the audit line so operators can see which
/// terminal state was preserved. Characters outside `[A-Za-z0-9_]` are
/// dropped so the token cannot break a later line-oriented reader.
fn already_result(status: &str) -> String {
    let token: String = status
        .chars()
        .filter(|character| character.is_ascii_alphanumeric() || *character == '_')
        .take(32)
        .collect();
    if token.is_empty() {
        "already_terminal".to_string()
    } else {
        format!("already_{token}")
    }
}

/// Append one `task.cancel` audit record. Failures are logged and do not
/// change the HTTP result: the task transition has already been decided.
fn write_cancel_audit(
    sub: &str,
    tenant_id: &str,
    project_id: &str,
    task_id: &str,
    reason: Option<&str>,
    result: &str,
) {
    let entry = json!({
        "ts": chrono::Utc::now().to_rfc3339(),
        "action": AUDIT_ACTION,
        "sub": sub,
        "tenant_id": tenant_id,
        "project_id": project_id,
        "task_id": task_id,
        "reason": reason,
        "result": result,
    });
    super::api_gov::append_audit(&entry);
}

/// JSON object carried by the termination event.
fn cancel_payload(task_id: &str, reason: Option<&str>, ts: &str) -> String {
    json!({
        "task_id": task_id,
        "reason": reason,
        "ts": ts,
    })
    .to_string()
}

/// SSE `task.cancelled` frame. `reason` is JSON null when the caller omitted it.
pub(crate) fn sse_task_cancelled(payload: &str) -> SseEvent {
    let parsed: Value = serde_json::from_str(payload).unwrap_or_else(|_| json!({}));
    let data = json!({
        "task_id": parsed.get("task_id").cloned().unwrap_or(Value::Null),
        "reason": parsed.get("reason").cloned().unwrap_or(Value::Null),
        "ts": parsed.get("ts").cloned().unwrap_or_else(|| json!(chrono::Utc::now().to_rfc3339())),
    });
    SseEvent::default()
        .event("task.cancelled")
        .data(data.to_string())
}

/// Map a bus event to the termination frame when it is the kernel cancel
/// for `task_id`. Other tasks and caller-posted events return `None`.
pub(crate) fn sse_if_cancel_for(event: &BusEvent, task_id: &str) -> Option<SseEvent> {
    if event.event_type != TASK_CANCELLED_EVENT || event.source_agent_iri != TASK_CANCEL_SOURCE {
        return None;
    }
    if event.task_iri != task_id {
        return None;
    }
    Some(sse_task_cancelled(&event.payload))
}

/// Subscription a public chat stream uses to notice cancellation.
///
/// `task_id` selects the task. It is not an isolation claim. The API key
/// that authenticates the public chat route carries a tenant and no project,
/// so the watch is attached only when the task document's `tenant_id`
/// equals that tenant. A foreign or missing task is not watched and is not
/// reported, which avoids an existence oracle on this route. The cancel
/// endpoint itself still requires both tenant and project from the JWT.
#[derive(Clone)]
pub(crate) struct TaskCancelWatch {
    events: Arc<crate::core::event_bus::EventBus>,
    task_id: String,
}

impl TaskCancelWatch {
    pub(crate) fn task_id(&self) -> &str {
        &self.task_id
    }

    pub(crate) fn events(&self) -> &Arc<crate::core::event_bus::EventBus> {
        &self.events
    }

    /// Frame for a cancel that was published before this stream subscribed.
    pub(crate) fn cached_sse(&self) -> Option<SseEvent> {
        self.events
            .cancel_payload(&self.task_id)
            .map(|payload| sse_task_cancelled(&payload))
    }
}

/// Build a watch when `task_id` names a task in `tenant_id`.
pub(crate) fn chat_watch_for_tenant(
    state: &AppState,
    tenant_id: &str,
    task_id: Option<&str>,
) -> Option<TaskCancelWatch> {
    let task_id = task_id.map(str::trim).filter(|value| !value.is_empty())?;
    let node = state.core.blackboard.read_node(task_id).ok().flatten()?;
    let doc: Value = serde_json::from_str(&node.json_ld).ok()?;
    let same_tenant = doc.get("tenant_id").and_then(Value::as_str) == Some(tenant_id);
    if !same_tenant || !is_task_type(&doc) {
        return None;
    }
    Some(TaskCancelWatch {
        events: state.core.events.clone(),
        task_id: task_id.to_string(),
    })
}

fn is_task_type(doc: &Value) -> bool {
    match doc.get("@type") {
        Some(Value::String(kind)) => kind == "Task",
        Some(Value::Array(kinds)) => kinds.iter().any(|kind| kind.as_str() == Some("Task")),
        _ => false,
    }
}

/// `POST /api/v1/tasks/{task_id}/cancel`
///
/// `task_id` is the task IRI already returned as `id` / `task_iri`. The path
/// segment is percent-encoded the same way as the other task routes.
///
/// Order inside the handler is fixed:
///
/// 1. Claims, or 401. The body is not consulted for identity.
/// 2. Body parse, or 400. Extra keys, including a posted tenant, are ignored.
/// 3. Read the task and reject anything outside the claims with 404.
/// 4. Terminal write under the same lock completion uses.
/// 5. If this call won, stop the run and publish `TASK_CANCELLED`.
/// 6. Append the audit line either way. An audit I/O error does not change
///    the HTTP status, because the task transition has already committed.
pub(crate) async fn cancel_task_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    Path(task_id): Path<String>,
    body: Bytes,
) -> Response {
    // Authenticate before reading the body so a missing token never depends
    // on how the payload parses, and so a 401 cannot be turned into a 400
    // by a malformed body.
    let Some(claims) = identity.isolation_claims() else {
        return unauthorized();
    };
    let reason = match parse_reason(&body) {
        Ok(reason) => reason,
        Err(response) => return response,
    };
    // Scope is decided here, before the terminal lock. The write below
    // re-reads the document under that lock so a completion that lands in
    // between cannot be overwritten. Body and query never supply the scope.
    match state.core.blackboard.read_node(&task_id) {
        Ok(Some(node)) if task_is_in_scope(&node.json_ld, claims) => {}
        Ok(_) => return not_found(),
        Err(error) => {
            tracing::warn!(task_id = %task_id, "failed to read task before cancel: {error}");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "failed to cancel task"})),
            )
                .into_response();
        }
    };
    let outcome = match state.core.blackboard.cancel_task_record(
        &task_id,
        reason.as_deref(),
        identity.user_id.as_str(),
    ) {
        Ok(outcome) => outcome,
        Err(crate::CoreError::TaskNotFound { .. }) => return not_found(),
        Err(error) => {
            tracing::warn!(task_id = %task_id, "cancel transition failed: {error}");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "failed to cancel task"})),
            )
                .into_response();
        }
    };

    // Only the transition that won the lock signals the run. A repeat cancel
    // of a finished task must not emit a second termination event.
    let result_label = if outcome.applied {
        stop_and_publish(&state, &task_id, reason.as_deref()).await;
        "cancelled".to_string()
    } else {
        already_result(&outcome.status)
    };
    write_cancel_audit(
        identity.user_id.as_str(),
        claims.tenant_id(),
        claims.project_id(),
        &task_id,
        reason.as_deref(),
        &result_label,
    );
    (
        StatusCode::OK,
        Json(json!({
            "task_id": task_id,
            "status": outcome.status,
        })),
    )
        .into_response()
}

/// Mark the bus stopped, then publish the one termination event.
///
/// Order matters: checkpoints observe `is_stopped` before the SSE frame is
/// built, and `TASK_CANCELLED` is the only event type still forwarded.
///
/// `request_stop` also cancels the token registered by the stream handler
/// or the invocation runner. Publishing first would let a checkpoint emit
/// a progress event that the stop gate has not started dropping yet.
async fn stop_and_publish(state: &AppState, task_id: &str, reason: Option<&str>) {
    state.core.events.request_stop(task_id);
    let ts = chrono::Utc::now().to_rfc3339();
    let payload = cancel_payload(task_id, reason, &ts);
    state
        .core
        .events
        .emit(task_id, TASK_CANCELLED_EVENT, TASK_CANCEL_SOURCE, &payload)
        .await;
}
