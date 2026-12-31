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
//! * `413` when the route body limit rejects more than 4096 bytes, before
//!   this handler runs. The bytes are the framework's payload-too-large
//!   response, not `{"error":"invalid_json"}`.
//! * `400 invalid_json` when the body is not one JSON object: a leading
//!   BOM, trailing junk, a bad escape, a lone surrogate, or a value nested
//!   deeper than 8 arrays or objects. A buffer that still reaches the
//!   parser above 4096 bytes is the same error, and that check runs before
//!   whitespace is treated as an empty body.
//! * `400 invalid_reason` when `reason` is a complete JSON value other than
//!   a string or `null` (boolean, number, array, or object) inside the
//!   depth cap. A `reason` value that is not valid JSON, or that is nested
//!   past 8 levels, is `invalid_json` rather than `invalid_reason`.
//! * `400 reason_too_long` with `max_chars: 512` when the trimmed reason
//!   exceeds 512 Unicode scalar values.
//! * `401` when the caller has no verified isolation claims. This is decided
//!   before the body is parsed.
//! * `404 {"error":"task not found"}` for a missing task, a task outside
//!   the caller's tenant and project, and a task the caller may not cancel.
//!   Cancel is limited to the task's stored `user_id` (the JWT subject that
//!   created it) or a caller who passes the existing control-plane DA check.
//!   The 404 bytes match, including for an already terminal task, so the
//!   route is not an existence oracle. Those calls do not write an audit line.
//! * `500 {"error":"failed to cancel task"}` with no store detail.
//!
//! Stream contract: one SSE event named `task.cancelled` whose `data` is
//! `{"task_id","reason","ts"}`. Omitted reason is JSON null. The bus type is
//! `TASK_CANCELLED` and the source is `kernel:task-cancel`. Caller-posted
//! events cannot use that source (`external:http:…`), so a stream will not
//! treat a client event as cancellation.
//!
//! Audit contract: one JSON line per allowed call, including the idempotent
//! call from a caller who may cancel. A 404 does not append a line.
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

/// Bodies larger than this are refused by the route's `DefaultBodyLimit`
/// (`413`) and, if a buffer still reaches the parser, by [`parse_reason`].
pub(crate) const CANCEL_BODY_MAX_BYTES: usize = 4096;

/// Deepest array or object accepted inside one JSON value.
///
/// The 4096-byte limit already bounds how much text can arrive. This cap is
/// defense in depth: a nested value past it is `invalid_json`, so the scan
/// does not walk an arbitrarily deep tree. It does not claim that a body of
/// this size would exhaust a general-purpose parser.
const CANCEL_JSON_MAX_DEPTH: usize = 8;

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
/// Duplicate `reason` keys keep the last value, matching ordinary JSON
/// object parsers.
///
/// The body is scanned directly. `serde_json::from_slice` is a CodeQL
/// deserialization sink (`rust/unsafe-deserialization`) even after a length
/// check, so this path never calls it. The scan still enforces the byte
/// cap and [`CANCEL_JSON_MAX_DEPTH`].
///
/// The error is an HTTP response. Clippy's size lint is the same one the
/// other task routes allow: the response is returned immediately.
#[allow(clippy::result_large_err)]
fn parse_reason(body: &[u8]) -> Result<Option<String>, Response> {
    // Size before the whitespace shortcut, so a large blank body is not
    // accepted as "no reason".
    if body.len() > CANCEL_BODY_MAX_BYTES {
        return Err(bad_request("invalid_json"));
    }
    if body.iter().all(|byte| byte.is_ascii_whitespace()) {
        return Ok(None);
    }
    let text = std::str::from_utf8(body).map_err(|_| bad_request("invalid_json"))?;
    // RFC 8259 does not treat a leading BOM as whitespace. Reject it here
    // so a later skip cannot hide it in front of `{`.
    if text.starts_with('\u{feff}') {
        return Err(bad_request("invalid_json"));
    }
    let mut cursor = JsonCursor::new(text);
    cursor.parse_cancel_object()
}

/// What the last `reason` key held.
enum ReasonToken {
    /// The key was absent, JSON `null`, or a blank string.
    Absent,
    /// A JSON string, not yet trimmed or length-checked.
    Text(String),
    /// Present, but not a string and not `null`.
    BadType,
}

/// Byte-capped scanner for one cancel object.
///
/// Strings are decoded, including `\u` escapes, so a quote inside `reason`
/// cannot close the string early. Ignored keys are skipped with an explicit
/// depth counter instead of recursive descent.
struct JsonCursor<'a> {
    text: &'a str,
    index: usize,
}

impl<'a> JsonCursor<'a> {
    fn new(text: &'a str) -> Self {
        Self { text, index: 0 }
    }

    fn done(&self) -> bool {
        self.index >= self.text.len()
    }

    fn peek(&self) -> Option<char> {
        self.text[self.index..].chars().next()
    }

    fn bump(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.index += ch.len_utf8();
        Some(ch)
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(' ' | '\n' | '\r' | '\t')) {
            self.bump();
        }
    }

    fn eat(&mut self, expected: char) -> bool {
        if self.peek() == Some(expected) {
            self.bump();
            true
        } else {
            false
        }
    }

    /// Parse `{...}` and return the trimmed reason, if any.
    #[allow(clippy::result_large_err)]
    fn parse_cancel_object(&mut self) -> Result<Option<String>, Response> {
        self.skip_ws();
        if !self.eat('{') {
            return Err(bad_request("invalid_json"));
        }
        self.skip_ws();
        let mut token = ReasonToken::Absent;
        if !self.eat('}') {
            loop {
                self.skip_ws();
                let key = self
                    .parse_string()
                    .map_err(|_| bad_request("invalid_json"))?;
                self.skip_ws();
                if !self.eat(':') {
                    return Err(bad_request("invalid_json"));
                }
                if key == "reason" {
                    token = self.parse_reason_value()?;
                } else if self.skip_value().is_err() {
                    return Err(bad_request("invalid_json"));
                }
                self.skip_ws();
                if self.eat('}') {
                    break;
                }
                if !self.eat(',') {
                    return Err(bad_request("invalid_json"));
                }
            }
        }
        self.skip_ws();
        if !self.done() {
            return Err(bad_request("invalid_json"));
        }
        match token {
            ReasonToken::Absent => Ok(None),
            ReasonToken::Text(text) => bounded_reason(&text),
            ReasonToken::BadType => Err(bad_request("invalid_reason")),
        }
    }

    /// Read one `reason` value. A truncated token is `invalid_json`.
    #[allow(clippy::result_large_err)]
    fn parse_reason_value(&mut self) -> Result<ReasonToken, Response> {
        self.skip_ws();
        match self.peek() {
            Some('"') => self
                .parse_string()
                .map(ReasonToken::Text)
                .map_err(|_| bad_request("invalid_json")),
            Some('n') => {
                self.expect_literal("null")
                    .map_err(|_| bad_request("invalid_json"))?;
                Ok(ReasonToken::Absent)
            }
            Some(_) => match self.skip_value() {
                Ok(()) => Ok(ReasonToken::BadType),
                Err(()) => Err(bad_request("invalid_json")),
            },
            None => Err(bad_request("invalid_json")),
        }
    }

    /// Decode one JSON string.
    ///
    /// The scan is byte-oriented only at the cursor index; characters are
    /// read as Unicode scalars so a multi-byte reason is not split. An
    /// unescaped U+0000–U+001F is rejected, matching RFC 8259. U+007F–U+009F
    /// are allowed. Escapes are decoded before the 512-scalar limit, so
    /// `\u` sequences count as one character after decoding.
    fn parse_string(&mut self) -> Result<String, ()> {
        if !self.eat('"') {
            return Err(());
        }
        let mut out = String::new();
        loop {
            match self.bump() {
                Some('"') => return Ok(out),
                Some('\\') => out.push(self.parse_escape()?),
                // RFC 8259 forbids only U+0000–U+001F inside a string when
                // they are not escaped. U+007F and the C1 controls stay.
                Some(ch) if ch <= '\u{001F}' => return Err(()),
                Some(ch) => out.push(ch),
                None => return Err(()),
            }
        }
    }

    /// Decode one JSON escape into one scalar.
    ///
    /// The short escapes match RFC 8259. `\u` continues in
    /// [`Self::parse_unicode_escape`], which joins a surrogate pair into one
    /// character before the reason-length check. An unknown escape is a
    /// JSON error, not a literal backslash plus the next character.
    fn parse_escape(&mut self) -> Result<char, ()> {
        match self.bump() {
            Some('"') => Ok('"'),
            Some('\\') => Ok('\\'),
            Some('/') => Ok('/'),
            Some('b') => Ok('\u{0008}'),
            Some('f') => Ok('\u{000c}'),
            Some('n') => Ok('\n'),
            Some('r') => Ok('\r'),
            Some('t') => Ok('\t'),
            Some('u') => self.parse_unicode_escape(),
            _ => Err(()),
        }
    }

    /// Decode `\uXXXX`, including a surrogate pair, into one scalar.
    fn parse_unicode_escape(&mut self) -> Result<char, ()> {
        let unit = self.read_hex4()?;
        if (0xD800..=0xDBFF).contains(&unit) {
            if self.bump() != Some('\\') || self.bump() != Some('u') {
                return Err(());
            }
            let low = self.read_hex4()?;
            if !(0xDC00..=0xDFFF).contains(&low) {
                return Err(());
            }
            let scalar = 0x10000 + (((unit - 0xD800) << 10) | (low - 0xDC00));
            return char::from_u32(scalar).ok_or(());
        }
        if (0xDC00..=0xDFFF).contains(&unit) {
            return Err(());
        }
        char::from_u32(unit).ok_or(())
    }

    fn read_hex4(&mut self) -> Result<u32, ()> {
        let mut value = 0u32;
        for _ in 0..4 {
            let digit = self.bump().ok_or(())?.to_digit(16).ok_or(())?;
            value = (value << 4) | digit;
        }
        Ok(value)
    }

    fn expect_literal(&mut self, literal: &str) -> Result<(), ()> {
        for expected in literal.chars() {
            if self.bump() != Some(expected) {
                return Err(());
            }
        }
        Ok(())
    }

    /// Skip one JSON value that is not kept as the reason string.
    ///
    /// The first array or object in that value is depth 1. Strings, numbers,
    /// and the three literals are checked with the same rules as `reason`.
    fn skip_value(&mut self) -> Result<(), ()> {
        self.skip_value_at(1)
    }

    /// Skip a value whose enclosing container, if this value is itself a
    /// container, sits at `depth`.
    fn skip_value_at(&mut self, depth: usize) -> Result<(), ()> {
        self.skip_ws();
        match self.peek() {
            Some('"') => {
                self.parse_string()?;
                Ok(())
            }
            Some('n') => self.expect_literal("null"),
            Some('t') => self.expect_literal("true"),
            Some('f') => self.expect_literal("false"),
            Some('-') | Some('0'..='9') => self.skip_number(),
            Some('{') => self.skip_object(depth),
            Some('[') => self.skip_array(depth),
            _ => Err(()),
        }
    }

    /// Skip a JSON number without converting it.
    ///
    /// Ignored keys and a non-string `reason` both land here. The shape is
    /// checked so `01` and a trailing exponent with no digits are
    /// `invalid_json` rather than a silently accepted token. The numeric
    /// value itself is never used: a number in `reason` is a type error
    /// after this scan succeeds.
    fn skip_number(&mut self) -> Result<(), ()> {
        if self.peek() == Some('-') {
            self.bump();
        }
        // JSON numbers cannot have a leading zero, except for `0` itself.
        match self.bump() {
            Some('0') => {}
            Some('1'..='9') => {
                while matches!(self.peek(), Some('0'..='9')) {
                    self.bump();
                }
            }
            _ => return Err(()),
        }
        if self.eat('.') && !self.take_digits() {
            return Err(());
        }
        if matches!(self.peek(), Some('e' | 'E')) {
            self.bump();
            if matches!(self.peek(), Some('+' | '-')) {
                self.bump();
            }
            if !self.take_digits() {
                return Err(());
            }
        }
        Ok(())
    }

    fn take_digits(&mut self) -> bool {
        let mut saw = false;
        while matches!(self.peek(), Some('0'..='9')) {
            self.bump();
            saw = true;
        }
        saw
    }

    /// Skip one object. Keys are decoded strings, so an escape in a key is
    /// either a real character or `invalid_json`. Members must be values.
    fn skip_object(&mut self, depth: usize) -> Result<(), ()> {
        if depth > CANCEL_JSON_MAX_DEPTH {
            return Err(());
        }
        if !self.eat('{') {
            return Err(());
        }
        self.skip_ws();
        if self.eat('}') {
            return Ok(());
        }
        loop {
            self.skip_ws();
            self.parse_string()?;
            self.skip_ws();
            if !self.eat(':') {
                return Err(());
            }
            // A member value sits one level under this object.
            self.skip_value_at(depth + 1)?;
            self.skip_ws();
            if self.eat('}') {
                return Ok(());
            }
            if !self.eat(',') {
                return Err(());
            }
        }
    }

    /// Skip one array. Every element is a value, and a trailing comma is
    /// not a value, so it is rejected.
    fn skip_array(&mut self, depth: usize) -> Result<(), ()> {
        if depth > CANCEL_JSON_MAX_DEPTH {
            return Err(());
        }
        if !self.eat('[') {
            return Err(());
        }
        self.skip_ws();
        if self.eat(']') {
            return Ok(());
        }
        loop {
            self.skip_value_at(depth + 1)?;
            self.skip_ws();
            if self.eat(']') {
                return Ok(());
            }
            if !self.eat(',') {
                return Err(());
            }
        }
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

/// Append one `task.cancel` audit record. A failed write is returned so the
/// caller can refuse to report success.
fn write_cancel_audit(
    sub: &str,
    tenant_id: &str,
    project_id: &str,
    task_id: &str,
    reason: Option<&str>,
    result: &str,
) -> Result<(), String> {
    let entry = json!({
        "ts": jiff::Timestamp::now().strftime("%Y-%m-%dT%H:%M:%S%.f%:z").to_string(),
        "action": AUDIT_ACTION,
        "sub": sub,
        "tenant_id": tenant_id,
        "project_id": project_id,
        "task_id": task_id,
        "reason": reason,
        "result": result,
    });
    super::api_gov::append_audit(&entry)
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

/// SSE `task.cancelled` frame.
///
/// `payload` is the object already built by [`cancel_payload`]: `task_id`,
/// `reason` (JSON null when omitted), and `ts`. It is copied through as the
/// event data. Parsing it again would deserialize a string that contains the
/// caller-supplied reason.
pub(crate) fn sse_task_cancelled(payload: &str) -> SseEvent {
    SseEvent::default().event("task.cancelled").data(payload)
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

/// Whether this caller may cancel the task document.
///
/// The owner is the stored `user_id`, which task creation sets from the
/// verified subject. A missing or empty `user_id` is not treated as "anyone
/// in the project". The other allowed caller is the existing control-plane
/// DA check used for task control events: the `DA` role and an explicitly
/// verified tenant and project. Everyone else is refused with the same 404
/// as a missing task, and the caller must not write an audit line.
fn caller_may_cancel(task_json: &str, identity: &UserIdentity, actor_id: &str) -> bool {
    let Ok(task) = serde_json::from_str::<Value>(task_json) else {
        return false;
    };
    let owner = task
        .get("user_id")
        .and_then(Value::as_str)
        .is_some_and(|user_id| !user_id.is_empty() && user_id == actor_id);
    if owner {
        return true;
    }
    identity.require_control_plane_da("task cancel").is_ok()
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
/// 3. Read the task. Missing, outside the claims, or not owned by this
///    subject and not a control-plane DA: 404, with no audit line.
/// 4. Terminal write under the same lock completion uses.
/// 5. If this call won, stop the run and publish `TASK_CANCELLED`.
/// 6. Append the audit line only after the caller was allowed. An audit
///    I/O error does not change the HTTP status.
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
        Ok(Some(node))
            if task_is_in_scope(&node.json_ld, claims)
                && caller_may_cancel(&node.json_ld, &identity, claims.actor_id()) => {}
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
    if write_cancel_audit(
        identity.user_id.as_str(),
        claims.tenant_id(),
        claims.project_id(),
        &task_id,
        reason.as_deref(),
        &result_label,
    )
    .is_err()
    {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error": "audit_write_failed"})),
        )
            .into_response();
    }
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
    let ts = jiff::Timestamp::now()
        .strftime("%Y-%m-%dT%H:%M:%S%.f%:z")
        .to_string();
    let payload = cancel_payload(task_id, reason, &ts);
    state
        .core
        .events
        .emit(task_id, TASK_CANCELLED_EVENT, TASK_CANCEL_SOURCE, &payload)
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;

    // Parser cases that must stay stable for the cancel contract:
    //
    // * A JSON string reason is decoded, including `\"` and `\u` pairs,
    //   then trimmed. The decoded text is what the audit line stores.
    // * The last `reason` key wins, including when an earlier value was a
    //   number. Callers that repeat the key still get one interpretation.
    // * `null`, a missing key, and a blank string are all "no reason".
    // * A number, boolean, array, or object in the last `reason` is
    //   `invalid_reason`, not a decoded string.
    // * A `}` inside an ignored string does not end the object, so a later
    //   `reason` is still read.
    // * Nesting past `CANCEL_JSON_MAX_DEPTH` is `invalid_json`. The cap is
    //   what replaces the serde recursion limit this parser does not use.
    // * These tests call `parse_reason` directly so a future change cannot
    //   put `serde_json::from_slice` back on the request body unnoticed.
    //
    // Length and shape cases locked here:
    //
    // * 512 Unicode scalars are accepted. 513 are `reason_too_long`.
    //   A two-byte scalar such as `é` counts as one character.
    // * Whitespace longer than 4096 bytes is `invalid_json`, not "no reason".
    //   The size check runs before that shortcut. The HTTP route itself
    //   answers 413 before this function sees the bytes.
    // * Eight nested arrays, eight nested objects, and eight mixed
    //   containers are accepted. Nine of any of those are `invalid_json`.
    // * `{"x":[@!],"reason":"r"}` is `invalid_json`. Bracket matching is
    //   not enough; `@` is not a JSON value.
    // * A key is decoded before it is compared, so `re\u0061son` is `reason`.
    //   A quote escaped inside another key does not end that key.
    // * A lone surrogate, an unknown escape, a top-level non-object, trailing
    //   junk, a leading BOM, and an unescaped U+0001 are `invalid_json`.
    // * U+007F inside a string is kept. RFC 8259 only forbids U+0000–U+001F.
    // * `null`, `""`, and a blank string are no reason. `true`, `false`, a
    //   number, an object, and an array are `invalid_reason` when the value
    //   itself is valid JSON inside the depth cap.
    // * A `reason` array nested nine deep is `invalid_json`, not
    //   `invalid_reason`, because the value never finished parsing.

    async fn error_body(response: Response) -> (StatusCode, String) {
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }

    #[test]
    fn reason_decodes_json_escapes_without_serde_from_slice() {
        let parsed = parse_reason(br#"{"reason":"a\"b\u0041\uD83D\uDE00"}"#).unwrap();
        assert_eq!(parsed.as_deref(), Some("a\"bA😀"));
    }

    #[test]
    fn later_reason_replaces_an_earlier_one() {
        let parsed = parse_reason(br#"{"reason":1,"reason":"ok"}"#).unwrap();
        assert_eq!(parsed.as_deref(), Some("ok"));
    }

    #[tokio::test]
    async fn nested_ignored_key_does_not_hide_the_reason() {
        let parsed = parse_reason(br#"{"extra":{"note":"\"}"},"reason":"stop"}"#).unwrap();
        assert_eq!(parsed.as_deref(), Some("stop"));
        let deep = format!(
            "{{\"a\":{}{}}}",
            "[".repeat(CANCEL_JSON_MAX_DEPTH + 1),
            "]".repeat(CANCEL_JSON_MAX_DEPTH + 1)
        );
        let (status, body) = error_body(parse_reason(deep.as_bytes()).unwrap_err()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("invalid_json"), "{body}");
    }

    #[tokio::test]
    async fn non_string_reason_stays_invalid_reason() {
        let (status, body) = error_body(parse_reason(br#"{"reason":7}"#).unwrap_err()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("invalid_reason"), "{body}");
        for raw in [
            br#"{"reason":true}"#.as_slice(),
            br#"{"reason":false}"#,
            br#"{"reason":{}}"#,
            br#"{"reason":[]}"#,
            br#"{"reason":{"n":1}}"#,
        ] {
            let (status, body) = error_body(parse_reason(raw).unwrap_err()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            assert!(body.contains("invalid_reason"), "{body}");
        }
        assert!(parse_reason(br#"{"reason":null}"#).unwrap().is_none());
        assert!(parse_reason(br#"{"reason":""}"#).unwrap().is_none());
        assert!(parse_reason(br#"{"reason":"  "}"#).unwrap().is_none());
        assert!(parse_reason(b"").unwrap().is_none());
        assert!(parse_reason(b" \n\t").unwrap().is_none());
    }

    #[tokio::test]
    async fn reason_length_counts_scalars_and_rejects_bad_json() {
        let ok = "é".repeat(CANCEL_REASON_MAX_CHARS);
        let parsed = parse_reason(format!(r#"{{"reason":"{ok}"}}"#).as_bytes())
            .unwrap()
            .unwrap();
        assert_eq!(parsed.chars().count(), CANCEL_REASON_MAX_CHARS);
        let long = "é".repeat(CANCEL_REASON_MAX_CHARS + 1);
        let (status, body) =
            error_body(parse_reason(format!(r#"{{"reason":"{long}"}}"#).as_bytes()).unwrap_err())
                .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("reason_too_long"), "{body}");

        let spaces = vec![b' '; CANCEL_BODY_MAX_BYTES + 1];
        let (status, body) = error_body(parse_reason(&spaces).unwrap_err()).await;
        assert!(body.contains("invalid_json"), "{body}");
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Depth is counted on arrays and objects inside a value. Eight
        // levels still leave the sibling `reason` readable. Nine do not.
        let eight = format!("{}0{}", "[".repeat(8), "]".repeat(8));
        let parsed = parse_reason(format!(r#"{{"x":{eight},"reason":"ok"}}"#).as_bytes()).unwrap();
        assert_eq!(parsed.as_deref(), Some("ok"));
        let nine = format!("{}0{}", "[".repeat(9), "]".repeat(9));
        let (status, body) = error_body(
            parse_reason(format!(r#"{{"x":{nine},"reason":"ok"}}"#).as_bytes()).unwrap_err(),
        )
        .await;
        assert!(body.contains("invalid_json"), "{body}");
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let mut objects = "0".to_string();
        for _ in 0..8 {
            objects = format!(r#"{{"a":{objects}}}"#);
        }
        let parsed =
            parse_reason(format!(r#"{{"x":{objects},"reason":"ok"}}"#).as_bytes()).unwrap();
        assert_eq!(parsed.as_deref(), Some("ok"));
        objects = format!(r#"{{"a":{objects}}}"#);
        let (status, body) = error_body(
            parse_reason(format!(r#"{{"x":{objects},"reason":"ok"}}"#).as_bytes()).unwrap_err(),
        )
        .await;
        assert!(body.contains("invalid_json"), "{body}");
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let mut mixed = "1".to_string();
        for level in 0..8 {
            mixed = if level % 2 == 0 {
                format!("[{mixed}]")
            } else {
                format!(r#"{{"k":{mixed}}}"#)
            };
        }
        let parsed = parse_reason(format!(r#"{{"x":{mixed},"reason":"ok"}}"#).as_bytes()).unwrap();
        assert_eq!(parsed.as_deref(), Some("ok"));
        mixed = format!("[{mixed}]");
        let (status, body) =
            error_body(parse_reason(format!(r#"{{"x":{mixed}}}"#).as_bytes()).unwrap_err()).await;
        assert!(body.contains("invalid_json"), "{body}");
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, body) =
            error_body(parse_reason(br#"{"x":[@!],"reason":"r"}"#).unwrap_err()).await;
        assert!(body.contains("invalid_json"), "{body}");
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let parsed = parse_reason(br#"{"re\u0061son":"stop"}"#).unwrap();
        assert_eq!(parsed.as_deref(), Some("stop"));
        let parsed = parse_reason(br#"{"a\"b":1,"reason":"ok"}"#).unwrap();
        assert_eq!(parsed.as_deref(), Some("ok"));
        for raw in [
            br#"{"reason":"\uD800"}"#.as_slice(),
            br#"{"\uD800":1}"#,
            br#"{"reason":"\q"}"#,
            br#"[]"#,
            br#"null"#,
            br#""x""#,
            br#"{"reason":"x"} true"#,
            b"\xEF\xBB\xBF{\"reason\":\"x\"}",
            b"{\"reason\":\"\x01\"}",
        ] {
            let (status, body) = error_body(parse_reason(raw).unwrap_err()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            assert!(body.contains("invalid_json"), "{raw:?} {body}");
        }
        // U+007F is not an RFC 8259 control character.
        let parsed = parse_reason(b"{\"reason\":\"a\x7fb\"}").unwrap();
        assert_eq!(parsed.as_deref(), Some("a\u{007f}b"));
        // A reason container past the depth cap is invalid JSON, not a type error.
        let deep_reason = format!(r#"{{"reason":{}0{}}}"#, "[".repeat(9), "]".repeat(9));
        let (status, body) = error_body(parse_reason(deep_reason.as_bytes()).unwrap_err()).await;
        assert!(body.contains("invalid_json"), "{body}");
        assert!(!body.contains("invalid_reason"), "{body}");
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
}
