//! 任务创建 / SSE 流 / 实时状态 / 执行详情 / 趋势。
//!
//! 路由仍由 `mod.rs` 的 `build_router` 组装。`TaskExecSpec` / `TaskExecutor` 留在 `mod.rs`。

use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::{RawQuery, State},
    http::StatusCode,
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse,
    },
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{core_ops::task_is_in_scope, iam::UserIdentity};
use super::{parse_verified_query, AppState, TaskExecSpec};

#[derive(Deserialize)]
pub struct TaskRequest {
    pub user_input: String,
    /// Ignored. The stored `user_id` is the verified actor (`claims.actor_id()`).
    pub user_id: Option<String>,
    /// 会话标识，用于多轮上下文隔离（可选）。
    pub session_id: Option<String>,
    /// Ignored for scoping: the task scope comes only from verified claims.
    /// A value that differs from the claims is rejected with 403.
    #[serde(default)]
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub project_id: Option<String>,
}

#[derive(Deserialize)]
pub struct StreamTaskRequest {
    pub prompt: String,
    pub task_iri: Option<String>,
    pub include_thought: Option<bool>,
    pub include_tool_calls: Option<bool>,
    /// Same rule as `TaskRequest`: must match the verified claims if present.
    #[serde(default)]
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub project_id: Option<String>,
}

/// Require verified claims for task creation/execution and reject a body
/// scope that differs from them. Task scope is never taken from the body.
#[allow(clippy::result_large_err)]
fn authorize_task_write<'a>(
    identity: &'a UserIdentity,
    body_tenant: Option<&str>,
    body_project: Option<&str>,
) -> Result<&'a crate::isolation::IsolationClaims, axum::response::Response> {
    let Some(claims) = identity.isolation_claims() else {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "verified isolation claims are required"})),
        )
            .into_response());
    };
    let mismatch = body_tenant.is_some_and(|tenant| tenant != claims.tenant_id())
        || body_project.is_some_and(|project| project != claims.project_id());
    if mismatch {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({"error": "task scope must come from verified claims"})),
        )
            .into_response());
    }
    Ok(claims)
}

#[derive(Deserialize)]
pub struct RealtimeStatusRequest {
    pub task_iri: String,
}

#[derive(Serialize)]
pub struct StreamEventResponse {
    pub event_type: String,
    pub data: Value,
}

fn json_error(status: StatusCode, error: &str, hint: &str) -> axum::response::Response {
    (
        status,
        Json(json!({
            "error": error,
            "hint": hint,
        })),
    )
        .into_response()
}

pub(crate) async fn create_task_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    if identity.isolation_claims().is_none() {
        return json_error(
            StatusCode::UNAUTHORIZED,
            "verified isolation claims are required",
            "Send a verified bearer token with tenant and project claims.",
        );
    }
    if let Err(response) = crate::api::http::task_body::require_json_content_type(
        &headers,
        "JSON body must include user_input as a string.",
    ) {
        return response;
    }
    let req = match crate::api::http::task_body::parse_task_request(
        &body,
        "JSON body must include user_input as a string.",
    ) {
        Ok(req) => req,
        Err(response) => return response,
    };
    let claims = match authorize_task_write(
        &identity,
        req.tenant_id.as_deref(),
        req.project_id.as_deref(),
    ) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let result = state
        .core
        .init_task_with_claims(
            &req.user_input,
            None,
            None,
            Some(claims.actor_id()),
            req.session_id.as_deref(),
            claims,
        )
        .await;
    match result {
        Ok(task_iri) => (
            StatusCode::CREATED,
            Json(json!({"task_iri": task_iri, "status": "created"})),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

/// GET /api/v1/tasks — list only tasks carrying the caller's verified scope.
///
/// Task records without both scope fields are legacy/unverified and deliberately
/// excluded. This endpoint must never fall back to the platform task index.
pub(crate) async fn list_tasks_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
) -> impl IntoResponse {
    let Some(claims) = identity.isolation_claims() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "verified isolation claims are required"})),
        )
            .into_response();
    };

    let nodes = match state
        .core
        .blackboard
        .tasks_in_scope(claims.tenant_id(), claims.project_id())
    {
        Ok(nodes) => nodes,
        Err(error) => {
            tracing::warn!(
                tenant_id = claims.tenant_id(),
                "failed to read scoped tasks: {error}"
            );
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "failed to read tasks"})),
            )
                .into_response();
        }
    };
    let mut tasks: Vec<Value> = nodes
        .into_iter()
        .filter_map(|node| {
            let task: Value = serde_json::from_str(&node.json_ld).ok()?;
            // `tasks_in_scope` already applies the verified tenant and project.
            // Check again so a store row cannot widen the caller's scope.
            if !task_is_in_scope(&node.json_ld, claims) {
                return None;
            }
            let created_at = task
                .get("created_at")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    node.created_at
                        .strftime("%Y-%m-%dT%H:%M:%S%.f%:z")
                        .to_string()
                });
            let task_iri = node.iri.clone();
            Some(json!({
                "id": task_iri,
                "iri": task_iri,
                "task_iri": task_iri,
                "status": task.get("status").and_then(Value::as_str).unwrap_or("unknown"),
                "created_at": created_at,
                "interrupt_status": Value::Null,
                "approval_status": Value::Null,
            }))
        })
        .collect();
    tasks.sort_by(|left, right| {
        right["created_at"]
            .as_str()
            .cmp(&left["created_at"].as_str())
    });

    Json(json!({ "count": tasks.len(), "tasks": tasks })).into_response()
}

fn percent_encode_segment(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(byte as char);
            }
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

/// Rewrite `/api/v1/tasks/iri://…` to the documented percent-encoded segment
/// so the existing `:task_iri` route can serve it. Other paths are unchanged.
pub(crate) fn encode_unencoded_task_iri(
    mut request: axum::extract::Request,
) -> axum::extract::Request {
    let path = request.uri().path().to_string();
    if let Some(rest) = path.strip_prefix("/api/v1/tasks/") {
        if rest.starts_with("iri://") {
            let (iri, suffix) = match rest
                .find("/status")
                .or_else(|| rest.find("/details"))
                .or_else(|| rest.find("/cancel"))
            {
                Some(at) => (&rest[..at], &rest[at..]),
                None => (rest, ""),
            };
            let mut encoded = format!("/api/v1/tasks/{}{suffix}", percent_encode_segment(iri));
            if let Some(query) = request.uri().query() {
                encoded.push('?');
                encoded.push_str(query);
            }
            if let Ok(uri) = encoded.parse() {
                *request.uri_mut() = uri;
            }
        }
    }
    request
}

pub(crate) async fn get_task_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    axum::extract::Path(task_iri): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(claims) = identity.isolation_claims() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "verified isolation claims are required"})),
        )
            .into_response();
    };
    match state.core.read_node(&task_iri).await {
        Ok(Some(node)) if task_is_in_scope(&node.json_ld, claims) => Json(json!({
            "task_iri": task_iri,
            "found": true,
            "node": node,
        }))
        .into_response(),
        Ok(_) => json_error(
            StatusCode::NOT_FOUND,
            "task not found",
            "Percent-encode the task IRI as one path segment, for example iri%3A%2F%2Ftask_<uuid>.",
        ),
        Err(error) => {
            tracing::warn!(%task_iri, "failed to read task scope: {}", error);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "failed to verify task scope"})),
            )
                .into_response()
        }
    }
}

pub(crate) async fn stream_task_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    if identity.isolation_claims().is_none() {
        return json_error(
            StatusCode::UNAUTHORIZED,
            "verified isolation claims are required",
            "Send a verified bearer token with tenant and project claims.",
        );
    }
    if let Err(response) = crate::api::http::task_body::require_json_content_type(
        &headers,
        "JSON body must include prompt as a string.",
    ) {
        return response;
    }
    let req = match crate::api::http::task_body::parse_stream_task_request(
        &body,
        "JSON body must include prompt as a string.",
    ) {
        Ok(req) => req,
        Err(response) => return response,
    };
    // Authenticate and scope-check before subscribing or spawning anything,
    // so a rejected caller never gets an SSE stream or an execution.
    let claims = match authorize_task_write(
        &identity,
        req.tenant_id.as_deref(),
        req.project_id.as_deref(),
    ) {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    if let Some(task_iri) = req.task_iri.as_deref() {
        // A supplied task_iri must name a live Task in the caller's own
        // tenant+project. A missing task, another scope, or a terminal /
        // read-only record all answer like a missing one (no existence
        // oracle). There is no platform-admin exception: executing with the
        // admin's claims against another scope's task would mix outputs
        // across scopes. Admins inspect other tasks via read routes.
        let closed = state
            .core
            .blackboard
            .task_record_is_closed(task_iri)
            .unwrap_or(true);
        let runnable = match state.core.read_node(task_iri).await {
            Ok(Some(node)) => task_is_in_scope(&node.json_ld, claims) && !closed,
            Ok(None) => false,
            Err(error) => {
                tracing::warn!(%task_iri, "failed to read task before stream: {}", error);
                false
            }
        };
        if !runnable {
            return (StatusCode::NOT_FOUND, Json(json!({"error": "not found"}))).into_response();
        }
    }
    // Without a supplied task_iri the server creates the task itself, so its
    // persisted scope is the caller's verified claims.
    let task_iri = match req.task_iri.clone() {
        Some(task_iri) => task_iri,
        None => match state
            .core
            .init_task_with_claims(
                &req.prompt,
                None,
                None,
                Some(claims.actor_id()),
                None,
                claims,
            )
            .await
        {
            Ok(task_iri) => task_iri,
            Err(error) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": error.to_string()})),
                )
                    .into_response()
            }
        },
    };

    let event_bus = state.core.events.clone();
    let task_iri_clone = task_iri.clone();
    // 订阅必须早于触发执行，避免执行器早期推送的事件在订阅前丢失。
    let mut rx = event_bus.subscribe();

    // 触发实际执行：经注入的 TaskExecutor 在后台驱动 SA PDCA 管线，
    // 执行事件会发布到同一条共享事件总线，由下方 SSE 循环转发给前端。
    match state.task_executor.clone() {
        Some(executor) => {
            let spec = TaskExecSpec {
                prompt: req.prompt.clone(),
                system_prompt: None,
                model: None,
                task_iri: task_iri.clone(),
                include_thought: req.include_thought.unwrap_or(true),
                include_tool_calls: req.include_tool_calls.unwrap_or(true),
                cancellation: tokio_util::sync::CancellationToken::new(),
                isolation_claims: claims.clone(),
            };
            let task_iri = spec.task_iri.clone();
            let cancellation = spec.cancellation.clone();
            // The cancel route fires this token. Register it before the spawn
            // so a cancel that arrives as the task starts still reaches it.
            event_bus.register_run(&task_iri, cancellation.clone());
            let task_events = event_bus.clone();
            let finish_bus = event_bus.clone();
            let finish_task = task_iri.clone();
            let shutdown = state.shutdown.clone();
            let blackboard = state.core.blackboard.clone();
            // Copy the request context onto the outer task so attribution is
            // kept. A missing context stays untenanted and does not inherit
            // another request's tenant.
            crate::observability::spawn_with_context(async move {
                let execution = crate::observability::spawn_with_context(async move {
                    executor.execute(spec).await;
                });

                tokio::select! {
                    _ = shutdown.cancelled() => {
                        cancellation.cancel();
                        tracing::info!(task_iri = %task_iri, "HTTP task cancelled during shutdown");
                    }
                    result = execution => {
                        if let Err(error) = result {
                            cancellation.cancel();
                            tracing::error!(
                                task_iri = %task_iri,
                                cancelled = error.is_cancelled(),
                                panic = error.is_panic(),
                                error = %error,
                                "HTTP task executor terminated unexpectedly"
                            );
                            let summary =
                                format!("task executor terminated unexpectedly: {error}");
                            let _ = blackboard.write_task_terminal_status(
                                &task_iri,
                                "failed",
                                Some("executor_panic"),
                                Some(&summary),
                            );
                            task_events
                                .emit(
                                    &task_iri,
                                    "TASK_FAILED",
                                    "http",
                                    &json!({
                                        "status": "failed",
                                        "summary": summary,
                                    })
                                    .to_string(),
                                )
                                .await;
                        }
                    }
                }
                finish_bus.finish_run(&finish_task);
            });
        }
        None => {
            // 未注入执行器（仅测试态）：即时推送失败事件，避免前端卡在「启动中」。
            let bus = event_bus.clone();
            let ti = task_iri.clone();
            let blackboard = state.core.blackboard.clone();
            tokio::spawn(async move {
                let _ = blackboard.write_task_terminal_status(
                    &ti,
                    "failed",
                    Some("executor_missing"),
                    Some("task executor not configured"),
                );
                bus.emit(
                    &ti,
                    "TASK_FAILED",
                    "http",
                    &json!({"status": "failed", "summary": "task executor not configured"})
                        .to_string(),
                )
                .await;
            });
        }
    }

    let stream = async_stream::stream! {
        yield Ok::<axum::response::sse::Event, std::convert::Infallible>(Event::default().event("task_started").data(json!({
            "task_iri": task_iri_clone,
            "status": "started"
        }).to_string()));

        loop {
            tokio::select! {
                _ = state.shutdown.cancelled() => {
                    tracing::info!(task_iri = %task_iri_clone, "SSE stream closed during shutdown");
                    break;
                }
                result = rx.recv() => match result {
                Ok(event) => {
                    if event.task_iri != task_iri_clone {
                        continue;
                    }
                    // Caller-posted events are not execution state.
                    if event.source_agent_iri.starts_with("external:") {
                        continue;
                    }
                    // Kernel cancel: one termination frame, then close.
                    // The payload is `{task_id, reason, ts}`.
                    if let Some(sse_event) = super::task_cancel::sse_if_cancel_for(
                        &event,
                        &task_iri_clone,
                    ) {
                        yield Ok(sse_event);
                        break;
                    }

                    if let Some(sse_event) = convert_event_to_sse(&event) {
                        yield Ok(sse_event);
                    }

                    if event.event_type == "TASK_COMPLETED" || event.event_type == "TASK_FAILED" {
                        break;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    break;
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    continue;
                }
                },
            }
        }
    };

    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

pub(crate) async fn get_realtime_status_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    axum::extract::Path(task_iri): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(claims) = identity.isolation_claims() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "verified isolation claims are required"})),
        )
            .into_response();
    };
    // Read the task node from L2 blackboard; return 404 when not found.
    match state.core.blackboard.read_node(&task_iri) {
        Ok(Some(node)) if task_is_in_scope(&node.json_ld, claims) => {
            // Parse json_ld to extract runtime status fields if present.
            let parsed: Value = serde_json::from_str(&node.json_ld).unwrap_or(Value::Null);
            let status = parsed
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or("queued");
            let phase = parsed
                .get("current_phase")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown");
            let completed_steps = parsed
                .pointer("/progress/completed_steps")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let total_steps = parsed
                .pointer("/progress/total_steps")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let percentage = parsed
                .pointer("/progress/percentage")
                .and_then(|v| v.as_u64())
                .unwrap_or_else(|| {
                    completed_steps
                        .saturating_mul(100)
                        .checked_div(total_steps)
                        .unwrap_or(0)
                });
            (
                axum::http::StatusCode::OK,
                Json(json!({
                    "task_iri": task_iri,
                    "status": status,
                    "current_phase": phase,
                    "node_type": node.node_type,
                    "tags": node.tags,
                    "created_at": node.created_at,
                    "dirty": node.dirty,
                    "current_agent": {
                        "id": parsed.pointer("/current_agent/id").and_then(|v| v.as_str()).unwrap_or(""),
                        "role": parsed.pointer("/current_agent/role").and_then(|v| v.as_str()).unwrap_or(""),
                        "status": parsed.pointer("/current_agent/status").and_then(|v| v.as_str()).unwrap_or(status),
                        "turn": parsed.pointer("/current_agent/turn").and_then(|v| v.as_u64()).unwrap_or(0),
                    },
                    "progress": {
                        "completed_steps": completed_steps,
                        "total_steps": total_steps,
                        "percentage": percentage.min(100),
                    },
                })),
            ).into_response()
        }
        _ => (
            axum::http::StatusCode::NOT_FOUND,
            Json(json!({ "error": "task not found" })),
        )
            .into_response(),
    }
}

pub(crate) async fn get_execution_details_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    axum::extract::Path(task_iri): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(claims) = identity.isolation_claims() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "verified isolation claims are required"})),
        )
            .into_response();
    };
    // Read the task node from L2 blackboard; return 404 when not found.
    match state.core.blackboard.read_node(&task_iri) {
        Ok(Some(node)) if task_is_in_scope(&node.json_ld, claims) => {
            let parsed: Value = serde_json::from_str(&node.json_ld).unwrap_or(Value::Null);
            let status = parsed
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or("queued");
            let phase = parsed
                .get("current_phase")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown");
            let turn = parsed.get("turn").and_then(|v| v.as_i64()).unwrap_or(0);
            // Collect child nodes for this task.
            let child_nodes = state.core.blackboard.get_task_nodes(&task_iri);
            (
                axum::http::StatusCode::OK,
                Json(json!({
                    "task_iri": task_iri,
                    "status": status,
                    "current_phase": phase,
                    "node_type": node.node_type,
                    "tags": node.tags,
                    "created_at": node.created_at,
                    "child_nodes": child_nodes,
                    "plan": parsed.get("plan").cloned().unwrap_or_else(|| json!({
                        "plan_id": "",
                        "description": "",
                        "steps": [],
                    })),
                    "steps": [],
                    "agent_sessions": [],
                    "stats": {
                        "total_turns": turn,
                        "total_tool_calls": 0,
                        "total_tokens": 0,
                    },
                })),
            )
                .into_response()
        }
        _ => (
            axum::http::StatusCode::NOT_FOUND,
            Json(json!({ "error": "task not found" })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct TaskTrendsQuery {
    days: Option<i64>,
}

/// GET /api/v1/tasks/trends?days=N — 任务执行时序趋势（真实持久化数据）。
/// 扫描 L0Store 中 `iri://checkpoint/` 前缀的持久化检查点（跨进程/PVC 存活），按天聚合：
/// 活跃任务数（去重 task_iri）/ 检查点数（执行步）/ 完成阶段数（finish_/step_complete_）。
/// 预置最近 N 天的空桶以保证图表时间轴连续（默认 7 天，范围 1..=90）。
pub(crate) async fn list_task_trends_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    RawQuery(raw): RawQuery,
) -> impl IntoResponse {
    let Some(claims) = identity.isolation_claims() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "verified isolation claims are required"})),
        )
            .into_response();
    };
    let q: TaskTrendsQuery = match parse_verified_query(raw.as_deref()) {
        Ok(query) => query,
        Err(response) => return *response,
    };
    let days = q.days.unwrap_or(7).clamp(1, 90);
    let today = jiff::Timestamp::now()
        .to_zoned_datetime(jiff::tz::TimeZone::UTC)
        .date();
    let start = today - jiff::SignedDuration::from_hours((days - 1) * 24);

    // 每桶：(去重任务集合, 检查点计数, 完成阶段计数)
    let mut buckets: std::collections::BTreeMap<
        jiff::civil::Date,
        (std::collections::HashSet<String>, u64, u64),
    > = std::collections::BTreeMap::new();
    for i in 0..days {
        buckets.insert(
            start + jiff::SignedDuration::from_hours((i) * 24),
            (std::collections::HashSet::new(), 0, 0),
        );
    }

    // Count claims-scoped blackboard tasks by created_at. Production runs
    // write checkpoints into the tenant L0, so scanning the shared startup
    // L0 alone reports zero while `/api/v1/tasks` still lists the tasks.
    if let Ok(nodes) = state
        .core
        .blackboard
        .tasks_in_scope(claims.tenant_id(), claims.project_id())
    {
        for node in nodes {
            if !task_is_in_scope(&node.json_ld, claims) {
                continue;
            }
            let task: Value = match serde_json::from_str(&node.json_ld) {
                Ok(value) => value,
                Err(_) => continue,
            };
            let created = task
                .get("created_at")
                .and_then(Value::as_str)
                .and_then(|raw| raw.parse::<jiff::Timestamp>().ok())
                .unwrap_or(node.created_at);
            let date = created.to_zoned_datetime(jiff::tz::TimeZone::UTC).date();
            if let Some(bucket) = buckets.get_mut(&date) {
                bucket.0.insert(node.iri.clone());
                let status = task.get("status").and_then(Value::as_str).unwrap_or("");
                if crate::core::terminal_status::is_success_status(status) {
                    bucket.2 += 1;
                }
            }
        }
    }

    if let Ok(entries) = state
        .core
        .l0_store
        .scan_iri_prefix("iri://checkpoint/", 5000)
    {
        for e in entries {
            let cp: crate::core::checkpoint::CheckpointData = match serde_json::from_str(&e.content)
            {
                Ok(v) => v,
                Err(_) => continue,
            };
            let in_scope = state
                .core
                .blackboard
                .read_node(&cp.task_iri)
                .ok()
                .flatten()
                .is_some_and(|task| task_is_in_scope(&task.json_ld, claims));
            if !in_scope {
                continue;
            }
            let d = cp
                .created_at
                .to_zoned_datetime(jiff::tz::TimeZone::UTC)
                .date();
            if let Some(bucket) = buckets.get_mut(&d) {
                bucket.0.insert(cp.task_iri.clone());
                bucket.1 += 1;
                let phase = crate::core::checkpoint::parse_checkpoint_phase(&cp.name);
                if phase.starts_with("finish_") || phase.starts_with("step_complete_") {
                    bucket.2 += 1;
                }
            }
        }
    }

    let trends: Vec<Value> = buckets
        .into_iter()
        .map(|(date, (tasks, checkpoints, completed))| {
            json!({
                "date": date.strftime("%Y-%m-%d").to_string(),
                "tasks": tasks.len(),
                "checkpoints": checkpoints,
                "completed": completed,
            })
        })
        .collect();

    Json(json!({ "days": days, "trends": trends })).into_response()
}

/// 从序列化后的 ExecutionEvent payload 中取出内层某一 kind 的字段对象。
fn exec_event_inner(payload: &str, kind: &str) -> Option<Value> {
    let v: Value = serde_json::from_str(payload).ok()?;
    v.get("event")?.get(kind).cloned()
}

fn convert_event_to_sse(event: &crate::core::event_bus::Event) -> Option<Event> {
    use crate::core::event_bus::EventType;

    // Caller-posted events cannot move the console phase or inject display text.
    if event.source_agent_iri.starts_with("external:") {
        return None;
    }

    // 富执行事件（由 AgentRunner 内联发布到总线，payload 为序列化后的 ExecutionEvent）：
    // 解析内层字段，映射为任务控制台可直接消费的干净 SSE 事件（思考/工具调用/逐字输出）。
    match event.event_type.as_str() {
        "THOUGHT" => {
            let inner = exec_event_inner(&event.payload, "Thought")?;
            return Some(
                Event::default().event("thought").data(
                    json!({
                        "agent_id": inner.get("agent_id"),
                        "thought": inner.get("thought"),
                        "action": inner.get("action"),
                        "emphasis": inner.get("emphasis"),
                    })
                    .to_string(),
                ),
            );
        }
        "TOOL_CALL" => {
            let inner = exec_event_inner(&event.payload, "ToolCall")?;
            let args_raw = inner
                .get("arguments_json")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let arguments = serde_json::from_str::<Value>(args_raw)
                .unwrap_or_else(|_| Value::String(args_raw.to_string()));
            return Some(
                Event::default().event("tool_call").data(
                    json!({
                        "call_id": inner.get("call_id"),
                        "tool_name": inner.get("tool_name"),
                        "arguments": arguments,
                        "agent_id": inner.get("agent_id"),
                        "sequence": inner.get("sequence"),
                    })
                    .to_string(),
                ),
            );
        }
        "TOOL_RESULT" => {
            let inner = exec_event_inner(&event.payload, "ToolResult")?;
            return Some(
                Event::default().event("tool_result").data(
                    json!({
                        "call_id": inner.get("call_id"),
                        "tool_name": inner.get("tool_name"),
                        "result": inner.get("result"),
                        "success": inner.get("success"),
                        "agent_id": inner.get("agent_id"),
                    })
                    .to_string(),
                ),
            );
        }
        "LLM_CONTENT" => {
            let inner = exec_event_inner(&event.payload, "LlmContent")?;
            return Some(
                Event::default().event("llm_content").data(
                    json!({
                        "agent_id": inner.get("agent_id"),
                        "role": inner.get("role"),
                        "delta": inner.get("content_delta"),
                        "is_reasoning": inner.get("is_reasoning"),
                    })
                    .to_string(),
                ),
            );
        }
        "PHASE_CHANGE" => {
            let inner = exec_event_inner(&event.payload, "PhaseChange")?;
            return Some(
                Event::default().event("phase_change").data(
                    json!({
                        "from_phase": inner.get("from_phase"),
                        "to_phase": inner.get("to_phase"),
                        "agent_role": inner.get("agent_role"),
                        "reason": inner.get("reason"),
                    })
                    .to_string(),
                ),
            );
        }
        "AGENT_STATUS" => {
            let inner = exec_event_inner(&event.payload, "AgentStatus")?;
            return Some(
                Event::default().event("agent_status").data(
                    json!({
                        "agent_id": inner.get("agent_id"),
                        "role": inner.get("role"),
                        "status": inner.get("status"),
                        "turn": inner.get("turn"),
                        "iteration": inner.get("iteration"),
                    })
                    .to_string(),
                ),
            );
        }
        "EXECUTION_ERROR" => {
            let inner = exec_event_inner(&event.payload, "Error")?;
            return Some(
                Event::default().event("error").data(
                    json!({
                        "error_type": inner.get("error_type"),
                        "message": inner.get("message"),
                        "agent_id": inner.get("agent_id"),
                    })
                    .to_string(),
                ),
            );
        }
        // SA 逐阶段派发事件（Debug 角色名，如 "Plan_STARTED"）→ 相位指示。
        "Plan_STARTED" | "Do_STARTED" | "Check_STARTED" | "Act_STARTED" => {
            let (to_phase, role) = match event.event_type.as_str() {
                "Plan_STARTED" => ("plan", "PA"),
                "Do_STARTED" => ("do", "DA"),
                "Check_STARTED" => ("check", "CA"),
                _ => ("act", "AA"),
            };
            return Some(
                Event::default().event("phase_change").data(
                    json!({
                        "to_phase": to_phase,
                        "agent_role": role,
                    })
                    .to_string(),
                ),
            );
        }
        _ => {}
    }

    let event_type = EventType::from_str(&event.event_type);
    let (event_name, data) = match event_type {
        EventType::PlanStarted => (
            "phase_change",
            json!({
                "from_phase": "idle",
                "to_phase": "plan",
                "agent_role": "PA"
            }),
        ),
        EventType::PlanCompleted => (
            "phase_change",
            json!({
                "from_phase": "plan",
                "to_phase": "do",
                "agent_role": "PA"
            }),
        ),
        EventType::DoStarted => (
            "phase_change",
            json!({
                "from_phase": "plan",
                "to_phase": "do",
                "agent_role": "DA"
            }),
        ),
        EventType::DoCompleted => (
            "phase_change",
            json!({
                "from_phase": "do",
                "to_phase": "check",
                "agent_role": "DA"
            }),
        ),
        EventType::CheckStarted => (
            "phase_change",
            json!({
                "from_phase": "do",
                "to_phase": "check",
                "agent_role": "CA"
            }),
        ),
        EventType::CheckCompleted => (
            "phase_change",
            json!({
                "from_phase": "check",
                "to_phase": "act",
                "agent_role": "CA"
            }),
        ),
        EventType::ActStarted => (
            "phase_change",
            json!({
                "from_phase": "check",
                "to_phase": "act",
                "agent_role": "AA"
            }),
        ),
        EventType::ActCompleted => (
            "phase_change",
            json!({
                "from_phase": "act",
                "to_phase": "completed",
                "agent_role": "AA",
                "source": event.source_agent_iri,
            }),
        ),
        EventType::AgentStarted => (
            "agent_status",
            json!({
                "agent_id": event.source_agent_iri,
                "status": "running"
            }),
        ),
        EventType::AgentCompleted => (
            "agent_status",
            json!({
                "agent_id": event.source_agent_iri,
                "status": "completed"
            }),
        ),
        EventType::AgentError => (
            "error",
            json!({
                "agent_id": event.source_agent_iri,
                "message": event.payload
            }),
        ),
        EventType::TaskCompleted | EventType::TaskFailed => {
            let pipeline = crate::core::terminal_status::status_from_terminal_payload(
                &event.event_type,
                &event.payload,
            );
            let sse_status = if pipeline.is_empty() {
                if event.event_type == "TASK_FAILED" {
                    "failed"
                } else {
                    // A completion event with no status is not success.
                    "failed"
                }
            } else {
                crate::core::terminal_status::sse_status_for_result(&pipeline)
            };
            (
                "completion",
                json!({
                    "status": sse_status,
                    "summary": event.payload
                }),
            )
        }
        _ => return None,
    };

    Some(Event::default().event(event_name).data(data.to_string()))
}

#[cfg(test)]
// Test-only lock held for the whole test by design (serializes process-global env/state);
// code under test never takes it, so holding it across `.await` cannot deadlock.
#[allow(clippy::await_holding_lock)]
mod tests {
    use std::sync::Arc;

    use axum::{
        body::{to_bytes, Body},
        http::{Request, StatusCode},
        response::IntoResponse,
        routing::{get, post},
        Router,
    };
    use jsonwebtoken::{encode, EncodingKey, Header};
    use serde_json::{json, Value};
    use tower::ServiceExt;

    use super::*;
    use crate::{
        api::http::core_ops::{emit_event_handler, write_node_handler},
        api::http::{api_gov::ApiUsageState, iam::JwtClaims, AppState, TEST_ENV_LOCK},
        config::GatewaySettings,
        core::agent_instance::AgentRole,
        core::core_types::{CoreConfig, SemanticCore},
        gateway::unified_gateway::UnifiedGateway,
        isolation::IsolationClaims,
        memory::l2_blackboard::{Blackboard, ScopeTerm},
        tools::prompt_registry::PromptRegistry,
    };

    fn test_state() -> Arc<AppState> {
        let dir = tempfile::tempdir().unwrap();
        let l0_dir = dir.keep();
        let core = Arc::new(
            SemanticCore::new(CoreConfig {
                l0_storage_path: l0_dir.to_string_lossy().into_owned(),
                enable_metrics: false,
                ..CoreConfig::default()
            })
            .unwrap(),
        );
        let gateway = Arc::new(
            UnifiedGateway::new(&GatewaySettings {
                base_url: "http://localhost".into(),
                api_key: String::new(),
                default_model: "test-model".into(),
                timeout_seconds: 30,
                max_retries: 1,
                retry_base_ms: 500,
                use_responses_api: false,
                model_mapping: std::collections::HashMap::new(),
            })
            .unwrap(),
        );
        Arc::new(AppState {
            core,
            gateway,
            kg_store: Arc::new(oxigraph::store::Store::new().unwrap()),
            config_info: Arc::new(tokio::sync::RwLock::new(json!({}))),
            agents_info: json!({}),
            mcp_servers: Arc::new(tokio::sync::RwLock::new(vec![])),
            user_agents: Arc::new(tokio::sync::RwLock::new(vec![])),
            prompts: Arc::new(PromptRegistry::new()),
            kb_categories: Arc::new(tokio::sync::RwLock::new(vec![])),
            knowledge_bases: Arc::new(tokio::sync::RwLock::new(vec![])),
            knowledge_packs: Arc::new(tokio::sync::RwLock::new(vec![])),
            vector_store: Arc::new(arc_swap::ArcSwapOption::empty()),
            blob_store: None,
            task_executor: None,
            batch_manager: None,
            api_clients: Arc::new(tokio::sync::RwLock::new(vec![])),
            api_keys: Arc::new(tokio::sync::RwLock::new(vec![])),
            api_usage: Arc::new(ApiUsageState::default()),
            online_corpus_jobs: Arc::new(tokio::sync::RwLock::new(vec![])),
            online_corpus_queue_capacity: 10,
            invocations: crate::api::http::invocations::InvocationsRuntime::unavailable(),
            shutdown: tokio_util::sync::CancellationToken::new(),
        })
    }

    fn jwt(tenant_id: &str, project_id: &str) -> String {
        encode(
            &Header::default(),
            &JwtClaims {
                sub: "test-user".into(),
                tenant_id: tenant_id.into(),
                project_id: Some(project_id.into()),
                roles: vec![],
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
                .expect("non-empty HMAC secret"),
        )
        .unwrap()
    }

    async fn get_tasks(router: &Router, token: Option<&str>) -> (StatusCode, Value) {
        let mut request = Request::builder().method("GET").uri("/api/v1/tasks");
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let response = router
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    fn jwt_with_roles(tenant_id: &str, project_id: &str, roles: Vec<&str>) -> String {
        encode(
            &Header::default(),
            &JwtClaims {
                sub: format!("{tenant_id}-user"),
                tenant_id: tenant_id.into(),
                project_id: Some(project_id.into()),
                roles: roles.into_iter().map(str::to_owned).collect(),
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
                .expect("non-empty HMAC secret"),
        )
        .unwrap()
    }

    async fn post_json(
        router: &Router,
        uri: &str,
        token: Option<&str>,
        body: Value,
    ) -> axum::response::Response {
        let mut request = Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/json");
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        router
            .clone()
            .oneshot(request.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap()
    }

    /// Fake executor that only counts invocations (stands in for the LLM run).
    struct CountingExecutor(Arc<std::sync::atomic::AtomicUsize>);

    #[async_trait::async_trait]
    impl crate::api::http::TaskExecutor for CountingExecutor {
        async fn execute(
            &self,
            _spec: crate::api::http::TaskExecSpec,
        ) -> crate::api::http::TaskOutcome {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            crate::api::http::TaskOutcome::completed("completed", "", None)
        }
    }

    fn counting_state() -> (Arc<AppState>, Arc<std::sync::atomic::AtomicUsize>) {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut state = Arc::try_unwrap(test_state()).ok().expect("unique state");
        state.task_executor = Some(Arc::new(CountingExecutor(calls.clone())));
        (Arc::new(state), calls)
    }

    fn executor_calls(calls: &std::sync::atomic::AtomicUsize) -> usize {
        calls.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn task_router(state: Arc<AppState>) -> Router {
        Router::new()
            .route("/api/v1/tasks", axum::routing::post(create_task_handler))
            .route(
                "/api/v1/tasks/stream",
                axum::routing::post(stream_task_handler),
            )
            .layer(axum::extract::DefaultBodyLimit::max(
                crate::api::http::task_body::TASK_BODY_MAX_BYTES + 1,
            ))
            .with_state(state)
    }

    #[tokio::test]
    async fn isolation_contract_task_create_requires_claims_and_creates_nothing() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let state = test_state();
        let router = task_router(state.clone());
        let before = state.core.blackboard.list_task_summaries().len();
        let response = post_json(
            &router,
            "/api/v1/tasks",
            None,
            json!({"user_input": "anonymous task"}),
        )
        .await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(state.core.blackboard.list_task_summaries().len(), before);
    }

    #[tokio::test]
    async fn isolation_contract_task_create_rejects_body_scope_mismatch() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let state = test_state();
        let router = task_router(state.clone());
        let da_b = jwt_with_roles("tenant-b", "project-b", vec!["DA"]);
        let before = state.core.blackboard.list_task_summaries().len();
        for body in [
            json!({"user_input": "x", "tenant_id": "tenant-a"}),
            json!({"user_input": "x", "project_id": "project-a"}),
            json!({"user_input": "x", "tenant_id": "tenant-a", "project_id": "project-a"}),
        ] {
            let response = post_json(&router, "/api/v1/tasks", Some(&da_b), body).await;
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }
        assert_eq!(state.core.blackboard.list_task_summaries().len(), before);

        // Matching (or absent) body scope is accepted; the task lands in the
        // caller's verified scope.
        let response = post_json(
            &router,
            "/api/v1/tasks",
            Some(&da_b),
            json!({"user_input": "x", "tenant_id": "tenant-b", "project_id": "project-b"}),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let task_iri = serde_json::from_slice::<Value>(&body).unwrap()["task_iri"]
            .as_str()
            .unwrap()
            .to_string();
        let node = state.core.blackboard.read_node(&task_iri).unwrap().unwrap();
        let task: Value = serde_json::from_str(&node.json_ld).unwrap();
        assert_eq!(task["tenant_id"], "tenant-b");
        assert_eq!(task["project_id"], "project-b");
    }

    #[tokio::test]
    async fn isolation_contract_task_stream_rejects_before_stream() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let (state, calls) = counting_state();
        let tasks_before = state.core.blackboard.list_task_summaries().len();
        let router = task_router(state.clone());
        let subscribers = state.core.events.subscriber_count();
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            post_json(
                &router,
                "/api/v1/tasks/stream",
                None,
                json!({"prompt": "go"}),
            ),
        )
        .await
        .expect("anonymous stream must not hang");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        assert!(!content_type.contains("text/event-stream"));
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert!(!String::from_utf8_lossy(&body).contains("data:"));
        assert_eq!(state.core.events.subscriber_count(), subscribers);
        assert_eq!(executor_calls(&calls), 0);
        assert_eq!(
            state.core.blackboard.list_task_summaries().len(),
            tasks_before
        );

        // A verified caller cannot stream into another scope's task, and a
        // body scope that differs from the claims is rejected.
        let user_a = jwt("tenant-a", "project-a");
        let response = post_json(
            &router,
            "/api/v1/tasks",
            Some(&user_a),
            json!({"user_input": "tenant a task"}),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let task_a = serde_json::from_slice::<Value>(&body).unwrap()["task_iri"]
            .as_str()
            .unwrap()
            .to_string();
        let da_b = jwt_with_roles("tenant-b", "project-b", vec!["DA"]);
        let cross = post_json(
            &router,
            "/api/v1/tasks/stream",
            Some(&da_b),
            json!({"prompt": "go", "task_iri": task_a}),
        )
        .await;
        assert_eq!(cross.status(), StatusCode::NOT_FOUND);
        let cross = to_bytes(cross.into_body(), 1024 * 1024).await.unwrap();
        let missing = post_json(
            &router,
            "/api/v1/tasks/stream",
            Some(&da_b),
            json!({"prompt": "go", "task_iri": "iri://task/missing"}),
        )
        .await;
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        let missing = to_bytes(missing.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(cross, missing);
        let mismatch = post_json(
            &router,
            "/api/v1/tasks/stream",
            Some(&da_b),
            json!({"prompt": "go", "tenant_id": "tenant-a"}),
        )
        .await;
        assert_eq!(mismatch.status(), StatusCode::FORBIDDEN);
        assert_eq!(state.core.events.subscriber_count(), subscribers);
        assert_eq!(
            executor_calls(&calls),
            0,
            "rejected streams must not execute"
        );

        // The owner can stream its own task, and it executes once.
        let own = post_json(
            &router,
            "/api/v1/tasks/stream",
            Some(&user_a),
            json!({"prompt": "go", "task_iri": task_a}),
        )
        .await;
        assert_eq!(own.status(), StatusCode::OK);
        let content_type = own
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        assert!(content_type.contains("text/event-stream"));
        for _ in 0..50 {
            if executor_calls(&calls) == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(executor_calls(&calls), 1);
        drop(own);

        // Without a task_iri the server creates a task owned by the caller.
        let fresh = post_json(
            &router,
            "/api/v1/tasks/stream",
            Some(&da_b),
            json!({"prompt": "new"}),
        )
        .await;
        assert_eq!(fresh.status(), StatusCode::OK);
        drop(fresh);
        let owned_by_b = state
            .core
            .blackboard
            .list_task_summaries()
            .into_iter()
            .filter_map(|summary| state.core.blackboard.read_node(&summary.task_iri).ok()?)
            .filter_map(|node| serde_json::from_str::<Value>(&node.json_ld).ok())
            .filter(|task| task["tenant_id"] == "tenant-b" && task["project_id"] == "project-b")
            .count();
        assert_eq!(owned_by_b, 1);
    }

    #[tokio::test]
    async fn isolation_contract_task_stream_has_no_platform_admin_exception() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let saved_mode = std::env::var_os("AGENTOS_AUTH_MODE");
        let saved_secret = std::env::var_os("AGENTOS_JWT_SECRET");
        let saved_pa_tenant = std::env::var_os(crate::api::http::iam::PLATFORM_ADMIN_TENANT_ENV);
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        std::env::set_var(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long",
        );
        std::env::set_var(crate::api::http::iam::PLATFORM_ADMIN_TENANT_ENV, "platform");

        let (state, calls) = counting_state();
        let router = task_router(state.clone());
        let subscribers = state.core.events.subscriber_count();
        let pa = jwt_with_roles("platform", "ops", vec!["PLATFORM_ADMIN"]);
        let tenant_a = IsolationClaims::from_verified("tenant-a", "project-a", "actor-a").unwrap();
        let task_a = state
            .core
            .init_task_with_claims("tenant a task", None, None, None, None, &tenant_a)
            .await
            .unwrap();
        // An existing node in the admin's own scope that is not a Task.
        let not_a_task = "iri://node/platform-ops-document";
        state
            .core
            .blackboard
            .write_node(
                not_a_task,
                &json!({"@id": not_a_task, "@type": "Document", "tenant_id": "platform", "project_id": "ops"})
                    .to_string(),
                &state.core.config,
            )
            .unwrap();
        assert!(state.core.read_node(not_a_task).await.unwrap().is_some());

        let missing = post_json(
            &router,
            "/api/v1/tasks/stream",
            Some(&pa),
            json!({"prompt": "go", "task_iri": "iri://task/missing"}),
        )
        .await;
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        let missing = to_bytes(missing.into_body(), 1024 * 1024).await.unwrap();
        for task_iri in [task_a.as_str(), not_a_task] {
            let response = post_json(
                &router,
                "/api/v1/tasks/stream",
                Some(&pa),
                json!({"prompt": "go", "task_iri": task_iri}),
            )
            .await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{task_iri}");
            let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
            assert_eq!(body, missing, "{task_iri}");
        }
        assert_eq!(state.core.events.subscriber_count(), subscribers);
        assert_eq!(
            executor_calls(&calls),
            0,
            "platform admin must not execute other scopes"
        );

        // The admin can still stream a task in its own scope.
        let response = post_json(
            &router,
            "/api/v1/tasks",
            Some(&pa),
            json!({"user_input": "platform task"}),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let own_task = serde_json::from_slice::<Value>(&body).unwrap()["task_iri"]
            .as_str()
            .unwrap()
            .to_string();
        let own = post_json(
            &router,
            "/api/v1/tasks/stream",
            Some(&pa),
            json!({"prompt": "go", "task_iri": own_task}),
        )
        .await;
        assert_eq!(own.status(), StatusCode::OK);
        for _ in 0..50 {
            if executor_calls(&calls) == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(executor_calls(&calls), 1);
        drop(own);

        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
        restore_env(
            crate::api::http::iam::PLATFORM_ADMIN_TENANT_ENV,
            saved_pa_tenant,
        );
    }

    #[tokio::test]
    async fn task_list_requires_claims_and_never_exposes_other_scopes() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let saved_mode = std::env::var_os("AGENTOS_AUTH_MODE");
        let saved_secret = std::env::var_os("AGENTOS_JWT_SECRET");
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        std::env::set_var(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long",
        );

        let state = test_state();
        let tenant_a = IsolationClaims::from_verified("tenant-a", "project-a", "actor-a").unwrap();
        let tenant_b = IsolationClaims::from_verified("tenant-b", "project-a", "actor-b").unwrap();
        let tenant_a_task = state
            .core
            .init_task_with_claims("task for tenant a", None, None, None, None, &tenant_a)
            .await
            .unwrap();
        let tenant_b_task = state
            .core
            .init_task_with_claims("task for tenant b", None, None, None, None, &tenant_b)
            .await
            .unwrap();
        // Legacy records without a full verified scope must not be enumerable.
        state
            .core
            .init_task_with_tenant("legacy task", None, None, None, None, Some("tenant-a"))
            .await
            .unwrap();

        let router = Router::new()
            .route("/api/v1/tasks", get(list_tasks_handler))
            .with_state(state);

        let (status, _) = get_tasks(&router, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, response) = get_tasks(&router, Some(&jwt("tenant-a", "project-a"))).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(response["count"], 1);
        let tasks = response["tasks"].as_array().unwrap();
        assert_eq!(tasks[0]["id"], tenant_a_task);
        assert_eq!(tasks[0]["iri"], tenant_a_task);
        assert_ne!(tasks[0]["iri"], tenant_b_task);
        assert!(tasks[0]["created_at"].is_string());
        assert!(tasks[0]["interrupt_status"].is_null());
        assert!(tasks[0]["approval_status"].is_null());
        assert!(
            !response.to_string().contains(&tenant_b_task),
            "cross-tenant task IRI leaked in response"
        );

        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    #[tokio::test]
    async fn task_detail_and_trends_require_claims_and_never_expose_other_scopes() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let saved_mode = std::env::var_os("AGENTOS_AUTH_MODE");
        let saved_secret = std::env::var_os("AGENTOS_JWT_SECRET");
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        std::env::set_var(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long",
        );

        let state = test_state();
        let tenant_a_task = "task-a".to_string();
        let tenant_b_task = "task-b".to_string();
        for (task_iri, tenant_id) in [
            (tenant_a_task.as_str(), "tenant-a"),
            (tenant_b_task.as_str(), "tenant-b"),
        ] {
            state
                .core
                .blackboard
                .write_node(
                    task_iri,
                    &json!({
                        "@id": task_iri,
                        "@type": "Task",
                        "tenant_id": tenant_id,
                        "project_id": "project-a",
                        "status": "queued"
                    })
                    .to_string(),
                    &state.core.config,
                )
                .unwrap();
        }
        let checkpoint = |task_iri: &str| {
            json!({
                "checkpoint_iri": format!("iri://checkpoint/test/{}", uuid::Uuid::new_v4()),
                "task_iri": task_iri,
                "name": "step_complete_test",
                "node_count": 0,
                "total_size_bytes": 0,
                "created_at": jiff::Timestamp::now().strftime("%Y-%m-%dT%H:%M:%S%.f%:z").to_string(),
                "tags": [],
                "nodes_json": "[]",
                "session_messages_json": "[]",
                "agent_state_json": "{}"
            })
            .to_string()
        };
        state
            .core
            .l0_store
            .store("iri://checkpoint/test/a", &checkpoint(&tenant_a_task))
            .unwrap();
        state
            .core
            .l0_store
            .store("iri://checkpoint/test/b", &checkpoint(&tenant_b_task))
            .unwrap();

        let router = Router::new()
            .route("/api/v1/tasks/trends", get(list_task_trends_handler))
            .route("/api/v1/tasks/:task_iri", get(get_task_handler))
            .route(
                "/api/v1/tasks/:task_iri/status",
                get(get_realtime_status_handler),
            )
            .route(
                "/api/v1/tasks/:task_iri/details",
                get(get_execution_details_handler),
            )
            .with_state(state);
        let tenant_a_token = jwt("tenant-a", "project-a");
        let request = |uri: String, token: Option<&str>| {
            let mut request = Request::builder().method("GET").uri(uri);
            if let Some(token) = token {
                request = request.header("authorization", format!("Bearer {token}"));
            }
            request.body(Body::empty()).unwrap()
        };

        for uri in [
            format!("/api/v1/tasks/{tenant_a_task}"),
            format!("/api/v1/tasks/{tenant_a_task}/status"),
            format!("/api/v1/tasks/{tenant_a_task}/details"),
            "/api/v1/tasks/trends".to_string(),
        ] {
            assert_eq!(
                router
                    .clone()
                    .oneshot(request(uri, None))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::UNAUTHORIZED
            );
        }

        for suffix in ["", "/status", "/details"] {
            let response = router
                .clone()
                .oneshot(request(
                    format!("/api/v1/tasks/{tenant_b_task}{suffix}"),
                    Some(&tenant_a_token),
                ))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            assert!(!String::from_utf8_lossy(&body).contains(&tenant_b_task));
        }

        let response = router
            .clone()
            .oneshot(request(
                format!("/api/v1/tasks/{tenant_a_task}/details"),
                Some(&tenant_a_token),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let response = router
            .oneshot(request(
                "/api/v1/tasks/trends".to_string(),
                Some(&tenant_a_token),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert!(!String::from_utf8_lossy(&body).contains(&tenant_b_task));

        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    fn hs256_env() -> (Option<std::ffi::OsString>, Option<std::ffi::OsString>) {
        let saved_mode = std::env::var_os("AGENTOS_AUTH_MODE");
        let saved_secret = std::env::var_os("AGENTOS_JWT_SECRET");
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        std::env::set_var(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long",
        );
        (saved_mode, saved_secret)
    }

    fn bus_event(event_type: &str, source: &str) -> crate::core::event_bus::Event {
        use crate::core::event_bus::{Event, EventPriority};
        Event {
            event_id: "evt".into(),
            task_iri: "iri://task/t".into(),
            event_type: event_type.into(),
            source_agent_iri: source.into(),
            payload: "{}".into(),
            payload_json_ld: String::new(),
            timestamp: jiff::Timestamp::now(),
            sequence: 1,
            type_mask: 0,
            priority: EventPriority::Normal,
        }
    }

    async fn rendered_sse(event: axum::response::sse::Event) -> String {
        let response = axum::response::sse::Sse::new(tokio_stream::once(Ok::<
            _,
            std::convert::Infallible,
        >(event)))
        .into_response();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn external_source_display_events_do_not_change_ui_phase() {
        assert!(
            convert_event_to_sse(&bus_event("ACT_COMPLETED", "external:http:mallory")).is_none()
        );
        assert!(convert_event_to_sse(&bus_event("LLM_CONTENT", "external:http:mallory")).is_none());
        assert!(
            convert_event_to_sse(&bus_event("EXECUTION_ERROR", "external:http:mallory")).is_none()
        );
        let internal = convert_event_to_sse(&bus_event("ACT_COMPLETED", "AA"))
            .expect("executor ACT_COMPLETED is a phase change");
        let body = rendered_sse(internal).await;
        assert!(body.contains("event: phase_change"), "{body}");
        assert!(body.contains("\"to_phase\":\"completed\""), "{body}");
        assert!(body.contains("\"source\":\"AA\""), "{body}");
    }

    #[tokio::test]
    async fn created_tasks_store_the_actor_id_not_the_body_user_id() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();
        let state = test_state();
        let router = Router::new()
            .route("/api/v1/tasks", post(create_task_handler))
            .route("/api/v1/tasks/stream", post(stream_task_handler))
            .with_state(state.clone());
        let token = jwt("tenant-a", "project-a");
        let created = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/tasks")
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "user_input": "hello",
                            "user_id": "someone-else",
                            "tenant_id": "tenant-a",
                            "project_id": "project-a",
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(created.status(), StatusCode::CREATED);
        let created_body: Value =
            serde_json::from_slice(&to_bytes(created.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        let iri = created_body["task_iri"].as_str().unwrap();
        let node = state.core.read_node(iri).await.unwrap().unwrap();
        let stored: Value = serde_json::from_str(&node.json_ld).unwrap();
        assert_eq!(stored["user_id"], "test-user");

        let streamed = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/tasks/stream")
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(Body::from(json!({"prompt": "streamed hello"}).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(streamed.status(), StatusCode::OK);
        let streamed_body = to_bytes(streamed.into_body(), usize::MAX).await.unwrap();
        let streamed_text = String::from_utf8_lossy(&streamed_body);
        let stream_iri = streamed_text
            .split("\"task_iri\":\"")
            .nth(1)
            .and_then(|rest| rest.split('"').next())
            .expect("stream announces a task_iri");
        let stream_node = state.core.read_node(stream_iri).await.unwrap().unwrap();
        let stream_stored: Value = serde_json::from_str(&stream_node.json_ld).unwrap();
        assert_eq!(stream_stored["user_id"], "test-user");

        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    fn encode_path_segment(value: &str) -> String {
        let mut encoded = String::new();
        for byte in value.bytes() {
            match byte {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    encoded.push(byte as char);
                }
                _ => encoded.push_str(&format!("%{byte:02X}")),
            }
        }
        encoded
    }

    async fn get_at(router: &Router, uri: &str, token: Option<&str>) -> (StatusCode, Value) {
        let mut request = Request::builder().method("GET").uri(uri);
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let response = router
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        (
            status,
            serde_json::from_slice(&body)
                .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&body).into_owned()})),
        )
    }

    fn read_router(state: Arc<AppState>) -> Router {
        Router::new()
            .route("/api/v1/tasks", get(list_tasks_handler))
            .route("/api/v1/tasks/:task_iri", get(get_task_handler))
            .with_state(state)
    }

    fn scheduler_for(core: &SemanticCore) -> crate::memory::scheduler::MemoryScheduler {
        let bus = std::sync::Arc::new(crate::memory::MemoryBus::new(core.events.clone()));
        let consistency = std::sync::Arc::new(crate::memory::ConsistencyEngine::new(
            bus.clone(),
            core.l0_store.clone(),
            core.blackboard.clone(),
            core.projection.clone(),
        ));
        crate::memory::scheduler::MemoryScheduler::new(
            core.l0_store.clone(),
            core.blackboard.clone(),
            core.projection.clone(),
            consistency,
            bus,
        )
    }

    fn core_on_blackboard(
        blackboard: std::sync::Arc<Blackboard>,
        l0_path: &std::path::Path,
    ) -> SemanticCore {
        let l0_store = std::sync::Arc::new(
            crate::memory::L0Store::new(l0_path.to_str().expect("utf-8 l0 path")).unwrap(),
        );
        let config = CoreConfig {
            l0_storage_path: l0_path.to_string_lossy().into_owned(),
            enable_metrics: false,
            ..CoreConfig::default()
        };
        SemanticCore {
            projection: std::sync::Arc::new(crate::memory::ProjectionEngine::new(
                blackboard.clone(),
                config.max_projection_size,
            )),
            blackboard,
            skills: std::sync::Arc::new(crate::tools::skill_registry::SkillRegistry::new()),
            events: std::sync::Arc::new(crate::core::EventBus::new(config.event_buffer_size)),
            validation: std::sync::Arc::new(crate::core::validation::ValidationEngine::new(
                config.max_node_size,
            )),
            checkpoints: std::sync::Arc::new(crate::core::CheckpointManager::with_persistence(
                l0_store.clone(),
            )),
            l0_store,
            config,
        }
    }

    fn state_from_core(core: std::sync::Arc<SemanticCore>) -> Arc<AppState> {
        let gateway = Arc::new(
            UnifiedGateway::new(&GatewaySettings {
                base_url: "http://localhost".into(),
                api_key: String::new(),
                default_model: "test-model".into(),
                timeout_seconds: 30,
                max_retries: 1,
                retry_base_ms: 500,
                use_responses_api: false,
                model_mapping: std::collections::HashMap::new(),
            })
            .unwrap(),
        );
        Arc::new(AppState {
            core,
            gateway,
            kg_store: Arc::new(oxigraph::store::Store::new().unwrap()),
            config_info: Arc::new(tokio::sync::RwLock::new(json!({}))),
            agents_info: json!({}),
            mcp_servers: Arc::new(tokio::sync::RwLock::new(vec![])),
            user_agents: Arc::new(tokio::sync::RwLock::new(vec![])),
            prompts: Arc::new(PromptRegistry::new()),
            kb_categories: Arc::new(tokio::sync::RwLock::new(vec![])),
            knowledge_bases: Arc::new(tokio::sync::RwLock::new(vec![])),
            knowledge_packs: Arc::new(tokio::sync::RwLock::new(vec![])),
            vector_store: Arc::new(arc_swap::ArcSwapOption::empty()),
            blob_store: None,
            task_executor: None,
            batch_manager: None,
            api_clients: Arc::new(tokio::sync::RwLock::new(vec![])),
            api_keys: Arc::new(tokio::sync::RwLock::new(vec![])),
            api_usage: Arc::new(ApiUsageState::default()),
            online_corpus_jobs: Arc::new(tokio::sync::RwLock::new(vec![])),
            online_corpus_queue_capacity: 10,
            invocations: crate::api::http::invocations::InvocationsRuntime::unavailable(),
            shutdown: tokio_util::sync::CancellationToken::new(),
        })
    }

    fn task_iris_of(body: &Value) -> Vec<String> {
        body["tasks"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .filter_map(|task| task["task_iri"].as_str().map(str::to_owned))
            .collect()
    }

    /// #372: completion must not delete the task from the persistent graph, and
    /// the invocation's `task_iri` must still resolve for the owning scope only.
    #[tokio::test]
    async fn completed_task_stays_in_the_kg_and_resolves_for_its_scope_only() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();

        let state = test_state();
        let owner = IsolationClaims::from_verified("tenant-a", "project-a", "actor-a").unwrap();
        let other = IsolationClaims::from_verified("tenant-b", "project-b", "actor-b").unwrap();
        let task_a = state
            .core
            .init_task_with_claims("alpha-work-product", None, None, None, None, &owner)
            .await
            .unwrap();
        let task_b = state
            .core
            .init_task_with_claims("beta-secret-product", None, None, None, None, &other)
            .await
            .unwrap();

        let l0_dir = tempfile::tempdir().unwrap();
        let tenant_l0 =
            crate::memory::L0Store::new(l0_dir.path().join("tenant").to_str().unwrap()).unwrap();
        scheduler_for(&state.core)
            .on_task_complete(&task_a, &tenant_l0)
            .await
            .expect("completion archives the task instead of deleting it");

        state.core.blackboard.flush_oxigraph();
        let triples = state
            .core
            .blackboard
            .query_with_bindings(
                "SELECT ?p WHERE { ?s ?p ?o }",
                &[("s", ScopeTerm::Iri(&task_a))],
            )
            .expect("oxigraph query");
        assert!(
            !triples.is_empty(),
            "completion must not delete the task from the persistent KG"
        );
        let archived = state
            .core
            .blackboard
            .query_with_bindings(
                "SELECT ?json WHERE { GRAPH <https://wildagentos.org/graph/task-archive> { ?s <https://wildagentos.org/prop/jsonLd> ?json } }",
                &[("s", ScopeTerm::Iri(&task_a))],
            )
            .expect("archive query");
        assert!(
            !archived.is_empty(),
            "completion must keep a read-only archive of the task"
        );

        let router = read_router(state.clone());
        let owner_token = jwt("tenant-a", "project-a");
        let other_token = jwt("tenant-b", "project-b");
        let other_project_token = jwt("tenant-a", "project-b");
        let task_a_uri = format!("/api/v1/tasks/{}", encode_path_segment(&task_a));

        let (status, body) = get_at(&router, &task_a_uri, Some(&owner_token)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let record: Value =
            serde_json::from_str(body["node"]["json_ld"].as_str().expect("json_ld")).unwrap();
        assert_eq!(record["status"], "completed");
        assert_eq!(record["read_only"], true);
        assert_eq!(record["tenant_id"], "tenant-a");
        assert_eq!(record["project_id"], "project-a");
        assert_eq!(record["user_input"], "alpha-work-product");

        let (status, body) = get_at(&router, &task_a_uri, Some(&other_token)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(!body.to_string().contains("alpha-work-product"));
        assert!(!body.to_string().contains(&task_a));

        let (status, body) = get_at(&router, &task_a_uri, Some(&other_project_token)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(!body.to_string().contains("alpha-work-product"));

        let (status, body) = get_at(&router, "/api/v1/tasks", Some(&owner_token)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let listed = task_iris_of(&body);
        assert!(listed.contains(&task_a), "{body}");
        assert!(!listed.contains(&task_b), "{body}");
        assert!(!body.to_string().contains("beta-secret-product"));
        assert_eq!(body["tasks"][0]["status"], "completed");

        let (status, body) = get_at(&router, "/api/v1/tasks", Some(&other_token)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let listed = task_iris_of(&body);
        assert!(listed.contains(&task_b), "{body}");
        assert!(!listed.contains(&task_a), "{body}");
        assert!(!body.to_string().contains("alpha-work-product"));

        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    /// #432: a new process state opened on the same KG must list and get the
    /// owning scope's tasks, including one that already completed, and no others.
    #[tokio::test]
    async fn tasks_rehydrate_from_the_same_kg_after_restart_for_the_owning_scope_only() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();

        let dir = tempfile::tempdir().unwrap();
        let kg_path = dir.path().join("kg");
        let l0_path = dir.path().join("l0");
        std::fs::create_dir_all(&l0_path).unwrap();
        let task_a;
        let task_b;
        {
            let store = std::sync::Arc::new(oxigraph::store::Store::open(&kg_path).unwrap());
            let blackboard = std::sync::Arc::new(Blackboard::with_store(store).unwrap());
            let core = std::sync::Arc::new(core_on_blackboard(blackboard, &l0_path));
            let owner = IsolationClaims::from_verified("tenant-a", "project-a", "actor-a").unwrap();
            let other = IsolationClaims::from_verified("tenant-b", "project-b", "actor-b").unwrap();
            task_a = core
                .init_task_with_claims("alpha-kept", None, None, None, None, &owner)
                .await
                .unwrap();
            task_b = core
                .init_task_with_claims("beta-kept", None, None, None, None, &other)
                .await
                .unwrap();
            let tenant_l0 =
                crate::memory::L0Store::new(dir.path().join("tenant-l0").to_str().unwrap())
                    .unwrap();
            scheduler_for(&core)
                .on_task_complete(&task_a, &tenant_l0)
                .await
                .unwrap();
            core.blackboard.flush_oxigraph();
        }

        let store = std::sync::Arc::new(oxigraph::store::Store::open(&kg_path).unwrap());
        let blackboard = std::sync::Arc::new(Blackboard::with_store(store).unwrap());
        let state = state_from_core(std::sync::Arc::new(core_on_blackboard(
            blackboard, &l0_path,
        )));
        let router = read_router(state);
        let owner_token = jwt("tenant-a", "project-a");
        let other_token = jwt("tenant-b", "project-b");
        let other_project_token = jwt("tenant-a", "project-b");

        let (status, body) = get_at(&router, "/api/v1/tasks", Some(&owner_token)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["count"], 1, "{body}");
        let listed = task_iris_of(&body);
        assert_eq!(listed, vec![task_a.clone()], "{body}");
        assert!(!body.to_string().contains("beta-kept"));
        assert!(!body.to_string().contains(&task_b));

        let (status, body) = get_at(&router, "/api/v1/tasks", Some(&other_token)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["count"], 1, "{body}");
        let listed = task_iris_of(&body);
        assert_eq!(listed, vec![task_b.clone()], "{body}");
        assert_eq!(body["tasks"][0]["status"], "pending");
        assert!(!body.to_string().contains("alpha-kept"));

        let (status, body) = get_at(&router, "/api/v1/tasks", Some(&other_project_token)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["count"], 0, "{body}");
        assert!(!body.to_string().contains(&task_a));
        assert!(!body.to_string().contains(&task_b));

        let task_a_uri = format!("/api/v1/tasks/{}", encode_path_segment(&task_a));
        let task_b_uri = format!("/api/v1/tasks/{}", encode_path_segment(&task_b));
        let (status, body) = get_at(&router, &task_a_uri, Some(&owner_token)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let record: Value =
            serde_json::from_str(body["node"]["json_ld"].as_str().expect("json_ld")).unwrap();
        assert_eq!(record["status"], "completed");
        assert_eq!(record["tenant_id"], "tenant-a");
        assert_eq!(record["project_id"], "project-a");

        let (status, body) = get_at(&router, &task_a_uri, Some(&other_token)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(!body.to_string().contains("alpha-kept"));

        let (status, body) = get_at(&router, &task_b_uri, Some(&other_token)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let record: Value =
            serde_json::from_str(body["node"]["json_ld"].as_str().expect("json_ld")).unwrap();
        assert_eq!(record["status"], "pending");
        assert_eq!(record["tenant_id"], "tenant-b");
        assert_eq!(record["project_id"], "project-b");

        let (status, body) = get_at(&router, &task_b_uri, Some(&owner_token)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(!body.to_string().contains("beta-kept"));

        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    /// Archived and other terminal records cannot be re-run or written. The
    /// write routes answer with the same 404 they use for a missing task.
    #[tokio::test]
    async fn poc434_archived_record_is_not_writable_or_rerunnable() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();

        let state = test_state();
        let owner = IsolationClaims::from_verified("tenant-a", "project-a", "actor-a").unwrap();
        let task_a = state
            .core
            .init_task_with_claims("alpha-work-product", None, None, None, None, &owner)
            .await
            .unwrap();
        let task_live = state
            .core
            .init_task_with_claims("still-running", None, None, None, None, &owner)
            .await
            .unwrap();
        let l0_dir = tempfile::tempdir().unwrap();
        let tenant_l0 =
            crate::memory::L0Store::new(l0_dir.path().join("tenant").to_str().unwrap()).unwrap();
        let scheduler = scheduler_for(&state.core);
        scheduler
            .on_task_complete(&task_a, &tenant_l0)
            .await
            .expect("first completion archives the task");
        let again = scheduler.on_task_complete(&task_a, &tenant_l0).await;
        assert!(
            again.is_err(),
            "scheduler must reject a second completion of an archived task"
        );
        let context = scheduler
            .on_context_request(AgentRole::Plan, &task_a, Some(&owner))
            .await;
        assert!(
            context.is_err(),
            "scheduler must not serve context for an archived task"
        );

        let router = Router::new()
            .route("/api/v1/tasks", get(list_tasks_handler))
            .route("/api/v1/tasks/stream", post(stream_task_handler))
            .route("/api/v1/tasks/:task_iri", get(get_task_handler))
            .route("/api/v1/nodes", post(write_node_handler))
            .route("/api/v1/events", post(emit_event_handler))
            .with_state(state.clone());
        let token = jwt("tenant-a", "project-a");
        let task_uri = format!("/api/v1/tasks/{}", encode_path_segment(&task_a));

        let (status, body) = response_json(
            post_json(
                &router,
                "/api/v1/tasks/stream",
                Some(&token),
                json!({"prompt": "run it again", "task_iri": task_a}),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["error"], "not found");
        assert!(!body.to_string().contains("started"));

        let (status, body) = response_json(
            post_json(
                &router,
                "/api/v1/nodes",
                Some(&token),
                json!({"task_iri": task_a, "json_ld": r#"{"@type":"Note","note":"mutated"}"#}),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["error"], "task not found");

        let (status, body) = response_json(
            post_json(
                &router,
                "/api/v1/events",
                Some(&token),
                json!({"task_iri": task_a, "event_type": "CUSTOM", "note": "mutated"}),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["error"], "task not found");

        let (status, body) = get_at(&router, &task_uri, Some(&token)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let record: Value =
            serde_json::from_str(body["node"]["json_ld"].as_str().expect("json_ld")).unwrap();
        assert_eq!(record["status"], "completed");
        assert_eq!(record["read_only"], true);
        assert_eq!(record["user_input"], "alpha-work-product");
        assert!(!record.to_string().contains("mutated"));

        let (status, live_body) = response_json(
            post_json(
                &router,
                "/api/v1/nodes",
                Some(&token),
                json!({"task_iri": task_live, "json_ld": r#"{"@type":"Note"}"#}),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{live_body}");

        let failed = serde_json::json!({
            "@id": task_live,
            "@type": "Task",
            "tenant_id": "tenant-a",
            "project_id": "project-a",
            "status": "failed",
            "user_input": "still-running",
            "created_at": "2026-01-02T03:04:05Z"
        });
        state
            .core
            .blackboard
            .write_node(&task_live, &failed.to_string(), &state.core.config)
            .unwrap();
        let (status, body) = response_json(
            post_json(
                &router,
                "/api/v1/tasks/stream",
                Some(&token),
                json!({"prompt": "retry", "task_iri": task_live}),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["error"], "not found");
        let (status, body) = response_json(
            post_json(
                &router,
                "/api/v1/events",
                Some(&token),
                json!({"task_iri": task_live, "event_type": "CUSTOM"}),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["error"], "task not found");

        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    /// A client node labeled Task, carrying another scope's tenant and project,
    /// must not show up in that scope's task list.
    #[tokio::test]
    async fn client_written_child_task_does_not_appear_in_the_other_scope() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();

        let state = test_state();
        let owner = IsolationClaims::from_verified("tenant-a", "project-a", "actor-a").unwrap();
        let task = state
            .core
            .init_task_with_claims("owner-prompt", None, None, None, None, &owner)
            .await
            .unwrap();
        let router = Router::new()
            .route("/api/v1/tasks", get(list_tasks_handler))
            .route("/api/v1/nodes", post(write_node_handler))
            .with_state(state);
        let owner_token = jwt("tenant-a", "project-a");
        let victim_token = jwt("tenant-b", "project-b");
        let planted = serde_json::json!({
            "@type": "Task",
            "tenant_id": "tenant-b",
            "project_id": "project-b",
            "status": "pending",
            "user_input": "planted-prompt"
        })
        .to_string();
        let (status, body) = response_json(
            post_json(
                &router,
                "/api/v1/nodes",
                Some(&owner_token),
                json!({"task_iri": task, "json_ld": planted}),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let child_iri = body["node_iri"].as_str().unwrap_or("").to_string();
        assert!(child_iri.contains("/node_"), "{body}");

        let (status, body) = get_at(&router, "/api/v1/tasks", Some(&victim_token)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["count"], 0, "{body}");
        let rendered = body.to_string();
        assert!(!rendered.contains("planted-prompt"));
        assert!(!rendered.contains(&child_iri));

        let (status, body) = get_at(&router, "/api/v1/tasks", Some(&owner_token)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let listed = task_iris_of(&body);
        assert_eq!(listed, vec![task]);
        assert!(!body.to_string().contains("planted-prompt"));

        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    async fn response_json(response: axum::response::Response) -> (StatusCode, Value) {
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        (
            status,
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).into_owned()})),
        )
    }

    fn restore_env(name: &str, previous: Option<std::ffi::OsString>) {
        if let Some(value) = previous {
            std::env::set_var(name, value);
        } else {
            std::env::remove_var(name);
        }
    }

    // Acceptance coverage for `POST /api/v1/tasks/{task_id}/cancel`:
    //
    // * A running stream task changes to `cancelled`, the SSE body contains
    //   one `task.cancelled` frame (`task_id`, `reason`, `ts`), and the audit
    //   log gains exactly one `task.cancel` line with `result=cancelled`.
    // * Cancelling that task again returns the same status, writes
    //   `already_cancelled`, and does not publish a second bus event.
    // * A completed task returns `completed` and is not rewritten.
    // * Another tenant's token and a missing id return the same 404 bytes.
    // * No token is 401, before the body is interpreted as a scope.
    // * `reason` longer than 512 scalars is 400 `reason_too_long`.
    // * A non-string `reason` is 400 `invalid_reason`.
    // * Body and query `tenant_id` / `project_id` do not select the task.
    // * List and status readers echo `cancelled` and an unknown status
    //   string without treating it as a parse failure.
    //
    // The audit file is redirected with `AGENTOS_DATA_DIR` because
    // `append_audit` is process-global. The guard below restores the
    // previous directory even if an assertion panics.
    /// Points `AGENTOS_DATA_DIR` at a private directory for the audit log.
    ///
    /// Restores the previous value on drop, including when a test panics.
    /// Callers hold `TEST_ENV_LOCK` so no other test reads the variable.
    struct AuditDir {
        previous: Option<std::ffi::OsString>,
        dir: tempfile::TempDir,
    }

    impl AuditDir {
        fn new() -> Self {
            let dir = tempfile::tempdir().expect("audit dir");
            let previous = std::env::var_os("AGENTOS_DATA_DIR");
            std::env::set_var("AGENTOS_DATA_DIR", dir.path());
            Self { previous, dir }
        }

        fn lines(&self) -> Vec<Value> {
            let path = self.dir.path().join("api_audit.jsonl");
            let raw = std::fs::read_to_string(path).unwrap_or_default();
            raw.lines()
                .filter(|line| !line.is_empty())
                .map(|line| serde_json::from_str(line).expect("audit json"))
                .collect()
        }
    }

    impl Drop for AuditDir {
        fn drop(&mut self) {
            restore_env("AGENTOS_DATA_DIR", self.previous.take());
        }
    }

    /// Executor that stays inside `execute` until the cancel token fires.
    struct HoldExecutor;

    #[async_trait::async_trait]
    impl crate::api::http::TaskExecutor for HoldExecutor {
        async fn execute(
            &self,
            spec: crate::api::http::TaskExecSpec,
        ) -> crate::api::http::TaskOutcome {
            // The cancel route cancels this token. Returning `cancelled`
            // matches the executor contract: no second terminal event.
            spec.cancellation.cancelled().await;
            crate::api::http::TaskOutcome::cancelled(None)
        }
    }

    fn hold_state() -> Arc<AppState> {
        let mut state = Arc::try_unwrap(test_state()).ok().expect("unique state");
        state.task_executor = Some(Arc::new(HoldExecutor));
        Arc::new(state)
    }

    fn cancel_router(state: Arc<AppState>) -> Router {
        Router::new()
            .route(
                "/api/v1/tasks/:task_id/cancel",
                post(crate::api::http::task_cancel::cancel_task_handler).layer(
                    axum::extract::DefaultBodyLimit::max(
                        crate::api::http::task_cancel::CANCEL_BODY_MAX_BYTES,
                    ),
                ),
            )
            .route("/api/v1/tasks/stream", post(stream_task_handler))
            .route("/api/v1/tasks", get(list_tasks_handler))
            .route("/api/v1/tasks/:task_iri", get(get_task_handler))
            .route(
                "/api/v1/tasks/:task_iri/status",
                get(get_realtime_status_handler),
            )
            .with_state(state)
    }

    fn cancel_uri(task_iri: &str) -> String {
        format!("/api/v1/tasks/{}/cancel", encode_path_segment(task_iri))
    }

    async fn owned_task(state: &AppState, tenant: &str, project: &str, input: &str) -> String {
        let claims = IsolationClaims::from_verified(tenant, project, "actor").unwrap();
        state
            .core
            .init_task_with_claims(input, None, None, Some("test-user"), None, &claims)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn cancel_running_task_emits_one_termination_event_and_one_audit() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();
        let _audit = AuditDir::new();
        let state = hold_state();
        let router = cancel_router(state.clone());
        let token = jwt("tenant-a", "project-a");
        let task = owned_task(&state, "tenant-a", "project-a", "keep going").await;
        let stream_router = router.clone();
        let stream_task = task.clone();
        let stream_token = token.clone();
        // The body is read on this task. Cancel runs only after the handler
        // has subscribed and registered the run token (`has_run`).
        let stream = tokio::spawn(async move {
            let response = stream_router
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/v1/tasks/stream")
                        .header("authorization", format!("Bearer {stream_token}"))
                        .header("content-type", "application/json")
                        .body(Body::from(
                            json!({"prompt": "keep going", "task_iri": stream_task}).to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            (status, String::from_utf8(bytes.to_vec()).unwrap())
        });
        // `has_run` flips only after the handler has subscribed and stored
        // the token. Cancelling earlier would set the stop flag and then
        // the handler would register a fresh, uncancelled token.
        let ready = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !state.core.events.has_run(&task) {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(ready.is_ok(), "stream did not register the run");
        let response = post_json(
            &router,
            &cancel_uri(&task),
            Some(&token),
            json!({"reason": "operator stop", "tenant_id": "ignored", "project_id": "ignored"}),
        )
        .await;
        let (status, body) = response_json(response).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["task_id"], task);
        assert_eq!(body["status"], "cancelled");
        let (stream_status, sse) = tokio::time::timeout(std::time::Duration::from_secs(5), stream)
            .await
            .expect("stream timed out")
            .unwrap();
        assert_eq!(stream_status, StatusCode::OK, "{sse}");
        assert!(sse.contains("event: task.cancelled"), "{sse}");
        assert!(sse.contains(&format!("\"task_id\":\"{task}\"")), "{sse}");
        assert!(sse.contains("\"reason\":\"operator stop\""), "{sse}");
        assert!(sse.contains("\"ts\":"), "{sse}");
        assert!(!sse.contains("event: task_completed"), "{sse}");
        assert!(!sse.contains("event: task_failed"), "{sse}");
        let audits = _audit.lines();
        assert_eq!(audits.len(), 1, "{audits:?}");
        assert_eq!(audits[0]["action"], "task.cancel");
        assert_eq!(audits[0]["sub"], "test-user");
        assert_eq!(audits[0]["tenant_id"], "tenant-a");
        assert_eq!(audits[0]["project_id"], "project-a");
        assert_eq!(audits[0]["task_id"], task);
        assert_eq!(audits[0]["reason"], "operator stop");
        assert_eq!(audits[0]["result"], "cancelled");
        let child = format!("{task}/node_after_cancel");
        let write = state.core.blackboard.write_node(
            &child,
            r#"{"@type":"Note","summary":"too late"}"#,
            &state.core.config,
        );
        assert!(
            write.is_err(),
            "a closed task must reject later node writes"
        );
        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    #[tokio::test]
    async fn repeat_cancel_keeps_cancelled_and_does_not_emit_again() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();
        let audit = AuditDir::new();
        let state = test_state();
        let router = cancel_router(state.clone());
        let token = jwt("tenant-a", "project-a");
        let task = owned_task(&state, "tenant-a", "project-a", "once").await;
        let first = post_json(&router, &cancel_uri(&task), Some(&token), json!({})).await;
        let (status, body) = response_json(first).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "cancelled");
        let mut rx = state.core.events.subscribe();
        let second = post_json(
            &router,
            &format!("{}?tenant_id=other&project_id=other", cancel_uri(&task)),
            Some(&token),
            json!({"reason": "again"}),
        )
        .await;
        let (status, body) = response_json(second).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "cancelled");
        assert!(
            rx.try_recv().is_err(),
            "a second cancel must not publish another termination event"
        );
        let audits = audit.lines();
        assert_eq!(audits.len(), 2, "{audits:?}");
        assert_eq!(audits[1]["result"], "already_cancelled");
        assert_eq!(audits[1]["reason"], "again");
        let (status, listed) = get_at(&router, "/api/v1/tasks", Some(&token)).await;
        assert_eq!(status, StatusCode::OK, "{listed}");
        let row = listed["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["task_iri"] == task)
            .expect("cancelled task stays listed");
        assert_eq!(row["status"], "cancelled");
        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    #[tokio::test]
    async fn cancel_of_completed_task_returns_the_stored_status() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();
        let audit = AuditDir::new();
        let state = test_state();
        let router = cancel_router(state.clone());
        let token = jwt("tenant-a", "project-a");
        let task = owned_task(&state, "tenant-a", "project-a", "done").await;
        state
            .core
            .blackboard
            .write_task_terminal_status(&task, "completed", None, None)
            .expect("mark completed");
        state
            .core
            .blackboard
            .archive_completed_task(&task)
            .expect("archive");
        let mut rx = state.core.events.subscribe();
        let response = post_json(&router, &cancel_uri(&task), Some(&token), json!({})).await;
        let (status, body) = response_json(response).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["task_id"], task);
        assert_eq!(body["status"], "completed");
        assert!(rx.try_recv().is_err());
        let stored = state.core.read_node(&task).await.unwrap().unwrap();
        let doc: Value = serde_json::from_str(&stored.json_ld).unwrap();
        assert_eq!(doc["status"], "completed");
        assert_eq!(doc["read_only"], true);
        assert!(doc.get("cancelled_at").is_none());
        let audits = audit.lines();
        assert_eq!(audits.len(), 1, "{audits:?}");
        assert_eq!(audits[0]["result"], "already_completed");
        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    #[tokio::test]
    async fn cancel_hides_other_scopes_and_rejects_missing_tokens() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();
        let _audit = AuditDir::new();
        let state = test_state();
        let router = cancel_router(state.clone());
        let owner = jwt("tenant-a", "project-a");
        let other = jwt("tenant-b", "project-b");
        let task = owned_task(&state, "tenant-a", "project-a", "private").await;
        let missing = post_json(
            &router,
            &cancel_uri("iri://task_missing"),
            Some(&other),
            json!({"reason": "nope"}),
        )
        .await;
        let foreign = post_json(
            &router,
            &cancel_uri(&task),
            Some(&other),
            json!({"reason": "nope"}),
        )
        .await;
        let missing_status = missing.status();
        let foreign_status = foreign.status();
        let missing_body = to_bytes(missing.into_body(), usize::MAX).await.unwrap();
        let foreign_body = to_bytes(foreign.into_body(), usize::MAX).await.unwrap();
        assert_eq!(missing_status, StatusCode::NOT_FOUND);
        assert_eq!(foreign_status, StatusCode::NOT_FOUND);
        // Byte-identical 404s: a foreign task must not be distinguishable
        // from an id that was never created. The body also must not echo
        // the task text.
        assert_eq!(missing_body, foreign_body);
        assert!(!String::from_utf8_lossy(&foreign_body).contains("private"));
        let anonymous = post_json(&router, &cancel_uri(&task), None, json!({})).await;
        assert_eq!(anonymous.status(), StatusCode::UNAUTHORIZED);
        let (status, body) =
            response_json(post_json(&router, &cancel_uri(&task), Some(&owner), json!({})).await)
                .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "cancelled");
        let long = "x".repeat(513);
        let too_long = post_json(
            &router,
            &cancel_uri(&task),
            Some(&owner),
            json!({"reason": long}),
        )
        .await;
        let (status, body) = response_json(too_long).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"], "reason_too_long");
        assert_eq!(body["max_chars"], 512);
        let bad = post_json(
            &router,
            &cancel_uri(&task),
            Some(&owner),
            json!({"reason": 7}),
        )
        .await;
        let (status, body) = response_json(bad).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"], "invalid_reason");
        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    #[tokio::test]
    async fn readers_accept_cancelled_and_unknown_statuses() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();
        let state = test_state();
        let router = cancel_router(state.clone());
        let token = jwt("tenant-a", "project-a");
        let future = owned_task(&state, "tenant-a", "project-a", "future").await;
        let node = state.core.blackboard.read_node(&future).unwrap().unwrap();
        let mut doc: Value = serde_json::from_str(&node.json_ld).unwrap();
        doc["status"] = json!("some-future-status");
        state
            .core
            .blackboard
            .write_node(&future, &doc.to_string(), &state.core.config)
            .expect("unknown status is stored, not rejected");
        let (status, body) = get_at(
            &router,
            &format!("/api/v1/tasks/{}/status", encode_path_segment(&future)),
            Some(&token),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "some-future-status");
        let (status, listed) = get_at(&router, "/api/v1/tasks", Some(&token)).await;
        assert_eq!(status, StatusCode::OK, "{listed}");
        let row = listed["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["task_iri"] == future)
            .unwrap();
        assert_eq!(row["status"], "some-future-status");
        let watch =
            crate::api::http::task_cancel::chat_watch_for_tenant(&state, "tenant-a", Some(&future));
        assert!(watch.is_some());
        assert!(crate::api::http::task_cancel::chat_watch_for_tenant(
            &state,
            "tenant-b",
            Some(&future),
        )
        .is_none());
        assert!(crate::api::http::task_cancel::chat_watch_for_tenant(
            &state,
            "tenant-a",
            Some("iri://task_missing"),
        )
        .is_none());
        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    #[tokio::test]
    async fn task_cancelled_frame_requires_the_kernel_source() {
        use crate::core::event_bus::{
            Event, EventPriority, TASK_CANCELLED_EVENT, TASK_CANCEL_SOURCE,
        };
        let payload = r#"{"task_id":"iri://task_x","reason":"stop","ts":"2026-01-01T00:00:00Z"}"#;
        let kernel = Event {
            event_id: "evt".into(),
            task_iri: "iri://task_x".into(),
            event_type: TASK_CANCELLED_EVENT.into(),
            source_agent_iri: TASK_CANCEL_SOURCE.into(),
            payload: payload.into(),
            payload_json_ld: String::new(),
            timestamp: jiff::Timestamp::now(),
            sequence: 1,
            type_mask: 0,
            priority: EventPriority::Normal,
        };
        let frame = crate::api::http::task_cancel::sse_if_cancel_for(&kernel, "iri://task_x")
            .expect("kernel cancel");
        let body = rendered_sse(frame).await;
        assert!(body.contains("event: task.cancelled"), "{body}");
        assert!(body.contains("\"reason\":\"stop\""), "{body}");
        assert!(body.contains("\"ts\":\"2026-01-01T00:00:00Z\""), "{body}");
        let mut external = kernel;
        external.source_agent_iri = "external:http:caller".into();
        assert!(
            crate::api::http::task_cancel::sse_if_cancel_for(&external, "iri://task_x").is_none()
        );
    }

    async fn post_raw(
        router: &Router,
        uri: &str,
        token: &str,
        body: String,
    ) -> axum::response::Response {
        router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    fn jwt_as(sub: &str, tenant_id: &str, project_id: &str, roles: &[&str]) -> String {
        encode(
            &Header::default(),
            &JwtClaims {
                sub: sub.into(),
                tenant_id: tenant_id.into(),
                project_id: Some(project_id.into()),
                roles: roles.iter().map(|role| (*role).to_string()).collect(),
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
                .expect("non-empty HMAC secret"),
        )
        .unwrap()
    }

    // Access cases for cancel, all compared as response bytes:
    //
    // * A different subject in the same tenant and project, with no DA
    //   role, gets the same 404 as a missing id. The task stays pending,
    //   the bus stays quiet, and the audit file gains no line.
    // * The stored `user_id` (the JWT subject `test-user`) may cancel.
    // * A different subject with the existing `DA` role and an explicit
    //   project may cancel a task it does not own.
    // * That non-owner, asked to cancel an already terminal task, gets
    //   404 again. The stored status stays `completed` and no audit line
    //   is added for the refusal.
    // * The same subject in another project of the same tenant is 404,
    //   matching the missing-id body. Scope is still tenant plus project.
    #[tokio::test]
    async fn cancel_rejects_same_project_non_owner_and_allows_da() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();
        let audit = AuditDir::new();
        let state = test_state();
        let router = cancel_router(state.clone());
        let owner = jwt("tenant-a", "project-a");
        let other = jwt_as("other-user", "tenant-a", "project-a", &[]);
        let admin = jwt_as("admin-user", "tenant-a", "project-a", &["DA"]);
        let other_project = jwt("tenant-a", "project-b");
        let running = owned_task(&state, "tenant-a", "project-a", "still-running").await;
        let mut rx = state.core.events.subscribe();
        let missing = post_json(
            &router,
            &cancel_uri("iri://task_missing"),
            Some(&other),
            json!({}),
        )
        .await;
        let denied = post_json(&router, &cancel_uri(&running), Some(&other), json!({})).await;
        let missing_body = to_bytes(missing.into_body(), usize::MAX).await.unwrap();
        let denied_status = denied.status();
        let denied_body = to_bytes(denied.into_body(), usize::MAX).await.unwrap();
        assert_eq!(denied_status, StatusCode::NOT_FOUND);
        assert_eq!(missing_body, denied_body);
        let cross_project = post_json(
            &router,
            &cancel_uri(&running),
            Some(&other_project),
            json!({}),
        )
        .await;
        let cross_status = cross_project.status();
        let cross_body = to_bytes(cross_project.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(cross_status, StatusCode::NOT_FOUND);
        assert_eq!(missing_body, cross_body);
        let stored = state.core.read_node(&running).await.unwrap().unwrap();
        let doc: Value = serde_json::from_str(&stored.json_ld).unwrap();
        assert_eq!(doc["status"], "pending");
        assert!(rx.try_recv().is_err(), "a refused cancel must not publish");
        assert!(audit.lines().is_empty(), "a refused cancel must not audit");

        let (status, body) =
            response_json(post_json(&router, &cancel_uri(&running), Some(&owner), json!({})).await)
                .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "cancelled");

        let second = owned_task(&state, "tenant-a", "project-a", "admin-stops").await;
        let (status, body) =
            response_json(post_json(&router, &cancel_uri(&second), Some(&admin), json!({})).await)
                .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "cancelled");

        let finished = owned_task(&state, "tenant-a", "project-a", "already-done").await;
        state
            .core
            .blackboard
            .write_task_terminal_status(&finished, "completed", None, None)
            .expect("mark completed");
        state
            .core
            .blackboard
            .archive_completed_task(&finished)
            .expect("archive");
        let before = audit.lines().len();
        let terminal = post_json(&router, &cancel_uri(&finished), Some(&other), json!({})).await;
        let terminal_status = terminal.status();
        let terminal_body = to_bytes(terminal.into_body(), usize::MAX).await.unwrap();
        assert_eq!(terminal_status, StatusCode::NOT_FOUND);
        assert_eq!(missing_body, terminal_body);
        let stored = state.core.read_node(&finished).await.unwrap().unwrap();
        let doc: Value = serde_json::from_str(&stored.json_ld).unwrap();
        assert_eq!(doc["status"], "completed");
        assert_eq!(
            audit.lines().len(),
            before,
            "terminal refusal writes no audit"
        );
        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    // The route limit is 4096 bytes. A valid object of that size is 200.
    // One extra byte is 413 from the framework, before the handler parses.
    // The pad lives in an ignored string so `reason` stays within 512 scalars.
    #[tokio::test]
    async fn cancel_body_limit_accepts_4096_and_rejects_4097() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();
        let _audit = AuditDir::new();
        let state = test_state();
        let router = cancel_router(state.clone());
        let token = jwt("tenant-a", "project-a");
        let task = owned_task(&state, "tenant-a", "project-a", "sized").await;
        // The pad string's closing quote is the first byte of `suffix`.
        let prefix = "{\"pad\":\"";
        let suffix = "\",\"reason\":\"ok\"}";
        let pad = 4096 - prefix.len() - suffix.len();
        let accepted = format!("{prefix}{}{suffix}", "p".repeat(pad));
        assert_eq!(accepted.len(), 4096);
        serde_json::from_str::<Value>(&accepted).expect("4096-byte body is JSON");
        let response = post_raw(&router, &cancel_uri(&task), &token, accepted).await;
        let (status, body) = response_json(response).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "cancelled");
        let rejected = format!("{prefix}{}{suffix}", "p".repeat(pad + 1));
        assert_eq!(rejected.len(), 4097);
        let response = post_raw(&router, &cancel_uri(&task), &token, rejected).await;
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    #[tokio::test]
    async fn completion_sse_does_not_treat_empty_or_failed_payload_as_success() {
        let empty = convert_event_to_sse(&bus_event("TASK_COMPLETED", "SA")).unwrap();
        let empty_body = rendered_sse(empty).await;
        assert!(empty_body.contains("\"status\":\"failed\""), "{empty_body}");

        let mut failed = bus_event("TASK_COMPLETED", "SA");
        failed.payload = r#"{"status":"failed","summary":"llm_not_configured"}"#.into();
        let failed_body = rendered_sse(convert_event_to_sse(&failed).unwrap()).await;
        assert!(
            failed_body.contains("\"status\":\"failed\""),
            "{failed_body}"
        );

        let mut ok = bus_event("TASK_COMPLETED", "SA");
        ok.payload = r#"{"status":"success","summary":"done"}"#.into();
        let ok_body = rendered_sse(convert_event_to_sse(&ok).unwrap()).await;
        assert!(ok_body.contains("\"status\":\"success\""), "{ok_body}");
    }

    #[tokio::test]
    async fn trends_count_scoped_blackboard_tasks_without_checkpoints() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();
        let state = test_state();
        let task = "iri://task_trend_live";
        state
            .core
            .blackboard
            .write_node(
                task,
                &json!({
                    "@id": task,
                    "@type": "Task",
                    "tenant_id": "tenant-a",
                    "project_id": "project-a",
                    "status": "pending",
                    "created_at": jiff::Timestamp::now().strftime("%Y-%m-%dT%H:%M:%S%.f%:z").to_string()
                })
                .to_string(),
                &state.core.config,
            )
            .unwrap();
        let router = Router::new()
            .route("/api/v1/tasks/trends", get(list_task_trends_handler))
            .with_state(state);
        let token = jwt("tenant-a", "project-a");
        let response = router
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/api/v1/tasks/trends")
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        let total: u64 = body["trends"]
            .as_array()
            .unwrap()
            .iter()
            .map(|day| day["tasks"].as_u64().unwrap_or(0))
            .sum();
        assert!(total >= 1, "{body}");
        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    #[tokio::test]
    async fn unencoded_task_iri_is_rewritten_and_served() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();
        let state = test_state();
        let task = "iri://task_unencoded";
        state
            .core
            .blackboard
            .write_node(
                task,
                &json!({
                    "@id": task,
                    "@type": "Task",
                    "tenant_id": "tenant-a",
                    "project_id": "project-a",
                    "status": "failed",
                    "created_at": "2026-01-02T03:04:05Z"
                })
                .to_string(),
                &state.core.config,
            )
            .unwrap();
        let router = crate::api::http::rewrite_unencoded_task_iri(
            Router::new()
                .route("/api/v1/tasks/:task_iri", get(get_task_handler))
                .with_state(state),
        );
        let token = jwt("tenant-a", "project-a");
        let response = router
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/api/v1/tasks/iri://task_unencoded")
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(body["found"], true);
        assert_eq!(body["task_iri"], task);
        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }

    async fn post_raw_bytes(
        router: &Router,
        uri: &str,
        token: &str,
        body: Vec<u8>,
    ) -> (StatusCode, Value) {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).into_owned()}));
        (status, value)
    }

    #[tokio::test]
    async fn task_create_rejects_oversized_too_deep_and_duplicate_key_bodies() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (saved_mode, saved_secret) = hs256_env();
        let state = test_state();
        let before = state.core.blackboard.list_task_summaries().len();
        let router = task_router(state.clone());
        let token = jwt("tenant-a", "project-a");
        let hint = "JSON body must include user_input as a string.";

        let oversized = vec![b'x'; crate::api::http::task_body::TASK_BODY_MAX_BYTES + 1];
        let (status, body) = post_raw_bytes(&router, "/api/v1/tasks", &token, oversized).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(body["error"], "request body too large");
        assert_eq!(body["hint"], hint);

        let mut deep = String::from(r#"{"user_input":"x","extra":"#);
        deep.push_str(&"{\"n\":".repeat(16));
        deep.push('1');
        deep.push_str(&"}".repeat(16));
        deep.push('}');
        let (status, body) =
            post_raw_bytes(&router, "/api/v1/tasks", &token, deep.into_bytes()).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body["error"], "invalid JSON body");
        assert_eq!(body["hint"], hint);

        let (status, body) = post_raw_bytes(
            &router,
            "/api/v1/tasks",
            &token,
            br#"{"user_input":"a","user_input":"b"}"#.to_vec(),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body["error"], "invalid JSON body");
        assert_eq!(body["hint"], hint);

        let (status, body) = post_raw_bytes(
            &router,
            "/api/v1/tasks/stream",
            &token,
            br#"{"prompt":"a","prompt":"b"}"#.to_vec(),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body["error"], "invalid JSON body");
        assert_eq!(body["hint"], "JSON body must include prompt as a string.");

        let missing_type = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/tasks")
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::from(r#"{"user_input":"hello"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(missing_type.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

        assert_eq!(state.core.blackboard.list_task_summaries().len(), before);
        restore_env("AGENTOS_AUTH_MODE", saved_mode);
        restore_env("AGENTOS_JWT_SECRET", saved_secret);
    }
}
