//! Execution bridge tests for #317 (mock TaskExecutor + VAL-PROJ-CTX / usage).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::{
    body::Body,
    http::{Request, StatusCode},
    Router,
};
use serde_json::{json, Value};
use tower::ServiceExt;

use super::*;
use crate::api::http::control_plane_route_auth_tests::{test_state_with_invocations, EnvGuard};
use crate::api::http::invocations_enforcement::{
    FifoScheduler, InputRefRegistry, BUDGET_EXCEEDED_ERROR_CODE,
};
use crate::api::http::invocations_execution::{
    claims_from_invocation, projection_context_is_nonempty, InvocationExecutionBridge,
    ProjectionContextGate, ScopedProjectionGate, PROJECTION_GATE_FRAME,
};
use crate::api::http::invocations_store::{
    record_builtin_tool_calls, InvocationStoreConfig, InvocationToolCallUsage,
    PROJECTION_CONTEXT_MISSING_ERROR_CODE,
};
use crate::api::http::{TaskExecSpec, TaskExecutor, TaskOutcome, TEST_ENV_LOCK};
use crate::core::core_types::SemanticCore;
use crate::isolation::IsolationClaims;

use super::tests::{alice, call, env, router};

struct MockExecutor {
    mode: MockMode,
    calls: Arc<AtomicUsize>,
    events: Arc<crate::core::event_bus::EventBus>,
    seen_claims: Arc<std::sync::Mutex<Option<IsolationClaims>>>,
    seen_system_prompt: Arc<std::sync::Mutex<Option<String>>>,
}

#[derive(Clone, Copy)]
enum MockMode {
    SucceedWithUsage,
    SucceedWithWebSearch,
    SucceedWithTwoWebSearches,
    SucceedWithMalformedUsage,
    SucceedWithoutUsage,
    Fail,
    HangUntilCancel,
    /// The memory scheduler's empty `TASK_COMPLETED` reaches the bus before
    /// the executor's real terminal event (production order, #337).
    SchedulerEventFirst,
    /// Executor reports `TASK_COMPLETED` with this SA status and full usage.
    CompletedWithStatus(&'static str),
}

fn full_usage() -> Value {
    json!({
        "model": "mock-model",
        "input_tokens": 11,
        "output_tokens": 7,
        "cost": 42,
        "cost_source": "gateway"
    })
}

fn usage_value(value: Value) -> Option<crate::api::http::invocations_store::InvocationUsage> {
    Some(serde_json::from_value(value).expect("usage"))
}

impl MockExecutor {
    /// Publishes the display event for SSE, like the production executor.
    async fn emit_terminal(&self, task_iri: &str, event_type: &str, payload: Value) {
        self.events
            .emit(
                task_iri,
                event_type,
                crate::api::http::TASK_TERMINAL_SOURCE,
                &payload.to_string(),
            )
            .await;
    }
}

#[async_trait]
impl TaskExecutor for MockExecutor {
    async fn execute(&self, spec: TaskExecSpec) -> TaskOutcome {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.seen_claims.lock().unwrap() = Some(spec.isolation_claims.clone());
        *self.seen_system_prompt.lock().unwrap() = spec.system_prompt.clone();
        match self.mode {
            MockMode::SucceedWithUsage => {
                self.emit_terminal(
                    &spec.task_iri,
                    "TASK_COMPLETED",
                    json!({"status": "succeeded", "summary": "mock-ok", "usage": full_usage()}),
                )
                .await;
                TaskOutcome::completed("succeeded", "mock-ok", usage_value(full_usage()))
            }
            MockMode::SucceedWithWebSearch => {
                // Bus TOOL_CALL is display-only. The bridge records the calls
                // on the returned usage, which never includes arguments.
                let arguments = json!({"query": "never persist this"});
                self.events
                    .emit(
                        &spec.task_iri,
                        "TOOL_CALL",
                        "mock",
                        &json!({
                            "event": {
                                "ToolCall": {
                                    "tool_name": "web_search",
                                    "arguments_json": arguments
                                }
                            }
                        })
                        .to_string(),
                    )
                    .await;
                let usage = record_builtin_tool_calls(usage_value(full_usage()), ["web_search"]);
                self.emit_terminal(
                    &spec.task_iri,
                    "TASK_COMPLETED",
                    json!({"status": "succeeded", "summary": "mock-ok", "usage": usage.clone()}),
                )
                .await;
                TaskOutcome::completed("succeeded", "mock-ok", usage)
            }
            MockMode::SucceedWithTwoWebSearches => {
                let usage = record_builtin_tool_calls(
                    usage_value(full_usage()),
                    ["web_search", "web_search"],
                );
                self.emit_terminal(
                    &spec.task_iri,
                    "TASK_COMPLETED",
                    json!({"status": "succeeded", "summary": "mock-ok", "usage": usage.clone()}),
                )
                .await;
                TaskOutcome::completed("succeeded", "mock-ok", usage)
            }
            MockMode::SucceedWithMalformedUsage => {
                let mut usage = usage_value(full_usage()).expect("usage");
                usage.tool_calls = Some(vec![InvocationToolCallUsage {
                    name: "web_search".into(),
                    transport: Some("smtp".into()),
                }]);
                TaskOutcome::completed("succeeded", "must-not-succeed", Some(usage))
            }
            MockMode::SucceedWithoutUsage => {
                self.emit_terminal(
                    &spec.task_iri,
                    "TASK_COMPLETED",
                    json!({"status": "succeeded", "summary": "missing-usage"}),
                )
                .await;
                TaskOutcome::completed("succeeded", "missing-usage", None)
            }
            MockMode::Fail => {
                self.emit_terminal(
                    &spec.task_iri,
                    "TASK_FAILED",
                    json!({"status": "failed", "summary": "mock-boom"}),
                )
                .await;
                TaskOutcome::failed("mock-boom", None)
            }
            MockMode::SchedulerEventFirst => {
                self.events
                    .emit(
                        &spec.task_iri,
                        "TASK_COMPLETED",
                        "system:memory_scheduler",
                        "{}",
                    )
                    .await;
                tokio::time::sleep(Duration::from_millis(50)).await;
                self.emit_terminal(
                    &spec.task_iri,
                    "TASK_COMPLETED",
                    json!({"status": "completed", "summary": "real-summary", "usage": full_usage()}),
                )
                .await;
                TaskOutcome::completed("completed", "real-summary", usage_value(full_usage()))
            }
            MockMode::CompletedWithStatus(status) => {
                self.emit_terminal(
                    &spec.task_iri,
                    "TASK_COMPLETED",
                    json!({"status": status, "summary": "s", "usage": full_usage()}),
                )
                .await;
                TaskOutcome::completed(status, "s", usage_value(full_usage()))
            }
            MockMode::HangUntilCancel => {
                spec.cancellation.cancelled().await;
                self.emit_terminal(
                    &spec.task_iri,
                    "TASK_FAILED",
                    json!({"status": "failed", "summary": "cancelled-by-token"}),
                )
                .await;
                TaskOutcome::cancelled(None)
            }
        }
    }
}

struct EmptyProjectionGate;

#[async_trait]
impl ProjectionContextGate for EmptyProjectionGate {
    async fn ensure_nonempty(
        &self,
        _core: &SemanticCore,
        _task_iri: &str,
        _claims: &IsolationClaims,
    ) -> Result<(), String> {
        Err("forced empty projection".into())
    }
}

struct BridgeHarness {
    router: Router,
    store: Arc<InvocationStore>,
    state: Arc<AppState>,
    calls: Arc<AtomicUsize>,
    seen_claims: Arc<std::sync::Mutex<Option<IsolationClaims>>>,
    seen_system_prompt: Arc<std::sync::Mutex<Option<String>>>,
    _dir: tempfile::TempDir,
    _env: EnvGuard,
    _lock: std::sync::MutexGuard<'static, ()>,
}

fn make_bridge_harness(mode: MockMode, gate: Arc<dyn ProjectionContextGate>) -> BridgeHarness {
    let lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let env_guard = env(true);
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = InvocationStore::open_with_config(
        dir.path().join("invocations.json"),
        InvocationStoreConfig::default(),
    )
    .unwrap();
    let store = Arc::new(store);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen_claims = Arc::new(std::sync::Mutex::new(None));
    let seen_system_prompt = Arc::new(std::sync::Mutex::new(None));

    let bootstrap = test_state_with_invocations(
        dir.path(),
        InvocationsRuntime::new(Some(store.clone()), true),
    );
    let input_refs = InputRefRegistry::new();
    let runtime =
        InvocationsRuntime::new(Some(store.clone()), true).with_input_refs(input_refs.clone());
    let bridge = Arc::new(InvocationExecutionBridge::new_with_enforcement(
        store.clone(),
        runtime.cancellations().clone(),
        bootstrap.core.clone(),
        Arc::new(MockExecutor {
            mode,
            calls: calls.clone(),
            events: bootstrap.core.events.clone(),
            seen_claims: seen_claims.clone(),
            seen_system_prompt: seen_system_prompt.clone(),
        }),
        bootstrap.shutdown.clone(),
        gate,
        Arc::new(FifoScheduler::with_defaults()),
        input_refs,
    ));
    let runtime = runtime.with_dispatcher(bridge);

    let state = Arc::new(AppState {
        core: bootstrap.core.clone(),
        gateway: bootstrap.gateway.clone(),
        kg_store: bootstrap.kg_store.clone(),
        config_info: bootstrap.config_info.clone(),
        agents_info: bootstrap.agents_info.clone(),
        mcp_servers: bootstrap.mcp_servers.clone(),
        user_agents: bootstrap.user_agents.clone(),
        prompts: bootstrap.prompts.clone(),
        kb_categories: bootstrap.kb_categories.clone(),
        knowledge_bases: bootstrap.knowledge_bases.clone(),
        knowledge_packs: bootstrap.knowledge_packs.clone(),
        vector_store: bootstrap.vector_store.clone(),
        blob_store: None,
        task_executor: None,
        batch_manager: None,
        api_clients: bootstrap.api_clients.clone(),
        api_keys: bootstrap.api_keys.clone(),
        api_usage: bootstrap.api_usage.clone(),
        online_corpus_jobs: bootstrap.online_corpus_jobs.clone(),
        online_corpus_queue_capacity: bootstrap.online_corpus_queue_capacity,
        invocations: runtime,
        shutdown: bootstrap.shutdown.clone(),
    });

    BridgeHarness {
        router: router(state.clone()),
        store,
        state,
        calls,
        seen_claims,
        seen_system_prompt,
        _dir: dir,
        _env: env_guard,
        _lock: lock,
    }
}

async fn create_inv(router: &Router, auth: &str, body: Value) -> super::tests::Reply {
    call(
        router,
        "POST",
        "/v1/invocations",
        Some(auth),
        &[],
        Some(body.to_string()),
    )
    .await
}

async fn wait_terminal(store: &InvocationStore, id: &str, claims: &IsolationClaims) -> Invocation {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let inv = store.get_for_claims(claims, id).await.unwrap();
        if inv.state.is_terminal() {
            return inv;
        }
        if tokio::time::Instant::now() > deadline {
            panic!("timed out waiting for terminal state; last={:?}", inv.state);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn body() -> Value {
    json!({"prompt": "bridge-test-prompt"})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_succeeds_with_usage_and_task_iri_and_claims() {
    let h = make_bridge_harness(MockMode::SucceedWithUsage, Arc::new(ScopedProjectionGate));
    let created = create_inv(&h.router, &alice(), body()).await;
    assert_eq!(created.status, StatusCode::ACCEPTED, "{}", created.json());
    let id = created.json()["id"].as_str().unwrap().to_string();
    let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
    let inv = wait_terminal(&h.store, &id, &claims).await;
    assert_eq!(inv.state, InvocationState::Succeeded);
    assert!(inv
        .task_iri
        .as_ref()
        .is_some_and(|t| t.starts_with("iri://task_")));
    let usage = inv.result.as_ref().unwrap().usage.as_ref().unwrap();
    assert_eq!(usage.model.as_deref(), Some("mock-model"));
    assert_eq!(usage.input_tokens, Some(11));
    assert_eq!(usage.output_tokens, Some(7));
    assert_eq!(usage.cost, Some(42));
    assert_eq!(h.calls.load(Ordering::SeqCst), 1);
    let seen = h.seen_claims.lock().unwrap().clone().unwrap();
    assert_eq!(seen.tenant_id(), "tenant-a");
    assert_eq!(seen.project_id(), "project-a");
    assert_eq!(seen.actor_id(), "alice");
    let projected = h
        .state
        .core
        .projection
        .project(
            inv.task_iri.as_ref().unwrap(),
            PROJECTION_GATE_FRAME,
            Default::default(),
            &claims,
        )
        .await
        .unwrap();
    assert!(
        projection_context_is_nonempty(&projected),
        "expected non-empty projection, got {projected}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_applies_the_pinned_definition_system_prompt() {
    let h = make_bridge_harness(MockMode::SucceedWithUsage, Arc::new(ScopedProjectionGate));
    h.state.user_agents.write().await.push(json!({
        "id": "definition_agent",
        "tenant_id": "tenant-a",
        "project_id": "project-a",
        "active_revision": "1",
        "revisions": [{
            "revision": "1",
            "system_prompt": "Use the pinned definition instructions.",
            "model": "test-model",
            "output_schema": {"$id": "example-output"},
            "created_at": "2026-01-01T00:00:00Z"
        }]
    }));
    let created = create_inv(
        &h.router,
        &alice(),
        json!({"prompt": "bridge-test-prompt", "agent_id": "definition_agent"}),
    )
    .await;
    assert_eq!(created.status, StatusCode::ACCEPTED, "{}", created.json());
    let id = created.json()["id"].as_str().unwrap().to_string();
    let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
    let inv = wait_terminal(&h.store, &id, &claims).await;
    assert_eq!(
        h.seen_system_prompt.lock().unwrap().as_deref(),
        Some("Use the pinned definition instructions.")
    );
    assert_eq!(
        inv.result.as_ref().unwrap().artifacts,
        vec![json!({
            "schema_id": "example-output",
            "data": {"summary": "mock-ok"}
        })]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_incomplete_usage_fails_closed() {
    let h = make_bridge_harness(
        MockMode::SucceedWithoutUsage,
        Arc::new(ScopedProjectionGate),
    );
    let created = create_inv(&h.router, &alice(), body()).await;
    let id = created.json()["id"].as_str().unwrap().to_string();
    let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
    let inv = wait_terminal(&h.store, &id, &claims).await;
    assert_eq!(inv.state, InvocationState::Failed);
    assert_eq!(
        inv.error.as_ref().map(|e| e.code.as_str()),
        Some("incomplete_usage")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_malformed_usage_fails_closed() {
    let h = make_bridge_harness(
        MockMode::SucceedWithMalformedUsage,
        Arc::new(ScopedProjectionGate),
    );
    let created = create_inv(&h.router, &alice(), body()).await;
    let id = created.json()["id"].as_str().unwrap().to_string();
    let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
    let inv = wait_terminal(&h.store, &id, &claims).await;
    assert_eq!(inv.state, InvocationState::Failed);
    assert_eq!(
        inv.error.as_ref().map(|error| error.code.as_str()),
        Some("invalid_usage")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_records_builtin_tool_calls_without_arguments_or_results() {
    let h = make_bridge_harness(
        MockMode::SucceedWithWebSearch,
        Arc::new(ScopedProjectionGate),
    );
    let created = create_inv(&h.router, &alice(), body()).await;
    let id = created.json()["id"].as_str().unwrap().to_string();
    let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
    let inv = wait_terminal(&h.store, &id, &claims).await;
    assert_eq!(inv.state, InvocationState::Succeeded);
    let tool_calls = inv
        .result
        .as_ref()
        .and_then(|result| result.usage.as_ref())
        .and_then(|usage| usage.tool_calls.as_ref())
        .expect("built-in tool call usage");
    assert_eq!(tool_calls.len(), 1);
    assert_eq!(tool_calls[0].name, "web_search");
    assert_eq!(tool_calls[0].transport.as_deref(), Some("http"));
    let persisted = serde_json::to_string(&tool_calls).unwrap();
    assert!(!persisted.contains("arguments_json"));
    assert!(!persisted.contains("never persist this"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_max_tool_calls_fails_after_recorded_builtin_calls() {
    let h = make_bridge_harness(
        MockMode::SucceedWithTwoWebSearches,
        Arc::new(ScopedProjectionGate),
    );
    let created = create_inv(
        &h.router,
        &alice(),
        json!({"prompt": "search", "budget": {"max_tool_calls": 1}}),
    )
    .await;
    let id = created.json()["id"].as_str().unwrap().to_string();
    let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
    let inv = wait_terminal(&h.store, &id, &claims).await;
    assert_eq!(inv.state, InvocationState::Failed);
    assert_eq!(
        inv.error.as_ref().map(|error| error.code.as_str()),
        Some(BUDGET_EXCEEDED_ERROR_CODE)
    );
    assert_eq!(
        inv.result
            .as_ref()
            .and_then(|result| result.usage.as_ref())
            .and_then(|usage| usage.tool_calls.as_ref())
            .map(Vec::len),
        Some(2)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_task_failed_path() {
    let h = make_bridge_harness(MockMode::Fail, Arc::new(ScopedProjectionGate));
    let created = create_inv(&h.router, &alice(), body()).await;
    let id = created.json()["id"].as_str().unwrap().to_string();
    let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
    let inv = wait_terminal(&h.store, &id, &claims).await;
    assert_eq!(inv.state, InvocationState::Failed);
    assert_eq!(
        inv.error.as_ref().map(|e| e.code.as_str()),
        Some("task_failed")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_projection_missing_fail_closed_without_executor() {
    let h = make_bridge_harness(MockMode::SucceedWithUsage, Arc::new(EmptyProjectionGate));
    let created = create_inv(&h.router, &alice(), body()).await;
    let id = created.json()["id"].as_str().unwrap().to_string();
    let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
    let inv = wait_terminal(&h.store, &id, &claims).await;
    assert_eq!(inv.state, InvocationState::Failed);
    assert_eq!(
        inv.error.as_ref().map(|e| e.code.as_str()),
        Some(PROJECTION_CONTEXT_MISSING_ERROR_CODE)
    );
    assert_eq!(h.calls.load(Ordering::SeqCst), 0, "executor must not run");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_cancel_running_signals_token() {
    let h = make_bridge_harness(MockMode::HangUntilCancel, Arc::new(ScopedProjectionGate));
    let created = create_inv(&h.router, &alice(), body()).await;
    let id = created.json()["id"].as_str().unwrap().to_string();
    let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let inv = h.store.get_for_claims(&claims, &id).await.unwrap();
        if inv.state == InvocationState::Running || inv.state.is_terminal() {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            panic!("never reached running");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let cancel = call(
        &h.router,
        "POST",
        &format!("/v1/invocations/{id}/cancel"),
        Some(&alice()),
        &[],
        None,
    )
    .await;
    assert!(
        cancel.status == StatusCode::ACCEPTED || cancel.status == StatusCode::OK,
        "cancel status {} body {}",
        cancel.status,
        cancel.json()
    );
    let inv = wait_terminal(&h.store, &id, &claims).await;
    assert!(
        matches!(
            inv.state,
            InvocationState::Cancelled | InvocationState::Failed
        ),
        "got {:?}",
        inv.state
    );
    assert!(h.calls.load(Ordering::SeqCst) >= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_sse_disconnect_does_not_stop_execution() {
    let h = make_bridge_harness(MockMode::SucceedWithUsage, Arc::new(ScopedProjectionGate));
    let created = create_inv(&h.router, &alice(), body()).await;
    let id = created.json()["id"].as_str().unwrap().to_string();
    let req = Request::builder()
        .method("GET")
        .uri(format!("/v1/invocations/{id}/events"))
        .header("Authorization", format!("Bearer {}", alice()))
        .body(Body::empty())
        .unwrap();
    let response = h.router.clone().oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    drop(response);
    let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
    let inv = wait_terminal(&h.store, &id, &claims).await;
    assert_eq!(inv.state, InvocationState::Succeeded);
}

#[test]
fn claims_from_invocation_round_trips_scope() {
    let inv = Invocation {
        id: "inv_x".into(),
        object: "invocation".into(),
        tenant_id: "tenant-a".into(),
        project_id: "project-a".into(),
        actor_id: "alice".into(),
        state: InvocationState::Queued,
        revision: 1,
        request: Default::default(),
        agent_definition: None,
        task_iri: None,
        result: None,
        error: None,
        idempotency_key: None,
        idempotency: None,
        created_at: "t".into(),
        updated_at: "t".into(),
        started_at: None,
        completed_at: None,
        audit_events: vec![],
        claims_snapshot_digest: None,
        definition_digest: None,
        policy_digest: None,
    };
    let claims = claims_from_invocation(&inv).unwrap();
    assert_eq!(claims.tenant_id(), "tenant-a");
    assert_eq!(claims.actor_id(), "alice");
}

/// #337: the scheduler's empty `TASK_COMPLETED` arrives first; the invocation
/// must still close on the executor's terminal event (its usage and summary).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_ignores_the_scheduler_task_completed_that_arrives_first() {
    let h = make_bridge_harness(
        MockMode::SchedulerEventFirst,
        Arc::new(ScopedProjectionGate),
    );
    let created = create_inv(&h.router, &alice(), body()).await;
    let id = created.json()["id"].as_str().unwrap().to_string();
    let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
    let inv = wait_terminal(&h.store, &id, &claims).await;
    assert_eq!(
        inv.state,
        InvocationState::Succeeded,
        "error={:?}",
        inv.error
    );
    let result = inv.result.as_ref().unwrap();
    assert_eq!(result.summary, "real-summary");
    assert_eq!(result.usage.as_ref().unwrap().input_tokens, Some(11));
}

/// #337: SA statuses other than an explicit success never become `succeeded`,
/// even with complete usage.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_non_success_sa_status_is_not_succeeded() {
    for status in ["timeout", "partial_failure", "aborted"] {
        let h = make_bridge_harness(
            MockMode::CompletedWithStatus(status),
            Arc::new(ScopedProjectionGate),
        );
        let created = create_inv(&h.router, &alice(), body()).await;
        let id = created.json()["id"].as_str().unwrap().to_string();
        let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
        let inv = wait_terminal(&h.store, &id, &claims).await;
        assert_eq!(inv.state, InvocationState::Failed, "{status}");
        let error = inv.error.as_ref().unwrap();
        assert_eq!(error.code, "task_failed");
        assert!(error.message.contains(status), "{}", error.message);
        // Actual usage is still reported on the failed invocation.
        assert_eq!(
            inv.result.as_ref().unwrap().usage.as_ref().unwrap().cost,
            Some(42)
        );
        drop(h);
    }
}

/// `completed` (what the SA returns) succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_completed_sa_status_succeeds() {
    let h = make_bridge_harness(
        MockMode::CompletedWithStatus("completed"),
        Arc::new(ScopedProjectionGate),
    );
    let created = create_inv(&h.router, &alice(), body()).await;
    let id = created.json()["id"].as_str().unwrap().to_string();
    let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
    let inv = wait_terminal(&h.store, &id, &claims).await;
    assert_eq!(
        inv.state,
        InvocationState::Succeeded,
        "error={:?}",
        inv.error
    );
}

// ── #337 B1: forged terminal events ───────────────────────────────────────

const FORGED_SUMMARY: &str = "FORGED-SUMMARY";

fn forged_terminal_body(task_iri: &str) -> Value {
    json!({
        "task_iri": task_iri,
        "event_type": "TASK_COMPLETED",
        "source": "SA",
        "status": "completed",
        "summary": FORGED_SUMMARY,
        "usage": {"model": "m", "input_tokens": 0, "output_tokens": 0, "cost": 0, "cost_source": "gateway"}
    })
}

/// Creates an invocation whose executor runs until cancelled and returns its
/// id and task IRI once it is running.
async fn running_invocation(h: &BridgeHarness) -> (String, String) {
    let created = create_inv(&h.router, &alice(), body()).await;
    assert_eq!(created.status, StatusCode::ACCEPTED, "{}", created.json());
    let id = created.json()["id"].as_str().unwrap().to_string();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let task_iri = loop {
        let got = call(
            &h.router,
            "GET",
            &format!("/v1/invocations/{id}"),
            Some(&alice()),
            &[],
            None,
        )
        .await;
        if got.json()["state"] == "running" {
            if let Some(task_iri) = got.json()["task_iri"].as_str() {
                break task_iri.to_string();
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "never running: {}",
            got.json()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    (id, task_iri)
}

/// The forged event did not close the invocation: it is still running, and
/// after a real cancel it ends `cancelled`, never `succeeded`.
async fn assert_not_closed_by_forgery(h: &BridgeHarness, id: &str) {
    let claims = IsolationClaims::from_verified("tenant-a", "project-a", "alice").unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let inv = h.store.get_for_claims(&claims, id).await.unwrap();
        if inv.state == InvocationState::Running {
            break;
        }
        assert!(
            !inv.state.is_terminal(),
            "forged event must not end the run: {:?} {:?}",
            inv.result,
            inv.error
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "never running: {:?} {:?}",
            inv.state,
            inv.error
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let cancel = call(
        &h.router,
        "POST",
        &format!("/v1/invocations/{id}/cancel"),
        Some(&alice()),
        &[],
        None,
    )
    .await;
    assert!(cancel.status.is_success(), "{}", cancel.json());
    let inv = wait_terminal(&h.store, id, &claims).await;
    assert_eq!(inv.state, InvocationState::Cancelled);
    let persisted = serde_json::to_string(&inv).unwrap();
    assert!(!persisted.contains(FORGED_SUMMARY), "{persisted}");
}

async fn post_event(h: &BridgeHarness, token: &str, body: Value) -> StatusCode {
    let events_router = Router::new()
        .route(
            "/api/v1/events",
            axum::routing::post(crate::api::http::core_ops::emit_event_handler),
        )
        .with_state(h.state.clone());
    let req = Request::builder()
        .method("POST")
        .uri("/api/v1/events")
        .header("Authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    events_router.oneshot(req).await.unwrap().status()
}

/// B1 layer 1: a member of the invocation's own tenant/project cannot post a
/// terminal event through `POST /api/v1/events`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forged_terminal_event_from_same_scope_member_is_rejected() {
    let h = make_bridge_harness(MockMode::HangUntilCancel, Arc::new(ScopedProjectionGate));
    let (id, task_iri) = running_invocation(&h).await;
    let status = post_event(&h, &alice(), forged_terminal_body(&task_iri)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_not_closed_by_forgery(&h, &id).await;
}

/// B1 layer 1: a DA of another tenant cannot post a terminal event.
/// Out-of-scope core writes return the same 404 as a missing task (#395),
/// so the reserved `TASK_*` check is never reached.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forged_terminal_event_from_cross_tenant_da_is_rejected() {
    let h = make_bridge_harness(MockMode::HangUntilCancel, Arc::new(ScopedProjectionGate));
    let (id, task_iri) = running_invocation(&h).await;
    let mallory = super::tests::token("mallory", "tenant-b", Some("project-z"), &["DA"]);
    let status = post_event(&h, &mallory, forged_terminal_body(&task_iri)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_not_closed_by_forgery(&h, &id).await;
}

/// B1 layer 2: even a `TASK_COMPLETED` that reaches the bus with the
/// executor's own source and a complete payload does not end the invocation;
/// only the executor's returned outcome does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_event_on_the_bus_does_not_end_the_invocation() {
    let h = make_bridge_harness(MockMode::HangUntilCancel, Arc::new(ScopedProjectionGate));
    let (id, task_iri) = running_invocation(&h).await;
    for event_type in ["TASK_COMPLETED", "TASK_FAILED"] {
        h.state
            .core
            .emit_event(
                &task_iri,
                event_type,
                crate::api::http::TASK_TERMINAL_SOURCE,
                &forged_terminal_body(&task_iri).to_string(),
            )
            .await;
    }
    assert_not_closed_by_forgery(&h, &id).await;
}
