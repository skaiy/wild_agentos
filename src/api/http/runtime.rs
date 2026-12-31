//! 运行时只读观测：health / ready / metrics / unified-stats。
//!
//! `live_runtime_hardening_fields` 亦供 `mod.rs` 的 config 处理器复用。

use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::iam::UserIdentity;
use super::AppState;

#[derive(Serialize)]
pub struct HealthResponse {
    pub status: String,
    pub version: String,
}

#[derive(Debug, Deserialize, Default)]
pub(crate) struct HealthQuery {
    deep: Option<String>,
}

/// Product version. `/health` and `/ready` both read this.
pub(crate) fn product_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

pub(crate) async fn health_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<HealthQuery>,
) -> impl IntoResponse {
    if query.deep.as_deref() == Some("1") {
        return ready_handler(State(state)).await.into_response();
    }
    Json(HealthResponse {
        status: "healthy".to_string(),
        version: product_version().to_string(),
    })
    .into_response()
}

/// Readiness: process is up and required dependencies answer.
///
/// `/health` stays a liveness probe and does not call this. Dependency
/// details never include secrets, keys, or tokens.
pub(crate) async fn ready_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    crate::memory::refresh_embedding_health_if_stale().await;
    let embedding = crate::memory::embedding_health_snapshot();
    let embedding_checked = embedding.get("checked").and_then(Value::as_bool) == Some(true);
    let embedding_degraded = embedding.get("degraded").and_then(Value::as_bool) == Some(true);
    // `/ready` re-probes a stale embedding result. An unchecked or degraded
    // backend is not ready. `enabled: false` and `provider: fallback` stay healthy.
    let embedding_ok = embedding_checked && !embedding_degraded;
    let llm_configured = state.gateway.api_key_configured();
    let blackboard = state.core.blackboard.clone();
    let blackboard_ok = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        tokio::task::spawn_blocking(move || blackboard.probe_ready()),
    )
    .await
    .ok()
    .and_then(|joined| joined.ok())
    .unwrap_or(false);
    let vector_present = state.vector_store.load().is_some();

    let dependencies = json!({
        "blackboard": { "status": if blackboard_ok { "ready" } else { "unavailable" } },
        "embedding": {
            "status": if embedding_ok { "ready" } else { "degraded" },
            "provider": embedding.get("provider").cloned().unwrap_or(json!("unknown")),
            "checked": embedding.get("checked").cloned().unwrap_or(json!(false)),
        },
        "llm": {
            "status": if llm_configured { "configured" } else { "not_configured" },
            "api_key_configured": llm_configured,
        },
        "vector_store": {
            "status": if vector_present { "ready" } else { "absent" }
        },
    });

    // Embedding degradation fails readiness so a seed/index path cannot look
    // healthy. A missing LLM key is reported and does not fail readiness:
    // the process can still serve reads.
    let ready = blackboard_ok && embedding_ok;
    let status = if ready { "ready" } else { "not_ready" };
    let code = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        code,
        Json(json!({
            "status": status,
            "version": product_version(),
            "dependencies": dependencies,
        })),
    )
}

pub(crate) fn live_runtime_hardening_fields() -> Value {
    json!({
        "sandbox": crate::tools::builtin::sandbox::sandbox_runtime_snapshot(),
        "verify_first": crate::core::sa::verify_first_runtime_snapshot(),
        "memory_scheduler": crate::memory::scheduler::MemoryScheduler::runtime_snapshot(),
        "embedding_health": crate::memory::embedding_health_snapshot(),
    })
}

/// `GET /metrics` — Prometheus text exposition.
///
/// This route stays anonymously readable, matching the previous scrape
/// contract. Auth for scrape endpoints is left to the security line.
pub(crate) async fn metrics_handler(State(state): State<Arc<AppState>>) -> Response {
    let mut body = crate::observability::encode_prometheus();
    if !body.ends_with('\n') {
        body.push('\n');
    }
    body.push_str(&runtime_gauge_exposition(&state));
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

/// `GET /api/v1/runtime/metrics` — previous JSON snapshot of `/metrics`.
///
/// Requires verified isolation claims. The old anonymous JSON body moved
/// here so `/metrics` can serve Prometheus text.
pub(crate) async fn runtime_metrics_json_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
) -> Response {
    if identity.isolation_claims().is_none() {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "error": "verified_isolation_claims_required",
                "message": "Verified IsolationClaims are required for runtime metrics",
            })),
        )
            .into_response();
    }
    Json(runtime_metrics_json(&state)).into_response()
}

fn runtime_metrics_json(state: &AppState) -> Value {
    let hardening = live_runtime_hardening_fields();
    json!({
        "l2_nodes": state.core.blackboard.node_count(),
        "l2_bytes": state.core.blackboard.total_bytes(),
        "events": state.core.events.event_count(),
        "subscribers": state.core.events.subscriber_count(),
        "skills": state.core.skills.skill_count(),
        "checkpoints": state.core.checkpoints.checkpoint_count(),
        "sandbox_enabled": hardening["sandbox"]["enabled"],
        "unshare_supported": hardening["sandbox"]["unshare_supported"],
        "unshare_enabled": hardening["sandbox"]["unshare_enabled"],
        "memory_scheduler": hardening["memory_scheduler"],
        "verify_first": hardening["verify_first"],
        "embedding_health": hardening["embedding_health"],
    })
}

fn runtime_gauge_exposition(state: &AppState) -> String {
    let json = runtime_metrics_json(state);
    let mut out = String::new();
    for (name, help, key) in [
        ("wao_l2_nodes", "Blackboard node count", "l2_nodes"),
        ("wao_l2_bytes", "Blackboard byte count", "l2_bytes"),
        (
            "wao_events_total",
            "Events emitted on the process event bus",
            "events",
        ),
        (
            "wao_event_subscribers",
            "Active event-bus subscribers",
            "subscribers",
        ),
        ("wao_skills", "Registered skills", "skills"),
        ("wao_checkpoints", "Stored checkpoints", "checkpoints"),
    ] {
        let value = json.get(key).and_then(Value::as_u64).unwrap_or(0);
        out.push_str(&format!(
            "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}\n"
        ));
    }
    out
}

/// GET /api/v1/memory/unified-stats — 记忆与知识运维中心的薄聚合只读端点。
/// 一次性返回系统记忆四层(L0-L3) + 业务知识(知识库/知识包/本体) + 运行时的真实规模，
/// 供记忆中心/知识中心顶部 Dashboard 消费。L1/L3 当前无枚举接口，返回 null 并附说明。
pub(crate) async fn unified_stats_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    // ── L0 长期记忆 ──
    let l0_entries = match state.core.l0_store.count() {
        Ok(c) => json!(c),
        Err(e) => {
            tracing::warn!("unified-stats: L0 count failed: {}", e);
            json!(null)
        }
    };

    // ── L2 黑板 ──
    let l2_nodes = state.core.blackboard.node_count();
    let l2_bytes = state.core.blackboard.total_bytes();
    let l2_tasks = state.core.blackboard.list_task_summaries().len() as u64;

    // ── 业务知识：知识库（按类型分桶）+ 知识包 ──
    let (kb_total, kb_vector, kb_graph) = {
        let bases = state.knowledge_bases.read().await;
        let vector = bases
            .iter()
            .filter(|b| b.get("kb_type").and_then(|v| v.as_str()) == Some("vector"))
            .count() as u64;
        let graph = bases
            .iter()
            .filter(|b| b.get("kb_type").and_then(|v| v.as_str()) == Some("graph"))
            .count() as u64;
        (bases.len() as u64, vector, graph)
    };
    let kb_packs = state.knowledge_packs.read().await.len() as u64;

    // ── 本体层 ──
    let ont = crate::knowledge_graph::ontology_layer::ev_repair_ontology();

    Json(json!({
        "timestamp": jiff::Timestamp::now().strftime("%Y-%m-%dT%H:%M:%S%.f%:z").to_string(),
        "memory_tiers": {
            "l0_longterm": {
                "entries": l0_entries,
                "description": "Persistent long-term store (redb)"
            },
            "l1_session": {
                "sessions": null,
                "description": "In-memory session storage (not enumerable)"
            },
            "l2_blackboard": {
                "nodes": l2_nodes,
                "bytes": l2_bytes,
                "tasks": l2_tasks,
                "description": "Shared cross-agent blackboard (Oxigraph)"
            },
            "l3_projection": {
                "projections": null,
                "description": "Derived projection cache (stats not exposed)"
            }
        },
        "knowledge_bases": {
            "total": kb_total,
            "by_type": { "vector": kb_vector, "graph": kb_graph }
        },
        "knowledge_packs": kb_packs,
        "ontology": {
            "domain": ont.domain,
            "object_types": ont.object_types.len() as u64,
            "link_types": ont.link_types.len() as u64,
            "action_types": ont.action_types.len() as u64,
            "functions": ont.functions.len() as u64
        },
        "runtime": {
            "events": {
                "total_emitted": state.core.events.event_count(),
                "active_subscribers": state.core.events.subscriber_count()
            },
            "checkpoints": state.core.checkpoints.checkpoint_count(),
            "skills_registered": state.core.skills.skill_count(),
            "sandbox": crate::tools::builtin::sandbox::sandbox_runtime_snapshot(),
            "verify_first": crate::core::sa::verify_first_runtime_snapshot(),
            "memory_scheduler": crate::memory::scheduler::MemoryScheduler::runtime_snapshot(),
            "embedding_health": crate::memory::embedding_health_snapshot()
        }
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    use super::*;
    use crate::api::http::TEST_ENV_LOCK;
    use crate::config::settings::EmbeddingSettings;
    use crate::core::core_types::{CoreConfig, SemanticCore};
    use crate::gateway::unified_gateway::UnifiedGateway;

    fn test_state(dir: &std::path::Path) -> Arc<AppState> {
        let core = Arc::new(
            SemanticCore::new(CoreConfig {
                l0_storage_path: dir.join("l0").to_string_lossy().into_owned(),
                enable_metrics: false,
                ..CoreConfig::default()
            })
            .unwrap(),
        );
        let gateway = Arc::new(
            UnifiedGateway::new(&crate::config::GatewaySettings {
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
            config_info: Arc::new(tokio::sync::RwLock::new(serde_json::json!({}))),
            agents_info: serde_json::json!({}),
            mcp_servers: Arc::new(tokio::sync::RwLock::new(vec![])),
            user_agents: Arc::new(tokio::sync::RwLock::new(vec![])),
            prompts: Arc::new(crate::tools::prompt_registry::PromptRegistry::new()),
            kb_categories: Arc::new(tokio::sync::RwLock::new(vec![])),
            knowledge_bases: Arc::new(tokio::sync::RwLock::new(vec![])),
            knowledge_packs: Arc::new(tokio::sync::RwLock::new(vec![])),
            vector_store: Arc::new(arc_swap::ArcSwapOption::empty()),
            blob_store: None,
            task_executor: None,
            batch_manager: None,
            api_clients: Arc::new(tokio::sync::RwLock::new(vec![])),
            api_keys: Arc::new(tokio::sync::RwLock::new(vec![])),
            api_usage: Arc::new(crate::api::http::api_gov::ApiUsageState::default()),
            online_corpus_jobs: Arc::new(tokio::sync::RwLock::new(vec![])),
            online_corpus_queue_capacity: 1,
            invocations: crate::api::http::invocations::InvocationsRuntime::unavailable(),
            shutdown: tokio_util::sync::CancellationToken::new(),
        })
    }

    fn router_after_embedding_init(
        dir: &std::path::Path,
        embedding: &EmbeddingSettings,
    ) -> (axum::Router, Arc<AppState>) {
        std::env::set_var("AGENTOS_DATA_DIR", dir);
        let state = test_state(dir);
        let vector_store = crate::api::http::open_vector_store(embedding);
        let router = crate::api::http::build_router(
            state.core.clone(),
            state.gateway.clone(),
            state.kg_store.clone(),
            serde_json::json!({}),
            state.agents_info.clone(),
            vector_store,
            None,
            None,
            crate::config::OnlineCorpusWatcherSettings::default(),
            state.shutdown.clone(),
        );
        (router, state)
    }

    async fn get(router: &axum::Router, uri: &str) -> (StatusCode, Value) {
        let response = router
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, body)
    }

    fn fallback_embedding() -> EmbeddingSettings {
        EmbeddingSettings {
            enabled: false,
            ..EmbeddingSettings::default()
        }
    }

    fn unavailable_embedding() -> EmbeddingSettings {
        EmbeddingSettings {
            enabled: true,
            provider: "oneapi".into(),
            ..EmbeddingSettings::default()
        }
    }

    fn ollama_embedding(base_url: &str) -> EmbeddingSettings {
        let mut settings = EmbeddingSettings {
            enabled: true,
            provider: "ollama".into(),
            ..EmbeddingSettings::default()
        };
        settings.ollama.base_url = base_url.to_string();
        settings
    }

    async fn spawn_ollama_stub(
        listener: tokio::net::TcpListener,
    ) -> (
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => {
                        let Ok((mut socket, _)) = accepted else { break };
                        tokio::spawn(async move {
                            use tokio::io::{AsyncReadExt, AsyncWriteExt};
                            let mut buf = [0u8; 1024];
                            let _ = socket.read(&mut buf).await;
                            let _ = socket
                                .write_all(
                                    b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}",
                                )
                                .await;
                        });
                    }
                }
            }
        });
        (stop_tx, handle)
    }

    #[tokio::test]
    async fn ready_is_200_when_server_init_records_healthy_dependencies() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let saved = std::env::var("AGENTOS_DATA_DIR").ok();
        let (router, _) = router_after_embedding_init(dir.path(), &fallback_embedding());

        let (status, body) = get(&router, "/ready").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "ready");
        assert_eq!(body["dependencies"]["blackboard"]["status"], "ready");
        assert_eq!(body["dependencies"]["embedding"]["checked"], true);
        assert_eq!(body["dependencies"]["embedding"]["provider"], "fallback");
        assert_eq!(body["dependencies"]["embedding"]["status"], "ready");

        let (deep_status, deep) = get(&router, "/health?deep=1").await;
        assert_eq!(deep_status, StatusCode::OK);
        assert_eq!(deep["status"], "ready");

        let (live_status, _) = get(&router, "/health").await;
        assert_eq!(live_status, StatusCode::OK);

        match saved {
            Some(value) => std::env::set_var("AGENTOS_DATA_DIR", value),
            None => std::env::remove_var("AGENTOS_DATA_DIR"),
        }
    }

    #[tokio::test]
    async fn ready_is_503_when_embedding_init_falls_back_to_unavailable() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let saved = std::env::var("AGENTOS_DATA_DIR").ok();
        let (router, _) = router_after_embedding_init(dir.path(), &unavailable_embedding());

        let (status, body) = get(&router, "/ready").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "not_ready");
        assert_eq!(body["dependencies"]["embedding"]["checked"], true);
        assert_eq!(body["dependencies"]["embedding"]["provider"], "unavailable");
        assert_eq!(body["dependencies"]["embedding"]["status"], "degraded");

        let (deep_status, _) = get(&router, "/health?deep=1").await;
        assert_eq!(deep_status, StatusCode::SERVICE_UNAVAILABLE);

        let (live_status, live) = get(&router, "/health").await;
        assert_eq!(live_status, StatusCode::OK);
        assert_eq!(live["status"], "healthy");

        match saved {
            Some(value) => std::env::set_var("AGENTOS_DATA_DIR", value),
            None => std::env::remove_var("AGENTOS_DATA_DIR"),
        }
    }

    #[tokio::test]
    async fn ready_stays_200_when_terminal_lock_is_held_only_briefly() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let saved = std::env::var("AGENTOS_DATA_DIR").ok();
        let (router, state) = router_after_embedding_init(dir.path(), &fallback_embedding());
        let blackboard = state.core.blackboard.clone();
        let held = std::thread::spawn(move || {
            let _lock = blackboard.hold_terminal_lock_for_test();
            std::thread::sleep(std::time::Duration::from_millis(40));
        });
        std::thread::sleep(std::time::Duration::from_millis(5));

        let (status, body) = get(&router, "/ready").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["dependencies"]["blackboard"]["status"], "ready");
        held.join().unwrap();

        match saved {
            Some(value) => std::env::set_var("AGENTOS_DATA_DIR", value),
            None => std::env::remove_var("AGENTOS_DATA_DIR"),
        }
    }

    #[tokio::test]
    async fn ready_is_503_when_blackboard_probe_cannot_take_the_lock() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let saved = std::env::var("AGENTOS_DATA_DIR").ok();
        let (router, state) = router_after_embedding_init(dir.path(), &fallback_embedding());
        let blackboard = state.core.blackboard.clone();
        let held = std::thread::spawn(move || {
            let _lock = blackboard.hold_terminal_lock_for_test();
            std::thread::sleep(std::time::Duration::from_millis(1500));
        });
        std::thread::sleep(std::time::Duration::from_millis(50));

        let (status, body) = get(&router, "/ready").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["dependencies"]["blackboard"]["status"], "unavailable");
        held.join().unwrap();

        match saved {
            Some(value) => std::env::set_var("AGENTOS_DATA_DIR", value),
            None => std::env::remove_var("AGENTOS_DATA_DIR"),
        }
    }

    #[tokio::test]
    async fn ready_is_503_when_configured_embedding_backend_is_unreachable() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let saved = std::env::var("AGENTOS_DATA_DIR").ok();
        let (router, _) =
            router_after_embedding_init(dir.path(), &ollama_embedding("http://127.0.0.1:1"));

        let (status, body) = get(&router, "/ready").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "not_ready");
        assert_eq!(body["dependencies"]["embedding"]["checked"], true);
        assert_eq!(body["dependencies"]["embedding"]["provider"], "ollama");
        assert_eq!(body["dependencies"]["embedding"]["status"], "degraded");

        match saved {
            Some(value) => std::env::set_var("AGENTOS_DATA_DIR", value),
            None => std::env::remove_var("AGENTOS_DATA_DIR"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ready_follows_embedding_backend_after_probe_cache_expires() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let saved = std::env::var("AGENTOS_DATA_DIR").ok();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, server) = spawn_ollama_stub(listener).await;
        let (router, _) =
            router_after_embedding_init(dir.path(), &ollama_embedding(&format!("http://{addr}")));

        let (status, body) = get(&router, "/ready").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["dependencies"]["embedding"]["status"], "ready");

        let _ = stop.send(());
        server.await.unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(6)).await;

        let (status, body) = get(&router, "/ready").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["dependencies"]["embedding"]["status"], "degraded");

        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        let (stop, server) = spawn_ollama_stub(listener).await;
        tokio::time::sleep(std::time::Duration::from_secs(6)).await;

        let (status, body) = get(&router, "/ready").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["dependencies"]["embedding"]["status"], "ready");

        let _ = stop.send(());
        server.await.unwrap();
        match saved {
            Some(value) => std::env::set_var("AGENTOS_DATA_DIR", value),
            None => std::env::remove_var("AGENTOS_DATA_DIR"),
        }
    }
}
