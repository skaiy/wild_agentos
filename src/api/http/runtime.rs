//! 运行时只读观测：health / metrics / unified-stats。
//!
//! `live_runtime_hardening_fields` 亦供 `mod.rs` 的 config 处理器复用。

use std::sync::Arc;

use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::Serialize;
use serde_json::{json, Value};

use super::iam::UserIdentity;
use super::AppState;

#[derive(Serialize)]
pub struct HealthResponse {
    pub status: String,
    pub version: String,
}

pub(crate) async fn health_handler() -> impl IntoResponse {
    Json(HealthResponse {
        status: "healthy".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
    })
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
