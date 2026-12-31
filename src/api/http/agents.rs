//! 用户态 Agent CRUD 与持久化/图谱迁移。
//!
//! 路由仍由 `mod.rs` 的 `build_router` 组装；聊天/RAG 见 `chat.rs`。

use std::sync::Arc;

use axum::{body::Bytes, extract::State, http::StatusCode, response::IntoResponse, Json};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::iam::UserIdentity;
use super::{data_dir, AppState};

const MAX_AGENT_ID_BYTES: usize = 64;
const MAX_SYSTEM_PROMPT_BYTES: usize = 32 * 1024;
const MAX_MODEL_BYTES: usize = 128;
const MAX_OUTPUT_SCHEMA_BYTES: usize = 16 * 1024;
const MAX_AGENT_REVISIONS: usize = 100;
const RESERVED_AGENT_IDS: &[&str] = &["sa", "pa", "supervisor", "default"];

/// An immutable, executable snapshot of an agent definition.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct AgentDefinitionRevision {
    pub revision: String,
    pub system_prompt: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<Value>,
    /// Skill IRIs pinned on this revision. Absent on older revisions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skills: Option<Vec<String>>,
    /// Knowledge-pack ids pinned on this revision. Absent on older revisions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub knowledge_pack_ids: Option<Vec<String>>,
    /// SHA-256 of `system_prompt` at revision create time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_sha256: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AgentDefinitionLookupError {
    Missing,
}

/// Resolve one immutable definition snapshot within one tenant/project scope.
pub(crate) fn resolve_definition_revision(
    agents: &[Value],
    tenant_id: &str,
    project_id: &str,
    agent_id: &str,
    requested_revision: Option<&str>,
) -> Result<AgentDefinitionRevision, AgentDefinitionLookupError> {
    let agent = agents
        .iter()
        .find(|agent| {
            agent.get("id").and_then(Value::as_str) == Some(agent_id)
                && agent.get("tenant_id").and_then(Value::as_str) == Some(tenant_id)
                && agent.get("project_id").and_then(Value::as_str) == Some(project_id)
        })
        .ok_or(AgentDefinitionLookupError::Missing)?;
    let revisions = agent
        .get("revisions")
        .and_then(Value::as_array)
        .ok_or(AgentDefinitionLookupError::Missing)?;
    let revision = requested_revision
        .map(str::to_owned)
        .or_else(|| {
            agent
                .get("active_revision")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .ok_or(AgentDefinitionLookupError::Missing)?;
    revisions
        .iter()
        .find(|candidate| candidate.get("revision").and_then(Value::as_str) == Some(&revision))
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())
        .ok_or(AgentDefinitionLookupError::Missing)
}

fn valid_agent_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= MAX_AGENT_ID_BYTES
        && bytes[0].is_ascii_lowercase()
        && bytes.iter().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        })
        && !RESERVED_AGENT_IDS.contains(&id)
}

fn definition_request_error(message: &str) -> impl IntoResponse {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": "invalid_agent_definition", "message": message })),
    )
}

fn definition_payload_too_large(message: &str) -> axum::response::Response {
    (
        StatusCode::PAYLOAD_TOO_LARGE,
        Json(json!({ "error": "payload_too_large", "message": message })),
    )
        .into_response()
}

fn definition_model_error() -> axum::response::Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(json!({
            "error": "agent_model_not_configured",
            "message": "model must be configured by the server",
        })),
    )
        .into_response()
}

fn persist_error_response() -> axum::response::Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({
            "error": "agent_persistence_failed",
            "message": "agent definition could not be persisted",
        })),
    )
        .into_response()
}

async fn model_is_configured(state: &AppState, model: &str) -> bool {
    if state
        .gateway
        .configured_models()
        .iter()
        .any(|configured| configured == model)
    {
        return true;
    }
    let config = state.config_info.read().await;
    config
        .get("pricing")
        .and_then(|pricing| pricing.get("models"))
        .and_then(Value::as_array)
        .is_some_and(|models| {
            models
                .iter()
                .any(|entry| entry.get("model").and_then(Value::as_str) == Some(model))
        })
}

async fn validate_definition(
    state: &AppState,
    system_prompt: &str,
    model: &str,
    output_schema: Option<&Value>,
) -> Result<(), axum::response::Response> {
    if system_prompt.len() > MAX_SYSTEM_PROMPT_BYTES {
        return Err(definition_payload_too_large("system_prompt exceeds 32 KiB"));
    }
    if model.len() > MAX_MODEL_BYTES {
        return Err(definition_payload_too_large("model exceeds 128 bytes"));
    }
    if output_schema.is_some_and(|schema| {
        serde_json::to_vec(schema)
            .map(|bytes| bytes.len() > MAX_OUTPUT_SCHEMA_BYTES)
            .unwrap_or(true)
    }) {
        return Err(definition_payload_too_large("output_schema exceeds 16 KiB"));
    }
    if crate::utils::secret_scan::contains_plaintext_secret(system_prompt) {
        return Err(definition_request_error(
            "system_prompt must not contain plaintext credentials",
        )
        .into_response());
    }
    if !model_is_configured(state, model).await {
        return Err(definition_model_error());
    }
    Ok(())
}

/// 用户态 Agent 的持久化文件路径。
fn agents_store_path() -> std::path::PathBuf {
    data_dir().join("agents.json")
}

/// 启动时从磁盘加载用户态 Agent。文件不存在为空；损坏或不可读是错误。
pub(crate) fn load_user_agents() -> std::io::Result<Vec<Value>> {
    crate::utils::atomic_file::read_json_catalog_or_empty(&agents_store_path())
}

/// 将用户态 Agent 持久化到磁盘（pretty JSON），原子替换。
pub(crate) fn save_user_agents(agents: &[Value]) -> std::io::Result<()> {
    crate::utils::atomic_file::write_json_catalog(&agents_store_path(), agents)
}

/// Persists a staged agent list. Callers publish the staged value in memory
/// only after this succeeds, so an API success always survives a restart.
fn persist_user_agents(agents: &[Value]) -> std::io::Result<()> {
    save_user_agents(agents)
}

/// 从旧 knowledge_graph 值中解析知识库 uuid（形如 .../kb/{uuid}）。
fn extract_kb_uuid_from_graph(graph: &str) -> Option<String> {
    let idx = graph.rfind("/kb/")?;
    let candidate = graph[idx + 4..].split('/').next().unwrap_or_default();
    if candidate.len() == 36 && candidate.matches('-').count() == 4 {
        Some(candidate.to_string())
    } else {
        None
    }
}

/// 一次性幂等迁移：将存量 agent.knowledge_graph（旧「绑定知识图谱」单值）迁入知识包体系。
/// 策略（对每个 knowledge_graph 非空的 agent）：
///
///   1) 能解析出 KB uuid 且已有知识包的 graph_kb_ids 覆盖它 → 确保该包挂载到 agent，清空旧字段；
///   2) 否则能解析出 KB uuid → 新建知识包 {graph_kb_ids:[uuid]}，挂载并清空；
///   3) 否则（原始命名图）→ 新建知识包 {named_graph: 原值}，挂载并清空。
///
/// 返回 (agents_changed, packs_changed)；清空后再次运行不再产生变更（幂等）。
pub(crate) fn migrate_legacy_agent_graphs(
    agents: &mut [Value],
    packs: &mut Vec<Value>,
) -> (bool, bool) {
    let mut agents_changed = false;
    let mut packs_changed = false;
    for agent in agents.iter_mut() {
        let kg = agent
            .get("knowledge_graph")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        if kg.is_empty() {
            continue;
        }
        let agent_name = agent
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or("agent")
            .to_string();
        let mut pack_ids: Vec<String> = agent
            .get("knowledge_pack_ids")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();

        let kb_uuid = extract_kb_uuid_from_graph(&kg);
        let covering_pack_id = kb_uuid.as_ref().and_then(|uuid| {
            packs
                .iter()
                .find(|p| {
                    p.get("graph_kb_ids")
                        .and_then(|v| v.as_array())
                        .map(|a| a.iter().any(|x| x.as_str() == Some(uuid.as_str())))
                        .unwrap_or(false)
                })
                .and_then(|p| p.get("id").and_then(|v| v.as_str()).map(String::from))
        });

        use sha2::{Digest, Sha256};
        let migration_source = hex::encode(Sha256::digest(
            json!([
                agent.get("tenant_id"),
                agent.get("project_id"),
                agent.get("id"),
                agent_name,
                kg
            ])
            .to_string()
            .as_bytes(),
        ));
        let covering_pack_id = covering_pack_id.or_else(|| {
            packs
                .iter()
                .find(|p| p["legacy_migration_source"].as_str() == Some(migration_source.as_str()))
                .and_then(|p| p["id"].as_str())
                .map(str::to_owned)
        });

        let target_pack_id = match covering_pack_id {
            Some(pid) => pid,
            None => {
                let new_id = uuid::Uuid::new_v4().hyphenated().to_string();
                let mut pack = json!({
                    "id": new_id.clone(),
                    "legacy_migration_source": migration_source,
                    "name": format!("{}（图谱迁移）", agent_name),
                    "description": "由旧「绑定知识图谱」自动迁移生成",
                    "version": "1.0.0",
                    "icon": "Package",
                    "color": "amber",
                    "named_graph": "",
                    "vector_namespace": "",
                    "ontology_domain": "",
                    "stats": { "object_types": 0, "link_types": 0, "action_types": 0, "functions": 0 },
                    "category_ids": [],
                    "graph_kb_ids": [],
                    "vector_kb_ids": [],
                    "builtin": false,
                    "created_at": jiff::Timestamp::now().strftime("%Y-%m-%dT%H:%M:%S%.f%:z").to_string(),
                });
                match &kb_uuid {
                    Some(uuid) => pack["graph_kb_ids"] = json!([uuid]),
                    None => pack["named_graph"] = json!(kg),
                }
                packs.push(pack);
                packs_changed = true;
                new_id
            }
        };

        if !pack_ids.contains(&target_pack_id) {
            pack_ids.push(target_pack_id.clone());
        }
        if let Some(obj) = agent.as_object_mut() {
            obj.insert("knowledge_pack_ids".into(), json!(pack_ids));
            obj.insert("knowledge_graph".into(), json!(""));
            obj.remove("knowledge_graph_description");
            obj.insert(
                "updated_at".into(),
                json!(jiff::Timestamp::now()
                    .strftime("%Y-%m-%dT%H:%M:%S%.f%:z")
                    .to_string()),
            );
        }
        agents_changed = true;
        tracing::info!(
            "migrated legacy knowledge_graph for agent '{}' -> pack {}",
            agent_name,
            target_pack_id
        );
    }
    (agents_changed, packs_changed)
}

/// GET /api/v1/agents — 返回共享批处理目录与当前作用域的用户态 Agent。
pub(crate) async fn list_agents_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
) -> impl IntoResponse {
    let Some(claims) = identity.isolation_claims() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "verified isolation claims are required" })),
        )
            .into_response();
    };
    let mut agents: Vec<Value> = state
        .agents_info
        .get("agents")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let batch_count = agents.len();
    let user_agents: Vec<Value> = state
        .user_agents
        .read()
        .await
        .iter()
        .filter(|agent| {
            agent.get("tenant_id").and_then(Value::as_str) == Some(claims.tenant_id())
                && agent.get("project_id").and_then(Value::as_str) == Some(claims.project_id())
        })
        .cloned()
        .collect();
    let user_count = user_agents.len();
    agents.extend(user_agents);
    Json(json!({
        "count": agents.len(),
        "batch_count": batch_count,
        "user_count": user_count,
        "agents": agents,
    }))
    .into_response()
}

#[derive(Deserialize)]
pub struct AgentCreateRequest {
    /// A tenant/project-local identifier. Omitted only for legacy user agents.
    pub id: Option<String>,
    pub name: String,
    pub description: Option<String>,
    pub business_domain: Option<String>,
    #[serde(default)]
    pub skills: Vec<String>,
    /// 关联的知识包 id 列表（Agent → N 知识包）。
    #[serde(default)]
    pub knowledge_pack_ids: Vec<String>,
    pub enabled: Option<bool>,
    pub icon: Option<String>,
    pub color: Option<String>,
    pub system_prompt: Option<String>,
    pub model: Option<String>,
    /// Stored verbatim. Terminal output validation is deliberately outside this
    /// definition-layer contract.
    pub output_schema: Option<Value>,
}

/// POST /api/v1/agents — 创建用户态 Agent 并持久化
pub(crate) async fn create_agent_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    Json(req): Json<AgentCreateRequest>,
) -> impl IntoResponse {
    let claims = match identity.isolation_claims() {
        Some(claims) => claims,
        None => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "verified isolation claims required for agent creation" })),
            )
                .into_response()
        }
    };
    if let Err(error) = identity.require_control_plane_da_or_platform_admin("agent writes") {
        return error.into_response();
    }
    {
        let packs = state.knowledge_packs.read().await;
        for pack_id in &req.knowledge_pack_ids {
            let Some(pack) = packs
                .iter()
                .find(|pack| pack.get("id").and_then(Value::as_str) == Some(pack_id.as_str()))
            else {
                continue;
            };
            if let Err(error) = crate::api::http::chat::validate_keyword_retrieval_config(pack) {
                return (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(
                        json!({ "error": format!("invalid mounted pack configuration: {error}") }),
                    ),
                )
                    .into_response();
            }
        }
    }
    let is_definition = req.id.is_some()
        || req.system_prompt.is_some()
        || req.model.is_some()
        || req.output_schema.is_some();
    let id = req
        .id
        .unwrap_or_else(|| format!("agent_{}", uuid::Uuid::new_v4().simple()));
    if is_definition && !valid_agent_id(&id) {
        return definition_request_error(
            "agent id must start with a lowercase letter and contain only lowercase letters, digits, hyphens, or underscores (maximum 64 bytes)",
        )
        .into_response();
    }
    let definition = match (req.system_prompt, req.model) {
        (Some(system_prompt), Some(model))
            if !system_prompt.trim().is_empty() && !model.trim().is_empty() =>
        {
            if let Err(response) =
                validate_definition(&state, &system_prompt, &model, req.output_schema.as_ref())
                    .await
            {
                return response;
            }
            Some(AgentDefinitionRevision {
                revision: "1".into(),
                prompt_sha256: Some(crate::skill_package::sha256_hex(system_prompt.as_bytes())),
                system_prompt,
                model,
                output_schema: req.output_schema,
                skills: Some(req.skills.clone()),
                knowledge_pack_ids: Some(req.knowledge_pack_ids.clone()),
                created_at: jiff::Timestamp::now()
                    .strftime("%Y-%m-%dT%H:%M:%S%.f%:z")
                    .to_string(),
            })
        }
        (None, None) if !is_definition => None,
        _ => {
            return definition_request_error(
                "agent definitions require non-empty system_prompt and model",
            )
            .into_response()
        }
    };
    let mut agent = json!({
        "id": id,
        "name": req.name,
        "description": req.description.unwrap_or_default(),
        "business_domain": req.business_domain.unwrap_or_default(),
        "skills": req.skills,
        "knowledge_pack_ids": req.knowledge_pack_ids,
        "enabled": req.enabled.unwrap_or(true),
        "icon": req.icon.unwrap_or_else(|| "Bot".to_string()),
        "color": req.color.unwrap_or_else(|| "bg-blue-500".to_string()),
        "source": "user",
        "tenant_id": claims.tenant_id(),
        "project_id": claims.project_id(),
        "created_at": jiff::Timestamp::now().strftime("%Y-%m-%dT%H:%M:%S%.f%:z").to_string(),
    });
    let mut guard = state.user_agents.write().await;
    if guard.iter().any(|existing| {
        existing.get("id").and_then(Value::as_str) == agent.get("id").and_then(Value::as_str)
            && existing.get("tenant_id").and_then(Value::as_str) == Some(claims.tenant_id())
            && existing.get("project_id").and_then(Value::as_str) == Some(claims.project_id())
    }) {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "agent_id_conflict", "message": "agent id already exists in this tenant and project" })),
        )
            .into_response();
    }
    if let Some(definition) = definition {
        let definition = serde_json::to_value(definition).expect("definition serializes");
        agent["active_revision"] = json!("1");
        agent["revisions"] = json!([definition]);
    }
    let id = agent["id"].as_str().unwrap_or("").to_string();
    let mut next = guard.clone();
    next.push(agent.clone());
    if let Err(error) = persist_user_agents(&next) {
        tracing::error!(error = %error, "failed to persist created agent");
        return persist_error_response();
    }
    *guard = next;
    (
        StatusCode::CREATED,
        Json(json!({ "id": id, "status": "created", "agent": agent })),
    )
        .into_response()
}

#[derive(Deserialize)]
pub(crate) struct AgentRevisionCreateRequest {
    pub system_prompt: String,
    pub model: String,
    pub output_schema: Option<Value>,
}

/// GET /api/v1/agents/:id/revisions — list immutable definition snapshots.
pub(crate) async fn list_agent_revisions_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(claims) = identity.isolation_claims() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "verified isolation claims are required" })),
        )
            .into_response();
    };
    let guard = state.user_agents.read().await;
    let Some(agent) = guard.iter().find(|agent| {
        agent.get("id").and_then(Value::as_str) == Some(id.as_str())
            && agent.get("tenant_id").and_then(Value::as_str) == Some(claims.tenant_id())
            && agent.get("project_id").and_then(Value::as_str) == Some(claims.project_id())
    }) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "agent not found" })),
        )
            .into_response();
    };
    let Some(revisions) = agent.get("revisions").and_then(Value::as_array) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "agent not found" })),
        )
            .into_response();
    };
    Json(json!({
        "agent_id": id,
        "active_revision": agent.get("active_revision").cloned().unwrap_or(Value::Null),
        "revisions": revisions,
    }))
    .into_response()
}

/// POST /api/v1/agents/:id/revisions — append an immutable definition snapshot.
pub(crate) async fn create_agent_revision_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    axum::extract::Path(id): axum::extract::Path<String>,
    body: Bytes,
) -> impl IntoResponse {
    let Some(claims) = identity.isolation_claims() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "verified isolation claims are required" })),
        )
            .into_response();
    };
    if let Err(error) = identity.require_control_plane_da_or_platform_admin("agent writes") {
        return error.into_response();
    }
    let req: AgentRevisionCreateRequest = match serde_json::from_slice(&body) {
        Ok(req) => req,
        Err(_) => {
            return definition_request_error(
                "agent revision request must contain system_prompt and model strings",
            )
            .into_response()
        }
    };
    if req.system_prompt.trim().is_empty() || req.model.trim().is_empty() {
        return definition_request_error(
            "agent definitions require non-empty system_prompt and model",
        )
        .into_response();
    }
    if let Err(response) = validate_definition(
        &state,
        &req.system_prompt,
        &req.model,
        req.output_schema.as_ref(),
    )
    .await
    {
        return response;
    }
    let mut guard = state.user_agents.write().await;
    let Some(index) = guard.iter().position(|agent| {
        agent.get("id").and_then(Value::as_str) == Some(id.as_str())
            && agent.get("tenant_id").and_then(Value::as_str) == Some(claims.tenant_id())
            && agent.get("project_id").and_then(Value::as_str) == Some(claims.project_id())
    }) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "agent not found" })),
        )
            .into_response();
    };
    let mut next = guard.clone();
    let agent = &mut next[index];
    let skills = agent
        .get("skills")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let knowledge_pack_ids = agent
        .get("knowledge_pack_ids")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let Some(revisions) = agent.get_mut("revisions").and_then(Value::as_array_mut) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "agent not found" })),
        )
            .into_response();
    };
    if revisions.len() >= MAX_AGENT_REVISIONS {
        return definition_payload_too_large("agent cannot have more than 100 revisions");
    }
    let next_revision = revisions
        .iter()
        .filter_map(|revision| revision.get("revision").and_then(Value::as_str))
        .filter_map(|revision| revision.parse::<u64>().ok())
        .max()
        .unwrap_or(0)
        + 1;
    let revision = AgentDefinitionRevision {
        revision: next_revision.to_string(),
        prompt_sha256: Some(crate::skill_package::sha256_hex(
            req.system_prompt.as_bytes(),
        )),
        system_prompt: req.system_prompt,
        model: req.model,
        output_schema: req.output_schema,
        skills: Some(skills),
        knowledge_pack_ids: Some(knowledge_pack_ids),
        created_at: jiff::Timestamp::now()
            .strftime("%Y-%m-%dT%H:%M:%S%.f%:z")
            .to_string(),
    };
    let revision_value = serde_json::to_value(&revision).expect("definition serializes");
    revisions.push(revision_value);
    if let Some(object) = agent.as_object_mut() {
        object.insert(
            "updated_at".into(),
            json!(jiff::Timestamp::now()
                .strftime("%Y-%m-%dT%H:%M:%S%.f%:z")
                .to_string()),
        );
    }
    if let Err(error) = persist_user_agents(&next) {
        tracing::error!(error = %error, "failed to persist agent revision");
        return persist_error_response();
    }
    *guard = next;
    (
        StatusCode::CREATED,
        Json(json!({ "agent_id": id, "revision": revision })),
    )
        .into_response()
}

/// POST /api/v1/agents/:id/revisions/:revision/activate — select a previous
/// immutable snapshot as the active revision.
pub(crate) async fn activate_agent_revision_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    axum::extract::Path((id, revision)): axum::extract::Path<(String, String)>,
) -> impl IntoResponse {
    let Some(claims) = identity.isolation_claims() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "verified isolation claims are required" })),
        )
            .into_response();
    };
    if let Err(error) = identity.require_control_plane_da_or_platform_admin("agent writes") {
        return error.into_response();
    }
    let mut guard = state.user_agents.write().await;
    let Some(index) = guard.iter().position(|agent| {
        agent.get("id").and_then(Value::as_str) == Some(id.as_str())
            && agent.get("tenant_id").and_then(Value::as_str) == Some(claims.tenant_id())
            && agent.get("project_id").and_then(Value::as_str) == Some(claims.project_id())
    }) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "agent not found" })),
        )
            .into_response();
    };
    let mut next = guard.clone();
    let agent = &mut next[index];
    let found = agent
        .get("revisions")
        .and_then(Value::as_array)
        .is_some_and(|revisions| {
            revisions.iter().any(|candidate| {
                candidate.get("revision").and_then(Value::as_str) == Some(revision.as_str())
            })
        });
    if !found {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "agent revision not found" })),
        )
            .into_response();
    }
    if let Some(object) = agent.as_object_mut() {
        object.insert("active_revision".into(), json!(revision));
        object.insert(
            "updated_at".into(),
            json!(jiff::Timestamp::now()
                .strftime("%Y-%m-%dT%H:%M:%S%.f%:z")
                .to_string()),
        );
    }
    let active_revision = agent["active_revision"].clone();
    if let Err(error) = persist_user_agents(&next) {
        tracing::error!(error = %error, "failed to persist activated agent revision");
        return persist_error_response();
    }
    *guard = next;
    Json(json!({ "agent_id": id, "active_revision": active_revision })).into_response()
}

/// PUT /api/v1/agents/:id — 更新用户态 Agent 并持久化
pub(crate) async fn update_agent_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    axum::extract::Path(id): axum::extract::Path<String>,
    Json(patch): Json<Value>,
) -> impl IntoResponse {
    let Some(claims) = identity.isolation_claims() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "verified isolation claims are required" })),
        )
            .into_response();
    };
    if let Err(error) = identity.require_control_plane_da_or_platform_admin("agent writes") {
        return error.into_response();
    }
    if let Some(pack_ids) = patch.get("knowledge_pack_ids").and_then(Value::as_array) {
        let packs = state.knowledge_packs.read().await;
        for pack_id in pack_ids.iter().filter_map(Value::as_str) {
            if let Some(pack) = packs
                .iter()
                .find(|pack| pack.get("id").and_then(Value::as_str) == Some(pack_id))
            {
                if let Err(error) = crate::api::http::chat::validate_keyword_retrieval_config(pack)
                {
                    return (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        Json(json!({ "error": format!("invalid mounted pack configuration: {error}") })),
                    )
                        .into_response();
                }
            }
        }
    }
    let mut guard = state.user_agents.write().await;
    let found = guard.iter().position(|agent| {
        agent.get("id").and_then(Value::as_str) == Some(id.as_str())
            && agent.get("tenant_id").and_then(Value::as_str) == Some(claims.tenant_id())
            && agent.get("project_id").and_then(Value::as_str) == Some(claims.project_id())
    });
    match found {
        Some(index) => {
            if patch.as_object().is_some_and(|patch_obj| {
                patch_obj.keys().any(|key| {
                    matches!(
                        key.as_str(),
                        "active_revision" | "revisions" | "system_prompt" | "model" | "output_schema"
                    )
                })
            }) {
                return definition_request_error(
                    "agent revisions are immutable; create a revision or activate an existing revision",
                )
                .into_response();
            }
            let mut next = guard.clone();
            let agent = &mut next[index];
            if let (Some(obj), Some(patch_obj)) = (agent.as_object_mut(), patch.as_object()) {
                for (k, v) in patch_obj {
                    if matches!(
                        k.as_str(),
                        "id" | "source" | "created_at" | "tenant_id" | "project_id"
                    ) {
                        continue;
                    }
                    obj.insert(k.clone(), v.clone());
                }
                obj.insert("updated_at".into(), json!(jiff::Timestamp::now().strftime("%Y-%m-%dT%H:%M:%S%.f%:z").to_string()));
            }
            let updated = agent.clone();
            if let Err(error) = persist_user_agents(&next) {
                tracing::error!(error = %error, "failed to persist updated agent");
                return persist_error_response();
            }
            *guard = next;
            (
                StatusCode::OK,
                Json(json!({ "status": "updated", "agent": updated })),
            )
        }
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "agent not found" })),
        ),
    }
    .into_response()
}

/// DELETE /api/v1/agents/:id — 删除用户态 Agent 并持久化
pub(crate) async fn delete_agent_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(claims) = identity.isolation_claims() else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "verified isolation claims are required" })),
        )
            .into_response();
    };
    if let Err(error) = identity.require_control_plane_da_or_platform_admin("agent writes") {
        return error.into_response();
    }
    let mut guard = state.user_agents.write().await;
    let before = guard.len();
    let mut next = guard.clone();
    next.retain(|agent| {
        !(agent.get("id").and_then(Value::as_str) == Some(id.as_str())
            && agent.get("tenant_id").and_then(Value::as_str) == Some(claims.tenant_id())
            && agent.get("project_id").and_then(Value::as_str) == Some(claims.project_id()))
    });
    if next.len() == before {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "agent not found" })),
        )
            .into_response();
    }
    if let Err(error) = persist_user_agents(&next) {
        tracing::error!(error = %error, "failed to persist deleted agent");
        return persist_error_response();
    }
    *guard = next;
    (
        StatusCode::OK,
        Json(json!({ "status": "deleted", "id": id })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::{
        body::{to_bytes, Body},
        http::{Request, StatusCode},
        routing::{get, post, put},
        Router,
    };
    use jsonwebtoken::{encode, EncodingKey, Header};
    use tower::ServiceExt;

    use super::*;
    use crate::{
        api::http::{api_gov::ApiUsageState, iam::JwtClaims, AppState, TEST_ENV_LOCK},
        config::GatewaySettings,
        core::core_types::{CoreConfig, SemanticCore},
        gateway::unified_gateway::UnifiedGateway,
        tools::prompt_registry::PromptRegistry,
    };

    fn test_state(path: &std::path::Path) -> Arc<AppState> {
        let core = Arc::new(
            SemanticCore::new(CoreConfig {
                l0_storage_path: path.join("l0").display().to_string(),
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
                model_mapping: Default::default(),
            })
            .unwrap(),
        );
        Arc::new(AppState {
            core,
            gateway,
            kg_store: Arc::new(oxigraph::store::Store::new().unwrap()),
            config_info: Arc::new(tokio::sync::RwLock::new(json!({}))),
            agents_info: json!({"agents": [{"id": "platform-agent", "source": "platform"}]}),
            mcp_servers: Arc::new(tokio::sync::RwLock::new(vec![])),
            user_agents: Arc::new(tokio::sync::RwLock::new(vec![
                json!({"id": "agent-a", "name": "Agent A", "source": "user", "tenant_id": "tenant-a", "project_id": "project-a", "created_at": "2026-01-01T00:00:00Z"}),
                json!({"id": "agent-b", "name": "Agent B", "source": "user", "tenant_id": "tenant-b", "project_id": "project-a", "created_at": "2026-01-01T00:00:00Z"}),
                json!({"id": "legacy-agent", "name": "Legacy", "source": "user"}),
            ])),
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
                roles: vec!["DA".into()],
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
                .expect("non-empty HMAC secret"),
        )
        .unwrap()
    }

    async fn request(router: &Router, request: Request<Body>) -> (StatusCode, Value) {
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    #[tokio::test]
    async fn agent_crud_requires_claims_and_never_exposes_other_scopes() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let previous_auth_mode = std::env::var_os("AGENTOS_AUTH_MODE");
        let previous_jwt_secret = std::env::var_os("AGENTOS_JWT_SECRET");
        let previous_data_dir = std::env::var_os("AGENTOS_DATA_DIR");
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        std::env::set_var(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long",
        );
        let temp = tempfile::tempdir().unwrap();
        std::env::set_var("AGENTOS_DATA_DIR", temp.path());

        let state = test_state(temp.path());
        let router = Router::new()
            .route("/api/v1/agents", get(list_agents_handler))
            .route(
                "/api/v1/agents/:id",
                put(update_agent_handler).delete(delete_agent_handler),
            )
            .with_state(state.clone());

        let (status, _) = request(
            &router,
            Request::builder()
                .method("GET")
                .uri("/api/v1/agents")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let tenant_a_token = jwt("tenant-a", "project-a");
        let (status, listed) = request(
            &router,
            Request::builder()
                .method("GET")
                .uri("/api/v1/agents")
                .header("authorization", format!("Bearer {tenant_a_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(listed["user_count"], 1);
        assert!(listed.to_string().contains("platform-agent"));
        assert!(listed.to_string().contains("agent-a"));
        assert!(!listed.to_string().contains("agent-b"));
        assert!(!listed.to_string().contains("legacy-agent"));

        for method in ["PUT", "DELETE"] {
            let mut builder = Request::builder()
                .method(method)
                .uri("/api/v1/agents/agent-b")
                .header("authorization", format!("Bearer {tenant_a_token}"));
            if method == "PUT" {
                builder = builder.header("content-type", "application/json");
            }
            let (status, body) = request(
                &router,
                builder
                    .body(if method == "PUT" {
                        Body::from(json!({"name": "attacker"}).to_string())
                    } else {
                        Body::empty()
                    })
                    .unwrap(),
            )
            .await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            assert!(!body.to_string().contains("agent-b"));
        }

        let (status, updated) = request(
            &router,
            Request::builder()
                .method("PUT")
                .uri("/api/v1/agents/agent-a")
                .header("authorization", format!("Bearer {tenant_a_token}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"name": "Updated A", "tenant_id": "tenant-b", "project_id": "other", "id": "other"}).to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(updated["agent"]["name"], "Updated A");
        assert_eq!(updated["agent"]["tenant_id"], "tenant-a");
        assert_eq!(updated["agent"]["project_id"], "project-a");
        assert_eq!(updated["agent"]["id"], "agent-a");

        let (status, _) = request(
            &router,
            Request::builder()
                .method("DELETE")
                .uri("/api/v1/agents/agent-a")
                .header("authorization", format!("Bearer {tenant_a_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        restore_env("AGENTOS_AUTH_MODE", previous_auth_mode);
        restore_env("AGENTOS_JWT_SECRET", previous_jwt_secret);
        restore_env("AGENTOS_DATA_DIR", previous_data_dir);
    }

    #[tokio::test]
    async fn definitions_are_scoped_immutable_and_can_roll_back() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let previous_auth_mode = std::env::var_os("AGENTOS_AUTH_MODE");
        let previous_jwt_secret = std::env::var_os("AGENTOS_JWT_SECRET");
        let previous_data_dir = std::env::var_os("AGENTOS_DATA_DIR");
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        std::env::set_var(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long",
        );
        let temp = tempfile::tempdir().unwrap();
        std::env::set_var("AGENTOS_DATA_DIR", temp.path());

        let state = test_state(temp.path());
        let router = Router::new()
            .route("/api/v1/agents", post(create_agent_handler))
            .route("/api/v1/agents/:id", put(update_agent_handler))
            .route(
                "/api/v1/agents/:id/revisions",
                get(list_agent_revisions_handler).post(create_agent_revision_handler),
            )
            .route(
                "/api/v1/agents/:id/revisions/:revision/activate",
                post(activate_agent_revision_handler),
            )
            .with_state(state.clone());
        let tenant_a = jwt("tenant-a", "project-a");
        let tenant_b = jwt("tenant-b", "project-a");

        let (status, created) = request(
            &router,
            Request::builder()
                .method("POST")
                .uri("/api/v1/agents")
                .header("authorization", format!("Bearer {tenant_a}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "id": "research_agent",
                        "name": "Research",
                        "system_prompt": "Use concise answers.",
                        "model": "test-model",
                        "output_schema": {"$id": "result-v1"}
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(created["agent"]["active_revision"], "1");

        let (status, _) = request(
            &router,
            Request::builder()
                .method("POST")
                .uri("/api/v1/agents")
                .header("authorization", format!("Bearer {tenant_a}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "id": "research_agent",
                        "name": "Duplicate",
                        "system_prompt": "Use concise answers.",
                        "model": "test-model"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);

        let (status, revised) = request(
            &router,
            Request::builder()
                .method("POST")
                .uri("/api/v1/agents/research_agent/revisions")
                .header("authorization", format!("Bearer {tenant_a}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"system_prompt": "Use detailed answers.", "model": "test-model"})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(revised["revision"]["revision"], "2");

        let (status, _) = request(
            &router,
            Request::builder()
                .method("POST")
                .uri("/api/v1/agents/research_agent/revisions")
                .header("authorization", format!("Bearer {tenant_b}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"system_prompt": "foreign", "model": "test-model"}).to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = request(
            &router,
            Request::builder()
                .method("POST")
                .uri("/api/v1/agents/research_agent/revisions/1/activate")
                .header("authorization", format!("Bearer {tenant_b}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, _) = request(
            &router,
            Request::builder()
                .method("PUT")
                .uri("/api/v1/agents/research_agent")
                .header("authorization", format!("Bearer {tenant_a}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"name": "must-not-persist", "model": "changed"}).to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            state
                .user_agents
                .read()
                .await
                .iter()
                .find(|agent| agent["id"] == "research_agent")
                .unwrap()["name"],
            "Research",
        );

        let (status, rolled_back) = request(
            &router,
            Request::builder()
                .method("POST")
                .uri("/api/v1/agents/research_agent/revisions/1/activate")
                .header("authorization", format!("Bearer {tenant_a}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(rolled_back["active_revision"], "1");

        let (status, _) = request(
            &router,
            Request::builder()
                .method("GET")
                .uri("/api/v1/agents/research_agent/revisions")
                .header("authorization", format!("Bearer {tenant_b}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let definitions = state.user_agents.read().await;
        let revision = resolve_definition_revision(
            &definitions,
            "tenant-a",
            "project-a",
            "research_agent",
            None,
        )
        .unwrap();
        assert_eq!(revision.revision, "1");
        assert_eq!(revision.model, "test-model");
        drop(definitions);

        let revisions: Vec<Value> = (1..=MAX_AGENT_REVISIONS)
            .map(|number| {
                json!({
                    "revision": number.to_string(),
                    "system_prompt": "bounded",
                    "model": "test-model",
                    "created_at": "2026-01-01T00:00:00Z"
                })
            })
            .collect();
        state.user_agents.write().await.push(json!({
            "id": "capped_agent",
            "tenant_id": "tenant-a",
            "project_id": "project-a",
            "active_revision": "100",
            "revisions": revisions
        }));
        let (status, _) = request(
            &router,
            Request::builder()
                .method("POST")
                .uri("/api/v1/agents/capped_agent/revisions")
                .header("authorization", format!("Bearer {tenant_a}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"system_prompt": "one more", "model": "test-model"}).to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

        restore_env("AGENTOS_AUTH_MODE", previous_auth_mode);
        restore_env("AGENTOS_JWT_SECRET", previous_jwt_secret);
        restore_env("AGENTOS_DATA_DIR", previous_data_dir);
    }

    #[tokio::test]
    async fn agent_mounts_reject_invalid_pack_rules_before_persistence() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let previous_auth_mode = std::env::var_os("AGENTOS_AUTH_MODE");
        let previous_jwt_secret = std::env::var_os("AGENTOS_JWT_SECRET");
        let temp = tempfile::tempdir().unwrap();
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        std::env::set_var(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long",
        );
        let state = test_state(temp.path());
        *state.knowledge_packs.write().await = vec![json!({
            "id": "invalid-pack",
            "builtin": false,
            "keyword_retrieval": {"rules": [{"mode": "x"}]}
        })];
        let router = Router::new()
            .route("/api/v1/agents", post(create_agent_handler))
            .route("/api/v1/agents/:id", put(update_agent_handler))
            .with_state(state.clone());
        let token = jwt("tenant-a", "project-a");
        let (status, _) = request(
            &router,
            Request::builder().method("POST").uri("/api/v1/agents")
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(json!({"id":"blocked-agent","name":"Blocked","knowledge_pack_ids":["invalid-pack"]}).to_string())).unwrap(),
        ).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(!state
            .user_agents
            .read()
            .await
            .iter()
            .any(|agent| agent["id"] == "blocked-agent"));
        let (status, _) = request(
            &router,
            Request::builder()
                .method("PUT")
                .uri("/api/v1/agents/agent-a")
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"knowledge_pack_ids":["invalid-pack"]}).to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(state
            .user_agents
            .read()
            .await
            .iter()
            .find(|agent| agent["id"] == "agent-a")
            .unwrap()
            .get("knowledge_pack_ids")
            .is_none());
        restore_env("AGENTOS_AUTH_MODE", previous_auth_mode);
        restore_env("AGENTOS_JWT_SECRET", previous_jwt_secret);
    }

    #[tokio::test]
    async fn definition_validation_bounds_models_and_secrets() {
        let temp = tempfile::tempdir().unwrap();
        let state = test_state(temp.path());

        assert!(validate_definition(&state, "safe", "test-model", None)
            .await
            .is_ok());
        assert_eq!(
            validate_definition(
                &state,
                &"x".repeat(MAX_SYSTEM_PROMPT_BYTES + 1),
                "test-model",
                None,
            )
            .await
            .unwrap_err()
            .status(),
            StatusCode::PAYLOAD_TOO_LARGE
        );
        assert_eq!(
            validate_definition(&state, "safe", &"m".repeat(MAX_MODEL_BYTES + 1), None)
                .await
                .unwrap_err()
                .status(),
            StatusCode::PAYLOAD_TOO_LARGE
        );
        assert_eq!(
            validate_definition(
                &state,
                "safe",
                "test-model",
                Some(&json!({"value": "x".repeat(MAX_OUTPUT_SCHEMA_BYTES)})),
            )
            .await
            .unwrap_err()
            .status(),
            StatusCode::PAYLOAD_TOO_LARGE
        );
        assert_eq!(
            validate_definition(
                &state,
                "credential ghp_abcdefghijklmnopqrstuvwxyz0123456789",
                "test-model",
                None,
            )
            .await
            .unwrap_err()
            .status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            validate_definition(&state, "safe", "unpriced-model", None)
                .await
                .unwrap_err()
                .status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert!(!valid_agent_id("sa"));
        assert!(!valid_agent_id("default"));
        assert!(valid_agent_id("agent_123"));
    }

    fn leftover_temporaries(dir: &std::path::Path) -> Vec<String> {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.contains(".tmp"))
            .collect()
    }

    #[test]
    fn atomic_write_replaces_file_and_leaves_no_temporary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested").join("agents.json");

        crate::utils::atomic_file::write_file_atomically(&path, b"[1]").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"[1]");

        crate::utils::atomic_file::write_file_atomically(&path, b"[1,2]").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"[1,2]");
        assert!(leftover_temporaries(path.parent().unwrap()).is_empty());
    }

    #[test]
    fn atomic_write_failure_keeps_target_and_cleans_temporary() {
        let dir = tempfile::tempdir().unwrap();
        // A non-empty directory at the target path makes the final rename fail.
        let path = dir.path().join("agents.json");
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join("keep"), b"original").unwrap();

        assert!(crate::utils::atomic_file::write_file_atomically(&path, b"[]").is_err());
        assert_eq!(std::fs::read(path.join("keep")).unwrap(), b"original");
        assert!(leftover_temporaries(dir.path()).is_empty());
    }

    #[test]
    fn interrupted_named_graph_migration_reuses_persisted_pack() {
        let source = json!({"id":"a","name":"operator","knowledge_graph":"urn:custom:handbook"});
        let mut packs = vec![];
        let mut first = vec![source.clone()];
        assert_eq!(
            migrate_legacy_agent_graphs(&mut first, &mut packs),
            (true, true)
        );
        let mut after_restart = vec![source];
        assert_eq!(
            migrate_legacy_agent_graphs(&mut after_restart, &mut packs),
            (true, false)
        );
        assert_eq!(
            first[0]["knowledge_pack_ids"],
            after_restart[0]["knowledge_pack_ids"]
        );
        assert_eq!(packs.len(), 1);
    }

    #[test]
    fn save_user_agents_round_trips_through_atomic_write() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let previous_data_dir = std::env::var_os("AGENTOS_DATA_DIR");
        std::env::set_var("AGENTOS_DATA_DIR", dir.path());

        let agents = vec![json!({"id": "agent-a", "name": "Agent A"})];
        save_user_agents(&agents).unwrap();
        assert_eq!(load_user_agents().unwrap(), agents);
        save_user_agents(&[]).unwrap();
        assert!(load_user_agents().unwrap().is_empty());
        assert!(leftover_temporaries(dir.path()).is_empty());

        restore_env("AGENTOS_DATA_DIR", previous_data_dir);
    }

    fn restore_env(name: &str, previous: Option<std::ffi::OsString>) {
        if let Some(value) = previous {
            std::env::set_var(name, value);
        } else {
            std::env::remove_var(name);
        }
    }
}
