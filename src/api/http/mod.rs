use std::sync::Arc;

use axum::{
    extract::{DefaultBodyLimit, Query},
    response::{IntoResponse, Response},
    routing::{delete, get, post, put},
    Json, Router,
};
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::batch::manager::BatchAgentManager;
use crate::blob::BlobStore;
use crate::core::core_types::SemanticCore;
use crate::gateway::unified_gateway::UnifiedGateway;
use crate::memory::hyperspace_store::HyperspaceStore;
use crate::tools::prompt_registry::PromptRegistry;

/// Shared handle to the platform Batch Agent manager (Option<..> allows tests to omit it,
/// inner Option matches the gRPC server's take-on-shutdown lifecycle).
pub type SharedBatchManager = Arc<tokio::sync::Mutex<Option<BatchAgentManager>>>;

/// 可原子热替换的向量库句柄：HTTP 路由 / gRPC / 任务执行器 / SA 工具链共享同一容器。
/// 内层 `None` 表示向量检索禁用（embedding 初始化失败或尚未配置）。
/// embedding 配置变更时通过 `ArcSwapOption::store` 原子换入新维度的库，无需重启进程。
pub type SharedVectorStore = Arc<arc_swap::ArcSwapOption<HyperspaceStore>>;

pub mod api_gov;
pub mod iam;
use api_gov::{ApiClient, ApiKey, ApiUsageState};
pub mod action_preview;
mod action_preview_body;
pub mod agents;
pub mod api_clients;
pub mod artifacts;
pub mod chat;
pub mod client_audit;
pub mod config;
pub mod core_ops;
pub mod corpus_jobs;
pub mod corpus_watchers;
pub mod guard;
pub(crate) mod invocations;
pub(crate) mod invocations_enforcement;
pub(crate) mod invocations_execution;
pub mod invocations_input_ref;
pub(crate) mod invocations_store;
pub mod kb;
pub mod market;
pub mod mcp;
pub mod mcp_skills;
pub mod models;
pub mod ontology;
pub mod ontology_guardrails;
pub mod prompts;
pub(crate) mod provider_outbound;
pub mod runtime;
pub mod skills;
pub mod task_body;
pub mod task_cancel;
pub mod tasks;

/// Parse a query string only after the handler has authenticated the caller.
///
/// Axum's `Query` extractor rejects malformed input before a handler runs,
/// which would otherwise expose parser behavior to unauthenticated callers.
pub(crate) fn parse_verified_query<T: DeserializeOwned>(
    raw: Option<&str>,
) -> Result<T, Box<Response>> {
    let uri = match raw {
        Some(query) if !query.is_empty() => format!("http://localhost/?{query}"),
        _ => "http://localhost/".to_string(),
    };
    let uri = uri
        .parse()
        .map_err(|_| Box::new(invalid_query_response()))?;
    match Query::<T>::try_from_uri(&uri) {
        Ok(Query(value)) => Ok(value),
        Err(_) => Err(Box::new(invalid_query_response())),
    }
}

pub(crate) fn invalid_query_response() -> Response {
    (
        axum::http::StatusCode::BAD_REQUEST,
        Json(serde_json::json!({"error": "invalid query string"})),
    )
        .into_response()
}

use action_preview::{
    apply_handler as apply_action_proposal_handler,
    approve_handler as approve_action_proposal_handler, get_handler as get_action_proposal_handler,
    list_handler as list_action_proposals_handler, propose_handler as propose_action_handler,
    reject_handler as reject_action_proposal_handler,
    replay_handler as replay_action_proposal_handler,
    revert_handler as revert_action_proposal_handler,
    time_travel_handler as time_travel_action_proposal_handler,
};
use agents::{
    activate_agent_revision_handler, create_agent_handler, create_agent_revision_handler,
    delete_agent_handler, list_agent_revisions_handler, list_agents_handler, load_user_agents,
    migrate_legacy_agent_graphs, save_user_agents, update_agent_handler,
};
use artifacts::{
    download_artifact_handler, list_artifacts_handler, upload_artifact_handler,
    ARTIFACT_UPLOAD_MAX_BYTES,
};
use chat::{
    agent_chat_handler, openai_chat_completions_handler, openai_list_models_handler,
    public_agent_chat_handler, public_agent_chat_stream_handler,
};
use guard::{guard_audit_handler, guard_stats_handler};
use kb::{
    create_kb_category_handler, create_knowledge_base_handler, create_knowledge_pack_handler,
    delete_kb_category_handler, delete_knowledge_base_handler, delete_knowledge_pack_handler,
    get_knowledge_pack_handler, import_graph_knowledge_base_handler, ingest_knowledge_base_handler,
    kb_document_raw_handler, knowledge_base_stats_handler, list_kb_categories_handler,
    list_kb_documents_handler, list_knowledge_bases_handler, list_knowledge_packs_handler,
    load_kb_categories, load_knowledge_bases, load_knowledge_packs,
    materialize_rml_knowledge_base_handler, reindex_knowledge_base_handler, save_knowledge_packs,
    search_knowledge_base_handler, update_kb_category_handler, update_knowledge_base_handler,
    update_knowledge_pack_handler, upload_knowledge_base_handler, KB_UPLOAD_MAX_BYTES,
};
use market::{
    install_package_handler, list_packages_handler, publish_package_handler,
    rollback_package_handler, upgrade_package_handler,
};
use mcp::{
    delete_mcp_server_handler, invoke_mcp_server_handler, list_mcp_servers_handler,
    load_mcp_servers, register_mcp_server_handler, validate_strict_mcp_outbound_configuration,
};
use mcp_skills::{
    delete_skill_exposure_handler, list_skill_exposures_handler, skill_mcp_handler,
    upsert_skill_exposure_handler,
};
use ontology::{
    approve_action_approval_handler, constrained_extraction_handler,
    constrained_extraction_query_handler, constrained_extraction_review_handler,
    create_csv_type_draft_handler, create_entity_resolution_suggestion_handler,
    create_json_schema_type_draft_handler, create_openapi_type_draft_handler,
    create_schema_induction_type_draft_handler, create_sql_ddl_type_draft_handler,
    delete_action_type_handler, delete_function_def_handler, delete_link_type_handler,
    delete_object_type_handler, domain_guardrails_handler, invoke_action_handler,
    list_action_approvals_handler, list_extraction_reviews_handler, list_type_drafts_handler,
    materialize_constrained_extraction_handler, ontology_health_handler,
    ontology_provenance_activity_handler, ontology_provenance_by_subject_handler,
    ontology_readiness_report_handler, ontology_types_handler, promote_type_draft_handler,
    quality_gate_handler, reject_action_approval_handler, resolve_extraction_review_handler,
    update_action_type_handler, update_domain_guardrails_handler, update_function_def_handler,
    update_link_type_handler, update_object_type_handler, upsert_action_type_handler,
    upsert_function_def_handler, upsert_link_type_handler, upsert_object_type_handler,
};
use runtime::{health_handler, metrics_handler, ready_handler, unified_stats_handler};
use skills::{
    delete_skill_handler, import_git_skill_handler, list_pipeline_runs_handler,
    list_skills_handler, load_user_skills, pipeline_rerun_handler, register_skill_handler,
    skill_manifest_handler,
};
use task_cancel::cancel_task_handler;
use tasks::{
    create_task_handler, get_execution_details_handler, get_realtime_status_handler,
    get_task_handler, list_task_trends_handler, list_tasks_handler, stream_task_handler,
};

use api_clients::{
    create_api_client_handler, delete_api_client_handler, issue_api_key_handler,
    list_api_audit_handler, list_api_clients_handler, revoke_api_key_handler,
    update_api_client_handler,
};
use config::{config_handler, hot_reload_models, update_config_handler};
pub(crate) use core_ops::expand_iri;
use core_ops::{
    control_batch_agent_handler, emit_cycle_iteration_handler, emit_event_handler,
    emit_human_approval_result_handler, emit_intervention_required_handler,
    emit_threshold_exceeded_handler, emit_user_supplementary_input_handler, get_projection_handler,
    kg_import_handler, kg_query_handler, list_batch_agents_handler, list_blackboard_nodes_handler,
    list_blackboard_tasks_handler, read_node_handler, stream_batch_events_handler,
    write_node_handler,
};
use corpus_jobs::{
    cancel_online_corpus_job_handler, create_online_corpus_job_handler,
    get_online_corpus_job_handler, list_online_corpus_jobs_handler, load_online_corpus_jobs,
    online_corpus_job_observability_handler, run_online_corpus_job_handler,
};
use corpus_watchers::run_online_corpus_watcher_scheduler;
use models::{
    activate_embedding_handler, image_raw_handler, provider_models_handler, test_model_handler,
    upload_image_handler, IMAGE_UPLOAD_MAX_BYTES,
};
use prompts::{
    activate_prompt_handler, canary_prompt_handler, create_prompt_handler, delete_prompt_handler,
    list_prompts_handler, resolve_prompt_handler,
};

pub struct AppState {
    pub core: Arc<SemanticCore>,
    pub gateway: Arc<UnifiedGateway>,
    pub kg_store: Arc<oxigraph::store::Store>,
    /// 已脱敏的运行期配置快照（不含 api_key 明文），支持前端 PUT 写回并持久化到
    /// data/config_override.json（重启后由 Settings::load() 读取生效）。
    pub config_info: Arc<tokio::sync::RwLock<Value>>,
    /// 批处理 Agent 列表（静态，来自启动配置）。
    pub agents_info: Value,
    /// MCP 服务器注册表（运行期动态写入）。
    pub mcp_servers: Arc<tokio::sync::RwLock<Vec<Value>>>,
    /// 用户态 Agent 注册表（运行期可增删改，持久化到 data/agents.json）。
    pub user_agents: Arc<tokio::sync::RwLock<Vec<Value>>>,
    /// Prompt/模型灰度版本注册表（G6'）。
    pub prompts: Arc<PromptRegistry>,
    /// 知识库分类注册表（运行期可增删改，持久化到 data/kb_categories.json）。
    pub kb_categories: Arc<tokio::sync::RwLock<Vec<Value>>>,
    /// 知识库注册表（向量/图，运行期可增删，持久化到 data/knowledge_bases.json）。
    pub knowledge_bases: Arc<tokio::sync::RwLock<Vec<Value>>>,
    /// 知识包注册表（运行期可增删改，持久化到 data/knowledge_packs.json；首启由内置包种子化）。
    pub knowledge_packs: Arc<tokio::sync::RwLock<Vec<Value>>>,
    /// 向量库（HyperspaceStore，按 embedding 配置初始化；内层 None 表示向量检索禁用）。
    /// 采用 `ArcSwapOption` 以支持 embedding 配置热切换时原子换库（见 `hot_reload_vector_store`）。
    pub vector_store: SharedVectorStore,
    /// 原文对象存储（BlobStore：MinIO 或 LocalFs 兜底）。为 None 时上传不落原文，仅向量化。
    pub blob_store: Option<Arc<dyn BlobStore>>,
    /// 任务执行器（productized 抽象）：由 build_http_router 注入，驱动 SA 跑 PDCA 管线并向共享事件总线推送执行事件。
    /// 为 None 时（仅测试态）流式任务不会真正执行，处理器会即时推送 TASK_FAILED 以避免前端卡在「启动中」。
    pub task_executor: Option<Arc<dyn TaskExecutor>>,
    /// 平台级批处理 Agent 管理器（方案A 运维态）：由 build_http_router 注入，None 表示测试态或未启用。
    pub batch_manager: Option<SharedBatchManager>,
    /// 入站调用方注册表（运行期可增删改，持久化到 data/api_clients.json）。
    pub api_clients: Arc<tokio::sync::RwLock<Vec<ApiClient>>>,
    /// 入站密钥注册表（仅存哈希，持久化到 data/api_keys.json）。
    pub api_keys: Arc<tokio::sync::RwLock<Vec<ApiKey>>>,
    /// 进程内限流/配额/并发用量状态（对外调用面）。
    pub api_usage: Arc<ApiUsageState>,
    /// Claims-scoped online corpus orchestration metadata. Jobs never select a
    /// production graph; later runners use this state store plus staged APIs.
    pub(crate) online_corpus_jobs: corpus_jobs::OnlineCorpusJobStore,
    /// Configured queue capacity used only for claims-scoped saturation
    /// observability; it does not grant any worker production-write authority.
    pub(crate) online_corpus_queue_capacity: usize,
    /// `/v1/invocations` store and execution switch (#313).
    pub(crate) invocations: invocations::InvocationsRuntime,
    /// Process-wide cancellation propagated by the runtime supervisor.
    pub(crate) shutdown: tokio_util::sync::CancellationToken,
}
/// 流式任务执行规格：由 HTTP 流处理器构造并传入执行器。
#[derive(Clone)]
pub struct TaskExecSpec {
    pub prompt: String,
    /// An optional definition-owned system prompt for this isolated run.
    pub system_prompt: Option<String>,
    /// An optional definition-owned model for this isolated run.
    pub model: Option<String>,
    pub task_iri: String,
    pub include_thought: bool,
    pub include_tool_calls: bool,
    /// Cancel this task's execution, for example when its request timeout
    /// expires. This remains distinct from the process-wide shutdown token.
    pub cancellation: tokio_util::sync::CancellationToken,
    /// Claims minted by the verified HTTP authentication boundary. Required:
    /// the HTTP entry points reject callers without verified claims, so a task
    /// can never execute in the default tenant.
    pub isolation_claims: crate::isolation::IsolationClaims,
}

/// `source_agent_iri` of the terminal `TASK_COMPLETED` / `TASK_FAILED` event a
/// [`TaskExecutor`] publishes for SSE subscribers. Bus events are display
/// only: the run's real outcome is the [`TaskOutcome`] `execute` returns.
pub(crate) const TASK_TERMINAL_SOURCE: &str = "SA";

/// How a run ended, as returned by [`TaskExecutor::execute`].
///
/// This is the only channel the invocation bridge trusts for a terminal
/// state (#337): events on the shared bus can be published by other
/// components (the memory scheduler) or callers, so they only feed SSE.
#[derive(Debug, Clone, PartialEq)]
pub struct TaskOutcome {
    pub(crate) kind: TaskOutcomeKind,
    /// SA result status (`completed`, `timeout`, `partial_failure`, …) or
    /// `failed` / `cancelled`.
    pub(crate) status: String,
    pub(crate) summary: String,
    /// Usage metered for the run; `None` when it made no LLM call.
    pub(crate) usage: Option<invocations_store::InvocationUsage>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TaskOutcomeKind {
    /// The pipeline finished and reported `status` (not necessarily success).
    Completed,
    /// The run failed before or during execution.
    Failed,
    /// The run stopped because its cancellation token fired.
    Cancelled,
}

impl TaskOutcome {
    pub(crate) fn completed(
        status: impl Into<String>,
        summary: impl Into<String>,
        usage: Option<invocations_store::InvocationUsage>,
    ) -> Self {
        Self {
            kind: TaskOutcomeKind::Completed,
            status: status.into(),
            summary: summary.into(),
            usage,
        }
    }

    pub(crate) fn failed(
        summary: impl Into<String>,
        usage: Option<invocations_store::InvocationUsage>,
    ) -> Self {
        Self {
            kind: TaskOutcomeKind::Failed,
            status: "failed".into(),
            summary: summary.into(),
            usage,
        }
    }

    pub(crate) fn cancelled(usage: Option<invocations_store::InvocationUsage>) -> Self {
        Self {
            kind: TaskOutcomeKind::Cancelled,
            status: "cancelled".into(),
            summary: String::new(),
            usage,
        }
    }
}

/// 任务执行器抽象：把「触发并驱动一次任务端到端执行」与 HTTP 传输层解耦。
///
/// 实现方（`api::grpc::server::HttpTaskExecutor`）持有已运行服务的共享运行态
/// （EventBus / Blackboard / Gateway / 内存分层等），在后台跑 SA 的 PDCA 管线，
/// 并把执行事件发布到**同一条**共享事件总线，供 `stream_task_handler` 的 SSE 循环转发给前端。
#[async_trait::async_trait]
pub trait TaskExecutor: Send + Sync {
    /// Runs the task to the end and returns how it ended. Events published on
    /// the bus while running are for SSE only.
    async fn execute(&self, spec: TaskExecSpec) -> TaskOutcome;
}

/// 持久化数据目录；可由 AGENTOS_DATA_DIR 覆盖（便于测试隔离），缺省为 "data"。
pub(crate) fn data_dir() -> std::path::PathBuf {
    std::env::var("AGENTOS_DATA_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::path::PathBuf::from("data"))
}

/// A catalog that cannot be read must stop startup. Treating it as empty would
/// let the next successful write replace the unreadable file.
fn require_catalog<T>(name: &str, loaded: std::io::Result<T>) -> T {
    loaded.unwrap_or_else(|error| {
        panic!(
            "refusing to start: {name} catalog is unreadable ({error}). Starting with an empty catalog would let a later write replace the file."
        )
    })
}

/// Creates the persistent vector-store root with owner-only permissions.
///
/// Container volumes and bind mounts can create the top-level data directory
/// after the image is built, so this is deliberately enforced by the process
/// before the vector engine opens its files.
fn secure_vector_data_root(root: &std::path::Path) -> Result<(), std::io::Error> {
    std::fs::create_dir_all(root)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(root, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// 序列化所有依赖进程级环境变量（AGENTOS_DATA_DIR / AGENTOS_AUTH_STRICT）的测试——
/// 避免并行执行时 env 被相互覆盖导致落盘/读取或鉴权模式错乱。各测试在函数入口取锁并持有到结束。
#[cfg(test)]
pub(crate) static TEST_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Prompt 版本注册表的持久化文件路径。
fn prompts_store_path() -> std::path::PathBuf {
    data_dir().join("prompts.json")
}

/// 按 embedding 配置打开向量库（HyperspaceStore），包进可原子热替换的 `SharedVectorStore`。
/// 初始化失败则内层为 None（向量检索禁用，不影响图检索）。
/// 供 build_router 与 gRPC 服务共用，确保 HTTP 路由、任务执行器与 SA 工具链共享**同一个**可换库容器。
pub fn open_vector_store(
    embedding: &crate::config::settings::EmbeddingSettings,
) -> SharedVectorStore {
    let embed =
        crate::memory::embedding_service::create_embedding_service_from_config(embedding, 30);
    crate::memory::embedding_service::record_created_embedding_health(embed.clone());
    let root = data_dir();
    let vdir = root.join("vector_store");
    if let Err(error) = secure_vector_data_root(&root) {
        tracing::error!(
            expected_mode = "0700",
            error = %error,
            "Unable to secure vector data root; refusing startup"
        );
        eprintln!("Unable to secure vector data root (expected owner-writable mode 0700); exiting");
        std::process::exit(1);
    }
    match HyperspaceStore::open(&vdir, embed) {
        Ok(s) => Arc::new(arc_swap::ArcSwapOption::from_pointee(s)),
        Err(e) => {
            tracing::warn!("向量库初始化失败，向量检索禁用: {}", e);
            Arc::new(arc_swap::ArcSwapOption::empty())
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub fn build_router(
    core: Arc<SemanticCore>,
    gateway: Arc<UnifiedGateway>,
    kg_store: Arc<oxigraph::store::Store>,
    config_info: Value,
    agents_info: Value,
    vector_store: SharedVectorStore,
    task_executor: Option<Arc<dyn TaskExecutor>>,
    batch_manager: Option<SharedBatchManager>,
    online_corpus_watchers: crate::config::OnlineCorpusWatcherSettings,
    shutdown: tokio_util::sync::CancellationToken,
) -> Router {
    if let Err(error) = validate_strict_mcp_outbound_configuration() {
        panic!("invalid MCP outbound configuration: {error}");
    }
    // 启动时加载用户态注册的技能并重新注册到内存技能表（默认技能由 SemanticCore 播种）。
    for skill in require_catalog("skills", load_user_skills()) {
        core.skills.register_skill(skill);
    }

    // 一次性幂等迁移：将存量 agent.knowledge_graph（旧「绑定知识图谱」）迁入知识包体系。
    let mut loaded_agents = require_catalog("agents", load_user_agents());
    let mut loaded_packs = require_catalog("knowledge_packs", load_knowledge_packs());
    let (agents_migrated, packs_migrated) =
        migrate_legacy_agent_graphs(&mut loaded_agents, &mut loaded_packs);
    // Publish the target pack before dropping the legacy agent reference. A
    // restart between these writes must find the same pack and retry cleanly.
    if packs_migrated {
        if let Err(error) = save_knowledge_packs(&loaded_packs) {
            panic!(
                "refusing to start: migrated knowledge packs could not be saved ({error}). Agents still keep the legacy graph reference so the next start can retry."
            );
        }
    }
    if agents_migrated {
        if let Err(error) = save_user_agents(&loaded_agents) {
            panic!(
                "refusing to start: migrated user agents could not be saved ({error}). The target pack is already persisted and will be reused on the next start."
            );
        }
    }

    let blob_store = crate::blob::open_blob_store();
    let invocations_runtime = {
        // Compiled-in resolvers only: config switches the built-in on,
        // embedders register in code beforehand; both tables freeze here.
        let env = |key: &str| std::env::var(key).ok();
        let embedders = invocations_input_ref::deployment_input_ref_registry();
        let input_refs = invocations_input_ref::startup_input_ref_registry(
            kg_store.clone(),
            blob_store.clone(),
            invocations_input_ref::artifact_resolver_enabled_from_vars(env),
            embedders,
        )
        .with_timeout(invocations_input_ref::input_ref_timeout_from_vars(env))
        .with_max_bytes(invocations_input_ref::input_ref_max_bytes_from_vars(env));
        input_refs.freeze();
        embedders.freeze();
        let runtime = invocations::InvocationsRuntime::open_default().with_input_refs(input_refs);
        if let Some(store) = runtime.store() {
            for invocation in store.snapshot_all() {
                invocations_execution::project_terminal_invocation(&core, &invocation);
            }
        }
        match (runtime.store(), task_executor.as_ref()) {
            (Some(store), Some(executor)) => {
                let bridge = std::sync::Arc::new(
                    invocations_execution::InvocationExecutionBridge::new_with_enforcement(
                        store,
                        runtime.cancellations().clone(),
                        core.clone(),
                        executor.clone(),
                        shutdown.clone(),
                        std::sync::Arc::new(invocations_execution::ScopedProjectionGate),
                        std::sync::Arc::new(invocations_enforcement::FifoScheduler::with_defaults()),
                        runtime.input_refs().clone(),
                    ),
                );
                tracing::info!(
                    "invocation TaskExecutor bridge installed (still gated by AGENTOS_INVOCATION_EXECUTION_ENABLED)"
                );
                runtime.with_dispatcher(bridge)
            }
            _ => runtime,
        }
    };
    let state = Arc::new(AppState {
        core,
        gateway,
        kg_store,
        config_info: Arc::new(tokio::sync::RwLock::new(config_info)),
        agents_info,
        mcp_servers: Arc::new(tokio::sync::RwLock::new(require_catalog(
            "mcp_servers",
            load_mcp_servers(),
        ))),
        user_agents: Arc::new(tokio::sync::RwLock::new(loaded_agents)),
        prompts: Arc::new(require_catalog(
            "prompts",
            PromptRegistry::load(prompts_store_path()),
        )),
        kb_categories: Arc::new(tokio::sync::RwLock::new(require_catalog(
            "kb_categories",
            load_kb_categories(),
        ))),
        knowledge_bases: Arc::new(tokio::sync::RwLock::new(require_catalog(
            "knowledge_bases",
            load_knowledge_bases(),
        ))),
        knowledge_packs: Arc::new(tokio::sync::RwLock::new(loaded_packs)),
        vector_store,
        blob_store,
        task_executor,
        batch_manager,
        api_clients: Arc::new(tokio::sync::RwLock::new(require_catalog(
            "api_clients",
            api_gov::load_api_clients(),
        ))),
        api_keys: Arc::new(tokio::sync::RwLock::new(require_catalog(
            "api_keys",
            api_gov::load_api_keys(),
        ))),
        api_usage: Arc::new(ApiUsageState::default()),
        online_corpus_jobs: Arc::new(tokio::sync::RwLock::new(require_catalog(
            "online_corpus_jobs",
            load_online_corpus_jobs(),
        ))),
        online_corpus_queue_capacity: online_corpus_watchers.queue_capacity,
        invocations: invocations_runtime,
        shutdown: shutdown.clone(),
    });
    if let Some(store) = state.vector_store.load_full() {
        let state_for_validation = state.clone();
        tokio::spawn(async move {
            let bases = state_for_validation.knowledge_bases.read().await.clone();
            for base in bases.iter().filter(|base| {
                base.get("kb_type").and_then(serde_json::Value::as_str) == Some("vector")
            }) {
                let Some(kb_id) = base.get("id").and_then(serde_json::Value::as_str) else {
                    continue;
                };
                let (Some(tenant), Some(project)) = (
                    base.get("tenant_id").and_then(serde_json::Value::as_str),
                    base.get("project_id").and_then(serde_json::Value::as_str),
                ) else {
                    continue;
                };
                let Ok(claims) = crate::isolation::IsolationClaims::from_verified(
                    tenant,
                    project,
                    "startup-validation",
                ) else {
                    continue;
                };
                if !kb::vector_records_match_kb_ownership(&store, &bases, &claims, kb_id).await {
                    tracing::error!(kb_id, "Vector ownership validation failed at startup");
                }
            }
        });
    }
    tokio::spawn(run_online_corpus_watcher_scheduler(
        state.online_corpus_jobs.clone(),
        online_corpus_watchers,
        shutdown,
    ));

    // 启动首灌：把持久化的 models 注册表灌入 gateway，使进程启动即按多 provider 生效。
    hot_reload_models(&state);

    Router::new()
        .route("/health", get(health_handler))
        .route("/ready", get(ready_handler))
        .route("/metrics", get(metrics_handler))
        .route("/api/v1/memory/unified-stats", get(unified_stats_handler))
        .route(
            "/api/v1/config",
            get(config_handler).put(update_config_handler),
        )
        .route(
            "/api/v1/tasks",
            get(list_tasks_handler)
                .post(create_task_handler)
                .layer(DefaultBodyLimit::max(task_body::TASK_BODY_MAX_BYTES + 1)),
        )
        .route("/api/v1/tasks/:task_iri", get(get_task_handler))
        .route(
            "/api/v1/tasks/:task_id/cancel",
            post(cancel_task_handler)
                .layer(DefaultBodyLimit::max(task_cancel::CANCEL_BODY_MAX_BYTES)),
        )
        .route(
            "/api/v1/tasks/stream",
            post(stream_task_handler)
                .layer(DefaultBodyLimit::max(task_body::TASK_BODY_MAX_BYTES + 1)),
        )
        .route("/api/v1/tasks/trends", get(list_task_trends_handler))
        // ── v0.6 online corpus orchestration metadata (no runner or production writes) ──
        .route(
            "/api/v1/online-corpus-jobs",
            get(list_online_corpus_jobs_handler).post(create_online_corpus_job_handler),
        )
        .route(
            "/api/v1/online-corpus-jobs/observability",
            get(online_corpus_job_observability_handler),
        )
        .route(
            "/api/v1/online-corpus-jobs/:id",
            get(get_online_corpus_job_handler),
        )
        .route(
            "/api/v1/online-corpus-jobs/:id/cancel",
            post(cancel_online_corpus_job_handler),
        )
        .route(
            "/api/v1/online-corpus-jobs/:id/run",
            post(run_online_corpus_job_handler),
        )
        .route(
            "/api/v1/artifacts",
            get(list_artifacts_handler)
                .post(upload_artifact_handler)
                .layer(DefaultBodyLimit::max(ARTIFACT_UPLOAD_MAX_BYTES)),
        )
        .route(
            "/api/v1/artifacts/:id/download",
            get(download_artifact_handler),
        )
        .route(
            "/api/v1/tasks/:task_iri/status",
            get(get_realtime_status_handler),
        )
        .route(
            "/api/v1/tasks/:task_iri/details",
            get(get_execution_details_handler),
        )
        .route("/api/v1/nodes", post(write_node_handler))
        .route("/api/v1/nodes/:node_iri", get(read_node_handler))
        .route("/api/v1/projections", post(get_projection_handler))
        .route("/api/v1/events", post(emit_event_handler))
        .route(
            "/api/v1/control-events/intervention-required",
            post(emit_intervention_required_handler),
        )
        .route(
            "/api/v1/control-events/user-supplementary-input",
            post(emit_user_supplementary_input_handler),
        )
        .route(
            "/api/v1/control-events/human-approval-result",
            post(emit_human_approval_result_handler),
        )
        .route(
            "/api/v1/control-events/threshold-exceeded",
            post(emit_threshold_exceeded_handler),
        )
        .route(
            "/api/v1/control-events/cycle-iteration",
            post(emit_cycle_iteration_handler),
        )
        .route("/api/v1/batch/events", get(stream_batch_events_handler))
        // ── 方案A 平台运维态：L2 黑板浏览器（只读）+ 批处理 Agent 运维台 ──
        .route(
            "/api/v1/blackboard/tasks",
            get(list_blackboard_tasks_handler),
        )
        .route(
            "/api/v1/blackboard/nodes",
            get(list_blackboard_nodes_handler),
        )
        .route("/api/v1/batch/agents", get(list_batch_agents_handler))
        .route(
            "/api/v1/batch/agents/:name/control",
            post(control_batch_agent_handler),
        )
        .route(
            "/api/v1/skills",
            get(list_skills_handler)
                .post(register_skill_handler)
                .delete(delete_skill_handler),
        )
        .route("/api/v1/skills/manifest", get(skill_manifest_handler))
        .route("/api/v1/skills/import-git", post(import_git_skill_handler))
        .route(
            "/api/v1/skills/pipeline-runs",
            get(list_pipeline_runs_handler),
        )
        .route(
            "/api/v1/skills/pipeline-rerun",
            post(pipeline_rerun_handler),
        )
        // ── Logic / Skill package market (immutable versions, claims-scoped) ──
        .route(
            "/api/v1/market/packages",
            get(list_packages_handler).post(publish_package_handler),
        )
        .route(
            "/api/v1/market/packages/:name/install",
            post(install_package_handler),
        )
        .route(
            "/api/v1/market/packages/:name/rollback",
            post(rollback_package_handler),
        )
        .route(
            "/api/v1/market/packages/:name/upgrade",
            post(upgrade_package_handler),
        )
        .route("/api/v1/guard/audit", get(guard_audit_handler))
        .route("/api/v1/guard/stats", get(guard_stats_handler))
        // Client audit is its own log and route pair so task-cancel audit
        // edits can land beside guard/api audit without sharing this file.
        .route(
            "/api/v1/audit/client-events",
            get(client_audit::list_client_events_handler)
                .post(client_audit::ingest_client_events_handler),
        )
        .route("/api/v1/kg/import", post(kg_import_handler))
        .route("/api/v1/kg/query", post(kg_query_handler))
        // ── 本体层（Ontology Layer）：知识包 CRUD + 只读本体元数据 ──
        .route(
            "/api/v1/knowledge-packs",
            get(list_knowledge_packs_handler).post(create_knowledge_pack_handler),
        )
        .route(
            "/api/v1/knowledge-packs/:id",
            get(get_knowledge_pack_handler)
                .put(update_knowledge_pack_handler)
                .delete(delete_knowledge_pack_handler),
        )
        .route("/api/v1/ontology/types", get(ontology_types_handler))
        .route("/api/v1/ontology/health", get(ontology_health_handler))
        .route(
            "/api/v1/ontology/readiness-report",
            post(ontology_readiness_report_handler),
        )
        .route(
            "/api/v1/ontology/constrained-extractions",
            post(constrained_extraction_handler),
        )
        .route(
            "/api/v1/ontology/constrained-extractions/:id",
            get(constrained_extraction_query_handler),
        )
        .route(
            "/api/v1/ontology/constrained-extractions/:id/quality-gate",
            post(quality_gate_handler),
        )
        .route(
            "/api/v1/ontology/constrained-extractions/:id/review",
            get(constrained_extraction_review_handler),
        )
        .route(
            "/api/v1/ontology/constrained-extractions/:id/materialize",
            post(materialize_constrained_extraction_handler),
        )
        .route(
            "/api/v1/ontology/provenance",
            get(ontology_provenance_by_subject_handler),
        )
        .route(
            "/api/v1/ontology/provenance/activities/:id",
            get(ontology_provenance_activity_handler),
        )
        .route(
            "/api/v1/ontology/extraction-reviews",
            get(list_extraction_reviews_handler),
        )
        .route(
            "/api/v1/ontology/extraction-reviews/:id/:decision",
            post(resolve_extraction_review_handler),
        )
        // ── 本体类型草稿：适配输入 → claims 隔离草稿 → 人工确认提升 ──
        .route(
            "/api/v1/ontology/type-drafts",
            get(list_type_drafts_handler),
        )
        .route(
            "/api/v1/ontology/type-drafts/from-csv",
            post(create_csv_type_draft_handler),
        )
        .route(
            "/api/v1/ontology/type-drafts/from-json-schema",
            post(create_json_schema_type_draft_handler),
        )
        .route(
            "/api/v1/ontology/type-drafts/from-openapi",
            post(create_openapi_type_draft_handler),
        )
        .route(
            "/api/v1/ontology/type-drafts/from-sql-ddl",
            post(create_sql_ddl_type_draft_handler),
        )
        .route(
            "/api/v1/ontology/type-drafts/from-induction",
            post(create_schema_induction_type_draft_handler),
        )
        .route(
            "/api/v1/ontology/type-drafts/:draft_id/promote",
            post(promote_type_draft_handler),
        )
        // ── 本体元模型在线 CRUD（对象/链接）──
        .route(
            "/api/v1/ontology/object-types",
            post(upsert_object_type_handler),
        )
        .route(
            "/api/v1/ontology/object-types/:id",
            put(update_object_type_handler).delete(delete_object_type_handler),
        )
        .route(
            "/api/v1/ontology/link-types",
            post(upsert_link_type_handler),
        )
        .route(
            "/api/v1/ontology/link-types/:id",
            put(update_link_type_handler).delete(delete_link_type_handler),
        )
        .route(
            "/api/v1/ontology/guardrails",
            get(domain_guardrails_handler).put(update_domain_guardrails_handler),
        )
        // ── 本体元模型在线 CRUD（动作/函数）──
        .route(
            "/api/v1/ontology/action-types",
            post(upsert_action_type_handler),
        )
        .route(
            "/api/v1/ontology/action-types/:id",
            put(update_action_type_handler).delete(delete_action_type_handler),
        )
        .route(
            "/api/v1/ontology/function-defs",
            post(upsert_function_def_handler),
        )
        .route(
            "/api/v1/ontology/function-defs/:id",
            put(update_function_def_handler).delete(delete_function_def_handler),
        )
        .route(
            "/api/v1/ontology/actions/:id/invoke",
            post(invoke_action_handler),
        )
        .route(
            "/api/v1/ontology/action-approvals",
            get(list_action_approvals_handler),
        )
        .route(
            "/api/v1/ontology/action-approvals/:approval_id/approve",
            post(approve_action_approval_handler),
        )
        .route(
            "/api/v1/ontology/action-approvals/:approval_id/reject",
            post(reject_action_approval_handler),
        )
        .route(
            "/api/v1/ontology/action-approvals/:approval_id/discard",
            post(reject_action_approval_handler),
        )
        .route(
            "/api/v1/ontology/action-proposals",
            get(list_action_proposals_handler).post(propose_action_handler),
        )
        .route(
            "/api/v1/ontology/action-proposals/:proposal_id",
            get(get_action_proposal_handler),
        )
        .route(
            "/api/v1/ontology/action-proposals/:proposal_id/approve",
            post(approve_action_proposal_handler),
        )
        .route(
            "/api/v1/ontology/action-proposals/:proposal_id/reject",
            post(reject_action_proposal_handler),
        )
        .route(
            "/api/v1/ontology/action-proposals/:proposal_id/apply",
            post(apply_action_proposal_handler),
        )
        .route(
            "/api/v1/ontology/action-proposals/:proposal_id/revert",
            post(revert_action_proposal_handler),
        )
        .route(
            "/api/v1/ontology/action-proposals/:proposal_id/replay",
            post(replay_action_proposal_handler),
        )
        .route(
            "/api/v1/ontology/action-proposals/:proposal_id/time-travel",
            get(time_travel_action_proposal_handler),
        )
        .route(
            "/api/v1/ontology/entity-resolution/suggestions",
            post(create_entity_resolution_suggestion_handler),
        )
        // ── 知识库分类管理 CRUD ──
        .route(
            "/api/v1/kb/categories",
            get(list_kb_categories_handler).post(create_kb_category_handler),
        )
        .route(
            "/api/v1/kb/categories/:id",
            put(update_kb_category_handler).delete(delete_kb_category_handler),
        )
        // ── 知识库（向量/图）管理 ──
        .route(
            "/api/v1/kb/bases",
            get(list_knowledge_bases_handler).post(create_knowledge_base_handler),
        )
        .route(
            "/api/v1/kb/bases/:id",
            put(update_knowledge_base_handler).delete(delete_knowledge_base_handler),
        )
        .route(
            "/api/v1/kb/bases/:id/stats",
            get(knowledge_base_stats_handler),
        )
        .route(
            "/api/v1/kb/bases/:id/ingest",
            post(ingest_knowledge_base_handler),
        )
        .route(
            "/api/v1/kb/bases/:id/upload",
            post(upload_knowledge_base_handler).layer(DefaultBodyLimit::max(KB_UPLOAD_MAX_BYTES)),
        )
        .route(
            "/api/v1/kb/bases/:id/import-graph",
            post(import_graph_knowledge_base_handler)
                .layer(DefaultBodyLimit::max(KB_UPLOAD_MAX_BYTES)),
        )
        .route(
            "/api/v1/kb/bases/:id/materialize-rml",
            post(materialize_rml_knowledge_base_handler)
                .layer(DefaultBodyLimit::max(KB_UPLOAD_MAX_BYTES)),
        )
        .route(
            "/api/v1/kb/bases/:id/reindex",
            post(reindex_knowledge_base_handler),
        )
        .route(
            "/api/v1/kb/bases/:id/documents",
            get(list_kb_documents_handler),
        )
        .route(
            "/api/v1/kb/bases/:id/documents/:doc_id/raw",
            get(kb_document_raw_handler),
        )
        .route(
            "/api/v1/kb/bases/:id/search",
            post(search_knowledge_base_handler),
        )
        // ── 图片入口（VL 多模态）：上传 + 只读代理 ──
        .route(
            "/api/v1/images/upload",
            post(upload_image_handler).layer(DefaultBodyLimit::max(IMAGE_UPLOAD_MAX_BYTES)),
        )
        .route("/api/v1/images/:image_id/raw", get(image_raw_handler))
        // ── 模型资源连通性测试 / 自动拉取型号 / 向量桥接（均不回显 api_key）──
        .route("/api/v1/models/test", post(test_model_handler))
        .route("/api/v1/providers/models", post(provider_models_handler))
        .route(
            "/api/v1/embedding/activate",
            post(activate_embedding_handler),
        )
        .route(
            "/api/v1/agents",
            get(list_agents_handler).post(create_agent_handler),
        )
        .route(
            "/api/v1/agents/:id",
            put(update_agent_handler).delete(delete_agent_handler),
        )
        .route(
            "/api/v1/agents/:id/revisions",
            get(list_agent_revisions_handler).post(create_agent_revision_handler),
        )
        .route(
            "/api/v1/agents/:id/revisions/:revision/activate",
            post(activate_agent_revision_handler),
        )
        .route("/api/v1/agents/:id/chat", post(agent_chat_handler))
        // ── 对外发布：Public API（入站密钥鉴权 + scope + 限流/配额 + 审计）──
        .route(
            "/api/v1/public/agents/:id/chat",
            post(public_agent_chat_handler),
        )
        .route(
            "/api/v1/public/agents/:id/chat/stream",
            post(public_agent_chat_stream_handler),
        )
        // ── Invocations (#313): verified JWT claims only, not the OpenAI layer ──
        .route(
            "/v1/invocations",
            get(invocations::list_invocations_handler).post(invocations::create_invocation_handler),
        )
        .route(
            "/v1/invocations/:id",
            get(invocations::get_invocation_handler),
        )
        .route(
            "/v1/invocations/:id/cancel",
            post(invocations::cancel_invocation_handler),
        )
        .route(
            "/v1/invocations/:id/events",
            get(invocations::events_invocation_handler),
        )
        // ── OpenAI 兼容层（model = agentId，第三方 SDK 可直连）──
        .route("/v1/models", get(openai_list_models_handler))
        .route(
            "/v1/chat/completions",
            post(openai_chat_completions_handler),
        )
        // ── 调用方 & 密钥治理中心（管理面，需 DA 角色）──
        .route(
            "/api/v1/api-clients",
            get(list_api_clients_handler).post(create_api_client_handler),
        )
        .route(
            "/api/v1/api-clients/:id",
            put(update_api_client_handler).delete(delete_api_client_handler),
        )
        .route("/api/v1/api-clients/:id/keys", post(issue_api_key_handler))
        .route(
            "/api/v1/api-clients/:id/keys/:kid",
            delete(revoke_api_key_handler),
        )
        .route("/api/v1/api-audit", get(list_api_audit_handler))
        .route(
            "/api/v1/mcp/servers",
            get(list_mcp_servers_handler).post(register_mcp_server_handler),
        )
        .route("/api/v1/mcp/servers/:id", delete(delete_mcp_server_handler))
        .route(
            "/api/v1/mcp/servers/invoke",
            post(invoke_mcp_server_handler),
        )
        // Published tenant Skills are explicitly opt-in MCP tools. `/mcp` is
        // the external JSON-RPC endpoint, not the catalog MCP invoke proxy.
        .route("/mcp", post(skill_mcp_handler))
        .route(
            "/api/v1/mcp/skill-exposures",
            get(list_skill_exposures_handler)
                .post(upsert_skill_exposure_handler)
                .delete(delete_skill_exposure_handler),
        )
        // ── G6' Prompt/模型灰度版本管理 ──
        .route(
            "/api/v1/prompts",
            get(list_prompts_handler).post(create_prompt_handler),
        )
        .route("/api/v1/prompts/resolve", get(resolve_prompt_handler))
        .route(
            "/api/v1/prompts/:id/activate",
            post(activate_prompt_handler),
        )
        .route("/api/v1/prompts/:id/canary", put(canary_prompt_handler))
        .route("/api/v1/prompts/:id", delete(delete_prompt_handler))
        .with_state(state)
}

/// Wrap `router` so unencoded `iri://task_…` paths are rewritten before routing.
///
/// `Router::layer` runs after routing, so this must wrap the whole router.
pub fn rewrite_unencoded_task_iri(
    router: Router,
) -> tower::util::MapRequest<Router, fn(axum::extract::Request) -> axum::extract::Request> {
    use tower::Layer;
    tower::util::MapRequestLayer::new(
        tasks::encode_unencoded_task_iri as fn(axum::extract::Request) -> axum::extract::Request,
    )
    .layer(router)
}

#[cfg(test)]
mod isolation_contract_provider_key_tests;

#[cfg(test)]
mod isolation_contract_api_client_collision_tests;

#[cfg(test)]
mod control_plane_route_auth_tests;

#[cfg(test)]
mod isolation_contract_api_clients_tests;

#[cfg(test)]
mod isolation_contract_demo_tenant_tests;

#[cfg(test)]
mod isolation_contract_platform_config_tests;

#[cfg(test)]
mod isolation_contract_config_read_tests;

#[cfg(test)]
mod isolation_contract_anonymous_route_sweep_tests;

#[cfg(test)]
mod isolation_contract_invocations_tests;

#[cfg(test)]
mod isolation_contract_da_write_routes_tests;

#[cfg(test)]
mod isolation_contract_body_before_auth_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use axum::routing::post;
    use axum::Router;
    use serde_json::json;
    use tower::ServiceExt; // oneshot

    use crate::gateway::unified_gateway::UnifiedGateway;
    use crate::tools::prompt_registry::PromptRegistry;

    #[cfg(unix)]
    #[test]
    fn secure_vector_data_root_corrects_existing_directory_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("data");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();

        secure_vector_data_root(&root).unwrap();

        assert_eq!(
            std::fs::metadata(root).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }

    #[test]
    fn require_catalog_refuses_start_when_a_catalog_is_unreadable() {
        let _guard = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let temp = tempfile::tempdir().unwrap();
        let previous = std::env::var_os("AGENTOS_DATA_DIR");
        std::env::set_var("AGENTOS_DATA_DIR", temp.path());
        let catalog = temp.path().join("skills.json");
        std::fs::create_dir(&catalog).unwrap();

        let loaded = skills::load_user_skills();
        assert!(loaded.is_err(), "a directory is not a readable catalog");
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _skills: Vec<crate::tools::skill_registry::SkillMeta> =
                require_catalog("skills", loaded);
        }));

        if let Some(value) = previous {
            std::env::set_var("AGENTOS_DATA_DIR", value);
        } else {
            std::env::remove_var("AGENTOS_DATA_DIR");
        }

        let message = panicked.expect_err("unreadable catalog must refuse startup");
        let text = message
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| message.downcast_ref::<&str>().copied())
            .unwrap_or("");
        assert!(
            text.contains("refusing to start"),
            "panic must refuse process start, got {text}"
        );
        assert!(text.contains("skills"));
        assert!(text.contains("unreadable"));
    }

    #[test]
    fn secure_vector_data_root_returns_a_clear_error_for_an_invalid_root() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("data-file");
        std::fs::write(&root, "not a directory").unwrap();
        let error = secure_vector_data_root(&root).unwrap_err();
        assert!(
            matches!(
                error.kind(),
                std::io::ErrorKind::AlreadyExists | std::io::ErrorKind::NotADirectory
            ),
            "unexpected startup filesystem error: {error}"
        );
    }

    /// 构造一个最小可用的 UnifiedGateway（不触网，仅满足 AppState 依赖）。
    fn test_gateway() -> UnifiedGateway {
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
        .unwrap()
    }

    /// 端到端集成测试：电池维修助手 —— 导入(按租户隔离命名图) → 建体 → 多 Skill 注册(DA/匿名 403)
    /// → 绑定专用知识库 → 跨租户会话隔离查询 → 持久化落盘断言。
    #[tokio::test]
    async fn test_battery_assistant_e2e_tenant_isolation() {
        use super::iam::JwtClaims;
        use crate::core::core_types::{CoreConfig, SemanticCore};
        use jsonwebtoken::{encode, EncodingKey, Header};

        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        // 隔离持久化目录 + 启用严格鉴权（验证匿名 403）
        let tmp = std::env::temp_dir().join(format!("agentos_e2e_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        std::env::set_var("AGENTOS_DATA_DIR", &tmp);
        std::env::set_var("AGENTOS_AUTH_STRICT", "true");
        // #302: the skill registry is process-global; writes need a platform admin.
        std::env::set_var(
            crate::api::http::iam::PLATFORM_ADMIN_TENANT_ENV,
            "t-platform",
        );

        let l0 = tmp.join("l0");
        std::fs::create_dir_all(&l0).unwrap();
        let core = Arc::new(
            SemanticCore::new(CoreConfig {
                max_node_size: 1024,
                max_projection_size: 2048,
                l0_storage_path: l0.to_str().unwrap().to_string(),
                event_buffer_size: 10,
                enable_metrics: false,
                eviction_config: None,
            })
            .unwrap(),
        );
        let kg_store = Arc::new(oxigraph::store::Store::new().unwrap());
        let gateway = Arc::new(test_gateway());
        let state = Arc::new(AppState {
            core,
            gateway,
            kg_store,
            config_info: Arc::new(tokio::sync::RwLock::new(json!({}))),
            agents_info: json!({ "count": 0, "agents": [] }),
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
        });

        let router = Router::new()
            .route("/api/v1/kg/import", post(kg_import_handler))
            .route("/api/v1/kg/query", post(kg_query_handler))
            .route("/api/v1/agents", post(create_agent_handler))
            .route("/api/v1/skills", post(register_skill_handler))
            .with_state(state);

        async fn post_json(
            router: &Router,
            uri: &str,
            body: Value,
            bearer_token: Option<&str>,
        ) -> (StatusCode, Value) {
            let mut b = axum::http::Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json");
            if let Some(token) = bearer_token {
                b = b.header("authorization", format!("Bearer {token}"));
            }
            let req = b.body(axum::body::Body::from(body.to_string())).unwrap();
            let resp = router.clone().oneshot(req).await.unwrap();
            let status = resp.status();
            let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
                .await
                .unwrap();
            let v: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            (status, v)
        }

        let id_of = |user: &str, tenant: &str| -> String {
            encode(
                &Header::default(),
                &JwtClaims {
                    sub: user.to_string(),
                    tenant_id: tenant.to_string(),
                    project_id: None,
                    roles: vec!["DA".to_string()],
                    exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                        as usize,
                },
                &EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
                    .expect("non-empty HMAC secret"),
            )
            .unwrap()
        };
        let id_a = id_of("svc-tesla", "t-tesla");
        let id_b = id_of("svc-byd", "t-byd");
        let platform_admin = encode(
            &Header::default(),
            &JwtClaims {
                sub: "svc-platform".to_string(),
                tenant_id: "t-platform".to_string(),
                project_id: Some("ops".to_string()),
                roles: vec![crate::api::http::iam::PLATFORM_ADMIN_ROLE.to_string()],
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
                .expect("non-empty HMAC secret"),
        )
        .unwrap();

        let fault_node = |tenant: &str, code: &str, label: &str| -> Value {
            json!({
                "id": format!("dtc:{}:{}", tenant, code),
                "node_type": "aps:FaultCode",
                "label": label,
                "properties": {"code": code}
            })
        };
        let g_tesla = "graph://t-tesla/default";
        let g_byd = "graph://t-byd/default";

        // Claims-scoped KG endpoints reject callers that have no verified JWT.
        let (st, _) = post_json(
            &router,
            "/api/v1/kg/import",
            json!({
                "tenant": "attacker-controlled",
                "graph": "client:ignored",
                "nodes": [],
                "edges": []
            }),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
        let (st, _) = post_json(
            &router,
            "/api/v1/kg/query",
            json!({"sparql": "SELECT ?s WHERE { ?s ?p ?o }"}),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);

        // [1] 按租户导入隔离命名图
        let (st, imported) = post_json(
            &router,
            "/api/v1/kg/import",
            json!({
                "graph": "client:ignored", "clear_before": true,
                "nodes": [fault_node("t-tesla", "BMS_a067", "BMS_a067 — 高压电池需要维修"),
                          fault_node("t-tesla", "BMS_a068", "BMS_a068 — 电池需要维修")],
                "edges": []
            }),
            Some(&id_a),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(imported["graph"], g_tesla);
        let (st, imported) = post_json(
            &router,
            "/api/v1/kg/import",
            json!({
                "graph": "client:ignored", "clear_before": true,
                "nodes": [fault_node("t-byd", "P0A80", "P0A80 — 动力电池热管理系统故障"),
                          fault_node("t-byd", "P0A1F", "P0A1F — 电池包电压异常偏高")],
                "edges": []
            }),
            Some(&id_b),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(imported["graph"], g_byd);

        // [2] 创建智能体
        let (st, agent) = post_json(
            &router,
            "/api/v1/agents",
            json!({
                "name": "新能源汽车电池维修助手",
                "description": "聚合多技能、绑定专用故障码知识库的工业级维修助手",
                "business_domain": "新能源汽车维修",
                "enabled": true
            }),
            Some(&id_a),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let agent_id = agent["id"].as_str().unwrap().to_string();
        assert!(!agent_id.is_empty());

        // [3] 注册多个 Skill（#302：全局技能注册表写入需要平台管理员）
        let skill = |iri: &str, name: &str| -> Value {
            json!({
                "skill_iri": iri, "name": name, "description": name,
                "version": "1.0.0", "category": "diagnostics", "security_level": "standard",
                "allowed_roles": ["DA"], "input_schema": {"type": "object"},
                "output_schema": {"type": "object"}, "compiled_template": "{{x}}"
            })
        };
        for (iri, name) in [
            ("skill://battery/fault-code-lookup", "故障码检索"),
            ("skill://battery/repair-order-gen", "维修工单生成"),
            ("skill://battery/severity-triage", "故障严重度分级"),
        ] {
            let (st, _) = post_json(
                &router,
                "/api/v1/skills",
                skill(iri, name),
                Some(&platform_admin),
            )
            .await;
            assert_eq!(st, StatusCode::CREATED, "skill {} should register", iri);
        }
        // 负向：租户 DA 不能写全局技能注册表（#302）
        let (st, _) = post_json(
            &router,
            "/api/v1/skills",
            skill("skill://battery/tenant", "租户技能"),
            Some(&id_a),
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN);
        // 负向：匿名注册应 401（#302 起先要求已验证 JWT，旧为 403）
        let (st, _) = post_json(
            &router,
            "/api/v1/skills",
            skill("skill://battery/anon", "匿名技能"),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);

        // [4] 跨租户会话隔离（claims 自动应用租户命名图）
        let list = || {
            json!({"sparql":
                "SELECT ?label WHERE { ?s a <http://aps.local/ontology/FaultCode> ; <http://www.w3.org/2000/01/rdf-schema#label> ?label }",
                "named_graph": "client:ignored"})
        };
        let find = |code: &str| {
            json!({"sparql": format!(
                "SELECT ?label WHERE {{ ?s a <http://aps.local/ontology/FaultCode> ; <https://agentos.ontology/meta/code> \"{}\" }}", code)})
        };

        let (st, a) = post_json(&router, "/api/v1/kg/query", list(), Some(&id_a)).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(a["count"], 2);
        let (_, b) = post_json(&router, "/api/v1/kg/query", list(), Some(&id_b)).await;
        assert_eq!(b["count"], 2);

        // 隔离：租户A 图中查 BYD 专有码 → 0
        let (_, x) = post_json(&router, "/api/v1/kg/query", find("P0A80"), Some(&id_a)).await;
        assert_eq!(
            x["count"], 0,
            "cross-tenant leak: P0A80 must not appear in tesla graph"
        );
        // 对照：租户B 图中查同码 → 1
        let (_, y) = post_json(&router, "/api/v1/kg/query", find("P0A80"), Some(&id_b)).await;
        assert_eq!(y["count"], 1);
        // 对照：租户A 图中查 Tesla 码 → 1
        let (_, z) = post_json(&router, "/api/v1/kg/query", find("BMS_a067"), Some(&id_a)).await;
        assert_eq!(z["count"], 1);

        let (st, _) = post_json(
            &router,
            "/api/v1/kg/query",
            json!({"sparql": format!(
                "SELECT ?s WHERE {{ GRAPH <{}> {{ ?s ?p ?o }} }}", g_tesla)}),
            Some(&id_a),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);

        // [6] 持久化落盘断言
        let agents_disk = std::fs::read_to_string(tmp.join("agents.json")).unwrap();
        assert!(agents_disk.contains("新能源汽车电池维修助手"));
        let skills_disk = std::fs::read_to_string(tmp.join("skills.json")).unwrap();
        assert!(skills_disk.contains("skill://battery/fault-code-lookup"));

        // 清理
        std::env::remove_var("AGENTOS_DATA_DIR");
        std::env::remove_var("AGENTOS_AUTH_STRICT");
        std::env::remove_var(crate::api::http::iam::PLATFORM_ADMIN_TENANT_ENV);
        let _ = std::fs::remove_dir_all(tmp);
    }
}
