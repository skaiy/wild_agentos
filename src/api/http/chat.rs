//! Agent 聊天 / RAG、对外 Public 门禁与 OpenAI 兼容层。
//!
//! 路由仍由 `mod.rs` 的 `build_router` 组装。

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;

use axum::{
    extract::State,
    http::StatusCode,
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse,
    },
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::gateway::unified_gateway::{ChatContent, ChatMessage};
use crate::isolation::IsolationClaims;
use crate::knowledge_graph::ontology_layer::{
    EV_REPAIR_KNOWLEDGE_PACK_ID, EV_REPAIR_ONT_FAULT, EV_REPAIR_PROMPT_TEMPLATE,
    EV_REPAIR_RUNTIME_ASSET_ID,
};
use crate::knowledge_graph::store::KnowledgeGraphStore;
use crate::memory::hyperspace_store::{HybridSearchFilter, MatchKind, ScoredEntry};

use super::agents::resolve_definition_revision;
use super::api_gov;
use super::iam::UserIdentity;
use super::kb::{kb_vector_tag, vector_records_match_kb_ownership, VECTOR_RETRIEVAL_UNAVAILABLE};
use super::AppState;

const PACK_VECTOR_RAG_PER_KB_LIMIT: u64 = 5;
const PACK_VECTOR_RAG_TOTAL_LIMIT: usize = 8;
const MAX_PACK_TOKEN_RULES: usize = 16;
const MAX_PACK_TOKEN_RULE_VALUES: usize = 16;
const MAX_PACK_TOKEN_RULE_VALUE_LENGTH: usize = 32;
const MAX_PACK_EXTRACTED_TOKENS: usize = 16;

#[derive(Deserialize)]
pub struct AgentChatRequest {
    pub message: String,
    #[serde(default)]
    pub images: Vec<String>,
    /// Legacy client-directed retrieval targets are deliberately ignored.
    #[serde(default, rename = "named_graph")]
    _named_graph: Option<String>,
    /// Legacy client-directed retrieval targets are deliberately ignored.
    #[serde(default, rename = "vector_namespace")]
    _vector_namespace: Option<String>,
    /// Optional task this stream is showing. Not an isolation claim.
    /// When it names a task in the API key's tenant, a `task.cancelled`
    /// event ends the stream. Omitted means the stream is not a task subscriber.
    #[serde(default)]
    pub task_id: Option<String>,
}

/// POST /api/v1/agents/:id/chat — 内部单轮聊天（必须携带验证过的 JWT claims）。
pub(crate) async fn agent_chat_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    axum::extract::Path(id): axum::extract::Path<String>,
    Json(req): Json<AgentChatRequest>,
) -> impl IntoResponse {
    let message = req.message.trim().to_string();
    if message.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "message 不能为空",
                "hint": "Send a JSON body with a non-empty `message` string.",
            })),
        );
    }
    let claims = match identity.isolation_claims() {
        Some(claims) => claims,
        None => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "error": "verified isolation claims required for chat",
                    "hint": "Send Authorization: Bearer <token> with a JWT that includes tenant_id and project_id. For local development, mint one with ./scripts/mint_local_token.sh.",
                })),
            )
        }
    };
    let messages = single_user_message(&message, &req.images);
    if let Err((status, body)) = validate_image_payload(&messages) {
        return (status, Json(body));
    }
    let (status, body) = run_agent_chat(&state, &id, messages, Some(claims)).await;
    (status, Json(body))
}

const DEFAULT_MAX_IMAGES: usize = 8;
const DEFAULT_MAX_IMAGE_BYTES: usize = 10 * 1024 * 1024;

/// Image input is URL/data-URI payload, so this limits the bytes supplied by
/// the caller. Remote image content is fetched by the configured model
/// provider and cannot be measured safely at this boundary.
fn image_payload_limits() -> (usize, usize) {
    let max_images = std::env::var("AGENTOS_MAX_IMAGES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(DEFAULT_MAX_IMAGES);
    let max_bytes = std::env::var("AGENTOS_MAX_IMAGE_BYTES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(DEFAULT_MAX_IMAGE_BYTES);
    (max_images, max_bytes)
}

fn image_urls(messages: &[ChatMessage]) -> Vec<String> {
    messages
        .iter()
        .flat_map(|message| message.content.image_urls())
        .collect()
}

fn validate_image_payload(messages: &[ChatMessage]) -> Result<(), (StatusCode, Value)> {
    validate_image_payload_with_limits(messages, image_payload_limits())
}

fn validate_image_payload_with_limits(
    messages: &[ChatMessage],
    (max_images, max_bytes): (usize, usize),
) -> Result<(), (StatusCode, Value)> {
    let image_urls = image_urls(messages);
    if image_urls.len() > max_images {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            json!({
                "error": "too_many_images",
                "max_images": max_images,
                "received_images": image_urls.len(),
            }),
        ));
    }
    let payload_bytes = image_urls.iter().map(String::len).sum::<usize>();
    if payload_bytes > max_bytes {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            json!({
                "error": "image_payload_too_large",
                "max_image_bytes": max_bytes,
                "received_image_bytes": payload_bytes,
            }),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VisionFallback {
    Error,
    Degrade,
}

fn vision_fallback_policy() -> VisionFallback {
    vision_fallback_policy_from(std::env::var("AGENTOS_VISION_FALLBACK").ok().as_deref())
}

fn vision_fallback_policy_from(value: Option<&str>) -> VisionFallback {
    if value == Some("degrade") {
        VisionFallback::Degrade
    } else {
        VisionFallback::Error
    }
}

/// Agent chat context ready for the gateway.
#[derive(Debug)]
struct ChatContext {
    messages: Vec<ChatMessage>,
    /// 本次实际调用的真实型号名（按 model_mounts 选模型解析，回退旧 model/default）。
    model: String,
    vision_mount_unavailable: bool,
}

/// Resolve the configured resource for one capability mount.
async fn mounted_model(state: &Arc<AppState>, agent: &Value, key: &str) -> Option<(String, Value)> {
    let res_id = agent
        .get("model_mounts")
        .and_then(|mounts| mounts.get(key))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())?;
    let resources = {
        let cfg = state.config_info.read().await;
        cfg.get("models")
            .and_then(|m| m.get("resources"))
            .and_then(|v| v.as_array())
            .cloned()
    };
    resources?
        .into_iter()
        .find(|resource| resource.get("id").and_then(Value::as_str) == Some(res_id))
        .and_then(|resource| {
            let model = resource
                .get("model")
                .and_then(Value::as_str)
                .filter(|model| !model.is_empty())
                .map(str::to_owned);
            model.map(|model| (model, resource))
        })
}

/// Resolve the existing chat mount, then preserve legacy model/default fallback.
async fn resolve_chat_model(state: &Arc<AppState>, agent: &Value) -> String {
    if let Some((model, _)) = mounted_model(state, agent, "chat").await {
        return model;
    }
    agent
        .get("model")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| state.gateway.default_model())
}

fn resource_supports_vision(resource: &Value) -> bool {
    resource
        .get("supports_vision")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || resource
            .get("modalities")
            .and_then(Value::as_array)
            .is_some_and(|modalities| {
                modalities
                    .iter()
                    .any(|modality| modality.as_str() == Some("vision"))
            })
}

/// Claims-scoped chat may use only an agent explicitly owned by the same
/// tenant/project. Missing scope is denied rather than treated as a shared
/// agent, so a legacy record cannot accidentally expose its model.
fn agent_matches_claims(agent: &Value, claims: &IsolationClaims) -> bool {
    agent.get("tenant_id").and_then(Value::as_str) == Some(claims.tenant_id())
        && agent.get("project_id").and_then(Value::as_str) == Some(claims.project_id())
}

/// Built-in runtime capabilities are allowlisted in code. Pack JSON remains
/// descriptive metadata, never executable prompt or query configuration.
///
/// New assets add one variant and a corresponding context loader below. This
/// keeps an Agent's pack mount as the authorization point while avoiding
/// execution of operator- or tenant-supplied prompt/SPARQL strings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BuiltinRuntimeAsset {
    EvRepair,
}

impl BuiltinRuntimeAsset {
    fn from_mount_id(id: &str) -> Option<Self> {
        match id {
            EV_REPAIR_RUNTIME_ASSET_ID | EV_REPAIR_KNOWLEDGE_PACK_ID => Some(Self::EvRepair),
            _ => None,
        }
    }

    fn matches_builtin_pack(self, pack: &Value) -> bool {
        pack.get("builtin").and_then(Value::as_bool) == Some(true)
            && matches!(
                (self, pack.get("id").and_then(Value::as_str)),
                (
                    Self::EvRepair,
                    Some(EV_REPAIR_RUNTIME_ASSET_ID | EV_REPAIR_KNOWLEDGE_PACK_ID)
                )
            )
    }
}

/// Resolve a mounted, known built-in runtime capability. The known asset ID is
/// an allowlist lookup; `runtime_asset` fields from pack JSON are intentionally
/// not inspected or executed.
async fn mounted_builtin_runtime_asset(
    state: &Arc<AppState>,
    agent: &Value,
) -> Option<BuiltinRuntimeAsset> {
    let mounted_assets: Vec<BuiltinRuntimeAsset> = agent
        .get("knowledge_pack_ids")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter_map(BuiltinRuntimeAsset::from_mount_id)
        .collect();
    if mounted_assets.is_empty() {
        return None;
    }

    let packs = state.knowledge_packs.read().await;
    mounted_assets
        .into_iter()
        .find(|asset| packs.iter().any(|pack| asset.matches_builtin_pack(pack)))
}

fn extract_fault_code_tokens(message: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let flush = |current: &mut String, tokens: &mut Vec<String>| {
        if current.len() >= 3
            && (current.chars().any(|c| c.is_ascii_digit())
                || current.contains('_')
                || current.len() >= 4)
        {
            tokens.push(current.to_lowercase());
        }
        current.clear();
    };
    for character in message.chars() {
        if character.is_ascii_alphanumeric() || character == '_' {
            current.push(character);
        } else {
            flush(&mut current, &mut tokens);
        }
    }
    flush(&mut current, &mut tokens);
    tokens.dedup();
    tokens
}

fn ev_repair_retrieval_query(code_tokens: &[String]) -> Option<String> {
    if code_tokens.is_empty() {
        return None;
    }
    let filters = code_tokens
        .iter()
        .map(|token| format!("CONTAINS(LCASE(STR(?code)), \"{token}\")"))
        .collect::<Vec<_>>()
        .join(" || ");
    Some(format!(
        "SELECT ?code ?label ?meaning ?can_drive ?repair ?models ?brand WHERE {{ \
         ?n a <{EV_REPAIR_ONT_FAULT}> . \
         ?n <https://agentos.ontology/meta/code> ?code . \
         OPTIONAL {{ ?n <http://www.w3.org/2000/01/rdf-schema#label> ?label }} \
         OPTIONAL {{ ?n <https://agentos.ontology/meta/meaning> ?meaning }} \
         OPTIONAL {{ ?n <https://agentos.ontology/meta/can_drive> ?can_drive }} \
         OPTIONAL {{ ?n <https://agentos.ontology/meta/repair> ?repair }} \
         OPTIONAL {{ ?n <https://agentos.ontology/meta/models> ?models }} \
         OPTIONAL {{ ?n <http://aps.local/ontology/belongsToBrand> ?bn . ?bn <http://www.w3.org/2000/01/rdf-schema#label> ?brand }} \
         FILTER({filters}) }} LIMIT 6"
    ))
}

fn truncate_retrieval_fact(value: &str, maximum: usize) -> String {
    let value = value.trim();
    if value.chars().count() <= maximum {
        value.to_string()
    } else {
        format!("{}…", value.chars().take(maximum).collect::<String>())
    }
}

fn latest_user_question(messages: &[ChatMessage]) -> String {
    messages
        .iter()
        .rev()
        .find(|message| message.role == "user")
        .map(|message| message.content.as_text())
        .unwrap_or_default()
}

fn system_chat_message(content: impl Into<ChatContent>) -> ChatMessage {
    ChatMessage {
        role: "system".into(),
        content: content.into(),
        name: None,
        tool_calls: None,
        tool_call_id: None,
        reasoning_content: None,
    }
}

fn format_vector_hits_section(hits: &[ScoredEntry]) -> String {
    let mut section = String::from("【向量知识库检索结果】\n");
    for hit in hits {
        if hit.match_kind == MatchKind::Exact {
            section.push_str(&format!(
                "- （精确匹配）{}\n",
                truncate_retrieval_fact(&hit.text, 400)
            ));
        } else {
            section.push_str(&format!(
                "- （相关度 {:.2}）{}\n",
                hit.score,
                truncate_retrieval_fact(&hit.text, 400)
            ));
        }
    }
    section
}

#[derive(Clone, Debug)]
struct PackVectorSearch {
    kb_id: String,
    token_rules: Vec<PackTokenRule>,
}

struct PackVectorHits {
    hits: Vec<ScoredEntry>,
    exact_truncated: bool,
}

#[derive(Clone, Debug)]
struct PackTokenRule {
    prefixes: Vec<String>,
    digit_count: usize,
    excluded_suffixes: Vec<String>,
    excluded_shapes: Vec<ExcludeShape>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ShapeCharset {
    Digits,
    AsciiAlnum,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExcludeShape {
    min_len: u8,
    max_len: u8,
    charset: ShapeCharset,
    #[serde(default)]
    separators: Vec<char>,
    #[serde(default)]
    leading: Option<char>,
    #[serde(default)]
    max_groups: Option<u8>,
    #[serde(default)]
    group_min_len: Option<u8>,
    #[serde(default)]
    group_max_len: Option<u8>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeywordRetrievalConfig {
    rules: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct KeywordRetrievalRule {
    prefixes: Vec<String>,
    digit_count: u64,
    exclude_followed_by: Vec<String>,
    exclude_shapes: Vec<Value>,
}

async fn mounted_pack_vector_searches(
    state: &Arc<AppState>,
    agent: &Value,
) -> Result<Vec<PackVectorSearch>, String> {
    let pack_ids: Vec<&str> = agent
        .get("knowledge_pack_ids")
        .and_then(Value::as_array)
        .map(|packs| {
            packs
                .iter()
                .filter_map(Value::as_str)
                .filter(|id| !id.is_empty())
                .collect()
        })
        .unwrap_or_default();
    if pack_ids.is_empty() {
        return Ok(Vec::new());
    }
    let packs = state.knowledge_packs.read().await;
    let mut searches = Vec::new();
    for pack_id in pack_ids {
        let Some(pack) = packs
            .iter()
            .find(|pack| pack.get("id").and_then(Value::as_str) == Some(pack_id))
        else {
            continue;
        };
        let token_rules = if pack.get("builtin").and_then(Value::as_bool) == Some(false) {
            validate_keyword_retrieval_config(pack)?;
            pack_token_rules(pack)
        } else {
            Vec::new()
        };
        if let Some(ids) = pack.get("vector_kb_ids").and_then(Value::as_array) {
            for id in ids {
                if let Some(kb_id) = id.as_str() {
                    if !kb_id.is_empty()
                        && !searches
                            .iter()
                            .any(|search: &PackVectorSearch| search.kb_id == kb_id)
                    {
                        searches.push(PackVectorSearch {
                            kb_id: kb_id.to_string(),
                            token_rules: token_rules.clone(),
                        });
                    }
                }
            }
        }
    }
    Ok(searches)
}

pub(crate) fn validate_keyword_retrieval_config(pack: &Value) -> Result<(), String> {
    if pack.get("keyword_retrieval").is_none_or(Value::is_null) {
        return Ok(());
    }
    let config = pack
        .get("keyword_retrieval")
        .cloned()
        .ok_or_else(|| "keyword_retrieval is required".to_string())?;
    let config: KeywordRetrievalConfig = serde_json::from_value(config)
        .map_err(|error| format!("invalid keyword_retrieval: {error}"))?;
    let rules = &config.rules;
    if rules.is_empty() || rules.len() > MAX_PACK_TOKEN_RULES {
        return Err("keyword_retrieval.rules must contain 1..=16 entries".into());
    }
    for rule in rules {
        let object = rule
            .as_object()
            .ok_or_else(|| "keyword retrieval rule must be an object".to_string())?;
        let _: KeywordRetrievalRule = serde_json::from_value(rule.clone())
            .map_err(|error| format!("invalid keyword retrieval rule: {error}"))?;
        let digit_count = object
            .get("digit_count")
            .and_then(Value::as_u64)
            .ok_or_else(|| "digit_count is required".to_string())?;
        if !(1..=16).contains(&digit_count) {
            return Err("digit_count must be in 1..=16".into());
        }
        for (field, prefixes) in [("prefixes", true), ("exclude_followed_by", false)] {
            let values = object
                .get(field)
                .and_then(Value::as_array)
                .ok_or_else(|| format!("{field} is required"))?;
            if (values.is_empty() && !prefixes) || values.len() > MAX_PACK_TOKEN_RULE_VALUES {
                return Err(format!(
                    "{field} exceeds {MAX_PACK_TOKEN_RULE_VALUES} values"
                ));
            }
            for value in values {
                let value = value
                    .as_str()
                    .ok_or_else(|| format!("{field} values must be strings"))?;
                if value.is_empty() || value.len() > MAX_PACK_TOKEN_RULE_VALUE_LENGTH {
                    return Err(format!("{field} contains an invalid value"));
                }
                if prefixes
                    && !value.bytes().all(|byte| {
                        byte.is_ascii_alphabetic() || matches!(byte, b'-' | b'_' | b'/')
                    })
                {
                    return Err("prefixes must use configured ASCII separators".into());
                }
            }
        }
        let shapes = object
            .get("exclude_shapes")
            .and_then(Value::as_array)
            .ok_or_else(|| "exclude_shapes is required".to_string())?;
        if shapes.len() > MAX_PACK_TOKEN_RULE_VALUES {
            return Err(format!(
                "exclude_shapes exceeds {MAX_PACK_TOKEN_RULE_VALUES} values"
            ));
        }
        for shape in shapes {
            let shape: ExcludeShape = serde_json::from_value(shape.clone())
                .map_err(|error| format!("invalid exclude_shapes value: {error}"))?;
            validate_exclude_shape(&shape)?;
        }
    }
    validate_rule_pair_token_capacity(rules)?;
    Ok(())
}

fn pack_token_rules(pack: &Value) -> Vec<PackTokenRule> {
    if validate_keyword_retrieval_config(pack).is_err() {
        return Vec::new();
    }
    let Some(rules) = pack
        .get("keyword_retrieval")
        .and_then(Value::as_object)
        .and_then(|config| config.get("rules"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    rules
        .iter()
        .take(MAX_PACK_TOKEN_RULES)
        .filter_map(|rule| {
            let object = rule.as_object()?;
            let digit_count = object.get("digit_count")?.as_u64()?;
            let digit_count = usize::try_from(digit_count)
                .ok()
                .filter(|count| (1..=16).contains(count))?;
            let prefixes = pack_rule_strings(object.get("prefixes"), true)?;
            let excluded_suffixes = pack_rule_strings(object.get("exclude_followed_by"), false)?;
            let excluded_shapes = object
                .get("exclude_shapes")?
                .as_array()?
                .iter()
                .map(|shape| serde_json::from_value::<ExcludeShape>(shape.clone()).ok())
                .collect::<Option<Vec<_>>>()?;
            Some(PackTokenRule {
                prefixes,
                digit_count,
                excluded_suffixes,
                excluded_shapes,
            })
        })
        .collect()
}

fn validate_exclude_shape(shape: &ExcludeShape) -> Result<(), String> {
    if shape.min_len == 0 || shape.min_len > shape.max_len || shape.max_len > 64 {
        return Err("exclude shape length must be within 1..=64".into());
    }
    if shape.max_groups.is_some() && shape.separators.is_empty() {
        return Err("grouped exclude shape requires separators".into());
    }
    if shape
        .separators
        .iter()
        .any(|separator| !matches!(separator, ' ' | '-' | '_' | '/' | '.' | '\u{3000}'))
    {
        return Err("exclude shape has an invalid separator".into());
    }
    if let Some(leading) = shape.leading {
        let valid = match shape.charset {
            ShapeCharset::Digits => leading.is_ascii_digit(),
            ShapeCharset::AsciiAlnum => leading.is_ascii_alphanumeric(),
        };
        if !valid {
            return Err("exclude shape leading character conflicts with charset".into());
        }
    }
    match (shape.max_groups, shape.group_min_len, shape.group_max_len) {
        (None, None, None) => {}
        (Some(max_groups), Some(group_min_len), Some(group_max_len)) => {
            if shape.separators.is_empty() {
                return Err("grouped exclude shape requires separators".into());
            }
            if max_groups == 0
                || group_min_len == 0
                || group_min_len > group_max_len
                || group_max_len > shape.max_len
            {
                return Err("exclude shape has invalid group bounds".into());
            }
        }
        _ => return Err("exclude shape group bounds must be configured together".into()),
    }
    Ok(())
}

fn validate_rule_pair_token_capacity(rules: &[Value]) -> Result<(), String> {
    for rule_a in rules {
        let object_a = rule_a
            .as_object()
            .ok_or_else(|| "keyword retrieval rule must be an object".to_string())?;
        let digit_count_a = object_a
            .get("digit_count")
            .and_then(Value::as_u64)
            .ok_or_else(|| "digit_count is required".to_string())?
            as usize;
        let (token_len_a, prefixes_a) = rule_token_minimum_length(object_a, digit_count_a)?;
        let shapes = object_a
            .get("exclude_shapes")
            .and_then(Value::as_array)
            .ok_or_else(|| "exclude_shapes is required".to_string())?;
        for shape_value in shapes {
            let shape: ExcludeShape = serde_json::from_value(shape_value.clone())
                .map_err(|error| format!("invalid exclude_shapes value: {error}"))?;
            // Legacy non-grouped shapes only inspect contiguous normalized text.
            let Some(max_groups) = shape.max_groups else {
                continue;
            };
            let (Some(group_min_len), Some(group_max_len)) =
                (shape.group_min_len, shape.group_max_len)
            else {
                continue;
            };
            for rule_b in rules {
                let object_b = rule_b
                    .as_object()
                    .ok_or_else(|| "keyword retrieval rule must be an object".to_string())?;
                let digit_count_b = object_b
                    .get("digit_count")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| "digit_count is required".to_string())?
                    as usize;
                let (token_len_b, prefixes_b) = rule_token_minimum_length(object_b, digit_count_b)?;
                let token_compatible = match shape.charset {
                    ShapeCharset::Digits => prefixes_a == 0 && prefixes_b == 0,
                    ShapeCharset::AsciiAlnum => true,
                };
                if !token_compatible {
                    continue;
                }
                // Mixed prefixed/no-prefix pairs are handled by runtime
                // digit-fragment suppression before a code can be emitted.
                if (prefixes_a == 0) != (prefixes_b == 0) {
                    continue;
                }
                // Two no-prefix digit tokens are runtime-suppressed inside a
                // digit shape; phone_shaped_no_prefix_rule_passes_capacity_validation
                // covers this exemption end to end.
                if prefixes_a == 0
                    && prefixes_b == 0
                    && matches!(shape.charset, ShapeCharset::Digits)
                {
                    continue;
                }
                if token_len_a < group_min_len as usize
                    || token_len_a > group_max_len as usize
                    || token_len_b < group_min_len as usize
                    || token_len_b > group_max_len as usize
                {
                    continue;
                }
                let minimum_group_count = (shape.min_len as usize).div_ceil(group_max_len as usize);
                if minimum_group_count > max_groups as usize {
                    return Err("exclude shape cannot satisfy its configured group bounds".into());
                }
                let minimum_window_len = token_len_a
                    + token_len_b
                    + minimum_group_count.saturating_sub(2) * group_min_len as usize;
                if minimum_window_len <= shape.max_len as usize {
                    return Err(
                        "exclude shape can contain two tokens matched by configured rules; tighten its length or group bounds"
                            .into(),
                    );
                }
            }
        }
    }
    Ok(())
}

fn rule_token_minimum_length(
    rule: &serde_json::Map<String, Value>,
    digit_count: usize,
) -> Result<(usize, usize), String> {
    let prefixes = rule
        .get("prefixes")
        .and_then(Value::as_array)
        .ok_or_else(|| "prefixes is required".to_string())?;
    if prefixes.is_empty() {
        return Ok((digit_count, 0));
    }
    let token_len = prefixes
        .iter()
        .filter_map(Value::as_str)
        .map(|prefix| {
            let optional_separator = prefix
                .chars()
                .last()
                .filter(|character| matches!(character, '-' | '_' | '/'))
                .map(char::len_utf8)
                .unwrap_or_default();
            prefix.len() - optional_separator + digit_count
        })
        .min()
        .ok_or_else(|| "prefixes is required".to_string())?;
    Ok((token_len, prefixes.len()))
}

fn pack_rule_strings(value: Option<&Value>, prefixes: bool) -> Option<Vec<String>> {
    let values = value?.as_array()?;
    if values.len() > MAX_PACK_TOKEN_RULE_VALUES {
        return None;
    }
    values
        .iter()
        .map(Value::as_str)
        .map(|value| {
            let value = value?;
            if value.is_empty()
                || value.len() > MAX_PACK_TOKEN_RULE_VALUE_LENGTH
                || (prefixes
                    && !value.bytes().all(|byte| {
                        byte.is_ascii_alphabetic() || matches!(byte, b'-' | b'_' | b'/')
                    }))
            {
                return None;
            }
            Some(if prefixes {
                value.to_ascii_uppercase()
            } else {
                value.to_string()
            })
        })
        .collect()
}

fn canonical_pack_token(token: &str, rules: &[PackTokenRule]) -> String {
    rules
        .iter()
        .find_map(|rule| {
            rule.prefixes.iter().find_map(|prefix| {
                let separator = prefix.chars().last()?;
                let stem = if matches!(separator, '-' | '_' | '/') {
                    &prefix[..prefix.len() - separator.len_utf8()]
                } else {
                    prefix.as_str()
                };
                token
                    .strip_prefix(prefix)
                    .or_else(|| {
                        if stem != prefix {
                            token.strip_prefix(stem)
                        } else {
                            None
                        }
                    })
                    .filter(|suffix| {
                        suffix.len() == rule.digit_count
                            && suffix.bytes().all(|byte| byte.is_ascii_digit())
                    })
                    .map(|suffix| format!("{prefix}{suffix}"))
            })
        })
        .unwrap_or_else(|| token.to_string())
}

fn extract_pack_tokens(question: &str, rules: &[PackTokenRule]) -> Vec<String> {
    if rules.is_empty() {
        return Vec::new();
    }
    let normalized_question = narrow_compatibility_fold(question);
    let blocked_fragments = excluded_raw_run_fragments(&normalized_question, rules);
    // Full-width identifier characters make no-prefix extraction fail-closed;
    // prefixed code rules still match the folded token stream.
    let has_fullwidth_identifier_chars = question.chars().any(|character| {
        matches!(
            character,
            '\u{FF10}'..='\u{FF19}' | '\u{FF21}'..='\u{FF3A}' | '\u{FF41}'..='\u{FF5A}'
        )
    });
    let mut tokens = Vec::new();
    let mut current = String::new();
    let flush = |current: &mut String, following: &str, tokens: &mut Vec<String>| {
        if current.is_empty() {
            return;
        }
        let upper = current.to_ascii_uppercase();
        if rules.iter().any(|rule| {
            (!has_fullwidth_identifier_chars
                || blocked_fragments.is_empty() && !rule.prefixes.is_empty())
                && token_matches_rule(&upper, following, rule)
        }) && !blocked_fragments.contains(&upper)
        {
            let canonical = canonical_pack_token(&upper, rules);
            tokens.push(canonical.to_ascii_lowercase());
        }
        current.clear();
    };
    for (index, character) in normalized_question.char_indices() {
        if character.is_ascii_alphanumeric() {
            current.push(character);
        } else {
            if matches!(character, '-' | '_' | '/') {
                let following = &normalized_question[index..];
                for rule in rules {
                    for prefix in &rule.prefixes {
                        let Some(separator) = prefix.chars().last() else {
                            continue;
                        };
                        let stem = &prefix[..prefix.len() - separator.len_utf8()];
                        if separator == character && current.eq_ignore_ascii_case(stem) {
                            let digits: String = following[separator.len_utf8()..]
                                .chars()
                                .take_while(|next| next.is_ascii_digit())
                                .collect();
                            let following = &following[separator.len_utf8() + digits.len()..];
                            let token = format!("{stem}{digits}").to_ascii_uppercase();
                            if token_matches_rule(&token, following, rule)
                                && !blocked_fragments.contains(&token)
                            {
                                tokens
                                    .push(canonical_pack_token(&token, rules).to_ascii_lowercase());
                            }
                        }
                    }
                }
            }
            flush(&mut current, &normalized_question[index..], &mut tokens);
        }
    }
    flush(&mut current, "", &mut tokens);
    tokens.sort();
    tokens.dedup();
    if tokens.len() > MAX_PACK_EXTRACTED_TOKENS {
        tracing::warn!(
            cap = MAX_PACK_EXTRACTED_TOKENS,
            "pack exact token cap reached"
        );
        tokens.truncate(MAX_PACK_EXTRACTED_TOKENS);
    }
    tokens
}

fn excluded_raw_run_fragments(question: &str, rules: &[PackTokenRule]) -> HashSet<String> {
    let shapes: Vec<&ExcludeShape> = rules
        .iter()
        .flat_map(|rule| rule.excluded_shapes.iter())
        .filter(|shape| !shape.separators.is_empty())
        .collect();
    if shapes.is_empty() {
        return HashSet::new();
    }
    let mut blocked = HashSet::new();
    for shape in &shapes {
        if shape.max_groups.is_some() {
            let groups: Vec<&str> = question
                .split(|character| is_shape_separator(shape, character))
                .flat_map(|group| group.split(|character: char| !is_shape_alphanumeric(character)))
                .filter(|group| !group.is_empty())
                .collect();
            blocked.extend(grouped_exclude_shape_fragments(&groups, shape, rules));
        } else {
            for raw in question.split(|character: char| {
                !character.is_ascii_alphanumeric()
                    && character != '+'
                    && !matches!(character, '\n' | '\r')
                    && !is_shape_separator(shape, character)
            }) {
                let normalized: String = narrow_compatibility_fold(raw)
                    .chars()
                    .filter(|character| character.is_ascii_alphanumeric())
                    .collect();
                if normalized_matches_exclude_shape_window(&normalized, shape) {
                    blocked.extend(
                        raw.split(|character: char| !character.is_ascii_alphanumeric())
                            .filter(|fragment| !fragment.is_empty())
                            .map(|fragment| {
                                narrow_compatibility_fold(fragment).to_ascii_uppercase()
                            }),
                    );
                }
            }
        }
    }
    blocked
}

fn is_shape_separator(shape: &ExcludeShape, character: char) -> bool {
    shape.separators.contains(&character)
        || character.is_whitespace()
        || matches!(character, '.' | '·' | '，' | '。')
}

fn trimmed_shape_group(group: &str) -> &str {
    group.trim_matches(|character: char| !is_shape_alphanumeric(character))
}

fn is_shape_alphanumeric(character: char) -> bool {
    character.is_ascii_alphanumeric()
        || matches!(
            character,
            '\u{FF10}'..='\u{FF19}' | '\u{FF21}'..='\u{FF3A}' | '\u{FF41}'..='\u{FF5A}'
        )
}

fn narrow_compatibility_fold(value: &str) -> String {
    value
        .chars()
        .map(|character| match character {
            '\u{FF01}'..='\u{FF5E}' => {
                char::from_u32(character as u32 - 0xFEE0).unwrap_or(character)
            }
            _ => character,
        })
        .collect()
}

fn normalized_matches_exclude_shape_window(normalized: &str, shape: &ExcludeShape) -> bool {
    (shape.min_len as usize..=shape.max_len as usize).any(|length| {
        normalized.as_bytes().windows(length).any(|window| {
            std::str::from_utf8(window)
                .ok()
                .is_some_and(|candidate| normalized_matches_exclude_shape(candidate, shape))
        })
    })
}

fn grouped_exclude_shape_fragments(
    groups: &[&str],
    shape: &ExcludeShape,
    rules: &[PackTokenRule],
) -> Vec<String> {
    let (Some(max_groups), Some(group_min_len), Some(group_max_len)) =
        (shape.max_groups, shape.group_min_len, shape.group_max_len)
    else {
        return Vec::new();
    };
    let mut blocked = Vec::new();
    for start in 0..groups.len() {
        for group_count in 1..=max_groups as usize + 1 {
            let Some(candidate_groups) = groups.get(start..start + group_count) else {
                break;
            };
            let trimmed_groups: Vec<&str> = candidate_groups
                .iter()
                .map(|group| trimmed_shape_group(group))
                .collect();
            let normalized_groups: Vec<String> = trimmed_groups
                .iter()
                .map(|group| narrow_compatibility_fold(group).to_ascii_uppercase())
                .collect();
            let group_lengths_match = normalized_groups.iter().all(|group| {
                !group.is_empty()
                    && group
                        .chars()
                        .all(|character| character.is_ascii_alphanumeric())
            });
            let group_lengths_match = group_lengths_match
                && normalized_groups.iter().all(|group| {
                    (group_min_len as usize..=group_max_len as usize).contains(&group.len())
                });
            let concatenated = normalized_groups.concat();
            let within_group_limit = group_count <= max_groups as usize;
            // Digit fragments shorter than group_min_len can still form the
            // configured shape. Length, leading, and charset come from that
            // shape; each fragment stays within group_max_len.
            let candidate_matches_shape = within_group_limit
                && ((group_lengths_match
                    && normalized_matches_exclude_shape(&concatenated, shape))
                    || short_groups_match_exclude_shape(&normalized_groups, shape, group_max_len));
            // Under the deployed 17-character shape with at most four 4–5 character
            // groups, two five-character fault codes cannot both fit a full shape.
            // Masking therefore depends on the shape match itself, never code count.
            let code_like_groups: Vec<bool> = normalized_groups
                .iter()
                .map(|group| {
                    rules.iter().any(|rule| {
                        !rule.prefixes.is_empty()
                            && (token_matches_rule(group, "", rule)
                                || shape.leading.is_some_and(|leading| {
                                    group
                                        .strip_prefix(leading)
                                        .is_some_and(|suffix| token_matches_rule(suffix, "", rule))
                                })
                                || group
                                    .get(1..)
                                    .is_some_and(|suffix| token_matches_rule(suffix, "", rule)))
                    })
                })
                .collect();
            if code_like_groups.iter().any(|matches| *matches) {
                blocked.extend(
                    trimmed_groups
                        .iter()
                        .enumerate()
                        .filter_map(|(index, group)| {
                            rules
                                .iter()
                                .any(|rule| {
                                    rule.prefixes.is_empty()
                                        && token_matches_rule(&normalized_groups[index], "", rule)
                                })
                                .then_some(narrow_compatibility_fold(group).to_ascii_uppercase())
                        }),
                );
            }
            if candidate_matches_shape {
                blocked.extend(
                    trimmed_groups
                        .iter()
                        .map(|group| narrow_compatibility_fold(group).to_ascii_uppercase()),
                );
            }
            let candidate_charset_matches = normalized_groups.iter().all(|group| {
                group.chars().all(|character| match shape.charset {
                    ShapeCharset::Digits => character.is_ascii_digit(),
                    ShapeCharset::AsciiAlnum => character.is_ascii_alphanumeric(),
                })
            });
            if !candidate_charset_matches {
                continue;
            }
            for (index, _group) in normalized_groups.iter().enumerate() {
                if !code_like_groups[index] {
                    continue;
                }
                let remaining: Vec<&String> = normalized_groups
                    .iter()
                    .enumerate()
                    .filter_map(|(other_index, group)| (other_index != index).then_some(group))
                    .collect();
                let retains_complete_shape = remaining.len() <= max_groups as usize
                    && remaining.iter().all(|group| {
                        (group_min_len as usize..=group_max_len as usize).contains(&group.len())
                    })
                    && normalized_matches_exclude_shape(
                        &remaining
                            .iter()
                            .map(|group| group.as_str())
                            .collect::<String>(),
                        shape,
                    );
                if retains_complete_shape
                    || code_removal_forms_complete_shape(
                        groups,
                        start + index,
                        shape,
                        max_groups,
                        group_min_len,
                        group_max_len,
                    )
                {
                    blocked.extend(trimmed_groups.iter().enumerate().filter_map(
                        |(other_index, group)| {
                            (other_index != index)
                                .then_some(narrow_compatibility_fold(group).to_ascii_uppercase())
                        },
                    ));
                }
            }
        }
    }
    blocked
}

fn code_removal_forms_complete_shape(
    groups: &[&str],
    code_position: usize,
    shape: &ExcludeShape,
    max_groups: u8,
    group_min_len: u8,
    group_max_len: u8,
) -> bool {
    for start in 0..=code_position {
        for group_count in 1..=max_groups as usize + 1 {
            let end = start + group_count;
            let Some(window) = groups.get(start..end) else {
                break;
            };
            if !(start..end).contains(&code_position) {
                continue;
            }
            let remaining: Vec<&str> = window
                .iter()
                .enumerate()
                .filter_map(|(index, group)| {
                    (start + index != code_position).then_some(trimmed_shape_group(group))
                })
                .collect();
            if remaining.len() <= max_groups as usize
                && remaining.iter().all(|group| {
                    !group.is_empty()
                        && group
                            .bytes()
                            .all(|character| character.is_ascii_alphanumeric())
                        && (group_min_len as usize..=group_max_len as usize).contains(&group.len())
                })
                && normalized_matches_exclude_shape(&remaining.concat().to_ascii_uppercase(), shape)
            {
                return true;
            }
        }
    }
    false
}

fn short_groups_match_exclude_shape(
    groups: &[String],
    shape: &ExcludeShape,
    group_max_len: u8,
) -> bool {
    let Some(max_groups) = shape.max_groups else {
        return false;
    };
    // Alphanumeric shapes keep group_min_len. This fallback is only for digit
    // groups, and the span still has to satisfy the shape itself.
    matches!(shape.charset, ShapeCharset::Digits)
        && !groups.is_empty()
        && groups.len() <= max_groups as usize
        && groups.iter().all(|group| {
            !group.is_empty()
                && group.len() <= group_max_len as usize
                && group.chars().all(|character| character.is_ascii_digit())
        })
        && normalized_matches_exclude_shape(&groups.concat(), shape)
}

fn normalized_matches_exclude_shape(normalized: &str, shape: &ExcludeShape) -> bool {
    (shape.min_len as usize..=shape.max_len as usize).contains(&normalized.len())
        && normalized.chars().all(|character| match shape.charset {
            ShapeCharset::Digits => character.is_ascii_digit(),
            ShapeCharset::AsciiAlnum => character.is_ascii_alphanumeric(),
        })
        && shape
            .leading
            .is_none_or(|leading| normalized.starts_with(leading))
}

fn token_matches_rule(token: &str, following: &str, rule: &PackTokenRule) -> bool {
    let prefix_matches = if rule.prefixes.is_empty() {
        token.len() == rule.digit_count && token.bytes().all(|byte| byte.is_ascii_digit())
    } else {
        rule.prefixes.iter().any(|prefix| {
            token
                .strip_prefix(prefix)
                .or_else(|| {
                    let separator = prefix.chars().last()?;
                    if matches!(separator, '-' | '_' | '/') {
                        token.strip_prefix(&prefix[..prefix.len() - separator.len_utf8()])
                    } else {
                        None
                    }
                })
                .is_some_and(|suffix| {
                    suffix.len() == rule.digit_count
                        && suffix.bytes().all(|byte| byte.is_ascii_digit())
                })
        })
    };
    if !prefix_matches {
        return false;
    }
    if excluded_by_suffix(following, &rule.excluded_suffixes)
        || rule
            .excluded_shapes
            .iter()
            .any(|shape| token_matches_exclude_shape(token, shape))
    {
        return false;
    }
    true
}

fn token_matches_exclude_shape(token: &str, shape: &ExcludeShape) -> bool {
    let normalized: String = token
        .chars()
        .filter(|character| !shape.separators.contains(character))
        .collect();
    normalized_matches_exclude_shape(&normalized, shape)
}

fn excluded_by_suffix(following: &str, suffixes: &[String]) -> bool {
    let mut remaining = following;
    for _ in 0..3 {
        let Some(character) = remaining.chars().next() else {
            break;
        };
        if !character.is_whitespace() {
            break;
        }
        remaining = &remaining[character.len_utf8()..];
    }
    suffixes.iter().any(|suffix| remaining.starts_with(suffix))
}

async fn pack_scoped_vector_hits(
    state: &Arc<AppState>,
    claims: &IsolationClaims,
    question: &str,
    searches: &[PackVectorSearch],
) -> Result<PackVectorHits, (StatusCode, Value)> {
    if searches.is_empty() {
        return Ok(PackVectorHits {
            hits: Vec::new(),
            exact_truncated: false,
        });
    }
    let Some(store) = state.vector_store.load_full() else {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "error": VECTOR_RETRIEVAL_UNAVAILABLE }),
        ));
    };
    let bases = state.knowledge_bases.read().await.clone();
    let mut exact_hits = Vec::new();
    let mut exact_truncated = false;
    let mut hits = Vec::new();
    for search in searches {
        if !bases.iter().any(|kb| {
            kb.get("id").and_then(Value::as_str) == Some(search.kb_id.as_str())
                && kb.get("kb_type").and_then(Value::as_str) == Some("vector")
                && kb.get("tenant_id").and_then(Value::as_str) == Some(claims.tenant_id())
                && kb.get("project_id").and_then(Value::as_str) == Some(claims.project_id())
        }) {
            return Err((
                StatusCode::NOT_FOUND,
                json!({ "error": "knowledge base not found", "id": search.kb_id }),
            ));
        }
        if !vector_records_match_kb_ownership(&store, &bases, claims, &search.kb_id).await {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                json!({ "error": VECTOR_RETRIEVAL_UNAVAILABLE }),
            ));
        }
        let tag = kb_vector_tag(&search.kb_id);
        let tokens = extract_pack_tokens(question, &search.token_rules);
        if !tokens.is_empty() {
            match store
                .exact_matches_with_claims_and_required_tags(
                    claims,
                    std::slice::from_ref(&tag),
                    &tokens,
                    PACK_VECTOR_RAG_PER_KB_LIMIT,
                )
                .await
            {
                Ok(result) => {
                    if result.truncated {
                        exact_truncated = true;
                        tracing::warn!(kb_id = %search.kb_id, "pack exact retrieval scan was truncated");
                    }
                    let mut batch = result.entries;
                    for hit in &mut batch {
                        hit.match_kind = MatchKind::Exact;
                    }
                    exact_hits.extend(batch);
                }
                Err(error) => {
                    tracing::error!(
                        kb_id = %search.kb_id,
                        error = %error,
                        "pack-scoped exact retrieval failed"
                    );
                    return Err((
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!({ "error": VECTOR_RETRIEVAL_UNAVAILABLE }),
                    ));
                }
            }
        }
        match store
            .search_with_claims_and_required_tags(
                claims,
                question,
                &[tag],
                PACK_VECTOR_RAG_PER_KB_LIMIT,
            )
            .await
        {
            Ok(batch) => hits.extend(batch),
            Err(error) => {
                tracing::error!(
                    kb_id = %search.kb_id,
                    error = %error,
                    "pack-scoped chat vector retrieval failed"
                );
                return Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({ "error": VECTOR_RETRIEVAL_UNAVAILABLE }),
                ));
            }
        }
    }
    exact_hits.dedup_by(|left, right| left.iri == right.iri);
    let mut seen_iris = HashSet::new();
    exact_hits.retain(|hit| seen_iris.insert(hit.iri.clone()));
    hits.retain(|hit| seen_iris.insert(hit.iri.clone()));
    exact_hits.append(&mut hits);
    let exact_count = exact_hits
        .iter()
        .take_while(|hit| hit.match_kind == MatchKind::Exact)
        .count();
    exact_hits[exact_count..].sort_by(|left, right| {
        right
            .score
            .partial_cmp(&left.score)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    exact_hits.truncate(PACK_VECTOR_RAG_TOTAL_LIMIT);
    Ok(PackVectorHits {
        hits: exact_hits,
        exact_truncated,
    })
}

async fn ev_repair_graph_retrieval(
    state: &Arc<AppState>,
    claims: &IsolationClaims,
    question: &str,
) -> Result<String, (StatusCode, Value)> {
    let mut facts = String::new();
    if let Some(query) = ev_repair_retrieval_query(&extract_fault_code_tokens(question)) {
        let graph =
            KnowledgeGraphStore::with_shared_store(state.kg_store.clone()).map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({ "error": format!("chat graph retrieval unavailable: {e}") }),
                )
            })?;
        let rows = graph.query_sparql_for_claims(claims, &query).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({ "error": format!("chat graph retrieval failed: {e}") }),
            )
        })?;
        for row in rows {
            let value = |name| row.get(name).and_then(Value::as_str).unwrap_or_default();
            facts.push_str(&format!(
                "- 故障码 {}（{}）：{}\n  含义：{}\n  能否行驶：{}\n  维修建议：{}\n  适用车型：{}\n",
                value("?code"),
                value("?brand"),
                value("?label"),
                truncate_retrieval_fact(value("?meaning"), 300),
                truncate_retrieval_fact(value("?can_drive"), 200),
                truncate_retrieval_fact(value("?repair"), 300),
                truncate_retrieval_fact(value("?models"), 160),
            ));
        }
    }
    Ok(if facts.is_empty() {
        "【知识图谱检索结果】\n（未检索到相关故障码记录）".to_string()
    } else {
        format!("【知识图谱检索结果】\n{facts}")
    })
}

async fn ev_repair_legacy_vector_section(
    state: &Arc<AppState>,
    claims: &IsolationClaims,
    question: &str,
) -> Result<Option<String>, (StatusCode, Value)> {
    let Some(store) = state.vector_store.load_full() else {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "error": VECTOR_RETRIEVAL_UNAVAILABLE }),
        ));
    };
    let bases = state.knowledge_bases.read().await.clone();
    let kb_ids: Vec<String> = bases
        .iter()
        .filter(|kb| {
            kb.get("kb_type").and_then(Value::as_str) == Some("vector")
                && kb.get("tenant_id").and_then(Value::as_str) == Some(claims.tenant_id())
                && kb.get("project_id").and_then(Value::as_str) == Some(claims.project_id())
        })
        .filter_map(|kb| kb.get("id").and_then(Value::as_str).map(str::to_owned))
        .collect();
    for kb_id in kb_ids {
        if !vector_records_match_kb_ownership(&store, &bases, claims, &kb_id).await {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                json!({ "error": VECTOR_RETRIEVAL_UNAVAILABLE }),
            ));
        }
    }
    let hits = store
        .search_with_claims(claims, question, &HybridSearchFilter::new(), 5)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "chat vector retrieval failed");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({ "error": VECTOR_RETRIEVAL_UNAVAILABLE }),
            )
        })?;
    if hits.is_empty() {
        Ok(None)
    } else {
        Ok(Some(format_vector_hits_section(&hits)))
    }
}

fn active_definition_system_prompt(
    agents: &[Value],
    claims: &IsolationClaims,
    agent_id: &str,
) -> Option<String> {
    resolve_definition_revision(
        agents,
        claims.tenant_id(),
        claims.project_id(),
        agent_id,
        None,
    )
    .ok()
    .map(|definition| definition.system_prompt)
    .filter(|prompt| !prompt.trim().is_empty())
}

/// Claims-scoped chat prepends the active revision system prompt and optional
/// pack-scoped vector RAG. Built-in EV repair graph retrieval still runs when
/// the allowlisted runtime asset is mounted.
async fn build_claims_scoped_prefix_messages(
    state: &Arc<AppState>,
    claims: &IsolationClaims,
    agent: &Value,
    messages: &[ChatMessage],
) -> Result<Vec<ChatMessage>, (StatusCode, Value)> {
    let question = latest_user_question(messages);
    let agent_id = agent.get("id").and_then(Value::as_str).unwrap_or_default();
    let agents_snapshot = state.user_agents.read().await.clone();
    let definition_prompt = active_definition_system_prompt(&agents_snapshot, claims, agent_id);
    let builtin_asset = mounted_builtin_runtime_asset(state, agent).await;
    let agent_name = agent
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("维修助手");

    let mut prefix = Vec::new();
    if let Some(prompt) = definition_prompt {
        prefix.push(system_chat_message(prompt));
    } else if builtin_asset == Some(BuiltinRuntimeAsset::EvRepair) {
        prefix.push(system_chat_message(
            EV_REPAIR_PROMPT_TEMPLATE.replace("{{agent_name}}", agent_name),
        ));
    }

    let pack_vector_searches =
        mounted_pack_vector_searches(state, agent)
            .await
            .map_err(|error| {
                (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    json!({ "error": format!("invalid mounted pack configuration: {error}") }),
                )
            })?;
    let graph_retrieval = if builtin_asset == Some(BuiltinRuntimeAsset::EvRepair) {
        Some(ev_repair_graph_retrieval(state, claims, &question).await?)
    } else {
        None
    };

    let vector_section = if !pack_vector_searches.is_empty() {
        let retrieval =
            pack_scoped_vector_hits(state, claims, &question, &pack_vector_searches).await?;
        if retrieval.hits.is_empty() {
            None
        } else {
            let mut section = format_vector_hits_section(&retrieval.hits);
            if retrieval.exact_truncated {
                section.push_str("[exact retrieval truncated]\n");
            }
            Some(section)
        }
    } else if builtin_asset == Some(BuiltinRuntimeAsset::EvRepair) {
        ev_repair_legacy_vector_section(state, claims, &question).await?
    } else {
        None
    };

    let mut retrieval = graph_retrieval.unwrap_or_default();
    if let Some(vector) = vector_section {
        if !retrieval.is_empty() {
            retrieval.push('\n');
        }
        retrieval.push_str(&vector);
    }
    if !retrieval.trim().is_empty() {
        prefix.push(system_chat_message(retrieval));
    }

    Ok(prefix)
}

/// Single-turn native chat requests become a regular user message. Claims-scoped
/// chat may prepend the active revision system prompt and pack retrieval in
/// [`build_claims_scoped_prefix_messages`]; unauthenticated public chat does not.
fn single_user_message(message: &str, images: &[String]) -> Vec<ChatMessage> {
    let content = if images.is_empty() {
        ChatContent::text(message)
    } else {
        let mut parts = vec![ChatContent::part_text(message)];
        parts.extend(images.iter().cloned().map(ChatContent::image));
        ChatContent::Parts(parts)
    };
    vec![ChatMessage {
        role: "user".into(),
        content,
        name: None,
        tool_calls: None,
        tool_call_id: None,
        reasoning_content: None,
    }]
}

/// Validate Agent accessibility and choose its chat/vision model. Claims-scoped
/// chat prepends revision prompts and retrieval; public callers are unchanged.
async fn build_chat_context(
    state: &Arc<AppState>,
    id: &str,
    messages: Vec<ChatMessage>,
    claims: Option<&IsolationClaims>,
) -> Result<ChatContext, (StatusCode, Value)> {
    build_chat_context_with_fallback(state, id, messages, claims, vision_fallback_policy()).await
}

async fn build_chat_context_with_fallback(
    state: &Arc<AppState>,
    id: &str,
    messages: Vec<ChatMessage>,
    claims: Option<&IsolationClaims>,
    fallback: VisionFallback,
) -> Result<ChatContext, (StatusCode, Value)> {
    // Locate a user-state agent only within the caller's tenant/project.
    // A same-id record in another scope must not shadow the caller's own
    // definition or disclose that the foreign record exists.
    let agent = {
        let guard = state.user_agents.read().await;
        let scoped_user_agent = guard
            .iter()
            .find(|agent| {
                agent.get("id").and_then(Value::as_str) == Some(id)
                    && claims.is_none_or(|claims| agent_matches_claims(agent, claims))
            })
            .cloned();
        scoped_user_agent.or_else(|| {
            state
                .agents_info
                .get("agents")
                .and_then(|v| v.as_array())
                .and_then(|arr| {
                    arr.iter()
                        .find(|a| a.get("id").and_then(|v| v.as_str()) == Some(id))
                        .cloned()
                })
        })
    };
    let agent = match agent {
        Some(a) => a,
        None => {
            return Err((
                StatusCode::NOT_FOUND,
                json!({ "error": "agent not found", "id": id }),
            ))
        }
    };
    if let Some(claims) = claims {
        if !agent_matches_claims(&agent, claims) {
            return Err((
                StatusCode::FORBIDDEN,
                json!({
                    "error": "agent is not accessible in the verified tenant/project scope",
                    "id": id,
                }),
            ));
        }
    }
    let has_image = !image_urls(&messages).is_empty();
    let (selected_model, vision_mount_unavailable) = if has_image {
        match mounted_model(state, &agent, "vision").await {
            Some((model, resource)) if resource_supports_vision(&resource) => (model, false),
            _ => (resolve_chat_model(state, &agent).await, true),
        }
    } else {
        (resolve_chat_model(state, &agent).await, false)
    };
    if vision_mount_unavailable && fallback == VisionFallback::Error {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({
                "error": "vision_mount_unavailable",
                "message": "images require a model_mounts.vision resource with vision capability",
            }),
        ));
    }
    let messages = if let Some(claims) = claims {
        let mut scoped_messages =
            build_claims_scoped_prefix_messages(state, claims, &agent, &messages).await?;
        scoped_messages.extend(messages);
        scoped_messages
    } else {
        messages
    };
    Ok(ChatContext {
        messages,
        model: selected_model,
        vision_mount_unavailable,
    })
}

fn llm_gateway_error_body(error: &crate::CoreError) -> Value {
    let detail = error.to_string();
    let hint = if detail.contains("llm_not_configured") {
        "The LLM gateway API key is empty, so no outbound model call was made. \
         Set gateway.base_url and gateway.api_key (or AGENT_OS_GATEWAY_BASE_URL and \
         AGENT_OS_GATEWAY_API_KEY). For a no-key local trial, run ./scripts/quickstart.sh, \
         which uses a clearly labeled local echo model."
    } else {
        "Check that the configured LLM gateway is reachable and that the API key is valid. \
         See docs/00-quickstart.md."
    };
    json!({
        "error": format!("LLM 网关调用失败：{detail}"),
        "hint": hint,
    })
}

/// Send generic chat context through the selected Agent model.
async fn run_agent_chat(
    state: &Arc<AppState>,
    id: &str,
    messages: Vec<ChatMessage>,
    claims: Option<&IsolationClaims>,
) -> (StatusCode, Value) {
    let rc = match build_chat_context(state, id, messages, claims).await {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    match state.gateway.chat_with_model(&rc.model, rc.messages).await {
        Ok(resp) => {
            let answer = resp
                .choices
                .first()
                .and_then(|c| c.message.content.clone())
                .unwrap_or_default();
            let mut body = json!({
                "status": "ok",
                "answer": answer,
                "model": rc.model,
            });
            if rc.vision_mount_unavailable {
                body["degraded"] = json!(true);
                body["warning"] = json!("vision_mount_unavailable");
            }
            (StatusCode::OK, body)
        }
        Err(e) => (StatusCode::BAD_GATEWAY, llm_gateway_error_body(&e)),
    }
}

// ─── 对外发布：Public API（入站密钥鉴权 + scope + 限流/配额 + 审计）──────────────

/// 从请求头解析入站密钥 → 调用方上下文；未命中/非法返回 401/403。
async fn authenticate_public(
    state: &Arc<AppState>,
    headers: &axum::http::HeaderMap,
) -> Result<api_gov::ApiCallerContext, (StatusCode, Json<Value>)> {
    let token = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let token = match token {
        Some(t) => t,
        None => {
            return Err((
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "missing bearer token" })),
            ))
        }
    };
    // Lock order: api_keys before api_clients (see api_clients.rs module docs).
    let keys = state.api_keys.read().await;
    let clients = state.api_clients.read().await;
    match api_gov::resolve_bearer_token(&token, &keys, &clients) {
        Ok(ctx) => Ok(ctx),
        Err(e) => {
            let code = match e {
                api_gov::AuthError::Unauthorized => StatusCode::UNAUTHORIZED,
                _ => StatusCode::FORBIDDEN,
            };
            Err((code, Json(json!({ "error": e.as_str() }))))
        }
    }
}

/// Agent 是否已发布（published=true）。
async fn agent_is_published(state: &Arc<AppState>, id: &str, tenant: &str) -> Option<bool> {
    let guard = state.user_agents.read().await;
    guard
        .iter()
        .find(|a| {
            a.get("id").and_then(Value::as_str) == Some(id)
                && a.get("tenant_id").and_then(Value::as_str) == Some(tenant)
        })
        .map(|a| a.get("published").and_then(Value::as_bool).unwrap_or(false))
}

/// 更新命中密钥的 last_used_at 并落盘。
async fn touch_key_last_used(state: &Arc<AppState>, key_id: &str) {
    let mut keys = state.api_keys.write().await;
    let snapshot = keys.clone();
    if let Some(k) = keys.iter_mut().find(|k| k.id == key_id) {
        k.last_used_at = Some(
            jiff::Timestamp::now()
                .strftime("%Y-%m-%dT%H:%M:%S%.f%:z")
                .to_string(),
        );
    }
    if let Err(error) =
        crate::utils::atomic_file::commit_after_store(&mut *keys, &snapshot, |catalog| {
            api_gov::save_api_keys(catalog)
        })
    {
        tracing::error!(error = %error, "failed to persist api key last_used_at");
    }
}

/// 写一条对外调用审计（异步 fs 追加）。
fn write_public_audit(
    ctx: &api_gov::ApiCallerContext,
    agent_id: &str,
    endpoint: &str,
    status: u16,
    started: std::time::Instant,
    result: &str,
) {
    let entry = json!({
        "ts": jiff::Timestamp::now().strftime("%Y-%m-%dT%H:%M:%S%.f%:z").to_string(),
        "client_id": ctx.client_id,
        "key_prefix": ctx.key_prefix,
        "agent_id": agent_id,
        "endpoint": endpoint,
        "status": status,
        "result": result,
        "latency_ms": started.elapsed().as_millis() as u64,
        "tenant_id": ctx.tenant_id,
    });
    api_gov::append_audit(&entry);
}

/// 把限流/配额判定失败映射为 (状态码, 响应体, Retry-After 秒)。
fn usage_denied_response(d: &api_gov::UsageDenied) -> (StatusCode, Value, Option<u64>) {
    match d {
        api_gov::UsageDenied::RateLimited { retry_after } => (
            StatusCode::TOO_MANY_REQUESTS,
            json!({ "error": "rate_limited", "retry_after": retry_after }),
            Some(*retry_after),
        ),
        api_gov::UsageDenied::QuotaExceeded { scope } => (
            StatusCode::TOO_MANY_REQUESTS,
            json!({ "error": "quota_exceeded", "scope": scope }),
            None,
        ),
        api_gov::UsageDenied::Concurrency => (
            StatusCode::TOO_MANY_REQUESTS,
            json!({ "error": "concurrency_limit" }),
            None,
        ),
    }
}

/// 对外调用统一准入：鉴权 → scope(id ∈ granted && published) → 取 client → 限流/配额/并发。
/// 成功返回 (调用方上下文, 并发守卫)；失败返回可直接下发的响应（含审计与 Retry-After）。
async fn public_gate(
    state: &Arc<AppState>,
    headers: &axum::http::HeaderMap,
    id: &str,
    endpoint: &str,
    started: std::time::Instant,
) -> Result<(api_gov::ApiCallerContext, api_gov::ConcurrencyGuard), axum::response::Response> {
    let ctx = match authenticate_public(state, headers).await {
        Ok(c) => c,
        Err(resp) => return Err(resp.into_response()),
    };
    let published = agent_is_published(state, id, &ctx.tenant_id).await;
    if !ctx.granted_agent_ids.iter().any(|a| a == id) || published.is_none() {
        write_public_audit(&ctx, id, endpoint, 403, started, "not_in_scope");
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "agent not in scope", "id": id })),
        )
            .into_response());
    }
    if published == Some(false) {
        write_public_audit(&ctx, id, endpoint, 403, started, "not_published");
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "agent not published", "id": id })),
        )
            .into_response());
    }
    let client = {
        let clients = state.api_clients.read().await;
        clients.iter().find(|c| c.id == ctx.client_id).cloned()
    };
    let client = match client {
        Some(c) => c,
        None => {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "client_disabled" })),
            )
                .into_response())
        }
    };
    let guard = match state.api_usage.try_acquire(&client) {
        Ok(g) => g,
        Err(denied) => {
            let (code, body, retry) = usage_denied_response(&denied);
            write_public_audit(&ctx, id, endpoint, code.as_u16(), started, "throttled");
            let mut resp = (code, Json(body)).into_response();
            if let Some(r) = retry {
                if let Ok(hv) = r.to_string().parse() {
                    resp.headers_mut()
                        .insert(axum::http::header::RETRY_AFTER, hv);
                }
            }
            return Err(resp);
        }
    };
    Ok((ctx, guard))
}

/// POST /api/v1/public/agents/:id/chat — 对外单轮问答。
/// API keys do not carry verified tenant/project claims, so this endpoint
/// deliberately performs no tenant RAG and never falls back to another graph.
pub(crate) async fn public_agent_chat_handler(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    axum::extract::Path(id): axum::extract::Path<String>,
    Json(req): Json<AgentChatRequest>,
) -> impl IntoResponse {
    let started = std::time::Instant::now();
    let (ctx, _guard) = match public_gate(&state, &headers, &id, "chat", started).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let message = req.message.trim().to_string();
    if message.is_empty() {
        write_public_audit(&ctx, &id, "chat", 400, started, "empty_message");
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "message 不能为空",
                "hint": "Send a JSON body with a non-empty `message` string.",
            })),
        )
            .into_response();
    }
    let messages = single_user_message(&message, &req.images);
    if let Err((status, body)) = validate_image_payload(&messages) {
        write_public_audit(
            &ctx,
            &id,
            "chat",
            status.as_u16(),
            started,
            "image_payload_rejected",
        );
        return (status, Json(body)).into_response();
    }
    let (status, body) = run_agent_chat(&state, &id, messages, None).await;
    touch_key_last_used(&state, &ctx.key_id).await;
    write_public_audit(&ctx, &id, "chat", status.as_u16(), started, "ok");
    (status, Json(body)).into_response()
}

// ─── 流式：原生 SSE + OpenAI chunk（共用同一 token 流水线）────────────────────────

/// SSE 输出形态：原生（token/done 事件）或 OpenAI（chat.completion.chunk + [DONE]）。
#[derive(Clone, Copy)]
enum StreamShape {
    Native,
    OpenAI,
}

/// 把一段增量文本封装为对应形态的 SSE Event。
fn delta_event(shape: StreamShape, chat_id: &str, created: i64, model: &str, text: &str) -> Event {
    match shape {
        StreamShape::Native => Event::default()
            .event("token")
            .data(json!({ "delta": text }).to_string()),
        StreamShape::OpenAI => Event::default().data(
            json!({
                "id": chat_id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [{ "index": 0, "delta": { "content": text }, "finish_reason": null }],
            })
            .to_string(),
        ),
    }
}

/// Stream a gateway chat context as native or OpenAI-compatible SSE.
/// The stream completion is audited after the concurrency guard is released.
/// `guard` 随流移动、于流结束时归还并发额度。
#[allow(clippy::too_many_arguments)]
fn build_sse_response(
    state: Arc<AppState>,
    ctx: api_gov::ApiCallerContext,
    id: String,
    endpoint: &'static str,
    started: std::time::Instant,
    rc: ChatContext,
    guard: api_gov::ConcurrencyGuard,
    shape: StreamShape,
    report_model: String,
    cancel_watch: Option<super::task_cancel::TaskCancelWatch>,
) -> axum::response::Response {
    let llm_model = rc.model.clone();
    let vision_mount_unavailable = rc.vision_mount_unavailable;
    let chat_id = format!("chatcmpl-{}", uuid::Uuid::new_v4().simple());
    let created = jiff::Timestamp::now().as_second();
    let stream = async_stream::stream! {
        let _guard = guard; // 持有并发额度直至流结束
        let mut full = String::new();
        let mut ok = true;
        let mut cancelled = false;
        // Broadcast does not replay. A cancel that landed before `subscribe`
        // is stored on the bus; emit that cached frame and skip the model.
        // `None` (OpenAI-compatible stream, or a public chat with no
        // in-tenant `task_id`) leaves this path idle so existing clients
        // keep the previous token-then-`done` shape.
        if let Some(event) = cancel_watch.as_ref().and_then(|watch| watch.cached_sse()) {
            yield Ok::<Event, Infallible>(event);
            cancelled = true;
        }
        if !cancelled {
        match state
            .gateway
            .stream_chat_with_params(&llm_model, rc.messages, None, None, None, None)
            .await
        {
            Ok(mut ms) => {
                // Subscribe before pulling tokens so a cancel that arrives
                // during the first model read is still in this receiver.
                let mut bus_rx = cancel_watch.as_ref().map(|watch| watch.events().subscribe());
                    loop {
                        let mut cancel_frame = None;
                        tokio::select! {
                            // Biased: when a token and a cancel are both ready,
                            // the termination frame wins and no further delta
                            // is forwarded. The frame is yielded after the
                            // select because `yield` inside the branch is harder
                            // to keep type-checked against the model arm.
                            biased;
                    bus = async {
                        match bus_rx.as_mut() {
                            Some(rx) => rx.recv().await,
                            None => std::future::pending().await,
                        }
                    }, if bus_rx.is_some() => {
                        match bus {
                            Ok(event) => {
                                if let Some(watch) = cancel_watch.as_ref() {
                                    cancel_frame = super::task_cancel::sse_if_cancel_for(
                                        &event,
                                        watch.task_id(),
                                    );
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                bus_rx = None;
                            }
                        }
                    }
                    pulled = ms.next_event() => {
                        match pulled {
                    Ok(Some(ev)) => {
                        if let crate::llm::stream_types::StreamEvent::ContentBlockDelta(d) = &ev {
                            if let crate::llm::stream_types::ContentBlockDelta::TextDelta { text } = &d.delta {
                                if !text.is_empty() {
                                    full.push_str(text);
                                    yield Ok::<Event, Infallible>(delta_event(shape, &chat_id, created, &report_model, text));
                                }
                            }
                        }
                    }
                    Ok(None) => break,
                    Err(_) => { ok = false; break; }
                        }
                    }
                }
                if let Some(event) = cancel_frame {
                    yield Ok(event);
                    cancelled = true;
                    break;
                }
                }
            }
            Err(_) => { ok = false; }
        }
        }
        if cancelled {
            write_public_audit(&ctx, &id, endpoint, 200, started, "task_cancelled");
            return;
        }
        // 尾包。
        match shape {
            StreamShape::Native => {
                let mut done = json!({
                    "answer": full,
                    "model": llm_model,
                });
                if vision_mount_unavailable {
                    done["degraded"] = json!(true);
                    done["warning"] = json!("vision_mount_unavailable");
                }
                yield Ok(Event::default().event("done").data(
                    done.to_string(),
                ));
            }
            StreamShape::OpenAI => {
                yield Ok(Event::default().data(
                    json!({
                        "id": chat_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": report_model,
                        "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }],
                    })
                    .to_string(),
                ));
                yield Ok(Event::default().data("[DONE]"));
            }
        }
        let (status, result) = if !full.is_empty() {
            (200u16, if ok { "ok" } else { "degraded" })
        } else {
            (502u16, "error")
        };
        write_public_audit(&ctx, &id, endpoint, status, started, result);
    };
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

/// POST /api/v1/public/agents/:id/chat/stream — 对外 SSE 流式问答（逐 token + done 尾包）。
pub(crate) async fn public_agent_chat_stream_handler(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    axum::extract::Path(id): axum::extract::Path<String>,
    Json(req): Json<AgentChatRequest>,
) -> impl IntoResponse {
    let started = std::time::Instant::now();
    let (ctx, guard) = match public_gate(&state, &headers, &id, "chat_stream", started).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let bound_task = req.task_id.clone();
    let message = req.message.trim().to_string();
    if message.is_empty() {
        write_public_audit(&ctx, &id, "chat_stream", 400, started, "empty_message");
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "message 不能为空",
                "hint": "Send a JSON body with a non-empty `message` string.",
            })),
        )
            .into_response();
    }
    let messages = single_user_message(&message, &req.images);
    if let Err((status, body)) = validate_image_payload(&messages) {
        return (status, Json(body)).into_response();
    }
    let rc = match build_chat_context(&state, &id, messages, None).await {
        Ok(c) => c,
        Err((status, body)) => {
            write_public_audit(&ctx, &id, "chat_stream", status.as_u16(), started, "error");
            return (status, Json(body)).into_response();
        }
    };
    touch_key_last_used(&state, &ctx.key_id).await;
    let report_model = rc.model.clone();
    let cancel_watch =
        super::task_cancel::chat_watch_for_tenant(&state, &ctx.tenant_id, bound_task.as_deref());
    build_sse_response(
        state,
        ctx,
        id,
        "chat_stream",
        started,
        rc,
        guard,
        StreamShape::Native,
        report_model,
        cancel_watch,
    )
}

// ─── OpenAI 兼容层：/v1/models、/v1/chat/completions（model = agentId）──────────────

#[derive(Deserialize)]
pub struct OpenAiMessage {
    #[serde(default)]
    pub role: String,
    /// 文本或多部件(含 image_url)内容;untagged 兼容旧 String 与新数组两种入参。
    #[serde(default)]
    pub content: ChatContent,
}

#[derive(Deserialize)]
pub struct OpenAiChatRequest {
    pub model: String,
    #[serde(default)]
    pub messages: Vec<OpenAiMessage>,
    #[serde(default)]
    pub stream: bool,
}

/// OpenAI 风格错误体。
fn openai_error(
    status: StatusCode,
    message: impl Into<String>,
    err_type: &str,
) -> axum::response::Response {
    (
        status,
        Json(json!({ "error": { "message": message.into(), "type": err_type } })),
    )
        .into_response()
}

/// 非流式 OpenAI chat.completion 响应（model 回显请求的 agentId）。
fn openai_completion_json(
    model: &str,
    answer: &str,
    vision_mount_unavailable: bool,
) -> axum::response::Response {
    let mut body = json!({
        "id": format!("chatcmpl-{}", uuid::Uuid::new_v4().simple()),
        "object": "chat.completion",
        "created": jiff::Timestamp::now().as_second(),
        "model": model,
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": answer },
            "finish_reason": "stop",
        }],
        "usage": { "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0 },
    });
    if vision_mount_unavailable {
        body["degraded"] = json!(true);
        body["warning"] = json!("vision_mount_unavailable");
    }
    (StatusCode::OK, Json(body)).into_response()
}

/// GET /v1/models — 列出当前调用方 scope 内、且 published 的 Agent 作为 model。
pub(crate) async fn openai_list_models_handler(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
) -> impl IntoResponse {
    let ctx = match authenticate_public(&state, &headers).await {
        Ok(c) => c,
        Err(resp) => return resp.into_response(),
    };
    let created = jiff::Timestamp::now().as_second();
    let agents = state.user_agents.read().await;
    let owner = if ctx.owner.is_empty() {
        "wild-agent-os".to_string()
    } else {
        ctx.owner.clone()
    };
    let data: Vec<Value> = ctx
        .granted_agent_ids
        .iter()
        .filter(|aid| {
            agents
                .iter()
                .find(|a| {
                    a.get("id").and_then(|v| v.as_str()) == Some(aid.as_str())
                        && a.get("tenant_id").and_then(Value::as_str)
                            == Some(ctx.tenant_id.as_str())
                })
                .and_then(|a| a.get("published").and_then(|v| v.as_bool()))
                .unwrap_or(false)
        })
        .map(|aid| json!({ "id": aid, "object": "model", "created": created, "owned_by": owner }))
        .collect();
    (
        StatusCode::OK,
        Json(json!({ "object": "list", "data": data })),
    )
        .into_response()
}

/// POST /v1/chat/completions — OpenAI-compatible chat (model = agentId).
pub(crate) async fn openai_chat_completions_handler(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(req): Json<OpenAiChatRequest>,
) -> impl IntoResponse {
    let started = std::time::Instant::now();
    let OpenAiChatRequest {
        model,
        messages,
        stream,
    } = req;
    let id = model.trim().to_string();
    if id.is_empty() {
        return openai_error(
            StatusCode::BAD_REQUEST,
            "model (agentId) 不能为空",
            "invalid_request_error",
        );
    }
    let endpoint: &'static str = if stream {
        "chat_completions_stream"
    } else {
        "chat_completions"
    };
    let (ctx, guard) = match public_gate(&state, &headers, &id, endpoint, started).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if !messages
        .iter()
        .any(|message| message.role == "user" && !message.content.as_text().trim().is_empty())
    {
        write_public_audit(&ctx, &id, endpoint, 400, started, "empty_message");
        return openai_error(
            StatusCode::BAD_REQUEST,
            "messages 中缺少非空 user 内容",
            "invalid_request_error",
        );
    }
    // Preserve the full caller conversation, including caller-supplied system
    // messages and multimodal content. No default system prompt or RAG is added.
    let gateway_messages: Vec<ChatMessage> = messages
        .into_iter()
        .map(|message| ChatMessage {
            role: message.role,
            content: message.content,
            name: None,
            tool_calls: None,
            tool_call_id: None,
            reasoning_content: None,
        })
        .collect();
    if let Err((status, body)) = validate_image_payload(&gateway_messages) {
        return openai_error(
            status,
            body.get("error")
                .and_then(Value::as_str)
                .unwrap_or("invalid image payload"),
            "invalid_request_error",
        );
    }
    let rc = match build_chat_context(&state, &id, gateway_messages, None).await {
        Ok(c) => c,
        Err((status, body)) => {
            write_public_audit(&ctx, &id, endpoint, status.as_u16(), started, "error");
            let msg = body
                .get("error")
                .and_then(|v| v.as_str())
                .unwrap_or("agent not found")
                .to_string();
            return openai_error(status, msg, "invalid_request_error");
        }
    };
    touch_key_last_used(&state, &ctx.key_id).await;
    if stream {
        return build_sse_response(
            state,
            ctx,
            id.clone(),
            endpoint,
            started,
            rc,
            guard,
            StreamShape::OpenAI,
            id,
            None,
        );
    }
    match state.gateway.chat_with_model(&rc.model, rc.messages).await {
        Ok(resp) => {
            let answer = resp
                .choices
                .first()
                .and_then(|c| c.message.content.clone())
                .unwrap_or_default();
            write_public_audit(&ctx, &id, endpoint, 200, started, "ok");
            openai_completion_json(&id, &answer, rc.vision_mount_unavailable)
        }
        Err(e) => {
            write_public_audit(&ctx, &id, endpoint, 502, started, "error");
            let body = llm_gateway_error_body(&e);
            openai_error(
                StatusCode::BAD_GATEWAY,
                body.get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("LLM gateway call failed"),
                "api_error",
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::core_types::{CoreConfig, SemanticCore};
    use crate::memory::hyperspace_store::HyperspaceStore;
    use crate::tools::prompt_registry::PromptRegistry;
    use axum::{
        body::{to_bytes, Body},
        http::Request,
        routing::post,
        Router,
    };
    use jsonwebtoken::{encode, EncodingKey, Header};
    use tower::ServiceExt;

    use super::super::api_gov::ApiUsageState;

    fn jwt(tenant_id: &str, project_id: &str) -> String {
        encode(
            &Header::default(),
            &super::super::iam::JwtClaims {
                sub: "test-actor".into(),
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

    fn make_state() -> Arc<AppState> {
        let l0 = std::env::temp_dir().join(format!("chat_rag_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&l0).unwrap();
        let core = Arc::new(
            SemanticCore::new(CoreConfig {
                max_node_size: 1024,
                max_projection_size: 2048,
                l0_storage_path: l0.to_string_lossy().into_owned(),
                event_buffer_size: 10,
                enable_metrics: false,
                eviction_config: None,
            })
            .unwrap(),
        );
        let gateway = Arc::new(
            crate::gateway::UnifiedGateway::new(&crate::config::GatewaySettings {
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
            agents_info: json!({ "count": 0, "agents": [] }),
            mcp_servers: Arc::new(tokio::sync::RwLock::new(vec![])),
            user_agents: Arc::new(tokio::sync::RwLock::new(vec![
                json!({
                    "id": "agent-a", "name": "Tenant A agent",
                    "tenant_id": "tenant-a", "project_id": "project-1",
                    "knowledge_pack_ids": ["attacker-pack"]
                }),
                json!({
                    "id": "agent-b", "name": "Tenant B agent",
                    "tenant_id": "tenant-b", "project_id": "project-1"
                }),
                // A non-EV business Agent fixture: ordinary packs must not
                // activate any built-in runtime prompt or retrieval.
                json!({
                    "id": "structcapture-organizer-fixture",
                    "name": "Home organizer",
                    "tenant_id": "structcapture",
                    "project_id": "home-project",
                    "knowledge_pack_ids": ["home-inventory", "crash-prep"]
                }),
            ])),
            prompts: Arc::new(PromptRegistry::new()),
            kb_categories: Arc::new(tokio::sync::RwLock::new(vec![])),
            knowledge_bases: Arc::new(tokio::sync::RwLock::new(vec![])),
            // An attacker-controlled legacy pack target must not affect chat retrieval.
            knowledge_packs: Arc::new(tokio::sync::RwLock::new(vec![
                json!({
                    "id": "attacker-pack",
                    "named_graph": "graph://tenant-b/project-1",
                    "vector_namespace": "vector://tenant-b/project-1"
                }),
                json!({
                    "id": EV_REPAIR_KNOWLEDGE_PACK_ID,
                    "builtin": true,
                }),
                json!({
                    "id": "home-inventory",
                    "builtin": false,
                }),
                json!({
                    "id": "crash-prep",
                    "builtin": false,
                }),
            ])),
            vector_store: Arc::new(arc_swap::ArcSwapOption::from_pointee(
                HyperspaceStore::open(
                    &l0.join("vectors"),
                    Arc::new(crate::memory::embedding_service::FallbackEmbeddingService::new()),
                )
                .unwrap(),
            )),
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

    #[test]
    fn configured_pack_token_rules_are_opt_in_and_exclude_marked_values() {
        let pack = json!({
            "builtin": false,
            "keyword_retrieval": {
                "rules": [{
                    "prefixes": ["B"],
                    "digit_count": 4,
                    "exclude_followed_by": ["年", "年份", "年款"],
                    "exclude_shapes": [
                        {
                            "min_len": 17, "max_len": 17, "charset": "ascii_alnum",
                            "leading": "L",
                            "separators": [" ", "-", ".", "　"], "max_groups": 4,
                            "group_min_len": 4, "group_max_len": 5
                        },
                        {
                            "min_len": 11, "max_len": 11, "charset": "digits",
                            "leading": "1", "separators": ["-", " ", ".", "　"], "max_groups": 4,
                            "group_min_len": 2, "group_max_len": 4
                        }
                    ]
                }, {
                    "prefixes": [],
                    "digit_count": 4,
                    "exclude_followed_by": ["年", "年份", "年款"],
                    "exclude_shapes": []
                }]
            }
        });
        let rules = pack_token_rules(&pack);
        assert_eq!(extract_pack_tokens("报B2033", &rules), vec!["b2033"]);
        assert_eq!(
            extract_pack_tokens("B2040 是什么故障", &rules),
            vec!["b2040"]
        );
        assert_eq!(
            extract_pack_tokens("What does B2033 mean", &rules),
            vec!["b2033"]
        );
        assert_eq!(
            extract_pack_tokens("Lamp shows B2033 when cold", &rules),
            vec!["b2033"]
        );
        // Intentional safety tradeoff: indistinguishable from a complete
        // leading-shaped identifier under configured ASCII-only constraints.
        assert!(extract_pack_tokens("Look into B2033 code", &rules).is_empty());
        assert_eq!(
            extract_pack_tokens("Let me check B2033", &rules),
            vec!["b2033"]
        );
        assert_eq!(
            extract_pack_tokens("LED fault B2033", &rules),
            vec!["b2033"]
        );
        assert_eq!(
            extract_pack_tokens("B2033 and B2044", &rules),
            vec!["b2033", "b2044"]
        );
        assert_eq!(
            extract_pack_tokens("Codes B2033 B2044 since 2023", &rules),
            vec!["b2033", "b2044"]
        );
        assert_eq!(
            extract_pack_tokens("Please check B2033 B2044 0800", &rules),
            vec!["b2033", "b2044"]
        );
        assert_eq!(
            extract_pack_tokens("B2033 B2044 since 2023", &rules),
            vec!["b2033", "b2044"]
        );
        assert_eq!(
            extract_pack_tokens("B2033 and B2044 at 0800", &rules),
            vec!["b2033", "b2044"]
        );
        assert!(extract_pack_tokens("故障码2033年", &rules).is_empty());
        assert!(extract_pack_tokens("2023年", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("LTEST000000000001", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("19900000000", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("199-0000-0000", &rules).is_empty());
        assert_eq!(extract_pack_tokens("故障码 2033", &rules), vec!["2033"]);
        // fictional
        assert!(extract_pack_tokens("+86 199 0000 0000", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("LTEST 0000 0000 0001", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("LTEST　0000　0000　0001", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("LTEST.0000.0000.0001", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("199.0000.0000", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("199　0000　0000", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("LTEST 0000 0000 0001.", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("LTEST 0000 0000 0001，", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("(LTEST 0000 0000 0001)", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("199 0000 0000。", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("199-0000 0000,", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("车架号LTEST 0000 0000 0001", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("电话199 0000 0000", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("LTEST\t0000\u{00a0}0000\u{3000}0001", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("199\n0000\n0000", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("LTEST 0000\n0000 0001", &rules).is_empty());
        assert_eq!(
            extract_pack_tokens("LTEST 0000 0000 0001 B2033", &rules),
            vec!["b2033"]
        );
        assert_eq!(
            extract_pack_tokens("B2033 LTEST 0000 0000 0001", &rules),
            vec!["b2033"]
        );
        // fictional
        assert_eq!(
            extract_pack_tokens("LTEST 0000 0000 0001和B2033", &rules),
            vec!["b2033"]
        );
        // fictional
        assert_eq!(
            extract_pack_tokens("车架号LTEST 0000 0000 0001，故障B2033。", &rules),
            vec!["b2033"]
        );
        // fictional
        assert_eq!(
            extract_pack_tokens("B2033，LTEST 0000 0000 0001", &rules),
            vec!["b2033"]
        );
        assert_eq!(
            extract_pack_tokens("B2033 and B2044", &rules),
            vec!["b2033", "b2044"]
        );
        assert_eq!(
            extract_pack_tokens("Please explain fault code B2033 today", &rules),
            vec!["b2033"]
        );
        assert_eq!(
            extract_pack_tokens("What does code B2033 mean", &rules),
            vec!["b2033"]
        );
        assert_eq!(
            extract_pack_tokens("Code B2033 in v1.2 manual", &rules),
            vec!["b2033"]
        );
        // fictional
        let before_phone = extract_pack_tokens("B2033 199 0000 0000", &rules);
        assert_eq!(before_phone, vec!["b2033"]);
        // fictional
        let after_phone = extract_pack_tokens("199 0000 0000 B2033", &rules);
        assert_eq!(after_phone, vec!["b2033"]);
        // fictional
        let long_phone = extract_pack_tokens("Please inspect 199 0000 0000 B2033 today", &rules);
        assert_eq!(long_phone, vec!["b2033"]);
        // Embedded code-like fragments outside a complete shape are not suppressed.
        // fictional
        assert!(extract_pack_tokens("LSVA B2033 KX1P 9QZ7", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("LTST B2033 ABCD EFGH", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("LTEST 0000 0000 0001 trailing words", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("199 0000 0000 trailing words", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("leading words 199 0000 0000", &rules).is_empty());
        // fictional: concatenated values are not tokenized and therefore do not retrieve.
        assert!(extract_pack_tokens("B2033LTEST000000000001", &rules).is_empty());
        assert!(extract_pack_tokens("B2033", &[]).is_empty());
        // fictional: phone shape on the prefixed rule still blocks bare pieces.
        assert_eq!(
            extract_pack_tokens("1 99 0000 0000", &rules),
            Vec::<String>::new()
        );
    }

    #[test]
    fn grouped_exclude_shapes_without_leading_do_not_block_fault_codes_in_prose() {
        let pack = json!({
            "keyword_retrieval": {
                "rules": [{
                    "prefixes": ["B"],
                    "digit_count": 4,
                    "exclude_followed_by": ["年"],
                    "exclude_shapes": [{
                        "min_len": 17, "max_len": 17, "charset": "ascii_alnum",
                        "separators": [" "], "max_groups": 4,
                        "group_min_len": 4, "group_max_len": 5
                    }]
                }, {
                    "prefixes": [],
                    "digit_count": 4,
                    "exclude_followed_by": ["年"],
                    "exclude_shapes": []
                }]
            }
        });
        let rules = pack_token_rules(&pack);
        // Intentional safety tradeoff: without leading, complete windows fail closed.
        assert!(extract_pack_tokens("What does B2033 mean", &rules).is_empty());
        assert_eq!(
            extract_pack_tokens("Let me check B2033", &rules),
            vec!["b2033"]
        );
        assert_eq!(
            extract_pack_tokens("LED fault B2033", &rules),
            vec!["b2033"]
        );
        // fictional
        assert!(extract_pack_tokens("ABCD B2033 0000 0000", &rules).is_empty());
        // The following probes do not form a complete configured shape.
        // fictional
        assert!(extract_pack_tokens("LSVA B2033 KX1P 9QZ7", &rules).is_empty());
        // fictional
        assert!(extract_pack_tokens("LTST B2033 ABCD EFGH", &rules).is_empty());
        assert_eq!(
            extract_pack_tokens("B2033 B2044", &rules),
            vec!["b2033", "b2044"]
        );
        assert!(extract_pack_tokens("LTEST 0000 0000 0001 B2033", &rules).is_empty());
        assert_eq!(
            extract_pack_tokens("Please check B2033 B2044 0800", &rules),
            vec!["b2033", "b2044"]
        );
        // These do not fully match the configured 17-character, 4–5-group shape.
        // fictional
        assert_eq!(
            extract_pack_tokens("LB2033 B2044 0000 0001", &rules),
            vec!["b2044"]
        );
        // fictional
        assert_eq!(
            extract_pack_tokens("ABCD B2033 B2044 0000", &rules),
            vec!["b2033", "b2044"]
        );
        // fictional
        assert_eq!(
            extract_pack_tokens("LTES B2033 B2044 0000", &rules),
            vec!["b2033", "b2044"]
        );
        // fictional
        assert_eq!(
            extract_pack_tokens("LTEST B2033 0000 0000 01", &rules),
            vec!["b2033"]
        );
        // fictional
        assert_eq!(
            extract_pack_tokens("LTEST B2033 B2040 00", &rules),
            vec!["b2033", "b2040"]
        );
        // fictional
        assert_eq!(
            extract_pack_tokens("LTEST B2033 B2040 0001", &rules),
            vec!["b2033", "b2040"]
        );
        // fictional
        assert_eq!(
            extract_pack_tokens("LTEST B2033 B2044 0001", &rules),
            vec!["b2033", "b2044"]
        );
    }

    #[test]
    fn grouped_exclude_shapes_use_configured_leading_marker() {
        let pack = json!({
            "keyword_retrieval": {
                "rules": [{
                    "prefixes": ["B"],
                    "digit_count": 4,
                    "exclude_followed_by": ["年"],
                    "exclude_shapes": [{
                        "min_len": 17, "max_len": 17, "charset": "ascii_alnum",
                        "leading": "W", "separators": [" "], "max_groups": 4,
                        "group_min_len": 4, "group_max_len": 5
                    }]
                }]
            }
        });
        let rules = pack_token_rules(&pack);
        // fictional
        assert!(extract_pack_tokens("WTEST 0000 0000 0001", &rules).is_empty());
        // fictional
        assert_eq!(
            extract_pack_tokens("WTEST 0000 0000 0001 B2033", &rules),
            vec!["b2033"]
        );
        assert_eq!(
            extract_pack_tokens("Codes B2033 B2044 since 2023", &rules),
            vec!["b2033", "b2044"]
        );
        assert_eq!(
            extract_pack_tokens("Please check B2033 B2044 0800", &rules),
            vec!["b2033", "b2044"]
        );
    }

    #[test]
    fn grouped_exclude_shapes_with_leading_l_recall_plain_code_pairs() {
        let pack = json!({
            "keyword_retrieval": {
                "rules": [{
                    "prefixes": ["B"],
                    "digit_count": 4,
                    "exclude_followed_by": ["年"],
                    "exclude_shapes": [{
                        "min_len": 17, "max_len": 17, "charset": "ascii_alnum",
                        "leading": "L", "separators": [" "], "max_groups": 4,
                        "group_min_len": 4, "group_max_len": 5
                    }]
                }]
            }
        });
        let rules = pack_token_rules(&pack);
        assert_eq!(
            extract_pack_tokens("Codes B2033 B2044 since 2023", &rules),
            vec!["b2033", "b2044"]
        );
        assert_eq!(
            extract_pack_tokens("Please check B2033 B2044 0800", &rules),
            vec!["b2033", "b2044"]
        );
    }

    #[test]
    fn fullwidth_punctuation_does_not_disable_no_prefix_rules() {
        let pack = json!({
            "keyword_retrieval": {
                "rules": [
                    {
                        "prefixes": ["B"],
                        "digit_count": 4,
                        "exclude_followed_by": ["年"],
                        "exclude_shapes": []
                    },
                    {
                        "prefixes": [],
                        "digit_count": 4,
                        "exclude_followed_by": ["年"],
                        "exclude_shapes": []
                    }
                ]
            }
        });
        let rules = pack_token_rules(&pack);
        assert_eq!(
            extract_pack_tokens("2024年，B2033？", &rules),
            vec!["b2033"]
        );
        // The full-width code run folds for prefixed matching; the earlier
        // year token remains excluded by its configured Chinese suffix.
        assert_eq!(extract_pack_tokens("2024年 Ｂ2033", &rules), vec!["b2033"]);
        assert_eq!(extract_pack_tokens("2468？", &rules), vec!["2468"]);
    }

    #[test]
    fn generic_text_separators_block_identifier_and_mobile_fragments() {
        let pack = json!({
            "keyword_retrieval": {
                "rules": [
                    {
                        "prefixes": ["B"],
                        "digit_count": 4,
                        "exclude_followed_by": ["年"],
                        "exclude_shapes": [{
                            "min_len": 17, "max_len": 17, "charset": "ascii_alnum",
                            "leading": "L", "separators": [" ", "-"], "max_groups": 4,
                            "group_min_len": 4, "group_max_len": 5
                        }]
                    },
                    {
                        "prefixes": [],
                        "digit_count": 4,
                        "exclude_followed_by": ["年"],
                        "exclude_shapes": [{
                            "min_len": 11, "max_len": 11, "charset": "digits",
                            "leading": "1", "separators": [" ", "-"], "max_groups": 4,
                            "group_min_len": 2, "group_max_len": 4
                        }]
                    }
                ]
            }
        });
        let rules = pack_token_rules(&pack);
        for value in [
            "LTEST　0000　0000　0001",
            "LTEST.0000.0000.0001",
            "LTEST·0000·0000·0001",
            "LTEST，0000，0000，0001",
            "LTEST。0000。0000。0001",
            "LTEST\n0000\n0000\n0001",
            "199　0000　0000",
            "199.0000.0000",
            "199·0000·0000",
            "199，0000，0000",
            "199。0000。0000",
            "199\n0000\n0000",
            "１９９　００００　００００",
            "LTEST　００００　００００　０００１",
            "Ｌ ＴＥＳＴ ００００",
            "Ｌ ＴＥＳＴ 0000",
            "ＬＴＥＳＴ００００００００００１",
            "ＬＴＥＳＴ ００００ ００００ ０００１ Ｂ２０３３",
            "LTES Ｂ２０３３ 0000 0001",
            "ＬＴＥＳ Ｂ２０３３ ００００ ０００１",
        ] {
            // fictional
            assert_eq!(extract_pack_tokens(value, &rules), Vec::<String>::new());
        }
        // fictional
        assert_eq!(
            extract_pack_tokens("1 99 0000 0000", &rules),
            Vec::<String>::new()
        );
        assert_eq!(extract_pack_tokens("0420", &rules), vec!["0420"]);
        assert_eq!(extract_pack_tokens("故障码 0420", &rules), vec!["0420"]);
    }

    #[test]
    fn keyword_retrieval_configuration_rejects_invalid_rules() {
        let base = || json!({"keyword_retrieval":{"rules":[{"prefixes":["B"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":[{"min_len":16,"max_len":17,"charset":"ascii_alnum"}]}]}});
        for patch in [
            json!({"keyword_retrieval":{"mode":"x","rules":[]}}),
            json!({"keyword_retrieval":{"rules":[{"prefixes":["B"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":["unknown"]}]}}),
            json!({"keyword_retrieval":{"rules":[{"mode":"x","prefixes":["B"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":["unknown"]}]}}),
            json!({"keyword_retrieval":{"rules":[{"prefixes":["B"],"digit_count":4,"exclude_followed_by":[],"exclude_shapes":["ascii_alphanumeric_run_16_17"]}]}}),
            json!({"keyword_retrieval":{"rules":[{"prefixes":["非"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":["ascii_alphanumeric_run_16_17"]}]}}),
            json!({"keyword_retrieval":{"rules":[{"prefixes":["B"],"digit_count":0,"exclude_followed_by":["年"],"exclude_shapes":["ascii_alphanumeric_run_16_17"]}]}}),
            json!({"keyword_retrieval":{"rules":[{"prefixes":["B"],"digit_count":17,"exclude_followed_by":["年"],"exclude_shapes":["ascii_alphanumeric_run_16_17"]}]}}),
            json!({"keyword_retrieval":{"rules":[{"prefixes":["B"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":[{"min_len":8,"max_len":8,"charset":"ascii_alnum","max_groups":2}]}]}}),
            json!({"keyword_retrieval":{"rules":[{"prefixes":["B"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":[{"min_len":8,"max_len":8,"charset":"ascii_alnum","separators":[" "],"max_groups":0,"group_min_len":4,"group_max_len":4}]}]}}),
            json!({"keyword_retrieval":{"rules":[{"prefixes":["B"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":[{"min_len":8,"max_len":8,"charset":"ascii_alnum","separators":[" "],"max_groups":2,"group_min_len":4,"group_max_len":9}]}]}}),
            json!({"keyword_retrieval":{"rules":[{"prefixes":["B"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":[{"min_len":8,"max_len":8,"charset":"ascii_alnum","separators":["·"]}]}]}}),
            json!({"keyword_retrieval":{"rules":[{"prefixes":["B"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":[{"min_len":8,"max_len":8,"charset":"ascii_alnum","separators":[],"max_groups":2,"group_min_len":4,"group_max_len":4}]}]}}),
            json!({"keyword_retrieval":{"rules":[{"prefixes":["B"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":[{"min_len":18,"max_len":18,"charset":"ascii_alnum","separators":[" "],"max_groups":4,"group_min_len":4,"group_max_len":5}]}]}}),
        ] {
            assert!(validate_keyword_retrieval_config(&patch).is_err());
        }
        let mut too_many = base();
        too_many["keyword_retrieval"]["rules"] = Value::Array(
            (0..17)
                .map(|_| base()["keyword_retrieval"]["rules"][0].clone())
                .collect(),
        );
        assert!(validate_keyword_retrieval_config(&too_many).is_err());
        assert!(validate_keyword_retrieval_config(&json!({"builtin": false})).is_ok());
        assert!(validate_keyword_retrieval_config(&json!({"keyword_retrieval": null})).is_ok());
        assert!(validate_keyword_retrieval_config(&json!({
            "keyword_retrieval": {
                "rules": [{
                    "prefixes": ["B"],
                    "digit_count": 4,
                    "exclude_followed_by": ["年"],
                    "exclude_shapes": [{
                        "min_len": 8,
                        "max_len": 8,
                        "charset": "ascii_alnum",
                        "separators": [".", "　"],
                        "max_groups": 2,
                        "group_min_len": 5,
                        "group_max_len": 5
                    }]
                }]
            }
        }))
        .is_ok());
        assert!(validate_keyword_retrieval_config(&json!({
            "keyword_retrieval": {
                "rules": [{
                    "prefixes": ["B", "C", "P", "U"],
                    "digit_count": 4,
                    "exclude_followed_by": ["年"],
                    "exclude_shapes": [{
                        "min_len": 17,
                        "max_len": 17,
                        "charset": "ascii_alnum",
                        "leading": "L",
                        "separators": [" ", "-", "_", "/", ".", "　"],
                        "max_groups": 4,
                        "group_min_len": 4,
                        "group_max_len": 5
                    }]
                }]
            }
        }))
        .is_ok());
    }

    #[test]
    fn keyword_retrieval_rejects_same_and_cross_rule_shape_collisions() {
        let collision_shape = json!({
            "min_len": 16,
            "max_len": 16,
            "charset": "ascii_alnum",
            "separators": [" "],
            "max_groups": 4,
            "group_min_len": 4,
            "group_max_len": 4
        });
        let same_rule = json!({
            "keyword_retrieval": {
                "rules": [{
                    "prefixes": ["B"],
                    "digit_count": 3,
                    "exclude_followed_by": ["年"],
                    "exclude_shapes": [collision_shape.clone()]
                }]
            }
        });
        assert_eq!(
            validate_keyword_retrieval_config(&same_rule),
            Err(
                "exclude shape can contain two tokens matched by configured rules; tighten its length or group bounds"
                    .to_string()
            )
        );
        let cross_rule = json!({
            "keyword_retrieval": {
                "rules": [{
                    "prefixes": ["B"],
                    "digit_count": 3,
                    "exclude_followed_by": ["年"],
                    "exclude_shapes": [collision_shape]
                }, {
                    "prefixes": ["C"],
                    "digit_count": 3,
                    "exclude_followed_by": ["年"],
                    "exclude_shapes": []
                }]
            }
        });
        assert_eq!(
            validate_keyword_retrieval_config(&cross_rule),
            Err(
                "exclude shape can contain two tokens matched by configured rules; tighten its length or group bounds"
                    .to_string()
            )
        );
    }

    #[test]
    fn phone_shaped_no_prefix_rule_passes_capacity_validation() {
        let pack = json!({
            "keyword_retrieval": {
                "rules": [{
                    "prefixes": [],
                    "digit_count": 4,
                    "exclude_followed_by": ["年"],
                    "exclude_shapes": [{
                        "min_len": 11,
                        "max_len": 11,
                        "charset": "digits",
                        "leading": "1",
                        "separators": [" ", "-"],
                        "max_groups": 4,
                        "group_min_len": 2,
                        "group_max_len": 4
                    }]
                }]
            }
        });
        assert_eq!(validate_keyword_retrieval_config(&pack), Ok(()));
        let rules = pack_token_rules(&pack);
        // fictional
        assert_eq!(
            extract_pack_tokens("199 0000 0000", &rules),
            Vec::<String>::new()
        );
        // fictional: a leading single digit is still one phone span. The
        // 4-digit pieces must not leak as bare fault codes.
        assert_eq!(
            extract_pack_tokens("1 99 0000 0000", &rules),
            Vec::<String>::new()
        );
        assert_eq!(extract_pack_tokens("0420", &rules), vec!["0420"]);
        assert_eq!(extract_pack_tokens("故障码 0420", &rules), vec!["0420"]);
    }

    #[test]
    fn short_digit_groups_follow_the_configured_exclude_shape() {
        let pack = json!({
            "keyword_retrieval": {
                "rules": [{
                    "prefixes": [],
                    "digit_count": 4,
                    "exclude_followed_by": ["年"],
                    "exclude_shapes": [{
                        "min_len": 8,
                        "max_len": 8,
                        "charset": "digits",
                        "leading": "7",
                        "separators": [" ", "-"],
                        "max_groups": 3,
                        "group_min_len": 3,
                        "group_max_len": 4
                    }]
                }]
            }
        });
        assert_eq!(validate_keyword_retrieval_config(&pack), Ok(()));
        let rules = pack_token_rules(&pack);
        // fictional: the leading group is shorter than group_min_len, and the
        // blocked span is this shape rather than a fixed length or leading digit.
        assert_eq!(
            extract_pack_tokens("7 000 0000", &rules),
            Vec::<String>::new()
        );
        assert_eq!(extract_pack_tokens("8 000 0000", &rules), vec!["0000"]);
        assert_eq!(extract_pack_tokens("0420", &rules), vec!["0420"]);
        assert_eq!(extract_pack_tokens("故障码 0420", &rules), vec!["0420"]);
    }

    #[test]
    fn full_baseline_pack_passes_capacity_validation() {
        let pack = json!({
            "keyword_retrieval": {
                "rules": [
                    {
                        "prefixes": ["B", "C", "P", "U"],
                        "digit_count": 4,
                        "exclude_followed_by": ["年", "年份", "年款"],
                        "exclude_shapes": [
                            {
                                "min_len": 17,
                                "max_len": 17,
                                "charset": "ascii_alnum",
                                "leading": "L",
                                "separators": [" ", "-", "_", "/", ".", "　"],
                                "max_groups": 4,
                                "group_min_len": 4,
                                "group_max_len": 5
                            },
                            {
                                "min_len": 16,
                                "max_len": 17,
                                "charset": "ascii_alnum"
                            }
                        ]
                    },
                    {
                        "prefixes": [],
                        "digit_count": 4,
                        "exclude_followed_by": ["年", "年份", "年款"],
                        "exclude_shapes": [{
                            "min_len": 11,
                            "max_len": 11,
                            "charset": "digits",
                            "leading": "1",
                            "separators": [" ", "-"],
                            "max_groups": 4,
                            "group_min_len": 2,
                            "group_max_len": 4
                        }]
                    }
                ]
            }
        });
        assert_eq!(validate_keyword_retrieval_config(&pack), Ok(()));
        let rules = pack_token_rules(&pack);
        // fictional: VIN-only and phone-only rules mounted together.
        assert_eq!(
            extract_pack_tokens("1 99 0000 0000", &rules),
            Vec::<String>::new()
        );
        assert_eq!(extract_pack_tokens("0420", &rules), vec!["0420"]);
        assert_eq!(extract_pack_tokens("故障码 0420", &rules), vec!["0420"]);
    }

    #[test]
    fn grouped_exclude_shapes_match_sliding_group_windows() {
        let shape = ExcludeShape {
            min_len: 8,
            max_len: 8,
            charset: ShapeCharset::AsciiAlnum,
            separators: vec![' '],
            leading: None,
            max_groups: Some(1),
            group_min_len: Some(8),
            group_max_len: Some(8),
        };
        assert_eq!(
            grouped_exclude_shape_fragments(&["ABCDEFGH"], &shape, &[]),
            vec!["ABCDEFGH"]
        );
        assert!(grouped_exclude_shape_fragments(&["ABCD", "EFGH"], &shape, &[]).is_empty());
    }

    #[test]
    fn legacy_separator_exclude_shapes_still_match_across_configured_separators() {
        let pack = json!({
            "keyword_retrieval": {
                "rules": [{
                    "prefixes": [],
                    "digit_count": 4,
                    "exclude_followed_by": ["年"],
                    "exclude_shapes": [{
                        "min_len": 8, "max_len": 8, "charset": "digits",
                        "separators": ["-"]
                    }]
                }]
            }
        });
        // fictional
        assert!(extract_pack_tokens("1111-2222", &pack_token_rules(&pack)).is_empty());

        let legacy_pack = json!({
            "keyword_retrieval": {
                "rules": [
                    {
                        "prefixes": [],
                        "digit_count": 4,
                        "exclude_followed_by": ["年"],
                        "exclude_shapes": [{
                            "min_len": 11, "max_len": 11, "charset": "digits",
                            "leading": "1", "separators": ["-"]
                        }]
                    },
                    {
                        "prefixes": [],
                        "digit_count": 4,
                        "exclude_followed_by": ["年"],
                        "exclude_shapes": [{
                            "min_len": 17, "max_len": 17, "charset": "ascii_alnum",
                            "separators": [" "]
                        }]
                    }
                ]
            }
        });
        let rules = pack_token_rules(&legacy_pack);
        // fictional
        assert!(extract_pack_tokens("199-0000-0000", &rules).is_empty());
        // fictional
        assert_eq!(
            extract_pack_tokens("１９９００００００００", &rules),
            Vec::<String>::new()
        );
        // fictional
        assert!(extract_pack_tokens("LTEST 0000 0000 0001", &rules).is_empty());
    }

    #[test]
    fn pack_token_rules_try_overlapping_prefixes() {
        let pack = json!({"keyword_retrieval":{"rules":[{"prefixes":["B", "BA"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":[{"min_len":16,"max_len":17,"charset":"ascii_alnum"}]}]}});
        assert_eq!(
            extract_pack_tokens("BA1234", &pack_token_rules(&pack)),
            vec!["ba1234"]
        );
    }

    #[test]
    fn pack_token_rules_support_separator_prefixes() {
        let pack = json!({"keyword_retrieval":{"rules":[{"prefixes":["TKT-"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":[{"min_len":16,"max_len":17,"charset":"ascii_alnum"}]}]}});
        assert_eq!(
            extract_pack_tokens("TKT-0002", &pack_token_rules(&pack)),
            vec!["tkt-0002"]
        );
    }

    #[test]
    fn pack_token_rules_normalize_optional_prefix_separators() {
        let pack = json!({"keyword_retrieval":{"rules":[{"prefixes":["TKT-", "TKT_"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":[{"min_len":16,"max_len":17,"charset":"ascii_alnum"}]}]}});
        let rules = pack_token_rules(&pack);
        assert_eq!(extract_pack_tokens("TKT-0002", &rules), vec!["tkt-0002"]);
        assert_eq!(extract_pack_tokens("TKT0002", &rules), vec!["tkt-0002"]);
        assert_eq!(extract_pack_tokens("TKT_0002", &rules), vec!["tkt-0002"]);
        assert!(extract_pack_tokens("TKT-2033年", &rules).is_empty());
    }

    #[test]
    fn pack_token_rules_do_not_globally_join_separators() {
        let pack = json!({"keyword_retrieval":{"rules":[{"prefixes":["B"],"digit_count":4,"exclude_followed_by":["年"],"exclude_shapes":[{"min_len":16,"max_len":17,"charset":"ascii_alnum"}]}]}});
        assert_eq!(
            extract_pack_tokens("B2033/B2034", &pack_token_rules(&pack)),
            vec!["b2033", "b2034"]
        );
        assert_eq!(
            extract_pack_tokens("B2033-01", &pack_token_rules(&pack)),
            vec!["b2033"]
        );
    }

    #[tokio::test]
    async fn pack_without_keyword_retrieval_mounts_without_exact_rules() {
        let state = make_state();
        *state.knowledge_packs.write().await = vec![json!({
            "id": "pack-without-rules",
            "builtin": false,
            "vector_kb_ids": ["kb-without-rules"]
        })];
        let searches = mounted_pack_vector_searches(
            &state,
            &json!({ "knowledge_pack_ids": ["pack-without-rules"] }),
        )
        .await
        .unwrap();
        assert_eq!(searches.len(), 1);
        assert!(searches[0].token_rules.is_empty());
    }

    #[tokio::test]
    async fn invalid_mounted_pack_configuration_is_rejected() {
        let state = make_state();
        *state.knowledge_packs.write().await = vec![json!({
            "id": "invalid-pack",
            "builtin": false,
            "vector_kb_ids": ["kb-invalid"],
            "keyword_retrieval": {"rules": [{
                "prefixes": ["B"],
                "digit_count": 4,
                "exclude_followed_by": ["年"],
                "exclude_shapes": ["unknown"]
            }]}
        })];
        let result = mounted_pack_vector_searches(
            &state,
            &json!({ "knowledge_pack_ids": ["invalid-pack"] }),
        )
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn configured_pack_exact_retrieval_is_scoped_and_precedes_vectors() {
        let state = make_state();
        let claims = IsolationClaims::from_verified("tenant-a", "project-1", "actor-a").unwrap();
        let foreign_claims =
            IsolationClaims::from_verified("tenant-b", "project-1", "actor-b").unwrap();
        let vector_dir = std::env::temp_dir().join(format!("chat_pack_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&vector_dir).unwrap();
        let store = crate::memory::hyperspace_store::HyperspaceStore::open(
            &vector_dir,
            Arc::new(crate::memory::embedding_service::FallbackEmbeddingService::new()),
        )
        .unwrap();
        store
            .upsert_with_claims(
                &claims,
                "contains-local",
                "prefix B2033 suffix",
                &[kb_vector_tag("kb-local")],
            )
            .await
            .unwrap();
        store
            .upsert_with_claims(
                &claims,
                "exact-local",
                "B2033",
                &[kb_vector_tag("kb-local")],
            )
            .await
            .unwrap();
        store
            .upsert_with_claims(
                &foreign_claims,
                "exact-foreign",
                "B2033 foreign placeholder entry",
                &[kb_vector_tag("kb-local")],
            )
            .await
            .unwrap();
        state.vector_store.store(Some(Arc::new(store)));
        state.knowledge_bases.write().await.push(json!({
            "id": "kb-local",
            "kb_type": "vector",
            "tenant_id": "tenant-a",
            "project_id": "project-1"
        }));
        *state.knowledge_packs.write().await = vec![
            json!({
                "id": "pack-config-a",
                "builtin": false,
                "vector_kb_ids": ["kb-local"],
                "keyword_retrieval": {
                    "rules": [{
                        "prefixes": ["B"],
                        "digit_count": 4,
                        "exclude_followed_by": ["年", "年份", "年款"],
                    "exclude_shapes": [{"min_len": 16, "max_len": 17, "charset": "ascii_alnum"}]
                    }]
                }
            }),
            json!({
                "id": "pack-config-b",
                "builtin": false,
                "vector_kb_ids": ["kb-local"],
                "keyword_retrieval": {
                    "rules": [{
                        "prefixes": ["B"],
                        "digit_count": 4,
                        "exclude_followed_by": ["年", "年份", "年款"],
                    "exclude_shapes": [{"min_len": 16, "max_len": 17, "charset": "ascii_alnum"}]
                    }]
                }
            }),
        ];
        let agent = json!({ "knowledge_pack_ids": ["pack-config-b"] });
        let searches = mounted_pack_vector_searches(&state, &agent).await.unwrap();
        let hits = pack_scoped_vector_hits(&state, &claims, "报B2033", &searches)
            .await
            .unwrap();
        assert_eq!(
            hits.hits.first().map(|hit| hit.text.as_str()),
            Some("B2033")
        );
        assert!(hits
            .hits
            .first()
            .is_some_and(|hit| hit.match_kind == MatchKind::Exact));
        assert!(hits.hits.iter().all(|hit| !hit.text.contains("foreign")));
        let _ = std::fs::remove_dir_all(vector_dir);
    }

    #[tokio::test]
    async fn isolation_contract_chat_keeps_agent_access_scoped() {
        let state = make_state();
        let tenant_a = IsolationClaims::from_verified("tenant-a", "project-1", "actor-a").unwrap();
        let tenant_b = IsolationClaims::from_verified("tenant-b", "project-1", "actor-b").unwrap();

        let a = build_chat_context(
            &state,
            "agent-a",
            single_user_message("P0A80", &[]),
            Some(&tenant_a),
        )
        .await
        .unwrap();
        assert_eq!(a.messages[0].content.as_text(), "P0A80");

        let b = build_chat_context(
            &state,
            "agent-b",
            single_user_message("P0A80", &[]),
            Some(&tenant_b),
        )
        .await
        .unwrap();
        assert_eq!(b.messages[0].content.as_text(), "P0A80");
    }

    #[tokio::test]
    async fn chat_same_id_resolves_the_callers_project_agent() {
        let state = make_state();
        state.user_agents.write().await.push(json!({
            "id": "agent-a",
            "name": "Tenant B duplicate id",
            "tenant_id": "tenant-b",
            "project_id": "project-1",
            "model": "tenant-b-model"
        }));
        let tenant_b = IsolationClaims::from_verified("tenant-b", "project-1", "actor-b").unwrap();

        let context = build_chat_context(
            &state,
            "agent-a",
            single_user_message("hello", &[]),
            Some(&tenant_b),
        )
        .await
        .unwrap();
        assert_eq!(context.model, "tenant-b-model");
    }

    #[tokio::test]
    async fn isolation_contract_chat_rejects_cross_tenant_agent_access() {
        let state = make_state();
        let tenant_b = IsolationClaims::from_verified("tenant-b", "project-1", "actor-b").unwrap();

        let err = match build_chat_context(
            &state,
            "agent-a",
            single_user_message("P0A80", &[]),
            Some(&tenant_b),
        )
        .await
        {
            Err(err) => err,
            Ok(_) => panic!("tenant B accessed tenant A's agent"),
        };
        assert_eq!(err.0, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn agent_with_revision_system_prompt_and_pack_vector_kb_gets_rag_context() {
        let state = make_state();
        let claims = IsolationClaims::from_verified("tenant-a", "project-1", "actor-a").unwrap();
        let vector_dir = std::env::temp_dir().join(format!("chat_vec_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&vector_dir).unwrap();
        let vector_store = crate::memory::hyperspace_store::HyperspaceStore::open(
            &vector_dir,
            Arc::new(crate::memory::embedding_service::FallbackEmbeddingService::new()),
        )
        .unwrap();
        let kb_id = "demo-vector-kb";
        state.knowledge_bases.write().await.push(json!({
            "id": kb_id,
            "kb_type": "vector",
            "tenant_id": "tenant-a",
            "project_id": "project-1"
        }));
        vector_store
            .upsert_with_claims(
                &claims,
                "baowai-fact-1",
                "cite baowai manual section 3.2 for P0A80 battery isolation",
                &[kb_vector_tag(kb_id)],
            )
            .await
            .unwrap();
        state.vector_store.store(Some(Arc::new(vector_store)));

        {
            let mut packs = state.knowledge_packs.write().await;
            packs.push(json!({
                "id": "demo-pack",
                "vector_kb_ids": [kb_id],
            }));
            let mut agents = state.user_agents.write().await;
            let agent = agents
                .iter_mut()
                .find(|agent| agent["id"] == "agent-a")
                .unwrap();
            agent["knowledge_pack_ids"] = json!(["demo-pack"]);
            agent["active_revision"] = json!("1");
            agent["revisions"] = json!([{
                "revision": "1",
                "system_prompt": "Refuse to invent VIN or owner. Always cite baowai.",
                "model": "test-model",
                "created_at": "2026-01-01T00:00:00Z"
            }]);
        }

        let context = build_chat_context(
            &state,
            "agent-a",
            single_user_message("What does P0A80 mean?", &[]),
            Some(&claims),
        )
        .await
        .unwrap();

        assert!(context.messages.len() >= 3);
        assert_eq!(context.messages[0].role, "system");
        assert!(context.messages[0]
            .content
            .as_text()
            .contains("Refuse to invent VIN"));
        assert!(
            context
                .messages
                .iter()
                .any(|message| message.content.as_text().contains("【向量知识库检索结果】")),
            "expected pack-scoped vector retrieval system message"
        );
        assert!(context.messages.iter().any(|message| {
            message
                .content
                .as_text()
                .contains("baowai manual section 3.2")
        }));
        assert_eq!(
            context.messages.last().unwrap().content.as_text(),
            "What does P0A80 mean?"
        );
    }

    #[tokio::test]
    async fn ev_repair_mount_uses_definition_system_prompt_when_revision_present() {
        let state = make_state();
        let tenant_a = IsolationClaims::from_verified("tenant-a", "project-1", "actor-a").unwrap();
        insert_fault(&state.kg_store, &tenant_a, "P0A80");
        {
            let mut agents = state.user_agents.write().await;
            let agent = agents
                .iter_mut()
                .find(|agent| agent["id"] == "agent-a")
                .unwrap();
            agent["knowledge_pack_ids"] = json!([EV_REPAIR_KNOWLEDGE_PACK_ID]);
            agent["active_revision"] = json!("1");
            agent["revisions"] = json!([{
                "revision": "1",
                "system_prompt": "Custom EV demo prompt wins over built-in template.",
                "model": "test-model",
                "created_at": "2026-01-01T00:00:00Z"
            }]);
        }

        let context = build_chat_context(
            &state,
            "agent-a",
            single_user_message("Explain P0A80", &[]),
            Some(&tenant_a),
        )
        .await
        .unwrap();

        assert!(context.messages[0]
            .content
            .as_text()
            .contains("Custom EV demo prompt"));
        assert!(!context.messages[0]
            .content
            .as_text()
            .contains("新能源汽车故障诊断与维修"));
        assert!(context.messages[1]
            .content
            .as_text()
            .contains("故障码 P0A80"));
    }

    #[tokio::test]
    async fn generic_chat_context_has_no_ev_repair_prompt_or_rag() {
        let state = make_state();
        let tenant_a = IsolationClaims::from_verified("tenant-a", "project-1", "actor-a").unwrap();

        let generic = build_chat_context(
            &state,
            "agent-a",
            single_user_message("Explain P0A80", &[]),
            Some(&tenant_a),
        )
        .await
        .unwrap();
        assert_eq!(generic.messages.len(), 1);
        assert_eq!(generic.messages[0].role, "user");
        assert_eq!(generic.messages[0].content.as_text(), "Explain P0A80");
        assert!(!generic.messages.iter().any(|message| {
            message
                .content
                .as_text()
                .contains("新能源汽车故障诊断与维修")
        }));
        assert!(!generic
            .messages
            .iter()
            .any(|message| message.content.as_text().contains("FaultCode")));
    }

    #[tokio::test]
    async fn structcapture_like_agent_with_ordinary_packs_keeps_chat_context_clean() {
        let state = make_state();
        let claims =
            IsolationClaims::from_verified("structcapture", "home-project", "home-user").unwrap();

        let context = build_chat_context(
            &state,
            "structcapture-organizer-fixture",
            single_user_message("Organize the inventory item P0A80", &[]),
            Some(&claims),
        )
        .await
        .unwrap();

        assert_eq!(context.messages.len(), 1);
        assert_eq!(context.messages[0].role, "user");
        assert_eq!(
            context.messages[0].content.as_text(),
            "Organize the inventory item P0A80"
        );
        assert!(!context.messages.iter().any(|message| {
            let content = message.content.as_text();
            content.contains("新能源汽车故障诊断与维修") || content.contains("FaultCode")
        }));
    }

    fn insert_fault(store: &oxigraph::store::Store, claims: &IsolationClaims, code: &str) {
        let graph = claims.graph_iri().unwrap();
        store
            .update(&format!(
                "INSERT DATA {{ GRAPH <{graph}> {{ \
                 <https://example.test/fault/{code}> a <{EV_REPAIR_ONT_FAULT}> ; \
                 <https://agentos.ontology/meta/code> \"{code}\" ; \
                 <http://www.w3.org/2000/01/rdf-schema#label> \"isolated fault\" . \
                 }} }}"
            ))
            .unwrap();
    }

    #[tokio::test]
    async fn ev_repair_asset_mount_adds_prompt_and_claims_scoped_fault_retrieval() {
        let state = make_state();
        let tenant_a = IsolationClaims::from_verified("tenant-a", "project-1", "actor-a").unwrap();
        insert_fault(&state.kg_store, &tenant_a, "P0A80");
        let mut agents = state.user_agents.write().await;
        let agent = agents
            .iter_mut()
            .find(|agent| agent["id"] == "agent-a")
            .unwrap();
        agent["knowledge_pack_ids"] = json!([EV_REPAIR_KNOWLEDGE_PACK_ID]);
        drop(agents);

        let context = build_chat_context(
            &state,
            "agent-a",
            single_user_message("Explain P0A80", &[]),
            Some(&tenant_a),
        )
        .await
        .unwrap();

        assert!(context.messages[0]
            .content
            .as_text()
            .contains("新能源汽车故障诊断与维修"));
        assert!(context.messages[1]
            .content
            .as_text()
            .contains("故障码 P0A80"));
        assert_eq!(context.messages[2].content.as_text(), "Explain P0A80");
    }

    #[tokio::test]
    async fn ev_repair_and_structcapture_like_agents_coexist_on_one_state_without_leakage() {
        let state = make_state();
        let ev_claims = IsolationClaims::from_verified("tenant-a", "project-1", "ev-user").unwrap();
        let structcapture_claims =
            IsolationClaims::from_verified("structcapture", "home-project", "home-user").unwrap();
        insert_fault(&state.kg_store, &ev_claims, "P0A80");

        let mut agents = state.user_agents.write().await;
        let ev_agent = agents
            .iter_mut()
            .find(|agent| agent["id"] == "agent-a")
            .unwrap();
        // The runtime alias resolves only because the persisted built-in pack
        // is present in this same AppState.
        ev_agent["knowledge_pack_ids"] = json!([EV_REPAIR_RUNTIME_ASSET_ID]);
        drop(agents);

        let ev_context = build_chat_context(
            &state,
            "agent-a",
            single_user_message("Explain P0A80", &[]),
            Some(&ev_claims),
        )
        .await
        .unwrap();
        assert!(ev_context.messages[0]
            .content
            .as_text()
            .contains("新能源汽车故障诊断与维修"));
        assert!(ev_context.messages[1]
            .content
            .as_text()
            .contains("故障码 P0A80"));

        let caller_messages = vec![
            ChatMessage {
                role: "system".into(),
                content: "You organize a home inventory. Reply in English.".into(),
                name: None,
                tool_calls: None,
                tool_call_id: None,
                reasoning_content: None,
            },
            ChatMessage {
                role: "user".into(),
                content: "Organize the inventory item P0A80.".into(),
                name: None,
                tool_calls: None,
                tool_call_id: None,
                reasoning_content: None,
            },
        ];
        let structcapture_context = build_chat_context(
            &state,
            "structcapture-organizer-fixture",
            caller_messages,
            Some(&structcapture_claims),
        )
        .await
        .unwrap();
        assert_eq!(structcapture_context.messages.len(), 2);
        assert_eq!(
            structcapture_context.messages[0].content.as_text(),
            "You organize a home inventory. Reply in English."
        );
        assert_eq!(
            structcapture_context.messages[1].content.as_text(),
            "Organize the inventory item P0A80."
        );
        assert!(!structcapture_context.messages.iter().any(|message| {
            let content = message.content.as_text();
            content.contains("新能源汽车故障诊断与维修")
                || content.contains("FaultCode")
                || content.contains("故障码 P0A80")
        }));

        let cross_tenant = build_chat_context(
            &state,
            "agent-a",
            single_user_message("Explain P0A80", &[]),
            Some(&structcapture_claims),
        )
        .await
        .unwrap_err();
        // Scoped lookups make a foreign agent indistinguishable from a missing
        // one, so callers cannot enumerate agents outside their scope.
        assert_eq!(cross_tenant.0, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn ev_repair_asset_does_not_cross_claims_bound_agents() {
        let state = make_state();
        let tenant_a = IsolationClaims::from_verified("tenant-a", "project-1", "actor-a").unwrap();
        let tenant_b = IsolationClaims::from_verified("tenant-b", "project-1", "actor-b").unwrap();
        insert_fault(&state.kg_store, &tenant_a, "P0A80");
        let mut agents = state.user_agents.write().await;
        let agent = agents
            .iter_mut()
            .find(|agent| agent["id"] == "agent-a")
            .unwrap();
        agent["knowledge_pack_ids"] = json!([EV_REPAIR_KNOWLEDGE_PACK_ID]);
        drop(agents);

        let context = build_chat_context(
            &state,
            "agent-b",
            single_user_message("Explain P0A80", &[]),
            Some(&tenant_b),
        )
        .await
        .unwrap();

        assert_eq!(context.messages.len(), 1);
        assert_eq!(context.messages[0].role, "user");
        assert_eq!(context.messages[0].content.as_text(), "Explain P0A80");
    }

    #[tokio::test]
    async fn ev_repair_runtime_asset_alias_binds_the_legacy_builtin_pack() {
        let state = make_state();
        let tenant_a = IsolationClaims::from_verified("tenant-a", "project-1", "actor-a").unwrap();
        let mut agents = state.user_agents.write().await;
        let agent = agents
            .iter_mut()
            .find(|agent| agent["id"] == "agent-a")
            .unwrap();
        agent["knowledge_pack_ids"] = json!([EV_REPAIR_RUNTIME_ASSET_ID]);
        drop(agents);

        let context = build_chat_context(
            &state,
            "agent-a",
            single_user_message("Explain P0A80", &[]),
            Some(&tenant_a),
        )
        .await
        .unwrap();

        assert!(context.messages[0]
            .content
            .as_text()
            .contains("新能源汽车故障诊断与维修"));
    }

    #[tokio::test]
    async fn non_builtin_ev_repair_pack_cannot_enable_the_runtime_asset() {
        let state = make_state();
        let tenant_a = IsolationClaims::from_verified("tenant-a", "project-1", "actor-a").unwrap();
        *state.knowledge_packs.write().await = vec![json!({
            "id": EV_REPAIR_RUNTIME_ASSET_ID,
            "builtin": false,
            "runtime_asset": { "id": EV_REPAIR_RUNTIME_ASSET_ID }
        })];
        let mut agents = state.user_agents.write().await;
        let agent = agents
            .iter_mut()
            .find(|agent| agent["id"] == "agent-a")
            .unwrap();
        agent["knowledge_pack_ids"] = json!([EV_REPAIR_RUNTIME_ASSET_ID]);
        drop(agents);

        let context = build_chat_context(
            &state,
            "agent-a",
            single_user_message("Explain P0A80", &[]),
            Some(&tenant_a),
        )
        .await
        .unwrap();

        assert_eq!(context.messages.len(), 1);
        assert_eq!(context.messages[0].role, "user");
    }

    #[tokio::test]
    async fn generic_chat_context_preserves_caller_messages() {
        let state = make_state();
        let messages = vec![
            ChatMessage {
                role: "system".into(),
                content: "Reply in English.".into(),
                name: None,
                tool_calls: None,
                tool_call_id: None,
                reasoning_content: None,
            },
            ChatMessage {
                role: "user".into(),
                content: "Summarize this release.".into(),
                name: None,
                tool_calls: None,
                tool_call_id: None,
                reasoning_content: None,
            },
        ];

        let generic = build_chat_context(&state, "agent-a", messages, None)
            .await
            .unwrap();
        assert_eq!(generic.messages.len(), 2);
        assert_eq!(generic.messages[0].content.as_text(), "Reply in English.");
        assert_eq!(
            generic.messages[1].content.as_text(),
            "Summarize this release."
        );
    }

    async fn configure_agent_a_model_mounts(
        state: &Arc<AppState>,
        vision_resource: Option<Value>,
        chat_resource: Value,
    ) {
        *state.config_info.write().await = json!({
            "models": { "resources": vision_resource.into_iter().chain(std::iter::once(chat_resource)).collect::<Vec<_>>() }
        });
        let mut agents = state.user_agents.write().await;
        let agent = agents
            .iter_mut()
            .find(|agent| agent.get("id").and_then(Value::as_str) == Some("agent-a"))
            .unwrap();
        agent["model_mounts"] = json!({ "vision": "vision", "chat": "chat" });
    }

    #[tokio::test]
    async fn image_request_uses_vision_mount_when_resource_supports_vision() {
        let state = make_state();
        configure_agent_a_model_mounts(
            &state,
            Some(json!({
                "id": "vision", "model": "vl-model", "modalities": ["chat", "vision"]
            })),
            json!({ "id": "chat", "model": "text-model", "modalities": ["chat"] }),
        )
        .await;

        let context = build_chat_context_with_fallback(
            &state,
            "agent-a",
            single_user_message("describe", &["https://example.test/image.png".into()]),
            None,
            VisionFallback::Error,
        )
        .await
        .unwrap();
        assert_eq!(context.model, "vl-model");
        assert!(!context.vision_mount_unavailable);
    }

    #[tokio::test]
    async fn image_request_degrades_only_when_explicitly_enabled() {
        let state = make_state();
        configure_agent_a_model_mounts(
            &state,
            Some(json!({ "id": "vision", "model": "text-vision-slot", "modalities": ["chat"] })),
            json!({ "id": "chat", "model": "text-model", "modalities": ["chat"] }),
        )
        .await;

        let context = build_chat_context_with_fallback(
            &state,
            "agent-a",
            single_user_message("describe", &["https://example.test/image.png".into()]),
            None,
            VisionFallback::Degrade,
        )
        .await
        .unwrap();
        assert_eq!(context.model, "text-model");
        assert!(context.vision_mount_unavailable);
    }

    #[tokio::test]
    async fn image_request_hard_fails_when_vision_mount_is_missing() {
        let state = make_state();
        let error = build_chat_context_with_fallback(
            &state,
            "agent-a",
            single_user_message("describe", &["https://example.test/image.png".into()]),
            None,
            VisionFallback::Error,
        )
        .await
        .unwrap_err();
        assert_eq!(error.0, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(error.1["error"], "vision_mount_unavailable");
    }

    #[test]
    fn vision_fallback_degrade_mode_is_opt_in() {
        assert_eq!(vision_fallback_policy_from(None), VisionFallback::Error);
        assert_eq!(
            vision_fallback_policy_from(Some("degrade")),
            VisionFallback::Degrade
        );
        assert_eq!(
            vision_fallback_policy_from(Some("error")),
            VisionFallback::Error
        );
    }

    #[tokio::test]
    async fn text_only_request_does_not_require_a_vision_mount() {
        let state = make_state();
        let context = build_chat_context_with_fallback(
            &state,
            "agent-a",
            single_user_message("text only", &[]),
            None,
            VisionFallback::Error,
        )
        .await
        .unwrap();
        assert_eq!(context.model, "test-model");
        assert!(!context.vision_mount_unavailable);
    }

    #[test]
    fn image_payload_limits_reject_excess_count_and_bytes() {
        let too_many = single_user_message(
            "describe",
            &[
                "https://example.test/1.png".into(),
                "https://example.test/2.png".into(),
            ],
        );
        let count_error = validate_image_payload_with_limits(&too_many, (1, 1024)).unwrap_err();
        assert_eq!(count_error.0, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(count_error.1["error"], "too_many_images");

        let too_large = single_user_message("describe", &["x".repeat(11)]);
        let bytes_error = validate_image_payload_with_limits(&too_large, (1, 10)).unwrap_err();
        assert_eq!(bytes_error.0, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(bytes_error.1["error"], "image_payload_too_large");
    }

    #[tokio::test]
    async fn isolation_contract_chat_without_verified_identity_returns_unauthorized_not_empty_success(
    ) {
        let state = make_state();
        let router = Router::new()
            .route("/api/v1/agents/:id/chat", post(agent_chat_handler))
            .with_state(state);
        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/agents/agent-a/chat")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"message":"P0A80","images":["https://example.test/vehicle.png"],"named_graph":"graph://tenant-b/project-1","vector_namespace":"vector://tenant-b/project-1"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn chat_endpoint_fails_closed_when_kb_ownership_validation_fails() {
        let state = make_state();
        state.knowledge_bases.write().await.push(json!({
            "id": "chat-vector-kb",
            "kb_type": "vector",
            "tenant_id": "tenant-a",
            "project_id": "project-1"
        }));
        {
            let mut packs = state.knowledge_packs.write().await;
            packs
                .iter_mut()
                .find(|pack| pack["id"] == "attacker-pack")
                .unwrap()["vector_kb_ids"] = json!(["chat-vector-kb"]);
        }
        let vector_dir =
            std::env::temp_dir().join(format!("chat_unavailable_{}", uuid::Uuid::new_v4()));
        let store = HyperspaceStore::open(
            &vector_dir,
            Arc::new(crate::memory::embedding_service::FallbackEmbeddingService::new()),
        )
        .unwrap();
        let claims = IsolationClaims::from_verified("tenant-a", "project-1", "test-actor").unwrap();
        store
            .upsert_with_claims(
                &claims,
                "bad-ownership",
                "must not be retrieved",
                &["kb:chat-vector-kb".into(), "tenant:wrong".into()],
            )
            .await
            .unwrap();
        state.vector_store.store(Some(Arc::new(store)));
        let router = Router::new()
            .route("/api/v1/agents/:id/chat", post(agent_chat_handler))
            .with_state(state);

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/agents/agent-a/chat")
                    .header(
                        "authorization",
                        format!("Bearer {}", jwt("tenant-a", "project-1")),
                    )
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"message":"retrieve context"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(body, json!({ "error": VECTOR_RETRIEVAL_UNAVAILABLE }));
    }

    #[tokio::test]
    async fn chat_pack_cannot_mount_a_foreign_tenant_kb() {
        let state = make_state();
        state.knowledge_bases.write().await.push(json!({
            "id": "foreign-kb",
            "kb_type": "vector",
            "tenant_id": "tenant-b",
            "project_id": "project-1"
        }));
        state
            .knowledge_packs
            .write()
            .await
            .iter_mut()
            .find(|pack| pack["id"] == "attacker-pack")
            .unwrap()["vector_kb_ids"] = json!(["foreign-kb"]);
        let claims = IsolationClaims::from_verified("tenant-a", "project-1", "actor-a").unwrap();
        let error = build_chat_context(
            &state,
            "agent-a",
            single_user_message("retrieve", &[]),
            Some(&claims),
        )
        .await
        .unwrap_err();
        assert_eq!(error.0, StatusCode::NOT_FOUND);
        assert_eq!(
            error.1,
            json!({ "error": "knowledge base not found", "id": "foreign-kb" })
        );
    }

    #[test]
    fn llm_gateway_error_body_keeps_the_original_error_and_adds_a_hint() {
        let missing = crate::CoreError::Internal {
            message:
                "llm_not_configured: gateway/provider API key is empty; outbound LLM HTTP skipped"
                    .into(),
        };
        let body = llm_gateway_error_body(&missing);
        assert!(body["error"]
            .as_str()
            .unwrap()
            .contains("llm_not_configured"));
        assert!(body["hint"].as_str().unwrap().contains("quickstart"));

        let other = crate::CoreError::Internal {
            message: "connection refused".into(),
        };
        let body = llm_gateway_error_body(&other);
        assert!(body["error"]
            .as_str()
            .unwrap()
            .contains("connection refused"));
        assert!(body["hint"]
            .as_str()
            .unwrap()
            .contains("docs/00-quickstart.md"));
    }
}
