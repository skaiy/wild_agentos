//! Skill Registry - On-demand skill loading with JSON-LD support
//!
//! This module manages skill definitions with progressive disclosure:
//! - Layer 1: Basic metadata (name, description, category)
//! - Layer 2: Input/Output schemas
//! - Layer 3: Compiled templates and execution details
//!
//! Ported from rust-core (pdca-core v2.0.0).
//! Skills are loaded from JSON-LD files on demand.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::{debug, info};

use crate::jsonld::JsonLdContext;
use crate::memory::l2_blackboard::Blackboard;
use crate::CoreError;

/// Skill disclosure layers
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisclosureLayer {
    Basic = 1,
    Schema = 2,
    Full = 3,
}

/// Layer 1: Basic skill metadata (always loaded)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillBasic {
    pub skill_iri: String,
    pub name: String,
    pub description: String,
    pub version: String,
    pub category: String,
    pub security_level: String,
    pub allowed_roles: Vec<String>,
}

/// Layer 2: Schema information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillSchema {
    pub input_schema: serde_json::Value,
    pub output_schema: serde_json::Value,
}

/// Layer 3: Full skill details
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillFull {
    pub compiled_template: String,
    pub execution_handler: Option<String>,
    pub timeout_seconds: u32,
    pub retry_count: u32,
    pub metadata: serde_json::Map<String, serde_json::Value>,
}

/// Complete skill metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillMeta {
    pub skill_iri: String,
    pub name: String,
    pub description: String,
    pub version: String,
    pub category: String,
    pub security_level: String,
    pub allowed_roles: Vec<String>,
    pub input_schema: serde_json::Value,
    pub output_schema: serde_json::Value,
    pub compiled_template: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature_algorithm: Option<String>,
    #[serde(default)]
    pub input_mapping: HashMap<String, String>,
    #[serde(default)]
    pub output_mapping: HashMap<String, String>,
    #[serde(default)]
    pub skill_types: Vec<String>,
}

/// 技能签名校验结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignatureStatus {
    /// 未携带签名（系统内建技能默认无签名）。
    Unsigned,
    /// 已用受信公钥验证通过。
    Verified,
    /// 携带签名但验证失败（公钥不匹配/被篡改）。
    Invalid,
    /// 携带签名但未配置任何受信公钥，无法判定。
    NoTrustAnchor,
}

impl SignatureStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            SignatureStatus::Unsigned => "unsigned",
            SignatureStatus::Verified => "verified",
            SignatureStatus::Invalid => "invalid",
            SignatureStatus::NoTrustAnchor => "no_trust_anchor",
        }
    }
}

/// Cached skill with disclosure level
#[allow(dead_code)]
struct CachedSkill {
    basic: SkillBasic,
    schema: Option<SkillSchema>,
    full: Option<SkillFull>,
    loaded_layer: DisclosureLayer,
    source_path: Option<PathBuf>,
    input_mapping: HashMap<String, String>,
    output_mapping: HashMap<String, String>,
    skill_types: Vec<String>,
    signature: Option<String>,
    signature_algorithm: Option<String>,
}

/// Skill registry with progressive disclosure
#[allow(dead_code)]
pub struct SkillRegistry {
    skills: RwLock<HashMap<String, CachedSkill>>,
    skills_by_role: RwLock<HashMap<String, Vec<String>>>,
    skills_by_category: RwLock<HashMap<String, Vec<String>>>,
    jsonld_path: Option<PathBuf>,
    /// 受信发布者的 Ed25519 公钥（标准 base64），技能签名须由其中之一验证通过。
    trusted_keys: RwLock<Vec<String>>,
}

impl SkillRegistry {
    pub fn new() -> Self {
        let registry = Self {
            skills: RwLock::new(HashMap::new()),
            skills_by_role: RwLock::new(HashMap::new()),
            skills_by_category: RwLock::new(HashMap::new()),
            jsonld_path: None,
            trusted_keys: RwLock::new(Vec::new()),
        };

        registry.load_kernel_trust_root();
        registry.load_default_skills();
        registry
    }

    pub fn with_jsonld_path<P: AsRef<Path>>(path: P) -> Self {
        let registry = Self {
            skills: RwLock::new(HashMap::new()),
            skills_by_role: RwLock::new(HashMap::new()),
            skills_by_category: RwLock::new(HashMap::new()),
            jsonld_path: Some(path.as_ref().to_path_buf()),
            trusted_keys: RwLock::new(Vec::new()),
        };

        registry.load_kernel_trust_root();
        registry.load_default_skills();
        registry
    }

    /// Load the committed kernel public key and any local extra publisher keys.
    fn load_kernel_trust_root(&self) {
        self.add_trusted_key(crate::tools::default_skill_trust::KERNEL_SKILL_TRUST_ROOT_PUB);
        if let Ok(extra) = std::env::var("AGENTOS_SKILL_TRUSTED_KEYS") {
            for key in extra.split(',') {
                self.add_trusted_key(key.trim());
            }
        }
        if let Ok(path) = std::env::var("AGENTOS_SKILL_TRUSTED_KEYS_FILE") {
            if let Ok(text) = std::fs::read_to_string(path) {
                for line in text.lines() {
                    let key = line.trim();
                    if !key.is_empty() && !key.starts_with('#') {
                        self.add_trusted_key(key);
                    }
                }
            }
        }
        if let Some(public) = local_publisher_public_key() {
            self.add_trusted_key(public);
        }
    }

    /// Built-in skills live under `iri://skills/` and verify only against the
    /// committed kernel public key. Case and encoding variants count as kernel
    /// IRIs so they cannot be verified with a tenant key.
    pub fn is_kernel_skill_iri(skill_iri: &str) -> bool {
        let normalized = normalize_skill_iri(skill_iri);
        normalized.starts_with("iri://skills/") || normalized == "iri://skills"
    }

    /// Exact built-in IRI committed with the kernel signatures.
    pub fn is_canonical_kernel_skill_iri(skill_iri: &str) -> bool {
        crate::tools::default_skill_trust::DEFAULT_SKILL_SIGNATURES
            .iter()
            .any(|(iri, _)| *iri == skill_iri)
    }

    /// A case, encoding, or spacing variant that can be confused with the
    /// built-in `iri://skills/` namespace. Canonical built-in IRIs are excluded
    /// so kernel startup can still register them. An exact lowercase
    /// `iri://skills/<other>` IRI is not treated as a variant.
    pub fn is_confusable_kernel_skill_iri(skill_iri: &str) -> bool {
        if Self::is_canonical_kernel_skill_iri(skill_iri) {
            return false;
        }
        let normalized = normalize_skill_iri(skill_iri);
        let trimmed_slash = normalized.trim_end_matches('/');
        if crate::tools::default_skill_trust::DEFAULT_SKILL_SIGNATURES
            .iter()
            .any(|(iri, _)| *iri == trimmed_slash)
        {
            return true;
        }
        if skill_iri == normalized && skill_iri.starts_with("iri://skills/") {
            return false;
        }
        normalized.starts_with("iri://skills/") || normalized == "iri://skills"
    }

    /// Default skill names that are also built-in tools.
    pub fn is_default_skill_name(name: &str) -> bool {
        crate::tools::default_skill_trust::DEFAULT_SKILL_SIGNATURES
            .iter()
            .any(|(iri, _)| iri.rsplit('/').next() == Some(name))
    }

    /// A call name that must be treated as a skill when no registry is attached.
    /// Custom skill names are tracked by the executor that registered the handler.
    pub fn call_name_requires_registry(name: &str) -> bool {
        name.starts_with("iri://")
            || name.starts_with("skill://")
            || Self::is_default_skill_name(name)
    }

    /// Sign an unsigned skill with the local publisher key when one is configured.
    /// The private key is read from `AGENTOS_SKILL_SIGNING_KEY_FILE` and is never
    /// stored on the skill or written to logs. Built-in `iri://skills/*` skills
    /// are not signed with a local or environment publisher key.
    pub fn prepare_admission_signature(&self, skill: &mut SkillMeta) {
        if Self::is_kernel_skill_iri(&skill.skill_iri) {
            return;
        }
        if skill
            .signature
            .as_deref()
            .map(str::is_empty)
            .unwrap_or(true)
        {
            if let Some(private) = local_publisher_private_key() {
                let _ = Self::sign_skill(skill, &private);
            }
        }
    }

    /// 追加一个受信发布者公钥（标准 base64 编码的 Ed25519 公钥，32 字节）。
    pub fn add_trusted_key(&self, public_key_b64: impl Into<String>) {
        let key = public_key_b64.into();
        let mut keys = self.trusted_keys.write();
        if !key.is_empty() && !keys.contains(&key) {
            keys.push(key);
        }
    }

    /// 整体替换受信发布者公钥集合。
    pub fn set_trusted_keys(&self, keys: Vec<String>) {
        let mut guard = self.trusted_keys.write();
        *guard = keys.into_iter().filter(|k| !k.is_empty()).collect();
    }

    /// 受信公钥数量。
    pub fn trusted_key_count(&self) -> usize {
        self.trusted_keys.read().len()
    }

    /// 生成技能签名所覆盖的规范化载荷（发布方须对同一字符串签名）。
    pub fn signing_payload(skill: &SkillMeta) -> String {
        format!(
            "{}|{}|{}|{}|{}|{}",
            skill.skill_iri,
            skill.name,
            skill.version,
            skill.category,
            skill.security_level,
            skill.compiled_template,
        )
    }

    /// 校验技能签名状态：无签名 / 已验证 / 无效 / 无信任锚。
    pub fn verify_skill_signature(&self, skill: &SkillMeta) -> SignatureStatus {
        let sig = match skill.signature.as_deref() {
            Some(s) if !s.is_empty() => s,
            _ => return SignatureStatus::Unsigned,
        };

        let algo = skill.signature_algorithm.as_deref().unwrap_or("ed25519");
        if !algo.eq_ignore_ascii_case("ed25519") {
            return SignatureStatus::Invalid;
        }

        let payload = Self::signing_payload(skill);
        if Self::is_kernel_skill_iri(&skill.skill_iri) {
            let kernel = crate::tools::default_skill_trust::KERNEL_SKILL_TRUST_ROOT_PUB;
            return match crate::skill_graph::security::verify_ed25519(
                kernel,
                payload.as_bytes(),
                sig,
            ) {
                Ok(true) => SignatureStatus::Verified,
                _ => SignatureStatus::Invalid,
            };
        }

        let keys = self.trusted_keys.read();
        if keys.is_empty() {
            return SignatureStatus::NoTrustAnchor;
        }

        for key in keys.iter() {
            if let Ok(true) =
                crate::skill_graph::security::verify_ed25519(key, payload.as_bytes(), sig)
            {
                return SignatureStatus::Verified;
            }
        }

        SignatureStatus::Invalid
    }

    fn load_default_skills(&self) {
        info!("Loading default skills");
        for mut skill in Self::default_skills() {
            if let Some((_, signature)) =
                crate::tools::default_skill_trust::DEFAULT_SKILL_SIGNATURES
                    .iter()
                    .find(|(iri, _)| *iri == skill.skill_iri)
            {
                skill.signature = Some((*signature).to_string());
                skill.signature_algorithm = Some("ed25519".into());
            }
            self.register_skill(skill);
        }
    }

    /// Built-in skills before signatures are attached. Used by the signer CLI.
    pub fn unsigned_default_skills() -> Vec<SkillMeta> {
        Self::default_skills()
    }

    fn default_skills() -> Vec<SkillMeta> {
        vec![
            SkillMeta {
                skill_iri: "iri://skills/file_read".to_string(),
                name: "file_read".to_string(),
                description: "Read content from a file".to_string(),
                version: "1.0.0".to_string(),
                category: "file".to_string(),
                security_level: "normal".to_string(),
                allowed_roles: vec!["PA","DA","CA","AA"].into_iter().map(String::from).collect(),
                input_schema: json!({"type":"object","properties":{"path":{"type":"string"},"encoding":{"type":"string","default":"utf-8"}},"required":["path"]}),
                output_schema: json!({"type":"object","properties":{"content":{"type":"string"},"size":{"type":"integer"}}}),
                compiled_template: r#"{"path":"___","encoding":"utf-8"}"#.into(),
                signature: None,
                signature_algorithm: None,
                input_mapping: vec![
                    ("path", "iri://schema/file/path"),
                    ("encoding", "iri://schema/file/encoding"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                output_mapping: vec![
                    ("content", "iri://schema/file/content"),
                    ("size", "iri://schema/file/size"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                skill_types: vec![
                    "iri://skill-types/FileOperation".to_string(),
                    "iri://skill-types/ReadOperation".to_string(),
                    "iri://skill-types/IOOperation".to_string(),
                ],
            },
            SkillMeta {
                skill_iri: "iri://skills/file_write".to_string(),
                name: "file_write".to_string(),
                description: "Write content to a file".to_string(),
                version: "1.0.0".to_string(),
                category: "file".to_string(),
                security_level: "high".to_string(),
                allowed_roles: vec!["DA"].into_iter().map(String::from).collect(),
                input_schema: json!({"type":"object","properties":{"path":{"type":"string"},"content":{"type":"string"},"mode":{"type":"string","enum":["w","a"],"default":"w"}},"required":["path","content"]}),
                output_schema: json!({"type":"object","properties":{"success":{"type":"boolean"},"bytes_written":{"type":"integer"}}}),
                compiled_template: r#"{"path":"___","content":"___","mode":"w"}"#.into(),
                signature: None,
                signature_algorithm: None,
                input_mapping: vec![
                    ("path", "iri://schema/file/path"),
                    ("content", "iri://schema/file/content"),
                    ("mode", "iri://schema/file/write-mode"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                output_mapping: vec![
                    ("success", "iri://schema/operation/success"),
                    ("bytes_written", "iri://schema/file/bytes-written"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                skill_types: vec![
                    "iri://skill-types/FileOperation".to_string(),
                    "iri://skill-types/WriteOperation".to_string(),
                    "iri://skill-types/IOOperation".to_string(),
                ],
            },
            SkillMeta {
                skill_iri: "iri://skills/http_request".to_string(),
                name: "http_request".to_string(),
                description: "Make an HTTP request".to_string(),
                version: "1.0.0".to_string(),
                category: "network".to_string(),
                security_level: "normal".to_string(),
                allowed_roles: vec!["DA","CA"].into_iter().map(String::from).collect(),
                input_schema: json!({"type":"object","properties":{"url":{"type":"string"},"method":{"type":"string","enum":["GET","POST","PUT","DELETE","PATCH"],"default":"GET"},"headers":{"type":"object"},"body":{"type":"object"},"timeout":{"type":"integer","default":30}},"required":["url"]}),
                output_schema: json!({"type":"object","properties":{"status_code":{"type":"integer"},"headers":{"type":"object"},"body":{"type":"string"}}}),
                compiled_template: r#"{"url":"___","method":"GET","headers":{},"body":null}"#.into(),
                signature: None,
                signature_algorithm: None,
                input_mapping: vec![
                    ("url", "iri://schema/http/url"),
                    ("method", "iri://schema/http/method"),
                    ("headers", "iri://schema/http/headers"),
                    ("body", "iri://schema/http/body"),
                    ("timeout", "iri://schema/http/timeout"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                output_mapping: vec![
                    ("status_code", "iri://schema/http/status-code"),
                    ("headers", "iri://schema/http/headers"),
                    ("body", "iri://schema/http/body"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                skill_types: vec![
                    "iri://skill-types/NetworkOperation".to_string(),
                    "iri://skill-types/HTTPOperation".to_string(),
                    "iri://skill-types/RemoteOperation".to_string(),
                ],
            },
            SkillMeta {
                skill_iri: "iri://skills/llm_chat".to_string(),
                name: "llm_chat".to_string(),
                description: "Send a chat completion request to LLM".to_string(),
                version: "1.0.0".to_string(),
                category: "ai".to_string(),
                security_level: "normal".to_string(),
                allowed_roles: vec!["PA","DA","CA","AA"].into_iter().map(String::from).collect(),
                input_schema: json!({"type":"object","properties":{"messages":{"type":"array"},"model":{"type":"string","default":"deepseek-v4-flash"},"temperature":{"type":"number","default":0.7},"max_tokens":{"type":"integer","default":4096}},"required":["messages"]}),
                output_schema: json!({"type":"object","properties":{"content":{"type":"string"},"usage":{"type":"object"}}}),
                compiled_template: r#"{"messages":"___","model":"deepseek-v4-flash"}"#.into(),
                signature: None,
                signature_algorithm: None,
                input_mapping: vec![
                    ("messages", "iri://schema/llm/messages"),
                    ("model", "iri://schema/llm/model"),
                    ("temperature", "iri://schema/llm/temperature"),
                    ("max_tokens", "iri://schema/llm/max-tokens"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                output_mapping: vec![
                    ("content", "iri://schema/llm/response-content"),
                    ("usage", "iri://schema/llm/usage"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                skill_types: vec![
                    "iri://skill-types/AIOperation".to_string(),
                    "iri://skill-types/LLMOperation".to_string(),
                    "iri://skill-types/ChatOperation".to_string(),
                ],
            },
            SkillMeta {
                skill_iri: "iri://skills/code_execute".to_string(),
                name: "code_execute".to_string(),
                description: "Execute code in a sandboxed environment".to_string(),
                version: "1.0.0".to_string(),
                category: "execution".to_string(),
                security_level: "critical".to_string(),
                allowed_roles: vec!["DA"].into_iter().map(String::from).collect(),
                input_schema: json!({"type":"object","properties":{"code":{"type":"string"},"language":{"type":"string","enum":["python","javascript","bash"],"default":"python"},"timeout":{"type":"integer","default":60}},"required":["code"]}),
                output_schema: json!({"type":"object","properties":{"stdout":{"type":"string"},"stderr":{"type":"string"},"exit_code":{"type":"integer"}}}),
                compiled_template: r#"{"code":"___","language":"python","timeout":60}"#.into(),
                signature: None,
                signature_algorithm: None,
                input_mapping: vec![
                    ("code", "iri://schema/code/source-code"),
                    ("language", "iri://schema/code/language"),
                    ("timeout", "iri://schema/code/timeout"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                output_mapping: vec![
                    ("stdout", "iri://schema/code/stdout"),
                    ("stderr", "iri://schema/code/stderr"),
                    ("exit_code", "iri://schema/code/exit-code"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                skill_types: vec![
                    "iri://skill-types/ExecutionOperation".to_string(),
                    "iri://skill-types/CodeExecution".to_string(),
                    "iri://skill-types/SandboxedOperation".to_string(),
                ],
            },
            SkillMeta {
                skill_iri: "iri://skills/jsonld_validate".to_string(),
                name: "jsonld_validate".to_string(),
                description: "Validate a JSON-LD document".to_string(),
                version: "1.0.0".to_string(),
                category: "validation".to_string(),
                security_level: "low".to_string(),
                allowed_roles: vec!["CA","SA"].into_iter().map(String::from).collect(),
                input_schema: json!({"type":"object","properties":{"document":{"type":"object"},"schema_iri":{"type":"string"}},"required":["document"]}),
                output_schema: json!({"type":"object","properties":{"valid":{"type":"boolean"},"errors":{"type":"array"}}}),
                compiled_template: r#"{"document":"___","schema_iri":null}"#.into(),
                signature: None,
                signature_algorithm: None,
                input_mapping: vec![
                    ("document", "iri://schema/jsonld/document"),
                    ("schema_iri", "iri://schema/jsonld/schema-iri"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                output_mapping: vec![
                    ("valid", "iri://schema/validation/valid"),
                    ("errors", "iri://schema/validation/errors"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                skill_types: vec![
                    "iri://skill-types/ValidationOperation".to_string(),
                    "iri://skill-types/JSONLDOperation".to_string(),
                    "iri://skill-types/SchemaValidation".to_string(),
                ],
            },
            SkillMeta {
                skill_iri: "iri://skills/create_skill".to_string(),
                name: "create_skill".to_string(),
                description: "Automatically create new Skill definitions from natural language descriptions, using LLM to generate JSON-LD Skill format".to_string(),
                version: "1.0.0".to_string(),
                category: "meta".to_string(),
                security_level: "high".to_string(),
                allowed_roles: vec!["DA".to_string()],
                input_schema: json!({"type":"object","properties":{"description":{"type":"string","description":"Natural language description of Skill functionality"},"skill_name_hint":{"type":"string","description":"Suggested Skill name (optional)"},"category_hint":{"type":"string","description":"Suggested category (optional): file|network|ai|execution|validation|data|meta|system"},"security_level_override":{"type":"string","description":"Security level override (optional): low|normal|high|critical"}},"required":["description"]}),
                output_schema: json!({"type":"object","properties":{"skill_iri":{"type":"string"},"name":{"type":"string"},"json_ld":{"type":"object"},"registered":{"type":"boolean"}}}),
                compiled_template: r#"{"description":"___"}"#.into(),
                signature: None,
                signature_algorithm: None,
                input_mapping: vec![
                    ("description", "iri://schema/skill-creator/description"),
                    ("skill_name_hint", "iri://schema/skill-creator/name-hint"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                output_mapping: vec![
                    ("skill_iri", "iri://schema/skill-creator/output/skill-iri"),
                    ("name", "iri://schema/skill-creator/output/name"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                skill_types: vec![
                    "iri://skill-types/MetaOperation".to_string(),
                    "iri://skill-types/SkillCreation".to_string(),
                ],
            },
            SkillMeta {
                skill_iri: "iri://skills/convert_skill".to_string(),
                name: "convert_skill".to_string(),
                description: "Automatically convert Markdown Skill descriptions to JSON-LD Skill definitions".to_string(),
                version: "1.0.0".to_string(),
                category: "meta".to_string(),
                security_level: "normal".to_string(),
                allowed_roles: vec!["DA".to_string(), "CA".to_string()],
                input_schema: json!({"type":"object","properties":{"markdown_content":{"type":"string","description":"Markdown formatted Skill description content"},"source_path":{"type":"string","description":"Source file path (optional)"}},"required":["markdown_content"]}),
                output_schema: json!({"type":"object","properties":{"skill_iri":{"type":"string"},"name":{"type":"string"},"json_ld":{"type":"object"},"registered":{"type":"boolean"}}}),
                compiled_template: r#"{"markdown_content":"___"}"#.into(),
                signature: None,
                signature_algorithm: None,
                input_mapping: vec![
                    ("markdown_content", "iri://schema/skill-converter/markdown"),
                    ("source_path", "iri://schema/skill-converter/source-path"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                output_mapping: vec![
                    ("skill_iri", "iri://schema/skill-converter/output/skill-iri"),
                    ("name", "iri://schema/skill-converter/output/name"),
                ].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                skill_types: vec![
                    "iri://skill-types/MetaOperation".to_string(),
                    "iri://skill-types/SkillConversion".to_string(),
                ],
            },
        ]
    }

    pub fn load_from_jsonld<P: AsRef<Path>>(&self, path: P) -> Result<usize, CoreError> {
        let path = path.as_ref();
        info!(path = %path.display(), "Loading skills from JSON-LD");

        let content = std::fs::read_to_string(path).map_err(|e| CoreError::Internal {
            message: format!("Failed to read JSON-LD file: {}", e),
        })?;

        let json: serde_json::Value =
            serde_json::from_str(&content).map_err(|e| CoreError::InvalidJsonLd {
                message: format!("Invalid JSON: {}", e),
            })?;

        let skills = json
            .get("skills")
            .and_then(|s| s.as_array())
            .ok_or_else(|| CoreError::InvalidJsonLd {
                message: "No skills array found".to_string(),
            })?;

        let mut loaded = 0;
        for skill_json in skills {
            if let Ok(skill) = self.parse_skill_from_jsonld(skill_json) {
                self.register_skill(skill);
                loaded += 1;
            }
        }

        info!(count = loaded, "Skills loaded from JSON-LD");
        Ok(loaded)
    }

    fn parse_skill_from_jsonld(&self, json: &serde_json::Value) -> Result<SkillMeta, CoreError> {
        let skill_iri = json
            .get("@id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| CoreError::InvalidJsonLd {
                message: "Missing @id".to_string(),
            })?
            .to_string();

        let name = json
            .get("skill:name")
            .or_else(|| json.get("name"))
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .to_string();

        let description = json
            .get("skill:description")
            .or_else(|| json.get("description"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        let version = json
            .get("skill:version")
            .or_else(|| json.get("version"))
            .and_then(|v| v.as_str())
            .unwrap_or("1.0.0")
            .to_string();

        let category = json
            .get("skill:category")
            .or_else(|| json.get("category"))
            .and_then(|v| v.as_str())
            .unwrap_or("general")
            .to_string();

        let security_level = json
            .get("skill:securityLevel")
            .or_else(|| json.get("security_level"))
            .and_then(|v| v.as_str())
            .unwrap_or("normal")
            .to_string();

        let allowed_roles = json
            .get("skill:allowedRoles")
            .or_else(|| json.get("allowed_roles"))
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|r| r.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();

        let input_schema_raw = json
            .get("skill:inputSchema")
            .or_else(|| json.get("input_schema"))
            .cloned()
            .unwrap_or(serde_json::json!({"type": "object"}));

        let output_schema_raw = json
            .get("skill:outputSchema")
            .or_else(|| json.get("output_schema"))
            .cloned()
            .unwrap_or(serde_json::json!({"type": "object"}));

        let input_schema = Self::convert_jsonld_schema_to_jsonschema(&input_schema_raw);
        let output_schema = Self::convert_jsonld_schema_to_jsonschema(&output_schema_raw);

        let compiled_template = json
            .get("skill:compiledTemplate")
            .or_else(|| json.get("compiled_template"))
            .and_then(|v| serde_json::to_string(v).ok())
            .unwrap_or_else(|| "{}".to_string());

        let signature = json
            .get("skill:signature")
            .or_else(|| json.get("signature"))
            .and_then(|v| v.as_str().map(String::from));

        let signature_algorithm = json
            .get("skill:signatureAlgorithm")
            .or_else(|| json.get("signature_algorithm"))
            .and_then(|v| v.as_str().map(String::from));

        let input_mapping = json
            .get("skill:inputMapping")
            .or_else(|| json.get("input_mapping"))
            .and_then(|v| v.as_object())
            .map(|obj| {
                obj.iter()
                    .filter_map(|(k, v)| {
                        v.get("@id")
                            .and_then(|id| id.as_str())
                            .map(|id| (k.clone(), id.to_string()))
                    })
                    .collect()
            })
            .unwrap_or_default();

        let output_mapping = json
            .get("skill:outputMapping")
            .or_else(|| json.get("output_mapping"))
            .and_then(|v| v.as_object())
            .map(|obj| {
                obj.iter()
                    .filter_map(|(k, v)| {
                        v.get("@id")
                            .and_then(|id| id.as_str())
                            .map(|id| (k.clone(), id.to_string()))
                    })
                    .collect()
            })
            .unwrap_or_default();

        let skill_types = json
            .get("@type")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|t| t.as_str().map(String::from))
                    .filter(|t| t != "skill:Skill")
                    .collect()
            })
            .unwrap_or_default();

        Ok(SkillMeta {
            skill_iri,
            name,
            description,
            version,
            category,
            security_level,
            allowed_roles,
            input_schema,
            output_schema,
            compiled_template,
            signature,
            signature_algorithm,
            input_mapping,
            output_mapping,
            skill_types,
        })
    }

    /// Convert JSON-LD skill schema to standard JSON Schema format
    fn convert_jsonld_schema_to_jsonschema(schema: &serde_json::Value) -> serde_json::Value {
        if !schema.is_object() {
            return schema.clone();
        }

        let obj = schema.as_object().expect("checked is_object above");

        if obj.contains_key("type") && obj.get("type").and_then(|t| t.as_str()).is_some() {
            return schema.clone();
        }

        let mut result = serde_json::Map::new();
        result.insert("type".to_string(), serde_json::json!("object"));

        if let Some(props) = obj
            .get("skill:properties")
            .or_else(|| obj.get("properties"))
        {
            let converted_props = Self::convert_properties(props);
            result.insert("properties".to_string(), converted_props);
        }

        if let Some(required) = obj.get("skill:required").or_else(|| obj.get("required")) {
            result.insert("required".to_string(), required.clone());
        }

        serde_json::Value::Object(result)
    }

    /// Convert JSON-LD properties to JSON Schema properties
    fn convert_properties(props: &serde_json::Value) -> serde_json::Value {
        if !props.is_object() {
            return props.clone();
        }

        let obj = props.as_object().expect("checked is_object above");
        let mut result = serde_json::Map::new();

        for (key, value) in obj {
            let converted = Self::convert_property(value);
            result.insert(key.clone(), converted);
        }

        serde_json::Value::Object(result)
    }

    /// Convert a single JSON-LD property to JSON Schema property
    fn convert_property(prop: &serde_json::Value) -> serde_json::Value {
        if !prop.is_object() {
            return prop.clone();
        }

        let obj = prop.as_object().expect("checked is_object above");
        let mut result = serde_json::Map::new();

        if let Some(type_val) = obj.get("skill:type").or_else(|| obj.get("type")) {
            result.insert("type".to_string(), type_val.clone());
        }

        if let Some(desc) = obj
            .get("skill:description")
            .or_else(|| obj.get("description"))
        {
            result.insert("description".to_string(), desc.clone());
        }

        if let Some(default) = obj.get("skill:default").or_else(|| obj.get("default")) {
            result.insert("default".to_string(), default.clone());
        }

        if let Some(enum_val) = obj.get("skill:enum").or_else(|| obj.get("enum")) {
            result.insert("enum".to_string(), enum_val.clone());
        }

        if let Some(items) = obj.get("skill:items").or_else(|| obj.get("items")) {
            result.insert("items".to_string(), items.clone());
        }

        if let Some(min_val) = obj.get("skill:minimum").or_else(|| obj.get("minimum")) {
            result.insert("minimum".to_string(), min_val.clone());
        }

        if let Some(max_val) = obj.get("skill:maximum").or_else(|| obj.get("maximum")) {
            result.insert("maximum".to_string(), max_val.clone());
        }

        if let Some(props) = obj
            .get("skill:properties")
            .or_else(|| obj.get("properties"))
        {
            result.insert("properties".to_string(), Self::convert_properties(props));
        }

        if result.is_empty() {
            return prop.clone();
        }

        serde_json::Value::Object(result)
    }

    pub fn register_skill(&self, skill: SkillMeta) {
        if Self::is_confusable_kernel_skill_iri(&skill.skill_iri) {
            tracing::warn!(
                skill_iri = %skill.skill_iri,
                "refusing skill IRI that can be confused with iri://skills/"
            );
            return;
        }
        let cached = CachedSkill {
            basic: SkillBasic {
                skill_iri: skill.skill_iri.clone(),
                name: skill.name.clone(),
                description: skill.description.clone(),
                version: skill.version.clone(),
                category: skill.category.clone(),
                security_level: skill.security_level.clone(),
                allowed_roles: skill.allowed_roles.clone(),
            },
            schema: Some(SkillSchema {
                input_schema: skill.input_schema.clone(),
                output_schema: skill.output_schema.clone(),
            }),
            full: Some(SkillFull {
                compiled_template: skill.compiled_template.clone(),
                execution_handler: None,
                timeout_seconds: 60,
                retry_count: 0,
                metadata: serde_json::Map::new(),
            }),
            loaded_layer: DisclosureLayer::Full,
            source_path: None,
            input_mapping: skill.input_mapping.clone(),
            output_mapping: skill.output_mapping.clone(),
            skill_types: skill.skill_types.clone(),
            signature: skill.signature.clone(),
            signature_algorithm: skill.signature_algorithm.clone(),
        };

        {
            let mut skills = self.skills.write();
            let iri = skill.skill_iri.clone();

            for role in &skill.allowed_roles {
                let mut by_role = self.skills_by_role.write();
                by_role.entry(role.clone()).or_default().push(iri.clone());
            }

            {
                let mut by_cat = self.skills_by_category.write();
                by_cat
                    .entry(skill.category.clone())
                    .or_default()
                    .push(iri.clone());
            }

            skills.insert(iri, cached);
        }

        debug!(skill_iri = %skill.skill_iri, "Skill registered");
    }

    pub fn get_skill(&self, skill_iri: &str) -> Option<SkillMeta> {
        let skills = self.skills.read();
        let cached = skills.get(skill_iri)?;

        Some(SkillMeta {
            skill_iri: cached.basic.skill_iri.clone(),
            name: cached.basic.name.clone(),
            description: cached.basic.description.clone(),
            version: cached.basic.version.clone(),
            category: cached.basic.category.clone(),
            security_level: cached.basic.security_level.clone(),
            allowed_roles: cached.basic.allowed_roles.clone(),
            input_schema: cached
                .schema
                .as_ref()
                .map(|s| s.input_schema.clone())
                .unwrap_or(serde_json::json!({"type": "object"})),
            output_schema: cached
                .schema
                .as_ref()
                .map(|s| s.output_schema.clone())
                .unwrap_or(serde_json::json!({"type": "object"})),
            compiled_template: cached
                .full
                .as_ref()
                .map(|f| f.compiled_template.clone())
                .unwrap_or_default(),
            signature: cached.signature.clone(),
            signature_algorithm: cached.signature_algorithm.clone(),
            input_mapping: cached.input_mapping.clone(),
            output_mapping: cached.output_mapping.clone(),
            skill_types: cached.skill_types.clone(),
        })
    }

    /// Resolve a runtime tool name to the canonical skill IRI.
    ///
    /// Tool names belong to the execution protocol while IRIs belong to the
    /// graph/evolution protocol. Keeping this lookup in the registry prevents
    /// callers from manufacturing a second IRI namespace.
    pub fn skill_iri_for_tool_name(&self, tool_name: &str) -> Option<String> {
        self.skills
            .read()
            .values()
            .find(|cached| cached.basic.name == tool_name)
            .map(|cached| cached.basic.skill_iri.clone())
    }

    /// Resolve a call name to a skill IRI when the name is a skill IRI or a
    /// registered skill name. Builtin tools that are not skills return `None`.
    pub fn skill_iri_for_call(&self, name: &str) -> Option<String> {
        self.skill_iris_for_call(name).into_iter().next()
    }

    /// Every skill IRI that a call name can address. A call by IRI returns that
    /// IRI. A call by name returns every registered skill that shares the name,
    /// so an unsigned namesake cannot hide behind a verified skill.
    pub fn skill_iris_for_call(&self, name: &str) -> Vec<String> {
        if self.get_skill(name).is_some() {
            return vec![name.to_string()];
        }
        let mut iris: Vec<String> = self
            .skills
            .read()
            .values()
            .filter(|cached| cached.basic.name == name)
            .map(|cached| cached.basic.skill_iri.clone())
            .collect();
        iris.sort();
        iris.dedup();
        iris
    }

    /// First skill IRI for `name` whose signature is not verified.
    pub fn unverified_skill_iri_for_call(&self, name: &str) -> Option<String> {
        self.skill_iris_for_call(name)
            .into_iter()
            .find(|iri| !self.check_signature(iri))
    }

    /// A recorded resolved pin must match the live skill revision and hash.
    pub fn recorded_pin_matches(&self, pin: &crate::skill_package::SkillPin) -> bool {
        if !pin.resolved {
            return false;
        }
        let Some(skill) = self.get_skill(&pin.iri) else {
            return false;
        };
        if skill.version != pin.version {
            return false;
        }
        crate::skill_package::skill_content_sha256(
            &skill.skill_iri,
            &skill.version,
            &skill.compiled_template,
            &skill.input_schema,
            &skill.output_schema,
        )
        .ok()
        .as_deref()
            == Some(pin.content_sha256.as_str())
    }

    pub fn get_skill_basic(&self, skill_iri: &str) -> Option<SkillBasic> {
        let skills = self.skills.read();
        skills.get(skill_iri).map(|c| c.basic.clone())
    }

    pub fn get_skill_schema(&self, skill_iri: &str) -> Option<SkillSchema> {
        let skills = self.skills.read();
        skills.get(skill_iri).and_then(|c| c.schema.clone())
    }

    pub fn get_skill_full(&self, skill_iri: &str) -> Option<(SkillBasic, SkillSchema, SkillFull)> {
        let skills = self.skills.read();
        let cached = skills.get(skill_iri)?;

        Some((
            cached.basic.clone(),
            cached.schema.clone()?,
            cached.full.clone()?,
        ))
    }

    pub fn list_skills_for_role(&self, role: &str) -> Vec<SkillMeta> {
        let by_role = self.skills_by_role.read();
        let _skills = self.skills.read();

        by_role
            .get(role)
            .map(|iris| iris.iter().filter_map(|iri| self.get_skill(iri)).collect())
            .unwrap_or_default()
    }

    pub fn list_skills_for_category(&self, category: &str) -> Vec<SkillMeta> {
        let by_cat = self.skills_by_category.read();

        by_cat
            .get(category)
            .map(|iris| iris.iter().filter_map(|iri| self.get_skill(iri)).collect())
            .unwrap_or_default()
    }

    pub fn list_all_skills(&self) -> Vec<SkillMeta> {
        let skills = self.skills.read();
        skills
            .keys()
            .filter_map(|iri| self.get_skill(iri))
            .collect()
    }

    /// 从内存注册表移除一条技能（含角色/分类反向索引清理）。返回是否原本存在。
    pub fn remove_skill(&self, skill_iri: &str) -> bool {
        let removed = self.skills.write().remove(skill_iri).is_some();
        if removed {
            let mut by_role = self.skills_by_role.write();
            for iris in by_role.values_mut() {
                iris.retain(|i| i != skill_iri);
            }
            let mut by_cat = self.skills_by_category.write();
            for iris in by_cat.values_mut() {
                iris.retain(|i| i != skill_iri);
            }
            debug!(skill_iri = %skill_iri, "Skill removed");
        }
        removed
    }

    pub fn list_skills_basic(&self) -> Vec<SkillBasic> {
        let skills = self.skills.read();
        skills.values().map(|c| c.basic.clone()).collect()
    }

    pub fn validate_input(
        &self,
        skill_iri: &str,
        input: &str,
    ) -> Result<serde_json::Value, CoreError> {
        let schema = self
            .get_skill_schema(skill_iri)
            .ok_or_else(|| CoreError::SkillNotFound {
                iri: skill_iri.to_string(),
            })?;

        let input_value: serde_json::Value =
            serde_json::from_str(input).map_err(|e| CoreError::InvalidJsonLd {
                message: format!("Invalid JSON input: {}", e),
            })?;

        let compiled = jsonschema::JSONSchema::options()
            .compile(&schema.input_schema)
            .map_err(|e| CoreError::Internal {
                message: e.to_string(),
            })?;

        if let Err(errors) = compiled.validate(&input_value) {
            let error_messages: Vec<String> = errors
                .map(|e| format!("{}: {}", e.instance_path, e))
                .collect();

            return Err(CoreError::ValidationFailed {
                message: error_messages.join("; "),
            });
        }

        Ok(input_value)
    }

    pub fn validate_output(
        &self,
        skill_iri: &str,
        output: &str,
    ) -> Result<serde_json::Value, CoreError> {
        let schema = self
            .get_skill_schema(skill_iri)
            .ok_or_else(|| CoreError::SkillNotFound {
                iri: skill_iri.to_string(),
            })?;

        let output_value: serde_json::Value =
            serde_json::from_str(output).map_err(|e| CoreError::InvalidJsonLd {
                message: format!("Invalid JSON output: {}", e),
            })?;

        let compiled = jsonschema::JSONSchema::options()
            .compile(&schema.output_schema)
            .map_err(|e| CoreError::Internal {
                message: e.to_string(),
            })?;

        if let Err(errors) = compiled.validate(&output_value) {
            let error_messages: Vec<String> = errors
                .map(|e| format!("{}: {}", e.instance_path, e))
                .collect();

            return Err(CoreError::ValidationFailed {
                message: error_messages.join("; "),
            });
        }

        Ok(output_value)
    }

    pub fn get_compiled_template(&self, skill_iri: &str) -> Option<String> {
        let skills = self.skills.read();
        skills
            .get(skill_iri)
            .and_then(|c| c.full.as_ref().map(|f| f.compiled_template.clone()))
    }

    /// Runtime admission: only a skill whose Ed25519 signature verifies
    /// against a trusted publisher key may execute.
    pub fn check_signature(&self, skill_iri: &str) -> bool {
        match self.get_skill(skill_iri) {
            Some(skill) => self.verify_skill_signature(&skill) == SignatureStatus::Verified,
            None => false,
        }
    }

    /// Listing status: verified skills are published; everything else is restricted.
    pub fn publication_status(&self, skill: &SkillMeta) -> (&'static str, bool) {
        match self.verify_skill_signature(skill) {
            SignatureStatus::Verified => ("published", true),
            SignatureStatus::Unsigned => ("restricted", false),
            SignatureStatus::NoTrustAnchor => ("restricted", false),
            SignatureStatus::Invalid => ("rejected", false),
        }
    }

    /// Sign `skill` with a local publisher key. The private key never leaves
    /// the caller; only the signature is stored on the skill.
    pub fn sign_skill(skill: &mut SkillMeta, private_key_b64: &str) -> Result<String, String> {
        use base64::{engine::general_purpose::STANDARD as B64, Engine};
        use ed25519_dalek::{Signer, SigningKey};
        let bytes = B64
            .decode(private_key_b64.trim())
            .map_err(|e| format!("private key is not valid base64: {e}"))?;
        let seed: [u8; 32] = bytes
            .as_slice()
            .try_into()
            .map_err(|_| "private key must be 32 bytes".to_string())?;
        let signing_key = SigningKey::from_bytes(&seed);
        let payload = Self::signing_payload(skill);
        let signature = B64.encode(signing_key.sign(payload.as_bytes()).to_bytes());
        skill.signature = Some(signature.clone());
        skill.signature_algorithm = Some("ed25519".into());
        Ok(signature)
    }

    /// Test helper: trust a deterministic publisher key and sign `skill`.
    #[cfg(test)]
    pub fn sign_skill_for_test(registry: &SkillRegistry, skill: &mut SkillMeta) {
        use base64::{engine::general_purpose::STANDARD as B64, Engine};
        use ed25519_dalek::SigningKey;
        let signing_key = SigningKey::from_bytes(&[42u8; 32]);
        registry.add_trusted_key(B64.encode(signing_key.verifying_key().to_bytes()));
        let private = B64.encode(signing_key.to_bytes());
        Self::sign_skill(skill, &private).expect("test skill signs");
    }

    /// Sync all registered skills to the `system:skills` named graph in oxigraph.
    /// This enables SPARQL-based tool discovery.
    pub fn sync_to_oxigraph(&self, blackboard: &Blackboard) -> Result<usize, CoreError> {
        use std::fmt::Write;
        let skills = self.list_all_skills();
        let mut sparql = String::from("PREFIX skill: <https://wildagentos.org/ontology/skill#>\n");
        for s in &skills {
            let iri = &s.skill_iri;
            let name = s.name.replace('\\', "\\\\").replace('\'', "\\'");
            let desc = s.description.replace('\\', "\\\\").replace('\'', "\\'");
            writeln!(
                sparql,
                "INSERT DATA {{ GRAPH <system:skills> {{ <{iri}> a skill:RegisteredSkill ; skill:name '{name}' ; skill:description '{desc}' ; skill:category '{cat}' ; skill:securityLevel '{sec}' . }} }}",
                iri = iri,
                name = name,
                desc = desc,
                cat = s.category,
                sec = s.security_level,
            ).ok();
        }
        if !skills.is_empty() {
            blackboard.sparql_update(&sparql)?;
        }
        Ok(skills.len())
    }

    /// SPARQL-based tool discovery against `system:skills` named graph.
    /// Falls back to in-memory search if blackboard is None.
    pub fn sparql_search_skills(
        &self,
        blackboard: &Blackboard,
        query: &str,
        limit: usize,
    ) -> Result<Vec<SkillMeta>, CoreError> {
        let safe_query = query.replace('\'', "\\'");
        let sparql = format!(
            "PREFIX skill: <https://wildagentos.org/ontology/skill#>
             SELECT ?iri ?name ?desc ?cat ?sec WHERE {{
               GRAPH <system:skills> {{
                 ?iri a skill:RegisteredSkill ;
                      skill:name ?name ;
                      skill:description ?desc ;
                      skill:category ?cat ;
                      skill:securityLevel ?sec .
                 FILTER(CONTAINS(LCASE(?name), '{q}') || CONTAINS(LCASE(?desc), '{q}') || CONTAINS(LCASE(?cat), '{q}'))
               }}
             }} LIMIT {limit}",
            q = safe_query.to_lowercase(),
            limit = limit
        );
        let results = blackboard.query(&sparql)?;
        let mut metas = Vec::new();
        for row in &results {
            if let (Some(iri), Some(_name)) = (
                row.get("iri").and_then(|v| v.as_str()),
                row.get("name").and_then(|v| v.as_str()),
            ) {
                // Get from cache for complete metadata
                if let Some(skill) = self.get_skill(iri) {
                    metas.push(skill);
                }
            }
        }
        Ok(metas)
    }

    /// Search skills by keyword across name, description, category, IRI
    pub fn search_skills(&self, query: &str, limit: usize) -> Vec<SkillMeta> {
        let q = query.to_lowercase();
        let mut results: Vec<SkillMeta> = self
            .list_all_skills()
            .into_iter()
            .filter(|s| {
                s.name.to_lowercase().contains(&q)
                    || s.description.to_lowercase().contains(&q)
                    || s.category.to_lowercase().contains(&q)
                    || s.skill_iri.to_lowercase().contains(&q)
            })
            .collect();
        results.truncate(limit);
        results
    }

    pub fn skill_count(&self) -> usize {
        self.skills.read().len()
    }

    /// Discover skills by semantic capability
    /// Find matching skills based on skill_types IRIs
    pub fn find_skills_by_semantic_capability(&self, capability_iri: &str) -> Vec<SkillMeta> {
        let skills = self.skills.read();
        skills
            .values()
            .filter(|cached| cached.skill_types.iter().any(|t| t == capability_iri))
            .filter_map(|cached| self.get_skill(&cached.basic.skill_iri))
            .collect()
    }

    /// Discover skills by input type
    /// Find matching skills based on input_mapping values
    pub fn find_skills_by_input_type(&self, type_iri: &str) -> Vec<SkillMeta> {
        let skills = self.skills.read();
        skills
            .values()
            .filter(|cached| cached.input_mapping.values().any(|v| v == type_iri))
            .filter_map(|cached| self.get_skill(&cached.basic.skill_iri))
            .collect()
    }

    /// Map local parameter names to unified IRIs
    /// Returns a mapped parameter dictionary with IRI keys and original parameter values
    pub fn map_input_params(
        &self,
        skill_iri: &str,
        params: &HashMap<String, serde_json::Value>,
    ) -> HashMap<String, serde_json::Value> {
        let skills = self.skills.read();
        if let Some(cached) = skills.get(skill_iri) {
            params
                .iter()
                .filter_map(|(key, value)| {
                    cached
                        .input_mapping
                        .get(key)
                        .map(|iri| (iri.clone(), value.clone()))
                })
                .collect()
        } else {
            HashMap::new()
        }
    }

    /// Convert SkillMeta to full JSON-LD format
    pub fn to_json_ld(&self, skill_iri: &str) -> Option<serde_json::Value> {
        let skill = self.get_skill(skill_iri)?;

        let mut context_map = JsonLdContext::context_value()
            .as_object()
            .cloned()
            .unwrap_or_default();
        context_map.insert(
            "schema".to_string(),
            serde_json::json!("https://wildagentos.org/ontology/schema#"),
        );

        let mut input_props = serde_json::Map::new();
        for (local_name, iri) in &skill.input_mapping {
            input_props.insert(
                local_name.clone(),
                serde_json::json!({
                    "@id": iri,
                    "@type": "schema:Parameter"
                }),
            );
        }

        let mut output_props = serde_json::Map::new();
        for (local_name, iri) in &skill.output_mapping {
            output_props.insert(
                local_name.clone(),
                serde_json::json!({
                    "@id": iri,
                    "@type": "schema:OutputField"
                }),
            );
        }

        let mut skill_types_json = vec![serde_json::json!("skill:Skill")];
        for skill_type in &skill.skill_types {
            skill_types_json.push(serde_json::Value::String(skill_type.clone()));
        }

        let mut result = serde_json::Map::new();
        result.insert(
            "@context".to_string(),
            serde_json::Value::Object(context_map),
        );
        result.insert(
            "@id".to_string(),
            serde_json::Value::String(skill.skill_iri.clone()),
        );
        result.insert(
            "@type".to_string(),
            serde_json::Value::Array(skill_types_json),
        );
        result.insert(
            "skill:name".to_string(),
            serde_json::Value::String(skill.name),
        );
        result.insert(
            "skill:description".to_string(),
            serde_json::Value::String(skill.description),
        );
        result.insert(
            "skill:version".to_string(),
            serde_json::Value::String(skill.version),
        );
        result.insert(
            "skill:category".to_string(),
            serde_json::Value::String(skill.category),
        );
        result.insert(
            "skill:securityLevel".to_string(),
            serde_json::Value::String(skill.security_level),
        );
        result.insert(
            "skill:allowedRoles".to_string(),
            serde_json::json!(skill.allowed_roles),
        );
        result.insert("skill:inputSchema".to_string(), skill.input_schema);
        result.insert("skill:outputSchema".to_string(), skill.output_schema);
        result.insert(
            "skill:inputMapping".to_string(),
            serde_json::Value::Object(input_props),
        );
        result.insert(
            "skill:outputMapping".to_string(),
            serde_json::Value::Object(output_props),
        );

        Some(serde_json::Value::Object(result))
    }
}

impl Default for SkillRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Normalize a skill IRI for kernel-namespace comparison: trim, percent-decode,
/// NFKC, and ASCII-lowercase. Used only to detect confusing variants.
fn normalize_skill_iri(skill_iri: &str) -> String {
    use unicode_normalization::UnicodeNormalization;
    let mut current = skill_iri.trim().to_string();
    for _ in 0..3 {
        let decoded = percent_decode_iri(&current);
        if decoded == current {
            break;
        }
        current = decoded;
    }
    current.nfkc().collect::<String>().to_ascii_lowercase()
}

fn percent_decode_iri(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (from_hex(bytes[i + 1]), from_hex(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn from_hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn local_publisher_private_key() -> Option<String> {
    let path = std::env::var("AGENTOS_SKILL_SIGNING_KEY_FILE").ok()?;
    let text = std::fs::read_to_string(path).ok()?;
    let key = text.lines().map(str::trim).find(|line| !line.is_empty())?;
    Some(key.to_string())
}

fn local_publisher_public_key() -> Option<String> {
    use base64::{engine::general_purpose::STANDARD as B64, Engine};
    use ed25519_dalek::SigningKey;
    let private = local_publisher_private_key()?;
    let bytes = B64.decode(private.trim()).ok()?;
    let seed: [u8; 32] = bytes.as_slice().try_into().ok()?;
    Some(B64.encode(SigningKey::from_bytes(&seed).verifying_key().to_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_skill_registry() {
        let registry = SkillRegistry::new();

        let skill = registry.get_skill("iri://skills/file_read");
        assert!(skill.is_some());

        let da_skills = registry.list_skills_for_role("DA");
        assert!(!da_skills.is_empty());
    }

    #[test]
    fn test_validate_input() {
        let registry = SkillRegistry::new();

        let valid_input = r#"{"path": "/tmp/test.txt"}"#;
        let result = registry.validate_input("iri://skills/file_read", valid_input);
        assert!(result.is_ok());

        let invalid_input = r#"{}"#;
        let result = registry.validate_input("iri://skills/file_read", invalid_input);
        assert!(result.is_err());
    }

    #[test]
    fn test_progressive_disclosure() {
        let registry = SkillRegistry::new();

        let basic = registry.get_skill_basic("iri://skills/file_read");
        assert!(basic.is_some());

        let schema = registry.get_skill_schema("iri://skills/file_read");
        assert!(schema.is_some());

        let full = registry.get_skill_full("iri://skills/file_read");
        assert!(full.is_some());
    }

    #[test]
    fn test_list_basic() {
        let registry = SkillRegistry::new();

        let basics = registry.list_skills_basic();
        assert!(!basics.is_empty());

        for basic in basics {
            assert!(!basic.skill_iri.is_empty());
            assert!(!basic.name.is_empty());
        }
    }

    #[test]
    fn test_jsonld_schema_conversion() {
        let jsonld_schema = serde_json::json!({
            "@type": "skill:InputSchema",
            "skill:properties": {
                "path": {
                    "@id": "skill:path",
                    "@type": "skill:Property",
                    "skill:type": "string",
                    "skill:description": "File path to read",
                    "skill:required": true
                },
                "encoding": {
                    "@id": "skill:encoding",
                    "@type": "skill:Property",
                    "skill:type": "string",
                    "skill:description": "File encoding",
                    "skill:default": "utf-8"
                }
            },
            "skill:required": ["path"]
        });

        let converted = SkillRegistry::convert_jsonld_schema_to_jsonschema(&jsonld_schema);

        assert_eq!(
            converted.get("type").and_then(|t| t.as_str()),
            Some("object")
        );
        assert!(converted.get("properties").is_some());
        assert!(converted.get("required").is_some());

        let props = converted.get("properties").unwrap().as_object().unwrap();
        assert!(props.contains_key("path"));
        assert!(props.contains_key("encoding"));

        let path_prop = props.get("path").unwrap().as_object().unwrap();
        assert_eq!(
            path_prop.get("type").and_then(|t| t.as_str()),
            Some("string")
        );
        assert_eq!(
            path_prop.get("description").and_then(|d| d.as_str()),
            Some("File path to read")
        );

        let encoding_prop = props.get("encoding").unwrap().as_object().unwrap();
        assert_eq!(
            encoding_prop.get("default").and_then(|d| d.as_str()),
            Some("utf-8")
        );
    }

    #[test]
    fn test_semantic_capability_discovery() {
        let registry = SkillRegistry::new();

        let file_ops =
            registry.find_skills_by_semantic_capability("iri://skill-types/FileOperation");
        assert_eq!(file_ops.len(), 2);
        assert!(file_ops.iter().any(|s| s.name == "file_read"));
        assert!(file_ops.iter().any(|s| s.name == "file_write"));

        let ai_ops = registry.find_skills_by_semantic_capability("iri://skill-types/AIOperation");
        assert_eq!(ai_ops.len(), 1);
        assert_eq!(ai_ops[0].name, "llm_chat");

        let non_existent =
            registry.find_skills_by_semantic_capability("iri://skill-types/NonExistent");
        assert!(non_existent.is_empty());
    }

    #[test]
    fn test_input_type_discovery() {
        let registry = SkillRegistry::new();

        let path_input_skills = registry.find_skills_by_input_type("iri://schema/file/path");
        assert_eq!(path_input_skills.len(), 2);
        assert!(path_input_skills.iter().any(|s| s.name == "file_read"));
        assert!(path_input_skills.iter().any(|s| s.name == "file_write"));

        let url_input_skills = registry.find_skills_by_input_type("iri://schema/http/url");
        assert_eq!(url_input_skills.len(), 1);
        assert_eq!(url_input_skills[0].name, "http_request");

        let code_input_skills = registry.find_skills_by_input_type("iri://schema/code/source-code");
        assert_eq!(code_input_skills.len(), 1);
        assert_eq!(code_input_skills[0].name, "code_execute");
    }

    #[test]
    fn test_map_input_params() {
        let registry = SkillRegistry::new();

        let mut params = HashMap::new();
        params.insert("path".to_string(), serde_json::json!("/tmp/test.txt"));
        params.insert("encoding".to_string(), serde_json::json!("utf-8"));
        params.insert("unknown_param".to_string(), serde_json::json!("value"));

        let mapped = registry.map_input_params("iri://skills/file_read", &params);

        assert_eq!(mapped.len(), 2);
        assert_eq!(
            mapped.get("iri://schema/file/path"),
            Some(&serde_json::json!("/tmp/test.txt"))
        );
        assert_eq!(
            mapped.get("iri://schema/file/encoding"),
            Some(&serde_json::json!("utf-8"))
        );
        assert!(!mapped.contains_key("unknown_param"));

        let empty_mapped = registry.map_input_params("iri://skills/non_existent", &params);
        assert!(empty_mapped.is_empty());
    }

    #[test]
    fn test_to_json_ld() {
        let registry = SkillRegistry::new();

        let jsonld = registry.to_json_ld("iri://skills/file_read");
        assert!(jsonld.is_some());

        let jsonld = jsonld.unwrap();
        assert_eq!(
            jsonld.get("@id").and_then(|v| v.as_str()),
            Some("iri://skills/file_read")
        );
        assert_eq!(
            jsonld.get("skill:name").and_then(|v| v.as_str()),
            Some("file_read")
        );

        let types = jsonld.get("@type").and_then(|v| v.as_array()).unwrap();
        assert!(types.contains(&serde_json::json!("skill:Skill")));
        assert!(types.contains(&serde_json::json!("iri://skill-types/FileOperation")));
        assert!(types.contains(&serde_json::json!("iri://skill-types/ReadOperation")));

        let input_mapping = jsonld
            .get("skill:inputMapping")
            .and_then(|v| v.as_object())
            .unwrap();
        assert!(input_mapping.contains_key("path"));
        assert!(input_mapping.contains_key("encoding"));

        let path_mapping = input_mapping
            .get("path")
            .and_then(|v| v.as_object())
            .unwrap();
        assert_eq!(
            path_mapping.get("@id").and_then(|v| v.as_str()),
            Some("iri://schema/file/path")
        );

        let none_jsonld = registry.to_json_ld("iri://skills/non_existent");
        assert!(none_jsonld.is_none());
    }

    #[test]
    fn test_skill_meta_fields() {
        let registry = SkillRegistry::new();

        let skill = registry.get_skill("iri://skills/file_read");
        assert!(skill.is_some());

        let skill = skill.unwrap();
        assert!(!skill.input_mapping.is_empty());
        assert!(!skill.output_mapping.is_empty());
        assert!(!skill.skill_types.is_empty());

        assert!(skill.input_mapping.contains_key("path"));
        assert!(skill.input_mapping.contains_key("encoding"));
        assert_eq!(
            skill.input_mapping.get("path"),
            Some(&"iri://schema/file/path".to_string())
        );

        assert!(skill.output_mapping.contains_key("content"));
        assert!(skill.output_mapping.contains_key("size"));

        assert!(skill
            .skill_types
            .contains(&"iri://skill-types/FileOperation".to_string()));
        assert!(skill
            .skill_types
            .contains(&"iri://skill-types/ReadOperation".to_string()));
    }

    #[test]
    fn test_parse_skill_from_jsonld_with_mappings() {
        let registry = SkillRegistry::new();

        let jsonld = serde_json::json!({
            "@id": "iri://skills/test_skill",
            "@type": ["skill:Skill", "iri://skill-types/TestOperation"],
            "skill:name": "test_skill",
            "skill:description": "A test skill",
            "skill:version": "1.0.0",
            "skill:category": "test",
            "skill:securityLevel": "normal",
            "skill:allowedRoles": ["DA"],
            "skill:inputSchema": {"type": "object"},
            "skill:outputSchema": {"type": "object"},
            "skill:inputMapping": {
                "param1": {
                    "@id": "iri://schema/test/param1",
                    "@type": "schema:Parameter"
                }
            },
            "skill:outputMapping": {
                "result": {
                    "@id": "iri://schema/test/result",
                    "@type": "schema:OutputField"
                }
            }
        });

        let skill = registry.parse_skill_from_jsonld(&jsonld);
        assert!(skill.is_ok());

        let skill = skill.unwrap();
        assert_eq!(skill.skill_iri, "iri://skills/test_skill");
        assert_eq!(skill.name, "test_skill");
        assert_eq!(skill.skill_types, vec!["iri://skill-types/TestOperation"]);
        assert_eq!(
            skill.input_mapping.get("param1"),
            Some(&"iri://schema/test/param1".to_string())
        );
        assert_eq!(
            skill.output_mapping.get("result"),
            Some(&"iri://schema/test/result".to_string())
        );
    }

    /// 用固定种子生成 Ed25519 密钥，对 payload 签名，返回 (公钥 base64, 签名 base64)。
    fn ed25519_sign(seed: u8, payload: &str) -> (String, String) {
        use base64::{engine::general_purpose::STANDARD as B64, Engine};
        use ed25519_dalek::{Signer, SigningKey};
        let sk = SigningKey::from_bytes(&[seed; 32]);
        let vk = sk.verifying_key();
        let sig = sk.sign(payload.as_bytes());
        (B64.encode(vk.to_bytes()), B64.encode(sig.to_bytes()))
    }

    fn sample_skill(sig: Option<String>) -> SkillMeta {
        SkillMeta {
            skill_iri: "skill://test/signed_demo".to_string(),
            name: "signed_demo".to_string(),
            description: "demo".to_string(),
            version: "1.0.0".to_string(),
            category: "test".to_string(),
            security_level: "normal".to_string(),
            allowed_roles: vec!["DA".to_string()],
            input_schema: serde_json::json!({"type":"object"}),
            output_schema: serde_json::json!({"type":"object"}),
            compiled_template: r#"{"x":"___"}"#.to_string(),
            signature: sig,
            signature_algorithm: Some("ed25519".to_string()),
            input_mapping: Default::default(),
            output_mapping: Default::default(),
            skill_types: Vec::new(),
        }
    }

    #[test]
    fn test_signature_unsigned() {
        let registry = SkillRegistry::new();
        let mut skill = sample_skill(None);
        skill.signature_algorithm = None;
        assert_eq!(
            registry.verify_skill_signature(&skill),
            SignatureStatus::Unsigned
        );
    }

    #[test]
    fn test_signature_no_trust_anchor() {
        let registry = SkillRegistry::new();
        registry.set_trusted_keys(Vec::new());
        let skill = sample_skill(Some("AA==".to_string()));
        assert_eq!(
            registry.verify_skill_signature(&skill),
            SignatureStatus::NoTrustAnchor
        );
    }

    #[test]
    fn default_skills_are_signed_and_published() {
        let registry = SkillRegistry::new();
        assert!(registry.trusted_key_count() >= 1);
        let skills = registry.list_all_skills();
        let defaults: Vec<_> = skills
            .iter()
            .filter(|skill| skill.skill_iri.starts_with("iri://skills/"))
            .collect();
        assert_eq!(defaults.len(), 8);
        for skill in defaults {
            assert_eq!(
                registry.verify_skill_signature(skill),
                SignatureStatus::Verified,
                "{}",
                skill.skill_iri
            );
            assert!(registry.check_signature(&skill.skill_iri));
            let (publication, published) = registry.publication_status(skill);
            assert_eq!(publication, "published");
            assert!(published);
        }
    }

    #[test]
    fn unsigned_skill_is_restricted_at_runtime() {
        let registry = SkillRegistry::new();
        let mut skill = sample_skill(None);
        skill.skill_iri = "skill://test/unsigned".into();
        skill.signature_algorithm = None;
        registry.register_skill(skill.clone());
        assert_eq!(
            registry.verify_skill_signature(&skill),
            SignatureStatus::Unsigned
        );
        assert!(!registry.check_signature(&skill.skill_iri));
        let (publication, published) = registry.publication_status(&skill);
        assert_eq!(publication, "restricted");
        assert!(!published);
    }

    #[test]
    fn test_signature_verified_and_check() {
        let registry = SkillRegistry::new();
        let payload = SkillRegistry::signing_payload(&sample_skill(None));
        let (pk, sig) = ed25519_sign(7, &payload);
        registry.add_trusted_key(pk);
        let signed = sample_skill(Some(sig));
        assert_eq!(
            registry.verify_skill_signature(&signed),
            SignatureStatus::Verified
        );
        registry.register_skill(signed);
        assert!(registry.check_signature("skill://test/signed_demo"));
    }

    #[test]
    fn test_signature_invalid_wrong_key() {
        let registry = SkillRegistry::new();
        let payload = SkillRegistry::signing_payload(&sample_skill(None));
        let (_pk, sig) = ed25519_sign(7, &payload);
        let (other_pk, _) = ed25519_sign(9, &payload);
        registry.add_trusted_key(other_pk);
        let signed = sample_skill(Some(sig));
        assert_eq!(
            registry.verify_skill_signature(&signed),
            SignatureStatus::Invalid
        );
        registry.register_skill(signed);
        assert!(!registry.check_signature("skill://test/signed_demo"));
    }

    #[test]
    fn tenant_key_cannot_verify_or_sign_builtin_skill() {
        let registry = SkillRegistry::new();
        let mut skill = registry
            .get_skill("iri://skills/file_read")
            .expect("default skill");
        let payload = SkillRegistry::signing_payload(&skill);
        let (pk, sig) = ed25519_sign(7, &payload);
        registry.add_trusted_key(pk);
        skill.signature = Some(sig);
        skill.signature_algorithm = Some("ed25519".into());
        assert_eq!(
            registry.verify_skill_signature(&skill),
            SignatureStatus::Invalid
        );
        registry.register_skill(skill);
        assert!(!registry.check_signature("iri://skills/file_read"));

        let _lock = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let key_path = dir.path().join("publisher.key");
        use base64::{engine::general_purpose::STANDARD as B64, Engine};
        use ed25519_dalek::SigningKey;
        let signing_key = SigningKey::from_bytes(&[42u8; 32]);
        std::fs::write(
            &key_path,
            format!("{}\n", B64.encode(signing_key.to_bytes())),
        )
        .unwrap();
        let previous = std::env::var_os("AGENTOS_SKILL_SIGNING_KEY_FILE");
        std::env::set_var("AGENTOS_SKILL_SIGNING_KEY_FILE", &key_path);

        let mut unsigned = registry
            .get_skill("iri://skills/file_write")
            .expect("default skill");
        unsigned.signature = None;
        unsigned.signature_algorithm = None;
        registry.prepare_admission_signature(&mut unsigned);
        assert!(unsigned.signature.is_none());

        let mut tenant = sample_skill(None);
        tenant.signature = None;
        tenant.signature_algorithm = None;
        registry.prepare_admission_signature(&mut tenant);
        assert!(tenant.signature.is_some());
        registry.add_trusted_key(B64.encode(signing_key.verifying_key().to_bytes()));
        assert_eq!(
            registry.verify_skill_signature(&tenant),
            SignatureStatus::Verified
        );

        match previous {
            Some(value) => std::env::set_var("AGENTOS_SKILL_SIGNING_KEY_FILE", value),
            None => std::env::remove_var("AGENTOS_SKILL_SIGNING_KEY_FILE"),
        }
    }

    #[test]
    fn same_name_skills_all_require_verified_signatures() {
        let registry = SkillRegistry::new();
        let mut verified = sample_skill(None);
        verified.skill_iri = "skill://test/weather-a".into();
        verified.name = "weather".into();
        SkillRegistry::sign_skill_for_test(&registry, &mut verified);
        registry.register_skill(verified);

        let mut unsigned = sample_skill(None);
        unsigned.skill_iri = "skill://test/weather-b".into();
        unsigned.name = "weather".into();
        unsigned.signature = None;
        unsigned.signature_algorithm = None;
        registry.register_skill(unsigned);

        let iris = registry.skill_iris_for_call("weather");
        assert_eq!(iris.len(), 2, "{iris:?}");
        assert_eq!(
            registry.unverified_skill_iri_for_call("weather").as_deref(),
            Some("skill://test/weather-b")
        );
        assert!(registry.check_signature("skill://test/weather-a"));
        assert!(!registry.check_signature("skill://test/weather-b"));
    }

    #[test]
    fn confusable_kernel_iri_variants_are_rejected_and_tenant_iris_are_kept() {
        assert!(SkillRegistry::is_canonical_kernel_skill_iri(
            "iri://skills/file_read"
        ));
        assert!(!SkillRegistry::is_confusable_kernel_skill_iri(
            "iri://skills/file_read"
        ));
        for variant in [
            "IRI://skills/file_read",
            "iri://Skills/file_read",
            " iri://skills/file_read",
            "iri://skills%2Ffile_read",
            "%69ri://skills/file_read",
            "iri://skills/file_read ",
        ] {
            assert!(
                SkillRegistry::is_confusable_kernel_skill_iri(variant),
                "{variant}"
            );
        }
        assert!(!SkillRegistry::is_confusable_kernel_skill_iri(
            "skill://tenant-a/weather"
        ));
        assert!(!SkillRegistry::is_kernel_skill_iri(
            "skill://tenant-a/weather"
        ));
        assert!(!SkillRegistry::is_confusable_kernel_skill_iri(
            "iri://skills/test_skill"
        ));

        let registry = SkillRegistry::new();
        let mut variant = sample_skill(None);
        variant.skill_iri = "IRI://skills/file_read".into();
        registry.register_skill(variant);
        assert!(registry.get_skill("IRI://skills/file_read").is_none());
        assert!(registry.get_skill("iri://skills/file_read").is_some());

        let mut tenant = sample_skill(None);
        tenant.skill_iri = "skill://tenant-a/weather".into();
        SkillRegistry::sign_skill_for_test(&registry, &mut tenant);
        registry.register_skill(tenant);
        assert!(registry.check_signature("skill://tenant-a/weather"));
    }

    #[test]
    fn env_and_file_trust_keys_cannot_verify_or_sign_builtin_skills() {
        let _lock = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempfile::tempdir().unwrap();
        use base64::{engine::general_purpose::STANDARD as B64, Engine};
        use ed25519_dalek::SigningKey;
        let signing_key = SigningKey::from_bytes(&[7u8; 32]);
        let public = B64.encode(signing_key.verifying_key().to_bytes());
        let pub_path = dir.path().join("publisher.pub");
        std::fs::write(&pub_path, format!("{public}\n")).unwrap();
        let key_path = dir.path().join("publisher.key");
        std::fs::write(
            &key_path,
            format!("{}\n", B64.encode(signing_key.to_bytes())),
        )
        .unwrap();

        let previous_keys = std::env::var_os("AGENTOS_SKILL_TRUSTED_KEYS");
        let previous_file = std::env::var_os("AGENTOS_SKILL_TRUSTED_KEYS_FILE");
        let previous_sign = std::env::var_os("AGENTOS_SKILL_SIGNING_KEY_FILE");
        std::env::set_var("AGENTOS_SKILL_TRUSTED_KEYS", &public);
        std::env::set_var("AGENTOS_SKILL_TRUSTED_KEYS_FILE", &pub_path);
        std::env::set_var("AGENTOS_SKILL_SIGNING_KEY_FILE", &key_path);

        let registry = SkillRegistry::new();
        let mut builtin = registry
            .get_skill("iri://skills/file_read")
            .expect("default skill");
        let payload = SkillRegistry::signing_payload(&builtin);
        let signature = {
            use ed25519_dalek::Signer;
            B64.encode(signing_key.sign(payload.as_bytes()).to_bytes())
        };
        builtin.signature = Some(signature);
        builtin.signature_algorithm = Some("ed25519".into());
        assert_eq!(
            registry.verify_skill_signature(&builtin),
            SignatureStatus::Invalid
        );

        let mut unsigned = registry
            .get_skill("iri://skills/file_write")
            .expect("default skill");
        unsigned.signature = None;
        unsigned.signature_algorithm = None;
        registry.prepare_admission_signature(&mut unsigned);
        assert!(unsigned.signature.is_none());

        let mut tenant = sample_skill(None);
        tenant.signature = None;
        tenant.signature_algorithm = None;
        registry.prepare_admission_signature(&mut tenant);
        assert_eq!(
            registry.verify_skill_signature(&tenant),
            SignatureStatus::Verified
        );

        match previous_keys {
            Some(value) => std::env::set_var("AGENTOS_SKILL_TRUSTED_KEYS", value),
            None => std::env::remove_var("AGENTOS_SKILL_TRUSTED_KEYS"),
        }
        match previous_file {
            Some(value) => std::env::set_var("AGENTOS_SKILL_TRUSTED_KEYS_FILE", value),
            None => std::env::remove_var("AGENTOS_SKILL_TRUSTED_KEYS_FILE"),
        }
        match previous_sign {
            Some(value) => std::env::set_var("AGENTOS_SKILL_SIGNING_KEY_FILE", value),
            None => std::env::remove_var("AGENTOS_SKILL_SIGNING_KEY_FILE"),
        }
    }

    #[test]
    fn test_signature_invalid_tampered_payload() {
        let registry = SkillRegistry::new();
        let payload = SkillRegistry::signing_payload(&sample_skill(None));
        let (pk, sig) = ed25519_sign(7, &payload);
        registry.add_trusted_key(pk);
        let mut tampered = sample_skill(Some(sig));
        tampered.compiled_template = r#"{"x":"HACKED"}"#.to_string();
        assert_eq!(
            registry.verify_skill_signature(&tampered),
            SignatureStatus::Invalid
        );
    }
}
