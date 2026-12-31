//! Deterministic resolution of `agent_id@revision` into pinned hashes.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{canonical_json, sha256_hex};

pub const RESOLUTION_SCHEMA: &str = "agentos.dev/skill-resolution/v1";

/// One skill pin recorded on a resolution manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillPin {
    pub iri: String,
    pub version: String,
    pub content_sha256: String,
    pub resolved: bool,
}

/// One knowledge-pack / ontology pin.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackPin {
    pub id: String,
    pub version: String,
    pub content_sha256: String,
    pub resolved: bool,
}

/// Explainable record of what an invocation actually pinned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolutionManifest {
    pub schema: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_revision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub skills: Vec<SkillPin>,
    pub knowledge_packs: Vec<PackPin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ontology_sha256: Option<String>,
    pub warnings: Vec<String>,
    pub resolution_sha256: String,
}

/// Inputs for [`resolve_invocation`]. Lookups are injected so HTTP handlers
/// can use the live registries without this module depending on AppState.
pub struct ResolveRequest<'a> {
    pub agent_id: Option<&'a str>,
    pub agent_revision: Option<&'a str>,
    pub system_prompt: Option<&'a str>,
    pub model: Option<&'a str>,
    pub skill_iris: &'a [String],
    pub knowledge_pack_ids: &'a [String],
    pub skills_from_revision: bool,
}

/// Resolve pins in sorted order so the same inputs always produce the same
/// manifest and `resolution_sha256`.
pub fn resolve_invocation(
    request: &ResolveRequest<'_>,
    lookup_skill: impl Fn(&str) -> Option<(String, String)>,
    lookup_pack: impl Fn(&str) -> Option<(String, String)>,
) -> Result<ResolutionManifest, String> {
    let mut warnings = Vec::new();
    if request.agent_id.is_some() && !request.skills_from_revision {
        warnings.push(
            "agent revision has no skill snapshot; resolved the agent's current skill list".into(),
        );
    }

    let mut skill_iris = request.skill_iris.to_vec();
    skill_iris.sort();
    skill_iris.dedup();
    let mut skills = Vec::new();
    for iri in skill_iris {
        match lookup_skill(&iri) {
            Some((version, content_sha256)) => skills.push(SkillPin {
                iri,
                version,
                content_sha256,
                resolved: true,
            }),
            None => {
                warnings.push(format!("skill `{iri}` is not registered in this process"));
                skills.push(SkillPin {
                    iri: iri.clone(),
                    version: String::new(),
                    content_sha256: sha256_hex(iri.as_bytes()),
                    resolved: false,
                });
            }
        }
    }

    let mut pack_ids = request.knowledge_pack_ids.to_vec();
    pack_ids.sort();
    pack_ids.dedup();
    let mut knowledge_packs = Vec::new();
    for id in pack_ids {
        match lookup_pack(&id) {
            Some((version, content_sha256)) => knowledge_packs.push(PackPin {
                id,
                version,
                content_sha256,
                resolved: true,
            }),
            None => {
                warnings.push(format!(
                    "knowledge pack `{id}` is not registered in this process"
                ));
                knowledge_packs.push(PackPin {
                    id: id.clone(),
                    version: String::new(),
                    content_sha256: sha256_hex(id.as_bytes()),
                    resolved: false,
                });
            }
        }
    }

    let ontology_sha256 = if knowledge_packs.is_empty() {
        None
    } else {
        let value = serde_json::to_value(&knowledge_packs).map_err(|e| e.to_string())?;
        Some(sha256_hex(&canonical_json(&value)?))
    };

    let prompt_sha256 = request
        .system_prompt
        .map(|prompt| sha256_hex(prompt.as_bytes()));

    let mut manifest = ResolutionManifest {
        schema: RESOLUTION_SCHEMA.to_string(),
        agent_id: request.agent_id.map(str::to_string),
        agent_revision: request.agent_revision.map(str::to_string),
        prompt_sha256,
        model: request.model.map(str::to_string),
        skills,
        knowledge_packs,
        ontology_sha256,
        warnings,
        resolution_sha256: String::new(),
    };
    manifest.resolution_sha256 = resolution_digest(&manifest)?;
    Ok(manifest)
}

fn resolution_digest(manifest: &ResolutionManifest) -> Result<String, String> {
    let mut value = serde_json::to_value(manifest).map_err(|e| e.to_string())?;
    if let Value::Object(map) = &mut value {
        map.remove("resolution_sha256");
    }
    Ok(sha256_hex(&canonical_json(&value)?))
}

/// Hash a registered skill's identity-bearing fields.
pub fn skill_content_sha256(
    iri: &str,
    version: &str,
    compiled_template: &str,
    input_schema: &Value,
    output_schema: &Value,
) -> Result<String, String> {
    let value = serde_json::json!({
        "iri": iri,
        "version": version,
        "compiled_template": compiled_template,
        "input_schema": input_schema,
        "output_schema": output_schema,
    });
    Ok(sha256_hex(&canonical_json(&value)?))
}

/// Hash a knowledge-pack catalog record.
pub fn pack_content_sha256(pack: &Value) -> Result<String, String> {
    Ok(sha256_hex(&canonical_json(pack)?))
}
