//! Skill package manifest: SemVer, dependencies, capabilities, schemas.

use std::path::{Component, Path};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::yaml::parse_yaml;

pub const PACKAGE_SCHEMA_V1: &str = "agentos.dev/skill-package/v1";
pub const PACKAGE_SCHEMA_V2: &str = "agentos.dev/skill-package/v2";

/// One exact dependency pin. Ranges are rejected so resolution stays deterministic.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillDependency {
    pub iri: String,
    pub version: String,
}

/// Fully parsed Skill package document.
#[derive(Debug, Clone, PartialEq)]
pub struct SkillPackageDocument {
    pub schema: String,
    pub iri: String,
    pub name: String,
    pub version: String,
    pub description: String,
    pub side_effect_level: String,
    pub visibility: String,
    pub entrypoint: String,
    pub golden_input: String,
    pub golden_output: String,
    pub golden_input_sha256: Option<String>,
    pub golden_output_sha256: Option<String>,
    pub judge_rules: Option<String>,
    pub lockfile: String,
    pub signature_file: Option<String>,
    pub capabilities: Vec<String>,
    pub permissions: Vec<String>,
    pub allowed_roles: Vec<String>,
    pub dependencies: Vec<SkillDependency>,
    pub input_schema: Option<Value>,
    pub output_schema: Option<Value>,
    pub warnings: Vec<String>,
    pub raw: Value,
}

impl SkillPackageDocument {
    pub fn parse(yaml: &str) -> Result<Self, String> {
        let raw = parse_yaml(yaml)?;
        Self::from_value(raw)
    }

    pub fn from_value(raw: Value) -> Result<Self, String> {
        let mut warnings = Vec::new();
        let package = raw
            .get("package")
            .ok_or_else(|| "skill.yaml missing package section".to_string())?;
        let schema = string_field(package, "schema")
            .ok_or_else(|| "skill.yaml missing package.schema".to_string())?;
        if schema != PACKAGE_SCHEMA_V1 && schema != PACKAGE_SCHEMA_V2 {
            return Err(format!("unsupported package.schema: {schema}"));
        }
        let side_effect_level = string_field(package, "side_effect_level")
            .ok_or_else(|| "skill.yaml missing package.side_effect_level".to_string())?;
        if !matches!(
            side_effect_level.as_str(),
            "none" | "read" | "write" | "execute"
        ) {
            return Err(format!(
                "invalid package.side_effect_level: {side_effect_level}"
            ));
        }
        let visibility = string_field(package, "visibility")
            .ok_or_else(|| "skill.yaml missing package.visibility".to_string())?;
        if !matches!(visibility.as_str(), "system" | "tenant" | "session") {
            return Err(format!("invalid package.visibility: {visibility}"));
        }

        let metadata = raw.get("metadata").cloned().unwrap_or(Value::Null);
        let spec = raw.get("spec").cloned().unwrap_or(Value::Null);

        let iri = string_field(&metadata, "iri")
            .or_else(|| string_field(&raw, "iri"))
            .unwrap_or_default();
        let name = string_field(&metadata, "name")
            .or_else(|| string_field(&raw, "name"))
            .unwrap_or_default();
        let version = string_field(&metadata, "version")
            .or_else(|| string_field(&raw, "version"))
            .unwrap_or_default();
        let description = string_field(&spec, "description")
            .or_else(|| string_field(&raw, "description"))
            .unwrap_or_default();

        if iri.is_empty() {
            warnings.push("metadata.iri is missing".into());
        }
        if name.is_empty() {
            warnings.push("metadata.name is missing".into());
        }
        if version.is_empty() {
            if schema == PACKAGE_SCHEMA_V2 {
                return Err(
                    "package v2 requires metadata.version as SemVer MAJOR.MINOR.PATCH".into(),
                );
            }
            warnings
                .push("metadata.version is missing; add a SemVer MAJOR.MINOR.PATCH version".into());
        } else if !is_semver(&version) {
            if schema == PACKAGE_SCHEMA_V2 {
                return Err(format!(
                    "metadata.version `{version}` is not SemVer MAJOR.MINOR.PATCH"
                ));
            }
            warnings.push(format!(
                "metadata.version `{version}` is not SemVer MAJOR.MINOR.PATCH"
            ));
        }

        let capabilities = string_list(
            spec.get("capabilities")
                .or_else(|| package.get("capabilities")),
        );
        let permissions = string_list(
            spec.get("permissions")
                .or_else(|| package.get("permissions")),
        );
        let allowed_roles = string_list(
            spec.get("allowed_roles")
                .or_else(|| metadata.get("allowed_roles")),
        );
        if capabilities.is_empty() {
            if schema == PACKAGE_SCHEMA_V2 {
                return Err(
                    "package v2 requires spec.capabilities (use [\"none\"] when the Skill needs no capability)"
                        .into(),
                );
            }
            warnings.push("spec.capabilities is missing".into());
        }
        if permissions.is_empty() {
            if schema == PACKAGE_SCHEMA_V2 {
                return Err(
                    "package v2 requires spec.permissions (use [\"none\"] when the Skill needs no extra permission)"
                        .into(),
                );
            }
            warnings.push("spec.permissions is missing".into());
        }

        let dependencies = parse_dependencies(
            spec.get("dependencies")
                .or_else(|| package.get("dependencies")),
        )?;
        if spec.get("dependencies").is_none() && package.get("dependencies").is_none() {
            if schema == PACKAGE_SCHEMA_V2 {
                warnings.push("spec.dependencies omitted; treating as an empty list".into());
            } else {
                warnings.push("spec.dependencies is missing".into());
            }
        }

        let input_schema = schema_value(
            spec.get("input_schema")
                .or_else(|| package.get("input_schema")),
        );
        let output_schema = schema_value(
            spec.get("output_schema")
                .or_else(|| package.get("output_schema")),
        );
        if input_schema.is_none() {
            if schema == PACKAGE_SCHEMA_V2 {
                return Err("package v2 requires spec.input_schema".into());
            }
            warnings.push("spec.input_schema is missing".into());
        }
        if output_schema.is_none() {
            if schema == PACKAGE_SCHEMA_V2 {
                return Err("package v2 requires spec.output_schema".into());
            }
            warnings.push("spec.output_schema is missing".into());
        }

        let entrypoint = string_field(package, "entrypoint").unwrap_or_else(|| "SKILL.md".into());
        let golden_input = string_field(package, "golden_input")
            .unwrap_or_else(|| "tests/golden-input.json".into());
        let golden_output = string_field(package, "golden_output")
            .unwrap_or_else(|| "tests/golden-output.json".into());
        let lockfile =
            string_field(package, "lockfile").unwrap_or_else(|| super::LOCKFILE_NAME.to_string());
        let signature_file = string_field(package, "signature");

        for (label, path) in [
            ("package.entrypoint", entrypoint.as_str()),
            ("package.golden_input", golden_input.as_str()),
            ("package.golden_output", golden_output.as_str()),
            ("package.lockfile", lockfile.as_str()),
        ] {
            validate_relative_path(label, path)?;
        }
        if let Some(sig) = &signature_file {
            validate_relative_path("package.signature", sig)?;
        }
        if let Some(rules) = string_field(package, "judge_rules") {
            validate_relative_path("package.judge_rules", &rules)?;
        }

        if schema == PACKAGE_SCHEMA_V1 {
            warnings.push(
                "package.schema is v1; run the skill-package migration to add lockfile and declared fields"
                    .into(),
            );
        }

        Ok(Self {
            schema,
            iri,
            name,
            version,
            description,
            side_effect_level,
            visibility,
            entrypoint,
            golden_input,
            golden_output,
            golden_input_sha256: string_field(package, "golden_input_sha256"),
            golden_output_sha256: string_field(package, "golden_output_sha256"),
            judge_rules: string_field(package, "judge_rules"),
            lockfile,
            signature_file,
            capabilities,
            permissions,
            allowed_roles,
            dependencies,
            input_schema,
            output_schema,
            warnings,
            raw,
        })
    }

    pub fn is_v2(&self) -> bool {
        self.schema == PACKAGE_SCHEMA_V2
    }
}

pub fn is_semver(version: &str) -> bool {
    let parts: Vec<&str> = version.split('.').collect();
    if parts.len() != 3 {
        return false;
    }
    parts.iter().all(|part| {
        !part.is_empty()
            && part.bytes().all(|b| b.is_ascii_digit())
            && (part == &"0" || !part.starts_with('0'))
    })
}

pub fn validate_relative_path(label: &str, path: &str) -> Result<(), String> {
    if path.trim().is_empty() {
        return Err(format!("{label} is empty"));
    }
    let path = Path::new(path);
    if path.is_absolute() {
        return Err(format!("{label} must be a relative path"));
    }
    for component in path.components() {
        match component {
            Component::Normal(_) | Component::CurDir => {}
            Component::ParentDir => {
                return Err(format!("{label} must not contain `..`"));
            }
            Component::RootDir | Component::Prefix(_) => {
                return Err(format!("{label} must be a relative path"));
            }
        }
    }
    Ok(())
}

fn string_field(value: &Value, key: &str) -> Option<String> {
    value.get(key).and_then(|v| match v {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    })
}

fn string_list(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|item| item.as_str().map(|s| s.trim().to_string()))
            .filter(|s| !s.is_empty())
            .collect(),
        Some(Value::String(s)) if !s.trim().is_empty() => vec![s.trim().to_string()],
        _ => Vec::new(),
    }
}

fn schema_value(value: Option<&Value>) -> Option<Value> {
    match value {
        Some(Value::Object(_)) => value.cloned(),
        Some(Value::String(s)) => serde_json::from_str(s).ok(),
        _ => None,
    }
}

fn parse_dependencies(value: Option<&Value>) -> Result<Vec<SkillDependency>, String> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let Value::Array(items) = value else {
        return Err("spec.dependencies must be a list of {iri, version} pins".into());
    };
    let mut out = Vec::new();
    for (i, item) in items.iter().enumerate() {
        let iri = item
            .get("iri")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| format!("spec.dependencies[{i}] is missing iri"))?;
        let version = item
            .get("version")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| format!("spec.dependencies[{i}] is missing version"))?;
        if !is_semver(version) {
            return Err(format!(
                "spec.dependencies[{i}].version `{version}` must be exact SemVer MAJOR.MINOR.PATCH"
            ));
        }
        out.push(SkillDependency {
            iri: iri.to_string(),
            version: version.to_string(),
        });
    }
    out.sort_by(|a, b| a.iri.cmp(&b.iri).then(a.version.cmp(&b.version)));
    Ok(out)
}
