//! Upgrade a v1 Skill package to the v2 manifest and write a lockfile.

use std::path::Path;

use serde_json::{json, Value};

use super::lockfile::SkillLockfile;
use super::manifest::{is_semver, SkillPackageDocument, PACKAGE_SCHEMA_V1, PACKAGE_SCHEMA_V2};
use super::sha256_hex;
use super::verify::pack_skill_dir;

/// Add missing rigorous fields and write `skill.lock.json`.
pub fn migrate_skill_dir(dir: &Path) -> Result<SkillPackageDocument, String> {
    let yaml_path = dir.join("skill.yaml");
    let yaml = std::fs::read_to_string(&yaml_path)
        .map_err(|_| format!("{} is missing readable skill.yaml", dir.display()))?;
    let doc = SkillPackageDocument::parse(&yaml)?;

    let mut raw = doc.raw.clone();
    ensure_object(&mut raw, "metadata");
    ensure_object(&mut raw, "spec");
    ensure_object(&mut raw, "package");

    if raw["metadata"]
        .get("iri")
        .and_then(Value::as_str)
        .unwrap_or("")
        .is_empty()
    {
        return Err("cannot migrate: metadata.iri is required".into());
    }
    if raw["metadata"]
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .is_empty()
    {
        return Err("cannot migrate: metadata.name is required".into());
    }

    let version = raw["metadata"]
        .get("version")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if !is_semver(&version) {
        raw["metadata"]["version"] = json!("1.0.0");
    }

    if raw["spec"].get("capabilities").is_none() {
        raw["spec"]["capabilities"] = json!(["none"]);
    }
    if raw["spec"].get("permissions").is_none() {
        raw["spec"]["permissions"] = json!(["none"]);
    }
    if raw["spec"].get("dependencies").is_none() {
        raw["spec"]["dependencies"] = json!([]);
    }
    if raw["spec"].get("allowed_roles").is_none() {
        raw["spec"]["allowed_roles"] = json!(["DA"]);
    }

    if raw["spec"].get("input_schema").is_none() {
        raw["spec"]["input_schema"] = infer_schema(dir, &doc.golden_input);
    }
    if raw["spec"].get("output_schema").is_none() {
        raw["spec"]["output_schema"] = infer_schema(dir, &doc.golden_output);
    }

    raw["package"]["schema"] = json!(PACKAGE_SCHEMA_V2);
    raw["package"]["lockfile"] = json!(super::LOCKFILE_NAME);
    if raw["package"].get("entrypoint").is_none() {
        raw["package"]["entrypoint"] = json!("SKILL.md");
    }
    if raw["package"].get("golden_input").is_none() {
        raw["package"]["golden_input"] = json!("tests/golden-input.json");
    }
    if raw["package"].get("golden_output").is_none() {
        raw["package"]["golden_output"] = json!("tests/golden-output.json");
    }

    refresh_golden_digest(dir, &mut raw, "golden_input", "golden_input_sha256")?;
    refresh_golden_digest(dir, &mut raw, "golden_output", "golden_output_sha256")?;

    let rendered = render_skill_yaml(&raw)?;
    std::fs::write(&yaml_path, rendered).map_err(|e| format!("cannot write skill.yaml: {e}"))?;
    pack_skill_dir(dir)?;
    let updated = std::fs::read_to_string(&yaml_path)
        .map_err(|e| format!("migrated skill.yaml cannot be read: {e}"))?;
    SkillPackageDocument::parse(&updated)
}

/// Migrate every subdirectory that contains `skill.yaml`.
pub fn migrate_tree(root: &Path) -> Result<Vec<String>, String> {
    let mut migrated = Vec::new();
    if root.join("skill.yaml").is_file() {
        migrate_skill_dir(root)?;
        migrated.push(root.display().to_string());
        return Ok(migrated);
    }
    let entries =
        std::fs::read_dir(root).map_err(|e| format!("cannot read {}: {e}", root.display()))?;
    let mut dirs: Vec<_> = entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    dirs.sort();
    for dir in dirs {
        if dir.join("skill.yaml").is_file() {
            migrate_skill_dir(&dir)?;
            migrated.push(dir.display().to_string());
        }
    }
    Ok(migrated)
}

fn ensure_object(raw: &mut Value, key: &str) {
    if !raw.get(key).map(Value::is_object).unwrap_or(false) {
        raw[key] = json!({});
    }
}

fn infer_schema(dir: &Path, fixture: &str) -> Value {
    let path = dir.join(fixture);
    let Ok(bytes) = std::fs::read(&path) else {
        return json!({"type": "object"});
    };
    let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
        return json!({"type": "object"});
    };
    match value {
        Value::Object(map) => {
            let mut required: Vec<String> = map.keys().cloned().collect();
            required.sort();
            let mut properties = serde_json::Map::new();
            for key in &required {
                properties.insert(key.clone(), json!({}));
            }
            json!({
                "type": "object",
                "required": required,
                "properties": properties,
            })
        }
        _ => json!({}),
    }
}

fn refresh_golden_digest(
    dir: &Path,
    raw: &mut Value,
    path_key: &str,
    digest_key: &str,
) -> Result<(), String> {
    let rel = raw["package"]
        .get(path_key)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if rel.is_empty() {
        return Err(format!("package.{path_key} is missing"));
    }
    let bytes = std::fs::read(dir.join(&rel))
        .map_err(|e| format!("cannot read {rel} while migrating: {e}"))?;
    raw["package"][digest_key] = json!(sha256_hex(&bytes));
    Ok(())
}

fn render_skill_yaml(raw: &Value) -> Result<String, String> {
    let metadata = &raw["metadata"];
    let spec = &raw["spec"];
    let package = &raw["package"];
    let mut out = String::new();
    out.push_str("# skill.yaml — migrated to agentos.dev/skill-package/v2\n");
    out.push_str("apiVersion: agentos.dev/v1\n");
    out.push_str("kind: Skill\n");
    out.push_str("metadata:\n");
    write_scalar(&mut out, 2, "iri", metadata.get("iri"));
    write_scalar(&mut out, 2, "name", metadata.get("name"));
    write_scalar(&mut out, 2, "version", metadata.get("version"));
    if let Some(category) = metadata.get("category") {
        write_scalar(&mut out, 2, "category", Some(category));
    }
    out.push_str("spec:\n");
    write_scalar(&mut out, 2, "description", spec.get("description"));
    write_json_field(&mut out, 2, "allowed_roles", spec.get("allowed_roles"));
    write_json_field(&mut out, 2, "capabilities", spec.get("capabilities"));
    write_json_field(&mut out, 2, "permissions", spec.get("permissions"));
    write_json_field(&mut out, 2, "dependencies", spec.get("dependencies"));
    write_json_field(&mut out, 2, "input_schema", spec.get("input_schema"));
    write_json_field(&mut out, 2, "output_schema", spec.get("output_schema"));
    out.push_str("package:\n");
    write_scalar(&mut out, 2, "schema", package.get("schema"));
    write_scalar(
        &mut out,
        2,
        "side_effect_level",
        package.get("side_effect_level"),
    );
    write_scalar(&mut out, 2, "visibility", package.get("visibility"));
    write_scalar(&mut out, 2, "entrypoint", package.get("entrypoint"));
    write_scalar(&mut out, 2, "golden_input", package.get("golden_input"));
    write_scalar(&mut out, 2, "golden_output", package.get("golden_output"));
    write_scalar(
        &mut out,
        2,
        "golden_input_sha256",
        package.get("golden_input_sha256"),
    );
    write_scalar(
        &mut out,
        2,
        "golden_output_sha256",
        package.get("golden_output_sha256"),
    );
    if package.get("judge_rules").is_some() {
        write_scalar(&mut out, 2, "judge_rules", package.get("judge_rules"));
    }
    write_scalar(&mut out, 2, "lockfile", package.get("lockfile"));
    let _ = PACKAGE_SCHEMA_V1;
    let _ = SkillLockfile::load;
    Ok(out)
}

fn write_scalar(out: &mut String, indent: usize, key: &str, value: Option<&Value>) {
    let pad = " ".repeat(indent);
    let text = value
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| value.map(|v| v.to_string()))
        .unwrap_or_default();
    out.push_str(&format!("{pad}{key}: {}\n", yaml_quote(&text)));
}

fn write_json_field(out: &mut String, indent: usize, key: &str, value: Option<&Value>) {
    let pad = " ".repeat(indent);
    let json = value
        .map(|v| serde_json::to_string(v).unwrap_or_else(|_| "null".into()))
        .unwrap_or_else(|| "null".into());
    out.push_str(&format!("{pad}{key}: {json}\n"));
}

fn yaml_quote(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}
