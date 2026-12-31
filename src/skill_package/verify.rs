//! Load, pack, test, and verify a Skill package directory.

use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::lockfile::{contained_path, SkillLockfile, MAX_FILE_BYTES, SIGNATURE_NAME};
use super::manifest::SkillPackageDocument;
use super::sha256_hex;

/// Options for [`verify_skill_dir`].
#[derive(Debug, Clone, Default)]
pub struct VerifyOptions {
    pub trusted_keys: Vec<String>,
    pub require_signature: bool,
    pub require_lockfile: bool,
}

/// Result of loading a package without treating warnings as failure.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InspectReport {
    pub schema: String,
    pub iri: String,
    pub name: String,
    pub version: String,
    pub warnings: Vec<String>,
    pub errors: Vec<String>,
    pub lockfile_present: bool,
    pub signature_status: String,
    pub content_sha256: Option<String>,
}

impl InspectReport {
    pub fn ok(&self) -> bool {
        self.errors.is_empty()
    }
}

const MAX_SIGNATURE_BYTES: u64 = 8 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SignatureFile {
    algorithm: String,
    public_key: String,
    signature: String,
}

/// Load and validate a package directory. v1 packages produce warnings.
pub fn inspect_skill_dir(dir: &Path, options: &VerifyOptions) -> InspectReport {
    let mut report = InspectReport {
        schema: String::new(),
        iri: String::new(),
        name: String::new(),
        version: String::new(),
        warnings: Vec::new(),
        errors: Vec::new(),
        lockfile_present: false,
        signature_status: "unsigned".into(),
        content_sha256: None,
    };
    let yaml_path = dir.join("skill.yaml");
    let yaml = match std::fs::read_to_string(&yaml_path) {
        Ok(text) => text,
        Err(_) => {
            report
                .errors
                .push("package is missing readable skill.yaml".into());
            return report;
        }
    };
    let doc = match SkillPackageDocument::parse(&yaml) {
        Ok(doc) => doc,
        Err(error) => {
            report.errors.push(error);
            return report;
        }
    };
    report.schema = doc.schema.clone();
    report.iri = doc.iri.clone();
    report.name = doc.name.clone();
    report.version = doc.version.clone();
    report.warnings.extend(doc.warnings.clone());

    for (label, rel) in [
        ("entrypoint", doc.entrypoint.as_str()),
        ("golden input", doc.golden_input.as_str()),
        ("golden output", doc.golden_output.as_str()),
    ] {
        match contained_path(dir, rel) {
            Ok(path) if path.is_file() => {}
            Ok(_) => report
                .errors
                .push(format!("package {label} is missing: {rel}")),
            Err(error) => report.errors.push(error),
        }
    }

    if let Some(schema) = &doc.input_schema {
        if jsonschema::JSONSchema::options().compile(schema).is_err() {
            report
                .errors
                .push("spec.input_schema is not a valid JSON Schema".into());
        }
    }
    if let Some(schema) = &doc.output_schema {
        if jsonschema::JSONSchema::options().compile(schema).is_err() {
            report
                .errors
                .push("spec.output_schema is not a valid JSON Schema".into());
        }
    }

    let lock_path = match contained_path(dir, &doc.lockfile) {
        Ok(path) => path,
        Err(error) => {
            report.errors.push(error);
            return report;
        }
    };
    report.lockfile_present = lock_path.is_file();
    let require_lock = options.require_lockfile || doc.is_v2();
    if !report.lockfile_present {
        if require_lock {
            report.errors.push(format!(
                "package lockfile {} is missing; run `skill pack` to write content hashes",
                doc.lockfile
            ));
        } else {
            report.warnings.push(format!(
                "package lockfile {} is missing; content hashes are not pinned",
                doc.lockfile
            ));
        }
    } else {
        match SkillLockfile::load(&lock_path) {
            Ok(lock) => {
                if !doc.iri.is_empty() && lock.iri != doc.iri {
                    report.errors.push(format!(
                        "lockfile iri `{}` does not match metadata.iri `{}`",
                        lock.iri, doc.iri
                    ));
                }
                if !doc.version.is_empty() && lock.version != doc.version {
                    report.errors.push(format!(
                        "lockfile version `{}` does not match metadata.version `{}`",
                        lock.version, doc.version
                    ));
                }
                match lock.verify_against_dir(dir, &doc.lockfile, Some(SIGNATURE_NAME)) {
                    Ok(()) => report.content_sha256 = Some(lock.content_sha256.clone()),
                    Err(error) => report.errors.push(error),
                }
                match verify_signature(dir, &doc, &lock, options) {
                    Ok(status) => report.signature_status = status,
                    Err(error) => {
                        report.signature_status = "invalid".into();
                        report.errors.push(error);
                    }
                }
            }
            Err(error) => report.errors.push(error),
        }
    }

    if options.require_signature && report.signature_status != "verified" {
        report.errors.push(format!(
            "signature is required but status is {}",
            report.signature_status
        ));
    }
    report
}

/// Write or refresh `skill.lock.json` from the current package files.
pub fn pack_skill_dir(dir: &Path) -> Result<SkillLockfile, String> {
    let yaml = std::fs::read_to_string(dir.join("skill.yaml"))
        .map_err(|_| "package is missing readable skill.yaml".to_string())?;
    let doc = SkillPackageDocument::parse(&yaml)?;
    if doc.is_v2() {
        if doc.input_schema.is_none() || doc.output_schema.is_none() {
            return Err(
                "package v2 cannot be packed without input_schema and output_schema".into(),
            );
        }
        if doc.capabilities.is_empty() || doc.permissions.is_empty() {
            return Err("package v2 cannot be packed without capabilities and permissions".into());
        }
    }
    let lock = SkillLockfile::from_dir(
        dir,
        &doc.iri,
        &doc.name,
        &doc.version,
        &doc.lockfile,
        Some(SIGNATURE_NAME),
    )?;
    let path = dir.join(&doc.lockfile);
    lock.write(&path)?;
    Ok(lock)
}

/// Verify lockfile hashes and optional signature.
pub fn verify_skill_dir(dir: &Path, options: &VerifyOptions) -> Result<InspectReport, String> {
    let report = inspect_skill_dir(dir, options);
    if report.ok() {
        Ok(report)
    } else {
        Err(report.errors.join("; "))
    }
}

/// Run per-skill package tests: schemas, golden I/O, judge rules, lockfile.
pub fn test_skill_dir(dir: &Path) -> Result<InspectReport, String> {
    let mut options = VerifyOptions::default();
    let yaml = std::fs::read_to_string(dir.join("skill.yaml"))
        .map_err(|_| "package is missing readable skill.yaml".to_string())?;
    let doc = SkillPackageDocument::parse(&yaml)?;
    options.require_lockfile = doc.is_v2();
    let mut report = inspect_skill_dir(dir, &options);
    if !report.ok() {
        return Err(report.errors.join("; "));
    }

    let input = read_json(dir, &doc.golden_input, "golden input")?;
    let output = read_json(dir, &doc.golden_output, "golden output")?;

    if let Some(expected) = &doc.golden_input_sha256 {
        verify_digest(dir, &doc.golden_input, expected, "golden input")?;
    } else if doc.is_v2() {
        return Err("package v2 must declare package.golden_input_sha256".into());
    } else {
        report
            .warnings
            .push("package.golden_input_sha256 is missing".into());
    }
    if let Some(expected) = &doc.golden_output_sha256 {
        verify_digest(dir, &doc.golden_output, expected, "golden output")?;
    } else if doc.is_v2() {
        return Err("package v2 must declare package.golden_output_sha256".into());
    } else {
        report
            .warnings
            .push("package.golden_output_sha256 is missing".into());
    }

    match &doc.input_schema {
        Some(schema) => {
            let compiled = jsonschema::JSONSchema::options()
                .compile(schema)
                .map_err(|e| format!("input_schema cannot compile: {e}"))?;
            if !compiled.is_valid(&input) {
                return Err("golden input does not satisfy input_schema".into());
            }
        }
        None => report
            .warnings
            .push("skipping golden input schema check: spec.input_schema is missing".into()),
    }
    match &doc.output_schema {
        Some(schema) => {
            let compiled = jsonschema::JSONSchema::options()
                .compile(schema)
                .map_err(|e| format!("output_schema cannot compile: {e}"))?;
            if !compiled.is_valid(&output) {
                return Err("golden output does not satisfy output_schema".into());
            }
        }
        None => report
            .warnings
            .push("skipping golden output schema check: spec.output_schema is missing".into()),
    }

    if let Some(rules) = &doc.judge_rules {
        evaluate_judge_rules(&contained_path(dir, rules)?, &input, &output)?;
    }

    // Extra JSON fixtures under tests/ besides the golden pair must parse.
    let tests_dir = dir.join("tests");
    if tests_dir.is_dir() {
        let entries =
            std::fs::read_dir(&tests_dir).map_err(|e| format!("cannot read tests/: {e}"))?;
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("json") {
                continue;
            }
            let text = std::fs::read_to_string(&path)
                .map_err(|e| format!("{} cannot be read: {e}", path.display()))?;
            if text.len() as u64 > MAX_FILE_BYTES {
                return Err(format!(
                    "{} exceeds the {MAX_FILE_BYTES} byte package file limit",
                    path.file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("fixture")
                ));
            }
            serde_json::from_str::<Value>(&text).map_err(|e| {
                format!(
                    "{} is not valid JSON: {e}",
                    path.file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("fixture")
                )
            })?;
        }
    }

    Ok(report)
}

fn read_json(dir: &Path, rel: &str, label: &str) -> Result<Value, String> {
    let path = contained_path(dir, rel)?;
    let meta = std::fs::metadata(&path).map_err(|e| format!("{label} cannot be read: {e}"))?;
    if meta.len() > MAX_FILE_BYTES {
        return Err(format!(
            "{label} exceeds the {MAX_FILE_BYTES} byte package file limit"
        ));
    }
    let bytes = std::fs::read(&path).map_err(|e| format!("{label} cannot be read: {e}"))?;
    serde_json::from_slice(&bytes).map_err(|e| format!("{label} is not valid JSON: {e}"))
}

fn verify_digest(dir: &Path, rel: &str, expected: &str, label: &str) -> Result<(), String> {
    if expected.len() != 64 || !expected.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!(
            "{label} SHA-256 digest must be 64 hexadecimal characters"
        ));
    }
    let path = contained_path(dir, rel)?;
    let meta = std::fs::metadata(&path).map_err(|e| format!("{label} cannot be read: {e}"))?;
    if meta.len() > MAX_FILE_BYTES {
        return Err(format!(
            "{label} exceeds the {MAX_FILE_BYTES} byte package file limit"
        ));
    }
    let bytes = std::fs::read(&path).map_err(|e| format!("{label} cannot be read: {e}"))?;
    let actual = sha256_hex(&bytes);
    if !actual.eq_ignore_ascii_case(expected) {
        return Err(format!(
            "{label} no longer matches its frozen SHA-256 digest"
        ));
    }
    Ok(())
}

fn evaluate_judge_rules(path: &Path, input: &Value, output: &Value) -> Result<(), String> {
    let rules =
        std::fs::read_to_string(path).map_err(|e| format!("cannot read judge rules: {e}"))?;
    for line in rules
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let (scope, pointer) = line.split_once(':').ok_or_else(|| {
            format!("invalid rule `{line}`; expected input:/pointer or output:/pointer")
        })?;
        let value = match scope {
            "input" => input.pointer(pointer),
            "output" => output.pointer(pointer),
            _ => return Err(format!("unknown rule scope `{scope}`")),
        };
        if value.is_none() || value == Some(&Value::Null) {
            return Err(format!("required JSON pointer missing: {line}"));
        }
    }
    Ok(())
}

fn verify_signature(
    dir: &Path,
    doc: &SkillPackageDocument,
    lock: &SkillLockfile,
    options: &VerifyOptions,
) -> Result<String, String> {
    let sig_name = doc
        .signature_file
        .clone()
        .unwrap_or_else(|| SIGNATURE_NAME.to_string());
    let path = contained_path(dir, &sig_name)?;
    if !path.is_file() {
        return Ok("unsigned".into());
    }
    let meta =
        std::fs::metadata(&path).map_err(|e| format!("signature file cannot be read: {e}"))?;
    if meta.len() > MAX_SIGNATURE_BYTES {
        return Err(format!(
            "signature file exceeds the {MAX_SIGNATURE_BYTES} byte limit"
        ));
    }
    let bytes = std::fs::read(&path).map_err(|e| format!("signature file cannot be read: {e}"))?;
    let sig: SignatureFile = serde_json::from_slice(&bytes)
        .map_err(|e| format!("signature file is not valid JSON: {e}"))?;
    if !sig.algorithm.eq_ignore_ascii_case("ed25519") {
        return Err(format!(
            "unsupported signature algorithm `{}`; expected ed25519",
            sig.algorithm
        ));
    }
    let payload = signature_payload(&lock.content_sha256);
    // Always check the signature bytes against the declared public key.
    // A missing trust anchor must not skip that check or make the package
    // executable.
    if !matches!(
        crate::skill_graph::security::verify_ed25519(
            &sig.public_key,
            payload.as_bytes(),
            &sig.signature
        ),
        Ok(true)
    ) {
        return Err("package signature is invalid for the declared public key".into());
    }
    if options.trusted_keys.is_empty() {
        return Ok("no_trust_anchor".into());
    }
    let mut matched_key = false;
    for key in &options.trusted_keys {
        if key.trim() == sig.public_key.trim() {
            matched_key = true;
        }
        if let Ok(true) =
            crate::skill_graph::security::verify_ed25519(key, payload.as_bytes(), &sig.signature)
        {
            return Ok("verified".into());
        }
    }
    if matched_key {
        Err("package signature is invalid for the declared public key".into())
    } else {
        Err("package signature public key is not in the trusted key list".into())
    }
}

/// Canonical payload signed by publishers. Uses the lockfile content hash so
/// any file change invalidates the signature.
pub fn signature_payload(content_sha256: &str) -> String {
    format!("agentos.dev/skill-package-signature/v1\n{content_sha256}")
}

/// Helper used by tests to write a signature file.
#[cfg(test)]
pub fn write_signature_file(dir: &Path, public_key: &str, signature: &str) -> Result<(), String> {
    let body = serde_json::json!({
        "algorithm": "ed25519",
        "public_key": public_key,
        "signature": signature,
    });
    let bytes = serde_json::to_vec_pretty(&body).map_err(|e| e.to_string())?;
    std::fs::write(dir.join(SIGNATURE_NAME), bytes)
        .map_err(|e| format!("cannot write signature file: {e}"))
}
