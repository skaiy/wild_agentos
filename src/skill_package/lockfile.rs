//! Content-hash lockfile for a Skill package directory.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use walkdir::WalkDir;

use super::manifest::validate_relative_path;
use super::{canonical_json, sha256_hex};

pub const LOCKFILE_NAME: &str = "skill.lock.json";
pub const SIGNATURE_NAME: &str = "skill.sig.json";
pub const LOCK_SCHEMA: &str = "agentos.dev/skill-lock/v1";

const MAX_FILES: usize = 256;
pub(crate) const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LockedFile {
    pub path: String,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillLockfile {
    pub schema: String,
    pub iri: String,
    pub name: String,
    pub version: String,
    pub files: Vec<LockedFile>,
    pub content_sha256: String,
}

impl SkillLockfile {
    pub fn from_dir(
        dir: &Path,
        iri: &str,
        name: &str,
        version: &str,
        lockfile_name: &str,
        signature_name: Option<&str>,
    ) -> Result<Self, String> {
        let files = hash_package_files(dir, lockfile_name, signature_name)?;
        let content_sha256 = content_digest(&files)?;
        Ok(Self {
            schema: LOCK_SCHEMA.to_string(),
            iri: iri.to_string(),
            name: name.to_string(),
            version: version.to_string(),
            files,
            content_sha256,
        })
    }

    pub fn load(path: &Path) -> Result<Self, String> {
        let meta = std::fs::metadata(path).map_err(|e| {
            format!(
                "lockfile {} cannot be read: {e}",
                path.file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("skill.lock.json")
            )
        })?;
        if meta.len() > MAX_FILE_BYTES {
            return Err(format!(
                "lockfile exceeds the {MAX_FILE_BYTES} byte package file limit"
            ));
        }
        let bytes = std::fs::read(path).map_err(|e| {
            format!(
                "lockfile {} cannot be read: {e}",
                path.file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("skill.lock.json")
            )
        })?;
        let lock: Self = serde_json::from_slice(&bytes)
            .map_err(|e| format!("lockfile is not valid JSON: {e}"))?;
        if lock.schema != LOCK_SCHEMA {
            return Err(format!("unsupported lockfile schema: {}", lock.schema));
        }
        Ok(lock)
    }

    pub fn write(&self, path: &Path) -> Result<(), String> {
        let mut value = serde_json::to_value(self).map_err(|e| e.to_string())?;
        // Pretty, stable output so diffs stay reviewable.
        if let serde_json::Value::Object(map) = &mut value {
            if let Some(serde_json::Value::Array(files)) = map.get_mut("files") {
                files.sort_by(|a, b| {
                    a.get("path")
                        .and_then(|v| v.as_str())
                        .cmp(&b.get("path").and_then(|v| v.as_str()))
                });
            }
        }
        let bytes = serde_json::to_vec_pretty(&value).map_err(|e| e.to_string())?;
        std::fs::write(path, bytes).map_err(|e| format!("cannot write lockfile: {e}"))
    }

    pub fn verify_against_dir(
        &self,
        dir: &Path,
        lockfile_name: &str,
        signature_name: Option<&str>,
    ) -> Result<(), String> {
        let actual = hash_package_files(dir, lockfile_name, signature_name)?;
        if actual != self.files {
            return Err(explain_lock_mismatch(&self.files, &actual));
        }
        let digest = content_digest(&actual)?;
        if digest != self.content_sha256 {
            return Err(format!(
                "lockfile content_sha256 mismatch: declared {}, actual {digest}",
                self.content_sha256
            ));
        }
        Ok(())
    }
}

pub fn hash_package_files(
    dir: &Path,
    lockfile_name: &str,
    signature_name: Option<&str>,
) -> Result<Vec<LockedFile>, String> {
    if !dir.is_dir() {
        return Err(format!(
            "skill package directory is missing: {}",
            dir.display()
        ));
    }
    let mut files = Vec::new();
    for entry in WalkDir::new(dir).follow_links(false) {
        let entry = entry.map_err(|e| format!("cannot walk skill package: {e}"))?;
        let path = entry.path();
        if path == dir {
            continue;
        }
        if entry.file_type().is_symlink() {
            return Err(format!(
                "skill package must not contain symlink {}",
                relative_unix(dir, path)?
            ));
        }
        if !entry.file_type().is_file() {
            continue;
        }
        let rel = relative_unix(dir, path)?;
        validate_relative_path("package file", &rel)?;
        if rel == lockfile_name || signature_name == Some(rel.as_str()) {
            continue;
        }
        let meta = std::fs::metadata(path).map_err(|e| format!("{rel} cannot be stated: {e}"))?;
        if meta.len() > MAX_FILE_BYTES {
            return Err(format!(
                "{rel} exceeds the {MAX_FILE_BYTES} byte package file limit"
            ));
        }
        let bytes = std::fs::read(path).map_err(|e| format!("{rel} cannot be read: {e}"))?;
        files.push(LockedFile {
            path: rel,
            sha256: sha256_hex(&bytes),
        });
        if files.len() > MAX_FILES {
            return Err(format!(
                "skill package contains more than {MAX_FILES} files"
            ));
        }
    }
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(files)
}

fn content_digest(files: &[LockedFile]) -> Result<String, String> {
    let value = serde_json::to_value(files).map_err(|e| e.to_string())?;
    Ok(sha256_hex(&canonical_json(&value)?))
}

fn relative_unix(root: &Path, path: &Path) -> Result<String, String> {
    let rel = path
        .strip_prefix(root)
        .map_err(|_| format!("{} is outside the package directory", path.display()))?;
    let mut parts = Vec::new();
    for component in rel.components() {
        match component {
            std::path::Component::Normal(part) => {
                parts.push(part.to_string_lossy().into_owned());
            }
            std::path::Component::CurDir => {}
            _ => {
                return Err(format!(
                    "package path {} is not a normal relative path",
                    rel.display()
                ));
            }
        }
    }
    Ok(parts.join("/"))
}

fn explain_lock_mismatch(expected: &[LockedFile], actual: &[LockedFile]) -> String {
    let exp: BTreeMap<_, _> = expected
        .iter()
        .map(|f| (f.path.as_str(), f.sha256.as_str()))
        .collect();
    let act: BTreeMap<_, _> = actual
        .iter()
        .map(|f| (f.path.as_str(), f.sha256.as_str()))
        .collect();
    let mut missing = Vec::new();
    let mut extra = Vec::new();
    let mut changed = Vec::new();
    for (path, hash) in &exp {
        match act.get(path) {
            None => missing.push(*path),
            Some(actual_hash) if actual_hash != hash => changed.push(*path),
            Some(_) => {}
        }
    }
    for path in act.keys() {
        if !exp.contains_key(path) {
            extra.push(*path);
        }
    }
    format!(
        "lockfile does not match package contents (missing: [{}]; extra: [{}]; changed: [{}])",
        missing.join(", "),
        extra.join(", "),
        changed.join(", ")
    )
}

pub fn contained_path(dir: &Path, relative: &str) -> Result<PathBuf, String> {
    validate_relative_path("package path", relative)?;
    let joined = dir.join(relative);
    if joined.exists() {
        let root = dir
            .canonicalize()
            .map_err(|e| format!("cannot canonicalize package directory: {e}"))?;
        let resolved = joined
            .canonicalize()
            .map_err(|e| format!("{relative} cannot be resolved: {e}"))?;
        if !resolved.starts_with(&root) {
            return Err(format!("{relative} escapes the package directory"));
        }
        Ok(resolved)
    } else {
        Ok(joined)
    }
}
