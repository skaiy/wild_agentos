//! Skill packages as rigorous, reproducible software packages.
//!
//! A Skill directory is treated like a versioned package: a manifest with
//! SemVer, declared dependencies and capabilities, input/output schemas, a
//! content-hash lockfile, and an optional Ed25519 signature. Existing v1
//! packages without the new fields still load; missing fields produce
//! warnings rather than a silent success.

mod lockfile;
mod manifest;
mod migrate;
mod resolve;
mod verify;
mod yaml;

pub use lockfile::{SkillLockfile, LOCKFILE_NAME, SIGNATURE_NAME};
pub use manifest::{SkillDependency, SkillPackageDocument, PACKAGE_SCHEMA_V1, PACKAGE_SCHEMA_V2};
pub use migrate::{migrate_skill_dir, migrate_tree};
pub use resolve::{
    pack_content_sha256, resolve_invocation, skill_content_sha256, PackPin, ResolutionManifest,
    ResolveRequest, SkillPin, RESOLUTION_SCHEMA,
};
pub use verify::{
    inspect_skill_dir, pack_skill_dir, test_skill_dir, verify_skill_dir, InspectReport,
    VerifyOptions,
};

/// SHA-256 hex digest of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(bytes))
}

/// Canonical JSON bytes: object keys sorted, no extra whitespace.
pub fn canonical_json(value: &serde_json::Value) -> Result<Vec<u8>, String> {
    fn sort(value: &serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(map) => {
                let mut keys: Vec<_> = map.keys().cloned().collect();
                keys.sort();
                let mut out = serde_json::Map::new();
                for key in keys {
                    out.insert(key.clone(), sort(&map[&key]));
                }
                serde_json::Value::Object(out)
            }
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.iter().map(sort).collect())
            }
            other => other.clone(),
        }
    }
    serde_json::to_vec(&sort(value)).map_err(|e| format!("canonical JSON failed: {e}"))
}

#[cfg(test)]
mod tests;
