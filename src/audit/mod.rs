//! Tamper-evident, append-only audit chain.
//!
//! Existing query logs (`api_audit.jsonl`, `client_audit_events.jsonl`) keep
//! their on-disk shape. Each successful persist also appends a hash-linked
//! record to `audit_chain.jsonl`. Guard tool-call records are written to
//! `guard_audit.jsonl` (redacted) and chained the same way.
//!
//! [`verify_data_root`] recomputes every link and every sealed payload hash.
//! An edit, deletion, or reordering fails closed. Optional HMAC-SHA256
//! signatures use `AGENTOS_AUDIT_SIGNING_KEY` from the environment only.

mod redact;

use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    sync::Mutex,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub use redact::{is_sensitive_field, redact_history_text, redact_text, redact_value};

/// Environment variable that holds the optional HMAC key. Never logged.
pub const AUDIT_SIGNING_KEY_ENV: &str = "AGENTOS_AUDIT_SIGNING_KEY";

const CHAIN_FILE: &str = "audit_chain.jsonl";
const GUARD_FILE: &str = "guard_audit.jsonl";
const API_AUDIT_FILE: &str = "api_audit.jsonl";
const CLIENT_AUDIT_FILE: &str = "client_audit_events.jsonl";
const ACTION_AUDIT_FILE: &str = "action_audit.jsonl";
const PRIVILEGED_AUDIT_FILE: &str = "privileged_audit.jsonl";
const DOMAIN: &[u8] = b"wild-agentos:audit-chain:v1\0";

static CHAIN_LOCK: Mutex<()> = Mutex::new(());

/// One hash-linked record. Payload bytes stay in the source log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditChainEntry {
    pub v: u8,
    pub seq: u64,
    pub source: String,
    pub payload_hash: String,
    pub prev: Option<String>,
    pub hash: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sig: Option<String>,
}

/// Outcome of [`verify_data_root`]. Counts only; no payloads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditVerifyReport {
    pub ok: bool,
    pub signed: bool,
    pub entries: u64,
    pub sources: BTreeMap<String, u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub index: Option<u64>,
}

/// Why verification failed. Messages never include payload text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AuditVerifyError {
    #[error("audit chain is unreadable")]
    Unreadable,
    #[error("audit chain entry {index} is not valid JSON")]
    InvalidEntry { index: u64 },
    #[error("audit chain sequence broke at entry {index}")]
    Sequence { index: u64 },
    #[error("audit chain link broke at entry {index}")]
    BrokenLink { index: u64 },
    #[error("audit chain hash does not match entry {index}")]
    InvalidHash { index: u64 },
    #[error("audit chain signature failed at entry {index}")]
    InvalidSignature { index: u64 },
    #[error("audit chain is signed but {AUDIT_SIGNING_KEY_ENV} is not set")]
    MissingSigningKey,
    #[error("audit signing key is shorter than 32 bytes")]
    ShortSigningKey,
    #[error("audit source {source_name} was edited, deleted, or reordered")]
    SourceMismatch { source_name: String },
    #[error("audit source {source_name} has unsealed records")]
    UnsealedRecords { source_name: String },
}

/// Data directory used by the kernel HTTP process.
pub fn data_root() -> PathBuf {
    std::env::var("AGENTOS_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("data"))
}

fn chain_path(root: &Path) -> PathBuf {
    root.join(CHAIN_FILE)
}

fn source_path(root: &Path, source: &str) -> Option<PathBuf> {
    match source {
        "api_audit" => Some(root.join(API_AUDIT_FILE)),
        "client_audit" => Some(root.join(CLIENT_AUDIT_FILE)),
        "guard_audit" => Some(root.join(GUARD_FILE)),
        "action_audit" => Some(root.join(ACTION_AUDIT_FILE)),
        "privileged_audit" => Some(root.join(PRIVILEGED_AUDIT_FILE)),
        _ => None,
    }
}

fn with_chain_lock<T>(body: impl FnOnce() -> T) -> T {
    let _guard = CHAIN_LOCK
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    body()
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("sha256:{}", hex::encode(hasher.finalize()))
}

fn hash_field(hasher: &mut Sha256, value: &[u8]) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value);
}

fn entry_hash(seq: u64, source: &str, payload_hash: &str, prev: Option<&str>) -> String {
    let mut hasher = Sha256::new();
    hasher.update(DOMAIN);
    hash_field(&mut hasher, &seq.to_be_bytes());
    hash_field(&mut hasher, source.as_bytes());
    hash_field(&mut hasher, payload_hash.as_bytes());
    match prev {
        Some(prev) => hash_field(&mut hasher, prev.as_bytes()),
        None => hash_field(&mut hasher, &[]),
    }
    format!("sha256:{}", hex::encode(hasher.finalize()))
}

fn configured_signing_key() -> Result<Option<Vec<u8>>, AuditVerifyError> {
    let Ok(raw) = std::env::var(AUDIT_SIGNING_KEY_ENV) else {
        return Ok(None);
    };
    if raw.len() < 32 {
        return Err(AuditVerifyError::ShortSigningKey);
    }
    Ok(Some(raw.into_bytes()))
}

fn signing_key() -> Option<Vec<u8>> {
    configured_signing_key().ok().flatten()
}

fn sign_hash(hash: &str) -> Option<String> {
    let key_bytes = signing_key()?;
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &key_bytes);
    let tag = ring::hmac::sign(&key, hash.as_bytes());
    Some(format!("hmac-sha256:{}", hex::encode(tag.as_ref())))
}

fn verify_sig(hash: &str, sig: &str, index: u64) -> Result<(), AuditVerifyError> {
    let Some(key_bytes) = signing_key() else {
        return Err(AuditVerifyError::MissingSigningKey);
    };
    let Some(hex_tag) = sig.strip_prefix("hmac-sha256:") else {
        return Err(AuditVerifyError::InvalidSignature { index });
    };
    let Ok(tag) = hex::decode(hex_tag) else {
        return Err(AuditVerifyError::InvalidSignature { index });
    };
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &key_bytes);
    ring::hmac::verify(&key, hash.as_bytes(), &tag)
        .map_err(|_| AuditVerifyError::InvalidSignature { index })
}

/// Canonical payload hash: compact JSON of the redacted value.
pub fn payload_hash(value: &Value) -> String {
    let redacted = redact_value(value);
    let encoded = serde_json::to_vec(&redacted).unwrap_or_default();
    sha256_hex(&encoded)
}

fn read_chain(root: &Path) -> Result<Vec<AuditChainEntry>, AuditVerifyError> {
    let path = chain_path(root);
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = File::open(&path).map_err(|_| AuditVerifyError::Unreadable)?;
    let mut entries = Vec::new();
    for (index, line) in BufReader::new(file).lines().enumerate() {
        let line = line.map_err(|_| AuditVerifyError::Unreadable)?;
        if line.trim().is_empty() {
            continue;
        }
        let entry: AuditChainEntry =
            serde_json::from_str(&line).map_err(|_| AuditVerifyError::InvalidEntry {
                index: index as u64,
            })?;
        entries.push(entry);
    }
    Ok(entries)
}

fn last_head(entries: &[AuditChainEntry]) -> (u64, Option<String>) {
    match entries.last() {
        Some(entry) => (entry.seq + 1, Some(entry.hash.clone())),
        None => (0, None),
    }
}

fn append_line(path: &Path, line: &str) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(line.as_bytes())?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    Ok(())
}

fn seal_locked(root: &Path, source: &str, payload: &Value) -> std::io::Result<AuditChainEntry> {
    let entries = read_chain(root)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string()))?;
    let (seq, prev) = last_head(&entries);
    let payload_hash = payload_hash(payload);
    let hash = entry_hash(seq, source, &payload_hash, prev.as_deref());
    let sig = sign_hash(&hash);
    if std::env::var(AUDIT_SIGNING_KEY_ENV).is_ok() && sig.is_none() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "audit signing key is shorter than 32 bytes",
        ));
    }
    let entry = AuditChainEntry {
        v: 1,
        seq,
        source: source.to_string(),
        payload_hash,
        prev,
        hash,
        sig,
    };
    let encoded = serde_json::to_string(&entry)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    append_line(&chain_path(root), &encoded)?;
    Ok(entry)
}

fn source_has_chain_or_legacy(entries: &[AuditChainEntry], source: &str) -> bool {
    entries
        .iter()
        .any(|entry| entry.source == source || entry.source == format!("legacy:{source}"))
}

/// If `source` already has records that are not on the chain, seal a
/// snapshot of those records before the next append.
pub fn prepare_source_for_seal(source: &str) -> std::io::Result<()> {
    let root = data_root();
    prepare_source_for_seal_at(&root, source)
}

fn prepare_source_for_seal_at(root: &Path, source: &str) -> std::io::Result<()> {
    let Some(path) = source_path(root, source) else {
        return Ok(());
    };
    with_chain_lock(|| {
        let entries = read_chain(root).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
        })?;
        if source_has_chain_or_legacy(&entries, source) {
            return Ok(());
        }
        let payloads = source_payloads(&path).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
        })?;
        if payloads.is_empty() {
            return Ok(());
        }
        let snapshot = serde_json::json!({
            "legacy_count": payloads.len(),
            "legacy_hash": sha256_hex(
                &payloads
                    .iter()
                    .map(|value| serde_json::to_string(value).unwrap_or_default())
                    .collect::<Vec<_>>()
                    .join("\n")
                    .into_bytes()
            ),
        });
        seal_locked(root, &format!("legacy:{source}"), &snapshot)?;
        Ok(())
    })
}

/// Seal a payload that has already been written to `source`.
///
/// `payload` is redacted before hashing. The chain stores hashes only.
pub fn seal_payload(source: &str, payload: &Value) -> std::io::Result<AuditChainEntry> {
    let root = data_root();
    with_chain_lock(|| seal_locked(&root, source, payload))
}

/// Seal using an explicit data root (tests and the verify CLI).
pub fn seal_payload_at(
    root: &Path,
    source: &str,
    payload: &Value,
) -> std::io::Result<AuditChainEntry> {
    with_chain_lock(|| seal_locked(root, source, payload))
}

/// Persist a redacted guard audit entry and seal it.
pub fn persist_guard_entry(entry: &Value) -> std::io::Result<()> {
    let root = data_root();
    persist_guard_entry_at(&root, entry)
}

/// Load persisted guard audit entries. Unreadable lines are skipped.
pub fn load_guard_entries() -> Vec<Value> {
    load_guard_entries_at(&data_root())
}

/// Load persisted guard audit entries under `root`.
pub fn load_guard_entries_at(root: &Path) -> Vec<Value> {
    source_payloads(&root.join(GUARD_FILE)).unwrap_or_default()
}

/// Persist a redacted guard audit entry under `root`.
pub fn persist_guard_entry_at(root: &Path, entry: &Value) -> std::io::Result<()> {
    let redacted = redact_value(entry);
    with_chain_lock(|| {
        let encoded = serde_json::to_string(&redacted)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        let entries = read_chain(root).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
        })?;
        if !source_has_chain_or_legacy(&entries, "guard_audit") {
            let existing = source_payloads(&root.join(GUARD_FILE)).unwrap_or_default();
            if !existing.is_empty() {
                let snapshot = serde_json::json!({
                    "legacy_count": existing.len(),
                    "legacy_hash": sha256_hex(
                        &existing
                            .iter()
                            .map(|value| serde_json::to_string(value).unwrap_or_default())
                            .collect::<Vec<_>>()
                            .join("\n")
                            .into_bytes()
                    ),
                });
                seal_locked(root, "legacy:guard_audit", &snapshot)?;
            }
        }
        append_line(&root.join(GUARD_FILE), &encoded)?;
        seal_locked(root, "guard_audit", &redacted)?;
        Ok(())
    })
}

/// Persist a redacted action-audit record and seal it.
pub fn persist_action_audit(entry: &Value) -> std::io::Result<()> {
    persist_action_audit_at(&data_root(), entry)
}

/// Persist a redacted action-audit record under `root`.
pub fn persist_action_audit_at(root: &Path, entry: &Value) -> std::io::Result<()> {
    let redacted = redact_value(entry);
    with_chain_lock(|| {
        let encoded = serde_json::to_string(&redacted)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        let entries = read_chain(root).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
        })?;
        if !source_has_chain_or_legacy(&entries, "action_audit") {
            let existing = source_payloads(&root.join(ACTION_AUDIT_FILE)).unwrap_or_default();
            if !existing.is_empty() {
                let snapshot = serde_json::json!({
                    "legacy_count": existing.len(),
                    "legacy_hash": sha256_hex(
                        &existing
                            .iter()
                            .map(|value| serde_json::to_string(value).unwrap_or_default())
                            .collect::<Vec<_>>()
                            .join("\n")
                            .into_bytes()
                    ),
                });
                seal_locked(root, "legacy:action_audit", &snapshot)?;
            }
        }
        append_line(&root.join(ACTION_AUDIT_FILE), &encoded)?;
        seal_locked(root, "action_audit", &redacted)?;
        Ok(())
    })
}

/// Persist a privileged-action record and seal it.
pub fn persist_privileged_entry(entry: &Value) -> std::io::Result<()> {
    persist_privileged_entry_at(&data_root(), entry)
}

/// Load persisted privileged-action records. A missing file is empty.
/// An unreadable or corrupt file fails closed.
pub fn load_privileged_entries() -> std::io::Result<Vec<Value>> {
    source_payloads(&data_root().join(PRIVILEGED_AUDIT_FILE))
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string()))
}

fn persist_privileged_entry_at(root: &Path, entry: &Value) -> std::io::Result<()> {
    let redacted = redact_value(entry);
    with_chain_lock(|| {
        let encoded = serde_json::to_string(&redacted)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        let entries = read_chain(root).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
        })?;
        if !source_has_chain_or_legacy(&entries, "privileged_audit") {
            let existing = source_payloads(&root.join(PRIVILEGED_AUDIT_FILE)).unwrap_or_default();
            if !existing.is_empty() {
                let snapshot = serde_json::json!({
                    "legacy_count": existing.len(),
                    "legacy_hash": sha256_hex(
                        &existing
                            .iter()
                            .map(|value| serde_json::to_string(value).unwrap_or_default())
                            .collect::<Vec<_>>()
                            .join("\n")
                            .into_bytes()
                    ),
                });
                seal_locked(root, "legacy:privileged_audit", &snapshot)?;
            }
        }
        append_line(&root.join(PRIVILEGED_AUDIT_FILE), &encoded)?;
        seal_locked(root, "privileged_audit", &redacted)?;
        Ok(())
    })
}

/// Claims-scoped action-audit page. Newest records come first.
pub fn query_action_audit(
    tenant_id: &str,
    project_id: &str,
    limit: usize,
    offset: usize,
) -> (usize, Vec<Value>) {
    query_action_audit_at(&data_root(), tenant_id, project_id, limit, offset)
}

/// Claims-scoped action-audit page under `root`.
pub fn query_action_audit_at(
    root: &Path,
    tenant_id: &str,
    project_id: &str,
    limit: usize,
    offset: usize,
) -> (usize, Vec<Value>) {
    let mut rows: Vec<Value> = source_payloads(&root.join(ACTION_AUDIT_FILE))
        .unwrap_or_default()
        .into_iter()
        .filter(|value| {
            value.get("tenant_id").and_then(Value::as_str) == Some(tenant_id)
                && value.get("project_id").and_then(Value::as_str) == Some(project_id)
        })
        .collect();
    rows.reverse();
    let total = rows.len();
    let page = rows.into_iter().skip(offset).take(limit).collect();
    (total, page)
}

fn source_payloads(path: &Path) -> Result<Vec<Value>, AuditVerifyError> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = File::open(path).map_err(|_| AuditVerifyError::Unreadable)?;
    let mut out = Vec::new();
    for line in BufReader::new(file).lines() {
        let line = line.map_err(|_| AuditVerifyError::Unreadable)?;
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<Value>(&line) {
            Ok(value) => out.push(value),
            Err(_) => {
                return Err(AuditVerifyError::SourceMismatch {
                    source_name: path
                        .file_name()
                        .and_then(|name| name.to_str())
                        .unwrap_or("source")
                        .to_string(),
                })
            }
        }
    }
    Ok(out)
}

fn fail_report(error: AuditVerifyError, signed: bool, entries: u64) -> AuditVerifyReport {
    let index = match &error {
        AuditVerifyError::InvalidEntry { index }
        | AuditVerifyError::Sequence { index }
        | AuditVerifyError::BrokenLink { index }
        | AuditVerifyError::InvalidHash { index }
        | AuditVerifyError::InvalidSignature { index } => Some(*index),
        _ => None,
    };
    AuditVerifyReport {
        ok: false,
        signed,
        entries,
        sources: BTreeMap::new(),
        error: Some(error.to_string()),
        index,
    }
}

/// Verify the chain and every sealed source under `root`.
pub fn verify_data_root(root: &Path) -> AuditVerifyReport {
    with_chain_lock(|| verify_locked(root))
}

fn verify_locked(root: &Path) -> AuditVerifyReport {
    if let Err(error) = configured_signing_key() {
        return fail_report(error, false, 0);
    }
    let entries = match read_chain(root) {
        Ok(entries) => entries,
        Err(error) => return fail_report(error, false, 0),
    };
    let signed = entries.iter().any(|entry| entry.sig.is_some());
    if let Err(error) = verify_chain_entries(&entries) {
        return fail_report(error, signed, entries.len() as u64);
    }

    let mut expected: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for entry in &entries {
        expected
            .entry(entry.source.clone())
            .or_default()
            .push(entry.payload_hash.clone());
    }

    let mut sources = BTreeMap::new();
    for source in [
        "api_audit",
        "client_audit",
        "guard_audit",
        "action_audit",
        "privileged_audit",
    ] {
        let hashes = expected.get(source).cloned().unwrap_or_default();
        sources.insert(source.to_string(), hashes.len() as u64);
        let Some(path) = source_path(root, source) else {
            continue;
        };
        let payloads = match source_payloads(&path) {
            Ok(payloads) => payloads,
            Err(error) => return fail_report(error, signed, entries.len() as u64),
        };
        if hashes.is_empty() {
            if !payloads.is_empty() {
                return fail_report(
                    AuditVerifyError::UnsealedRecords {
                        source_name: source.to_string(),
                    },
                    signed,
                    entries.len() as u64,
                );
            }
            continue;
        }
        // Legacy prefix: records written before the chain existed stay on
        // disk and are covered by a genesis snapshot when one is present.
        // New sealed records occupy the tail, in chain order.
        if payloads.len() < hashes.len() {
            return fail_report(
                AuditVerifyError::SourceMismatch {
                    source_name: source.to_string(),
                },
                signed,
                entries.len() as u64,
            );
        }
        let tail = &payloads[payloads.len() - hashes.len()..];
        for (payload, expected_hash) in tail.iter().zip(hashes.iter()) {
            if payload_hash(payload) != *expected_hash {
                return fail_report(
                    AuditVerifyError::SourceMismatch {
                        source_name: source.to_string(),
                    },
                    signed,
                    entries.len() as u64,
                );
            }
        }
        if payloads.len() > hashes.len() {
            let prefix = &payloads[..payloads.len() - hashes.len()];
            let snapshot = serde_json::json!({
                "legacy_count": prefix.len(),
                "legacy_hash": sha256_hex(
                    &prefix
                        .iter()
                        .map(|value| serde_json::to_string(value).unwrap_or_default())
                        .collect::<Vec<_>>()
                        .join("\n")
                        .into_bytes()
                ),
            });
            let genesis_ok = entries.iter().any(|entry| {
                entry.source == format!("legacy:{source}")
                    && entry.payload_hash == payload_hash(&snapshot)
            });
            if !genesis_ok {
                return fail_report(
                    AuditVerifyError::UnsealedRecords {
                        source_name: source.to_string(),
                    },
                    signed,
                    entries.len() as u64,
                );
            }
        }
    }

    AuditVerifyReport {
        ok: true,
        signed,
        entries: entries.len() as u64,
        sources,
        error: None,
        index: None,
    }
}

fn verify_chain_entries(entries: &[AuditChainEntry]) -> Result<(), AuditVerifyError> {
    let mut expected_prev: Option<&str> = None;
    for (index, entry) in entries.iter().enumerate() {
        let index = index as u64;
        if entry.v != 1 || entry.seq != index {
            return Err(AuditVerifyError::Sequence { index });
        }
        if entry.prev.as_deref() != expected_prev {
            return Err(AuditVerifyError::BrokenLink { index });
        }
        let expected_hash =
            entry_hash(entry.seq, &entry.source, &entry.payload_hash, expected_prev);
        if entry.hash != expected_hash {
            return Err(AuditVerifyError::InvalidHash { index });
        }
        let key = configured_signing_key()?;
        match (&entry.sig, key) {
            (Some(sig), Some(_)) => {
                verify_sig(&entry.hash, sig, index)?;
            }
            (Some(_), None) => return Err(AuditVerifyError::MissingSigningKey),
            (None, Some(_)) => {
                return Err(AuditVerifyError::InvalidSignature { index });
            }
            (None, None) => {}
        }
        expected_prev = Some(entry.hash.as_str());
    }
    Ok(())
}

/// Seal a snapshot of records that existed before chaining started.
pub fn seal_legacy_prefix(root: &Path, source: &str) -> std::io::Result<()> {
    let Some(path) = source_path(root, source) else {
        return Ok(());
    };
    let payloads = source_payloads(&path)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string()))?;
    if payloads.is_empty() {
        return Ok(());
    }
    let snapshot = serde_json::json!({
        "legacy_count": payloads.len(),
        "legacy_hash": sha256_hex(
            &payloads
                .iter()
                .map(|value| serde_json::to_string(value).unwrap_or_default())
                .collect::<Vec<_>>()
                .join("\n")
                .into_bytes()
        ),
    });
    seal_payload_at(root, &format!("legacy:{source}"), &snapshot)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::tempdir;

    fn write_source(root: &Path, name: &str, lines: &[Value]) {
        let mut body = String::new();
        for line in lines {
            body.push_str(&serde_json::to_string(line).unwrap());
            body.push('\n');
        }
        std::fs::write(root.join(name), body).unwrap();
    }

    #[test]
    fn chain_detects_edit_delete_and_reorder() {
        let _env = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempdir().unwrap();
        let root = dir.path();
        let first = json!({"n": 1, "tenant_id": "a"});
        let second = json!({"n": 2, "tenant_id": "a"});
        let third = json!({"n": 3, "tenant_id": "b"});
        write_source(
            root,
            API_AUDIT_FILE,
            &[first.clone(), second.clone(), third.clone()],
        );
        seal_payload_at(root, "api_audit", &first).unwrap();
        seal_payload_at(root, "api_audit", &second).unwrap();
        seal_payload_at(root, "api_audit", &third).unwrap();
        assert!(verify_data_root(root).ok);

        // Edit
        write_source(
            root,
            API_AUDIT_FILE,
            &[
                first.clone(),
                json!({"n": 99, "tenant_id": "a"}),
                third.clone(),
            ],
        );
        let edited = verify_data_root(root);
        assert!(!edited.ok);
        assert!(edited
            .error
            .unwrap()
            .contains("edited, deleted, or reordered"));

        // Delete
        write_source(root, API_AUDIT_FILE, &[first.clone(), third.clone()]);
        assert!(!verify_data_root(root).ok);

        // Reorder
        write_source(root, API_AUDIT_FILE, &[first, third, second]);
        assert!(!verify_data_root(root).ok);
    }

    #[test]
    fn chain_detects_reordered_chain_entries() {
        let _env = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempdir().unwrap();
        let root = dir.path();
        let first = json!({"n": 1});
        let second = json!({"n": 2});
        write_source(root, API_AUDIT_FILE, &[first.clone(), second.clone()]);
        seal_payload_at(root, "api_audit", &first).unwrap();
        seal_payload_at(root, "api_audit", &second).unwrap();
        let path = chain_path(root);
        let content = std::fs::read_to_string(&path).unwrap();
        let mut lines: Vec<&str> = content.lines().collect();
        lines.swap(0, 1);
        std::fs::write(&path, format!("{}\n{}\n", lines[0], lines[1])).unwrap();
        let report = verify_data_root(root);
        assert!(!report.ok);
    }

    #[test]
    fn guard_persist_redacts_before_write() {
        let _env = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempdir().unwrap();
        let root = dir.path();
        persist_guard_entry_at(
            root,
            &json!({
                "tool_name": "http_request",
                "error": "failed api_key=should-not-persist",
                "api_key": "should-not-persist"
            }),
        )
        .unwrap();
        let stored = std::fs::read_to_string(root.join(GUARD_FILE)).unwrap();
        assert!(!stored.contains("should-not-persist"));
        assert!(verify_data_root(root).ok);
    }

    #[test]
    fn unsealed_source_fails_closed() {
        let _env = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempdir().unwrap();
        let root = dir.path();
        write_source(root, API_AUDIT_FILE, &[json!({"n": 1})]);
        let report = verify_data_root(root);
        assert!(!report.ok);
    }

    #[test]
    fn empty_root_verifies() {
        let _env = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempdir().unwrap();
        assert!(verify_data_root(dir.path()).ok);
    }

    #[test]
    fn signed_chain_verifies_only_with_the_environment_key() {
        let _env = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempdir().unwrap();
        let root = dir.path();
        let payload = json!({"n": 1});
        write_source(root, API_AUDIT_FILE, &[payload.clone()]);
        let saved = std::env::var_os(AUDIT_SIGNING_KEY_ENV);
        std::env::set_var(
            AUDIT_SIGNING_KEY_ENV,
            "audit-signing-key-at-least-32-bytes!",
        );
        seal_payload_at(root, "api_audit", &payload).unwrap();
        let signed = verify_data_root(root);
        assert!(signed.ok);
        assert!(signed.signed);

        std::env::remove_var(AUDIT_SIGNING_KEY_ENV);
        let missing = verify_data_root(root);
        assert!(!missing.ok);

        std::env::set_var(
            AUDIT_SIGNING_KEY_ENV,
            "different-signing-key-at-least-32-bytes",
        );
        let wrong = verify_data_root(root);
        assert!(!wrong.ok);

        match saved {
            Some(value) => std::env::set_var(AUDIT_SIGNING_KEY_ENV, value),
            None => std::env::remove_var(AUDIT_SIGNING_KEY_ENV),
        }
    }

    #[test]
    fn legacy_prefix_snapshot_detects_an_edited_historical_line() {
        let _env = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempdir().unwrap();
        let root = dir.path();
        let historical = json!({"n": 0, "legacy": true});
        let fresh = json!({"n": 1});
        write_source(root, API_AUDIT_FILE, &[historical.clone()]);
        prepare_source_for_seal_at(root, "api_audit").unwrap();
        write_source(root, API_AUDIT_FILE, &[historical, fresh.clone()]);
        seal_payload_at(root, "api_audit", &fresh).unwrap();
        assert!(verify_data_root(root).ok);

        write_source(
            root,
            API_AUDIT_FILE,
            &[json!({"n": 0, "legacy": false}), fresh],
        );
        assert!(!verify_data_root(root).ok);
    }

    #[test]
    fn deleted_chain_line_fails_closed() {
        let _env = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempdir().unwrap();
        let root = dir.path();
        let first = json!({"n": 1});
        let second = json!({"n": 2});
        write_source(root, API_AUDIT_FILE, &[first.clone(), second.clone()]);
        seal_payload_at(root, "api_audit", &first).unwrap();
        seal_payload_at(root, "api_audit", &second).unwrap();
        let path = chain_path(root);
        let content = std::fs::read_to_string(&path).unwrap();
        let first_line = content.lines().next().unwrap();
        std::fs::write(&path, format!("{first_line}\n")).unwrap();
        assert!(!verify_data_root(root).ok);
    }

    #[test]
    fn short_signing_key_fails_verification() {
        let _env = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempdir().unwrap();
        let root = dir.path();
        let payload = json!({"n": 1});
        write_source(root, API_AUDIT_FILE, &[payload.clone()]);
        let saved = std::env::var_os(AUDIT_SIGNING_KEY_ENV);
        std::env::remove_var(AUDIT_SIGNING_KEY_ENV);
        seal_payload_at(root, "api_audit", &payload).unwrap();
        assert!(verify_data_root(root).ok);

        std::env::set_var(AUDIT_SIGNING_KEY_ENV, "short-audit-key");
        let report = verify_data_root(root);
        assert!(!report.ok);
        assert_eq!(
            report.error.as_deref(),
            Some("audit signing key is shorter than 32 bytes")
        );
        let seal_error = seal_payload_at(root, "api_audit", &json!({"n": 2})).unwrap_err();
        assert_eq!(seal_error.kind(), std::io::ErrorKind::InvalidInput);

        match saved {
            Some(value) => std::env::set_var(AUDIT_SIGNING_KEY_ENV, value),
            None => std::env::remove_var(AUDIT_SIGNING_KEY_ENV),
        }
    }
}
