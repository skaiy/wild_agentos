//! Claims-scoped durable audit records (docs/30 §5 and §7).
//!
//! Engine history is not an audit source. Fail-closed resume, nondeterministic
//! replay, and history/envelope mismatch append a record here. The log opens
//! only from verified claims.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use super::DurableError;
use crate::isolation::IsolationClaims;
use crate::memory::l0_store::{L0Store, TenantL0Registry};

/// IRI prefix for durable audit records.
pub const DURABLE_AUDIT_IRI_PREFIX: &str = "iri://durable/audit/";

/// One fail-closed or resume decision. It carries no prompt, claims object,
/// or secret.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurableAuditRecord {
    pub invocation_id: String,
    pub reason: String,
    pub at: String,
}

/// Append-only audit log.
#[derive(Clone)]
pub struct DurableAuditLog {
    inner: Arc<Mutex<LogInner>>,
}

enum LogInner {
    Memory(Vec<DurableAuditRecord>),
    File {
        path: PathBuf,
        records: Vec<DurableAuditRecord>,
    },
    L0 {
        store: Arc<L0Store>,
        seq: u64,
    },
}

impl DurableAuditLog {
    /// Process-local log used by the mock engine.
    pub fn memory() -> Self {
        Self {
            inner: Arc::new(Mutex::new(LogInner::Memory(Vec::new()))),
        }
    }

    /// Open the tenant L0 through [`TenantL0Registry`]. Missing claims fail
    /// closed and create no file.
    pub fn open_for_claims(
        registry: &TenantL0Registry,
        claims: Option<&IsolationClaims>,
    ) -> Result<Self, DurableError> {
        let Some(claims) = claims else {
            return Err(DurableError::MissingClaims);
        };
        let store = registry
            .get_or_open(claims)
            .map_err(|_| DurableError::Engine {
                message: "failed to open claims-scoped L0 for durable audit",
            })?;
        Ok(Self::from_store(store))
    }

    /// Wrap an already claims-minted L0 handle. Sequence continues after any
    /// records already stored for this tenant.
    pub fn from_store(store: Arc<L0Store>) -> Self {
        let seq = store
            .scan_iri_prefix(DURABLE_AUDIT_IRI_PREFIX, 10_000)
            .map(|entries| entries.len() as u64)
            .unwrap_or(0);
        Self {
            inner: Arc::new(Mutex::new(LogInner::L0 { store, seq })),
        }
    }

    /// Persist audit records beside the claims-minted tenant durable directory.
    pub fn open_in_tenant_dir(tenant_dir: &Path) -> Result<Self, DurableError> {
        let path = tenant_dir.join("durable-audit.json");
        let records = if path.exists() {
            let bytes = fs::read(&path).map_err(|_| DurableError::Engine {
                message: "failed to read durable audit log",
            })?;
            serde_json::from_slice(&bytes).map_err(|_| DurableError::Engine {
                message: "durable audit log is malformed",
            })?
        } else {
            Vec::new()
        };
        Ok(Self {
            inner: Arc::new(Mutex::new(LogInner::File { path, records })),
        })
    }

    /// Append one record. A failed persist is an error; the caller still
    /// treats the resume as refused.
    pub fn append(
        &self,
        invocation_id: &str,
        reason: &str,
    ) -> Result<DurableAuditRecord, DurableError> {
        let record = DurableAuditRecord {
            invocation_id: invocation_id.to_string(),
            reason: reason.to_string(),
            at: jiff::Timestamp::now().to_string(),
        };
        let mut inner = self.inner.lock();
        match &mut *inner {
            LogInner::Memory(records) => records.push(record.clone()),
            LogInner::File { path, records } => {
                records.push(record.clone());
                persist_audit_file(path, records)?;
            }
            LogInner::L0 { store, seq } => {
                *seq = seq.saturating_add(1);
                let iri = format!(
                    "{DURABLE_AUDIT_IRI_PREFIX}{invocation_id}/{seq}/{}",
                    record.reason
                );
                let content = serde_json::to_string(&record).map_err(|_| DurableError::Engine {
                    message: "failed to serialize durable audit record",
                })?;
                store
                    .store(&iri, &content)
                    .map_err(|_| DurableError::Engine {
                        message: "failed to persist durable audit record",
                    })?;
            }
        }
        Ok(record)
    }

    /// Records for one invocation, oldest first.
    pub fn list(&self, invocation_id: &str) -> Result<Vec<DurableAuditRecord>, DurableError> {
        match &*self.inner.lock() {
            LogInner::Memory(records) | LogInner::File { records, .. } => Ok(records
                .iter()
                .filter(|record| record.invocation_id == invocation_id)
                .cloned()
                .collect()),
            LogInner::L0 { store, .. } => {
                let prefix = format!("{DURABLE_AUDIT_IRI_PREFIX}{invocation_id}/");
                let entries =
                    store
                        .scan_iri_prefix(&prefix, 1_000)
                        .map_err(|_| DurableError::Engine {
                            message: "failed to read durable audit records",
                        })?;
                let mut records = Vec::with_capacity(entries.len());
                for entry in entries {
                    let record: DurableAuditRecord =
                        serde_json::from_str(&entry.content).map_err(|_| DurableError::Engine {
                            message: "durable audit record is malformed",
                        })?;
                    records.push(record);
                }
                Ok(records)
            }
        }
    }
}

fn persist_audit_file(path: &Path, records: &[DurableAuditRecord]) -> Result<(), DurableError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|_| DurableError::Engine {
            message: "failed to create durable audit directory",
        })?;
    }
    let bytes = serde_json::to_vec(records).map_err(|_| DurableError::Engine {
        message: "failed to serialize durable audit log",
    })?;
    fs::write(path, bytes).map_err(|_| DurableError::Engine {
        message: "failed to persist durable audit log",
    })
}
