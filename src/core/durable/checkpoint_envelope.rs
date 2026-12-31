//! Claims-scoped PDCA checkpoint envelopes for durable resume (docs/30 §5).
//!
//! `commit_checkpoint` writes one immutable [`PdcaCheckpointEnvelope`] per
//! completed step. Resume compares that set with the completed checkpoint
//! activities in engine history. The store opens only from verified claims.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;
use serde::Deserialize;

use super::activity::step_name;
use super::DurableError;
use crate::core::checkpoint::{ClaimsSnapshot, PdcaCheckpointEnvelope};
use crate::core::sa::PdcaStepKind;
use crate::isolation::IsolationClaims;
use crate::memory::l0_store::{L0Store, TenantL0Registry};

/// IRI prefix for durable PDCA envelopes. Distinct from task-boundary IRIs.
pub const DURABLE_ENVELOPE_IRI_PREFIX: &str = "iri://checkpoint/invocation/";

/// In-memory or L0 store of durable checkpoint envelopes.
#[derive(Clone)]
pub struct CheckpointEnvelopeLog {
    inner: Arc<Mutex<LogInner>>,
}

enum LogInner {
    Memory(BTreeMap<String, PdcaCheckpointEnvelope>),
    File {
        path: PathBuf,
        entries: BTreeMap<String, PdcaCheckpointEnvelope>,
    },
    L0(Arc<L0Store>),
}

impl CheckpointEnvelopeLog {
    /// Process-local log used by the mock engine.
    pub fn memory() -> Self {
        Self {
            inner: Arc::new(Mutex::new(LogInner::Memory(BTreeMap::new()))),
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
                message: "failed to open claims-scoped L0 for checkpoint envelopes",
            })?;
        Ok(Self::from_store(store))
    }

    /// Wrap an already claims-minted L0 handle.
    pub fn from_store(store: Arc<L0Store>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(LogInner::L0(store))),
        }
    }

    /// Persist envelopes beside the claims-minted tenant durable directory.
    /// The path is never taken from HTTP input or engine history.
    pub fn open_in_tenant_dir(tenant_dir: &Path) -> Result<Self, DurableError> {
        let path = tenant_dir.join("pdca-envelopes.json");
        let entries = if path.exists() {
            let bytes = fs::read(&path).map_err(|_| DurableError::Engine {
                message: "failed to read checkpoint envelopes",
            })?;
            serde_json::from_slice(&bytes).map_err(|_| DurableError::Engine {
                message: "checkpoint envelope log is malformed",
            })?
        } else {
            BTreeMap::new()
        };
        Ok(Self {
            inner: Arc::new(Mutex::new(LogInner::File { path, entries })),
        })
    }

    /// Persist one envelope for a completed step. A replay of the same
    /// `(invocation, step)` returns the stored envelope and does not write a
    /// second record.
    pub fn commit(
        &self,
        invocation_id: &str,
        step: PdcaStepKind,
        claims: &IsolationClaims,
    ) -> Result<PdcaCheckpointEnvelope, DurableError> {
        let key = envelope_key(invocation_id, step);
        if let Some(existing) = self.get(invocation_id, step)? {
            if existing.claims != ClaimsSnapshot::from(claims) {
                return Err(DurableError::ClaimsMismatch);
            }
            return Ok(existing);
        }
        let envelope = PdcaCheckpointEnvelope {
            envelope_iri: format!(
                "{DURABLE_ENVELOPE_IRI_PREFIX}{invocation_id}/pdca/{}",
                step_name(step)
            ),
            task_iri: task_iri_for(invocation_id),
            step,
            claims: ClaimsSnapshot::from(claims),
            advertised_tools: Vec::new(),
            created_at: jiff::Timestamp::now(),
        };
        let mut inner = self.inner.lock();
        match &mut *inner {
            LogInner::Memory(entries) => {
                entries.insert(key, envelope.clone());
            }
            LogInner::File { path, entries } => {
                entries.insert(key, envelope.clone());
                persist_file(path, entries)?;
            }
            LogInner::L0(store) => {
                let content =
                    serde_json::to_string(&envelope).map_err(|_| DurableError::Engine {
                        message: "failed to serialize checkpoint envelope",
                    })?;
                store.store(&envelope.envelope_iri, &content).map_err(|_| {
                    DurableError::Engine {
                        message: "failed to persist checkpoint envelope",
                    }
                })?;
            }
        }
        Ok(envelope)
    }

    /// Read one envelope. A malformed record is an error.
    pub fn get(
        &self,
        invocation_id: &str,
        step: PdcaStepKind,
    ) -> Result<Option<PdcaCheckpointEnvelope>, DurableError> {
        Ok(self
            .list(invocation_id)?
            .into_iter()
            .find(|envelope| envelope.step == step))
    }

    /// Every envelope for `invocation_id`, in PDCA order. Cross-claim or
    /// malformed records fail closed.
    pub fn list(&self, invocation_id: &str) -> Result<Vec<PdcaCheckpointEnvelope>, DurableError> {
        let prefix = format!("{DURABLE_ENVELOPE_IRI_PREFIX}{invocation_id}/pdca/");
        let mut envelopes = match &*self.inner.lock() {
            LogInner::Memory(entries) | LogInner::File { entries, .. } => entries
                .values()
                .filter(|envelope| envelope.task_iri == task_iri_for(invocation_id))
                .cloned()
                .collect::<Vec<_>>(),
            LogInner::L0(store) => {
                let entries =
                    store
                        .scan_iri_prefix(&prefix, 100)
                        .map_err(|_| DurableError::Engine {
                            message: "failed to read checkpoint envelopes",
                        })?;
                let mut parsed = Vec::with_capacity(entries.len());
                for entry in entries {
                    let envelope: PdcaCheckpointEnvelope = serde_json::from_str(&entry.content)
                        .map_err(|_| DurableError::Engine {
                            message: "checkpoint envelope is malformed",
                        })?;
                    parsed.push(envelope);
                }
                parsed
            }
        };
        envelopes.sort_by_key(|envelope| step_order(envelope.step));
        Ok(envelopes)
    }

    /// Test hook: persist a raw envelope, including a forged claims snapshot.
    #[cfg(test)]
    pub fn insert_raw(&self, envelope: PdcaCheckpointEnvelope) -> Result<(), DurableError> {
        let mut inner = self.inner.lock();
        match &mut *inner {
            LogInner::Memory(entries) => {
                entries.insert(envelope_key_from_iri(&envelope), envelope);
                Ok(())
            }
            LogInner::File { path, entries } => {
                entries.insert(envelope_key_from_iri(&envelope), envelope);
                persist_file(path, entries)
            }
            LogInner::L0(store) => {
                let content =
                    serde_json::to_string(&envelope).map_err(|_| DurableError::Engine {
                        message: "failed to serialize checkpoint envelope",
                    })?;
                store
                    .store(&envelope.envelope_iri, &content)
                    .map_err(|_| DurableError::Engine {
                        message: "failed to persist checkpoint envelope",
                    })
            }
        }
    }
}

/// Completed checkpoint steps from history must equal the envelope set.
pub fn checkpoint_history_matches_envelopes(
    history_steps: &[PdcaStepKind],
    envelopes: &[PdcaCheckpointEnvelope],
    claims: &IsolationClaims,
    invocation_id: &str,
) -> bool {
    let expected = ClaimsSnapshot::from(claims);
    if envelopes.iter().any(|envelope| {
        envelope.claims != expected
            || envelope.task_iri != task_iri_for(invocation_id)
            || envelope.envelope_iri.is_empty()
    }) {
        return false;
    }
    let envelope_steps: Vec<PdcaStepKind> =
        envelopes.iter().map(|envelope| envelope.step).collect();
    history_steps == envelope_steps.as_slice() && is_pdca_prefix(history_steps)
}

fn is_pdca_prefix(steps: &[PdcaStepKind]) -> bool {
    const ORDER: [PdcaStepKind; 4] = [
        PdcaStepKind::Plan,
        PdcaStepKind::Do,
        PdcaStepKind::Check,
        PdcaStepKind::Act,
    ];
    steps
        .iter()
        .enumerate()
        .all(|(index, step)| ORDER.get(index) == Some(step))
}

fn persist_file(
    path: &Path,
    entries: &BTreeMap<String, PdcaCheckpointEnvelope>,
) -> Result<(), DurableError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|_| DurableError::Engine {
            message: "failed to create checkpoint envelope directory",
        })?;
    }
    let bytes = serde_json::to_vec(entries).map_err(|_| DurableError::Engine {
        message: "failed to serialize checkpoint envelopes",
    })?;
    fs::write(path, bytes).map_err(|_| DurableError::Engine {
        message: "failed to persist checkpoint envelopes",
    })
}

fn envelope_key(invocation_id: &str, step: PdcaStepKind) -> String {
    format!("{invocation_id}:{}", step_name(step))
}

#[cfg(test)]
fn envelope_key_from_iri(envelope: &PdcaCheckpointEnvelope) -> String {
    envelope.envelope_iri.clone()
}

/// Task IRI used as the envelope key for a durable invocation.
pub fn task_iri_for(invocation_id: &str) -> String {
    format!("iri://invocation/{invocation_id}")
}

fn step_order(step: PdcaStepKind) -> u8 {
    match step {
        PdcaStepKind::Plan => 0,
        PdcaStepKind::Do => 1,
        PdcaStepKind::Check => 2,
        PdcaStepKind::Act => 3,
    }
}

/// Parse a completed checkpoint activity input.
pub fn checkpoint_step_from_input(input: &str) -> Option<PdcaStepKind> {
    #[derive(Deserialize)]
    struct Input {
        step: PdcaStepKind,
    }
    serde_json::from_str::<Input>(input)
        .ok()
        .map(|parsed| parsed.step)
}
