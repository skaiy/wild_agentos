//! Qualified restart resume for invocations (docs/30 §7, issue #558).
//!
//! With `invocations.resume_on_restart` off, this module is not called and
//! startup keeps the historical `failed/interrupted` recovery. With the
//! switch on, each non-terminal record is qualified, audited, and either
//! moved to `queued` with reason `resume` or failed closed.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use jiff::Timestamp;

use super::invocations_store::{Invocation, InvocationStore, InvocationStoreConfig};
use crate::core::durable::{
    qualify_resume, ContentDigest, DurableExecutor, InvocationId, ResumeCandidate, ResumeRefusal,
    TenantDurableRegistry,
};
use crate::isolation::IsolationClaims;
use crate::memory::l0_store::TenantL0Registry;

/// Outcome of one restart resume pass.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ResumePassReport {
    pub resumed: usize,
    pub refused: usize,
}

/// Qualify and resume every non-terminal invocation. Paths come only from
/// verified claims reconstructed from the persisted record.
pub(crate) async fn resume_non_terminal_invocations(
    store: &InvocationStore,
    config: InvocationStoreConfig,
    durable_root: &Path,
    l0_root: &Path,
) -> ResumePassReport {
    let mut report = ResumePassReport::default();
    if !config.resume_on_restart {
        return report;
    }
    let records = store.non_terminal_records().await;
    let l0 = Arc::new(TenantL0Registry::new(l0_root));
    let durable = TenantDurableRegistry::new(durable_root).with_l0_registry(Arc::clone(&l0));
    for record in records {
        match resume_one(store, &record, config, &durable, &l0).await {
            Ok(true) => report.resumed += 1,
            Ok(false) | Err(_) => report.refused += 1,
        }
    }
    report
}

async fn resume_one(
    store: &InvocationStore,
    record: &Invocation,
    config: InvocationStoreConfig,
    durable: &TenantDurableRegistry,
    l0: &TenantL0Registry,
) -> Result<bool, ()> {
    let claims = IsolationClaims::from_verified(
        record.tenant_id.clone(),
        record.project_id.clone(),
        record.actor_id.clone(),
    )
    .map_err(|_| ())?;
    let envelopes = match crate::core::durable::resume::open_resume_envelopes(l0, Some(&claims)) {
        Ok(envelopes) => envelopes,
        Err(_) => {
            let _ = store
                .refuse_resume(&claims, &record.id, ResumeRefusal::MissingSnapshot.as_str())
                .await;
            return Ok(false);
        }
    };
    let executor = match crate::core::durable::open_tenant_runtime(durable, Some(&claims)).await {
        Ok(executor) => executor,
        Err(_) => {
            let _ = store
                .refuse_resume(&claims, &record.id, "missing_claims")
                .await;
            return Ok(false);
        }
    };
    let candidate = candidate_from_record(record);
    let now = Timestamp::now();
    match qualify_resume(
        executor.as_ref(),
        &envelopes,
        &claims,
        &candidate,
        config.resume_on_restart,
        config.resume_max_age,
        now,
    )
    .await
    {
        Ok(_) => {
            if executor.resume_all_for_tenant(&claims).await.is_err() {
                let _ = store
                    .refuse_resume(
                        &claims,
                        &record.id,
                        ResumeRefusal::HistoryEnvelopeMismatch.as_str(),
                    )
                    .await;
                return Ok(false);
            }
            store
                .mark_queued_for_resume(&claims, &record.id)
                .await
                .map_err(|_| ())?;
            Ok(true)
        }
        Err(refusal) => {
            let _ = store
                .refuse_resume(&claims, &record.id, refusal.as_str())
                .await;
            Ok(false)
        }
    }
}

fn candidate_from_record(record: &Invocation) -> ResumeCandidate {
    let recorded_at = record
        .updated_at
        .parse::<Timestamp>()
        .or_else(|_| record.created_at.parse::<Timestamp>())
        .unwrap_or_else(|_| Timestamp::now());
    ResumeCandidate {
        invocation_id: InvocationId::new(record.id.clone()).unwrap_or_else(|_| {
            InvocationId::new("inv_invalid").expect("fallback invocation id is valid")
        }),
        tenant_id: record.tenant_id.clone(),
        project_id: record.project_id.clone(),
        actor_id: record.actor_id.clone(),
        claims_snapshot_digest: record
            .claims_snapshot_digest
            .as_deref()
            .and_then(|value| ContentDigest::parse(value).ok()),
        definition_digest: record
            .definition_digest
            .as_deref()
            .and_then(|value| ContentDigest::parse(value).ok()),
        policy_digest: record
            .policy_digest
            .as_deref()
            .and_then(|value| ContentDigest::parse(value).ok()),
        recorded_at,
    }
}

/// Durable and L0 roots derived from the process data directory.
pub(crate) fn resume_storage_roots(data_dir: &Path) -> (PathBuf, PathBuf) {
    (data_dir.join("durable"), data_dir.join("l0"))
}
