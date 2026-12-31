//! Qualified resume after restart (docs/30 §5 and §7, issue #558).
//!
//! A non-terminal invocation may move to `queued` with reason `resume` only
//! when the switch is on, the instance exists, the claims snapshot matches,
//! definition and policy digests match, engine history agrees with
//! [`crate::core::checkpoint::PdcaCheckpointEnvelope`], and the record is
//! within `resume_max_age`. Any failed gate is fail-closed and audited.

use jiff::{SignedDuration, Timestamp};

use super::checkpoint_envelope::{checkpoint_history_matches_envelopes, CheckpointEnvelopeLog};
use super::{
    claims_snapshot_digest, AttentionReason, ContentDigest, DurableError, DurableExecutor,
    DurablePhase, DurableStatus, InvocationId,
};
use crate::isolation::IsolationClaims;

/// Why a resume gate refused to queue the invocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResumeRefusal {
    SwitchOff,
    MissingInstance,
    MissingSnapshot,
    ForgedSnapshot,
    ScopeChanged,
    DigestMismatch,
    HistoryEnvelopeMismatch,
    Expired,
    NondeterministicReplay,
    NeedsAttention,
}

impl ResumeRefusal {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SwitchOff => "resume_switch_off",
            Self::MissingInstance => "missing_instance",
            Self::MissingSnapshot => "missing_snapshot",
            Self::ForgedSnapshot => "forged_snapshot",
            Self::ScopeChanged => "scope_changed",
            Self::DigestMismatch => "digest_mismatch",
            Self::HistoryEnvelopeMismatch => "history_envelope_mismatch",
            Self::Expired => "resume_max_age",
            Self::NondeterministicReplay => "nondeterministic_replay",
            Self::NeedsAttention => "needs_attention",
        }
    }
}

/// Inputs the invocation store persists for one resume candidate.
#[derive(Clone, Debug)]
pub struct ResumeCandidate {
    pub invocation_id: InvocationId,
    pub tenant_id: String,
    pub project_id: String,
    pub actor_id: String,
    pub claims_snapshot_digest: Option<ContentDigest>,
    pub definition_digest: Option<ContentDigest>,
    pub policy_digest: Option<ContentDigest>,
    pub recorded_at: Timestamp,
}

/// Successful qualification. The caller writes the `queued(resume)` audit.
#[derive(Clone, Debug)]
pub struct QualifiedResume {
    pub status: DurableStatus,
}

/// Check every docs/30 resume gate except slot and lease acquisition.
pub async fn qualify_resume(
    executor: &dyn DurableExecutor,
    envelopes: &CheckpointEnvelopeLog,
    claims: &IsolationClaims,
    candidate: &ResumeCandidate,
    resume_on_restart: bool,
    resume_max_age: SignedDuration,
    now: Timestamp,
) -> Result<QualifiedResume, ResumeRefusal> {
    if !resume_on_restart {
        return Err(ResumeRefusal::SwitchOff);
    }
    if candidate.tenant_id != claims.tenant_id()
        || candidate.project_id != claims.project_id()
        || candidate.actor_id != claims.actor_id()
    {
        return Err(ResumeRefusal::ScopeChanged);
    }
    let Some(stored_snapshot) = candidate.claims_snapshot_digest.as_ref() else {
        return Err(ResumeRefusal::MissingSnapshot);
    };
    let expected_snapshot = claims_snapshot_digest(claims);
    if stored_snapshot != &expected_snapshot {
        return Err(ResumeRefusal::ForgedSnapshot);
    }
    if now.duration_since(candidate.recorded_at) > resume_max_age {
        return Err(ResumeRefusal::Expired);
    }
    let status = match executor.query_status(&candidate.invocation_id).await {
        Ok(status) => status,
        Err(DurableError::NotFound { .. }) => return Err(ResumeRefusal::MissingInstance),
        Err(_) => return Err(ResumeRefusal::MissingInstance),
    };
    if status.claims_snapshot_digest != expected_snapshot {
        return Err(ResumeRefusal::ForgedSnapshot);
    }
    if let Some(definition) = &candidate.definition_digest {
        if definition != &status.definition_digest {
            return Err(ResumeRefusal::DigestMismatch);
        }
    }
    if let Some(policy) = &candidate.policy_digest {
        if policy != &status.policy_digest {
            return Err(ResumeRefusal::DigestMismatch);
        }
    }
    if matches!(
        status.phase,
        DurablePhase::NeedsAttention {
            reason: AttentionReason::NondeterministicReplay
        }
    ) {
        return Err(ResumeRefusal::NondeterministicReplay);
    }
    if matches!(status.phase, DurablePhase::NeedsAttention { .. }) {
        return Err(ResumeRefusal::NeedsAttention);
    }
    let envelopes = envelopes
        .list(candidate.invocation_id.as_str())
        .map_err(|_| ResumeRefusal::HistoryEnvelopeMismatch)?;
    if !checkpoint_history_matches_envelopes(
        &status.completed_checkpoint_steps,
        &envelopes,
        claims,
        candidate.invocation_id.as_str(),
    ) {
        return Err(ResumeRefusal::HistoryEnvelopeMismatch);
    }
    Ok(QualifiedResume { status })
}

/// Open the envelope log only when claims are present.
pub fn open_resume_envelopes(
    registry: &crate::memory::l0_store::TenantL0Registry,
    claims: Option<&IsolationClaims>,
) -> Result<CheckpointEnvelopeLog, DurableError> {
    CheckpointEnvelopeLog::open_for_claims(registry, claims)
}

/// Fail closed when engine checkpoint activities and envelopes disagree.
pub fn require_history_envelope_agreement(
    status: &DurableStatus,
    envelopes: &CheckpointEnvelopeLog,
    claims: &IsolationClaims,
) -> Result<(), DurableError> {
    let records = envelopes.list(status.invocation_id.as_str()).map_err(|_| {
        DurableError::HistoryEnvelopeMismatch {
            id: status.invocation_id.clone(),
        }
    })?;
    if checkpoint_history_matches_envelopes(
        &status.completed_checkpoint_steps,
        &records,
        claims,
        status.invocation_id.as_str(),
    ) {
        Ok(())
    } else {
        Err(DurableError::HistoryEnvelopeMismatch {
            id: status.invocation_id.clone(),
        })
    }
}
