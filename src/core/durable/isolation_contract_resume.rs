//! `isolation_contract_resume` negative suite (docs/30 §7, issue #558).

use std::sync::Arc;

use jiff::{SignedDuration, Timestamp};

use super::checkpoint_envelope::CheckpointEnvelopeLog;
use super::resume::{qualify_resume, ResumeCandidate, ResumeRefusal};
use super::{
    claims_snapshot_digest, open_tenant_runtime, ContentDigest, DurableExecutor, DurableStart,
    InvocationId, MockDurableExecutor, TenantDurableRegistry,
    INVOCATION_WORKFLOW_COMPATIBILITY_VERSION, INVOCATION_WORKFLOW_NAME,
};
use crate::isolation::IsolationClaims;
use crate::memory::l0_store::TenantL0Registry;

fn claims(tenant: &str, project: &str, actor: &str) -> IsolationClaims {
    IsolationClaims::from_verified(tenant, project, actor).unwrap()
}

fn request(id: &str, owner: &IsolationClaims) -> DurableStart {
    DurableStart {
        invocation_id: InvocationId::new(id).unwrap(),
        claims_snapshot_digest: claims_snapshot_digest(owner),
        definition_digest: ContentDigest::sha256(b"definition-v1"),
        policy_digest: ContentDigest::sha256(b"policy-v1"),
        deadline: Some(Timestamp::now() + SignedDuration::from_hours(24)),
        input_ref: None,
        workflow_name: INVOCATION_WORKFLOW_NAME.to_string(),
        workflow_compatibility_version: INVOCATION_WORKFLOW_COMPATIBILITY_VERSION,
    }
}

fn candidate(id: &str, owner: &IsolationClaims, digest: Option<ContentDigest>) -> ResumeCandidate {
    ResumeCandidate {
        invocation_id: InvocationId::new(id).unwrap(),
        tenant_id: owner.tenant_id().to_string(),
        project_id: owner.project_id().to_string(),
        actor_id: owner.actor_id().to_string(),
        claims_snapshot_digest: digest,
        definition_digest: Some(ContentDigest::sha256(b"definition-v1")),
        policy_digest: Some(ContentDigest::sha256(b"policy-v1")),
        recorded_at: Timestamp::now(),
    }
}

fn max_age() -> SignedDuration {
    SignedDuration::from_hours(24)
}

#[tokio::test]
async fn isolation_contract_resume_rejects_missing_snapshot() {
    let exec = MockDurableExecutor::new();
    let owner = claims("acme", "research_1", "owner");
    exec.bind_claims(&owner);
    let start = request("inv_missing_snap", &owner);
    exec.start(start.clone()).await.unwrap();
    let envelopes = exec.checkpoint_envelopes();
    let refused = qualify_resume(
        &exec,
        &envelopes,
        &owner,
        &candidate("inv_missing_snap", &owner, None),
        true,
        max_age(),
        Timestamp::now(),
    )
    .await
    .unwrap_err();
    assert_eq!(refused, ResumeRefusal::MissingSnapshot);
    assert_eq!(
        exec.query_status(&start.invocation_id).await.unwrap().phase,
        super::DurablePhase::Running
    );
}

#[tokio::test]
async fn isolation_contract_resume_rejects_forged_snapshot() {
    let exec = MockDurableExecutor::new();
    let owner = claims("acme", "research_1", "owner");
    exec.bind_claims(&owner);
    let mut start = request("inv_forged_snap", &owner);
    start.claims_snapshot_digest = ContentDigest::sha256(b"forged-snapshot");
    exec.start(start.clone()).await.unwrap();
    let envelopes = exec.checkpoint_envelopes();
    let refused = qualify_resume(
        &exec,
        &envelopes,
        &owner,
        &candidate(
            "inv_forged_snap",
            &owner,
            Some(ContentDigest::sha256(b"forged-snapshot")),
        ),
        true,
        max_age(),
        Timestamp::now(),
    )
    .await
    .unwrap_err();
    assert_eq!(refused, ResumeRefusal::ForgedSnapshot);
}

#[tokio::test]
async fn isolation_contract_resume_rejects_scope_change() {
    let exec = MockDurableExecutor::new();
    let owner = claims("acme", "research_1", "owner");
    let other_project = claims("acme", "research_2", "owner");
    let other_actor = claims("acme", "research_1", "other");
    let other_tenant = claims("beta", "research_1", "owner");
    exec.bind_claims(&owner);
    let start = request("inv_scope_change", &owner);
    exec.start(start.clone()).await.unwrap();
    let envelopes = exec.checkpoint_envelopes();
    let stored = candidate(
        "inv_scope_change",
        &owner,
        Some(claims_snapshot_digest(&owner)),
    );
    for changed in [&other_project, &other_actor, &other_tenant] {
        let refused = qualify_resume(
            &exec,
            &envelopes,
            changed,
            &stored,
            true,
            max_age(),
            Timestamp::now(),
        )
        .await
        .unwrap_err();
        assert_eq!(refused, ResumeRefusal::ScopeChanged);
    }
    let skipped = exec.resume_all_for_tenant(&other_actor).await.unwrap();
    assert!(skipped.replayed.is_empty());
}

#[tokio::test]
async fn isolation_contract_resume_rejects_open_without_claims() {
    let durable_root = tempfile::tempdir().unwrap();
    let l0_root = tempfile::tempdir().unwrap();
    let durable = TenantDurableRegistry::new(durable_root.path());
    let l0 = TenantL0Registry::new(l0_root.path());
    assert!(matches!(
        open_tenant_runtime(&durable, None).await,
        Err(super::DurableError::MissingClaims)
    ));
    assert!(matches!(
        CheckpointEnvelopeLog::open_for_claims(&l0, None),
        Err(super::DurableError::MissingClaims)
    ));
    assert!(matches!(
        super::DurableAuditLog::open_for_claims(&l0, None),
        Err(super::DurableError::MissingClaims)
    ));
    assert!(std::fs::read_dir(durable_root.path())
        .unwrap()
        .next()
        .is_none());
    assert!(std::fs::read_dir(l0_root.path()).unwrap().next().is_none());
}

#[tokio::test]
async fn isolation_contract_resume_duroxide_open_without_claims_creates_no_store() {
    let root = tempfile::tempdir().unwrap();
    let registry = TenantDurableRegistry::new(root.path());
    assert!(open_tenant_runtime(&registry, None).await.is_err());
    assert!(std::fs::read_dir(root.path()).unwrap().next().is_none());
    let _ = Arc::new(registry);
}
