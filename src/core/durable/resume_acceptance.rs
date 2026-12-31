//! Acceptance tests for audited restart resume (issue #558).

use jiff::{SignedDuration, Timestamp};

use super::resume::{qualify_resume, ResumeCandidate, ResumeRefusal};
use super::{
    claims_snapshot_digest, AttentionReason, ContentDigest, DurableError, DurableExecutor,
    DurablePdcaProgram, DurablePhase, DurableStart, InvocationId, LlmCallSpec, MockDurableExecutor,
    MockLlmGateway, INVOCATION_WORKFLOW_COMPATIBILITY_VERSION, INVOCATION_WORKFLOW_NAME,
};
use crate::core::sa::PdcaStepKind;
use crate::isolation::IsolationClaims;

fn claims() -> IsolationClaims {
    IsolationClaims::from_verified("acme", "research_1", "owner").unwrap()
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

fn program() -> DurablePdcaProgram {
    DurablePdcaProgram::plan_llm(LlmCallSpec {
        model: "mock-model".to_string(),
        prompt: "plan the work".to_string(),
        tool_schema_digest: ContentDigest::sha256(b"tools-v1"),
        temperature_milli: Some(0),
    })
}

fn candidate(id: &str, owner: &IsolationClaims) -> ResumeCandidate {
    ResumeCandidate {
        invocation_id: InvocationId::new(id).unwrap(),
        tenant_id: owner.tenant_id().to_string(),
        project_id: owner.project_id().to_string(),
        actor_id: owner.actor_id().to_string(),
        claims_snapshot_digest: Some(claims_snapshot_digest(owner)),
        definition_digest: Some(ContentDigest::sha256(b"definition-v1")),
        policy_digest: Some(ContentDigest::sha256(b"policy-v1")),
        recorded_at: Timestamp::now(),
    }
}

#[tokio::test]
async fn matching_history_and_envelope_qualify_resume() {
    let exec = MockDurableExecutor::new();
    let gateway = std::sync::Arc::new(MockLlmGateway::new("planned", 11, 7));
    exec.set_llm_gateway(gateway);
    let owner = claims();
    exec.bind_claims(&owner);
    let start = request("inv_match", &owner);
    exec.interrupt_after_activities(3);
    exec.start_pdca(start.clone(), program()).await.unwrap();
    let status = exec.query_status(&start.invocation_id).await.unwrap();
    assert!(!status.completed_checkpoint_steps.is_empty());
    qualify_resume(
        &exec,
        &exec.checkpoint_envelopes(),
        &owner,
        &candidate("inv_match", &owner),
        true,
        SignedDuration::from_hours(24),
        Timestamp::now(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn history_envelope_mismatch_fails_closed_and_keeps_audit() {
    let exec = MockDurableExecutor::new();
    let gateway = std::sync::Arc::new(MockLlmGateway::new("planned", 11, 7));
    exec.set_llm_gateway(gateway);
    let owner = claims();
    exec.bind_claims(&owner);
    let start = request("inv_mismatch", &owner);
    exec.start_pdca(start.clone(), program()).await.unwrap();
    exec.drop_checkpoint_envelope("inv_mismatch", PdcaStepKind::Plan);
    let refused = qualify_resume(
        &exec,
        &exec.checkpoint_envelopes(),
        &owner,
        &candidate("inv_mismatch", &owner),
        true,
        SignedDuration::from_hours(24),
        Timestamp::now(),
    )
    .await
    .unwrap_err();
    assert_eq!(refused, ResumeRefusal::HistoryEnvelopeMismatch);
    let err = exec.resume_all_for_tenant(&owner).await.unwrap_err();
    assert_eq!(
        err,
        DurableError::HistoryEnvelopeMismatch {
            id: start.invocation_id.clone(),
        }
    );
    let audit = exec.audit_log().list("inv_mismatch").unwrap();
    assert!(audit
        .iter()
        .any(|record| record.reason == "history_envelope_mismatch"));
    let status = exec.query_status(&start.invocation_id).await.unwrap();
    assert_eq!(
        status.phase,
        DurablePhase::NeedsAttention {
            reason: AttentionReason::HistoryEnvelopeMismatch,
        }
    );
}

#[tokio::test]
async fn nondeterministic_replay_fails_closed_and_writes_audit() {
    let exec = MockDurableExecutor::new();
    let owner = claims();
    exec.bind_claims(&owner);
    let start = request("inv_drift_audit", &owner);
    exec.start(start.clone()).await.unwrap();
    exec.inject_replay_drift();
    assert_eq!(
        exec.resume_all_for_tenant(&owner).await.unwrap_err(),
        DurableError::NondeterministicReplay {
            id: start.invocation_id.clone(),
        }
    );
    let audit = exec.audit_log().list("inv_drift_audit").unwrap();
    assert!(audit
        .iter()
        .any(|record| record.reason == "nondeterministic_replay"));
}

#[tokio::test]
async fn retrying_the_same_durable_id_does_not_start_a_second_run() {
    let exec = MockDurableExecutor::new();
    let gateway = std::sync::Arc::new(MockLlmGateway::new("planned", 11, 7));
    exec.set_llm_gateway(gateway.clone());
    let owner = claims();
    exec.bind_claims(&owner);
    let start = request("inv_retry_once", &owner);
    exec.start_pdca(start.clone(), program()).await.unwrap();
    let first = exec.query_status(&start.invocation_id).await.unwrap();
    assert_eq!(gateway.calls(), 1);
    let again = exec.start(start.clone()).await.unwrap_err();
    assert_eq!(
        again,
        DurableError::AlreadyExists {
            id: start.invocation_id.clone(),
        }
    );
    exec.resume_all_for_tenant(&owner).await.unwrap();
    let after = exec.query_status(&start.invocation_id).await.unwrap();
    assert_eq!(after.usage, first.usage);
    assert_eq!(gateway.calls(), 1);
}

#[tokio::test]
async fn resume_switch_off_does_not_qualify() {
    let exec = MockDurableExecutor::new();
    let owner = claims();
    exec.bind_claims(&owner);
    let start = request("inv_switch_off", &owner);
    exec.start(start).await.unwrap();
    let refused = qualify_resume(
        &exec,
        &exec.checkpoint_envelopes(),
        &owner,
        &candidate("inv_switch_off", &owner),
        false,
        SignedDuration::from_hours(24),
        Timestamp::now(),
    )
    .await
    .unwrap_err();
    assert_eq!(refused, ResumeRefusal::SwitchOff);
}
