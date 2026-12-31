//! Acceptance tests for activity-backed PDCA and LLM replay (issue #556).

use std::sync::Arc;

use jiff::{SignedDuration, Timestamp};

use super::{
    claims_snapshot_digest, ContentDigest, DurableExecutor, DurablePdcaProgram, DurablePhase,
    DurableStart, DurableUsage, LlmCallSpec, MockDurableExecutor, MockLlmGateway,
    INVOCATION_WORKFLOW_COMPATIBILITY_VERSION, INVOCATION_WORKFLOW_NAME,
};
use crate::isolation::IsolationClaims;

fn claims() -> IsolationClaims {
    IsolationClaims::from_verified("acme", "research_1", "replay").unwrap()
}

fn request(id: &str, owner: &IsolationClaims) -> DurableStart {
    DurableStart {
        invocation_id: super::InvocationId::new(id).unwrap(),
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

fn expected_usage() -> DurableUsage {
    DurableUsage {
        llm_calls: 1,
        input_tokens: 11,
        output_tokens: 7,
    }
}

#[tokio::test]
async fn mock_gateway_counts_usage_once_after_resume() {
    let exec = MockDurableExecutor::new();
    let gateway = Arc::new(MockLlmGateway::new("planned", 11, 7));
    exec.set_llm_gateway(gateway.clone());
    let owner = claims();
    exec.bind_claims(&owner);
    let start = request("inv_usage_once", &owner);
    exec.start_pdca(start.clone(), program()).await.unwrap();
    let first = exec.query_status(&start.invocation_id).await.unwrap();
    assert_eq!(first.phase, DurablePhase::Succeeded);
    assert_eq!(first.usage, expected_usage());
    assert_eq!(gateway.calls(), 1);
    let digest = first.history_digest.clone();

    let resumed = exec.resume_all_for_tenant(&owner).await.unwrap();
    assert_eq!(resumed.replayed, vec![start.invocation_id.clone()]);
    assert_eq!(resumed.already_terminal, vec![start.invocation_id.clone()]);
    let after = exec.query_status(&start.invocation_id).await.unwrap();
    assert_eq!(after.phase, DurablePhase::Succeeded);
    assert_eq!(after.usage, expected_usage());
    assert_eq!(after.history_digest, digest);
    assert_eq!(gateway.calls(), 1);

    exec.resume_all_for_tenant(&owner).await.unwrap();
    let again = exec.query_status(&start.invocation_id).await.unwrap();
    assert_eq!(again.usage, expected_usage());
    assert_eq!(again.history_digest, digest);
    assert_eq!(gateway.calls(), 1);
}

#[tokio::test]
async fn llm_replay_returns_the_recorded_result_without_a_second_call() {
    let exec = MockDurableExecutor::new();
    let gateway = Arc::new(MockLlmGateway::new("planned", 11, 7));
    exec.set_llm_gateway(gateway.clone());
    let owner = claims();
    exec.bind_claims(&owner);
    let start = request("inv_replay_llm", &owner);
    exec.interrupt_after_activities(2);
    exec.start_pdca(start.clone(), program()).await.unwrap();
    let interrupted = exec.query_status(&start.invocation_id).await.unwrap();
    assert_eq!(interrupted.phase, DurablePhase::Running);
    assert_eq!(interrupted.usage, expected_usage());
    assert_eq!(gateway.calls(), 1);
    assert!(interrupted.activity_count >= 2);

    let first = exec.resume_all_for_tenant(&owner).await.unwrap();
    let second = exec.resume_all_for_tenant(&owner).await.unwrap();
    assert_eq!(first.history_digest, second.history_digest);
    let done = exec.query_status(&start.invocation_id).await.unwrap();
    assert_eq!(done.phase, DurablePhase::Succeeded);
    assert_eq!(done.usage, expected_usage());
    assert_eq!(gateway.calls(), 1);
    assert!(done.activity_count > interrupted.activity_count);
}

#[tokio::test]
async fn replay_of_recorded_history_is_stable() {
    let exec = MockDurableExecutor::new();
    let gateway = Arc::new(MockLlmGateway::new("planned", 11, 7));
    exec.set_llm_gateway(gateway.clone());
    let owner = claims();
    exec.bind_claims(&owner);
    let start = request("inv_replay_stable", &owner);
    exec.start_pdca(start.clone(), program()).await.unwrap();
    let before = exec.query_status(&start.invocation_id).await.unwrap();
    exec.resume_all_for_tenant(&owner).await.unwrap();
    let mid = exec.query_status(&start.invocation_id).await.unwrap();
    exec.resume_all_for_tenant(&owner).await.unwrap();
    let after = exec.query_status(&start.invocation_id).await.unwrap();
    assert_eq!(before.history_digest, mid.history_digest);
    assert_eq!(mid.history_digest, after.history_digest);
    assert_eq!(before.usage, after.usage);
    assert_eq!(gateway.calls(), 1);
}
