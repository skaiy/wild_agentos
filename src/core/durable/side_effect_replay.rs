//! Acceptance tests for the three tool replay policies (issue #557).

use std::sync::Arc;

use jiff::{SignedDuration, Timestamp};
use serde_json::json;

use super::{
    claims_snapshot_digest, AttentionReason, ContentDigest, DurableExecutor, DurablePdcaProgram,
    DurablePhase, DurableStart, MockDurableExecutor, MockToolRuntime, SideEffectLedger,
    SideEffectPolicy, ToolCallFault, ToolCallSpec, INVOCATION_WORKFLOW_COMPATIBILITY_VERSION,
    INVOCATION_WORKFLOW_NAME,
};
use crate::isolation::IsolationClaims;
use crate::memory::l0_store::TenantL0Registry;
use crate::tools::replay_policy::ReconcileProof;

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

fn tool_program(name: &str, sandbox: bool) -> DurablePdcaProgram {
    let mut spec = ToolCallSpec::new(name, json!({"path": "notes.txt"})).unwrap();
    if sandbox {
        spec = spec.sandbox();
    }
    DurablePdcaProgram::do_tool(spec)
}

struct Harness {
    _l0: tempfile::TempDir,
    exec: MockDurableExecutor,
    runtime: Arc<MockToolRuntime>,
}

fn harness() -> Harness {
    let l0 = tempfile::tempdir().unwrap();
    let registry = TenantL0Registry::new(l0.path());
    let owner = claims();
    let ledger = SideEffectLedger::open_for_claims(&registry, Some(&owner)).unwrap();
    let exec = MockDurableExecutor::new();
    let runtime = Arc::new(MockToolRuntime::new(json!({"ok": true})));
    exec.set_side_effect_ledger(ledger);
    exec.set_tool_runtime(runtime.clone());
    exec.bind_claims(&owner);
    Harness {
        _l0: l0,
        exec,
        runtime,
    }
}

#[tokio::test]
async fn replay_safe_is_replayed_after_an_unknown_attempt() {
    let harness = harness();
    harness
        .runtime
        .declare("file_read", SideEffectPolicy::ReplaySafe);
    let owner = claims();
    let start = request("inv_replay_safe", &owner);
    harness.exec.interrupt_tool(ToolCallFault::AfterIntent);
    harness
        .exec
        .start_pdca(start.clone(), tool_program("file_read", false))
        .await
        .unwrap();
    let interrupted = harness
        .exec
        .query_status(&start.invocation_id)
        .await
        .unwrap();
    assert_eq!(interrupted.phase, DurablePhase::Running);
    assert_eq!(harness.runtime.calls(), 0);

    harness.exec.resume_all_for_tenant(&owner).await.unwrap();
    let done = harness
        .exec
        .query_status(&start.invocation_id)
        .await
        .unwrap();
    assert_eq!(done.phase, DurablePhase::Succeeded);
    assert_eq!(harness.runtime.calls(), 1);
}

#[tokio::test]
async fn reconcile_replays_only_after_proving_no_side_effect() {
    let harness = harness();
    harness
        .runtime
        .declare("file_write", SideEffectPolicy::Reconcile);
    harness
        .runtime
        .set_reconcile("file_write", ReconcileProof::NoEffect);
    let owner = claims();
    let start = request("inv_reconcile_ok", &owner);
    harness.exec.interrupt_tool(ToolCallFault::AfterExecute);
    harness
        .exec
        .start_pdca(start.clone(), tool_program("file_write", false))
        .await
        .unwrap();
    assert_eq!(harness.runtime.calls(), 1);

    harness.exec.resume_all_for_tenant(&owner).await.unwrap();
    let done = harness
        .exec
        .query_status(&start.invocation_id)
        .await
        .unwrap();
    assert_eq!(done.phase, DurablePhase::Succeeded);
    assert_eq!(harness.runtime.reconcile_calls(), 1);
    assert_eq!(harness.runtime.calls(), 2);
}

#[tokio::test]
async fn reconcile_without_proof_goes_to_human_review() {
    let harness = harness();
    harness
        .runtime
        .declare("file_write", SideEffectPolicy::Reconcile);
    harness
        .runtime
        .set_reconcile("file_write", ReconcileProof::Unknown);
    let owner = claims();
    let start = request("inv_reconcile_unknown", &owner);
    harness.exec.interrupt_tool(ToolCallFault::AfterIntent);
    harness
        .exec
        .start_pdca(start.clone(), tool_program("file_write", false))
        .await
        .unwrap();

    harness.exec.resume_all_for_tenant(&owner).await.unwrap();
    let attention = harness
        .exec
        .query_status(&start.invocation_id)
        .await
        .unwrap();
    assert_eq!(
        attention.phase,
        DurablePhase::NeedsAttention {
            reason: AttentionReason::UnknownSideEffect,
        }
    );
    assert_eq!(harness.runtime.calls(), 0);
}

#[tokio::test]
async fn never_replay_and_undeclared_tools_are_not_blindly_replayed() {
    let harness = harness();
    harness
        .runtime
        .declare("bash", SideEffectPolicy::NeverReplay);
    let owner = claims();
    let declared = request("inv_never", &owner);
    harness.exec.interrupt_tool(ToolCallFault::AfterIntent);
    harness
        .exec
        .start_pdca(declared.clone(), tool_program("bash", false))
        .await
        .unwrap();
    harness.exec.resume_all_for_tenant(&owner).await.unwrap();
    let attention = harness
        .exec
        .query_status(&declared.invocation_id)
        .await
        .unwrap();
    assert_eq!(
        attention.phase,
        DurablePhase::NeedsAttention {
            reason: AttentionReason::UnknownSideEffect,
        }
    );
    assert_eq!(harness.runtime.calls(), 0);

    let undeclared = request("inv_undeclared", &owner);
    harness.exec.interrupt_tool(ToolCallFault::AfterIntent);
    harness
        .exec
        .start_pdca(undeclared.clone(), tool_program("custom_write", false))
        .await
        .unwrap();
    harness.exec.resume_all_for_tenant(&owner).await.unwrap();
    let attention = harness
        .exec
        .query_status(&undeclared.invocation_id)
        .await
        .unwrap();
    assert_eq!(
        attention.phase,
        DurablePhase::NeedsAttention {
            reason: AttentionReason::UnknownSideEffect,
        }
    );
    assert_eq!(harness.runtime.calls(), 0);
}

#[tokio::test]
async fn sandbox_execution_is_never_replayed() {
    let harness = harness();
    harness
        .runtime
        .declare("file_read", SideEffectPolicy::ReplaySafe);
    let owner = claims();
    let start = request("inv_sandbox", &owner);
    harness.exec.interrupt_tool(ToolCallFault::AfterIntent);
    harness
        .exec
        .start_pdca(start.clone(), tool_program("file_read", true))
        .await
        .unwrap();
    harness.exec.resume_all_for_tenant(&owner).await.unwrap();
    let attention = harness
        .exec
        .query_status(&start.invocation_id)
        .await
        .unwrap();
    assert_eq!(
        attention.phase,
        DurablePhase::NeedsAttention {
            reason: AttentionReason::UnknownSideEffect,
        }
    );
    assert_eq!(harness.runtime.calls(), 0);
}
