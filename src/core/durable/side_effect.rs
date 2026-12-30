//! Append-only L0 side-effect ledger and tool replay policies (docs/30 §6,
//! issue #557).
//!
//! Activities are at-least-once. Before a tool runs, the ledger writes an
//! immutable Intent keyed by `(invocation_id, PDCA step, attempt)`. A small
//! mutable lease records owner epoch, attempt, and the observed result.
//! Recovery consults the tool's [`SideEffectPolicy`]:
//!
//! - `replay_safe` may run again;
//! - `reconcile` runs again only after reconcile proves there was no effect;
//! - `never_replay`, undeclared tools, and sandbox execution never blindly
//!   replay. If the ledger cannot prove the tool did not run, the instance
//!   goes to human review.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::activity::step_name;
use super::{ContentDigest, DurableError, InvocationId, MAX_HISTORY_RECORD_BYTES};
use crate::core::sa::PdcaStepKind;
use crate::isolation::IsolationClaims;
use crate::memory::l0_store::{L0Store, TenantL0Registry};
use crate::tools::replay_policy::{effective_side_effect_policy, ReconcileProof, SideEffectPolicy};
use crate::utils::secret_scan::contains_plaintext_secret;

/// Tool activity. Orchestration writes ledger intent before the tool runs.
pub const TOOL_CALL_ACTIVITY: &str = "tool_call";
/// Orchestration output when a tool cannot be replayed safely.
pub const PHASE_NEEDS_ATTENTION: &str = "needs_attention";
/// IRI prefix for append-only ledger records.
pub const SIDE_EFFECT_IRI_PREFIX: &str = "iri://durable/side-effect/";

/// One tool call scheduled by a PDCA step.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ToolCallSpec {
    pub tool_name: String,
    /// Canonical JSON arguments. Stored as text so the program stays `Eq`.
    pub arguments_json: String,
    /// Sandbox execution is `never_replay` regardless of the tool declaration.
    #[serde(default)]
    pub sandbox: bool,
}

impl ToolCallSpec {
    pub fn new(tool_name: impl Into<String>, arguments: Value) -> Result<Self, DurableError> {
        let arguments_json =
            serde_json::to_string(&arguments).map_err(|_| DurableError::Engine {
                message: "failed to serialize tool arguments",
            })?;
        Ok(Self {
            tool_name: tool_name.into(),
            arguments_json,
            sandbox: false,
        })
    }

    pub fn sandbox(mut self) -> Self {
        self.sandbox = true;
        self
    }

    pub fn arguments(&self) -> Result<Value, DurableError> {
        serde_json::from_str(&self.arguments_json).map_err(|_| DurableError::InvalidRequest {
            message: "tool arguments must be valid JSON",
        })
    }
}

/// Canonical tool activity input.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ToolCallActivityInput {
    pub invocation_id: String,
    pub activity_id: String,
    pub step: PdcaStepKind,
    pub tool_name: String,
    pub arguments_json: String,
    pub arguments_digest: ContentDigest,
    pub sandbox: bool,
}

/// Recorded tool activity output.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ToolCallActivityOutput {
    pub tool_name: String,
    pub result_json: String,
    pub replayed: bool,
}

/// Outcome of one `tool_call` delivery.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolCallDecision {
    Completed(ToolCallActivityOutput),
    NeedsHumanReview,
    Interrupted,
}

/// Test fault that stops a tool call after intent or after execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ToolCallFault {
    AfterIntent,
    AfterExecute,
}

/// Runtime that knows registry policy and can execute or reconcile a tool.
#[async_trait]
pub trait DurableToolRuntime: Send + Sync {
    fn declared_policy(&self, tool_name: &str) -> Option<SideEffectPolicy>;
    async fn execute(&self, tool_name: &str, arguments: &Value) -> Result<Value, DurableError>;
    async fn reconcile(
        &self,
        tool_name: &str,
        arguments: &Value,
    ) -> Result<ReconcileProof, DurableError>;
}

/// Counting tool runtime for the three-policy acceptance tests.
pub struct MockToolRuntime {
    declared: Mutex<std::collections::BTreeMap<String, SideEffectPolicy>>,
    reconcile: Mutex<std::collections::BTreeMap<String, ReconcileProof>>,
    calls: AtomicU64,
    reconcile_calls: AtomicU64,
    result: Value,
}

impl MockToolRuntime {
    pub fn new(result: Value) -> Self {
        Self {
            declared: Mutex::new(std::collections::BTreeMap::new()),
            reconcile: Mutex::new(std::collections::BTreeMap::new()),
            calls: AtomicU64::new(0),
            reconcile_calls: AtomicU64::new(0),
            result,
        }
    }

    pub fn declare(&self, tool_name: &str, policy: SideEffectPolicy) {
        self.declared.lock().insert(tool_name.to_string(), policy);
    }

    pub fn set_reconcile(&self, tool_name: &str, proof: ReconcileProof) {
        self.reconcile.lock().insert(tool_name.to_string(), proof);
    }

    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }

    pub fn reconcile_calls(&self) -> u64 {
        self.reconcile_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl DurableToolRuntime for MockToolRuntime {
    fn declared_policy(&self, tool_name: &str) -> Option<SideEffectPolicy> {
        self.declared.lock().get(tool_name).copied()
    }

    async fn execute(&self, _tool_name: &str, _arguments: &Value) -> Result<Value, DurableError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.result.clone())
    }

    async fn reconcile(
        &self,
        tool_name: &str,
        _arguments: &Value,
    ) -> Result<ReconcileProof, DurableError> {
        self.reconcile_calls.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .reconcile
            .lock()
            .get(tool_name)
            .cloned()
            .unwrap_or(ReconcileProof::Unknown))
    }
}

/// Claims-scoped append-only L0 ledger.
#[derive(Clone)]
pub struct SideEffectLedger {
    store: Arc<L0Store>,
}

impl SideEffectLedger {
    /// Open the ledger on an already claims-minted L0 handle.
    pub fn from_store(store: Arc<L0Store>) -> Self {
        Self { store }
    }

    /// Open the tenant L0 through [`TenantL0Registry`]. Missing claims fail
    /// closed and create no ledger file.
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
                message: "failed to open claims-scoped L0 for the side-effect ledger",
            })?;
        Ok(Self::from_store(store))
    }

    pub fn store(&self) -> &Arc<L0Store> {
        &self.store
    }

    fn intent_iri(invocation_id: &str, activity_id: &str, attempt: u32) -> String {
        format!("{SIDE_EFFECT_IRI_PREFIX}{invocation_id}/{activity_id}/attempt/{attempt}/intent")
    }

    fn result_iri(invocation_id: &str, activity_id: &str, attempt: u32, seq: u32) -> String {
        format!(
            "{SIDE_EFFECT_IRI_PREFIX}{invocation_id}/{activity_id}/attempt/{attempt}/result/{seq}"
        )
    }

    fn lease_iri(invocation_id: &str, activity_id: &str) -> String {
        format!("{SIDE_EFFECT_IRI_PREFIX}{invocation_id}/{activity_id}/lease")
    }

    fn activity_prefix(invocation_id: &str, activity_id: &str) -> String {
        format!("{SIDE_EFFECT_IRI_PREFIX}{invocation_id}/{activity_id}/")
    }

    /// Append an immutable Intent. A second write of the same IRI is refused
    /// when the stored content would change.
    pub fn append_intent(&self, intent: &LedgerIntent) -> Result<(), DurableError> {
        let iri = Self::intent_iri(&intent.invocation_id, &intent.activity_id, intent.attempt);
        let content = serde_json::to_string(intent).map_err(|_| DurableError::Engine {
            message: "failed to serialize side-effect intent",
        })?;
        self.append_immutable(&iri, &content)
    }

    /// Append an immutable result observation.
    pub fn append_result(&self, result: &LedgerResult) -> Result<(), DurableError> {
        let iri = Self::result_iri(
            &result.invocation_id,
            &result.activity_id,
            result.attempt,
            result.seq,
        );
        let content = serde_json::to_string(result).map_err(|_| DurableError::Engine {
            message: "failed to serialize side-effect result",
        })?;
        self.append_immutable(&iri, &content)
    }

    /// Update the mutable lease record.
    pub fn write_lease(&self, lease: &LedgerLease) -> Result<(), DurableError> {
        let iri = Self::lease_iri(&lease.invocation_id, &lease.activity_id);
        let content = serde_json::to_string(lease).map_err(|_| DurableError::Engine {
            message: "failed to serialize side-effect lease",
        })?;
        self.store
            .store(&iri, &content)
            .map_err(|_| DurableError::Engine {
                message: "failed to write side-effect lease",
            })
    }

    fn append_immutable(&self, iri: &str, content: &str) -> Result<(), DurableError> {
        if let Some(existing) = self.retrieve(iri)? {
            if existing == content {
                return Ok(());
            }
            return Err(DurableError::Engine {
                message: "side-effect ledger refused to overwrite an append-only record",
            });
        }
        self.store
            .store(iri, content)
            .map_err(|_| DurableError::Engine {
                message: "failed to append side-effect ledger record",
            })
    }

    fn retrieve(&self, iri: &str) -> Result<Option<String>, DurableError> {
        self.store
            .retrieve(iri)
            .map(|entry| entry.map(|entry| entry.content))
            .map_err(|_| DurableError::Engine {
                message: "failed to read side-effect ledger",
            })
    }

    /// Snapshot of every intent and result for one activity.
    pub fn snapshot(
        &self,
        invocation_id: &str,
        activity_id: &str,
    ) -> Result<LedgerSnapshot, DurableError> {
        let prefix = Self::activity_prefix(invocation_id, activity_id);
        let entries =
            self.store
                .scan_iri_prefix(&prefix, 1_024)
                .map_err(|_| DurableError::Engine {
                    message: "failed to scan side-effect ledger",
                })?;
        let mut snapshot = LedgerSnapshot::default();
        for entry in entries {
            if entry.iri.ends_with("/lease") {
                snapshot.lease = serde_json::from_str(&entry.content).ok();
                continue;
            }
            if entry.iri.ends_with("/intent") {
                if let Ok(intent) = serde_json::from_str::<LedgerIntent>(&entry.content) {
                    snapshot.intents.push(intent);
                }
                continue;
            }
            if entry.iri.contains("/result/") {
                if let Ok(result) = serde_json::from_str::<LedgerResult>(&entry.content) {
                    snapshot.results.push(result);
                }
            }
        }
        snapshot.intents.sort_by_key(|intent| intent.attempt);
        snapshot
            .results
            .sort_by_key(|result| (result.attempt, result.seq));
        Ok(snapshot)
    }
}

/// Immutable Intent written before a tool invocation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LedgerIntent {
    pub invocation_id: String,
    pub activity_id: String,
    pub step: String,
    pub attempt: u32,
    pub tool_name: String,
    pub policy: String,
    pub sandbox: bool,
    pub arguments_digest: ContentDigest,
    pub params_redacted: bool,
}

/// Append-only observed result.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LedgerResult {
    pub invocation_id: String,
    pub activity_id: String,
    pub attempt: u32,
    pub seq: u32,
    pub outcome: String,
    pub result_json: Option<String>,
}

/// Mutable lease: owner epoch, attempt, observed result.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LedgerLease {
    pub invocation_id: String,
    pub activity_id: String,
    pub owner_epoch: String,
    pub activity_attempt: u32,
    pub observed_result: Option<String>,
}

/// Reconstructed ledger view for one activity.
#[derive(Clone, Debug, Default)]
pub struct LedgerSnapshot {
    pub intents: Vec<LedgerIntent>,
    pub results: Vec<LedgerResult>,
    pub lease: Option<LedgerLease>,
}

impl LedgerSnapshot {
    pub fn began_execution(&self) -> bool {
        !self.intents.is_empty()
    }

    pub fn completed_result(&self) -> Option<&LedgerResult> {
        self.results
            .iter()
            .rev()
            .find(|result| result.outcome == "succeeded" && result.result_json.is_some())
    }

    pub fn params_redacted(&self) -> bool {
        self.intents.iter().any(|intent| intent.params_redacted)
    }

    fn next_attempt(&self) -> u32 {
        self.intents
            .last()
            .map(|intent| intent.attempt.saturating_add(1))
            .unwrap_or(1)
    }

    fn next_seq(&self, attempt: u32) -> u32 {
        self.results
            .iter()
            .filter(|result| result.attempt == attempt)
            .map(|result| result.seq)
            .max()
            .unwrap_or(0)
            .saturating_add(1)
    }
}

pub fn tool_activity_id(step: PdcaStepKind, step_index: usize, call_index: usize) -> String {
    format!("tool:{}:{step_index}:{call_index}", step_name(step))
}

pub fn tool_arguments_digest(arguments_json: &str) -> ContentDigest {
    ContentDigest::sha256(arguments_json.as_bytes())
}

pub fn validate_tool_spec(call: &ToolCallSpec) -> Result<(), DurableError> {
    if call.tool_name.is_empty()
        || !(1..=128).contains(&call.tool_name.len())
        || !call
            .tool_name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        return Err(DurableError::InvalidRequest {
            message: "tool name must be 1 to 128 characters of ascii letters, digits, '_' or '-'",
        });
    }
    if call.arguments_json.len() > MAX_HISTORY_RECORD_BYTES {
        return Err(DurableError::HistoryRecordTooLarge {
            size: call.arguments_json.len(),
            max: MAX_HISTORY_RECORD_BYTES,
        });
    }
    let _: Value = call.arguments()?;
    Ok(())
}

/// Execute one `tool_call` under the ledger and the tool's replay policy.
pub async fn execute_tool_call(
    ledger: &SideEffectLedger,
    runtime: Option<&dyn DurableToolRuntime>,
    input: &ToolCallActivityInput,
    fault: Option<ToolCallFault>,
) -> Result<ToolCallDecision, DurableError> {
    let Some(runtime) = runtime else {
        return Err(DurableError::Engine {
            message: "tool_call requires an installed tool runtime",
        });
    };
    let arguments: Value =
        serde_json::from_str(&input.arguments_json).map_err(|_| DurableError::InvalidRequest {
            message: "tool arguments must be valid JSON",
        })?;
    if tool_arguments_digest(&input.arguments_json) != input.arguments_digest {
        return Err(DurableError::NondeterministicReplay {
            id: InvocationId::new(&input.invocation_id)?,
        });
    }

    let snapshot = ledger.snapshot(&input.invocation_id, &input.activity_id)?;
    if let Some(recorded) = snapshot.completed_result() {
        return Ok(ToolCallDecision::Completed(ToolCallActivityOutput {
            tool_name: input.tool_name.clone(),
            result_json: recorded.result_json.clone().unwrap_or_default(),
            replayed: true,
        }));
    }

    let policy =
        effective_side_effect_policy(runtime.declared_policy(&input.tool_name), input.sandbox);
    let replay = snapshot.began_execution();
    if replay {
        if snapshot.params_redacted() {
            mark_unknown(ledger, input, &snapshot)?;
            return Ok(ToolCallDecision::NeedsHumanReview);
        }
        match policy {
            SideEffectPolicy::ReplaySafe => {}
            SideEffectPolicy::Reconcile => {
                match runtime.reconcile(&input.tool_name, &arguments).await? {
                    ReconcileProof::NoEffect => {}
                    ReconcileProof::EffectOccurred { result } => {
                        return complete_without_execute(ledger, input, &snapshot, result);
                    }
                    ReconcileProof::Unknown => {
                        mark_unknown(ledger, input, &snapshot)?;
                        return Ok(ToolCallDecision::NeedsHumanReview);
                    }
                }
            }
            SideEffectPolicy::NeverReplay => {
                mark_unknown(ledger, input, &snapshot)?;
                return Ok(ToolCallDecision::NeedsHumanReview);
            }
        }
    }

    let attempt = snapshot.next_attempt();
    let params_redacted = contains_plaintext_secret(&input.arguments_json);
    let intent = LedgerIntent {
        invocation_id: input.invocation_id.clone(),
        activity_id: input.activity_id.clone(),
        step: step_name(input.step).to_string(),
        attempt,
        tool_name: input.tool_name.clone(),
        policy: policy.as_str().to_string(),
        sandbox: input.sandbox,
        arguments_digest: input.arguments_digest.clone(),
        params_redacted,
    };
    ledger.append_intent(&intent)?;
    ledger.write_lease(&LedgerLease {
        invocation_id: input.invocation_id.clone(),
        activity_id: input.activity_id.clone(),
        owner_epoch: super::lock::process_epoch().to_string(),
        activity_attempt: attempt,
        observed_result: None,
    })?;
    if fault == Some(ToolCallFault::AfterIntent) {
        return Ok(ToolCallDecision::Interrupted);
    }

    let result = runtime.execute(&input.tool_name, &arguments).await?;
    if fault == Some(ToolCallFault::AfterExecute) {
        return Ok(ToolCallDecision::Interrupted);
    }
    record_success(ledger, input, attempt, snapshot.next_seq(attempt), result)
}

fn complete_without_execute(
    ledger: &SideEffectLedger,
    input: &ToolCallActivityInput,
    snapshot: &LedgerSnapshot,
    result: Value,
) -> Result<ToolCallDecision, DurableError> {
    let attempt = snapshot
        .intents
        .last()
        .map(|intent| intent.attempt)
        .unwrap_or(1);
    record_success(ledger, input, attempt, snapshot.next_seq(attempt), result)
}

fn record_success(
    ledger: &SideEffectLedger,
    input: &ToolCallActivityInput,
    attempt: u32,
    seq: u32,
    result: Value,
) -> Result<ToolCallDecision, DurableError> {
    let result_json = serde_json::to_string(&result).map_err(|_| DurableError::Engine {
        message: "failed to serialize tool result",
    })?;
    if result_json.len() > MAX_HISTORY_RECORD_BYTES {
        return Err(DurableError::HistoryRecordTooLarge {
            size: result_json.len(),
            max: MAX_HISTORY_RECORD_BYTES,
        });
    }
    ledger.append_result(&LedgerResult {
        invocation_id: input.invocation_id.clone(),
        activity_id: input.activity_id.clone(),
        attempt,
        seq,
        outcome: "succeeded".to_string(),
        result_json: Some(result_json.clone()),
    })?;
    ledger.write_lease(&LedgerLease {
        invocation_id: input.invocation_id.clone(),
        activity_id: input.activity_id.clone(),
        owner_epoch: super::lock::process_epoch().to_string(),
        activity_attempt: attempt,
        observed_result: Some("succeeded".to_string()),
    })?;
    Ok(ToolCallDecision::Completed(ToolCallActivityOutput {
        tool_name: input.tool_name.clone(),
        result_json,
        replayed: false,
    }))
}

fn mark_unknown(
    ledger: &SideEffectLedger,
    input: &ToolCallActivityInput,
    snapshot: &LedgerSnapshot,
) -> Result<(), DurableError> {
    let attempt = snapshot
        .intents
        .last()
        .map(|intent| intent.attempt)
        .unwrap_or(1);
    ledger.append_result(&LedgerResult {
        invocation_id: input.invocation_id.clone(),
        activity_id: input.activity_id.clone(),
        attempt,
        seq: snapshot.next_seq(attempt),
        outcome: "outcome_unknown".to_string(),
        result_json: None,
    })?;
    ledger.write_lease(&LedgerLease {
        invocation_id: input.invocation_id.clone(),
        activity_id: input.activity_id.clone(),
        owner_epoch: super::lock::process_epoch().to_string(),
        activity_attempt: attempt,
        observed_result: Some("outcome_unknown".to_string()),
    })?;
    Ok(())
}

/// Adapter that reads replay metadata from a [`crate::tools::ToolExecutor`].
pub struct ExecutorToolRuntime {
    executor: Arc<crate::tools::ToolExecutor>,
}

impl ExecutorToolRuntime {
    pub fn new(executor: Arc<crate::tools::ToolExecutor>) -> Self {
        Self { executor }
    }
}

#[async_trait]
impl DurableToolRuntime for ExecutorToolRuntime {
    fn declared_policy(&self, tool_name: &str) -> Option<SideEffectPolicy> {
        self.executor.declared_side_effect(tool_name)
    }

    async fn execute(&self, tool_name: &str, arguments: &Value) -> Result<Value, DurableError> {
        self.executor
            .execute(tool_name, arguments.clone())
            .await
            .map_err(|_| DurableError::Engine {
                message: "tool execution failed",
            })
    }

    async fn reconcile(
        &self,
        tool_name: &str,
        arguments: &Value,
    ) -> Result<ReconcileProof, DurableError> {
        self.executor
            .reconcile_tool(tool_name, arguments.clone())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::isolation::IsolationClaims;
    use serde_json::json;

    fn claims() -> IsolationClaims {
        IsolationClaims::from_verified("acme", "research_1", "ledger").unwrap()
    }

    fn ledger() -> (tempfile::TempDir, SideEffectLedger) {
        let dir = tempfile::tempdir().unwrap();
        let registry = TenantL0Registry::new(dir.path());
        let ledger = SideEffectLedger::open_for_claims(&registry, Some(&claims())).unwrap();
        (dir, ledger)
    }

    fn input(tool: &str, sandbox: bool) -> ToolCallActivityInput {
        let arguments_json = "{\"path\":\"notes.txt\"}".to_string();
        ToolCallActivityInput {
            invocation_id: "inv_ledger".to_string(),
            activity_id: "tool:do:1:0".to_string(),
            step: PdcaStepKind::Do,
            tool_name: tool.to_string(),
            arguments_digest: tool_arguments_digest(&arguments_json),
            arguments_json,
            sandbox,
        }
    }

    #[test]
    fn missing_claims_open_no_ledger() {
        let dir = tempfile::tempdir().unwrap();
        let registry = TenantL0Registry::new(dir.path());
        match SideEffectLedger::open_for_claims(&registry, None) {
            Err(err) => assert_eq!(err, DurableError::MissingClaims),
            Ok(_) => panic!("missing claims must fail closed"),
        }
        assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none());
    }

    #[test]
    fn intent_is_append_only() {
        let (_dir, ledger) = ledger();
        let intent = LedgerIntent {
            invocation_id: "inv_ledger".to_string(),
            activity_id: "tool:do:1:0".to_string(),
            step: "do".to_string(),
            attempt: 1,
            tool_name: "file_read".to_string(),
            policy: "replay_safe".to_string(),
            sandbox: false,
            arguments_digest: ContentDigest::sha256(b"{}"),
            params_redacted: false,
        };
        ledger.append_intent(&intent).unwrap();
        ledger.append_intent(&intent).unwrap();
        let mut mutated = intent.clone();
        mutated.tool_name = "file_write".to_string();
        let err = ledger.append_intent(&mutated).unwrap_err();
        assert!(matches!(err, DurableError::Engine { .. }));
        let snapshot = ledger.snapshot("inv_ledger", "tool:do:1:0").unwrap();
        assert_eq!(snapshot.intents.len(), 1);
        assert_eq!(snapshot.intents[0].tool_name, "file_read");
    }

    #[tokio::test]
    async fn replay_safe_runs_again_when_the_result_is_unknown() {
        let (_dir, ledger) = ledger();
        let runtime = MockToolRuntime::new(json!({"ok": true}));
        runtime.declare("file_read", SideEffectPolicy::ReplaySafe);
        let request = input("file_read", false);
        let first = execute_tool_call(
            &ledger,
            Some(&runtime),
            &request,
            Some(ToolCallFault::AfterIntent),
        )
        .await
        .unwrap();
        assert_eq!(first, ToolCallDecision::Interrupted);
        assert_eq!(runtime.calls(), 0);
        let second = execute_tool_call(&ledger, Some(&runtime), &request, None)
            .await
            .unwrap();
        assert!(matches!(second, ToolCallDecision::Completed(_)));
        assert_eq!(runtime.calls(), 1);
    }

    #[tokio::test]
    async fn reconcile_replays_only_after_proof_of_no_effect() {
        let (_dir, ledger) = ledger();
        let runtime = MockToolRuntime::new(json!({"wrote": true}));
        runtime.declare("file_write", SideEffectPolicy::Reconcile);
        runtime.set_reconcile("file_write", ReconcileProof::NoEffect);
        let request = input("file_write", false);
        execute_tool_call(
            &ledger,
            Some(&runtime),
            &request,
            Some(ToolCallFault::AfterExecute),
        )
        .await
        .unwrap();
        assert_eq!(runtime.calls(), 1);
        let replayed = execute_tool_call(&ledger, Some(&runtime), &request, None)
            .await
            .unwrap();
        assert!(matches!(replayed, ToolCallDecision::Completed(_)));
        assert_eq!(runtime.reconcile_calls(), 1);
        assert_eq!(runtime.calls(), 2);
    }

    #[tokio::test]
    async fn reconcile_unknown_goes_to_human_review() {
        let (_dir, ledger) = ledger();
        let runtime = MockToolRuntime::new(json!({"wrote": true}));
        runtime.declare("file_write", SideEffectPolicy::Reconcile);
        runtime.set_reconcile("file_write", ReconcileProof::Unknown);
        let request = input("file_write", false);
        execute_tool_call(
            &ledger,
            Some(&runtime),
            &request,
            Some(ToolCallFault::AfterIntent),
        )
        .await
        .unwrap();
        let decision = execute_tool_call(&ledger, Some(&runtime), &request, None)
            .await
            .unwrap();
        assert_eq!(decision, ToolCallDecision::NeedsHumanReview);
        assert_eq!(runtime.calls(), 0);
        assert_eq!(runtime.reconcile_calls(), 1);
    }

    #[tokio::test]
    async fn never_replay_and_undeclared_tools_go_to_human_review() {
        let (_dir, ledger) = ledger();
        let runtime = MockToolRuntime::new(json!({"ran": true}));
        runtime.declare("bash", SideEffectPolicy::NeverReplay);
        let declared = input("bash", false);
        execute_tool_call(
            &ledger,
            Some(&runtime),
            &declared,
            Some(ToolCallFault::AfterIntent),
        )
        .await
        .unwrap();
        let decision = execute_tool_call(&ledger, Some(&runtime), &declared, None)
            .await
            .unwrap();
        assert_eq!(decision, ToolCallDecision::NeedsHumanReview);
        assert_eq!(runtime.calls(), 0);

        let undeclared = ToolCallActivityInput {
            activity_id: "tool:do:1:1".to_string(),
            tool_name: "custom_write".to_string(),
            ..input("custom_write", false)
        };
        execute_tool_call(
            &ledger,
            Some(&runtime),
            &undeclared,
            Some(ToolCallFault::AfterIntent),
        )
        .await
        .unwrap();
        let decision = execute_tool_call(&ledger, Some(&runtime), &undeclared, None)
            .await
            .unwrap();
        assert_eq!(decision, ToolCallDecision::NeedsHumanReview);
        assert_eq!(runtime.calls(), 0);
    }

    #[tokio::test]
    async fn sandbox_execution_is_never_replay() {
        let (_dir, ledger) = ledger();
        let runtime = MockToolRuntime::new(json!({"ran": true}));
        runtime.declare("file_read", SideEffectPolicy::ReplaySafe);
        let request = input("file_read", true);
        execute_tool_call(
            &ledger,
            Some(&runtime),
            &request,
            Some(ToolCallFault::AfterIntent),
        )
        .await
        .unwrap();
        let decision = execute_tool_call(&ledger, Some(&runtime), &request, None)
            .await
            .unwrap();
        assert_eq!(decision, ToolCallDecision::NeedsHumanReview);
        assert_eq!(runtime.calls(), 0);
    }

    #[tokio::test]
    async fn completed_ledger_result_is_returned_without_a_second_call() {
        let (_dir, ledger) = ledger();
        let runtime = MockToolRuntime::new(json!({"ok": true}));
        runtime.declare("bash", SideEffectPolicy::NeverReplay);
        let request = input("bash", false);
        let first = execute_tool_call(&ledger, Some(&runtime), &request, None)
            .await
            .unwrap();
        let second = execute_tool_call(&ledger, Some(&runtime), &request, None)
            .await
            .unwrap();
        match (first, second) {
            (ToolCallDecision::Completed(a), ToolCallDecision::Completed(b)) => {
                assert_eq!(a.result_json, b.result_json);
                assert!(b.replayed);
            }
            other => panic!("expected completed results, got {other:?}"),
        }
        assert_eq!(runtime.calls(), 1);
    }

    #[tokio::test]
    async fn never_replay_runs_when_the_ledger_proves_execution_never_began() {
        let (_dir, ledger) = ledger();
        let runtime = MockToolRuntime::new(json!({"ran": true}));
        runtime.declare("bash", SideEffectPolicy::NeverReplay);
        let request = input("bash", false);
        let decision = execute_tool_call(&ledger, Some(&runtime), &request, None)
            .await
            .unwrap();
        assert!(matches!(decision, ToolCallDecision::Completed(_)));
        assert_eq!(runtime.calls(), 1);
        let snapshot = ledger.snapshot("inv_ledger", "tool:do:1:0").unwrap();
        assert!(snapshot.began_execution());
        assert!(snapshot.completed_result().is_some());
    }
}
