//! Activity-backed PDCA and LLM replay (docs/30, issue #556).
//!
//! Orchestration stays a pure state machine. PDCA steps, checkpoint commits,
//! and LLM calls are activities. A completed `llm_call` returns its recorded
//! result on replay, and usage is committed once per `(invocation, activity)`.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use super::side_effect::{
    tool_activity_id, tool_arguments_digest, validate_tool_spec, ToolCallActivityInput,
    ToolCallSpec, TOOL_CALL_ACTIVITY,
};
use super::{ContentDigest, DurableError, InvocationId, MAX_HISTORY_RECORD_BYTES};
use crate::core::sa::PdcaStepKind;
use crate::utils::secret_scan::contains_plaintext_secret;

/// PDCA step activity. The orchestration schedules one per step.
pub const PDCA_STEP_ACTIVITY: &str = "pdca_step";
/// LLM activity. Replay returns the recorded result.
pub const LLM_CALL_ACTIVITY: &str = "llm_call";
/// Checkpoint commit after a completed PDCA step.
pub const COMMIT_CHECKPOINT_ACTIVITY: &str = "commit_checkpoint";
/// Successful PDCA program output recorded by the orchestration.
pub const PHASE_SUCCEEDED: &str = "succeeded";
/// File name of the claims-scoped LLM result ledger, next to `durable.db`.
pub const LLM_LEDGER_FILE: &str = "llm-ledger.json";

/// One LLM request scheduled by a PDCA step.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LlmCallSpec {
    pub model: String,
    pub prompt: String,
    pub tool_schema_digest: ContentDigest,
    /// Temperature in thousandths, so the digest does not depend on float text.
    pub temperature_milli: Option<i32>,
}

/// One PDCA step and the LLM and tool calls that belong to it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DurablePdcaStep {
    pub step: PdcaStepKind,
    pub llm_calls: Vec<LlmCallSpec>,
    #[serde(default)]
    pub tool_calls: Vec<ToolCallSpec>,
}

/// Program executed by the invocation orchestration.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DurablePdcaProgram {
    pub steps: Vec<DurablePdcaStep>,
}

impl DurablePdcaProgram {
    /// Plan, Do, Check, Act, each with the given LLM calls on Plan only.
    pub fn plan_llm(call: LlmCallSpec) -> Self {
        Self {
            steps: vec![
                DurablePdcaStep {
                    step: PdcaStepKind::Plan,
                    llm_calls: vec![call],
                    tool_calls: Vec::new(),
                },
                DurablePdcaStep {
                    step: PdcaStepKind::Do,
                    llm_calls: Vec::new(),
                    tool_calls: Vec::new(),
                },
                DurablePdcaStep {
                    step: PdcaStepKind::Check,
                    llm_calls: Vec::new(),
                    tool_calls: Vec::new(),
                },
                DurablePdcaStep {
                    step: PdcaStepKind::Act,
                    llm_calls: Vec::new(),
                    tool_calls: Vec::new(),
                },
            ],
        }
    }

    /// Plan, Do, Check, Act, with the given tool call on Do only.
    pub fn do_tool(call: ToolCallSpec) -> Self {
        Self {
            steps: vec![
                DurablePdcaStep {
                    step: PdcaStepKind::Plan,
                    llm_calls: Vec::new(),
                    tool_calls: Vec::new(),
                },
                DurablePdcaStep {
                    step: PdcaStepKind::Do,
                    llm_calls: Vec::new(),
                    tool_calls: vec![call],
                },
                DurablePdcaStep {
                    step: PdcaStepKind::Check,
                    llm_calls: Vec::new(),
                    tool_calls: Vec::new(),
                },
                DurablePdcaStep {
                    step: PdcaStepKind::Act,
                    llm_calls: Vec::new(),
                    tool_calls: Vec::new(),
                },
            ],
        }
    }
}

/// Canonical non-secret LLM activity input.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LlmCallActivityInput {
    pub invocation_id: String,
    pub activity_id: String,
    pub model: String,
    pub prompt: String,
    pub prompt_digest: ContentDigest,
    pub tool_schema_digest: ContentDigest,
    pub temperature_milli: Option<i32>,
    pub definition_digest: ContentDigest,
    pub policy_digest: ContentDigest,
}

/// Recorded LLM activity output. Usage lives here so resume can rebuild it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LlmCallActivityOutput {
    pub request_digest: ContentDigest,
    pub content: String,
    pub input_tokens: u64,
    pub output_tokens: u64,
}

/// PDCA step activity input.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PdcaStepActivityInput {
    pub invocation_id: String,
    pub activity_id: String,
    pub step: PdcaStepKind,
}

/// Checkpoint activity input.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CheckpointActivityInput {
    pub invocation_id: String,
    pub activity_id: String,
    pub step: PdcaStepKind,
}

/// Usage rebuilt from recorded `llm_call` results.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct DurableUsage {
    pub llm_calls: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
}

impl DurableUsage {
    pub fn saturating_add(self, other: Self) -> Self {
        Self {
            llm_calls: self.llm_calls.saturating_add(other.llm_calls),
            input_tokens: self.input_tokens.saturating_add(other.input_tokens),
            output_tokens: self.output_tokens.saturating_add(other.output_tokens),
        }
    }

    fn from_output(output: &LlmCallActivityOutput) -> Self {
        Self {
            llm_calls: 1,
            input_tokens: output.input_tokens,
            output_tokens: output.output_tokens,
        }
    }
}

/// Gateway used by the `llm_call` activity. Tests install [`MockLlmGateway`].
#[async_trait]
pub trait DurableLlmGateway: Send + Sync {
    async fn complete(
        &self,
        request: &LlmCallActivityInput,
    ) -> Result<LlmCallActivityOutput, DurableError>;
}

/// Counting gateway for the once-only usage acceptance test.
#[derive(Debug)]
pub struct MockLlmGateway {
    calls: AtomicU64,
    content: String,
    input_tokens: u64,
    output_tokens: u64,
}

impl MockLlmGateway {
    pub fn new(content: impl Into<String>, input_tokens: u64, output_tokens: u64) -> Self {
        Self {
            calls: AtomicU64::new(0),
            content: content.into(),
            input_tokens,
            output_tokens,
        }
    }

    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl DurableLlmGateway for MockLlmGateway {
    async fn complete(
        &self,
        request: &LlmCallActivityInput,
    ) -> Result<LlmCallActivityOutput, DurableError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(LlmCallActivityOutput {
            request_digest: llm_request_digest(request),
            content: self.content.clone(),
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
        })
    }
}

/// Claims-scoped record of completed LLM activities.
#[derive(Clone, Debug, Default)]
pub struct LlmResultLedger {
    inner: Arc<Mutex<LedgerInner>>,
}

#[derive(Debug, Default)]
struct LedgerInner {
    path: Option<PathBuf>,
    entries: BTreeMap<String, LedgerEntry>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct LedgerEntry {
    invocation_id: String,
    activity_id: String,
    request_digest: ContentDigest,
    output: LlmCallActivityOutput,
}

impl LlmResultLedger {
    pub fn memory() -> Self {
        Self::default()
    }

    /// Open or create the ledger beside the claims-minted tenant directory.
    pub fn open_in_tenant_dir(tenant_dir: &Path) -> Result<Self, DurableError> {
        let path = tenant_dir.join(LLM_LEDGER_FILE);
        let entries = if path.exists() {
            let bytes = fs::read(&path).map_err(|_| DurableError::Engine {
                message: "failed to read llm result ledger",
            })?;
            serde_json::from_slice(&bytes).map_err(|_| DurableError::Engine {
                message: "llm result ledger is malformed",
            })?
        } else {
            BTreeMap::new()
        };
        Ok(Self {
            inner: Arc::new(Mutex::new(LedgerInner {
                path: Some(path),
                entries,
            })),
        })
    }

    pub fn get(
        &self,
        invocation_id: &str,
        activity_id: &str,
    ) -> Option<(ContentDigest, LlmCallActivityOutput)> {
        let key = ledger_key(invocation_id, activity_id);
        self.inner
            .lock()
            .entries
            .get(&key)
            .map(|entry| (entry.request_digest.clone(), entry.output.clone()))
    }

    /// Commit a completed call once. A second commit with the same digest
    /// returns the stored output and does not add usage again.
    pub fn commit_once(
        &self,
        invocation_id: &str,
        activity_id: &str,
        request_digest: ContentDigest,
        output: LlmCallActivityOutput,
    ) -> Result<LlmCallActivityOutput, DurableError> {
        let key = ledger_key(invocation_id, activity_id);
        let mut inner = self.inner.lock();
        if let Some(existing) = inner.entries.get(&key) {
            if existing.request_digest != request_digest {
                return Err(DurableError::NondeterministicReplay {
                    id: InvocationId::new(invocation_id)?,
                });
            }
            return Ok(existing.output.clone());
        }
        inner.entries.insert(
            key,
            LedgerEntry {
                invocation_id: invocation_id.to_string(),
                activity_id: activity_id.to_string(),
                request_digest,
                output: output.clone(),
            },
        );
        persist_locked(&inner)?;
        Ok(output)
    }

    pub fn usage_for(&self, invocation_id: &str) -> DurableUsage {
        self.inner
            .lock()
            .entries
            .values()
            .filter(|entry| entry.invocation_id == invocation_id)
            .fold(DurableUsage::default(), |sum, entry| {
                sum.saturating_add(DurableUsage::from_output(&entry.output))
            })
    }
}

fn persist_locked(inner: &LedgerInner) -> Result<(), DurableError> {
    let Some(path) = &inner.path else {
        return Ok(());
    };
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|_| DurableError::Engine {
            message: "failed to create llm ledger directory",
        })?;
    }
    let bytes = serde_json::to_vec(&inner.entries).map_err(|_| DurableError::Engine {
        message: "failed to serialize llm result ledger",
    })?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, bytes).map_err(|_| DurableError::Engine {
        message: "failed to write llm result ledger",
    })?;
    fs::rename(&tmp, path).map_err(|_| DurableError::Engine {
        message: "failed to publish llm result ledger",
    })?;
    Ok(())
}

fn ledger_key(invocation_id: &str, activity_id: &str) -> String {
    format!("{invocation_id}\n{activity_id}")
}

/// Digest over canonical non-secret request fields (docs/30 §6).
pub fn llm_request_digest(request: &LlmCallActivityInput) -> ContentDigest {
    let canonical = format!(
        "wao-llm-request-v1\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}",
        request.invocation_id.len(),
        request.invocation_id,
        request.activity_id.len(),
        request.activity_id,
        request.model.len(),
        request.model,
        request.prompt_digest.as_str(),
        request.tool_schema_digest.as_str(),
        request
            .temperature_milli
            .map(|value| value.to_string())
            .unwrap_or_else(|| "none".to_string()),
    );
    let canonical = format!(
        "{canonical}\n{}\n{}",
        request.definition_digest.as_str(),
        request.policy_digest.as_str()
    );
    ContentDigest::sha256(canonical.as_bytes())
}

pub fn llm_activity_id(step: PdcaStepKind, step_index: usize, call_index: usize) -> String {
    format!("{}:{step_index}:{call_index}", step_name(step))
}

pub fn pdca_activity_id(step: PdcaStepKind, step_index: usize) -> String {
    format!("pdca:{}:{step_index}", step_name(step))
}

pub fn checkpoint_activity_id(step: PdcaStepKind, step_index: usize) -> String {
    format!("checkpoint:{}:{step_index}", step_name(step))
}

pub fn step_name(step: PdcaStepKind) -> &'static str {
    match step {
        PdcaStepKind::Plan => "plan",
        PdcaStepKind::Do => "do",
        PdcaStepKind::Check => "check",
        PdcaStepKind::Act => "act",
    }
}

/// Planned activities for a program, in orchestration order.
pub fn planned_activities(
    invocation_id: &InvocationId,
    program: &DurablePdcaProgram,
    definition_digest: &ContentDigest,
    policy_digest: &ContentDigest,
) -> Result<Vec<PlannedActivity>, DurableError> {
    validate_program(program)?;
    let mut planned = Vec::new();
    for (step_index, step) in program.steps.iter().enumerate() {
        let pdca_id = pdca_activity_id(step.step, step_index);
        planned.push(PlannedActivity::PdcaStep(PdcaStepActivityInput {
            invocation_id: invocation_id.as_str().to_string(),
            activity_id: pdca_id,
            step: step.step,
        }));
        for (call_index, call) in step.llm_calls.iter().enumerate() {
            let activity_id = llm_activity_id(step.step, step_index, call_index);
            let prompt_digest = ContentDigest::sha256(call.prompt.as_bytes());
            planned.push(PlannedActivity::LlmCall(LlmCallActivityInput {
                invocation_id: invocation_id.as_str().to_string(),
                activity_id,
                model: call.model.clone(),
                prompt: call.prompt.clone(),
                prompt_digest,
                tool_schema_digest: call.tool_schema_digest.clone(),
                temperature_milli: call.temperature_milli,
                definition_digest: definition_digest.clone(),
                policy_digest: policy_digest.clone(),
            }));
        }
        for (call_index, call) in step.tool_calls.iter().enumerate() {
            let activity_id = tool_activity_id(step.step, step_index, call_index);
            planned.push(PlannedActivity::ToolCall(ToolCallActivityInput {
                invocation_id: invocation_id.as_str().to_string(),
                activity_id,
                step: step.step,
                tool_name: call.tool_name.clone(),
                arguments_digest: tool_arguments_digest(&call.arguments_json),
                arguments_json: call.arguments_json.clone(),
                sandbox: call.sandbox,
            }));
        }
        planned.push(PlannedActivity::Checkpoint(CheckpointActivityInput {
            invocation_id: invocation_id.as_str().to_string(),
            activity_id: checkpoint_activity_id(step.step, step_index),
            step: step.step,
        }));
    }
    Ok(planned)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PlannedActivity {
    PdcaStep(PdcaStepActivityInput),
    LlmCall(LlmCallActivityInput),
    ToolCall(ToolCallActivityInput),
    Checkpoint(CheckpointActivityInput),
}

impl PlannedActivity {
    pub fn name(&self) -> &'static str {
        match self {
            Self::PdcaStep(_) => PDCA_STEP_ACTIVITY,
            Self::LlmCall(_) => LLM_CALL_ACTIVITY,
            Self::ToolCall(_) => TOOL_CALL_ACTIVITY,
            Self::Checkpoint(_) => COMMIT_CHECKPOINT_ACTIVITY,
        }
    }

    pub fn activity_id(&self) -> &str {
        match self {
            Self::PdcaStep(input) => &input.activity_id,
            Self::LlmCall(input) => &input.activity_id,
            Self::ToolCall(input) => &input.activity_id,
            Self::Checkpoint(input) => &input.activity_id,
        }
    }

    pub fn payload(&self) -> Result<String, DurableError> {
        let payload = match self {
            Self::PdcaStep(input) => serde_json::to_string(input),
            Self::LlmCall(input) => serde_json::to_string(input),
            Self::ToolCall(input) => serde_json::to_string(input),
            Self::Checkpoint(input) => serde_json::to_string(input),
        }
        .map_err(|_| DurableError::Engine {
            message: "failed to serialize activity input",
        })?;
        if payload.len() > MAX_HISTORY_RECORD_BYTES {
            return Err(DurableError::HistoryRecordTooLarge {
                size: payload.len(),
                max: MAX_HISTORY_RECORD_BYTES,
            });
        }
        if contains_plaintext_secret(&payload) {
            return Err(DurableError::CredentialRejected);
        }
        Ok(payload)
    }
}

pub fn validate_program(program: &DurablePdcaProgram) -> Result<(), DurableError> {
    if program.steps.is_empty() {
        return Err(DurableError::InvalidRequest {
            message: "durable PDCA program must contain at least one step",
        });
    }
    let expected = [
        PdcaStepKind::Plan,
        PdcaStepKind::Do,
        PdcaStepKind::Check,
        PdcaStepKind::Act,
    ];
    if program.steps.len() > expected.len() {
        return Err(DurableError::InvalidRequest {
            message: "durable PDCA program cannot repeat steps",
        });
    }
    for (index, step) in program.steps.iter().enumerate() {
        if step.step != expected[index] {
            return Err(DurableError::InvalidRequest {
                message: "durable PDCA steps must follow Plan, Do, Check, Act",
            });
        }
        for call in &step.llm_calls {
            validate_llm_spec(call)?;
        }
        for call in &step.tool_calls {
            validate_tool_spec(call)?;
        }
    }
    Ok(())
}

fn validate_llm_spec(call: &LlmCallSpec) -> Result<(), DurableError> {
    if call.model.is_empty() || call.prompt.is_empty() {
        return Err(DurableError::InvalidRequest {
            message: "llm call model and prompt must not be empty",
        });
    }
    if contains_plaintext_secret(&call.model) || contains_plaintext_secret(&call.prompt) {
        return Err(DurableError::CredentialRejected);
    }
    Ok(())
}

/// Execute one `llm_call`. A recorded result is returned without a gateway call.
pub async fn execute_llm_call(
    ledger: &LlmResultLedger,
    gateway: Option<&dyn DurableLlmGateway>,
    input: &LlmCallActivityInput,
) -> Result<LlmCallActivityOutput, DurableError> {
    let digest = llm_request_digest(input);
    if let Some((recorded_digest, recorded)) = ledger.get(&input.invocation_id, &input.activity_id)
    {
        if recorded_digest != digest {
            return Err(DurableError::NondeterministicReplay {
                id: InvocationId::new(&input.invocation_id)?,
            });
        }
        return Ok(recorded);
    }
    let Some(gateway) = gateway else {
        return Err(DurableError::Engine {
            message: "llm_call requires an installed gateway",
        });
    };
    let output = gateway.complete(input).await?;
    if output.request_digest != digest {
        return Err(DurableError::Engine {
            message: "llm gateway returned a mismatched request digest",
        });
    }
    if output.content.len() > MAX_HISTORY_RECORD_BYTES {
        return Err(DurableError::HistoryRecordTooLarge {
            size: output.content.len(),
            max: MAX_HISTORY_RECORD_BYTES,
        });
    }
    ledger.commit_once(&input.invocation_id, &input.activity_id, digest, output)
}

pub fn execute_pdca_step(input: &PdcaStepActivityInput) -> String {
    step_name(input.step).to_string()
}

pub fn execute_checkpoint(input: &CheckpointActivityInput) -> String {
    step_name(input.step).to_string()
}

/// Commit the checkpoint activity and persist the matching envelope.
///
/// Replay of a completed activity does not call this function. A missing
/// claims-scoped envelope log fails closed.
pub fn commit_checkpoint_envelope(
    input: &CheckpointActivityInput,
    envelopes: &super::checkpoint_envelope::CheckpointEnvelopeLog,
    claims: &crate::isolation::IsolationClaims,
) -> Result<String, DurableError> {
    envelopes.commit(&input.invocation_id, input.step, claims)?;
    Ok(execute_checkpoint(input))
}

/// Rebuild usage from recorded activity outputs. Resume uses this, not a
/// second gateway count.
pub fn usage_from_llm_outputs(outputs: &[LlmCallActivityOutput]) -> DurableUsage {
    outputs.iter().fold(DurableUsage::default(), |sum, output| {
        sum.saturating_add(DurableUsage::from_output(output))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::durable::InvocationId;

    fn spec() -> LlmCallSpec {
        LlmCallSpec {
            model: "mock-model".to_string(),
            prompt: "plan the work".to_string(),
            tool_schema_digest: ContentDigest::sha256(b"tools-v1"),
            temperature_milli: Some(0),
        }
    }

    fn input() -> LlmCallActivityInput {
        let program = DurablePdcaProgram::plan_llm(spec());
        let planned = planned_activities(
            &InvocationId::new("inv_digest").unwrap(),
            &program,
            &ContentDigest::sha256(b"definition-v1"),
            &ContentDigest::sha256(b"policy-v1"),
        )
        .unwrap();
        planned
            .into_iter()
            .find_map(|activity| match activity {
                PlannedActivity::LlmCall(input) => Some(input),
                _ => None,
            })
            .unwrap()
    }

    #[test]
    fn llm_request_digest_covers_canonical_non_secret_fields() {
        let request = input();
        let digest = llm_request_digest(&request);
        assert_eq!(digest, llm_request_digest(&request));
        let mut other = request.clone();
        other.prompt_digest = ContentDigest::sha256(b"other-prompt");
        assert_ne!(digest, llm_request_digest(&other));
        other = request.clone();
        other.model = "other-model".to_string();
        assert_ne!(digest, llm_request_digest(&other));
        other = request.clone();
        other.activity_id = "plan:0:1".to_string();
        assert_ne!(digest, llm_request_digest(&other));
        let rendered = format!("{digest}");
        assert!(!rendered.contains("plan the work"));
        assert!(!rendered.to_ascii_lowercase().contains("bearer"));
    }

    #[test]
    fn program_must_follow_pdca_order() {
        let mut program = DurablePdcaProgram::plan_llm(spec());
        program.steps.swap(0, 1);
        assert!(matches!(
            validate_program(&program),
            Err(DurableError::InvalidRequest { .. })
        ));
    }

    #[tokio::test]
    async fn recorded_llm_result_is_returned_without_a_second_gateway_call() {
        let ledger = LlmResultLedger::memory();
        let gateway = MockLlmGateway::new("planned", 11, 7);
        let request = input();
        let first = execute_llm_call(&ledger, Some(&gateway), &request)
            .await
            .unwrap();
        let second = execute_llm_call(&ledger, Some(&gateway), &request)
            .await
            .unwrap();
        assert_eq!(first, second);
        assert_eq!(gateway.calls(), 1);
        assert_eq!(
            ledger.usage_for("inv_digest"),
            DurableUsage {
                llm_calls: 1,
                input_tokens: 11,
                output_tokens: 7,
            }
        );
    }

    #[tokio::test]
    async fn mismatched_replay_digest_fails_closed() {
        let ledger = LlmResultLedger::memory();
        let gateway = MockLlmGateway::new("planned", 3, 2);
        let request = input();
        execute_llm_call(&ledger, Some(&gateway), &request)
            .await
            .unwrap();
        let mut drifted = request.clone();
        drifted.model = "other-model".to_string();
        let err = execute_llm_call(&ledger, Some(&gateway), &drifted)
            .await
            .unwrap_err();
        assert!(matches!(err, DurableError::NondeterministicReplay { .. }));
        assert_eq!(gateway.calls(), 1);
        assert_eq!(ledger.usage_for("inv_digest").llm_calls, 1);
    }
}
