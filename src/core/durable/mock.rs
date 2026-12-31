//! In-process [`MockDurableExecutor`].
//!
//! History lives in this process only. There is no SQLite file, no tenant
//! runtime, and no call into the invocation store. Replay folds the recorded
//! events twice with one captured clock reading and commits the result only
//! when both folds agree. A divergence becomes `needs_attention` and an
//! error; the diverging projection is not stored.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use jiff::Timestamp;
use parking_lot::Mutex;
use serde::Serialize;

use super::activity::{
    commit_checkpoint_envelope, execute_llm_call, execute_pdca_step, planned_activities,
    usage_from_llm_outputs, DurableLlmGateway, DurablePdcaProgram, DurableUsage,
    LlmCallActivityOutput, LlmResultLedger, PlannedActivity, COMMIT_CHECKPOINT_ACTIVITY,
    LLM_CALL_ACTIVITY,
};
use super::audit::DurableAuditLog;
use super::checkpoint_envelope::{checkpoint_step_from_input, CheckpointEnvelopeLog};
use super::side_effect::{
    execute_tool_call, DurableToolRuntime, SideEffectLedger, ToolCallDecision, ToolCallFault,
};
use super::{
    claims_snapshot_digest, resume_history_digest, validate_durable_start, ApprovalOutcome,
    AttentionReason, ContentDigest, DurableCapabilities, DurableCapability, DurableError,
    DurableExecutor, DurableFailureReason, DurableHandle, DurablePhase, DurableSignal,
    DurableStart, DurableStatus, EngineIdentity, InvocationId, MissingCapabilities, PurgeReport,
    RecordedApproval, ResumeReport, MOCK_ENGINE_NAME, MOCK_ENGINE_VERSION,
};
use crate::isolation::IsolationClaims;

/// Process-local stand-in for the durable contract. Cloning shares the same
/// history. `multi_node` cannot be advertised: this engine has no second node.
#[derive(Clone)]
pub struct MockDurableExecutor {
    capabilities: DurableCapabilities,
    inner: Arc<Mutex<MockInner>>,
}

impl std::fmt::Debug for MockDurableExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockDurableExecutor")
            .field("capabilities", &self.capabilities)
            .finish_non_exhaustive()
    }
}

struct MockInner {
    instances: HashMap<InvocationId, Instance>,
    now: Timestamp,
    drift: bool,
    pause: Option<Arc<ResumePause>>,
    gateway: Option<Arc<dyn DurableLlmGateway>>,
    ledger: LlmResultLedger,
    tools: Option<Arc<dyn DurableToolRuntime>>,
    side_effects: Option<SideEffectLedger>,
    interrupt_after: Option<u64>,
    tool_fault: Option<ToolCallFault>,
    claims: Option<IsolationClaims>,
    envelopes: CheckpointEnvelopeLog,
    audit: DurableAuditLog,
    #[cfg(test)]
    resume_calls: u64,
}

#[derive(Debug)]
struct Instance {
    events: Vec<HistoryEvent>,
    lease_held: bool,
    attention: Option<AttentionReason>,
    program: Option<DurablePdcaProgram>,
}

/// Test hook. The first waiter observes `entered` after the resume turn has
/// taken the instance lease and before it replays. `release` lets that turn
/// continue. A second turn that arrives in between fails with a lease conflict
/// instead of replaying.
#[derive(Debug)]
pub struct ResumePause {
    pub entered: tokio::sync::Notify,
    pub release: tokio::sync::Notify,
}

#[cfg(test)]
impl ResumePause {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
struct HistoryEvent {
    kind: EventKind,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
enum EventKind {
    Started {
        claims_snapshot_digest: ContentDigest,
        definition_digest: ContentDigest,
        policy_digest: ContentDigest,
        deadline: Option<Timestamp>,
        input_ref: Option<String>,
        workflow_name: String,
        workflow_compatibility_version: u32,
        engine: EngineIdentity,
        run_id: String,
        at: Timestamp,
    },
    Cancel {
        at: Timestamp,
    },
    Approval {
        staging_id: String,
        outcome: ApprovalOutcome,
        at: Timestamp,
    },
    DeadlineFired {
        at: Timestamp,
    },
    ActivityCompleted {
        name: String,
        activity_id: String,
        input: String,
        output: String,
        at: Timestamp,
    },
    Completed {
        phase: RecordedTerminal,
        at: Timestamp,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PurgeDecision {
    Purge,
    KeepTerminal,
    KeepNonTerminal,
    OtherScope,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
enum RecordedTerminal {
    Cancelled,
    DeadlineExceeded,
    Succeeded,
}

struct Fold {
    phase: DurablePhase,
    approvals: Vec<RecordedApproval>,
    deadline: Option<Timestamp>,
    claims_snapshot_digest: ContentDigest,
    definition_digest: ContentDigest,
    policy_digest: ContentDigest,
    workflow_name: String,
    workflow_compatibility_version: u32,
    engine: EngineIdentity,
    run_id: String,
    input_ref_digest: Option<ContentDigest>,
    completed_at: Option<Timestamp>,
    activity_count: u64,
    usage: DurableUsage,
    completed_activity_ids: Vec<String>,
    completed_checkpoint_steps: Vec<crate::core::sa::PdcaStepKind>,
}

impl MockDurableExecutor {
    /// Mock that honestly advertises the single-node required set.
    pub fn new() -> Self {
        Self::with_capabilities(DurableCapabilities::single_node())
            .expect("single-node mock capabilities are supported")
    }

    /// Builds a mock with an explicit advertisement.
    ///
    /// Advertising `multi_node` is [`DurableError::CapabilityUnsupported`].
    /// A missing required capability is accepted by this constructor so the
    /// probe can be tested; every operation then fails closed.
    pub fn with_capabilities(capabilities: DurableCapabilities) -> Result<Self, DurableError> {
        if capabilities.multi_node {
            return Err(DurableError::CapabilityUnsupported {
                capability: DurableCapability::MultiNode,
            });
        }
        Ok(Self {
            capabilities,
            inner: Arc::new(Mutex::new(MockInner {
                instances: HashMap::new(),
                now: Timestamp::now(),
                drift: false,
                pause: None,
                gateway: None,
                ledger: LlmResultLedger::memory(),
                tools: None,
                side_effects: None,
                interrupt_after: None,
                tool_fault: None,
                claims: None,
                envelopes: CheckpointEnvelopeLog::memory(),
                audit: DurableAuditLog::memory(),
                #[cfg(test)]
                resume_calls: 0,
            })),
        })
    }

    pub fn engine_identity() -> EngineIdentity {
        EngineIdentity {
            name: MOCK_ENGINE_NAME.to_string(),
            version: MOCK_ENGINE_VERSION.to_string(),
        }
    }

    /// Moves the clock the deadline check reads. Replay uses the value
    /// captured at the start of the call, not a second read.
    #[cfg(test)]
    pub fn set_time(&self, now: Timestamp) {
        self.inner.lock().now = now;
    }

    /// Clock reading used for a new decision. Folds of recorded history do
    /// not call this again.
    pub fn now(&self) -> Timestamp {
        self.inner.lock().now
    }

    #[cfg(test)]
    pub fn instance_count(&self) -> usize {
        self.inner.lock().instances.len()
    }

    #[cfg(test)]
    pub fn resume_calls(&self) -> u64 {
        self.inner.lock().resume_calls
    }

    /// The next resume of a non-empty tenant waits after taking leases.
    #[cfg(test)]
    pub fn pause_next_resume(&self) -> Arc<ResumePause> {
        let pause = ResumePause::new();
        self.inner.lock().pause = Some(Arc::clone(&pause));
        pause
    }

    /// The next replay's second fold disagrees with the first. The instance
    /// is marked `needs_attention` and the drifted events are discarded.
    #[cfg(test)]
    pub fn inject_replay_drift(&self) {
        self.inner.lock().drift = true;
    }

    /// Install the gateway used by `llm_call` activities.
    pub fn set_llm_gateway(&self, gateway: Arc<dyn DurableLlmGateway>) {
        self.inner.lock().gateway = Some(gateway);
    }

    /// Install the runtime used by `tool_call` activities.
    pub fn set_tool_runtime(&self, runtime: Arc<dyn DurableToolRuntime>) {
        self.inner.lock().tools = Some(runtime);
    }

    /// Install the claims-scoped L0 side-effect ledger.
    pub fn set_side_effect_ledger(&self, ledger: SideEffectLedger) {
        self.inner.lock().side_effects = Some(ledger);
    }

    /// Bind verified claims used to write checkpoint envelopes.
    pub fn bind_claims(&self, claims: &IsolationClaims) {
        self.inner.lock().claims = Some(claims.clone());
    }

    /// Envelope log written by `commit_checkpoint`.
    pub fn checkpoint_envelopes(&self) -> CheckpointEnvelopeLog {
        self.inner.lock().envelopes.clone()
    }

    /// Audit log written on fail-closed replay and resume gates.
    pub fn audit_log(&self) -> DurableAuditLog {
        self.inner.lock().audit.clone()
    }

    /// Test hook: drop one envelope so history and envelopes disagree.
    #[cfg(test)]
    pub fn drop_checkpoint_envelope(
        &self,
        invocation_id: &str,
        step: crate::core::sa::PdcaStepKind,
    ) {
        let envelopes = self.inner.lock().envelopes.clone();
        let remaining: Vec<_> = envelopes
            .list(invocation_id)
            .unwrap_or_default()
            .into_iter()
            .filter(|envelope| envelope.step != step)
            .collect();
        let replacement = CheckpointEnvelopeLog::memory();
        for envelope in remaining {
            replacement.insert_raw(envelope).unwrap();
        }
        self.inner.lock().envelopes = replacement;
    }

    /// Stop the next tool call after intent or after execution, without
    /// recording the activity as complete.
    #[cfg(test)]
    pub fn interrupt_tool(&self, fault: ToolCallFault) {
        self.inner.lock().tool_fault = Some(fault);
    }

    /// Stop a PDCA program after this many completed activities. Resume
    /// continues from the recorded history.
    #[cfg(test)]
    pub fn interrupt_after_activities(&self, count: u64) {
        self.inner.lock().interrupt_after = Some(count);
    }

    /// Start an invocation that runs `program` as PDCA and LLM activities.
    pub async fn start_pdca(
        &self,
        request: DurableStart,
        program: DurablePdcaProgram,
    ) -> Result<DurableHandle, DurableError> {
        self.ensure(true)?;
        validate_durable_start(&request)?;
        super::activity::validate_program(&program)?;
        let now = self.now();
        let handle = {
            let mut guard = self.inner.lock();
            if guard.instances.contains_key(&request.invocation_id) {
                return Err(DurableError::AlreadyExists {
                    id: request.invocation_id,
                });
            }
            let run_id = uuid::Uuid::new_v4().hyphenated().to_string();
            let started = started_event(&request, &run_id, now);
            let events = project(&[started], now, false);
            let id = request.invocation_id.clone();
            guard.instances.insert(
                id.clone(),
                Instance {
                    events,
                    lease_held: false,
                    attention: None,
                    program: Some(program),
                },
            );
            DurableHandle {
                invocation_id: id,
                run_id,
                engine: Self::engine_identity(),
            }
        };
        self.drive_pdca(&handle.invocation_id).await?;
        Ok(handle)
    }

    async fn drive_pdca(&self, id: &InvocationId) -> Result<(), DurableError> {
        let (
            program,
            request_digests,
            completed,
            interrupt_after,
            gateway,
            ledger,
            tools,
            side_effects,
            tool_fault,
        ) = {
            let guard = self.inner.lock();
            let instance = guard
                .instances
                .get(id)
                .ok_or_else(|| DurableError::NotFound { id: id.clone() })?;
            let Some(program) = instance.program.clone() else {
                return Ok(());
            };
            if instance.attention.is_some() {
                return Ok(());
            }
            let current = fold(&instance.events);
            if !matches!(current.phase, DurablePhase::Running) {
                return Ok(());
            }
            (
                program,
                (current.definition_digest, current.policy_digest),
                current.completed_activity_ids,
                guard.interrupt_after,
                guard.gateway.clone(),
                guard.ledger.clone(),
                guard.tools.clone(),
                guard.side_effects.clone(),
                guard.tool_fault,
            )
        };
        let planned = planned_activities(id, &program, &request_digests.0, &request_digests.1)?;
        let mut completed_count = completed.len() as u64;
        for activity in planned {
            if completed.iter().any(|done| done == activity.activity_id()) {
                continue;
            }
            if interrupt_after.is_some_and(|limit| completed_count >= limit) {
                return Ok(());
            }
            let payload = activity.payload()?;
            let output = match &activity {
                PlannedActivity::PdcaStep(input) => execute_pdca_step(input),
                PlannedActivity::Checkpoint(input) => {
                    let (envelopes, claims) = {
                        let guard = self.inner.lock();
                        (guard.envelopes.clone(), guard.claims.clone())
                    };
                    let Some(claims) = claims else {
                        return Err(DurableError::MissingClaims);
                    };
                    commit_checkpoint_envelope(input, &envelopes, &claims)?
                }
                PlannedActivity::LlmCall(input) => {
                    let result = execute_llm_call(&ledger, gateway.as_deref(), input).await?;
                    serde_json::to_string(&result).map_err(|_| DurableError::Engine {
                        message: "failed to serialize llm_call result",
                    })?
                }
                PlannedActivity::ToolCall(input) => {
                    let Some(side_effects) = side_effects.as_ref() else {
                        return Err(DurableError::Engine {
                            message: "tool_call requires a claims-scoped side-effect ledger",
                        });
                    };
                    match execute_tool_call(side_effects, tools.as_deref(), input, tool_fault)
                        .await?
                    {
                        ToolCallDecision::Interrupted => {
                            self.inner.lock().tool_fault = None;
                            return Ok(());
                        }
                        ToolCallDecision::NeedsHumanReview => {
                            let mut guard = self.inner.lock();
                            if let Some(instance) = guard.instances.get_mut(id) {
                                instance.attention = Some(AttentionReason::UnknownSideEffect);
                            }
                            return Ok(());
                        }
                        ToolCallDecision::Completed(result) => serde_json::to_string(&result)
                            .map_err(|_| DurableError::Engine {
                                message: "failed to serialize tool_call result",
                            })?,
                    }
                }
            };
            let now = self.now();
            let mut guard = self.inner.lock();
            let instance = guard
                .instances
                .get_mut(id)
                .ok_or_else(|| DurableError::NotFound { id: id.clone() })?;
            instance.events.push(HistoryEvent {
                kind: EventKind::ActivityCompleted {
                    name: activity.name().to_string(),
                    activity_id: activity.activity_id().to_string(),
                    input: payload,
                    output,
                    at: now,
                },
            });
            completed_count = completed_count.saturating_add(1);
        }
        if interrupt_after.is_some_and(|limit| completed_count >= limit)
            && completed_count < planned_len(&program)
        {
            return Ok(());
        }
        let now = self.now();
        let mut guard = self.inner.lock();
        if let Some(instance) = guard.instances.get_mut(id) {
            let current = fold(&instance.events);
            if matches!(current.phase, DurablePhase::Running)
                && current.activity_count >= planned_len(&program)
            {
                instance.events.push(HistoryEvent {
                    kind: EventKind::Completed {
                        phase: RecordedTerminal::Succeeded,
                        at: now,
                    },
                });
            }
        }
        Ok(())
    }

    fn ensure(&self, mutating: bool) -> Result<(), DurableError> {
        let missing = self.capabilities.missing_required();
        if !missing.is_empty() {
            return Err(DurableError::CapabilityUnavailable {
                missing: MissingCapabilities::new(missing),
            });
        }
        if mutating && !self.capabilities.versioning {
            return Err(DurableError::CapabilityUnavailable {
                missing: MissingCapabilities::new(vec![DurableCapability::Versioning]),
            });
        }
        Ok(())
    }
}

impl Default for MockDurableExecutor {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl DurableExecutor for MockDurableExecutor {
    fn capabilities(&self) -> DurableCapabilities {
        self.capabilities
    }

    async fn start(&self, request: DurableStart) -> Result<DurableHandle, DurableError> {
        self.ensure(true)?;
        validate_durable_start(&request)?;
        let now = self.now();
        let mut guard = self.inner.lock();
        if guard.instances.contains_key(&request.invocation_id) {
            return Err(DurableError::AlreadyExists {
                id: request.invocation_id,
            });
        }
        let run_id = uuid::Uuid::new_v4().hyphenated().to_string();
        let started = started_event(&request, &run_id, now);
        let events = project(&[started], now, false);
        let id = request.invocation_id.clone();
        guard.instances.insert(
            id.clone(),
            Instance {
                events,
                lease_held: false,
                attention: None,
                program: None,
            },
        );
        Ok(DurableHandle {
            invocation_id: id,
            run_id,
            engine: Self::engine_identity(),
        })
    }

    async fn signal(&self, id: &InvocationId, signal: DurableSignal) -> Result<(), DurableError> {
        self.ensure(true)?;
        super::validate_durable_signal(&signal)?;
        let now = self.now();
        let mut guard = self.inner.lock();
        let instance = guard
            .instances
            .get_mut(id)
            .ok_or_else(|| DurableError::NotFound { id: id.clone() })?;
        if instance.lease_held {
            return Err(DurableError::LeaseConflict { id: id.clone() });
        }
        if instance.attention.is_some() {
            return Err(DurableError::NondeterministicReplay { id: id.clone() });
        }
        let updated = apply_signal(&instance.events, &signal, now)
            .map_err(|_| DurableError::IllegalSignal { id: id.clone() })?;
        if updated != instance.events {
            instance.events = updated;
        }
        Ok(())
    }

    async fn query_status(&self, id: &InvocationId) -> Result<DurableStatus, DurableError> {
        self.ensure(false)?;
        let guard = self.inner.lock();
        let instance = guard
            .instances
            .get(id)
            .ok_or_else(|| DurableError::NotFound { id: id.clone() })?;
        Ok(status_of(id, instance))
    }

    async fn resume_all_for_tenant(
        &self,
        claims: &IsolationClaims,
    ) -> Result<ResumeReport, DurableError> {
        self.ensure(true)?;
        self.bind_claims(claims);
        #[cfg(test)]
        {
            let mut guard = self.inner.lock();
            guard.resume_calls = guard.resume_calls.saturating_add(1);
        }
        let digest = claims_snapshot_digest(claims);
        let now = self.now();
        let (ids, pause) = {
            let mut guard = self.inner.lock();
            let mut ids = guard.ids_for_digest(&digest);
            if ids.is_empty() {
                return Ok(ResumeReport::empty());
            }
            if let Some(id) = ids
                .iter()
                .find(|id| {
                    guard.instances.get(*id).is_some_and(|instance| {
                        instance.attention == Some(AttentionReason::NondeterministicReplay)
                    })
                })
                .cloned()
            {
                return Err(DurableError::NondeterministicReplay { id });
            }
            ids.retain(|id| {
                guard
                    .instances
                    .get(id)
                    .is_none_or(|instance| instance.attention.is_none())
            });
            if ids.is_empty() {
                return Ok(ResumeReport::empty());
            }
            if let Some(id) = ids
                .iter()
                .find(|id| {
                    guard
                        .instances
                        .get(*id)
                        .is_some_and(|instance| instance.lease_held)
                })
                .cloned()
            {
                return Err(DurableError::LeaseConflict { id });
            }
            for id in &ids {
                guard
                    .instances
                    .get_mut(id)
                    .expect("id just collected")
                    .lease_held = true;
            }
            let pause = guard.pause.take();
            (ids, pause)
        };
        let _clear = ClearLeases {
            inner: Arc::clone(&self.inner),
            ids: ids.clone(),
        };
        if let Some(pause) = pause {
            pause.entered.notify_one();
            pause.release.notified().await;
        }
        {
            let envelopes = self.inner.lock().envelopes.clone();
            let audit = self.inner.lock().audit.clone();
            for id in &ids {
                let status = {
                    let guard = self.inner.lock();
                    let instance = guard
                        .instances
                        .get(id)
                        .ok_or_else(|| DurableError::NotFound { id: id.clone() })?;
                    status_of(id, instance)
                };
                if let Err(error) =
                    super::resume::require_history_envelope_agreement(&status, &envelopes, claims)
                {
                    let mut guard = self.inner.lock();
                    if let Some(instance) = guard.instances.get_mut(id) {
                        instance.attention = Some(AttentionReason::HistoryEnvelopeMismatch);
                    }
                    let _ = audit.append(id.as_str(), "history_envelope_mismatch");
                    return Err(error);
                }
            }
        }
        let replayed = {
            let mut guard = self.inner.lock();
            guard.replay(&ids, now)?
        };
        self.inner.lock().interrupt_after = None;
        self.inner.lock().tool_fault = None;
        for id in &ids {
            self.drive_pdca(id).await?;
        }
        let guard = self.inner.lock();
        let mut pairs = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(instance) = guard.instances.get(&id) {
                pairs.push((id.clone(), history_digest(&instance.events)));
            }
        }
        Ok(ResumeReport {
            history_digest: resume_history_digest(&pairs),
            ..replayed
        })
    }

    async fn purge(
        &self,
        claims: &IsolationClaims,
        before: Timestamp,
    ) -> Result<PurgeReport, DurableError> {
        self.ensure(true)?;
        let digest = claims_snapshot_digest(claims);
        let mut guard = self.inner.lock();
        let mut purged = Vec::new();
        let mut retained_non_terminal = 0;
        let mut retained_terminal = 0;
        let mut retained_other_scope = 0;
        let ids: Vec<InvocationId> = guard.instances.keys().cloned().collect();
        for id in ids {
            let decision = {
                let Some(instance) = guard.instances.get(&id) else {
                    continue;
                };
                let current = fold(&instance.events);
                if current.claims_snapshot_digest != digest {
                    PurgeDecision::OtherScope
                } else if instance.attention.is_none()
                    && current.phase.is_terminal()
                    && current
                        .completed_at
                        .is_some_and(|completed_at| completed_at < before)
                {
                    PurgeDecision::Purge
                } else if current.phase.is_terminal() && instance.attention.is_none() {
                    PurgeDecision::KeepTerminal
                } else {
                    PurgeDecision::KeepNonTerminal
                }
            };
            match decision {
                PurgeDecision::OtherScope => retained_other_scope += 1,
                PurgeDecision::KeepTerminal => retained_terminal += 1,
                PurgeDecision::KeepNonTerminal => retained_non_terminal += 1,
                PurgeDecision::Purge => {
                    purged.push(id.clone());
                    guard.instances.remove(&id);
                }
            }
        }
        purged.sort();
        Ok(PurgeReport {
            purged,
            retained_non_terminal,
            retained_terminal,
            retained_other_scope,
        })
    }
}

struct ClearLeases {
    inner: Arc<Mutex<MockInner>>,
    ids: Vec<InvocationId>,
}

impl Drop for ClearLeases {
    fn drop(&mut self) {
        let mut guard = self.inner.lock();
        for id in &self.ids {
            if let Some(instance) = guard.instances.get_mut(id) {
                instance.lease_held = false;
            }
        }
    }
}

impl MockInner {
    fn ids_for_digest(&self, digest: &ContentDigest) -> Vec<InvocationId> {
        let mut ids: Vec<InvocationId> = self
            .instances
            .iter()
            .filter(|(_, instance)| fold(&instance.events).claims_snapshot_digest == *digest)
            .map(|(id, _)| id.clone())
            .collect();
        ids.sort();
        ids
    }

    fn replay(
        &mut self,
        ids: &[InvocationId],
        now: Timestamp,
    ) -> Result<ResumeReport, DurableError> {
        let drift = std::mem::take(&mut self.drift);
        let mut plans = Vec::with_capacity(ids.len());
        let mut diverged = Vec::new();
        for id in ids {
            let instance = self.instances.get(id).expect("lease set on existing id");
            let before = fold(&instance.events);
            let first = project(&instance.events, now, false);
            let second = project(&instance.events, now, drift);
            if first != second {
                diverged.push(id.clone());
                continue;
            }
            let after = fold(&first);
            plans.push(ReplayPlan {
                id: id.clone(),
                events: first,
                already_terminal: before.phase.is_terminal(),
                timer_resolved: !before.phase.is_terminal() && after.phase.is_terminal(),
            });
        }
        if let Some(id) = diverged.first().cloned() {
            for bad in &diverged {
                if let Some(instance) = self.instances.get_mut(bad) {
                    instance.attention = Some(AttentionReason::NondeterministicReplay);
                }
            }
            // Matching plans are left untouched. The drifted projection is not stored.
            let audit = self.audit.clone();
            for bad in &diverged {
                let _ = audit.append(bad.as_str(), "nondeterministic_replay");
            }
            return Err(DurableError::NondeterministicReplay { id });
        }
        let mut pairs = Vec::with_capacity(plans.len());
        let mut already_terminal = Vec::new();
        let mut timer_resolved = Vec::new();
        let mut replayed = Vec::with_capacity(plans.len());
        for plan in plans {
            let instance = self
                .instances
                .get_mut(&plan.id)
                .expect("plan id still present");
            instance.events = plan.events;
            pairs.push((plan.id.clone(), history_digest(&instance.events)));
            if plan.already_terminal {
                already_terminal.push(plan.id.clone());
            }
            if plan.timer_resolved {
                timer_resolved.push(plan.id.clone());
            }
            replayed.push(plan.id);
        }
        Ok(ResumeReport {
            replayed,
            already_terminal,
            timer_resolved,
            history_digest: resume_history_digest(&pairs),
        })
    }
}

struct ReplayPlan {
    id: InvocationId,
    events: Vec<HistoryEvent>,
    already_terminal: bool,
    timer_resolved: bool,
}

fn started_event(request: &DurableStart, run_id: &str, at: Timestamp) -> HistoryEvent {
    HistoryEvent {
        kind: EventKind::Started {
            claims_snapshot_digest: request.claims_snapshot_digest.clone(),
            definition_digest: request.definition_digest.clone(),
            policy_digest: request.policy_digest.clone(),
            deadline: request.deadline,
            input_ref: request.input_ref.clone(),
            workflow_name: request.workflow_name.clone(),
            workflow_compatibility_version: request.workflow_compatibility_version,
            engine: MockDurableExecutor::engine_identity(),
            run_id: run_id.to_string(),
            at,
        },
    }
}

/// Pure projection. `drift` appends an extra event so a second call can
/// disagree; callers compare the two vectors and drop both when they differ.
fn project(events: &[HistoryEvent], now: Timestamp, drift: bool) -> Vec<HistoryEvent> {
    let mut projected = events.to_vec();
    let current = fold(&projected);
    if matches!(current.phase, DurablePhase::Running)
        && current.deadline.is_some_and(|deadline| deadline <= now)
    {
        projected.push(HistoryEvent {
            kind: EventKind::DeadlineFired { at: now },
        });
        projected.push(HistoryEvent {
            kind: EventKind::Completed {
                phase: RecordedTerminal::DeadlineExceeded,
                at: now,
            },
        });
    }
    if drift {
        projected.push(HistoryEvent {
            kind: EventKind::DeadlineFired { at: now },
        });
    }
    projected
}

fn apply_signal(
    events: &[HistoryEvent],
    signal: &DurableSignal,
    now: Timestamp,
) -> Result<Vec<HistoryEvent>, ()> {
    let current = fold(events);
    match signal {
        DurableSignal::Cancel => match current.phase {
            DurablePhase::Cancelled => Ok(events.to_vec()),
            DurablePhase::Running => {
                let mut updated = events.to_vec();
                updated.push(HistoryEvent {
                    kind: EventKind::Cancel { at: now },
                });
                updated.push(HistoryEvent {
                    kind: EventKind::Completed {
                        phase: RecordedTerminal::Cancelled,
                        at: now,
                    },
                });
                Ok(updated)
            }
            _ => Err(()),
        },
        DurableSignal::Approval {
            staging_id,
            outcome,
        } => {
            if !matches!(current.phase, DurablePhase::Running) {
                return Err(());
            }
            if current
                .approvals
                .iter()
                .any(|approval| approval.staging_id == *staging_id)
            {
                return Err(());
            }
            let mut updated = events.to_vec();
            updated.push(HistoryEvent {
                kind: EventKind::Approval {
                    staging_id: staging_id.clone(),
                    outcome: *outcome,
                    at: now,
                },
            });
            Ok(updated)
        }
    }
}

fn fold(events: &[HistoryEvent]) -> Fold {
    let HistoryEvent {
        kind:
            EventKind::Started {
                claims_snapshot_digest,
                definition_digest,
                policy_digest,
                deadline,
                input_ref,
                workflow_name,
                workflow_compatibility_version,
                engine,
                run_id,
                ..
            },
    } = events
        .first()
        .expect("instance history starts with Started")
    else {
        panic!("instance history starts with Started");
    };
    let mut fold = Fold {
        phase: DurablePhase::Running,
        approvals: Vec::new(),
        deadline: *deadline,
        claims_snapshot_digest: claims_snapshot_digest.clone(),
        definition_digest: definition_digest.clone(),
        policy_digest: policy_digest.clone(),
        workflow_name: workflow_name.clone(),
        workflow_compatibility_version: *workflow_compatibility_version,
        engine: engine.clone(),
        run_id: run_id.clone(),
        input_ref_digest: input_ref
            .as_ref()
            .map(|value| ContentDigest::sha256(value.as_bytes())),
        completed_at: None,
        activity_count: 0,
        usage: DurableUsage::default(),
        completed_activity_ids: Vec::new(),
        completed_checkpoint_steps: Vec::new(),
    };
    let mut llm_outputs = Vec::new();
    for event in events.iter().skip(1) {
        match &event.kind {
            EventKind::Started { .. } => {}
            EventKind::Cancel { .. } => {
                if matches!(fold.phase, DurablePhase::Running) {
                    fold.phase = DurablePhase::Cancelled;
                }
            }
            EventKind::Approval {
                staging_id,
                outcome,
                ..
            } => {
                if matches!(fold.phase, DurablePhase::Running) {
                    fold.approvals.push(RecordedApproval {
                        staging_id: staging_id.clone(),
                        outcome: *outcome,
                    });
                }
            }
            EventKind::DeadlineFired { .. } => {
                if matches!(fold.phase, DurablePhase::Running) {
                    fold.phase = DurablePhase::Failed {
                        reason: DurableFailureReason::DeadlineExceeded,
                    };
                }
            }
            EventKind::ActivityCompleted {
                name,
                activity_id,
                input,
                output,
                ..
            } => {
                if matches!(fold.phase, DurablePhase::Running) {
                    fold.activity_count = fold.activity_count.saturating_add(1);
                    fold.completed_activity_ids.push(activity_id.clone());
                    if name == LLM_CALL_ACTIVITY {
                        if let Ok(result) = serde_json::from_str::<LlmCallActivityOutput>(output) {
                            llm_outputs.push(result);
                        }
                    }
                    if name == COMMIT_CHECKPOINT_ACTIVITY {
                        if let Some(step) = checkpoint_step_from_input(input) {
                            fold.completed_checkpoint_steps.push(step);
                        }
                    }
                }
            }
            EventKind::Completed { phase, at } => {
                fold.phase = match phase {
                    RecordedTerminal::Cancelled => DurablePhase::Cancelled,
                    RecordedTerminal::DeadlineExceeded => DurablePhase::Failed {
                        reason: DurableFailureReason::DeadlineExceeded,
                    },
                    RecordedTerminal::Succeeded => DurablePhase::Succeeded,
                };
                fold.completed_at = Some(*at);
            }
        }
    }
    fold.usage = usage_from_llm_outputs(&llm_outputs);
    fold
}

fn status_of(id: &InvocationId, instance: &Instance) -> DurableStatus {
    let current = fold(&instance.events);
    let phase = match instance.attention {
        Some(reason) => DurablePhase::NeedsAttention { reason },
        None => current.phase,
    };
    DurableStatus {
        invocation_id: id.clone(),
        run_id: current.run_id,
        phase,
        claims_snapshot_digest: current.claims_snapshot_digest,
        definition_digest: current.definition_digest,
        policy_digest: current.policy_digest,
        workflow_name: current.workflow_name,
        workflow_compatibility_version: current.workflow_compatibility_version,
        engine: current.engine,
        deadline: current.deadline,
        approvals: current.approvals,
        history_digest: history_digest(&instance.events),
        activity_count: current.activity_count,
        lease_held: instance.lease_held,
        input_ref_digest: current.input_ref_digest,
        usage: current.usage,
        completed_checkpoint_steps: current.completed_checkpoint_steps,
    }
}

fn planned_len(program: &DurablePdcaProgram) -> u64 {
    program
        .steps
        .iter()
        .map(|step| 2 + step.llm_calls.len() as u64 + step.tool_calls.len() as u64)
        .sum()
}

fn history_digest(events: &[HistoryEvent]) -> ContentDigest {
    let bytes = serde_json::to_vec(events).expect("history events are serializable");
    ContentDigest::sha256(&bytes)
}
