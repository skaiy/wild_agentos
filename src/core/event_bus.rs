//! Event Bus - Async event notification system with O(1) bitmap routing
//!
//! The event bus enables loose coupling between agents through
//! asynchronous event notifications.
//!
//! Key features:
//! - O(1) bitmap routing for type-based event matching
//! - Zero-copy event broadcasting using Arc
//! - SSE streaming support for real-time clients

use std::collections::HashMap;
use std::future::Future;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dashmap::{DashMap, DashSet};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use tracing::debug;

/// Bus event that tells subscribers a task was cancelled.
///
/// The SSE name is `task.cancelled`. This constant is the in-process event
/// type. It is exempt from the stop gate so the termination event itself is
/// not dropped after the run is marked stopped.
pub const TASK_CANCELLED_EVENT: &str = "TASK_CANCELLED";

/// Source stamped on a kernel-originated cancel event.
///
/// Caller-posted events are forced to `external:http:…` and cannot use this
/// source, so a stream can trust it as the cancel endpoint rather than a
/// client-injected control event.
pub const TASK_CANCEL_SOURCE: &str = "kernel:task-cancel";

/// Event types in the PDCA system
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum EventType {
    // Task lifecycle
    TaskCreated,
    TaskStarted,
    TaskCompleted,
    TaskFailed,
    TaskArchived,

    // PDCA phase events
    PlanStarted,
    PlanCompleted,
    DoStarted,
    DoCompleted,
    CheckStarted,
    CheckCompleted,
    ActStarted,
    ActCompleted,

    // Node events
    NodeCreated,
    NodeUpdated,
    NodeDeleted,

    // Agent events
    AgentStarted,
    AgentCompleted,
    AgentError,

    // System events
    CycleIteration,
    ThresholdExceeded,
    InterventionRequired,

    // Memory events
    MemoryInvalidate,
    MemoryWriteBack,
    MemoryPrefetch,
    MemoryLoad,

    // 5W2H constraint events
    DeadlineApproaching,
    BudgetExceeded,

    // Human approval events
    HumanApprovalRequired,
    HumanApprovalResult,

    // Auditable ontology action decisions
    ActionAudit,

    // User supplementary input event
    UserSupplementaryInput,

    // ===== Batch Agent events =====
    BatchAgentRegistered,
    BatchAgentStarted,
    BatchAgentStopped,
    BatchAgentError,
    BatchExtractionStarted,
    BatchExtractionCompleted,
    BatchExtractionFailed,
    BatchEntityDetected,
    BatchRelationDetected,
    BatchIntentDetected,
    BatchDecisionDetected,
    BatchContextInjected,

    // ===== Batch Agent Maintenance events =====
    BatchSkillMergeSuggested,
    BatchSkillMergeApplied,
    BatchFragmentRefined,
    BatchEntityResolved,
    BatchEntityMergeConflict,
    BatchFailurePatternDetected,
    BatchHealthReportGenerated,
    BatchMemoryCompacted,
    BatchLinkRecommended,
    BatchLinkApplied,
    BatchTemplateAnalysisReady,

    // ===== Workspace file events =====
    WorkspaceFileCreated,
    WorkspaceFileModified,
    WorkspaceFileRemoved,
    WorkspaceFileStale,

    // Custom
    Custom(String),
}

impl EventType {
    pub fn as_str(&self) -> &str {
        match self {
            EventType::TaskCreated => "TASK_CREATED",
            EventType::TaskStarted => "TASK_STARTED",
            EventType::TaskCompleted => "TASK_COMPLETED",
            EventType::TaskFailed => "TASK_FAILED",
            EventType::TaskArchived => "TASK_ARCHIVED",
            EventType::PlanStarted => "PLAN_STARTED",
            EventType::PlanCompleted => "PLAN_COMPLETED",
            EventType::DoStarted => "DO_STARTED",
            EventType::DoCompleted => "DO_COMPLETED",
            EventType::CheckStarted => "CHECK_STARTED",
            EventType::CheckCompleted => "CHECK_COMPLETED",
            EventType::ActStarted => "ACT_STARTED",
            EventType::ActCompleted => "ACT_COMPLETED",
            EventType::NodeCreated => "NODE_CREATED",
            EventType::NodeUpdated => "NODE_UPDATED",
            EventType::NodeDeleted => "NODE_DELETED",
            EventType::AgentStarted => "AGENT_STARTED",
            EventType::AgentCompleted => "AGENT_COMPLETED",
            EventType::AgentError => "AGENT_ERROR",
            EventType::CycleIteration => "CYCLE_ITERATION",
            EventType::ThresholdExceeded => "THRESHOLD_EXCEEDED",
            EventType::InterventionRequired => "INTERVENTION_REQUIRED",
            EventType::MemoryInvalidate => "MEMORY_INVALIDATE",
            EventType::MemoryWriteBack => "MEMORY_WRITE_BACK",
            EventType::MemoryPrefetch => "MEMORY_PREFETCH",
            EventType::MemoryLoad => "MEMORY_LOAD",
            EventType::DeadlineApproaching => "DEADLINE_APPROACHING",
            EventType::BudgetExceeded => "BUDGET_EXCEEDED",
            EventType::HumanApprovalRequired => "HUMAN_APPROVAL_REQUIRED",
            EventType::HumanApprovalResult => "HUMAN_APPROVAL_RESULT",
            EventType::ActionAudit => "ACTION_AUDIT",
            EventType::UserSupplementaryInput => "USER_SUPPLEMENTARY_INPUT",
            EventType::BatchAgentRegistered => "BATCH_AGENT_REGISTERED",
            EventType::BatchAgentStarted => "BATCH_AGENT_STARTED",
            EventType::BatchAgentStopped => "BATCH_AGENT_STOPPED",
            EventType::BatchAgentError => "BATCH_AGENT_ERROR",
            EventType::BatchExtractionStarted => "BATCH_EXTRACTION_STARTED",
            EventType::BatchExtractionCompleted => "BATCH_EXTRACTION_COMPLETED",
            EventType::BatchExtractionFailed => "BATCH_EXTRACTION_FAILED",
            EventType::BatchEntityDetected => "BATCH_ENTITY_DETECTED",
            EventType::BatchRelationDetected => "BATCH_RELATION_DETECTED",
            EventType::BatchIntentDetected => "BATCH_INTENT_DETECTED",
            EventType::BatchDecisionDetected => "BATCH_DECISION_DETECTED",
            EventType::BatchContextInjected => "BATCH_CONTEXT_INJECTED",
            EventType::BatchSkillMergeSuggested => "BATCH_SKILL_MERGE_SUGGESTED",
            EventType::BatchSkillMergeApplied => "BATCH_SKILL_MERGE_APPLIED",
            EventType::BatchFragmentRefined => "BATCH_FRAGMENT_REFINED",
            EventType::BatchEntityResolved => "BATCH_ENTITY_RESOLVED",
            EventType::BatchEntityMergeConflict => "BATCH_ENTITY_MERGE_CONFLICT",
            EventType::BatchFailurePatternDetected => "BATCH_FAILURE_PATTERN_DETECTED",
            EventType::BatchHealthReportGenerated => "BATCH_HEALTH_REPORT_GENERATED",
            EventType::BatchMemoryCompacted => "BATCH_MEMORY_COMPACTED",
            EventType::BatchLinkRecommended => "BATCH_LINK_RECOMMENDED",
            EventType::BatchLinkApplied => "BATCH_LINK_APPLIED",
            EventType::BatchTemplateAnalysisReady => "BATCH_TEMPLATE_ANALYSIS_READY",
            EventType::WorkspaceFileCreated => "WORKSPACE_FILE_CREATED",
            EventType::WorkspaceFileModified => "WORKSPACE_FILE_MODIFIED",
            EventType::WorkspaceFileRemoved => "WORKSPACE_FILE_REMOVED",
            EventType::WorkspaceFileStale => "WORKSPACE_FILE_STALE",
            EventType::Custom(s) => s.as_str(),
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Self {
        match s {
            "TASK_CREATED" => EventType::TaskCreated,
            "TASK_STARTED" => EventType::TaskStarted,
            "TASK_COMPLETED" => EventType::TaskCompleted,
            "TASK_FAILED" => EventType::TaskFailed,
            "TASK_ARCHIVED" => EventType::TaskArchived,
            "PLAN_STARTED" => EventType::PlanStarted,
            "PLAN_COMPLETED" => EventType::PlanCompleted,
            "DO_STARTED" => EventType::DoStarted,
            "DO_COMPLETED" => EventType::DoCompleted,
            "CHECK_STARTED" => EventType::CheckStarted,
            "CHECK_COMPLETED" => EventType::CheckCompleted,
            "ACT_STARTED" => EventType::ActStarted,
            "ACT_COMPLETED" => EventType::ActCompleted,
            "NODE_CREATED" => EventType::NodeCreated,
            "NODE_UPDATED" => EventType::NodeUpdated,
            "NODE_DELETED" => EventType::NodeDeleted,
            "AGENT_STARTED" => EventType::AgentStarted,
            "AGENT_COMPLETED" => EventType::AgentCompleted,
            "AGENT_ERROR" => EventType::AgentError,
            "CYCLE_ITERATION" => EventType::CycleIteration,
            "THRESHOLD_EXCEEDED" => EventType::ThresholdExceeded,
            "INTERVENTION_REQUIRED" => EventType::InterventionRequired,
            "MEMORY_INVALIDATE" => EventType::MemoryInvalidate,
            "MEMORY_WRITE_BACK" => EventType::MemoryWriteBack,
            "MEMORY_PREFETCH" => EventType::MemoryPrefetch,
            "MEMORY_LOAD" => EventType::MemoryLoad,
            "DEADLINE_APPROACHING" => EventType::DeadlineApproaching,
            "BUDGET_EXCEEDED" => EventType::BudgetExceeded,
            "HUMAN_APPROVAL_REQUIRED" => EventType::HumanApprovalRequired,
            "HUMAN_APPROVAL_RESULT" => EventType::HumanApprovalResult,
            "ACTION_AUDIT" => EventType::ActionAudit,
            "USER_SUPPLEMENTARY_INPUT" => EventType::UserSupplementaryInput,
            "BATCH_AGENT_REGISTERED" => EventType::BatchAgentRegistered,
            "BATCH_AGENT_STARTED" => EventType::BatchAgentStarted,
            "BATCH_AGENT_STOPPED" => EventType::BatchAgentStopped,
            "BATCH_AGENT_ERROR" => EventType::BatchAgentError,
            "BATCH_EXTRACTION_STARTED" => EventType::BatchExtractionStarted,
            "BATCH_EXTRACTION_COMPLETED" => EventType::BatchExtractionCompleted,
            "BATCH_EXTRACTION_FAILED" => EventType::BatchExtractionFailed,
            "BATCH_ENTITY_DETECTED" => EventType::BatchEntityDetected,
            "BATCH_RELATION_DETECTED" => EventType::BatchRelationDetected,
            "BATCH_INTENT_DETECTED" => EventType::BatchIntentDetected,
            "BATCH_DECISION_DETECTED" => EventType::BatchDecisionDetected,
            "BATCH_CONTEXT_INJECTED" => EventType::BatchContextInjected,
            "BATCH_SKILL_MERGE_SUGGESTED" => EventType::BatchSkillMergeSuggested,
            "BATCH_SKILL_MERGE_APPLIED" => EventType::BatchSkillMergeApplied,
            "BATCH_FRAGMENT_REFINED" => EventType::BatchFragmentRefined,
            "BATCH_ENTITY_RESOLVED" => EventType::BatchEntityResolved,
            "BATCH_ENTITY_MERGE_CONFLICT" => EventType::BatchEntityMergeConflict,
            "BATCH_FAILURE_PATTERN_DETECTED" => EventType::BatchFailurePatternDetected,
            "BATCH_HEALTH_REPORT_GENERATED" => EventType::BatchHealthReportGenerated,
            "BATCH_MEMORY_COMPACTED" => EventType::BatchMemoryCompacted,
            "BATCH_LINK_RECOMMENDED" => EventType::BatchLinkRecommended,
            "BATCH_LINK_APPLIED" => EventType::BatchLinkApplied,
            "BATCH_TEMPLATE_ANALYSIS_READY" => EventType::BatchTemplateAnalysisReady,
            "WORKSPACE_FILE_CREATED" => EventType::WorkspaceFileCreated,
            "WORKSPACE_FILE_MODIFIED" => EventType::WorkspaceFileModified,
            "WORKSPACE_FILE_REMOVED" => EventType::WorkspaceFileRemoved,
            "WORKSPACE_FILE_STALE" => EventType::WorkspaceFileStale,
            other => EventType::Custom(other.to_string()),
        }
    }
}

impl FromStr for EventType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(EventType::from_str(s))
    }
}

/// Type mask for O(1) bitmap routing
///
/// Each @type gets assigned a unique bit position.
/// Event matching is done via bitwise AND operation.
#[derive(Debug, Clone)]
pub struct TypeMask {
    masks: HashMap<String, u64>,
    next_bit: u32,
}

impl TypeMask {
    pub fn new() -> Self {
        Self {
            masks: HashMap::new(),
            next_bit: 0,
        }
    }

    pub fn get_or_create_mask(&mut self, type_name: &str) -> u64 {
        if let Some(&mask) = self.masks.get(type_name) {
            return mask;
        }

        if self.next_bit >= 64 {
            panic!("TypeMask overflow: more than 64 types registered");
        }

        let mask = 1u64 << self.next_bit;
        self.next_bit += 1;
        self.masks.insert(type_name.to_string(), mask);
        mask
    }

    pub fn combine_masks(&self, types: &[String]) -> u64 {
        types
            .iter()
            .filter_map(|t| self.masks.get(t))
            .fold(0u64, |acc, &mask| acc | mask)
    }

    pub fn get_mask(&self, type_name: &str) -> Option<u64> {
        self.masks.get(type_name).copied()
    }

    pub fn type_count(&self) -> usize {
        self.masks.len()
    }
}

impl Default for TypeMask {
    fn default() -> Self {
        Self::new()
    }
}

/// Internal event with bitmap for O(1) routing
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InternalEvent {
    pub event_id: u64,
    pub change_type: String,
    pub affected_iri: Arc<str>,
    pub affected_types_mask: u64,
    pub scope_iri: Arc<str>,
    pub timestamp: i64,
    pub payload: String,
}

/// An event in the system
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, Default)]
pub enum EventPriority {
    Low = 0,
    #[default]
    Normal = 1,
    High = 2,
    Critical = 3,
}

#[derive(Debug, Clone)]
pub struct Event {
    pub event_id: String,
    pub task_iri: String,
    pub event_type: String,
    pub source_agent_iri: String,
    pub payload: String,
    pub payload_json_ld: String,
    pub timestamp: Timestamp,
    pub sequence: u64,
    pub type_mask: u64,
    pub priority: EventPriority,
}

/// Subscription with bitmap routing
#[derive(Debug, Clone)]
pub struct Subscription {
    pub subscriber_id: String,
    pub type_mask: u64,
    pub scope_iri: Option<String>,
    pub event_types: Vec<String>,
    /// When set, an event whose payload names a different tenant is not a match.
    /// Events that omit `tenant_id` are not rejected by this field.
    pub tenant_id: Option<String>,
    /// When set, an event whose payload names a different project is not a match.
    /// Events that omit `project_id` are not rejected by this field.
    pub project_id: Option<String>,
}

impl Subscription {
    pub fn new(subscriber_id: String) -> Self {
        Self {
            subscriber_id,
            type_mask: 0,
            scope_iri: None,
            event_types: Vec::new(),
            tenant_id: None,
            project_id: None,
        }
    }

    pub fn with_type_mask(mut self, mask: u64) -> Self {
        self.type_mask = mask;
        self
    }

    pub fn with_scope(mut self, scope_iri: String) -> Self {
        self.scope_iri = Some(scope_iri);
        self
    }

    pub fn with_event_types(mut self, types: Vec<String>) -> Self {
        self.event_types = types;
        self
    }

    pub fn with_tenant_project(
        mut self,
        tenant_id: impl Into<String>,
        project_id: impl Into<String>,
    ) -> Self {
        self.tenant_id = Some(tenant_id.into());
        self.project_id = Some(project_id.into());
        self
    }

    /// O(1) check if event matches subscription
    pub fn matches(&self, event: &Event) -> bool {
        if self.type_mask != 0 && (event.type_mask & self.type_mask) == 0 {
            return false;
        }

        if let Some(ref scope) = self.scope_iri {
            if &event.task_iri != scope {
                return false;
            }
        }

        if !self.event_types.is_empty() && !self.event_types.contains(&event.event_type) {
            return false;
        }

        if self.tenant_id.is_some() || self.project_id.is_some() {
            if let Ok(payload) = serde_json::from_str::<serde_json::Value>(&event.payload) {
                if let Some(tenant_id) = self.tenant_id.as_deref() {
                    if payload
                        .get("tenant_id")
                        .and_then(|value| value.as_str())
                        .is_some_and(|value| value != tenant_id)
                    {
                        return false;
                    }
                }
                if let Some(project_id) = self.project_id.as_deref() {
                    if payload
                        .get("project_id")
                        .and_then(|value| value.as_str())
                        .is_some_and(|value| value != project_id)
                    {
                        return false;
                    }
                }
            }
        }

        true
    }
}

/// Event bus configuration
#[derive(Debug, Clone)]
pub struct EventBusConfig {
    /// Buffer size for broadcast channel
    pub buffer_size: usize,

    /// Maximum events to keep in history
    pub max_history: usize,
}

impl Default for EventBusConfig {
    fn default() -> Self {
        Self {
            buffer_size: 1000,
            max_history: 10000,
        }
    }
}

/// The event bus with O(1) bitmap routing
pub struct EventBus {
    /// Broadcast sender
    sender: broadcast::Sender<Event>,

    /// Event counter
    event_count: AtomicU64,

    /// Subscriber count
    subscriber_count: AtomicU64,

    /// Type mask registry
    type_mask: std::sync::Mutex<TypeMask>,

    /// Tasks whose execution must not publish further events.
    ///
    /// Inserted by the cancel endpoint before the termination event. Later
    /// `emit` calls for that task are dropped, except `TASK_CANCELLED`.
    stopped: DashSet<String>,

    /// Cancellation tokens for runs that are currently executing.
    ///
    /// The HTTP stream and the invocation bridge register the token they
    /// already pass to the executor. Cancel fires it so the run leaves at
    /// the next `.await`, in addition to the cooperative checkpoints.
    run_tokens: DashMap<String, CancellationToken>,

    /// Last cancel payload (`task_id`, `reason`, `ts`) for late subscribers.
    ///
    /// Broadcast does not replay. A chat stream that attaches after the
    /// event was sent still needs the same JSON.
    cancel_payloads: DashMap<String, String>,

    /// Tasks whose PDCA dispatch hit the per-node timeout. Inner loops stop
    /// at the next cooperative check instead of continuing after the waiter
    /// dropped the future.
    dispatch_timeouts: DashSet<String>,
}

impl EventBus {
    /// Create a new event bus
    pub fn new(buffer_size: usize) -> Self {
        let (sender, _) = broadcast::channel(buffer_size);

        Self {
            sender,
            event_count: AtomicU64::new(0),
            subscriber_count: AtomicU64::new(0),
            type_mask: std::sync::Mutex::new(TypeMask::new()),
            stopped: DashSet::new(),
            run_tokens: DashMap::new(),
            cancel_payloads: DashMap::new(),
            dispatch_timeouts: DashSet::new(),
        }
    }

    /// Remember the token that aborts one live run.
    ///
    /// A second register for the same task replaces the previous token. The
    /// previous token is not cancelled: only one executor owns a task.
    pub(crate) fn register_run(&self, task_iri: &str, token: CancellationToken) {
        self.run_tokens.insert(task_iri.to_string(), token);
    }

    /// Drop the live token after the run has left `execute`.
    ///
    /// Does not clear the stopped set. A finished cancel must keep dropping
    /// late execution events.
    pub(crate) fn finish_run(&self, task_iri: &str) {
        self.run_tokens.remove(task_iri);
    }

    /// True when this task has a registered execution token.
    ///
    /// Tests wait on this before cancelling, so the token exists when
    /// `request_stop` runs. Production code uses the token itself.
    #[cfg(test)]
    pub(crate) fn has_run(&self, task_iri: &str) -> bool {
        self.run_tokens.contains_key(task_iri)
    }

    /// Stop further events and fire the run token, if one is registered.
    ///
    /// The token clone held by the executor observes the same cancel.
    pub(crate) fn request_stop(&self, task_iri: &str) {
        self.stopped.insert(task_iri.to_string());
        if let Some((_, token)) = self.run_tokens.remove(task_iri) {
            token.cancel();
        }
    }

    /// Whether checkpoints and `emit` must treat the task as stopped.
    pub(crate) fn is_stopped(&self, task_iri: &str) -> bool {
        self.stopped.contains(task_iri)
    }

    /// Record that this task's current dispatch exceeded its timeout.
    ///
    /// Does not mark the task cancelled: the pipeline status stays `timeout`.
    pub(crate) fn mark_dispatch_timeout(&self, task_iri: &str) {
        self.dispatch_timeouts.insert(task_iri.to_string());
    }

    /// True when the current dispatch already timed out.
    pub(crate) fn dispatch_timed_out(&self, task_iri: &str) -> bool {
        self.dispatch_timeouts.contains(task_iri)
    }

    /// Clear the timeout mark when a later cycle starts.
    pub(crate) fn clear_dispatch_timeout(&self, task_iri: &str) {
        self.dispatch_timeouts.remove(task_iri);
    }

    /// Payload of the cancel event already published for `task_iri`.
    pub(crate) fn cancel_payload(&self, task_iri: &str) -> Option<String> {
        self.cancel_payloads
            .get(task_iri)
            .map(|entry| entry.clone())
    }
}

/// Removes the run token when the invocation path returns.
///
/// The guard does not clear the stopped set. `request_stop` may already
/// have removed the token; a second `finish_run` is a no-op.
pub(crate) struct RegisteredRun {
    bus: Arc<EventBus>,
    task_iri: String,
}

impl RegisteredRun {
    /// Register `token` and keep it until this value is dropped.
    pub(crate) fn arm(bus: Arc<EventBus>, task_iri: &str, token: CancellationToken) -> Self {
        bus.register_run(task_iri, token);
        Self {
            bus,
            task_iri: task_iri.to_string(),
        }
    }
}

impl Drop for RegisteredRun {
    fn drop(&mut self) {
        self.bus.finish_run(&self.task_iri);
    }
}

impl EventBus {
    /// Emit an event
    pub async fn emit(
        &self,
        task_iri: &str,
        event_type: &str,
        source_agent_iri: &str,
        payload: &str,
    ) -> String {
        self.emit_with_priority(
            task_iri,
            event_type,
            source_agent_iri,
            payload,
            EventPriority::Normal,
        )
        .await
    }

    pub async fn emit_with_priority(
        &self,
        task_iri: &str,
        event_type: &str,
        source_agent_iri: &str,
        payload: &str,
        priority: EventPriority,
    ) -> String {
        // A stopped task may still publish the one termination event. Every
        // other event is execution progress and must not reach subscribers.
        if event_type == TASK_CANCELLED_EVENT {
            self.cancel_payloads
                .insert(task_iri.to_string(), payload.to_string());
        } else if self.stopped.contains(task_iri) {
            debug!(task_iri = %task_iri, event_type = %event_type, "dropped event for stopped task");
            return String::new();
        }

        let sequence = self.event_count.fetch_add(1, Ordering::Relaxed);
        let event_id = format!("evt_{}", uuid::Uuid::new_v4().hyphenated());

        let type_mask = {
            let mut mask = self.type_mask.lock().expect("type_mask Mutex poisoned");
            mask.get_or_create_mask(event_type)
        };

        let event = Event {
            event_id: event_id.clone(),
            task_iri: task_iri.to_string(),
            event_type: event_type.to_string(),
            source_agent_iri: source_agent_iri.to_string(),
            payload: payload.to_string(),
            payload_json_ld: payload.to_string(),
            timestamp: Timestamp::now(),
            sequence,
            type_mask,
            priority,
        };

        debug!(
            event_id = %event_id,
            event_type = %event_type,
            task_iri = %task_iri,
            type_mask = %type_mask,
            "Event emitted"
        );

        let _ = self.sender.send(event);

        event_id
    }

    /// Subscribe to events
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.subscriber_count.fetch_add(1, Ordering::Relaxed);
        self.sender.subscribe()
    }

    /// Subscribe with a specific subscription filter
    pub fn subscribe_with_filter(&self, _subscription: Subscription) -> broadcast::Receiver<Event> {
        self.subscriber_count.fetch_add(1, Ordering::Relaxed);
        self.sender.subscribe()
    }

    /// Register a type for bitmap routing
    pub fn register_type(&self, type_name: &str) -> u64 {
        let mut mask = self.type_mask.lock().expect("type_mask Mutex poisoned");
        mask.get_or_create_mask(type_name)
    }

    /// Get combined mask for multiple types
    pub fn get_combined_mask(&self, types: &[String]) -> u64 {
        let mask = self.type_mask.lock().expect("type_mask Mutex poisoned");
        mask.combine_masks(types)
    }

    /// Get event count
    pub fn event_count(&self) -> u64 {
        self.event_count.load(Ordering::Relaxed)
    }

    /// Get subscriber count
    pub fn subscriber_count(&self) -> u64 {
        self.subscriber_count.load(Ordering::Relaxed)
    }

    /// Get registered type count
    pub fn type_count(&self) -> usize {
        self.type_mask
            .lock()
            .expect("type_mask Mutex poisoned")
            .type_count()
    }

    pub fn try_recv(&self) -> Result<Event, broadcast::error::TryRecvError> {
        let mut receiver = self.sender.subscribe();
        receiver.try_recv()
    }

    pub fn spawn_consumer<F, Fut>(&self, event_types: Vec<String>, handler: F)
    where
        F: Fn(Event) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut receiver = self.sender.subscribe();
        let handler = Arc::new(handler);
        tokio::spawn(async move {
            loop {
                match receiver.recv().await {
                    Ok(event) => {
                        if event_types.is_empty() || event_types.contains(&event.event_type) {
                            handler(event).await;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!("EventBus consumer lagged by {} events", n);
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }

    /// Spawn a runtime-owned consumer that exits with the process supervisor.
    pub fn spawn_consumer_with_shutdown<F, Fut>(
        &self,
        event_types: Vec<String>,
        handler: F,
        shutdown: CancellationToken,
    ) where
        F: Fn(Event) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut receiver = self.sender.subscribe();
        let handler = Arc::new(handler);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    result = receiver.recv() => match result {
                        Ok(event) => {
                            if event_types.is_empty() || event_types.contains(&event.event_type) {
                                handler(event).await;
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            tracing::warn!("EventBus consumer lagged by {} events", n);
                        }
                        Err(broadcast::error::RecvError::Closed) => return,
                    },
                }
            }
        });
    }
}

/// Event filter for subscription
#[derive(Debug, Clone, Default)]
pub struct EventFilter {
    /// Filter by task IRI
    pub task_iri: Option<String>,

    /// Filter by event types
    pub event_types: Vec<String>,

    /// Filter by source agent
    pub source_agent: Option<String>,

    /// Type mask for O(1) routing
    pub type_mask: u64,
}

impl EventFilter {
    /// Check if an event matches the filter
    pub fn matches(&self, event: &Event) -> bool {
        if self.type_mask != 0 && (event.type_mask & self.type_mask) == 0 {
            return false;
        }

        if let Some(ref task_iri) = self.task_iri {
            if &event.task_iri != task_iri {
                return false;
            }
        }

        if !self.event_types.is_empty() && !self.event_types.contains(&event.event_type) {
            return false;
        }

        if let Some(ref source) = self.source_agent {
            if &event.source_agent_iri != source {
                return false;
            }
        }

        true
    }

    /// Create filter with type mask for O(1) matching
    pub fn with_type_mask(mut self, mask: u64) -> Self {
        self.type_mask = mask;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_event_bus() {
        let bus = EventBus::new(100);
        let mut receiver = bus.subscribe();

        let event_id = bus
            .emit(
                "iri://task_1",
                "TEST_EVENT",
                "iri://agent_1",
                r#"{"test": true}"#,
            )
            .await;

        assert!(!event_id.is_empty());

        let event = receiver.recv().await.unwrap();
        assert_eq!(event.event_type, "TEST_EVENT");
    }

    #[test]
    fn test_type_mask() {
        let mut mask = TypeMask::new();

        let mask1 = mask.get_or_create_mask("PLAN_NODE");
        let mask2 = mask.get_or_create_mask("CODE_ARTIFACT");
        let mask3 = mask.get_or_create_mask("REVIEW_RESULT");

        assert_ne!(mask1, mask2);
        assert_ne!(mask2, mask3);

        let combined = mask.combine_masks(&["PLAN_NODE".to_string(), "CODE_ARTIFACT".to_string()]);
        assert_eq!(combined, mask1 | mask2);

        assert!((combined & mask1) != 0);
        assert!((combined & mask2) != 0);
        assert!((combined & mask3) == 0);
    }

    #[test]
    fn test_subscription_matching() {
        let mut type_mask = TypeMask::new();
        let plan_mask = type_mask.get_or_create_mask("PLAN_NODE");
        let code_mask = type_mask.get_or_create_mask("CODE_ARTIFACT");

        let subscription =
            Subscription::new("sub_1".to_string()).with_type_mask(plan_mask | code_mask);

        let plan_event = Event {
            event_id: "evt_1".to_string(),
            task_iri: "iri://task_1".to_string(),
            event_type: "PLAN_NODE".to_string(),
            source_agent_iri: "iri://agent_1".to_string(),
            payload: "{}".to_string(),
            payload_json_ld: "{}".to_string(),
            timestamp: Timestamp::now(),
            sequence: 1,
            type_mask: plan_mask,
            priority: EventPriority::Normal,
        };

        let review_event = Event {
            event_id: "evt_2".to_string(),
            task_iri: "iri://task_1".to_string(),
            event_type: "REVIEW_RESULT".to_string(),
            source_agent_iri: "iri://agent_1".to_string(),
            payload: "{}".to_string(),
            payload_json_ld: "{}".to_string(),
            timestamp: Timestamp::now(),
            sequence: 2,
            type_mask: type_mask.get_or_create_mask("REVIEW_RESULT"),
            priority: EventPriority::Normal,
        };

        assert!(subscription.matches(&plan_event));
        assert!(!subscription.matches(&review_event));
    }

    #[test]
    fn test_event_type_5w2h_variants() {
        assert_eq!(
            EventType::DeadlineApproaching.as_str(),
            "DEADLINE_APPROACHING"
        );
        assert_eq!(EventType::BudgetExceeded.as_str(), "BUDGET_EXCEEDED");
        assert_eq!(
            "DEADLINE_APPROACHING".parse::<EventType>(),
            Ok(EventType::DeadlineApproaching)
        );
        assert_eq!(
            "BUDGET_EXCEEDED".parse::<EventType>(),
            Ok(EventType::BudgetExceeded)
        );
    }

    #[tokio::test]
    async fn stopped_task_drops_later_events_but_keeps_cancel() {
        let bus = EventBus::new(16);
        let token = CancellationToken::new();
        bus.register_run("iri://task_stop", token.clone());
        let mut receiver = bus.subscribe();
        bus.request_stop("iri://task_stop");
        assert!(token.is_cancelled());
        assert!(bus.is_stopped("iri://task_stop"));
        let dropped = bus
            .emit("iri://task_stop", "NODE_CREATED", "SA", "{}")
            .await;
        assert!(dropped.is_empty(), "execution events must not fan out");
        let payload =
            r#"{"task_id":"iri://task_stop","reason":"stop","ts":"2026-01-01T00:00:00Z"}"#;
        let kept = bus
            .emit(
                "iri://task_stop",
                TASK_CANCELLED_EVENT,
                TASK_CANCEL_SOURCE,
                payload,
            )
            .await;
        assert!(!kept.is_empty());
        let event = receiver.recv().await.unwrap();
        assert_eq!(event.event_type, TASK_CANCELLED_EVENT);
        assert_eq!(
            bus.cancel_payload("iri://task_stop").as_deref(),
            Some(payload)
        );
    }
}
