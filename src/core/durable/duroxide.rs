//! Embedded duroxide tenant runtime (docs/30, issue #555).
//!
//! One SQLite file per tenant. The path is minted from verified claims.
//! Opening without claims fails closed and creates no file. Process startup
//! does not construct this runtime and does not resume invocations.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use duroxide::providers::sqlite::SqliteProvider;
use duroxide::runtime::registry::ActivityRegistry;
use duroxide::{
    Client, EventKind, OrchestrationContext, OrchestrationRegistry, OrchestrationStatus,
};
use jiff::Timestamp;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex as AsyncMutex;

use super::activity::{
    commit_checkpoint_envelope, execute_llm_call, execute_pdca_step, planned_activities,
    usage_from_llm_outputs, CheckpointActivityInput, DurableLlmGateway, DurablePdcaProgram,
    LlmCallActivityInput, LlmCallActivityOutput, LlmResultLedger, PdcaStepActivityInput,
    COMMIT_CHECKPOINT_ACTIVITY, LLM_CALL_ACTIVITY, PDCA_STEP_ACTIVITY, PHASE_SUCCEEDED,
};
use super::audit::DurableAuditLog;
use super::checkpoint_envelope::{checkpoint_step_from_input, CheckpointEnvelopeLog};
use super::lock::{process_epoch, TenantRuntimeLock};
use super::path::{tenant_durable_db, tenant_durable_dir, tenant_durable_lock};
use super::side_effect::{
    execute_tool_call, DurableToolRuntime, SideEffectLedger, ToolCallActivityInput,
    ToolCallDecision, ToolCallFault, PHASE_NEEDS_ATTENTION, TOOL_CALL_ACTIVITY,
};
use super::{
    claims_snapshot_digest, resume_history_digest, validate_durable_signal, validate_durable_start,
    ApprovalOutcome, AttentionReason, ContentDigest, DurableCapabilities, DurableError,
    DurableExecutor, DurableFailureReason, DurableHandle, DurablePhase, DurableSignal,
    DurableStart, DurableStatus, EngineIdentity, InvocationId, PurgeReport, RecordedApproval,
    ResumeReport, INVOCATION_WORKFLOW_NAME,
};
use crate::isolation::IsolationClaims;
use crate::memory::l0_store::TenantL0Registry;

/// Engine name recorded on instances started by [`DuroxideDurableExecutor`].
pub const DUROXIDE_ENGINE_NAME: &str = "duroxide";
/// Exact crate version pinned for this runtime.
pub const DUROXIDE_PINNED_VERSION: &str = "0.1.32";
/// Version recorded on instances. Matches [`DUROXIDE_PINNED_VERSION`].
pub const DUROXIDE_ENGINE_VERSION: &str = DUROXIDE_PINNED_VERSION;

/// Default bound on lazily created tenant runtimes (`durable.max_tenant_runtimes`).
pub const DEFAULT_MAX_TENANT_RUNTIMES: usize = 32;

const SIGNAL_WAIT: Duration = Duration::from_secs(5);
const CANCEL_QUEUE: &str = "cancel";
const APPROVAL_QUEUE: &str = "approval";
const PHASE_CANCELLED: &str = "cancelled";
const PHASE_DEADLINE: &str = "deadline_exceeded";
const PHASE_ACTIVITY_FAILED: &str = "activity_failed";

/// Open a tenant runtime only when claims are present.
///
/// `None` is fail-closed: the function returns [`DurableError::MissingClaims`]
/// and does not create a directory, lock file, or SQLite file.
pub async fn open_tenant_runtime(
    registry: &TenantDurableRegistry,
    claims: Option<&IsolationClaims>,
) -> Result<Arc<DuroxideDurableExecutor>, DurableError> {
    let Some(claims) = claims else {
        return Err(DurableError::MissingClaims);
    };
    registry.get_or_open(claims).await
}

/// Process-local registry of embedded tenant runtimes.
///
/// Paths are minted from claims. The registry never accepts a caller-supplied
/// tenant path. Exhausting [`Self::runtime_limit`] fails closed.
pub struct TenantDurableRegistry {
    root: PathBuf,
    max_runtimes: usize,
    runtimes: Mutex<HashMap<PathBuf, Arc<DuroxideDurableExecutor>>>,
    open_lock: AsyncMutex<()>,
    l0_registry: Option<Arc<TenantL0Registry>>,
}

impl TenantDurableRegistry {
    /// Registry rooted at `durable_root` with the docs/30 default bound.
    pub fn new(durable_root: impl Into<PathBuf>) -> Self {
        Self::with_runtime_limit(durable_root, DEFAULT_MAX_TENANT_RUNTIMES)
    }

    /// Registry with an explicit runtime bound. A zero bound is raised to 1.
    pub fn with_runtime_limit(durable_root: impl Into<PathBuf>, max_runtimes: usize) -> Self {
        Self {
            root: durable_root.into(),
            max_runtimes: max_runtimes.max(1),
            runtimes: Mutex::new(HashMap::new()),
            open_lock: AsyncMutex::new(()),
            l0_registry: None,
        }
    }

    /// Attach the claims-scoped L0 registry used by the side-effect ledger.
    pub fn with_l0_registry(mut self, l0_registry: Arc<TenantL0Registry>) -> Self {
        self.l0_registry = Some(l0_registry);
        self
    }

    /// Configured durable root. Tenant directories are children of this path.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Largest number of tenant runtimes this registry will open.
    pub fn runtime_limit(&self) -> usize {
        self.max_runtimes
    }

    /// Shared runtime for the tenant in `claims`, opened on first use.
    pub async fn get_or_open(
        &self,
        claims: &IsolationClaims,
    ) -> Result<Arc<DuroxideDurableExecutor>, DurableError> {
        let dir = tenant_durable_dir(&self.root, claims)?;
        let _gate = self.open_lock.lock().await;
        {
            let runtimes = self.runtimes.lock();
            if let Some(existing) = runtimes.get(&dir) {
                existing.ensure_claims_match(claims)?;
                return Ok(Arc::clone(existing));
            }
            if runtimes.len() >= self.max_runtimes {
                return Err(DurableError::RuntimeLimitReached);
            }
        }
        let executor = Arc::new(DuroxideDurableExecutor::bind(&self.root, claims)?);
        if let Some(l0_registry) = &self.l0_registry {
            executor.set_l0_registry(Arc::clone(l0_registry));
        }
        executor.ensure_open().await?;
        self.runtimes.lock().insert(dir, Arc::clone(&executor));
        Ok(executor)
    }

    /// Shut down every open tenant runtime and release its file lock.
    pub async fn close_all(&self) {
        let runtimes: Vec<Arc<DuroxideDurableExecutor>> = {
            let mut map = self.runtimes.lock();
            map.drain().map(|(_, runtime)| runtime).collect()
        };
        for runtime in runtimes {
            runtime.close().await;
        }
    }
}

/// Single-tenant embedded duroxide engine.
///
/// Construction mints paths from claims and does not open SQLite. The first
/// operation takes the tenant file lock and creates `durable.db`.
pub struct DuroxideDurableExecutor {
    root: PathBuf,
    tenant_id: String,
    db_path: PathBuf,
    lock_path: PathBuf,
    inner: AsyncMutex<Option<RuntimeInner>>,
    leases: Mutex<HashSet<InvocationId>>,
    gateway: Arc<Mutex<Option<Arc<dyn DurableLlmGateway>>>>,
    tools: Arc<Mutex<Option<Arc<dyn DurableToolRuntime>>>>,
    side_effects: Arc<Mutex<Option<SideEffectLedger>>>,
    envelopes: Arc<Mutex<Option<CheckpointEnvelopeLog>>>,
    audit: Arc<Mutex<Option<DurableAuditLog>>>,
    l0_registry: Mutex<Option<Arc<TenantL0Registry>>>,
    claims: IsolationClaims,
    tool_fault: Arc<Mutex<Option<ToolCallFault>>>,
    #[cfg(test)]
    pause: Mutex<Option<Arc<ResumePause>>>,
}

/// Test hook. Resume notifies `entered` after taking instance leases and
/// waits on `release` before finishing the turn.
#[cfg(test)]
#[derive(Debug)]
pub struct ResumePause {
    pub entered: tokio::sync::Notify,
    pub release: tokio::sync::Notify,
}

struct RuntimeInner {
    _lock: TenantRuntimeLock,
    client: Client,
    runtime: Arc<duroxide::runtime::Runtime>,
    epoch: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct InvocationInput {
    claims_snapshot_digest: String,
    definition_digest: String,
    policy_digest: String,
    deadline: Option<Timestamp>,
    input_ref: Option<String>,
    workflow_name: String,
    workflow_compatibility_version: u32,
    engine_name: String,
    engine_version: String,
    run_id: String,
    #[serde(default)]
    program: Option<DurablePdcaProgram>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ApprovalPayload {
    staging_id: String,
    outcome: ApprovalOutcome,
}

impl DuroxideDurableExecutor {
    /// Bind an executor to the claims-derived tenant path. No file is created.
    pub fn bind(root: impl Into<PathBuf>, claims: &IsolationClaims) -> Result<Self, DurableError> {
        let root = root.into();
        let db_path = tenant_durable_db(&root, claims)?;
        let lock_path = tenant_durable_lock(&root, claims)?;
        Ok(Self {
            root,
            tenant_id: claims.tenant_id().to_string(),
            db_path,
            lock_path,
            inner: AsyncMutex::new(None),
            leases: Mutex::new(HashSet::new()),
            gateway: Arc::new(Mutex::new(None)),
            tools: Arc::new(Mutex::new(None)),
            side_effects: Arc::new(Mutex::new(None)),
            envelopes: Arc::new(Mutex::new(None)),
            audit: Arc::new(Mutex::new(None)),
            l0_registry: Mutex::new(None),
            claims: claims.clone(),
            tool_fault: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            pause: Mutex::new(None),
        })
    }

    /// Install the gateway used by `llm_call` activities.
    pub fn set_llm_gateway(&self, gateway: Arc<dyn DurableLlmGateway>) {
        *self.gateway.lock() = Some(gateway);
    }

    /// Install the runtime used by `tool_call` activities.
    pub fn set_tool_runtime(&self, runtime: Arc<dyn DurableToolRuntime>) {
        *self.tools.lock() = Some(runtime);
    }

    /// Attach the claims-scoped L0 registry. The ledger opens on first use.
    pub fn set_l0_registry(&self, registry: Arc<TenantL0Registry>) {
        *self.l0_registry.lock() = Some(registry);
    }

    /// Envelope log for this tenant, opened with the runtime.
    pub fn checkpoint_envelopes(&self) -> Option<CheckpointEnvelopeLog> {
        self.envelopes.lock().clone()
    }

    /// Audit log for this tenant, opened with the runtime.
    pub fn audit_log(&self) -> Option<DurableAuditLog> {
        self.audit.lock().clone()
    }

    /// Stop the next tool call after intent or after execution.
    #[cfg(test)]
    pub fn interrupt_tool(&self, fault: ToolCallFault) {
        *self.tool_fault.lock() = Some(fault);
    }

    /// Start an invocation that runs `program` as PDCA and LLM activities.
    pub async fn start_pdca(
        &self,
        request: DurableStart,
        program: DurablePdcaProgram,
    ) -> Result<DurableHandle, DurableError> {
        super::activity::validate_program(&program)?;
        self.start_with_program(request, Some(program)).await
    }

    async fn start_with_program(
        &self,
        request: DurableStart,
        program: Option<DurablePdcaProgram>,
    ) -> Result<DurableHandle, DurableError> {
        validate_durable_start(&request)?;
        let client = self.client().await?;
        match client
            .get_orchestration_status(request.invocation_id.as_str())
            .await
        {
            Ok(OrchestrationStatus::NotFound) => {}
            Ok(_) => {
                return Err(DurableError::AlreadyExists {
                    id: request.invocation_id,
                });
            }
            Err(_) => {
                return Err(DurableError::Engine {
                    message: "failed to read durable instance status",
                });
            }
        }
        let run_id = uuid::Uuid::new_v4().hyphenated().to_string();
        let has_program = program.is_some();
        let input = InvocationInput {
            claims_snapshot_digest: request.claims_snapshot_digest.as_str().to_string(),
            definition_digest: request.definition_digest.as_str().to_string(),
            policy_digest: request.policy_digest.as_str().to_string(),
            deadline: request.deadline,
            input_ref: request.input_ref.clone(),
            workflow_name: request.workflow_name.clone(),
            workflow_compatibility_version: request.workflow_compatibility_version,
            engine_name: DUROXIDE_ENGINE_NAME.to_string(),
            engine_version: DUROXIDE_ENGINE_VERSION.to_string(),
            run_id: run_id.clone(),
            program,
        };
        let payload = serde_json::to_string(&input).map_err(|_| DurableError::Engine {
            message: "failed to serialize durable start",
        })?;
        client
            .start_orchestration_versioned(
                request.invocation_id.as_str(),
                INVOCATION_WORKFLOW_NAME,
                "1.0.0",
                payload,
            )
            .await
            .map_err(|_| DurableError::Engine {
                message: "failed to start durable instance",
            })?;
        let status = self.wait_until_visible(&request.invocation_id).await?;
        if has_program
            || request
                .deadline
                .is_some_and(|deadline| deadline <= Timestamp::now())
        {
            self.wait_until(&request.invocation_id, |status| {
                status.phase.is_terminal()
                    || matches!(status.phase, DurablePhase::NeedsAttention { .. })
            })
            .await?;
        } else {
            let _ = status;
        }
        Ok(DurableHandle {
            invocation_id: request.invocation_id,
            run_id,
            engine: Self::engine_identity(),
        })
    }

    /// Hold the next resume after leases are taken.
    #[cfg(test)]
    pub fn pause_next_resume(&self) -> Arc<ResumePause> {
        let pause = Arc::new(ResumePause {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        *self.pause.lock() = Some(Arc::clone(&pause));
        pause
    }

    /// SQLite path this executor will open. Minted from claims at bind time.
    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// Process epoch recorded when the tenant lock is held.
    pub async fn held_epoch(&self) -> Option<String> {
        self.inner
            .lock()
            .await
            .as_ref()
            .map(|inner| inner.epoch.clone())
    }

    fn engine_identity() -> EngineIdentity {
        EngineIdentity {
            name: DUROXIDE_ENGINE_NAME.to_string(),
            version: DUROXIDE_ENGINE_VERSION.to_string(),
        }
    }

    fn ensure_claims_match(&self, claims: &IsolationClaims) -> Result<(), DurableError> {
        if claims.tenant_id() != self.tenant_id {
            return Err(DurableError::ClaimsMismatch);
        }
        let expected = tenant_durable_db(&self.root, claims)?;
        if expected != self.db_path {
            return Err(DurableError::ClaimsMismatch);
        }
        Ok(())
    }

    /// Stop the embedded runtime and release the tenant file lock.
    pub async fn close(&self) {
        let runtime = self.inner.lock().await.take();
        if let Some(runtime) = runtime {
            runtime.runtime.shutdown(Some(100)).await;
        }
    }

    async fn ensure_open(&self) -> Result<(), DurableError> {
        let mut inner = self.inner.lock().await;
        if inner.is_some() {
            return Ok(());
        }
        let lock = TenantRuntimeLock::acquire(&self.lock_path)?;
        let epoch = lock.epoch().to_string();
        debug_assert_eq!(epoch, process_epoch());
        let url = sqlite_url(&self.db_path)?;
        let store = SqliteProvider::new(&url, None)
            .await
            .map_err(|_| DurableError::Engine {
                message: "failed to open tenant durable sqlite",
            })?;
        let store = Arc::new(store);
        let tenant_dir = self.db_path.parent().ok_or(DurableError::Engine {
            message: "tenant durable sqlite path has no parent",
        })?;
        let ledger = LlmResultLedger::open_in_tenant_dir(tenant_dir)?;
        if let Some(l0_registry) = self.l0_registry.lock().clone() {
            let side_effects = SideEffectLedger::open_for_claims(&l0_registry, Some(&self.claims))?;
            *self.side_effects.lock() = Some(side_effects);
            *self.envelopes.lock() = Some(CheckpointEnvelopeLog::open_for_claims(
                &l0_registry,
                Some(&self.claims),
            )?);
            *self.audit.lock() = Some(DurableAuditLog::open_for_claims(
                &l0_registry,
                Some(&self.claims),
            )?);
        } else {
            *self.envelopes.lock() = Some(CheckpointEnvelopeLog::open_in_tenant_dir(tenant_dir)?);
            *self.audit.lock() = Some(DurableAuditLog::open_in_tenant_dir(tenant_dir)?);
        }
        let activities = activity_registry(
            Arc::clone(&self.gateway),
            ledger,
            Arc::clone(&self.tools),
            Arc::clone(&self.side_effects),
            Arc::clone(&self.envelopes),
            self.claims.clone(),
            Arc::clone(&self.tool_fault),
        );
        let orchestrations = OrchestrationRegistry::builder()
            .register(INVOCATION_WORKFLOW_NAME, invocation_orchestration)
            .build();
        let runtime =
            duroxide::runtime::Runtime::start_with_store(store.clone(), activities, orchestrations)
                .await;
        let client = Client::new(store);
        *inner = Some(RuntimeInner {
            _lock: lock,
            client,
            runtime,
            epoch,
        });
        Ok(())
    }

    async fn client(&self) -> Result<Client, DurableError> {
        self.ensure_open().await?;
        let inner = self.inner.lock().await;
        inner
            .as_ref()
            .map(|runtime| runtime.client.clone())
            .ok_or(DurableError::Engine {
                message: "tenant durable runtime is not open",
            })
    }

    fn lease_conflict(&self, id: &InvocationId) -> Result<(), DurableError> {
        if self.leases.lock().contains(id) {
            return Err(DurableError::LeaseConflict { id: id.clone() });
        }
        Ok(())
    }

    async fn load_status(&self, id: &InvocationId) -> Result<DurableStatus, DurableError> {
        let client = self.client().await?;
        let lease_held = self.leases.lock().contains(id);
        project_status(&client, id, lease_held).await
    }

    async fn wait_until_visible(&self, id: &InvocationId) -> Result<DurableStatus, DurableError> {
        let deadline = tokio::time::Instant::now() + SIGNAL_WAIT;
        loop {
            match self.load_status(id).await {
                Ok(status) => return Ok(status),
                Err(DurableError::NotFound { .. }) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn wait_until<F>(
        &self,
        id: &InvocationId,
        mut done: F,
    ) -> Result<DurableStatus, DurableError>
    where
        F: FnMut(&DurableStatus) -> bool,
    {
        let deadline = tokio::time::Instant::now() + SIGNAL_WAIT;
        loop {
            let status = self.load_status(id).await?;
            if done(&status) {
                return Ok(status);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(DurableError::Engine {
                    message: "durable engine did not reach the expected state",
                });
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

impl Drop for DuroxideDurableExecutor {
    fn drop(&mut self) {
        let inner = self.inner.get_mut().take();
        if let Some(runtime) = inner {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    runtime.runtime.shutdown(Some(100)).await;
                });
            }
        }
    }
}

#[async_trait]
impl DurableExecutor for DuroxideDurableExecutor {
    fn capabilities(&self) -> DurableCapabilities {
        DurableCapabilities::single_node()
    }

    async fn start(&self, request: DurableStart) -> Result<DurableHandle, DurableError> {
        self.start_with_program(request, None).await
    }

    async fn signal(&self, id: &InvocationId, signal: DurableSignal) -> Result<(), DurableError> {
        validate_durable_signal(&signal)?;
        self.lease_conflict(id)?;
        let status = self.load_status(id).await?;
        match &signal {
            DurableSignal::Cancel if matches!(status.phase, DurablePhase::Cancelled) => {
                return Ok(());
            }
            DurableSignal::Cancel | DurableSignal::Approval { .. }
                if !matches!(status.phase, DurablePhase::Running) =>
            {
                return Err(DurableError::IllegalSignal { id: id.clone() });
            }
            DurableSignal::Approval { staging_id, .. }
                if status
                    .approvals
                    .iter()
                    .any(|approval| approval.staging_id == *staging_id) =>
            {
                return Err(DurableError::IllegalSignal { id: id.clone() });
            }
            _ => {}
        }
        let client = self.client().await?;
        match signal {
            DurableSignal::Cancel => {
                client
                    .enqueue_event(id.as_str(), CANCEL_QUEUE, "cancel")
                    .await
                    .map_err(|_| DurableError::Engine {
                        message: "failed to record durable cancel",
                    })?;
                self.wait_until(id, |status| matches!(status.phase, DurablePhase::Cancelled))
                    .await?;
            }
            DurableSignal::Approval {
                staging_id,
                outcome,
            } => {
                let before = status.approvals.len();
                let payload = serde_json::to_string(&ApprovalPayload {
                    staging_id,
                    outcome,
                })
                .map_err(|_| DurableError::Engine {
                    message: "failed to serialize durable approval",
                })?;
                client
                    .enqueue_event(id.as_str(), APPROVAL_QUEUE, payload)
                    .await
                    .map_err(|_| DurableError::Engine {
                        message: "failed to record durable approval",
                    })?;
                self.wait_until(id, |status| status.approvals.len() > before)
                    .await?;
            }
        }
        Ok(())
    }

    async fn query_status(&self, id: &InvocationId) -> Result<DurableStatus, DurableError> {
        self.load_status(id).await
    }

    async fn resume_all_for_tenant(
        &self,
        claims: &IsolationClaims,
    ) -> Result<ResumeReport, DurableError> {
        self.ensure_claims_match(claims)?;
        let digest = claims_snapshot_digest(claims);
        let client = self.client().await?;
        let ids = list_instance_ids(&client).await?;
        let mut scoped = Vec::new();
        for id in ids {
            let status = match project_status(&client, &id, false).await {
                Ok(status) => status,
                Err(DurableError::NotFound { .. }) => continue,
                Err(error) => return Err(error),
            };
            if status.claims_snapshot_digest != digest {
                continue;
            }
            if self.leases.lock().contains(&id) {
                return Err(DurableError::LeaseConflict { id });
            }
            scoped.push(status);
        }
        {
            let mut leases = self.leases.lock();
            for status in &scoped {
                leases.insert(status.invocation_id.clone());
            }
        }
        let _clear = ClearLeases {
            leases: &self.leases,
            ids: scoped
                .iter()
                .map(|status| status.invocation_id.clone())
                .collect(),
        };
        #[cfg(test)]
        {
            let pause = self.pause.lock().take();
            if let Some(pause) = pause {
                pause.entered.notify_one();
                pause.release.notified().await;
            }
        }
        // Give the embedded runtime a turn to fire due timers. Resume does not
        // start a second owner: leases stay held until this function returns.
        // A restart can reopen an instance whose deadline already passed; wait
        // until those timers resolve or the signal wait bound is reached.
        let settle_until = tokio::time::Instant::now() + SIGNAL_WAIT;
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let mut pending_due_timer = false;
            for before in &scoped {
                if before.phase.is_terminal() {
                    continue;
                }
                let Some(deadline) = before.deadline else {
                    continue;
                };
                if deadline > Timestamp::now() {
                    continue;
                }
                let after = project_status(&client, &before.invocation_id, false).await?;
                if matches!(after.phase, DurablePhase::Running) {
                    pending_due_timer = true;
                    break;
                }
            }
            if !pending_due_timer || tokio::time::Instant::now() >= settle_until {
                break;
            }
        }
        if let Some(envelopes) = self.envelopes.lock().clone() {
            for before in &scoped {
                if let Err(error) =
                    super::resume::require_history_envelope_agreement(before, &envelopes, claims)
                {
                    if let Some(audit) = self.audit.lock().clone() {
                        let _ = audit
                            .append(before.invocation_id.as_str(), "history_envelope_mismatch");
                    }
                    return Err(error);
                }
                if matches!(
                    before.phase,
                    DurablePhase::NeedsAttention {
                        reason: AttentionReason::NondeterministicReplay
                    }
                ) {
                    if let Some(audit) = self.audit.lock().clone() {
                        let _ =
                            audit.append(before.invocation_id.as_str(), "nondeterministic_replay");
                    }
                    return Err(DurableError::NondeterministicReplay {
                        id: before.invocation_id.clone(),
                    });
                }
            }
        }
        let mut replayed = Vec::new();
        let mut already_terminal = Vec::new();
        let mut timer_resolved = Vec::new();
        let mut pairs = Vec::new();
        for before in scoped {
            let after = project_status(&client, &before.invocation_id, false).await?;
            if !before.phase.is_terminal() && after.phase.is_terminal() {
                timer_resolved.push(before.invocation_id.clone());
            }
            if before.phase.is_terminal() {
                already_terminal.push(before.invocation_id.clone());
            }
            pairs.push((before.invocation_id.clone(), after.history_digest.clone()));
            replayed.push(before.invocation_id);
        }
        replayed.sort();
        already_terminal.sort();
        timer_resolved.sort();
        Ok(ResumeReport {
            replayed,
            already_terminal,
            timer_resolved,
            history_digest: resume_history_digest(&pairs),
        })
    }

    async fn purge(
        &self,
        claims: &IsolationClaims,
        before: Timestamp,
    ) -> Result<PurgeReport, DurableError> {
        self.ensure_claims_match(claims)?;
        let digest = claims_snapshot_digest(claims);
        let client = self.client().await?;
        let ids = list_instance_ids(&client).await?;
        let mut purged = Vec::new();
        let mut retained_non_terminal = 0;
        let mut retained_terminal = 0;
        let mut retained_other_scope = 0;
        for id in ids {
            let status = match project_status(&client, &id, false).await {
                Ok(status) => status,
                Err(DurableError::NotFound { .. }) => continue,
                Err(error) => return Err(error),
            };
            if status.claims_snapshot_digest != digest {
                retained_other_scope += 1;
                continue;
            }
            if !status.phase.is_terminal() {
                retained_non_terminal += 1;
                continue;
            }
            let completed_at = completion_time(&client, &id).await?;
            if completed_at.is_some_and(|completed_at| completed_at < before) {
                client
                    .delete_instance(id.as_str(), true)
                    .await
                    .map_err(|_| DurableError::Engine {
                        message: "failed to purge durable instance",
                    })?;
                purged.push(id);
            } else {
                retained_terminal += 1;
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

struct ClearLeases<'a> {
    leases: &'a Mutex<HashSet<InvocationId>>,
    ids: Vec<InvocationId>,
}

impl Drop for ClearLeases<'_> {
    fn drop(&mut self) {
        let mut leases = self.leases.lock();
        for id in &self.ids {
            leases.remove(id);
        }
    }
}

async fn invocation_orchestration(
    ctx: OrchestrationContext,
    input: String,
) -> Result<String, String> {
    let start: InvocationInput =
        serde_json::from_str(&input).map_err(|error| format!("invalid durable start: {error}"))?;
    if let Some(program) = start.program.clone() {
        return run_pdca_program(&ctx, &start, &program).await;
    }
    loop {
        if let Some(deadline) = start.deadline {
            let now = ctx.utc_now().await?;
            if system_time_reached(now, deadline) {
                return Ok(PHASE_DEADLINE.to_string());
            }
            let delay = delay_until(now, deadline);
            let cancel = ctx.dequeue_event(CANCEL_QUEUE);
            let approval = ctx.dequeue_event(APPROVAL_QUEUE);
            let timer = ctx.schedule_timer(delay);
            match ctx.select3(cancel, approval, timer).await {
                duroxide::Either3::First(_) => return Ok(PHASE_CANCELLED.to_string()),
                duroxide::Either3::Second(payload) => {
                    record_approval(&ctx, &payload)?;
                }
                duroxide::Either3::Third(()) => return Ok(PHASE_DEADLINE.to_string()),
            }
        } else {
            let cancel = ctx.dequeue_event(CANCEL_QUEUE);
            let approval = ctx.dequeue_event(APPROVAL_QUEUE);
            match ctx.select2(cancel, approval).await {
                duroxide::Either2::First(_) => return Ok(PHASE_CANCELLED.to_string()),
                duroxide::Either2::Second(payload) => {
                    record_approval(&ctx, &payload)?;
                }
            }
        }
    }
}

async fn run_pdca_program(
    ctx: &OrchestrationContext,
    start: &InvocationInput,
    program: &DurablePdcaProgram,
) -> Result<String, String> {
    let invocation_id = InvocationId::new(ctx.instance_id())
        .map_err(|error| format!("invalid invocation id: {error}"))?;
    let definition = ContentDigest::parse(&start.definition_digest)
        .map_err(|error| format!("invalid definition digest: {error}"))?;
    let policy = ContentDigest::parse(&start.policy_digest)
        .map_err(|error| format!("invalid policy digest: {error}"))?;
    let planned = planned_activities(&invocation_id, program, &definition, &policy)
        .map_err(|error| error.to_string())?;
    for activity in planned {
        let payload = activity.payload().map_err(|error| error.to_string())?;
        let output = ctx.schedule_activity(activity.name(), payload).await?;
        if activity.name() == TOOL_CALL_ACTIVITY && tool_needs_human_review(&output) {
            return Ok(PHASE_NEEDS_ATTENTION.to_string());
        }
    }
    Ok(PHASE_SUCCEEDED.to_string())
}

fn tool_needs_human_review(output: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(output)
        .ok()
        .and_then(|value| {
            value
                .get("needs_human_review")
                .and_then(|flag| flag.as_bool())
        })
        == Some(true)
}

fn activity_registry(
    gateway: Arc<Mutex<Option<Arc<dyn DurableLlmGateway>>>>,
    ledger: LlmResultLedger,
    tools: Arc<Mutex<Option<Arc<dyn DurableToolRuntime>>>>,
    side_effects: Arc<Mutex<Option<SideEffectLedger>>>,
    envelopes: Arc<Mutex<Option<CheckpointEnvelopeLog>>>,
    claims: IsolationClaims,
    tool_fault: Arc<Mutex<Option<ToolCallFault>>>,
) -> ActivityRegistry {
    let llm_ledger = ledger.clone();
    ActivityRegistry::builder()
        .register(PDCA_STEP_ACTIVITY, |_ctx, input: String| async move {
            let parsed: PdcaStepActivityInput = serde_json::from_str(&input)
                .map_err(|error| format!("invalid pdca_step input: {error}"))?;
            Ok(execute_pdca_step(&parsed))
        })
        .register(COMMIT_CHECKPOINT_ACTIVITY, move |_ctx, input: String| {
            let envelopes = Arc::clone(&envelopes);
            let claims = claims.clone();
            async move {
                let parsed: CheckpointActivityInput = serde_json::from_str(&input)
                    .map_err(|error| format!("invalid commit_checkpoint input: {error}"))?;
                let log = envelopes.lock().clone().ok_or_else(|| {
                    "commit_checkpoint requires a claims-scoped envelope log".to_string()
                })?;
                commit_checkpoint_envelope(&parsed, &log, &claims)
                    .map_err(|error| error.to_string())
            }
        })
        .register(LLM_CALL_ACTIVITY, move |_ctx, input: String| {
            let ledger = llm_ledger.clone();
            let gateway = Arc::clone(&gateway);
            async move {
                let parsed: LlmCallActivityInput = serde_json::from_str(&input)
                    .map_err(|error| format!("invalid llm_call input: {error}"))?;
                let installed = gateway.lock().clone();
                let output = execute_llm_call(&ledger, installed.as_deref(), &parsed)
                    .await
                    .map_err(|error| error.to_string())?;
                serde_json::to_string(&output)
                    .map_err(|error| format!("failed to serialize llm_call output: {error}"))
            }
        })
        .register(TOOL_CALL_ACTIVITY, move |_ctx, input: String| {
            let tools = Arc::clone(&tools);
            let side_effects = Arc::clone(&side_effects);
            let tool_fault = Arc::clone(&tool_fault);
            async move {
                let parsed: ToolCallActivityInput = serde_json::from_str(&input)
                    .map_err(|error| format!("invalid tool_call input: {error}"))?;
                let ledger = side_effects.lock().clone().ok_or_else(|| {
                    "tool_call requires a claims-scoped side-effect ledger".to_string()
                })?;
                let runtime = tools.lock().clone();
                let fault = tool_fault.lock().take();
                match execute_tool_call(&ledger, runtime.as_deref(), &parsed, fault)
                    .await
                    .map_err(|error| error.to_string())?
                {
                    ToolCallDecision::Interrupted => {
                        Err("tool_call interrupted before completion".to_string())
                    }
                    ToolCallDecision::NeedsHumanReview => {
                        Ok(serde_json::json!({ "needs_human_review": true }).to_string())
                    }
                    ToolCallDecision::Completed(output) => serde_json::to_string(&output)
                        .map_err(|error| format!("failed to serialize tool_call output: {error}")),
                }
            }
        })
        .build()
}

fn record_approval(ctx: &OrchestrationContext, payload: &str) -> Result<(), String> {
    let approval: ApprovalPayload =
        serde_json::from_str(payload).map_err(|error| format!("invalid approval: {error}"))?;
    ctx.set_custom_status(format!(
        "approval:{}:{}",
        approval.staging_id,
        match approval.outcome {
            ApprovalOutcome::Approved => "approved",
            ApprovalOutcome::Rejected => "rejected",
        }
    ));
    Ok(())
}

fn sqlite_url(path: &Path) -> Result<String, DurableError> {
    let path = path.to_str().ok_or(DurableError::Engine {
        message: "tenant durable sqlite path is not utf-8",
    })?;
    Ok(format!("sqlite:{path}?mode=rwc"))
}

fn system_time_reached(now: SystemTime, deadline: Timestamp) -> bool {
    timestamp_from_system(now).is_some_and(|now| now >= deadline)
}

fn delay_until(now: SystemTime, deadline: Timestamp) -> Duration {
    let Ok(now_ts) = Timestamp::try_from(now) else {
        return Duration::from_millis(0);
    };
    let duration = deadline.duration_since(now_ts);
    if duration.is_negative() {
        Duration::from_millis(0)
    } else {
        Duration::try_from(duration).unwrap_or(Duration::from_secs(0))
    }
}

fn timestamp_from_system(now: SystemTime) -> Option<Timestamp> {
    Timestamp::try_from(now).ok()
}

fn timestamp_from_millis(ms: u64) -> Option<Timestamp> {
    Timestamp::from_millisecond(i64::try_from(ms).ok()?).ok()
}

async fn list_instance_ids(client: &Client) -> Result<Vec<InvocationId>, DurableError> {
    let ids = client
        .list_all_instances()
        .await
        .map_err(|_| DurableError::Engine {
            message: "failed to list durable instances",
        })?;
    let mut parsed = Vec::new();
    for id in ids {
        if let Ok(id) = InvocationId::new(id) {
            parsed.push(id);
        }
    }
    parsed.sort();
    Ok(parsed)
}

async fn completion_time(
    client: &Client,
    id: &InvocationId,
) -> Result<Option<Timestamp>, DurableError> {
    let info = client
        .get_execution_info(id.as_str(), duroxide::INITIAL_EXECUTION_ID)
        .await
        .map_err(|_| DurableError::Engine {
            message: "failed to read durable completion time",
        })?;
    Ok(info.completed_at.and_then(timestamp_from_millis))
}

async fn project_status(
    client: &Client,
    id: &InvocationId,
    lease_held: bool,
) -> Result<DurableStatus, DurableError> {
    let engine_status = client
        .get_orchestration_status(id.as_str())
        .await
        .map_err(|_| DurableError::Engine {
            message: "failed to read durable instance status",
        })?;
    if matches!(engine_status, OrchestrationStatus::NotFound) {
        return Err(DurableError::NotFound { id: id.clone() });
    }
    let history = client
        .read_execution_history(id.as_str(), duroxide::INITIAL_EXECUTION_ID)
        .await
        .map_err(|_| DurableError::Engine {
            message: "failed to read durable history",
        })?;
    if history.is_empty() {
        return Err(DurableError::NotFound { id: id.clone() });
    }
    let input = started_input(&history).ok_or(DurableError::Engine {
        message: "durable history is missing the start record",
    })?;
    let approvals = approvals_from_history(&history);
    let phase = phase_from_engine(&engine_status, &history);
    let history_digest = history_digest(&history);
    let llm_outputs = llm_outputs_from_history(&history);
    Ok(DurableStatus {
        invocation_id: id.clone(),
        run_id: input.run_id,
        phase,
        claims_snapshot_digest: ContentDigest::parse(&input.claims_snapshot_digest)?,
        definition_digest: ContentDigest::parse(&input.definition_digest)?,
        policy_digest: ContentDigest::parse(&input.policy_digest)?,
        workflow_name: input.workflow_name,
        workflow_compatibility_version: input.workflow_compatibility_version,
        engine: EngineIdentity {
            name: input.engine_name,
            version: input.engine_version,
        },
        deadline: input.deadline,
        approvals,
        history_digest,
        activity_count: activity_count_from_history(&history),
        lease_held,
        input_ref_digest: input
            .input_ref
            .as_ref()
            .map(|value| ContentDigest::sha256(value.as_bytes())),
        usage: usage_from_llm_outputs(&llm_outputs),
        completed_checkpoint_steps: checkpoint_steps_from_history(&history),
    })
}

fn checkpoint_steps_from_history(
    history: &[duroxide::Event],
) -> Vec<crate::core::sa::PdcaStepKind> {
    history
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::ActivityCompleted { .. }
                if scheduled_activity_name(history, event.source_event_id)
                    == Some(COMMIT_CHECKPOINT_ACTIVITY) =>
            {
                scheduled_activity_input(history, event.source_event_id)
                    .and_then(checkpoint_step_from_input)
            }
            _ => None,
        })
        .collect()
}

fn scheduled_activity_input(
    history: &[duroxide::Event],
    source_event_id: Option<u64>,
) -> Option<&str> {
    let source = source_event_id?;
    history.iter().find_map(|event| match &event.kind {
        EventKind::ActivityScheduled { input, .. } if event.event_id == source => {
            Some(input.as_str())
        }
        _ => None,
    })
}

fn scheduled_activity_name(
    history: &[duroxide::Event],
    source_event_id: Option<u64>,
) -> Option<&str> {
    let source = source_event_id?;
    history.iter().find_map(|event| match &event.kind {
        EventKind::ActivityScheduled { name, .. } if event.event_id == source => {
            Some(name.as_str())
        }
        _ => None,
    })
}

fn is_wao_activity(name: &str) -> bool {
    matches!(
        name,
        PDCA_STEP_ACTIVITY | LLM_CALL_ACTIVITY | TOOL_CALL_ACTIVITY | COMMIT_CHECKPOINT_ACTIVITY
    )
}

fn activity_count_from_history(history: &[duroxide::Event]) -> u64 {
    history
        .iter()
        .filter(|event| {
            matches!(event.kind, EventKind::ActivityCompleted { .. })
                && scheduled_activity_name(history, event.source_event_id)
                    .is_some_and(is_wao_activity)
        })
        .count() as u64
}

fn llm_outputs_from_history(history: &[duroxide::Event]) -> Vec<LlmCallActivityOutput> {
    history
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::ActivityCompleted { result }
                if scheduled_activity_name(history, event.source_event_id)
                    == Some(LLM_CALL_ACTIVITY) =>
            {
                serde_json::from_str::<LlmCallActivityOutput>(result).ok()
            }
            _ => None,
        })
        .collect()
}

fn started_input(history: &[duroxide::Event]) -> Option<InvocationInput> {
    history.iter().find_map(|event| match &event.kind {
        EventKind::OrchestrationStarted { input, .. } => serde_json::from_str(input).ok(),
        _ => None,
    })
}

fn approvals_from_history(history: &[duroxide::Event]) -> Vec<RecordedApproval> {
    let mut approvals = Vec::new();
    for event in history {
        if let EventKind::QueueEventDelivered { name, data } = &event.kind {
            if name == APPROVAL_QUEUE {
                if let Ok(payload) = serde_json::from_str::<ApprovalPayload>(data) {
                    approvals.push(RecordedApproval {
                        staging_id: payload.staging_id,
                        outcome: payload.outcome,
                    });
                }
            }
        }
    }
    approvals
}

fn phase_from_engine(status: &OrchestrationStatus, history: &[duroxide::Event]) -> DurablePhase {
    match status {
        OrchestrationStatus::Completed { output, .. } if output == PHASE_CANCELLED => {
            DurablePhase::Cancelled
        }
        OrchestrationStatus::Completed { output, .. } if output == PHASE_DEADLINE => {
            DurablePhase::Failed {
                reason: DurableFailureReason::DeadlineExceeded,
            }
        }
        OrchestrationStatus::Completed { output, .. } if output == PHASE_SUCCEEDED => {
            DurablePhase::Succeeded
        }
        OrchestrationStatus::Completed { output, .. } if output == PHASE_NEEDS_ATTENTION => {
            DurablePhase::NeedsAttention {
                reason: AttentionReason::UnknownSideEffect,
            }
        }
        OrchestrationStatus::Completed { output, .. } if output == PHASE_ACTIVITY_FAILED => {
            DurablePhase::Failed {
                reason: DurableFailureReason::ActivityFailed,
            }
        }
        OrchestrationStatus::Failed {
            details:
                duroxide::ErrorDetails::Configuration {
                    kind: duroxide::ConfigErrorKind::Nondeterminism,
                    ..
                },
            ..
        } => DurablePhase::NeedsAttention {
            reason: AttentionReason::NondeterministicReplay,
        },
        OrchestrationStatus::Failed { .. } => {
            if history.iter().any(|event| {
                matches!(
                    &event.kind,
                    EventKind::QueueEventDelivered { name, .. } if name == CANCEL_QUEUE
                )
            }) {
                DurablePhase::Cancelled
            } else if history
                .iter()
                .any(|event| matches!(event.kind, EventKind::ActivityFailed { .. }))
            {
                DurablePhase::Failed {
                    reason: DurableFailureReason::ActivityFailed,
                }
            } else {
                DurablePhase::Failed {
                    reason: DurableFailureReason::DeadlineExceeded,
                }
            }
        }
        _ => DurablePhase::Running,
    }
}

fn history_digest(history: &[duroxide::Event]) -> ContentDigest {
    let bytes = serde_json::to_vec(history).unwrap_or_default();
    ContentDigest::sha256(&bytes)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;
    use std::sync::Arc;

    use jiff::{SignedDuration, Timestamp};
    use parking_lot::Mutex;

    use super::*;
    use crate::core::durable::{
        assert_durable_executor_contract, claims_snapshot_digest, ContentDigest, DurableSignal,
        DurableStart, INVOCATION_WORKFLOW_COMPATIBILITY_VERSION, INVOCATION_WORKFLOW_NAME,
    };
    use crate::isolation::IsolationClaims;

    fn claims(tenant: &str, project: &str, actor: &str) -> IsolationClaims {
        IsolationClaims::from_verified(tenant, project, actor).unwrap()
    }

    fn owner() -> IsolationClaims {
        claims("acme", "research_1", "owner")
    }

    fn future_deadline() -> Timestamp {
        Timestamp::now() + SignedDuration::from_hours(24)
    }

    fn request(id: &str, owner: &IsolationClaims) -> DurableStart {
        DurableStart {
            invocation_id: InvocationId::new(id).unwrap(),
            claims_snapshot_digest: claims_snapshot_digest(owner),
            definition_digest: ContentDigest::sha256(b"definition-v1"),
            policy_digest: ContentDigest::sha256(b"policy-v1"),
            deadline: Some(future_deadline()),
            input_ref: None,
            workflow_name: INVOCATION_WORKFLOW_NAME.to_string(),
            workflow_compatibility_version: INVOCATION_WORKFLOW_COMPATIBILITY_VERSION,
        }
    }

    fn sqlite_files(root: &Path) -> Vec<std::path::PathBuf> {
        let mut found = Vec::new();
        let Ok(entries) = fs::read_dir(root) else {
            return found;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                found.extend(sqlite_files(&path));
            } else if path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(".db") || name.contains("durable.db"))
            {
                found.push(path);
            }
        }
        found
    }

    fn leaked_tempdir() -> std::path::PathBuf {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        std::mem::forget(dir);
        path
    }

    #[test]
    fn pinned_duroxide_version_is_the_reviewed_release() {
        assert_eq!(DUROXIDE_PINNED_VERSION, "0.1.32");
        assert_eq!(DUROXIDE_ENGINE_VERSION, "0.1.32");
        let manifest = include_str!("../../../Cargo.toml");
        assert!(manifest.contains("duroxide = { version = \"=0.1.32\", features = [\"sqlite\"] }"));
        assert!(manifest.contains("duroxide = { path = \"third_party/duroxide\" }"));
    }

    #[tokio::test]
    async fn missing_claims_fail_closed_and_create_no_sqlite_file() {
        let root = tempfile::tempdir().unwrap();
        let registry = TenantDurableRegistry::new(root.path());
        match open_tenant_runtime(&registry, None).await {
            Err(err) => assert_eq!(err, DurableError::MissingClaims),
            Ok(_) => panic!("missing claims must fail closed"),
        }
        assert!(sqlite_files(root.path()).is_empty());
        assert!(!root.path().join("acme").exists());
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());
    }

    #[tokio::test]
    async fn bind_mints_the_claims_path_and_does_not_open_sqlite() {
        let root = tempfile::tempdir().unwrap();
        let claims = owner();
        let exec = DuroxideDurableExecutor::bind(root.path(), &claims).unwrap();
        assert_eq!(exec.db_path(), root.path().join("acme").join("durable.db"));
        assert!(!exec.db_path().exists());
        assert!(!root.path().join("acme").exists());
    }

    #[tokio::test]
    async fn sqlite_path_comes_from_claims_not_from_the_snapshot_digest() {
        let root = tempfile::tempdir().unwrap();
        let registry = TenantDurableRegistry::new(root.path());
        let claims = owner();
        let digest = claims_snapshot_digest(&claims);
        let exec = open_tenant_runtime(&registry, Some(&claims)).await.unwrap();
        let start = request("inv_path", &claims);
        exec.start(start).await.unwrap();
        let expected = root.path().join("acme").join("durable.db");
        assert_eq!(exec.db_path(), expected);
        assert!(expected.exists());
        let rendered = exec.db_path().to_string_lossy();
        assert!(!rendered.contains(digest.as_str()));
        assert!(!root.path().join(digest.as_str()).exists());
        registry.close_all().await;
    }

    #[tokio::test]
    async fn tenants_do_not_share_a_sqlite_file_or_instance() {
        let root = tempfile::tempdir().unwrap();
        let registry = TenantDurableRegistry::new(root.path());
        let acme = owner();
        let beta = claims("beta", "research_1", "owner");
        let acme_exec = open_tenant_runtime(&registry, Some(&acme)).await.unwrap();
        let beta_exec = open_tenant_runtime(&registry, Some(&beta)).await.unwrap();
        let start = request("inv_shared_id", &acme);
        acme_exec.start(start.clone()).await.unwrap();
        assert_eq!(
            acme_exec.db_path(),
            root.path().join("acme").join("durable.db")
        );
        assert_eq!(
            beta_exec.db_path(),
            root.path().join("beta").join("durable.db")
        );
        assert_ne!(acme_exec.db_path(), beta_exec.db_path());
        assert!(matches!(
            beta_exec.query_status(&start.invocation_id).await,
            Err(DurableError::NotFound { .. })
        ));
        assert_eq!(
            acme_exec.resume_all_for_tenant(&beta).await.unwrap_err(),
            DurableError::ClaimsMismatch
        );
        let skipped = beta_exec.resume_all_for_tenant(&beta).await.unwrap();
        assert!(skipped.replayed.is_empty());
        registry.close_all().await;
    }

    #[tokio::test]
    async fn resume_does_not_substitute_project_or_actor() {
        let root = tempfile::tempdir().unwrap();
        let registry = TenantDurableRegistry::new(root.path());
        let owner = owner();
        let other_project = claims("acme", "other_proj", "owner");
        let other_actor = claims("acme", "research_1", "other");
        let exec = open_tenant_runtime(&registry, Some(&owner)).await.unwrap();
        let start = request("inv_scope", &owner);
        exec.start(start.clone()).await.unwrap();
        let before = exec.query_status(&start.invocation_id).await.unwrap();

        let skipped_project = exec.resume_all_for_tenant(&other_project).await.unwrap();
        assert!(skipped_project.replayed.is_empty());
        let skipped_actor = exec.resume_all_for_tenant(&other_actor).await.unwrap();
        assert!(skipped_actor.replayed.is_empty());
        let after = exec.query_status(&start.invocation_id).await.unwrap();
        assert_eq!(after.claims_snapshot_digest, before.claims_snapshot_digest);
        assert_eq!(after.history_digest, before.history_digest);
        assert_eq!(exec.db_path(), root.path().join("acme").join("durable.db"));
        assert!(!root.path().join("other_proj").exists());
        assert!(!root.path().join("other").exists());

        let resumed = exec.resume_all_for_tenant(&owner).await.unwrap();
        assert_eq!(resumed.replayed, vec![start.invocation_id]);
        registry.close_all().await;
    }

    #[tokio::test]
    async fn second_owner_cannot_take_the_tenant_file_lock() {
        let root = tempfile::tempdir().unwrap();
        let first = TenantDurableRegistry::new(root.path());
        let claims = owner();
        let exec = open_tenant_runtime(&first, Some(&claims)).await.unwrap();
        exec.start(request("inv_lock", &claims)).await.unwrap();
        let epoch = exec
            .held_epoch()
            .await
            .expect("lock records a process epoch");
        assert_eq!(epoch, process_epoch());

        let second = TenantDurableRegistry::new(root.path());
        match open_tenant_runtime(&second, Some(&claims)).await {
            Err(err) => assert_eq!(err, DurableError::TenantLockConflict),
            Ok(_) => panic!("a second owner must not take the tenant lock"),
        }

        let lock_path = root.path().join("acme").join("durable.lock");
        let status = std::process::Command::new("python3")
            .args([
                "-c",
                "import fcntl,sys\nf=open(sys.argv[1],'a+')\ntry:\n    fcntl.flock(f.fileno(), fcntl.LOCK_EX|fcntl.LOCK_NB)\nexcept BlockingIOError:\n    sys.exit(2)\nsys.exit(0)\n",
                lock_path.to_str().unwrap(),
            ])
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(2));

        first.close_all().await;
        let reopened = open_tenant_runtime(&second, Some(&claims)).await.unwrap();
        reopened
            .query_status(&InvocationId::new("inv_lock").unwrap())
            .await
            .unwrap();
        second.close_all().await;
    }

    #[tokio::test]
    async fn resume_holds_the_instance_lease() {
        let root = tempfile::tempdir().unwrap();
        let registry = TenantDurableRegistry::new(root.path());
        let claims = owner();
        let exec = open_tenant_runtime(&registry, Some(&claims)).await.unwrap();
        let start = request("inv_lease", &claims);
        exec.start(start.clone()).await.unwrap();
        let pause = exec.pause_next_resume();
        let worker = Arc::clone(&exec);
        let worker_claims = claims.clone();
        let task = tokio::spawn(async move { worker.resume_all_for_tenant(&worker_claims).await });
        pause.entered.notified().await;
        let err = exec
            .signal(&start.invocation_id, DurableSignal::Cancel)
            .await
            .unwrap_err();
        assert_eq!(
            err,
            DurableError::LeaseConflict {
                id: start.invocation_id.clone()
            }
        );
        pause.release.notify_one();
        task.await.unwrap().unwrap();
        registry.close_all().await;
    }

    #[tokio::test]
    async fn runtime_limit_fails_closed_without_opening_another_tenant() {
        let root = tempfile::tempdir().unwrap();
        let registry = TenantDurableRegistry::with_runtime_limit(root.path(), 1);
        let acme = owner();
        let beta = claims("beta", "research_1", "owner");
        open_tenant_runtime(&registry, Some(&acme)).await.unwrap();
        match open_tenant_runtime(&registry, Some(&beta)).await {
            Err(err) => assert_eq!(err, DurableError::RuntimeLimitReached),
            Ok(_) => panic!("runtime limit exhaustion must fail closed"),
        }
        assert!(!root.path().join("beta").join("durable.db").exists());
        registry.close_all().await;
    }

    #[tokio::test]
    async fn duroxide_engine_passes_the_durable_contract_suite() {
        let dirs = Arc::new(Mutex::new(Vec::<std::path::PathBuf>::new()));
        assert_durable_executor_contract({
            let dirs = Arc::clone(&dirs);
            move || {
                let root = leaked_tempdir();
                dirs.lock().push(root.clone());
                let claims = owner();
                Arc::new(DuroxideDurableExecutor::bind(&root, &claims).unwrap())
                    as Arc<dyn DurableExecutor>
            }
        })
        .await;
        assert!(!dirs.lock().is_empty());
    }

    fn llm_program() -> crate::core::durable::DurablePdcaProgram {
        crate::core::durable::DurablePdcaProgram::plan_llm(crate::core::durable::LlmCallSpec {
            model: "mock-model".to_string(),
            prompt: "plan the work".to_string(),
            tool_schema_digest: ContentDigest::sha256(b"tools-v1"),
            temperature_milli: Some(0),
        })
    }

    #[tokio::test]
    async fn duroxide_mock_gateway_counts_usage_once_after_resume() {
        let root = tempfile::tempdir().unwrap();
        let registry = TenantDurableRegistry::new(root.path());
        let claims = owner();
        let gateway = Arc::new(crate::core::durable::MockLlmGateway::new("planned", 11, 7));
        let exec = open_tenant_runtime(&registry, Some(&claims)).await.unwrap();
        exec.set_llm_gateway(gateway.clone());
        let start = request("inv_duro_usage", &claims);
        exec.start_pdca(start.clone(), llm_program()).await.unwrap();
        let first = exec.query_status(&start.invocation_id).await.unwrap();
        assert_eq!(first.phase, DurablePhase::Succeeded);
        assert_eq!(
            first.usage,
            crate::core::durable::DurableUsage {
                llm_calls: 1,
                input_tokens: 11,
                output_tokens: 7,
            }
        );
        assert_eq!(gateway.calls(), 1);
        let digest = first.history_digest.clone();
        registry.close_all().await;

        let reopened = TenantDurableRegistry::new(root.path());
        let exec = open_tenant_runtime(&reopened, Some(&claims)).await.unwrap();
        exec.set_llm_gateway(gateway.clone());
        exec.resume_all_for_tenant(&claims).await.unwrap();
        let after = exec.query_status(&start.invocation_id).await.unwrap();
        assert_eq!(after.phase, DurablePhase::Succeeded);
        assert_eq!(after.usage, first.usage);
        assert_eq!(after.history_digest, digest);
        assert_eq!(gateway.calls(), 1);
        assert!(root.path().join("acme").join("llm-ledger.json").exists());
        assert!(!root
            .path()
            .join(claims_snapshot_digest(&claims).as_str())
            .exists());
        reopened.close_all().await;
    }

    #[tokio::test]
    async fn duroxide_llm_replay_follows_the_determinism_contract() {
        let root = tempfile::tempdir().unwrap();
        let registry = TenantDurableRegistry::new(root.path());
        let claims = owner();
        let gateway = Arc::new(crate::core::durable::MockLlmGateway::new("planned", 11, 7));
        let exec = open_tenant_runtime(&registry, Some(&claims)).await.unwrap();
        exec.set_llm_gateway(gateway.clone());
        let start = request("inv_duro_replay", &claims);
        exec.start_pdca(start.clone(), llm_program()).await.unwrap();
        let before = exec.query_status(&start.invocation_id).await.unwrap();
        assert_eq!(before.phase, DurablePhase::Succeeded);
        assert!(before.activity_count > 0);
        let first = exec.resume_all_for_tenant(&claims).await.unwrap();
        let second = exec.resume_all_for_tenant(&claims).await.unwrap();
        assert_eq!(first.history_digest, second.history_digest);
        let after = exec.query_status(&start.invocation_id).await.unwrap();
        assert_eq!(after.history_digest, before.history_digest);
        assert_eq!(after.usage, before.usage);
        assert_eq!(gateway.calls(), 1);
        registry.close_all().await;
    }

    fn tool_program(name: &str) -> crate::core::durable::DurablePdcaProgram {
        crate::core::durable::DurablePdcaProgram::do_tool(
            crate::core::durable::ToolCallSpec::new(name, serde_json::json!({"path": "notes.txt"}))
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn duroxide_replay_safe_tool_completes_and_resume_keeps_one_result() {
        let durable_root = tempfile::tempdir().unwrap();
        let l0_root = tempfile::tempdir().unwrap();
        let l0 = Arc::new(crate::memory::l0_store::TenantL0Registry::new(
            l0_root.path(),
        ));
        let registry =
            TenantDurableRegistry::new(durable_root.path()).with_l0_registry(Arc::clone(&l0));
        let claims = owner();
        let runtime = Arc::new(crate::core::durable::MockToolRuntime::new(
            serde_json::json!({"ok": true}),
        ));
        runtime.declare(
            "file_read",
            crate::core::durable::SideEffectPolicy::ReplaySafe,
        );
        let exec = open_tenant_runtime(&registry, Some(&claims)).await.unwrap();
        exec.set_tool_runtime(runtime.clone());
        let start = request("inv_duro_tool_safe", &claims);
        exec.start_pdca(start.clone(), tool_program("file_read"))
            .await
            .unwrap();
        let first = exec.query_status(&start.invocation_id).await.unwrap();
        assert_eq!(first.phase, DurablePhase::Succeeded);
        assert_eq!(runtime.calls(), 1);
        registry.close_all().await;

        let reopened =
            TenantDurableRegistry::new(durable_root.path()).with_l0_registry(Arc::clone(&l0));
        let exec = open_tenant_runtime(&reopened, Some(&claims)).await.unwrap();
        exec.set_tool_runtime(runtime.clone());
        exec.resume_all_for_tenant(&claims).await.unwrap();
        let after = exec.query_status(&start.invocation_id).await.unwrap();
        assert_eq!(after.phase, DurablePhase::Succeeded);
        assert_eq!(runtime.calls(), 1);
        reopened.close_all().await;
    }

    #[tokio::test]
    async fn duroxide_timer_resolved_is_not_already_terminal() {
        let root = tempfile::tempdir().unwrap();
        let registry = TenantDurableRegistry::new(root.path());
        let claims = owner();
        let exec = open_tenant_runtime(&registry, Some(&claims)).await.unwrap();
        let mut start = request("inv_timer_phase", &claims);
        start.deadline = Some(Timestamp::now() + SignedDuration::from_millis(250));
        exec.start(start.clone()).await.unwrap();
        assert_eq!(
            exec.query_status(&start.invocation_id).await.unwrap().phase,
            DurablePhase::Running
        );
        registry.close_all().await;
        tokio::time::sleep(std::time::Duration::from_millis(350)).await;
        let reopened = TenantDurableRegistry::new(root.path());
        let exec = open_tenant_runtime(&reopened, Some(&claims)).await.unwrap();
        let before = exec.query_status(&start.invocation_id).await.unwrap();
        let report = exec.resume_all_for_tenant(&claims).await.unwrap();
        let after = exec.query_status(&start.invocation_id).await.unwrap();
        assert_eq!(
            after.phase,
            DurablePhase::Failed {
                reason: DurableFailureReason::DeadlineExceeded,
            }
        );
        assert!(
            !(report.timer_resolved.contains(&start.invocation_id)
                && report.already_terminal.contains(&start.invocation_id)),
            "an id must not be listed as both timer_resolved and already_terminal"
        );
        if before.phase.is_terminal() {
            assert_eq!(report.already_terminal, vec![start.invocation_id.clone()]);
            assert!(report.timer_resolved.is_empty());
        } else {
            assert_eq!(report.timer_resolved, vec![start.invocation_id.clone()]);
            assert!(
                report.already_terminal.is_empty(),
                "already_terminal must use the phase before resume"
            );
        }
        reopened.close_all().await;
    }

    #[tokio::test]
    async fn duroxide_never_replay_unknown_outcome_needs_attention() {
        let durable_root = tempfile::tempdir().unwrap();
        let l0_root = tempfile::tempdir().unwrap();
        let l0 = Arc::new(crate::memory::l0_store::TenantL0Registry::new(
            l0_root.path(),
        ));
        let registry =
            TenantDurableRegistry::new(durable_root.path()).with_l0_registry(Arc::clone(&l0));
        let claims = owner();
        let runtime = Arc::new(crate::core::durable::MockToolRuntime::new(
            serde_json::json!({"ran": true}),
        ));
        runtime.declare("bash", crate::core::durable::SideEffectPolicy::NeverReplay);
        let exec = open_tenant_runtime(&registry, Some(&claims)).await.unwrap();
        exec.set_tool_runtime(runtime.clone());
        let ledger =
            crate::core::durable::SideEffectLedger::open_for_claims(&l0, Some(&claims)).unwrap();
        let start = request("inv_duro_never", &claims);
        ledger
            .append_intent(&crate::core::durable::LedgerIntent {
                invocation_id: start.invocation_id.as_str().to_string(),
                activity_id: "tool:do:1:0".to_string(),
                step: "do".to_string(),
                attempt: 1,
                tool_name: "bash".to_string(),
                policy: "never_replay".to_string(),
                sandbox: false,
                arguments_digest: crate::core::durable::ContentDigest::sha256(
                    br#"{"path":"notes.txt"}"#,
                ),
                params_redacted: false,
            })
            .unwrap();
        exec.start_pdca(start.clone(), tool_program("bash"))
            .await
            .unwrap();
        let status = exec.query_status(&start.invocation_id).await.unwrap();
        assert_eq!(
            status.phase,
            DurablePhase::NeedsAttention {
                reason: crate::core::durable::AttentionReason::UnknownSideEffect,
            }
        );
        assert_eq!(runtime.calls(), 0);
        registry.close_all().await;
    }
}
