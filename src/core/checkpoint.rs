use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use jiff::Timestamp;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::core::sa::PdcaStepKind;
use crate::isolation::IsolationClaims;
use crate::memory::l0_store::L0Store;
use crate::CoreError;

/// Immutable, verified identity attributes captured at a PDCA boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimsSnapshot {
    pub tenant_id: String,
    pub project_id: String,
    pub actor_id: String,
}

impl From<&IsolationClaims> for ClaimsSnapshot {
    fn from(claims: &IsolationClaims) -> Self {
        Self {
            tenant_id: claims.tenant_id().to_string(),
            project_id: claims.project_id().to_string(),
            actor_id: claims.actor_id().to_string(),
        }
    }
}

/// The L0 record written when a Plan, Do, Check, or Act step completes.
///
/// The immutable envelopes for a task are also the source of truth for
/// resuming a PDCA cycle without replaying completed steps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PdcaCheckpointEnvelope {
    pub envelope_iri: String,
    pub task_iri: String,
    pub step: PdcaStepKind,
    pub claims: ClaimsSnapshot,
    pub advertised_tools: Vec<String>,
    pub created_at: Timestamp,
}

/// Verified PDCA state reconstructed from a task's immutable envelopes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PdcaResumeState {
    /// The most recently completed boundary for this task.
    pub last_successful: PdcaCheckpointEnvelope,
    /// Every PDCA role that completed before the interruption.
    pub completed_steps: Vec<PdcaStepKind>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckpointData {
    pub checkpoint_iri: String,
    pub task_iri: String,
    pub name: String,
    pub node_count: i32,
    pub total_size_bytes: i32,
    pub created_at: Timestamp,
    pub tags: Vec<String>,
    pub nodes_json: String,
    pub session_messages_json: String,
    pub agent_state_json: String,

    // ── Extension fields (Option ensures backward compatibility with old checkpoints) ──
    /// The currently executing agent role (PA/DA/CA/AA), used by resume to decide which phases to skip
    pub current_role: Option<String>,

    /// 5W2H snapshot (with fill stage tracking), used for full SA execution context restoration
    pub five_w2h_json: Option<String>,

    /// prev_summary chain value (summary passed through PA→DA→CA→AA)
    pub prev_summary: Option<String>,

    /// CycleState serialization (phase, iteration, phase_history, experience_hints)
    pub cycle_state_json: Option<String>,

    /// Completed DAG node results (key=node_id, value=NodeResult JSON)
    pub completed_nodes_json: Option<String>,

    /// Pending human approval requests
    pub pending_approvals_json: Option<String>,

    /// Pending supplementary input entries
    pub supplement_json: Option<String>,

    /// Accumulated tool error count + injected recovery tool set in the React loop
    pub tool_error_json: Option<String>,

    /// ActionTracker accumulated tracked actions
    pub action_tracker_json: Option<String>,

    /// Perception engine anomaly history (used for dedup)
    pub perception_anomaly_json: Option<String>,
}

/// Safety budget for one cold resume scan. Hitting it is a storage error,
/// not a silently truncated "latest" checkpoint.
const SESSION_CHECKPOINT_SCAN_BUDGET: usize = 10_000;

/// Percent-encode `value` as one IRI path segment.
///
/// Unreserved characters stay literal. `/` and every other byte are escaped
/// so a task id cannot introduce extra IRI segments.
fn encode_iri_path_segment(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(byte as char);
            }
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

fn raw_task_path(task_iri: &str) -> &str {
    task_iri.strip_prefix("iri://").unwrap_or(task_iri)
}

fn session_checkpoint_iri(task_iri: &str) -> String {
    format!(
        "iri://checkpoint/{}/cp/{}",
        encode_iri_path_segment(raw_task_path(task_iri)),
        uuid::Uuid::new_v4().hyphenated()
    )
}

/// Prefixes that hold session checkpoints for `task_iri`.
///
/// New records use one escaped task segment (`iri://checkpoint/{task}/cp/{uuid}`).
/// Older records used the raw task path, first as `seq_{n}` and later as
/// `cp/{uuid}`. All of those prefixes are scanned together.
fn session_checkpoint_scan_prefixes(task_iri: &str) -> Vec<String> {
    let raw = raw_task_path(task_iri);
    let encoded = encode_iri_path_segment(raw);
    let mut prefixes = Vec::with_capacity(3);
    let mut push = |prefix: String| {
        if !prefixes.iter().any(|existing| existing == &prefix) {
            prefixes.push(prefix);
        }
    };
    push(format!("iri://checkpoint/{encoded}/cp/"));
    push(format!("iri://checkpoint/{raw}/cp/"));
    push(format!("iri://checkpoint/{raw}/seq_"));
    prefixes
}

/// A `cp/{uuid}` record is the successor of `seq_{n}`. The last two segments
/// decide the form so a task id that itself contains `cp` or `seq_` does not.
fn is_cp_form_checkpoint(iri: &str) -> bool {
    let mut segments = iri.rsplit('/');
    let last = segments.next();
    let previous = segments.next();
    previous == Some("cp") && last.is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
}

/// Newest `created_at` wins. On a tie, `cp/{uuid}` wins over `seq_`, then the
/// IRI string breaks any remaining tie.
fn session_checkpoint_rank(checkpoint: &CheckpointData) -> (Timestamp, u8, String) {
    let form = u8::from(is_cp_form_checkpoint(&checkpoint.checkpoint_iri));
    (
        checkpoint.created_at,
        form,
        checkpoint.checkpoint_iri.clone(),
    )
}

fn decode_session_checkpoint(content: &str) -> Result<CheckpointData, CoreError> {
    serde_json::from_str(content).map_err(|_| CoreError::StorageError {
        message: "invalid session checkpoint; refusing a partial resume".to_string(),
    })
}

pub struct CheckpointManager {
    l0: Option<Arc<L0Store>>,
    task_checkpoints: RwLock<HashMap<String, Vec<String>>>,
    counter: AtomicU64,
}

impl Default for CheckpointManager {
    fn default() -> Self {
        Self::new()
    }
}

impl CheckpointManager {
    pub fn new() -> Self {
        Self {
            l0: None,
            task_checkpoints: RwLock::new(HashMap::new()),
            counter: AtomicU64::new(0),
        }
    }

    pub fn with_persistence(l0: Arc<L0Store>) -> Self {
        Self {
            l0: Some(l0),
            task_checkpoints: RwLock::new(HashMap::new()),
            counter: AtomicU64::new(0),
        }
    }

    /// Persist one immutable envelope at a PDCA boundary.
    ///
    /// The envelope is intentionally refused unless the caller supplies
    /// verified isolation claims. Its generated IRI prevents a later boundary
    /// from replacing an earlier snapshot.
    pub fn write_pdca_envelope(
        &self,
        task_iri: &str,
        step: PdcaStepKind,
        claims: Option<&IsolationClaims>,
        advertised_tools: &[String],
    ) -> Result<PdcaCheckpointEnvelope, CoreError> {
        let claims = claims.ok_or_else(|| CoreError::PermissionDenied {
            agent: "checkpoint".to_string(),
            resource: task_iri.to_string(),
            action: "write PDCA envelope without verified claims".to_string(),
        })?;
        let l0 = self.l0.as_ref().ok_or_else(|| CoreError::StorageError {
            message: "L0 persistence is required for PDCA envelopes".to_string(),
        })?;
        let seq = self.counter.fetch_add(1, Ordering::SeqCst);
        let task_path = task_iri.strip_prefix("iri://").unwrap_or(task_iri);
        let envelope = PdcaCheckpointEnvelope {
            envelope_iri: format!(
                "iri://checkpoint/{}/pdca/{}/{}",
                task_path,
                seq,
                uuid::Uuid::new_v4().hyphenated()
            ),
            task_iri: task_iri.to_string(),
            step,
            claims: claims.into(),
            advertised_tools: advertised_tools.to_vec(),
            created_at: Timestamp::now(),
        };
        let content = serde_json::to_string(&envelope).map_err(|e| CoreError::Internal {
            message: format!("Failed to serialize PDCA envelope: {}", e),
        })?;
        l0.store(&envelope.envelope_iri, &content)?;
        Ok(envelope)
    }

    /// Read a previously persisted PDCA envelope by its immutable IRI.
    pub fn read_pdca_envelope(
        &self,
        envelope_iri: &str,
    ) -> Result<PdcaCheckpointEnvelope, CoreError> {
        let l0 = self.l0.as_ref().ok_or_else(|| CoreError::StorageError {
            message: "L0 persistence is required for PDCA envelopes".to_string(),
        })?;
        let entry = l0
            .retrieve(envelope_iri)?
            .ok_or_else(|| CoreError::Internal {
                message: format!("PDCA envelope not found: {}", envelope_iri),
            })?;
        serde_json::from_str(&entry.content).map_err(|e| CoreError::Internal {
            message: format!("Invalid PDCA envelope: {}", e),
        })
    }

    /// Restore the latest successful PDCA boundary for `task_iri`.
    ///
    /// Claims are required because a task IRI alone is not an authorization
    /// boundary. Every envelope found for the task must belong to the supplied
    /// verified identity; a mismatch fails closed rather than allowing a
    /// caller to resume another tenant, project, or actor's execution.
    pub fn read_pdca_resume(
        &self,
        task_iri: &str,
        claims: Option<&IsolationClaims>,
    ) -> Result<Option<PdcaResumeState>, CoreError> {
        let claims = claims.ok_or_else(|| CoreError::PermissionDenied {
            agent: "checkpoint".to_string(),
            resource: task_iri.to_string(),
            action: "resume PDCA envelope without verified claims".to_string(),
        })?;
        let l0 = self.l0.as_ref().ok_or_else(|| CoreError::StorageError {
            message: "L0 persistence is required for PDCA envelopes".to_string(),
        })?;
        let task_path = task_iri.strip_prefix("iri://").unwrap_or(task_iri);
        let prefix = format!("iri://checkpoint/{}/pdca/", task_path);
        let expected_claims = ClaimsSnapshot::from(claims);
        let mut envelopes: Vec<PdcaCheckpointEnvelope> = l0
            .scan_iri_prefix(&prefix, 100)?
            .into_iter()
            .map(|entry| serde_json::from_str(&entry.content))
            .collect::<Result<_, _>>()
            .map_err(|e| CoreError::Internal {
                message: format!("Invalid PDCA envelope: {}", e),
            })?;

        if envelopes.is_empty() {
            return Ok(None);
        }
        if envelopes
            .iter()
            .any(|envelope| envelope.task_iri != task_iri || envelope.claims != expected_claims)
        {
            return Err(CoreError::PermissionDenied {
                agent: "checkpoint".to_string(),
                resource: task_iri.to_string(),
                action: "resume PDCA envelope with mismatched verified claims".to_string(),
            });
        }

        envelopes.sort_by_key(|envelope| envelope.created_at);
        let last_successful = envelopes
            .last()
            .cloned()
            .expect("non-empty envelopes has a last item");
        let mut completed_steps = Vec::new();
        for envelope in envelopes {
            if !completed_steps.contains(&envelope.step) {
                completed_steps.push(envelope.step);
            }
        }
        Ok(Some(PdcaResumeState {
            last_successful,
            completed_steps,
        }))
    }

    pub fn create(
        &self,
        task_iri: &str,
        name: &str,
        nodes_json: &str,
        session_messages_json: &str,
        agent_state_json: &str,
        tags: &[String],
    ) -> Result<CheckpointData, CoreError> {
        let checkpoint_iri = session_checkpoint_iri(task_iri);

        let nodes: Vec<serde_json::Value> = serde_json::from_str(nodes_json).unwrap_or_default();
        let node_count = nodes.len() as i32;
        let total_size_bytes = nodes_json.len() as i32
            + session_messages_json.len() as i32
            + agent_state_json.len() as i32;

        let nodes_json = crate::audit::redact_history_text(nodes_json);
        let session_messages_json = crate::audit::redact_history_text(session_messages_json);
        let agent_state_json = crate::audit::redact_history_text(agent_state_json);
        let checkpoint = CheckpointData {
            checkpoint_iri: checkpoint_iri.clone(),
            task_iri: task_iri.to_string(),
            name: name.to_string(),
            node_count,
            total_size_bytes,
            created_at: Timestamp::now(),
            tags: tags.to_vec(),
            nodes_json,
            session_messages_json,
            agent_state_json,
            current_role: None,
            five_w2h_json: None,
            prev_summary: None,
            cycle_state_json: None,
            completed_nodes_json: None,
            pending_approvals_json: None,
            supplement_json: None,
            tool_error_json: None,
            action_tracker_json: None,
            perception_anomaly_json: None,
        };

        let content = serde_json::to_string(&checkpoint).map_err(|e| CoreError::Internal {
            message: format!("Failed to serialize checkpoint: {}", e),
        })?;
        self.store_checkpoint(&checkpoint_iri, &content)?;

        {
            let mut task_cps = self.task_checkpoints.write();
            task_cps
                .entry(task_iri.to_string())
                .or_default()
                .push(checkpoint_iri.clone());
        }

        Ok(checkpoint)
    }

    /// Extended creation method: supports all optional fields. None fields won't appear in serialization (saving L0 space).
    #[allow(clippy::too_many_arguments)]
    pub fn create_ext(
        &self,
        task_iri: &str,
        name: &str,
        nodes_json: &str,
        session_messages_json: &str,
        agent_state_json: &str,
        tags: &[String],
        current_role: Option<&str>,
        five_w2h_json: Option<&str>,
        prev_summary: Option<&str>,
        cycle_state_json: Option<&str>,
        completed_nodes_json: Option<&str>,
        pending_approvals_json: Option<&str>,
        supplement_json: Option<&str>,
        tool_error_json: Option<&str>,
        action_tracker_json: Option<&str>,
        perception_anomaly_json: Option<&str>,
    ) -> Result<CheckpointData, CoreError> {
        let checkpoint_iri = session_checkpoint_iri(task_iri);

        let nodes: Vec<serde_json::Value> = serde_json::from_str(nodes_json).unwrap_or_default();
        let node_count = nodes.len() as i32;

        let mut total = nodes_json.len() as i32
            + session_messages_json.len() as i32
            + agent_state_json.len() as i32;
        if let Some(v) = five_w2h_json {
            total += v.len() as i32;
        }
        if let Some(v) = cycle_state_json {
            total += v.len() as i32;
        }
        if let Some(v) = completed_nodes_json {
            total += v.len() as i32;
        }
        if let Some(v) = pending_approvals_json {
            total += v.len() as i32;
        }
        if let Some(v) = supplement_json {
            total += v.len() as i32;
        }
        if let Some(v) = tool_error_json {
            total += v.len() as i32;
        }
        if let Some(v) = action_tracker_json {
            total += v.len() as i32;
        }
        if let Some(v) = perception_anomaly_json {
            total += v.len() as i32;
        }

        let redact = crate::audit::redact_history_text;
        let checkpoint = CheckpointData {
            checkpoint_iri: checkpoint_iri.clone(),
            task_iri: task_iri.to_string(),
            name: name.to_string(),
            node_count,
            total_size_bytes: total,
            created_at: Timestamp::now(),
            tags: tags.to_vec(),
            nodes_json: redact(nodes_json),
            session_messages_json: redact(session_messages_json),
            agent_state_json: redact(agent_state_json),
            current_role: current_role.map(|s| s.to_string()),
            five_w2h_json: five_w2h_json.map(redact),
            prev_summary: prev_summary.map(redact),
            cycle_state_json: cycle_state_json.map(redact),
            completed_nodes_json: completed_nodes_json.map(redact),
            pending_approvals_json: pending_approvals_json.map(redact),
            supplement_json: supplement_json.map(redact),
            tool_error_json: tool_error_json.map(redact),
            action_tracker_json: action_tracker_json.map(redact),
            perception_anomaly_json: perception_anomaly_json.map(redact),
        };

        let content = serde_json::to_string(&checkpoint).map_err(|e| CoreError::Internal {
            message: format!("Failed to serialize checkpoint: {}", e),
        })?;
        self.store_checkpoint(&checkpoint_iri, &content)?;

        {
            let mut task_cps = self.task_checkpoints.write();
            task_cps
                .entry(task_iri.to_string())
                .or_default()
                .push(checkpoint_iri.clone());
        }

        Ok(checkpoint)
    }

    fn store_checkpoint(&self, iri: &str, content: &str) -> Result<(), CoreError> {
        if let Some(ref l0) = self.l0 {
            l0.store(iri, content)?;
        }
        Ok(())
    }

    pub fn restore(&self, checkpoint_iri: &str) -> Result<CheckpointData, CoreError> {
        if let Some(ref l0) = self.l0 {
            if let Ok(Some(entry)) = l0.retrieve(checkpoint_iri) {
                return serde_json::from_str(&entry.content).map_err(|e| CoreError::Internal {
                    message: format!("Invalid checkpoint data: {}", e),
                });
            }
        }
        Err(CoreError::Internal {
            message: format!("Checkpoint not found: {}", checkpoint_iri),
        })
    }

    /// Latest session checkpoint for `task_iri`.
    ///
    /// The in-memory IRI index is not consulted. A read failure, a record that
    /// does not deserialize, or a history over [`SESSION_CHECKPOINT_SCAN_BUDGET`]
    /// is a store error. It is not an empty success.
    ///
    /// When legacy `seq_` records and `cp/{uuid}` records both exist, the
    /// greater `created_at` wins. Equal timestamps prefer `cp/{uuid}`.
    pub fn restore_latest(&self, task_iri: &str) -> Result<Option<CheckpointData>, CoreError> {
        let mut results = self.session_checkpoints_from_store(task_iri)?;
        results.sort_by(|left, right| {
            session_checkpoint_rank(right).cmp(&session_checkpoint_rank(left))
        });
        Ok(results.into_iter().next())
    }

    /// Restore the latest checkpoint for a given task, parsing its phase label.
    /// Returns (checkpoint, phase_label) where phase_label is one of:
    ///   "start_<Role>" / "turn_<Role>_N" / "finish_<Role>" / "max_turns_<Role>"
    ///   "force_end_<Role>" / "step_complete_<Role>" / "pre_dispatch_<Role>"
    ///   or "unknown"
    pub fn restore_latest_with_phase(
        &self,
        task_iri: &str,
    ) -> Result<Option<(CheckpointData, String)>, CoreError> {
        let cp = self.restore_latest(task_iri)?;
        Ok(cp.map(|c| {
            let phase = parse_checkpoint_phase(&c.name);
            (c, phase)
        }))
    }

    /// Restore the latest checkpoint for a given task and infer which phases are done based on the phase.
    /// Returns (checkpoint, skip_roles) — skip_roles is the list of AgentRoles to skip during resume.
    pub fn restore_latest_with_skip_roles(
        &self,
        task_iri: &str,
    ) -> Result<Option<(CheckpointData, Vec<String>)>, CoreError> {
        let cp = self.restore_latest(task_iri)?;
        Ok(cp.map(|c| {
            let skip_roles = compute_skip_roles_from_phase(&c.name, c.current_role.as_deref());
            (c, skip_roles)
        }))
    }

    /// Session checkpoints for `task_iri`, newest first.
    ///
    /// A read failure, a record that does not deserialize, or a history over
    /// the scan budget is returned as an error. It is not an empty list.
    pub fn list(&self, task_iri: &str, limit: i32) -> Result<Vec<CheckpointData>, CoreError> {
        // In-memory index first (this process). Missing rows are skipped;
        // a failed read or a record that does not deserialize is not.
        {
            let task_cps = self.task_checkpoints.read();
            if let Some(cp_iris) = task_cps.get(task_iri) {
                let Some(l0) = &self.l0 else {
                    return Ok(Vec::new());
                };
                let mut results = Vec::new();
                for iri in cp_iris.iter().rev() {
                    if let Some(entry) = l0.retrieve(iri)? {
                        results.push(decode_session_checkpoint(&entry.content)?);
                    }
                }
                results.truncate(limit.max(0) as usize);
                return Ok(results);
            }
        }
        // Index miss → scan persisted session checkpoints. PDCA envelopes live
        // under a different prefix and must not crowd this scan.
        let mut results = self.session_checkpoints_from_store(task_iri)?;
        results.sort_by(|left, right| {
            session_checkpoint_rank(right).cmp(&session_checkpoint_rank(left))
        });
        results.truncate(limit.max(0) as usize);
        Ok(results)
    }

    fn session_checkpoints_from_store(
        &self,
        task_iri: &str,
    ) -> Result<Vec<CheckpointData>, CoreError> {
        let Some(l0) = &self.l0 else {
            return Ok(Vec::new());
        };
        let mut checkpoints = Vec::new();
        let mut seen = HashSet::new();
        for prefix in session_checkpoint_scan_prefixes(task_iri) {
            let entries = l0.scan_iri_prefix(&prefix, SESSION_CHECKPOINT_SCAN_BUDGET + 1)?;
            if entries.len() > SESSION_CHECKPOINT_SCAN_BUDGET {
                return Err(CoreError::StorageError {
                    message: "session checkpoint history exceeded the scan budget; refusing a partial resume"
                        .to_string(),
                });
            }
            for entry in entries {
                if !seen.insert(entry.iri.clone()) {
                    continue;
                }
                let checkpoint = decode_session_checkpoint(&entry.content)?;
                if checkpoint.task_iri == task_iri {
                    checkpoints.push(checkpoint);
                }
            }
        }
        Ok(checkpoints)
    }

    pub fn delete(&self, checkpoint_iri: &str) -> Result<(), CoreError> {
        if let Some(ref l0) = self.l0 {
            if l0.retrieve(checkpoint_iri)?.is_none() {
                return Err(CoreError::Internal {
                    message: format!("Checkpoint not found: {}", checkpoint_iri),
                });
            }
            l0.delete(checkpoint_iri)?;
        }
        {
            let mut task_cps = self.task_checkpoints.write();
            for iris in task_cps.values_mut() {
                iris.retain(|iri| iri != checkpoint_iri);
            }
        }
        Ok(())
    }

    pub fn checkpoint_count(&self) -> u64 {
        self.task_checkpoints
            .read()
            .values()
            .map(|v| v.len() as u64)
            .sum()
    }
}

/// Parse the phase label from a checkpoint name.
/// Examples: "start_DA" → "start_DA", "turn_CA_5" → "turn_CA_5", "finish_PA" → "finish_PA"
///       "step_complete_Do" → "step_complete_Do", "unknown_xxx" → "unknown"
pub fn parse_checkpoint_phase(name: &str) -> String {
    let known_prefixes = [
        "start_",
        "turn_",
        "finish_",
        "max_turns_",
        "force_end_",
        "step_complete_",
        "pre_dispatch_",
        "plan_created_",
    ];
    for prefix in &known_prefixes {
        if name.starts_with(prefix) {
            // Extract the role portion: "start_DA" → extract "DA" portion as phase
            // For turn_N_Role format: "turn_DA_5" → extract role between prefix and last _
            let rest = name.strip_prefix(prefix).unwrap_or("");
            if *prefix == "turn_" {
                // "turn_DA_5" → split by _, take first part
                if let Some(role) = rest.split('_').next() {
                    if matches!(
                        role,
                        "PA" | "DA" | "CA" | "AA" | "Plan" | "Do" | "Check" | "Act"
                    ) {
                        return format!("turn_{}", role);
                    }
                }
                return format!("turn_{}", rest);
            }
            return name.to_string();
        }
    }
    "unknown".to_string()
}

/// Infer which AgentRoles to skip during resume based on checkpoint name and current_role.
/// Returns a list of role strings, e.g. ["Plan", "Do"].
/// Rules:
///   - "start_<Role>" / "turn_<Role>_N" → all roles before this one are done, skip them
///   - "finish_<Role>" / "step_complete_<Role>" → this role is done, skip it
///   - If current_role is explicitly specified, it takes precedence
pub fn compute_skip_roles_from_phase(name: &str, current_role: Option<&str>) -> Vec<String> {
    // Role order
    let role_order = ["Plan", "Do", "Check", "Act"];
    let _alt_roles = ["PA", "DA", "CA", "AA"];
    let all_roles = ["Plan", "Do", "Check", "Act", "PA", "DA", "CA", "AA"];

    // Prefer current_role
    let active_role = current_role
        .and_then(|r| all_roles.iter().find(|ar| ar.eq_ignore_ascii_case(r)))
        .copied();

    // Extract role from name
    let name_role = {
        let mut found = None;
        for role in &all_roles {
            if name.contains(role) {
                found = Some(*role);
                break;
            }
        }
        found
    };

    let target_role = active_role.or(name_role);

    if let Some(role) = target_role {
        // Normalize role to canonical name
        let canonical = match role {
            "PA" => "Plan",
            "DA" => "Do",
            "CA" => "Check",
            "AA" => "Act",
            r => r,
        };

        let is_finish = name.starts_with("finish_") || name.starts_with("step_complete_");

        let mut skip = Vec::new();
        for r in &role_order {
            if *r == canonical {
                if is_finish {
                    skip.push(r.to_string());
                }
                break;
            }
            skip.push(r.to_string());
        }
        return skip;
    }

    // fallback: only skip Plan (backward compatible)
    vec!["Plan".to_string()]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_in_memory() {
        let manager = CheckpointManager::new();
        let checkpoint = manager
            .create(
                "iri://task/123",
                "test",
                r#"[{"@id":"iri://node/1"}]"#,
                r#"[{"role":"user"}]"#,
                r#"{"status":"running"}"#,
                &["important".to_string()],
            )
            .unwrap();
        assert!(checkpoint.checkpoint_iri.starts_with("iri://checkpoint/"));
        assert_eq!(checkpoint.task_iri, "iri://task/123");
    }

    #[test]
    fn test_list_empty() {
        let manager = CheckpointManager::new();
        let list = manager.list("iri://task/nonexistent", 10).unwrap();
        assert!(list.is_empty());
    }

    #[test]
    fn pdca_envelope_writes_and_reads_verified_claims_snapshot() {
        let dir = tempfile::TempDir::new().unwrap();
        let claims =
            crate::isolation::IsolationClaims::from_verified("acme", "project-1", "agent-7")
                .unwrap();
        let l0 = Arc::new(L0Store::open_for_claims(dir.path(), &claims).unwrap());
        let manager = CheckpointManager::with_persistence(l0);
        let tools = vec!["file_read".to_string(), "search".to_string()];

        let written = manager
            .write_pdca_envelope(
                "iri://task/123",
                crate::core::sa::PdcaStepKind::Check,
                Some(&claims),
                &tools,
            )
            .unwrap();
        let read = manager.read_pdca_envelope(&written.envelope_iri).unwrap();

        assert_eq!(read, written);
        assert_eq!(read.claims.tenant_id, "acme");
        assert_eq!(read.advertised_tools, tools);
    }

    #[test]
    fn pdca_envelopes_are_stored_in_the_verified_tenants_directory() {
        let dir = tempfile::TempDir::new().unwrap();
        let tenant_a =
            crate::isolation::IsolationClaims::from_verified("tenant-a", "project", "agent-a")
                .unwrap();
        let tenant_b =
            crate::isolation::IsolationClaims::from_verified("tenant-b", "project", "agent-b")
                .unwrap();
        let tenant_a_dir = dir.path().join("tenant-a");
        let tenant_b_dir = dir.path().join("tenant-b");

        assert!(!tenant_a_dir.exists());
        assert!(!tenant_b_dir.exists());

        let manager_a = CheckpointManager::with_persistence(Arc::new(
            L0Store::open_for_claims(dir.path(), &tenant_a).unwrap(),
        ));
        let envelope = manager_a
            .write_pdca_envelope(
                "iri://task/tenant-isolation",
                PdcaStepKind::Plan,
                Some(&tenant_a),
                &[],
            )
            .unwrap();

        let manager_b = CheckpointManager::with_persistence(Arc::new(
            L0Store::open_for_claims(dir.path(), &tenant_b).unwrap(),
        ));
        assert!(tenant_a_dir.join("l0.redb").exists());
        assert!(tenant_b_dir.join("l0.redb").exists());
        assert!(matches!(
            manager_b.read_pdca_envelope(&envelope.envelope_iri),
            Err(CoreError::Internal { .. })
        ));
    }

    #[test]
    fn pdca_envelope_refuses_missing_claims() {
        let dir = tempfile::TempDir::new().unwrap();
        let claims =
            crate::isolation::IsolationClaims::from_verified("acme", "project-1", "agent-7")
                .unwrap();
        let l0 = Arc::new(L0Store::open_for_claims(dir.path(), &claims).unwrap());
        let manager = CheckpointManager::with_persistence(l0);

        let error = manager
            .write_pdca_envelope(
                "iri://task/123",
                crate::core::sa::PdcaStepKind::Plan,
                None,
                &[],
            )
            .unwrap_err();

        assert!(matches!(error, CoreError::PermissionDenied { .. }));
    }

    #[test]
    fn pdca_resume_requires_matching_claims_and_skips_completed_write_step() {
        let dir = tempfile::TempDir::new().unwrap();
        let claims =
            crate::isolation::IsolationClaims::from_verified("acme", "project-1", "agent-7")
                .unwrap();
        let l0 = Arc::new(L0Store::open_for_claims(dir.path(), &claims).unwrap());
        let manager = CheckpointManager::with_persistence(l0);
        let task = "iri://task/resume-file-write";

        // First entry completes Plan and submits Do's file_write before an
        // interruption. Completion is recorded only after the submission.
        manager
            .write_pdca_envelope(task, PdcaStepKind::Plan, Some(&claims), &[])
            .unwrap();
        let mut file_write_submissions = 1;
        manager
            .write_pdca_envelope(task, PdcaStepKind::Do, Some(&claims), &[])
            .unwrap();

        // Re-entry uses the envelope state, so it starts at Check rather than
        // replaying Do and submitting the same file_write a second time.
        let resumed = manager
            .read_pdca_resume(task, Some(&claims))
            .unwrap()
            .unwrap();
        assert_eq!(resumed.last_successful.step, PdcaStepKind::Do);
        for step in [
            PdcaStepKind::Plan,
            PdcaStepKind::Do,
            PdcaStepKind::Check,
            PdcaStepKind::Act,
        ] {
            if resumed.completed_steps.contains(&step) {
                continue;
            }
            if step == PdcaStepKind::Do {
                file_write_submissions += 1;
            }
        }
        assert_eq!(file_write_submissions, 1);

        assert!(matches!(
            manager.read_pdca_resume(task, None),
            Err(CoreError::PermissionDenied { .. })
        ));
        let other_claims =
            crate::isolation::IsolationClaims::from_verified("other", "project-1", "agent-7")
                .unwrap();
        assert!(matches!(
            manager.read_pdca_resume(task, Some(&other_claims)),
            Err(CoreError::PermissionDenied { .. })
        ));
    }

    #[test]
    fn pdca_envelope_does_not_use_plan_tools_allowed_as_advertisement() {
        let dir = tempfile::TempDir::new().unwrap();
        let claims =
            crate::isolation::IsolationClaims::from_verified("acme", "project-1", "agent-7")
                .unwrap();
        let l0 = Arc::new(L0Store::open_for_claims(dir.path(), &claims).unwrap());
        let manager = CheckpointManager::with_persistence(l0);
        let plan_step = crate::core::sa::PlanStep {
            step_id: "plan".to_string(),
            role: crate::core::agent_instance::AgentRole::Plan,
            objective: "Plan the task".to_string(),
            expected_output: String::new(),
            dependencies: Vec::new(),
            tools_allowed: vec!["file_write".to_string()],
            success_criteria: String::new(),
        };

        let envelope = manager
            .write_pdca_envelope(
                "iri://task/123",
                crate::core::sa::PdcaStepKind::from(plan_step.role),
                Some(&claims),
                &[],
            )
            .unwrap();

        assert!(!plan_step.tools_allowed.is_empty());
        assert!(envelope.advertised_tools.is_empty());
    }

    #[test]
    fn test_list_via_l0_scan_cross_process() {
        use crate::memory::l0_store::L0Store;
        use std::sync::Arc;

        let dir = tempfile::TempDir::new().unwrap();
        let claims =
            crate::isolation::IsolationClaims::from_verified("acme", "project-1", "agent-7")
                .unwrap();
        let l0 = Arc::new(L0Store::open_for_claims(dir.path(), &claims).unwrap());
        let mgr = CheckpointManager::with_persistence(l0.clone());

        // Create checkpoint (simulating running in a previous process)
        mgr.create(
            "iri://task/abc-123",
            "finish_DA",
            "[]",
            r#"[{"role":"user","content":"hello"}]"#,
            r#"{"turn":3}"#,
            &["DA".to_string()],
        )
        .unwrap();

        // New CheckpointManager (simulating cross-process: new instance, empty memory index)
        let mgr2 = CheckpointManager::with_persistence(l0.clone());

        // restore_latest must find the checkpoint (fallback via scan_iri_prefix)
        let cp = mgr2.restore_latest("iri://task/abc-123").unwrap();
        assert!(cp.is_some(), "cross-process recovery must find checkpoint");
        assert_eq!(cp.unwrap().task_iri, "iri://task/abc-123");

        // list must also find it
        let list = mgr2.list("iri://task/abc-123", 10).unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].name, "finish_DA");
    }

    #[test]
    fn restarted_manager_does_not_overwrite_an_existing_checkpoint() {
        let dir = tempfile::TempDir::new().unwrap();
        let claims =
            crate::isolation::IsolationClaims::from_verified("acme", "project-1", "agent-7")
                .unwrap();
        let l0 = Arc::new(L0Store::open_for_claims(dir.path(), &claims).unwrap());
        let task = "iri://task/restart-checkpoint";
        let first = CheckpointManager::with_persistence(l0.clone());
        let original = first
            .create(task, "finish_DA", "[]", r#"[{"role":"user"}]"#, "{}", &[])
            .unwrap();

        let restarted = CheckpointManager::with_persistence(l0.clone());
        let later = restarted
            .create(
                task,
                "start_CA",
                "[]",
                r#"[{"role":"assistant"}]"#,
                "{}",
                &[],
            )
            .unwrap();

        assert_ne!(original.checkpoint_iri, later.checkpoint_iri);
        let cold = CheckpointManager::with_persistence(l0);
        let latest = cold.restore_latest(task).unwrap().unwrap();
        assert_eq!(latest.name, "start_CA");
        assert_eq!(
            cold.restore(&original.checkpoint_iri).unwrap().name,
            "finish_DA"
        );
        assert_eq!(cold.list(task, 10).unwrap().len(), 2);
    }

    #[test]
    fn pdca_envelopes_do_not_hide_a_session_checkpoint() {
        let dir = tempfile::TempDir::new().unwrap();
        let claims =
            crate::isolation::IsolationClaims::from_verified("acme", "project-1", "agent-7")
                .unwrap();
        let l0 = Arc::new(L0Store::open_for_claims(dir.path(), &claims).unwrap());
        let task = "iri://task/pdca-and-session";
        let manager = CheckpointManager::with_persistence(l0.clone());
        for step in [PdcaStepKind::Plan, PdcaStepKind::Do, PdcaStepKind::Check] {
            manager
                .write_pdca_envelope(task, step, Some(&claims), &[])
                .unwrap();
        }
        manager
            .create(task, "finish_DA", "[]", "[]", "{}", &[])
            .unwrap();

        let cold = CheckpointManager::with_persistence(l0);
        let latest = cold.restore_latest(task).unwrap().unwrap();
        assert_eq!(latest.name, "finish_DA");
    }

    #[test]
    fn session_checkpoint_task_segment_is_a_single_escaped_path_segment() {
        let manager = CheckpointManager::new();
        let checkpoint = manager
            .create(
                "iri://task/team/job?x#y z",
                "finish_DA",
                "[]",
                "[]",
                "{}",
                &[],
            )
            .unwrap();
        let rest = checkpoint
            .checkpoint_iri
            .strip_prefix("iri://checkpoint/")
            .unwrap();
        let mut parts = rest.split('/');
        let task_segment = parts.next().unwrap();
        assert_eq!(parts.next(), Some("cp"));
        let id = parts.next().unwrap();
        assert!(uuid::Uuid::parse_str(id).is_ok());
        assert!(parts.next().is_none());
        assert!(!task_segment.contains('/'));
        assert!(task_segment.contains("%2F"));
        assert!(task_segment.contains("%3F"));
        assert!(task_segment.contains("%23"));
        assert!(task_segment.contains("%20"));
    }

    fn checkpoint_record(
        iri: &str,
        task: &str,
        name: &str,
        created_at: Timestamp,
    ) -> CheckpointData {
        CheckpointData {
            checkpoint_iri: iri.to_string(),
            task_iri: task.to_string(),
            name: name.to_string(),
            node_count: 0,
            total_size_bytes: 0,
            created_at,
            tags: Vec::new(),
            nodes_json: "[]".to_string(),
            session_messages_json: "[]".to_string(),
            agent_state_json: "{}".to_string(),
            current_role: None,
            five_w2h_json: None,
            prev_summary: None,
            cycle_state_json: None,
            completed_nodes_json: None,
            pending_approvals_json: None,
            supplement_json: None,
            tool_error_json: None,
            action_tracker_json: None,
            perception_anomaly_json: None,
        }
    }

    fn open_persisted(dir: &std::path::Path) -> (Arc<L0Store>, CheckpointManager) {
        let claims =
            crate::isolation::IsolationClaims::from_verified("acme", "project-1", "agent-7")
                .unwrap();
        let l0 = Arc::new(L0Store::open_for_claims(dir, &claims).unwrap());
        let manager = CheckpointManager::with_persistence(l0.clone());
        (l0, manager)
    }

    /// Legacy `seq_` and `cp/{uuid}` are both eligible. The later `created_at`
    /// wins; equal timestamps prefer `cp/{uuid}`.
    #[test]
    fn restore_latest_prefers_newer_record_across_seq_and_cp_forms() {
        let dir = tempfile::TempDir::new().unwrap();
        let (l0, manager) = open_persisted(dir.path());
        let task = "iri://task/mixed-history";
        let older = Timestamp::now() - jiff::SignedDuration::from_secs(30);
        let newer = older + jiff::SignedDuration::from_secs(10);
        let raw = raw_task_path(task);
        let seq_iri = format!("iri://checkpoint/{raw}/seq_0");
        let legacy_cp_iri = format!(
            "iri://checkpoint/{raw}/cp/{}",
            uuid::Uuid::new_v4().hyphenated()
        );
        l0.store(
            &seq_iri,
            &serde_json::to_string(&checkpoint_record(&seq_iri, task, "seq-older", older)).unwrap(),
        )
        .unwrap();
        l0.store(
            &legacy_cp_iri,
            &serde_json::to_string(&checkpoint_record(&legacy_cp_iri, task, "cp-newer", newer))
                .unwrap(),
        )
        .unwrap();

        let latest = manager.restore_latest(task).unwrap().unwrap();
        assert_eq!(latest.name, "cp-newer");

        let even_newer = newer + jiff::SignedDuration::from_secs(10);
        l0.store(
            &seq_iri,
            &serde_json::to_string(&checkpoint_record(&seq_iri, task, "seq-newest", even_newer))
                .unwrap(),
        )
        .unwrap();
        let latest = manager.restore_latest(task).unwrap().unwrap();
        assert_eq!(
            latest.name, "seq-newest",
            "a later seq_ record still wins over an older cp record"
        );

        l0.store(
            &legacy_cp_iri,
            &serde_json::to_string(&checkpoint_record(
                &legacy_cp_iri,
                task,
                "cp-tied",
                even_newer,
            ))
            .unwrap(),
        )
        .unwrap();
        let latest = manager.restore_latest(task).unwrap().unwrap();
        assert_eq!(
            latest.name, "cp-tied",
            "equal created_at prefers the cp/{{uuid}} record"
        );
    }

    #[test]
    fn restore_latest_errors_when_a_session_record_does_not_deserialize() {
        let dir = tempfile::TempDir::new().unwrap();
        let (l0, manager) = open_persisted(dir.path());
        let task = "iri://task/corrupt-checkpoint";
        let written = manager
            .create(task, "finish_DA", "[]", "[]", "{}", &[])
            .unwrap();
        l0.store(&written.checkpoint_iri, "not-json").unwrap();

        let restore_error = manager.restore_latest(task).unwrap_err();
        assert!(matches!(restore_error, CoreError::StorageError { .. }));
        assert!(restore_error
            .to_string()
            .contains("invalid session checkpoint"));
        let list_error = manager.list(task, 10).unwrap_err();
        assert!(matches!(list_error, CoreError::StorageError { .. }));

        let cold = CheckpointManager::with_persistence(l0);
        assert!(matches!(
            cold.restore_latest(task),
            Err(CoreError::StorageError { .. })
        ));
        assert!(matches!(
            cold.list(task, 10),
            Err(CoreError::StorageError { .. })
        ));
    }

    #[test]
    fn restore_latest_errors_when_session_history_exceeds_the_scan_budget() {
        let dir = tempfile::TempDir::new().unwrap();
        let (l0, manager) = open_persisted(dir.path());
        let task = "iri://task/over-budget";
        manager
            .create(task, "finish_DA", "[]", "[]", "{}", &[])
            .unwrap();
        let raw = raw_task_path(task);
        for index in 0..=SESSION_CHECKPOINT_SCAN_BUDGET {
            l0.store(&format!("iri://checkpoint/{raw}/seq_{index}"), "x")
                .unwrap();
        }

        let restore_error = manager.restore_latest(task).unwrap_err();
        assert!(matches!(restore_error, CoreError::StorageError { .. }));
        assert!(restore_error.to_string().contains("scan budget"));
        let cold = CheckpointManager::with_persistence(l0);
        assert!(matches!(
            cold.list(task, 10),
            Err(CoreError::StorageError { .. })
        ));
    }

    #[test]
    fn test_parse_checkpoint_phase() {
        assert_eq!(parse_checkpoint_phase("start_DA"), "start_DA");
        assert_eq!(parse_checkpoint_phase("turn_DA_5"), "turn_DA");
        assert_eq!(parse_checkpoint_phase("finish_CA"), "finish_CA");
        assert_eq!(
            parse_checkpoint_phase("step_complete_Do"),
            "step_complete_Do"
        );
        assert_eq!(parse_checkpoint_phase("max_turns_Plan"), "max_turns_Plan");
        assert_eq!(parse_checkpoint_phase("force_end_Act"), "force_end_Act");
        assert_eq!(parse_checkpoint_phase("unknown_xxx"), "unknown");
    }

    #[test]
    fn test_compute_skip_roles_no_current_role() {
        // finish_DA → Plan and Do are done, DA itself is done → skip Plan + Do + DA
        let roles = compute_skip_roles_from_phase("finish_DA", None);
        assert!(roles.contains(&"Plan".to_string()));
        assert!(roles.contains(&"Do".to_string()));
        assert!(!roles.contains(&"Check".to_string()));

        // start_DA → Plan is done (DA is starting), skip Plan only
        let roles = compute_skip_roles_from_phase("start_DA", None);
        assert!(roles.contains(&"Plan".to_string()));
        assert!(!roles.contains(&"Do".to_string()));

        // step_complete_CA → Plan, Do, Check all done
        let roles = compute_skip_roles_from_phase("step_complete_CA", None);
        assert!(roles.contains(&"Plan".to_string()));
        assert!(roles.contains(&"Do".to_string()));
        assert!(roles.contains(&"Check".to_string()));
        assert!(!roles.contains(&"Act".to_string()));

        // turn_DA_5 → Plan is done (DA in progress), skip Plan only
        let roles = compute_skip_roles_from_phase("turn_DA_5", None);
        assert!(roles.contains(&"Plan".to_string()));
        assert!(!roles.contains(&"Do".to_string()));
    }

    #[test]
    fn test_compute_skip_roles_with_current_role() {
        // current_role overrides name
        let roles = compute_skip_roles_from_phase("start_DA", Some("Check"));
        assert!(roles.contains(&"Plan".to_string()));
        assert!(roles.contains(&"Do".to_string()));
        assert!(!roles.contains(&"Check".to_string()));

        // finish_Check with current_role=Check → skip Plan, Do, Check
        let roles = compute_skip_roles_from_phase("finish_Check", Some("Check"));
        assert!(roles.contains(&"Plan".to_string()));
        assert!(roles.contains(&"Do".to_string()));
        assert!(roles.contains(&"Check".to_string()));
        assert!(!roles.contains(&"Act".to_string()));
    }

    #[test]
    fn test_create_ext_roundtrip() {
        let manager = CheckpointManager::new();
        let cp = manager
            .create_ext(
                "iri://task/roundtrip",
                "step_complete_DA",
                "[]",
                "[]",
                r#"{"turn":5}"#,
                &["DA".to_string(), "step_complete".to_string()],
                Some("DA"),
                Some(r#"{"what":"test"}"#),
                Some("prev summary here"),
                Some(r#"{"phase":"Executing"}"#),
                Some(r#"{"node1":{"status":"ok"}}"#),
                Some(r#"{"approval1":true}"#),
                None,
                Some(r#"{"bash":3}"#),
                Some(r#"[]"#),
                None,
            )
            .unwrap();

        assert_eq!(cp.name, "step_complete_DA");
        assert_eq!(cp.current_role.as_deref(), Some("DA"));
        assert_eq!(cp.prev_summary.as_deref(), Some("prev summary here"));
        assert_eq!(cp.tool_error_json.as_deref(), Some(r#"{"bash":3}"#));
    }

    #[test]
    fn checkpoint_history_redacts_secrets_before_persist() {
        let manager = CheckpointManager::new();
        let checkpoint = manager
            .create(
                "iri://task/secret-history",
                "secret",
                "[]",
                r#"[{"role":"user","content":"please rotate the token"},{"role":"tool","api_key":"should-not-persist"}]"#,
                r#"{"status":"running"}"#,
                &[],
            )
            .unwrap();
        assert!(checkpoint
            .session_messages_json
            .contains("please rotate the token"));
        assert!(!checkpoint
            .session_messages_json
            .contains("should-not-persist"));
        assert!(checkpoint.session_messages_json.contains("[REDACTED]"));
    }
}
