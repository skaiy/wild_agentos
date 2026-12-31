//! Proposal lifecycle: branch, preview, policy, apply, revert, time-travel.

use std::sync::Arc;

use base64::Engine;

use dashmap::DashMap;
use once_cell::sync::Lazy;
use oxigraph::store::Store;
use parking_lot::Mutex;

use crate::api::http::ontology_guardrails;
use crate::isolation::IsolationClaims;
use crate::knowledge_graph::ontology_layer::OntologyDefinition;
use crate::knowledge_graph::ontology_store::OntologyStore;
use crate::knowledge_graph::provenance;
use crate::knowledge_graph::store::KnowledgeGraphStore;

use super::effects::{self, EXECUTABLE_ACTIONS};
use super::error::PreviewError;
use super::graph;
use super::preview;
use super::types::{
    ApplyPolicy, JournalEntry, ProposalRecord, ProposalStatus, ProposeRequest, ReplayReport,
    TimeTravelState,
};
use super::view;

const ONT_DOMAIN: &str = "ev-repair";
/// Tenant control-plane role required to approve a proposal.
pub const APPROVER_ROLE: &str = "DA";

#[cfg(test)]
thread_local! {
    static FAIL_NEXT_AUDIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_SAVE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_DROP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(crate) fn fail_next_audit_for_test() {
    FAIL_NEXT_AUDIT.with(|flag| flag.set(true));
}

#[cfg(test)]
pub(crate) fn fail_next_save_for_test() {
    FAIL_NEXT_SAVE.with(|flag| flag.set(true));
}

#[cfg(test)]
pub(crate) fn fail_next_drop_for_test() {
    FAIL_NEXT_DROP.with(|flag| flag.set(true));
}

/// Process-local proposal locks. They do not coordinate writers that share a
/// store from another process.
static SCOPE_LOCKS: Lazy<DashMap<String, Arc<Mutex<()>>>> = Lazy::new(DashMap::new);

/// Claims-scoped engine over a shared Oxigraph store.
pub struct ActionPreviewEngine {
    store: Arc<Store>,
}

impl ActionPreviewEngine {
    pub fn new(store: Arc<Store>) -> Self {
        Self { store }
    }

    pub fn propose(
        &self,
        claims: &IsolationClaims,
        request: ProposeRequest,
    ) -> Result<ProposalRecord, PreviewError> {
        let lock = scope_mutex(claims);
        let _guard = lock.lock();
        let ontology = self.load_ontology()?;
        let action = ontology
            .action_types
            .iter()
            .find(|action| action.id == request.action_id)
            .cloned()
            .ok_or_else(|| {
                PreviewError::NotFound(format!("unknown action type {}", request.action_id))
            })?;
        if !EXECUTABLE_ACTIONS.contains(&request.action_id.as_str()) {
            return Err(PreviewError::Unprocessable(format!(
                "action {} is declared but not executable",
                action.label
            )));
        }
        for param in &action.parameters {
            if param.required
                && request
                    .params
                    .get(&param.name)
                    .and_then(|value| match value {
                        serde_json::Value::String(text) if !text.trim().is_empty() => {
                            Some(text.as_str())
                        }
                        serde_json::Value::Number(_) => Some("n"),
                        _ => None,
                    })
                    .is_none()
            {
                return Err(PreviewError::InvalidRequest(format!(
                    "missing required parameter {}",
                    param.name
                )));
            }
        }

        let proposal_id = uuid::Uuid::new_v4().simple().to_string();
        let production = graph::production_graph(claims)?;
        let branch = graph::branch_graph(claims, &proposal_id)?;
        graph::copy_graph(&self.store, &production, &branch)?;

        let now = timestamp();
        let built = match effects::build_effects(&self.store, &branch, &request, &now) {
            Ok(built) => built,
            Err(error) => {
                let _ = graph::drop_graph(&self.store, &branch);
                return Err(error);
            }
        };
        for statement in &built.statements {
            if let Err(error) = graph::update_graph(&self.store, &branch, statement) {
                let _ = graph::drop_graph(&self.store, &branch);
                return Err(error);
            }
        }

        let before = graph::list_triples(&self.store, &production)?;
        let after = graph::list_triples(&self.store, &branch)?;
        let change_set = graph::diff_triples(&before, &after);
        let guardrails = ontology_guardrails::effective_config(&ontology, &action)
            .map_err(PreviewError::InvalidRequest)?;
        let preview = preview::compute_preview(preview::PreviewInput {
            store: &self.store,
            claims,
            ontology: &ontology,
            action: &action,
            request: &request,
            before: &before,
            after: &after,
            change_set: &change_set,
            guardrails: &guardrails,
            policy_high_risk: ontology_guardrails::is_high_risk(&guardrails),
            branch: &branch,
        })?;

        if !preview.guardrail_violations.is_empty()
            || preview.permissions.iter().any(|check| !check.allowed)
            || preview
                .submission_criteria
                .iter()
                .any(|check| !check.passed)
        {
            let _ = graph::drop_graph(&self.store, &branch);
            return Err(PreviewError::Unprocessable(format!(
                "preview checks failed: {}",
                preview
                    .guardrail_violations
                    .iter()
                    .cloned()
                    .chain(
                        preview
                            .submission_criteria
                            .iter()
                            .filter(|item| !item.passed)
                            .map(|item| item.message.clone())
                    )
                    .collect::<Vec<_>>()
                    .join("; ")
            )));
        }

        let mut record = ProposalRecord {
            proposal_id: proposal_id.clone(),
            action_id: request.action_id.clone(),
            actor_id: claims.actor_id().to_string(),
            tenant_id: claims.tenant_id().to_string(),
            project_id: claims.project_id().to_string(),
            target: request.target.clone(),
            params: request.params.clone(),
            policy: request.policy,
            status: ProposalStatus::Previewed,
            created_at: now,
            decided_at: None,
            decided_by: None,
            closed_by: None,
            closed_at: None,
            close_kind: None,
            close_reason: None,
            reverted_by: None,
            reverted_at: None,
            branch_graph: branch,
            base_fingerprint: graph::fingerprint_subjects(&before, &change_set.touched_subjects()),
            statements: built
                .statements
                .iter()
                .map(|statement| statement.sparql())
                .collect(),
            result_meta: built.result_meta,
            preview,
            result_handle: view::PreviewResultHandle {
                kind: "ontology_action_preview".into(),
                proposal_id: proposal_id.clone(),
                status: "previewed".into(),
                view: view::ViewNode::new("page")?,
            },
            applied_seq: None,
            audit_id: None,
        };
        record.result_handle = view::render_preview(&record)?;

        let auto_apply = request.policy == ApplyPolicy::Auto && !approval_required(&record);
        if request.policy == ApplyPolicy::PreviewOnly || !auto_apply {
            record.status = if approval_required(&record) {
                ProposalStatus::PendingApproval
            } else {
                ProposalStatus::Previewed
            };
            record.result_handle = view::render_preview(&record)?;
            record.audit_id = self.audit_best_effort(claims, &record, "previewed")?;
            self.save_proposal(claims, &record)?;
            return Ok(record);
        }

        self.save_proposal(claims, &record)?;
        self.apply_locked(claims, record)
    }

    pub fn get(
        &self,
        claims: &IsolationClaims,
        proposal_id: &str,
    ) -> Result<ProposalRecord, PreviewError> {
        self.load_proposal(claims, proposal_id)
    }

    pub fn list(&self, claims: &IsolationClaims) -> Result<Vec<ProposalRecord>, PreviewError> {
        let graph = graph::proposal_graph(claims)?;
        let rows = graph::read_json_records(&self.store, &graph, graph::proposal_predicate())?;
        let mut records = Vec::new();
        for row in rows {
            let record: ProposalRecord = serde_json::from_str(&row).map_err(|error| {
                PreviewError::Storage(format!("proposal record is corrupt: {error}"))
            })?;
            records.push(record);
        }
        records.sort_by(|a, b| a.created_at.cmp(&b.created_at));
        Ok(records)
    }

    pub fn approve(
        &self,
        claims: &IsolationClaims,
        proposal_id: &str,
        roles: &[String],
    ) -> Result<ProposalRecord, PreviewError> {
        let lock = scope_mutex(claims);
        let _guard = lock.lock();
        let mut record = self.load_proposal(claims, proposal_id)?;
        if record.status != ProposalStatus::PendingApproval
            && record.status != ProposalStatus::Previewed
        {
            return Err(PreviewError::Conflict(format!(
                "proposal {} is not awaiting approval",
                proposal_id
            )));
        }
        require_approver_role(roles)?;
        if record.actor_id == claims.actor_id() {
            return Err(PreviewError::Forbidden(
                "a proposal cannot be approved by the proposing actor".into(),
            ));
        }
        record.status = ProposalStatus::Approved;
        record.decided_by = Some(claims.actor_id().to_string());
        record.decided_at = Some(timestamp());
        record.result_handle = view::render_preview(&record)?;
        record.audit_id = Some(self.audit(claims, &record, "approved")?);
        self.save_proposal(claims, &record)?;
        Ok(record)
    }

    pub fn reject(
        &self,
        claims: &IsolationClaims,
        proposal_id: &str,
        roles: &[String],
        reason: Option<&str>,
    ) -> Result<ProposalRecord, PreviewError> {
        let lock = scope_mutex(claims);
        let _guard = lock.lock();
        let mut record = self.load_proposal(claims, proposal_id)?;
        if !matches!(
            record.status,
            ProposalStatus::PendingApproval | ProposalStatus::Previewed | ProposalStatus::Approved
        ) {
            return Err(PreviewError::Conflict(format!(
                "proposal {} cannot be rejected from its current status",
                proposal_id
            )));
        }
        require_reject_authority(&record, claims, roles)?;
        if let Some(reason) = reason {
            if reason_looks_sensitive(reason) {
                return Err(PreviewError::InvalidRequest(
                    "reject reason looks like a secret".into(),
                ));
            }
        }
        let withdrawn = record.actor_id == claims.actor_id();
        let close_kind = if withdrawn { "withdrawn" } else { "rejected" };
        let original = record.clone();
        record.status = if withdrawn {
            ProposalStatus::Withdrawn
        } else {
            ProposalStatus::Rejected
        };
        record.closed_by = Some(claims.actor_id().to_string());
        record.closed_at = Some(timestamp());
        record.close_kind = Some(close_kind.to_string());
        record.close_reason = reason.map(str::to_string);
        record.result_handle = view::render_preview(&record)?;
        // Audit is append-only. A later failure does not delete a written record.
        record.audit_id = Some(self.audit(claims, &record, close_kind)?);
        self.save_proposal(claims, &record)?;
        if let Err(error) = self.drop_branch(&record.branch_graph) {
            let _ = self.save_proposal(claims, &original);
            return Err(error);
        }
        Ok(record)
    }

    fn drop_branch(&self, branch_graph: &str) -> Result<(), PreviewError> {
        #[cfg(test)]
        if FAIL_NEXT_DROP.with(|flag| flag.replace(false)) {
            return Err(PreviewError::Storage("graph drop failed".into()));
        }
        graph::drop_graph(&self.store, branch_graph)
    }

    pub fn apply(
        &self,
        claims: &IsolationClaims,
        proposal_id: &str,
    ) -> Result<ProposalRecord, PreviewError> {
        let lock = scope_mutex(claims);
        let _guard = lock.lock();
        let record = self.load_proposal(claims, proposal_id)?;
        if approval_required(&record) {
            if record.status != ProposalStatus::Approved {
                return Err(PreviewError::Conflict(
                    "proposal requires approval before apply".into(),
                ));
            }
            match record.decided_by.as_deref() {
                Some(approver) if approver != record.actor_id => {}
                _ => {
                    return Err(PreviewError::Forbidden(
                        "approval-required proposals need a different approver before apply".into(),
                    ));
                }
            }
        } else if record.status != ProposalStatus::Previewed
            && record.status != ProposalStatus::Approved
        {
            return Err(PreviewError::Conflict(
                "only a previewed proposal can be applied".into(),
            ));
        }
        self.apply_locked(claims, record)
    }

    pub fn revert(
        &self,
        claims: &IsolationClaims,
        proposal_id: &str,
    ) -> Result<ProposalRecord, PreviewError> {
        let lock = scope_mutex(claims);
        let _guard = lock.lock();
        let mut record = self.load_proposal(claims, proposal_id)?;
        if record.status != ProposalStatus::Applied {
            return Err(PreviewError::Conflict(
                "only an applied proposal can be reverted".into(),
            ));
        }
        let production = graph::production_graph(claims)?;
        let current = graph::list_triples(&self.store, &production)?;
        let expected_after = apply_changeset_in_memory(
            &self.pre_state_triples(claims, &record)?,
            &record.preview.change_set,
        );
        if graph::fingerprint_subjects(&current, &record.preview.change_set.touched_subjects())
            != graph::fingerprint_subjects(
                &expected_after,
                &record.preview.change_set.touched_subjects(),
            )
        {
            record.status = ProposalStatus::Conflicted;
            self.save_proposal(claims, &record)?;
            return Err(PreviewError::Conflict(
                "production state no longer matches the applied proposal; revert refused".into(),
            ));
        }
        let original = record.clone();
        let inverse = record.preview.change_set.inverse();
        graph::apply_changeset(&self.store, &production, &inverse)?;
        let mut journal_written = false;
        let mut revert_seq = None;
        let bookkeeping = (|| {
            let seq = self.next_seq(claims)?;
            revert_seq = Some(seq);
            self.write_snapshot(claims, &format!("after{seq}"))?;
            self.append_journal(
                claims,
                JournalEntry {
                    seq,
                    proposal_id: record.proposal_id.clone(),
                    kind: "revert".into(),
                    actor_id: claims.actor_id().to_string(),
                    timestamp: timestamp(),
                    change_set: inverse.clone(),
                },
            )?;
            journal_written = true;
            record.status = ProposalStatus::Reverted;
            record.reverted_by = Some(claims.actor_id().to_string());
            record.reverted_at = Some(timestamp());
            record.result_handle = view::render_preview(&record)?;
            record.audit_id = Some(self.audit(claims, &record, "reverted")?);
            self.save_proposal(claims, &record)?;
            Ok(record.clone())
        })();
        match bookkeeping {
            Ok(reverted) => Ok(reverted),
            Err(error) => {
                let rollback =
                    graph::apply_changeset(&self.store, &production, &original.preview.change_set);
                if let Some(seq) = revert_seq {
                    let _ = graph::drop_graph(
                        &self.store,
                        &graph::snapshot_graph(claims, &format!("after{seq}"))?,
                    );
                    if journal_written {
                        let _ = graph::delete_json_record(
                            &self.store,
                            &graph::journal_graph(claims)?,
                            &graph::journal_subject(seq),
                            graph::journal_predicate(),
                        );
                    }
                }
                let _ = self.save_proposal(claims, &original);
                if let Err(rollback) = rollback {
                    return Err(PreviewError::Storage(format!(
                        "revert bookkeeping failed ({error}); production rollback also failed ({rollback})"
                    )));
                }
                Err(error)
            }
        }
    }

    pub fn state_at(
        &self,
        claims: &IsolationClaims,
        proposal_id: &str,
    ) -> Result<TimeTravelState, PreviewError> {
        let record = self.load_proposal(claims, proposal_id)?;
        let seq = record.applied_seq.ok_or_else(|| {
            PreviewError::Conflict("time-travel requires an applied proposal".into())
        })?;
        let snapshot = graph::snapshot_graph(claims, &format!("after{seq}"))?;
        let triples = graph::list_triples(&self.store, &snapshot)?;
        Ok(TimeTravelState {
            proposal_id: proposal_id.to_string(),
            applied_seq: seq,
            triple_count: triples.len(),
            triples,
        })
    }

    pub fn replay(
        &self,
        claims: &IsolationClaims,
        proposal_id: &str,
    ) -> Result<ReplayReport, PreviewError> {
        let record = self.load_proposal(claims, proposal_id)?;
        if record.applied_seq.is_none() && record.status != ProposalStatus::Reverted {
            return Err(PreviewError::Conflict(
                "replay requires a proposal that was applied".into(),
            ));
        }
        let pre = self.pre_state_triples(claims, &record)?;
        let replay_id = format!("replay{proposal_id}");
        let replay_graph = graph::snapshot_graph(claims, &replay_id)?;
        graph::drop_graph(&self.store, &replay_graph)?;
        let before_snapshot = graph::snapshot_graph(
            claims,
            &format!("before{}", record.applied_seq.unwrap_or(0)),
        )?;
        graph::copy_graph(&self.store, &before_snapshot, &replay_graph)?;
        for sparql in &record.statements {
            let update = sparql_to_update(sparql)?;
            graph::update_graph(&self.store, &replay_graph, &update)?;
        }
        let replayed_after = graph::list_triples(&self.store, &replay_graph)?;
        let replayed = graph::diff_triples(&pre, &replayed_after);
        graph::drop_graph(&self.store, &replay_graph)?;

        let matched = replayed == record.preview.change_set;
        Ok(ReplayReport {
            proposal_id: proposal_id.to_string(),
            matched,
            recorded: record.preview.change_set.clone(),
            replayed,
            explanation: if matched {
                "Replaying the stored action statements against the pre-apply snapshot reproduced the recorded object, property, and link diff.".into()
            } else {
                "Replay diverged from the recorded diff; the pre-apply snapshot or stored statements no longer match.".into()
            },
        })
    }

    fn apply_locked(
        &self,
        claims: &IsolationClaims,
        mut record: ProposalRecord,
    ) -> Result<ProposalRecord, PreviewError> {
        let production = graph::production_graph(claims)?;
        let current = graph::list_triples(&self.store, &production)?;
        let current_fp =
            graph::fingerprint_subjects(&current, &record.preview.change_set.touched_subjects());
        if current_fp != record.base_fingerprint {
            record.status = ProposalStatus::Conflicted;
            record.result_handle = view::render_preview(&record)?;
            record.audit_id = Some(self.audit(claims, &record, "conflicted")?);
            self.save_proposal(claims, &record)?;
            let _ = graph::drop_graph(&self.store, &record.branch_graph);
            return Err(PreviewError::Conflict(
                "another change touched the same objects after this proposal was previewed".into(),
            ));
        }

        let seq = self.next_seq(claims)?;
        self.write_snapshot(claims, &format!("before{seq}"))?;
        graph::apply_changeset(&self.store, &production, &record.preview.change_set)?;
        let mut journal_written = false;
        let bookkeeping = (|| {
            self.write_snapshot(claims, &format!("after{seq}"))?;
            self.append_journal(
                claims,
                JournalEntry {
                    seq,
                    proposal_id: record.proposal_id.clone(),
                    kind: "apply".into(),
                    actor_id: claims.actor_id().to_string(),
                    timestamp: timestamp(),
                    change_set: record.preview.change_set.clone(),
                },
            )?;
            journal_written = true;
            graph::drop_graph(&self.store, &record.branch_graph)?;
            record.status = ProposalStatus::Applied;
            record.applied_seq = Some(seq);
            record.decided_at = Some(timestamp());
            if record.decided_by.is_none() {
                record.decided_by = Some(claims.actor_id().to_string());
            }
            record.preview.production_unchanged = false;
            record.result_handle = view::render_preview(&record)?;
            record.audit_id = Some(self.audit(claims, &record, "applied")?);
            self.save_proposal(claims, &record)?;
            Ok(record.clone())
        })();
        match bookkeeping {
            Ok(applied) => Ok(applied),
            Err(error) => {
                let rollback = graph::apply_changeset(
                    &self.store,
                    &production,
                    &record.preview.change_set.inverse(),
                );
                let _ = graph::drop_graph(
                    &self.store,
                    &graph::snapshot_graph(claims, &format!("after{seq}"))?,
                );
                if journal_written {
                    let _ = graph::delete_json_record(
                        &self.store,
                        &graph::journal_graph(claims)?,
                        &graph::journal_subject(seq),
                        graph::journal_predicate(),
                    );
                }
                if let Err(rollback) = rollback {
                    return Err(PreviewError::Storage(format!(
                        "apply bookkeeping failed ({error}); production rollback also failed ({rollback})"
                    )));
                }
                Err(error)
            }
        }
    }

    fn load_ontology(&self) -> Result<OntologyDefinition, PreviewError> {
        let store =
            OntologyStore::with_shared_store(self.store.clone()).map_err(PreviewError::Storage)?;
        store
            .ensure_seeded(ONT_DOMAIN)
            .map_err(PreviewError::Storage)?;
        store
            .load_definition(ONT_DOMAIN)
            .map_err(PreviewError::Storage)
    }

    fn save_proposal(
        &self,
        claims: &IsolationClaims,
        record: &ProposalRecord,
    ) -> Result<(), PreviewError> {
        #[cfg(test)]
        if FAIL_NEXT_SAVE.with(|flag| flag.replace(false)) {
            return Err(PreviewError::Storage("proposal save failed".into()));
        }
        let json = serde_json::to_string(record).map_err(|error| {
            PreviewError::Storage(format!("proposal serialize failed: {error}"))
        })?;
        graph::write_json_record(
            &self.store,
            &graph::proposal_graph(claims)?,
            &graph::proposal_subject(&record.proposal_id),
            graph::proposal_predicate(),
            &json,
        )
    }

    fn load_proposal(
        &self,
        claims: &IsolationClaims,
        proposal_id: &str,
    ) -> Result<ProposalRecord, PreviewError> {
        graph::validate_opaque_id(proposal_id, "proposal identifier")?;
        self.list(claims)?
            .into_iter()
            .find(|record| record.proposal_id == proposal_id)
            .ok_or_else(|| PreviewError::NotFound("proposal not found".into()))
    }

    fn next_seq(&self, claims: &IsolationClaims) -> Result<u64, PreviewError> {
        Ok(self.load_journal(claims)?.len() as u64 + 1)
    }

    fn load_journal(&self, claims: &IsolationClaims) -> Result<Vec<JournalEntry>, PreviewError> {
        let rows = graph::read_json_records(
            &self.store,
            &graph::journal_graph(claims)?,
            graph::journal_predicate(),
        )?;
        let mut entries = Vec::new();
        for row in rows {
            entries.push(serde_json::from_str::<JournalEntry>(&row).map_err(|error| {
                PreviewError::Storage(format!("journal record is corrupt: {error}"))
            })?);
        }
        entries.sort_by_key(|entry| entry.seq);
        Ok(entries)
    }

    fn append_journal(
        &self,
        claims: &IsolationClaims,
        entry: JournalEntry,
    ) -> Result<(), PreviewError> {
        let json = serde_json::to_string(&entry)
            .map_err(|error| PreviewError::Storage(format!("journal serialize failed: {error}")))?;
        graph::write_json_record(
            &self.store,
            &graph::journal_graph(claims)?,
            &graph::journal_subject(entry.seq),
            graph::journal_predicate(),
            &json,
        )
    }

    fn write_snapshot(
        &self,
        claims: &IsolationClaims,
        snapshot_id: &str,
    ) -> Result<(), PreviewError> {
        let production = graph::production_graph(claims)?;
        let snapshot = graph::snapshot_graph(claims, snapshot_id)?;
        graph::copy_graph(&self.store, &production, &snapshot)
    }

    fn pre_state_triples(
        &self,
        claims: &IsolationClaims,
        record: &ProposalRecord,
    ) -> Result<Vec<super::types::Triple>, PreviewError> {
        let seq = record.applied_seq.ok_or_else(|| {
            PreviewError::Conflict("pre-apply snapshot is missing for this proposal".into())
        })?;
        let snapshot = graph::snapshot_graph(claims, &format!("before{seq}"))?;
        graph::list_triples(&self.store, &snapshot)
    }

    fn audit(
        &self,
        claims: &IsolationClaims,
        record: &ProposalRecord,
        decision: &str,
    ) -> Result<String, PreviewError> {
        #[cfg(test)]
        if FAIL_NEXT_AUDIT.with(|flag| flag.replace(false)) {
            return Err(PreviewError::Storage(
                "audit record could not be written".into(),
            ));
        }
        match self.write_audit(claims, record, decision) {
            Ok(audit_id) => Ok(audit_id),
            Err(error) => {
                provenance::log_provenance_write_failure("action_preview", &error);
                Err(PreviewError::Storage(format!(
                    "audit record could not be written: {error}"
                )))
            }
        }
    }

    fn audit_best_effort(
        &self,
        claims: &IsolationClaims,
        record: &ProposalRecord,
        decision: &str,
    ) -> Result<Option<String>, PreviewError> {
        match self.write_audit(claims, record, decision) {
            Ok(audit_id) => Ok(Some(audit_id)),
            Err(error) => {
                provenance::log_provenance_write_failure("action_preview", &error);
                Ok(None)
            }
        }
    }

    fn write_audit(
        &self,
        claims: &IsolationClaims,
        record: &ProposalRecord,
        decision: &str,
    ) -> Result<String, String> {
        let kg = KnowledgeGraphStore::with_shared_store(self.store.clone())
            .map_err(|error| error.to_string())?;
        let timestamp = timestamp();
        kg.record_action_audit_provenance(
            claims,
            &record.action_id,
            &record.proposal_id,
            decision,
            &record.preview.guardrail_violations,
            &timestamp,
        )?;
        let safe_timestamp = timestamp.replace(':', "-");
        let local_id = format!(
            "action-audit/{}/{}/{}",
            crate::knowledge_graph::rdf_mapper::RdfMapper::sanitize_id(&record.action_id),
            crate::knowledge_graph::rdf_mapper::RdfMapper::sanitize_id(&record.proposal_id),
            crate::knowledge_graph::rdf_mapper::RdfMapper::sanitize_id(&safe_timestamp)
        );
        Ok(provenance::activity_iri(&local_id))
    }
}

fn approval_required(record: &ProposalRecord) -> bool {
    record.preview.high_risk || record.policy == ApplyPolicy::RequireApproval
}

fn require_approver_role(roles: &[String]) -> Result<(), PreviewError> {
    if roles.iter().any(|role| role == APPROVER_ROLE) {
        Ok(())
    } else {
        Err(PreviewError::Forbidden(
            "approval requires the DA role".into(),
        ))
    }
}

fn require_reject_authority(
    record: &ProposalRecord,
    claims: &IsolationClaims,
    roles: &[String],
) -> Result<(), PreviewError> {
    if record.actor_id == claims.actor_id() {
        return Ok(());
    }
    if roles.iter().any(|role| role == APPROVER_ROLE) {
        return Ok(());
    }
    Err(PreviewError::Forbidden(
        "rejecting another actor's proposal requires the DA role".into(),
    ))
}

fn scope_mutex(claims: &IsolationClaims) -> Arc<Mutex<()>> {
    let key = format!("{}:{}", claims.tenant_id(), claims.project_id());
    SCOPE_LOCKS
        .entry(key)
        .or_insert_with(|| Arc::new(Mutex::new(())))
        .clone()
}

fn reason_looks_sensitive(reason: &str) -> bool {
    text_looks_sensitive(&normalize_reason(reason)) || encoded_secret(reason)
}

fn text_looks_sensitive(normalized: &str) -> bool {
    if secret_shape(normalized) || credential_label(normalized) {
        return true;
    }
    credential_words(&reason_words(normalized))
}

fn credential_label(normalized: &str) -> bool {
    let trimmed = normalized.trim();
    if trimmed == "secret" || trimmed == "token" {
        return true;
    }
    let bytes = normalized.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if !is_label_byte(bytes[index]) {
            index += 1;
            continue;
        }
        let start = index;
        while index < bytes.len() && is_label_byte(bytes[index]) {
            index += 1;
        }
        let label = &normalized[start..index];
        let parts_sensitive = label
            .split(['_', '-'])
            .any(|part| part == "secret" || part == "token");
        if !parts_sensitive {
            continue;
        }
        let compound = label.contains('_') || label.contains('-');
        let assigned = normalized[index..]
            .chars()
            .find(|ch| !ch.is_whitespace())
            .is_some_and(|ch| ch == '=' || ch == ':');
        if compound || assigned {
            return true;
        }
    }
    false
}

fn is_label_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')
}

fn credential_words(words: &[String]) -> bool {
    if words.iter().any(|word| {
        matches!(
            word.as_str(),
            "password" | "passwd" | "pwd" | "bearer" | "authorization" | "apikey"
        )
    }) {
        return true;
    }
    (2..=4).any(|width| {
        words.windows(width).any(|window| {
            let joined = window.concat();
            matches!(joined.as_str(), "password" | "passwd" | "pwd" | "apikey")
        })
    })
}

fn encoded_secret(reason: &str) -> bool {
    let bytes = reason.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if !is_base64_byte(bytes[index]) {
            index += 1;
            continue;
        }
        let start = index;
        while index < bytes.len() && is_base64_byte(bytes[index]) {
            index += 1;
        }
        let token = &reason[start..index];
        if token.len() < 8 || !token.len().is_multiple_of(4) {
            continue;
        }
        let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(token) else {
            continue;
        };
        let Ok(text) = std::str::from_utf8(&decoded) else {
            continue;
        };
        if text_looks_sensitive(&normalize_reason(text)) {
            return true;
        }
    }
    false
}

fn normalize_reason(reason: &str) -> String {
    reason
        .chars()
        .map(|ch| match ch {
            '\u{3000}' => ' ',
            '\u{FF01}'..='\u{FF5E}' => char::from_u32(ch as u32 - 0xFEE0).unwrap_or(ch),
            _ => ch,
        })
        .collect::<String>()
        .to_ascii_lowercase()
}

fn reason_words(normalized: &str) -> Vec<String> {
    normalized
        .split(|ch: char| !ch.is_ascii_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_string)
        .collect()
}

fn secret_shape(normalized: &str) -> bool {
    if normalized.contains("github_pat_")
        || normalized.contains("ghp_")
        || normalized.contains("authorization:")
        || has_key_prefix(normalized)
    {
        return true;
    }
    let bytes = normalized.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if !is_base64_byte(bytes[index]) {
            index += 1;
            continue;
        }
        let start = index;
        while index < bytes.len() && is_base64_byte(bytes[index]) {
            index += 1;
        }
        let token = &normalized[start..index];
        if looks_like_base64_secret(token) || (token.starts_with("akia") && token.len() >= 16) {
            return true;
        }
    }
    false
}

fn has_key_prefix(normalized: &str) -> bool {
    normalized
        .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '-')
        .any(|token| token.starts_with("sk-") && token.len() >= 12)
}

fn looks_like_base64_secret(token: &str) -> bool {
    if token.len() < 24 {
        return false;
    }
    let has_digit = token.bytes().any(|byte| byte.is_ascii_digit());
    let has_letter = token.bytes().any(|byte| byte.is_ascii_alphabetic());
    let padded = token.contains('=');
    let special = token.bytes().any(|byte| matches!(byte, b'+' | b'/'));
    has_digit && has_letter && (padded || special || token.len() >= 32)
}

fn is_base64_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'=')
}

fn timestamp() -> String {
    jiff::Timestamp::now()
        .strftime("%Y-%m-%dT%H:%M:%S%.f%:z")
        .to_string()
}

fn apply_changeset_in_memory(
    before: &[super::types::Triple],
    change_set: &super::types::ChangeSet,
) -> Vec<super::types::Triple> {
    let mut set: std::collections::BTreeSet<String> = before.iter().map(|t| t.key()).collect();
    for triple in &change_set.removed {
        set.remove(&triple.key());
    }
    for triple in &change_set.added {
        set.insert(triple.key());
    }
    let mut out: Vec<super::types::Triple> = before
        .iter()
        .filter(|triple| set.contains(&triple.key()))
        .cloned()
        .collect();
    for triple in &change_set.added {
        if !out.iter().any(|existing| existing.key() == triple.key()) {
            out.push(triple.clone());
        }
    }
    out.sort();
    out
}

fn sparql_to_update(
    sparql: &str,
) -> Result<crate::knowledge_graph::store::ClaimsGraphUpdate, PreviewError> {
    let trimmed = sparql.trim();
    if let Some(rest) = trimmed.strip_prefix("INSERT DATA {") {
        let body = rest.trim().trim_end_matches('}').trim();
        return Ok(crate::knowledge_graph::store::ClaimsGraphUpdate::insert_data(body));
    }
    if let Some(rest) = trimmed.strip_prefix("DELETE WHERE {") {
        let body = rest.trim().trim_end_matches('}').trim();
        return Ok(crate::knowledge_graph::store::ClaimsGraphUpdate::delete_where(body));
    }
    Err(PreviewError::Storage(
        "stored statement is not a supported graph-local update".into(),
    ))
}
