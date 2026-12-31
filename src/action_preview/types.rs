use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::view::PreviewResultHandle;

/// How a proposal should be committed after a successful preview.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApplyPolicy {
    /// Auto-apply when the action is not high-risk and every check passed.
    #[default]
    Auto,
    /// Always hold the branch for a human decision.
    RequireApproval,
    /// Compute the preview and keep the branch; never apply in this call.
    PreviewOnly,
}

/// Lifecycle of one ontology action proposal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProposalStatus {
    Previewed,
    PendingApproval,
    Approved,
    Applied,
    Rejected,
    Withdrawn,
    Conflicted,
    Reverted,
    Failed,
}

/// One RDF triple in canonical SPARQL term form.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Triple {
    pub subject: String,
    pub predicate: String,
    pub object: String,
}

impl Triple {
    pub fn key(&self) -> String {
        format!("{} {} {}", self.subject, self.predicate, self.object)
    }
}

/// Added and removed triples between two graph snapshots.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeSet {
    pub added: Vec<Triple>,
    pub removed: Vec<Triple>,
}

impl ChangeSet {
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty()
    }

    pub fn inverse(&self) -> Self {
        Self {
            added: self.removed.clone(),
            removed: self.added.clone(),
        }
    }

    pub fn touched_subjects(&self) -> Vec<String> {
        let mut subjects: Vec<String> = self
            .added
            .iter()
            .chain(self.removed.iter())
            .map(|triple| triple.subject.clone())
            .collect();
        subjects.sort();
        subjects.dedup();
        subjects
    }
}

/// Object / property / link delta derived from a triple change set.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectDiff {
    pub iri: String,
    pub object_type: Option<String>,
    pub created: bool,
    pub deleted: bool,
    pub properties: Vec<PropertyDiff>,
    pub links: Vec<LinkDiff>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PropertyDiff {
    pub predicate: String,
    pub before: Option<String>,
    pub after: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LinkDiff {
    pub predicate: String,
    pub target: String,
    pub change: String,
}

/// One object reached by walking ontology links from a changed object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownstreamObject {
    pub iri: String,
    pub via_predicate: String,
    pub from_iri: String,
    pub object_type: Option<String>,
}

/// Permission decision for one changed object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PermissionCheck {
    pub object_iri: String,
    pub allowed: bool,
    pub reason: String,
}

/// One submission-criterion evaluation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CriterionResult {
    pub code: String,
    pub passed: bool,
    pub message: String,
}

/// Estimated side effect declared by the action type, plus observed evidence.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EstimatedSideEffect {
    pub kind: String,
    pub target_object_type: String,
    pub description: String,
    pub observed: bool,
}

/// Full impact preview for one proposal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImpactPreview {
    pub change_set: ChangeSet,
    pub objects: Vec<ObjectDiff>,
    pub downstream: Vec<DownstreamObject>,
    pub permissions: Vec<PermissionCheck>,
    pub submission_criteria: Vec<CriterionResult>,
    pub guardrail_violations: Vec<String>,
    pub estimated_side_effects: Vec<EstimatedSideEffect>,
    pub high_risk: bool,
    pub production_unchanged: bool,
}

/// Durable proposal record stored in the claims-minted proposal graph.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProposalRecord {
    pub proposal_id: String,
    pub action_id: String,
    pub actor_id: String,
    pub tenant_id: String,
    pub project_id: String,
    pub target: Option<String>,
    pub params: serde_json::Map<String, Value>,
    pub policy: ApplyPolicy,
    pub status: ProposalStatus,
    pub created_at: String,
    pub decided_at: Option<String>,
    pub decided_by: Option<String>,
    /// Actor who withdrew or rejected the proposal. Separate from `decided_by`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed_at: Option<String>,
    /// `withdrawn` when the proposer closed it, `rejected` when a DA closed it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_reason: Option<String>,
    /// Actor who reverted an applied proposal. Separate from `decided_by`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverted_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverted_at: Option<String>,
    pub branch_graph: String,
    pub base_fingerprint: String,
    pub statements: Vec<String>,
    pub result_meta: Value,
    pub preview: ImpactPreview,
    pub result_handle: PreviewResultHandle,
    pub applied_seq: Option<u64>,
    /// Provenance activity IRI written for the latest audited decision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audit_id: Option<String>,
}

/// Request body for proposing an action.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProposeRequest {
    pub action_id: String,
    #[serde(default)]
    pub target: Option<String>,
    #[serde(default)]
    pub params: serde_json::Map<String, Value>,
    #[serde(default)]
    pub policy: ApplyPolicy,
}

/// Reconstructed ontology state as of one applied proposal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeTravelState {
    pub proposal_id: String,
    pub applied_seq: u64,
    pub triple_count: usize,
    pub triples: Vec<Triple>,
}

/// Replay of a past proposal against its pre-apply snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayReport {
    pub proposal_id: String,
    pub matched: bool,
    pub recorded: ChangeSet,
    pub replayed: ChangeSet,
    pub explanation: String,
}

/// Journal entry written after a successful apply or revert.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JournalEntry {
    pub seq: u64,
    pub proposal_id: String,
    pub kind: String,
    pub actor_id: String,
    pub timestamp: String,
    pub change_set: ChangeSet,
}
