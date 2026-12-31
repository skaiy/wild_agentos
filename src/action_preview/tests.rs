use std::sync::Arc;

use oxigraph::store::Store;
use serde_json::json;

use super::engine::ActionPreviewEngine;
use super::error::PreviewError;
use super::graph;
use super::types::{ApplyPolicy, ProposalRecord, ProposalStatus, ProposeRequest};
use super::view::{ViewNode, COMPONENT_WHITELIST};
use crate::isolation::IsolationClaims;
use crate::knowledge_graph::provenance::prov_graph_iri_for_claims;
use crate::knowledge_graph::store::{ClaimsGraphUpdate, KnowledgeGraphStore};

fn claims(tenant: &str, actor: &str) -> IsolationClaims {
    IsolationClaims::from_verified(tenant, "repair", actor).unwrap()
}

fn da_roles() -> Vec<String> {
    vec!["DA".into()]
}

fn engine_with_seed(claims: &IsolationClaims) -> (ActionPreviewEngine, Arc<Store>) {
    let store = Arc::new(Store::new().unwrap());
    let kg = KnowledgeGraphStore::with_shared_store(store.clone()).unwrap();
    let seed = format!(
        "\
         <{veh}> a <{vehc}> . \
         <{veh}> <{vinp}> \"LVIN123\" . \
         <{fault}> a <{faultc}> . \
         <{fault}> <{codep}> \"P0A80\" . \
         <{bat}> a <{batc}> . \
         <{bat}> <{sohp}> \"80\"^^<http://www.w3.org/2001/XMLSchema#decimal> . \
         <{model}> a <{modelc}> . \
         <{veh}> <{hasbat}> <{bat}> . \
         ",
        veh = "https://agentos.ontology/ev/Vehicle/LVIN123",
        vehc = "https://agentos.ontology/ev/Vehicle",
        vinp = "https://agentos.ontology/ev/prop/vin",
        fault = "https://agentos.ontology/ev/FaultCode/P0A80",
        faultc = "https://agentos.ontology/ev/FaultCode",
        codep = "https://agentos.ontology/ev/prop/code",
        bat = "https://agentos.ontology/ev/Battery/BAT-001",
        batc = "https://agentos.ontology/ev/Battery",
        sohp = "https://agentos.ontology/ev/prop/soh",
        model = "https://agentos.ontology/ev/VehicleModel/M-001",
        modelc = "https://agentos.ontology/ev/VehicleModel",
        hasbat = "https://agentos.ontology/ev/hasBattery",
    );
    kg.update_for_claims(claims, &ClaimsGraphUpdate::insert_data(seed))
        .unwrap();
    (ActionPreviewEngine::new(store.clone()), store)
}

fn production_count(store: &Store, claims: &IsolationClaims) -> usize {
    graph::list_triples(store, &graph::production_graph(claims).unwrap())
        .unwrap()
        .len()
}

#[test]
fn preview_does_not_mutate_production() {
    let actor = claims("tenant-a", "agent-1");
    let (engine, store) = engine_with_seed(&actor);
    let before = production_count(&store, &actor);
    let record = engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "GenerateRepairOrder".into(),
                target: Some("P0A80".into()),
                params: json!({"vehicle_vin": "LVIN123"})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::PreviewOnly,
            },
        )
        .unwrap();
    assert_eq!(record.status, ProposalStatus::Previewed);
    assert!(!record.preview.change_set.added.is_empty());
    assert!(record.preview.production_unchanged);
    assert_eq!(production_count(&store, &actor), before);
    assert!(record
        .preview
        .objects
        .iter()
        .any(|object| object.created && object.object_type.as_deref() == Some("RepairOrder")));
    assert!(record
        .preview
        .downstream
        .iter()
        .any(|item| item.iri.contains("Vehicle/LVIN123") || item.iri.contains("FaultCode/P0A80")));
    assert_eq!(record.result_handle.kind, "ontology_action_preview");
    assert_view_whitelist(&record.result_handle.view);
    assert!(!record.preview.permissions.is_empty());
    assert!(record.preview.permissions.iter().all(|check| check.allowed));
    assert!(!record.preview.submission_criteria.is_empty());
    assert!(record
        .preview
        .submission_criteria
        .iter()
        .all(|criterion| criterion.passed));
}

fn assert_view_whitelist(node: &ViewNode) {
    assert!(
        COMPONENT_WHITELIST.contains(&node.component.as_str()),
        "component {} is not on the presentation whitelist",
        node.component
    );
    for child in &node.children {
        assert_view_whitelist(child);
    }
}

#[test]
fn auto_apply_writes_production_and_audit_provenance() {
    let actor = claims("tenant-a", "agent-1");
    let (engine, store) = engine_with_seed(&actor);
    let before = production_count(&store, &actor);
    let record = engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "GenerateRepairOrder".into(),
                target: Some("P0A80".into()),
                params: json!({"vehicle_vin": "LVIN123", "assigned_to": "tech-7"})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::Auto,
            },
        )
        .unwrap();
    assert_eq!(record.status, ProposalStatus::Applied);
    assert!(record
        .audit_id
        .as_deref()
        .is_some_and(|id| { id.contains("action-audit") && id.contains(&record.proposal_id) }));
    assert!(production_count(&store, &actor) > before);
    let kg = KnowledgeGraphStore::with_shared_store(store.clone()).unwrap();
    let rows = kg
        .query_sparql_for_claims(
            &actor,
            "SELECT ?s WHERE { ?s a <https://agentos.ontology/ev/RepairOrder> }",
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    let prov = graph::list_triples(&store, &prov_graph_iri_for_claims(&actor).unwrap()).unwrap();
    assert!(
        prov.iter().any(|triple| {
            triple.object.contains("applied") || triple.predicate.contains("decision")
        }),
        "apply must write an action-audit provenance record"
    );
}

#[test]
fn high_risk_recall_requires_a_different_approver() {
    let proposer = claims("tenant-a", "agent-1");
    let reviewer = claims("tenant-a", "reviewer-1");
    let (engine, store) = engine_with_seed(&proposer);
    let before = production_count(&store, &proposer);
    let pending = engine
        .propose(
            &proposer,
            ProposeRequest {
                action_id: "MarkRecall".into(),
                target: None,
                params: json!({"model_id": "M-001", "recall_reason": "cell batch drift"})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::Auto,
            },
        )
        .unwrap();
    assert_eq!(pending.status, ProposalStatus::PendingApproval);
    assert_eq!(production_count(&store, &proposer), before);
    let self_approve = engine.approve(&proposer, &pending.proposal_id, &da_roles());
    assert!(matches!(self_approve, Err(PreviewError::Forbidden(_))));
    let approved = engine
        .approve(&reviewer, &pending.proposal_id, &da_roles())
        .unwrap();
    assert_eq!(approved.status, ProposalStatus::Approved);
    assert_eq!(production_count(&store, &proposer), before);
    let applied = engine.apply(&reviewer, &pending.proposal_id).unwrap();
    assert_eq!(applied.status, ProposalStatus::Applied);
    assert!(production_count(&store, &proposer) > before);
}

#[test]
fn concurrent_battery_updates_detect_conflict() {
    let actor = claims("tenant-a", "agent-1");
    let (engine, _) = engine_with_seed(&actor);
    let first = engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "UpdateBatterySoh".into(),
                target: None,
                params: json!({"battery_id": "BAT-001", "soh": 91})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::PreviewOnly,
            },
        )
        .unwrap();
    let second = engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "UpdateBatterySoh".into(),
                target: None,
                params: json!({"battery_id": "BAT-001", "soh": 72})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::PreviewOnly,
            },
        )
        .unwrap();
    let applied = engine.apply(&actor, &first.proposal_id).unwrap();
    assert_eq!(applied.status, ProposalStatus::Applied);
    let conflict = engine.apply(&actor, &second.proposal_id);
    assert!(matches!(conflict, Err(PreviewError::Conflict(_))));
}

#[test]
fn threaded_applies_on_the_same_object_detect_conflict() {
    let actor = claims("tenant-a", "agent-1");
    let (engine, store) = engine_with_seed(&actor);
    let engine = Arc::new(engine);
    let first = engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "UpdateBatterySoh".into(),
                target: None,
                params: json!({"battery_id": "BAT-001", "soh": 91})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::PreviewOnly,
            },
        )
        .unwrap();
    let second = engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "UpdateBatterySoh".into(),
                target: None,
                params: json!({"battery_id": "BAT-001", "soh": 72})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::PreviewOnly,
            },
        )
        .unwrap();
    let left = {
        let engine = engine.clone();
        let actor = actor.clone();
        let proposal_id = first.proposal_id.clone();
        std::thread::spawn(move || engine.apply(&actor, &proposal_id))
    };
    let right = {
        let engine = engine.clone();
        let actor = actor.clone();
        let proposal_id = second.proposal_id.clone();
        std::thread::spawn(move || engine.apply(&actor, &proposal_id))
    };
    let left = left.join().unwrap();
    let right = right.join().unwrap();
    let applied = [&left, &right]
        .into_iter()
        .filter(|result| result.is_ok())
        .count();
    let conflicted = [&left, &right]
        .into_iter()
        .filter(|result| matches!(result, Err(PreviewError::Conflict(_))))
        .count();
    assert_eq!(applied, 1);
    assert_eq!(conflicted, 1);
    let triples = graph::list_triples(&store, &graph::production_graph(&actor).unwrap()).unwrap();
    let soh_values: Vec<_> = triples
        .iter()
        .filter(|triple| {
            triple.subject.contains("Battery/BAT-001")
                && triple.predicate == "<https://agentos.ontology/ev/prop/soh>"
        })
        .map(|triple| triple.object.clone())
        .collect();
    assert_eq!(soh_values.len(), 1);
    assert!(soh_values[0].contains("91") || soh_values[0].contains("72"));
}

#[test]
fn revert_restores_previous_property_value() {
    let actor = claims("tenant-a", "agent-1");
    let (engine, store) = engine_with_seed(&actor);
    let applied = engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "UpdateBatterySoh".into(),
                target: None,
                params: json!({"battery_id": "BAT-001", "soh": 91})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::Auto,
            },
        )
        .unwrap();
    assert_eq!(applied.status, ProposalStatus::Applied);
    let reverted = engine.revert(&actor, &applied.proposal_id).unwrap();
    assert_eq!(reverted.status, ProposalStatus::Reverted);
    let triples = graph::list_triples(&store, &graph::production_graph(&actor).unwrap()).unwrap();
    assert!(triples.iter().any(|triple| {
        triple.subject.contains("Battery/BAT-001")
            && triple.predicate.contains("prop/soh")
            && triple.object.contains("80")
    }));
}

#[test]
fn time_travel_and_replay_explain_an_applied_proposal() {
    let actor = claims("tenant-a", "agent-1");
    let (engine, _) = engine_with_seed(&actor);
    let applied = engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "AppendFaq".into(),
                target: Some("P0A80".into()),
                params: json!({
                    "code": "P0A80",
                    "question": "Can the vehicle still drive?",
                    "answer": "Stop and inspect the high-voltage battery."
                })
                .as_object()
                .unwrap()
                .clone(),
                policy: ApplyPolicy::Auto,
            },
        )
        .unwrap();
    let state = engine.state_at(&actor, &applied.proposal_id).unwrap();
    assert!(state.triple_count > 0);
    assert!(state
        .triples
        .iter()
        .any(|triple| triple.subject.contains("/FAQ/")));
    let replay = engine.replay(&actor, &applied.proposal_id).unwrap();
    assert!(replay.matched, "{}", replay.explanation);
}

#[test]
fn cross_tenant_proposal_is_invisible() {
    let tenant_a = claims("tenant-a", "agent-1");
    let tenant_b = claims("tenant-b", "agent-2");
    let (engine, _) = engine_with_seed(&tenant_a);
    let record = engine
        .propose(
            &tenant_a,
            ProposeRequest {
                action_id: "GenerateRepairOrder".into(),
                target: Some("P0A80".into()),
                params: json!({"vehicle_vin": "LVIN123"})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::PreviewOnly,
            },
        )
        .unwrap();
    let missing = engine.get(&tenant_b, &record.proposal_id);
    assert!(matches!(missing, Err(PreviewError::NotFound(_))));
}

#[test]
fn missing_required_parameter_fails_closed() {
    let actor = claims("tenant-a", "agent-1");
    let (engine, store) = engine_with_seed(&actor);
    let before = production_count(&store, &actor);
    let err = engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "GenerateRepairOrder".into(),
                target: Some("P0A80".into()),
                params: serde_json::Map::new(),
                policy: ApplyPolicy::Auto,
            },
        )
        .unwrap_err();
    assert!(matches!(err, PreviewError::InvalidRequest(_)));
    assert_eq!(production_count(&store, &actor), before);
}

#[test]
fn isolation_claims_reject_empty_identifiers() {
    assert!(IsolationClaims::from_verified("", "repair", "agent-1").is_err());
    assert!(IsolationClaims::from_verified("tenant-a", "", "agent-1").is_err());
    assert!(IsolationClaims::from_verified("tenant-a", "repair", "").is_err());
}

#[test]
fn apply_then_revert_restores_the_exact_prior_production_state() {
    let actor = claims("tenant-a", "agent-1");
    let cases = [
        ProposeRequest {
            action_id: "UpdateBatterySoh".into(),
            target: None,
            params: json!({"battery_id": "BAT-001", "soh": 91})
                .as_object()
                .unwrap()
                .clone(),
            policy: ApplyPolicy::Auto,
        },
        ProposeRequest {
            action_id: "GenerateRepairOrder".into(),
            target: Some("P0A80".into()),
            params: json!({"vehicle_vin": "LVIN123", "assigned_to": "tech-7"})
                .as_object()
                .unwrap()
                .clone(),
            policy: ApplyPolicy::Auto,
        },
        ProposeRequest {
            action_id: "AppendFaq".into(),
            target: Some("P0A80".into()),
            params: json!({
                "code": "P0A80",
                "question": "Can the vehicle still drive?",
                "answer": "Stop and inspect the high-voltage battery."
            })
            .as_object()
            .unwrap()
            .clone(),
            policy: ApplyPolicy::Auto,
        },
    ];
    for request in cases {
        assert_apply_then_revert_restores(&actor, request);
    }
    for soh in [1, 50, 72, 91, 99, 100] {
        assert_apply_then_revert_restores(
            &actor,
            ProposeRequest {
                action_id: "UpdateBatterySoh".into(),
                target: None,
                params: json!({"battery_id": "BAT-001", "soh": soh})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::Auto,
            },
        );
    }
}

fn assert_apply_then_revert_restores(actor: &IsolationClaims, request: ProposeRequest) {
    let (engine, store) = engine_with_seed(actor);
    let before = production_keys(&store, actor);
    let applied = engine.propose(actor, request).unwrap();
    assert_eq!(applied.status, ProposalStatus::Applied);
    let reverted = engine.revert(actor, &applied.proposal_id).unwrap();
    assert_eq!(reverted.status, ProposalStatus::Reverted);
    assert_eq!(
        production_keys(&store, actor),
        before,
        "revert must restore the exact pre-apply production triples for {}",
        applied.action_id
    );
}

fn production_keys(store: &Store, claims: &IsolationClaims) -> Vec<String> {
    graph::list_triples(store, &graph::production_graph(claims).unwrap())
        .unwrap()
        .into_iter()
        .map(|triple| triple.key())
        .collect()
}

#[test]
fn require_approval_holds_until_a_reviewer_applies() {
    let proposer = claims("tenant-a", "agent-1");
    let reviewer = claims("tenant-a", "reviewer-1");
    let (engine, store) = engine_with_seed(&proposer);
    let before = production_count(&store, &proposer);
    let pending = engine
        .propose(
            &proposer,
            ProposeRequest {
                action_id: "GenerateRepairOrder".into(),
                target: Some("P0A80".into()),
                params: json!({"vehicle_vin": "LVIN123"})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::RequireApproval,
            },
        )
        .unwrap();
    assert_eq!(pending.status, ProposalStatus::PendingApproval);
    assert_eq!(production_count(&store, &proposer), before);
    let blocked = engine.apply(&proposer, &pending.proposal_id);
    assert!(matches!(blocked, Err(PreviewError::Conflict(_))));
    let self_approve = engine.approve(&proposer, &pending.proposal_id, &da_roles());
    assert!(matches!(self_approve, Err(PreviewError::Forbidden(_))));
    let no_role = engine.approve(&reviewer, &pending.proposal_id, &[]);
    assert!(matches!(no_role, Err(PreviewError::Forbidden(_))));
    let approved = engine
        .approve(&reviewer, &pending.proposal_id, &da_roles())
        .unwrap();
    assert_eq!(approved.status, ProposalStatus::Approved);
    let applied = engine.apply(&proposer, &pending.proposal_id).unwrap();
    assert_eq!(applied.status, ProposalStatus::Applied);
    assert!(production_count(&store, &proposer) > before);
}

#[test]
fn reject_drops_the_branch_and_leaves_production_unchanged() {
    let actor = claims("tenant-a", "agent-1");
    let (engine, store) = engine_with_seed(&actor);
    let before = production_count(&store, &actor);
    let preview = engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "GenerateRepairOrder".into(),
                target: Some("P0A80".into()),
                params: json!({"vehicle_vin": "LVIN123"})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::PreviewOnly,
            },
        )
        .unwrap();
    let rejected = engine
        .reject(&actor, &preview.proposal_id, &[], None)
        .unwrap();
    assert_eq!(rejected.status, ProposalStatus::Withdrawn);
    assert_eq!(rejected.close_kind.as_deref(), Some("withdrawn"));
    assert_eq!(rejected.closed_by.as_deref(), Some("agent-1"));
    assert_eq!(production_count(&store, &actor), before);
    let branch = graph::list_triples(&store, &preview.branch_graph).unwrap();
    assert!(branch.is_empty());
}

fn pending_high_risk(engine: &ActionPreviewEngine, proposer: &IsolationClaims) -> ProposalRecord {
    engine
        .propose(
            proposer,
            ProposeRequest {
                action_id: "MarkRecall".into(),
                target: None,
                params: json!({"model_id": "M-001", "recall_reason": "cell batch drift"})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::PreviewOnly,
            },
        )
        .unwrap()
}

#[test]
fn reject_requires_the_proposer_or_a_different_da() {
    let proposer = claims("tenant-a", "agent-1");
    let other = claims("tenant-a", "agent-2");
    let reviewer = claims("tenant-a", "reviewer-1");
    let (engine, store) = engine_with_seed(&proposer);
    let before = production_count(&store, &proposer);

    let pending = pending_high_risk(&engine, &proposer);
    assert_eq!(pending.status, ProposalStatus::PendingApproval);
    let unauthorized = engine.reject(&other, &pending.proposal_id, &[], None);
    assert!(matches!(unauthorized, Err(PreviewError::Forbidden(_))));
    let unchanged = engine.get(&proposer, &pending.proposal_id).unwrap();
    assert_eq!(unchanged.status, ProposalStatus::PendingApproval);
    assert_eq!(production_count(&store, &proposer), before);

    let rejected = engine
        .reject(
            &reviewer,
            &pending.proposal_id,
            &da_roles(),
            Some("  not ready  "),
        )
        .unwrap();
    assert_eq!(rejected.status, ProposalStatus::Rejected);
    assert_eq!(rejected.close_kind.as_deref(), Some("rejected"));
    assert_eq!(rejected.closed_by.as_deref(), Some("reviewer-1"));
    assert_eq!(rejected.close_reason.as_deref(), Some("  not ready  "));
    assert!(rejected.decided_by.is_none());
    assert_eq!(production_count(&store, &proposer), before);

    let own = pending_high_risk(&engine, &proposer);
    let withdrawn = engine
        .reject(&proposer, &own.proposal_id, &[], None)
        .unwrap();
    assert_eq!(withdrawn.status, ProposalStatus::Withdrawn);
    assert_eq!(withdrawn.closed_by.as_deref(), Some("agent-1"));
    assert_eq!(production_count(&store, &proposer), before);
}

#[test]
fn withdrawing_an_approved_proposal_keeps_the_approver() {
    let proposer = claims("tenant-a", "agent-1");
    let reviewer = claims("tenant-a", "reviewer-1");
    let (engine, store) = engine_with_seed(&proposer);
    let before = production_count(&store, &proposer);
    let pending = pending_high_risk(&engine, &proposer);
    let approved = engine
        .approve(&reviewer, &pending.proposal_id, &da_roles())
        .unwrap();
    assert_eq!(approved.decided_by.as_deref(), Some("reviewer-1"));
    let withdrawn = engine
        .reject(&proposer, &pending.proposal_id, &[], None)
        .unwrap();
    assert_eq!(withdrawn.status, ProposalStatus::Withdrawn);
    assert_eq!(withdrawn.decided_by.as_deref(), Some("reviewer-1"));
    assert_eq!(withdrawn.closed_by.as_deref(), Some("agent-1"));
    let apply = engine.apply(&proposer, &pending.proposal_id);
    assert!(matches!(apply, Err(PreviewError::Conflict(_))));
    assert_eq!(production_count(&store, &proposer), before);
    let after = engine.get(&proposer, &pending.proposal_id).unwrap();
    assert_eq!(after.status, ProposalStatus::Withdrawn);
}

#[test]
fn reject_reason_is_stored_as_written_and_secrets_are_refused() {
    let proposer = claims("tenant-a", "agent-1");
    let peer = claims("tenant-a", "agent-2");
    let (engine, store) = engine_with_seed(&proposer);
    let pending = pending_high_risk(&engine, &proposer);
    for reason in [
        "Authorization: Bearer abc",
        "api key leaked",
        "pwd=hunter2",
        "github_pat_11AAAA",
        "pass word",
        "cGFzc3dvcmQ=",
        "YWJjZGVmZ2hpamtsbW5vcHFyc3R1dnd4eXoxMjM0NTY=",
        "sk-abcdefghijkl",
        "token=placeholder123",
        "secret=placeholder123",
        "client_secret=placeholder123",
        "access_token=placeholder123",
        "ｓｅｃｒｅｔ",
        "ｐｗｄ",
        "ａｐｉ　ｋｅｙ",
    ] {
        let refused = engine.reject(&proposer, &pending.proposal_id, &[], Some(reason));
        assert!(
            matches!(refused, Err(PreviewError::InvalidRequest(_))),
            "{reason}"
        );
        let unchanged = engine.get(&proposer, &pending.proposal_id).unwrap();
        assert_eq!(unchanged.status, ProposalStatus::PendingApproval);
        assert!(unchanged.close_reason.is_none());
    }
    let branch = graph::list_triples(&store, &pending.branch_graph).unwrap();
    assert!(!branch.is_empty());

    for reason in [
        "secretary",
        "tokenize",
        "risk-based",
        "token bucket resized",
        "secret santa",
        "550e8400-e29b-41d4-a716-446655440000",
    ] {
        let other = pending_high_risk(&engine, &proposer);
        let closed = engine
            .reject(&proposer, &other.proposal_id, &[], Some(reason))
            .unwrap();
        assert_eq!(closed.close_reason.as_deref(), Some(reason));
    }

    let closed = engine
        .reject(
            &proposer,
            &pending.proposal_id,
            &[],
            Some("  scope changed  "),
        )
        .unwrap();
    assert_eq!(closed.close_reason.as_deref(), Some("  scope changed  "));
    let visible = engine.get(&peer, &pending.proposal_id).unwrap();
    assert_eq!(visible.close_reason.as_deref(), Some("  scope changed  "));
}

#[test]
fn reject_fails_closed_when_the_audit_record_cannot_be_written() {
    let proposer = claims("tenant-a", "agent-1");
    let (engine, store) = engine_with_seed(&proposer);
    let pending = pending_high_risk(&engine, &proposer);
    super::engine::fail_next_audit_for_test();
    let err = engine.reject(&proposer, &pending.proposal_id, &[], None);
    assert!(matches!(err, Err(PreviewError::Storage(_))));
    let unchanged = engine.get(&proposer, &pending.proposal_id).unwrap();
    assert_eq!(unchanged.status, ProposalStatus::PendingApproval);
    let branch = graph::list_triples(&store, &pending.branch_graph).unwrap();
    assert!(!branch.is_empty());
}

#[test]
fn reject_restores_branch_and_proposal_when_save_or_drop_fails() {
    let proposer = claims("tenant-a", "agent-1");
    let (engine, store) = engine_with_seed(&proposer);

    let pending = pending_high_risk(&engine, &proposer);
    super::engine::fail_next_save_for_test();
    let save_err = engine.reject(&proposer, &pending.proposal_id, &[], Some("scope changed"));
    assert!(matches!(save_err, Err(PreviewError::Storage(_))));
    let unchanged = engine.get(&proposer, &pending.proposal_id).unwrap();
    assert_eq!(unchanged.status, ProposalStatus::PendingApproval);
    assert!(unchanged.close_reason.is_none());
    let branch = graph::list_triples(&store, &pending.branch_graph).unwrap();
    assert!(!branch.is_empty());

    let pending = pending_high_risk(&engine, &proposer);
    super::engine::fail_next_drop_for_test();
    let drop_err = engine.reject(&proposer, &pending.proposal_id, &[], Some("scope changed"));
    assert!(matches!(drop_err, Err(PreviewError::Storage(_))));
    let restored = engine.get(&proposer, &pending.proposal_id).unwrap();
    assert_eq!(restored.status, ProposalStatus::PendingApproval);
    assert!(restored.close_reason.is_none());
    let branch = graph::list_triples(&store, &pending.branch_graph).unwrap();
    assert!(!branch.is_empty());
}

#[test]
fn revert_keeps_the_original_decision_maker() {
    let proposer = claims("tenant-a", "agent-1");
    let reviewer = claims("tenant-a", "reviewer-1");
    let reverter = claims("tenant-a", "agent-3");
    let (engine, _) = engine_with_seed(&proposer);
    let pending = pending_high_risk(&engine, &proposer);
    engine
        .approve(&reviewer, &pending.proposal_id, &da_roles())
        .unwrap();
    let applied = engine.apply(&reviewer, &pending.proposal_id).unwrap();
    assert_eq!(applied.decided_by.as_deref(), Some("reviewer-1"));
    let reverted = engine.revert(&reverter, &pending.proposal_id).unwrap();
    assert_eq!(reverted.status, ProposalStatus::Reverted);
    assert_eq!(reverted.decided_by.as_deref(), Some("reviewer-1"));
    assert_eq!(reverted.reverted_by.as_deref(), Some("agent-3"));
}

#[test]
fn revert_refuses_when_a_later_change_touched_the_same_object() {
    let actor = claims("tenant-a", "agent-1");
    let (engine, store) = engine_with_seed(&actor);
    let first = engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "UpdateBatterySoh".into(),
                target: None,
                params: json!({"battery_id": "BAT-001", "soh": 91})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::Auto,
            },
        )
        .unwrap();
    engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "UpdateBatterySoh".into(),
                target: None,
                params: json!({"battery_id": "BAT-001", "soh": 72})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::Auto,
            },
        )
        .unwrap();
    let refused = engine.revert(&actor, &first.proposal_id);
    assert!(matches!(refused, Err(PreviewError::Conflict(_))));
    let triples = graph::list_triples(&store, &graph::production_graph(&actor).unwrap()).unwrap();
    assert!(triples.iter().any(|triple| {
        triple.subject.contains("Battery/BAT-001")
            && triple.predicate.contains("prop/soh")
            && triple.object.contains("72")
    }));
}

#[test]
fn high_risk_preview_only_cannot_be_applied_by_the_proposer() {
    let proposer = claims("tenant-a", "agent-1");
    let reviewer = claims("tenant-a", "reviewer-1");
    let (engine, store) = engine_with_seed(&proposer);
    let before = production_count(&store, &proposer);
    let pending = engine
        .propose(
            &proposer,
            ProposeRequest {
                action_id: "MarkRecall".into(),
                target: None,
                params: json!({"model_id": "M-001", "recall_reason": "cell batch drift"})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::PreviewOnly,
            },
        )
        .unwrap();
    assert_eq!(pending.status, ProposalStatus::PendingApproval);
    let bypass = engine.apply(&proposer, &pending.proposal_id);
    assert!(matches!(bypass, Err(PreviewError::Conflict(_))));
    assert_eq!(production_count(&store, &proposer), before);
    let approved = engine
        .approve(&reviewer, &pending.proposal_id, &da_roles())
        .unwrap();
    assert_eq!(approved.status, ProposalStatus::Approved);
    let applied = engine.apply(&reviewer, &pending.proposal_id).unwrap();
    assert_eq!(applied.status, ProposalStatus::Applied);
    assert!(production_count(&store, &proposer) > before);
}

#[test]
fn apply_and_revert_fail_closed_when_the_audit_record_cannot_be_written() {
    let actor = claims("tenant-a", "agent-1");
    let (engine, store) = engine_with_seed(&actor);
    let before = production_keys(&store, &actor);
    super::engine::fail_next_audit_for_test();
    let apply_err = engine.propose(
        &actor,
        ProposeRequest {
            action_id: "UpdateBatterySoh".into(),
            target: None,
            params: json!({"battery_id": "BAT-001", "soh": 91})
                .as_object()
                .unwrap()
                .clone(),
            policy: ApplyPolicy::Auto,
        },
    );
    assert!(matches!(apply_err, Err(PreviewError::Storage(_))));
    assert_eq!(production_keys(&store, &actor), before);

    let applied = engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "UpdateBatterySoh".into(),
                target: None,
                params: json!({"battery_id": "BAT-001", "soh": 91})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::Auto,
            },
        )
        .unwrap();
    let after_apply = production_keys(&store, &actor);
    super::engine::fail_next_audit_for_test();
    let revert_err = engine.revert(&actor, &applied.proposal_id);
    assert!(matches!(revert_err, Err(PreviewError::Storage(_))));
    assert_eq!(production_keys(&store, &actor), after_apply);
    let still_applied = engine.get(&actor, &applied.proposal_id).unwrap();
    assert_eq!(still_applied.status, ProposalStatus::Applied);
}

#[test]
fn record_replace_keeps_a_single_proposal_literal() {
    let actor = claims("tenant-a", "agent-1");
    let (engine, store) = engine_with_seed(&actor);
    let preview = engine
        .propose(
            &actor,
            ProposeRequest {
                action_id: "GenerateRepairOrder".into(),
                target: Some("P0A80".into()),
                params: json!({"vehicle_vin": "LVIN123"})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::PreviewOnly,
            },
        )
        .unwrap();
    engine.apply(&actor, &preview.proposal_id).unwrap();
    let graph = graph::proposal_graph(&actor).unwrap();
    let rows = graph::read_json_records(&store, &graph, graph::proposal_predicate()).unwrap();
    assert_eq!(rows.len(), 1);
    let triples = graph::list_triples(&store, &graph).unwrap();
    let literals = triples
        .iter()
        .filter(|triple| triple.predicate.contains("action-preview#json"))
        .count();
    assert_eq!(literals, 1);
}
