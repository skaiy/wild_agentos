//! End-to-end demonstration of ontology action preview, approval, conflict
//! detection, revert, and time-travel. Uses fictional EV-repair objects only.

use std::sync::Arc;

use oxigraph::store::Store;
use serde_json::json;
use wild_agent_os_core::action_preview::{
    ActionPreviewEngine, ApplyPolicy, ProposalRecord, ProposeRequest,
};
use wild_agent_os_core::isolation::IsolationClaims;
use wild_agent_os_core::knowledge_graph::store::{ClaimsGraphUpdate, KnowledgeGraphStore};

fn main() {
    let proposer =
        IsolationClaims::from_verified("demo-tenant", "repair", "agent-planner").unwrap();
    let reviewer =
        IsolationClaims::from_verified("demo-tenant", "repair", "human-reviewer").unwrap();
    let store = Arc::new(Store::new().expect("in-memory store"));
    seed(&store, &proposer);
    let kg = KnowledgeGraphStore::with_shared_store(store.clone()).unwrap();
    let engine = Arc::new(ActionPreviewEngine::new(store.clone()));

    println!("Wild AgentOS — ontology action preview demo");
    println!("Fictional EV-repair objects only. In-memory graph. No live server.\n");

    let before_preview = production_count(&kg, &proposer);
    println!("== 1. Proposal on an isolated branch ==");
    let preview = engine
        .propose(
            &proposer,
            ProposeRequest {
                action_id: "GenerateRepairOrder".into(),
                target: Some("P0A80".into()),
                params: json!({"vehicle_vin":"LVIN123","assigned_to":"tech-7"})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::PreviewOnly,
            },
        )
        .expect("preview");
    let after_preview = production_count(&kg, &proposer);
    println!("proposal_id: {}", preview.proposal_id);
    println!("branch: {}", preview.branch_graph);
    println!("status: {:?}", preview.status);
    println!("production triples before preview: {before_preview}");
    println!("production triples after preview:  {after_preview}");
    assert_eq!(
        before_preview, after_preview,
        "preview must not mutate production"
    );
    println!("production unchanged: true\n");

    println!("== 2. Impact preview ==");
    print_preview(&preview);
    println!();

    println!("== 3. Approval for a high-risk action ==");
    let recall = engine
        .propose(
            &proposer,
            ProposeRequest {
                action_id: "MarkRecall".into(),
                target: None,
                params: json!({"model_id":"M-001","recall_reason":"cell batch drift"})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::Auto,
            },
        )
        .expect("recall preview");
    println!(
        "MarkRecall under auto policy stayed {:?}; production was not written.",
        recall.status
    );
    match engine.approve(&proposer, &recall.proposal_id, &["DA".into()]) {
        Err(error) => println!("proposer self-approval refused: {error}"),
        Ok(_) => panic!("high-risk self-approval must fail"),
    }
    match engine.apply(&proposer, &recall.proposal_id) {
        Err(error) => println!("proposer apply before approval refused: {error}"),
        Ok(_) => panic!("high-risk apply must wait for a different approver"),
    }
    let approved = engine
        .approve(&reviewer, &recall.proposal_id, &["DA".into()])
        .expect("reviewer approve");
    println!("reviewer approved → {:?}", approved.status);
    let applied_recall = engine
        .apply(&reviewer, &recall.proposal_id)
        .expect("apply approved recall");
    println!("approved recall applied → {:?}", applied_recall.status);
    print_audit(&applied_recall);
    println!();

    println!("== 4. Atomic apply with audit ==");
    let applied = engine
        .apply(&proposer, &preview.proposal_id)
        .expect("apply");
    println!("applied proposal {}", applied.proposal_id);
    println!("journal seq: {}", applied.applied_seq.unwrap_or(0));
    print_audit(&applied);
    println!(
        "production triples after apply: {}",
        production_count(&kg, &proposer)
    );
    println!();

    println!("== 5. Concurrent applies on the same battery ==");
    let first = engine
        .propose(
            &proposer,
            ProposeRequest {
                action_id: "UpdateBatterySoh".into(),
                target: None,
                params: json!({"battery_id":"BAT-001","soh":91})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::PreviewOnly,
            },
        )
        .expect("soh a");
    let second = engine
        .propose(
            &proposer,
            ProposeRequest {
                action_id: "UpdateBatterySoh".into(),
                target: None,
                params: json!({"battery_id":"BAT-001","soh":72})
                    .as_object()
                    .unwrap()
                    .clone(),
                policy: ApplyPolicy::PreviewOnly,
            },
        )
        .expect("soh b");
    let left = {
        let engine = engine.clone();
        let actor = proposer.clone();
        let proposal_id = first.proposal_id.clone();
        std::thread::spawn(move || engine.apply(&actor, &proposal_id))
    };
    let right = {
        let engine = engine.clone();
        let actor = proposer.clone();
        let proposal_id = second.proposal_id.clone();
        std::thread::spawn(move || engine.apply(&actor, &proposal_id))
    };
    let left = left.join().expect("left apply thread");
    let right = right.join().expect("right apply thread");
    let soh_applied = match (&left, &right) {
        (Ok(record), Err(error)) => {
            println!("one apply won: {}", record.proposal_id);
            println!("the other apply was refused: {error}");
            record.clone()
        }
        (Err(error), Ok(record)) => {
            println!("one apply won: {}", record.proposal_id);
            println!("the other apply was refused: {error}");
            record.clone()
        }
        (Ok(_), Ok(_)) => panic!("both concurrent applies must not succeed"),
        (Err(left), Err(right)) => {
            panic!("one concurrent apply must succeed, got {left} and {right}")
        }
    };
    let soh_after_apply = battery_soh(&kg, &proposer);
    println!("battery after the winning apply: {soh_after_apply}");
    assert!(
        soh_after_apply.contains("91") || soh_after_apply.contains("72"),
        "winning SOH proposal must write 91 or 72, got {soh_after_apply}"
    );
    println!();

    println!("== 6. Revert restores the prior battery value ==");
    let before_revert = battery_soh(&kg, &proposer);
    engine
        .revert(&proposer, &soh_applied.proposal_id)
        .expect("revert");
    let soh_after_revert = battery_soh(&kg, &proposer);
    println!("SOH before revert: {before_revert}");
    println!("SOH after revert:  {soh_after_revert}");
    assert!(
        soh_after_revert.contains("80"),
        "revert must restore SOH 80, got {soh_after_revert}"
    );
    println!();

    println!("== 7. Time-travel and replay ==");
    let state = engine
        .state_at(&proposer, &applied.proposal_id)
        .expect("time travel");
    println!(
        "snapshot after repair-order apply: {} triples (seq {})",
        state.triple_count, state.applied_seq
    );
    let replay = engine
        .replay(&proposer, &applied.proposal_id)
        .expect("replay");
    println!("replay matched recorded diff: {}", replay.matched);
    println!("{}", replay.explanation);
    if !replay.matched {
        panic!("replay must reproduce the recorded diff");
    }

    println!("\nDemo finished. No production or demo server was contacted.");
}

fn print_preview(record: &ProposalRecord) {
    println!(
        "added triples: {}  removed triples: {}",
        record.preview.change_set.added.len(),
        record.preview.change_set.removed.len()
    );
    for object in &record.preview.objects {
        let change = if object.created {
            "created"
        } else if object.deleted {
            "deleted"
        } else {
            "updated"
        };
        println!(
            "object {} ({}) {change}",
            object.iri,
            object.object_type.as_deref().unwrap_or("unknown")
        );
        for property in &object.properties {
            println!(
                "  property {}: {} → {}",
                property.predicate,
                property.before.as_deref().unwrap_or("none"),
                property.after.as_deref().unwrap_or("none")
            );
        }
        for link in &object.links {
            println!("  link {} {} {}", link.change, link.predicate, link.target);
        }
    }
    println!("downstream objects:");
    if record.preview.downstream.is_empty() {
        println!("  none");
    } else {
        for item in &record.preview.downstream {
            println!(
                "  {} via {} from {}",
                item.iri, item.via_predicate, item.from_iri
            );
        }
    }
    println!("permission checks:");
    for check in &record.preview.permissions {
        println!(
            "  {} {} — {}",
            if check.allowed { "pass" } else { "fail" },
            check.object_iri,
            check.reason
        );
    }
    println!("submission criteria:");
    for criterion in &record.preview.submission_criteria {
        println!(
            "  {} {} — {}",
            if criterion.passed { "pass" } else { "fail" },
            criterion.code,
            criterion.message
        );
    }
    println!("estimated side effects:");
    for effect in &record.preview.estimated_side_effects {
        println!(
            "  {} {} ({})",
            effect.kind,
            effect.target_object_type,
            if effect.observed {
                "observed on the branch"
            } else {
                "declared, not observed"
            }
        );
    }
    println!(
        "view tree root: {} ({} sections)",
        record.result_handle.view.component,
        record.result_handle.view.children.len()
    );
}

fn print_audit(record: &ProposalRecord) {
    match &record.audit_id {
        Some(audit_id) => println!("audit id: {audit_id}"),
        None => println!("audit id: not recorded (provenance write did not succeed)"),
    }
}

fn production_count(kg: &KnowledgeGraphStore, claims: &IsolationClaims) -> usize {
    kg.query_sparql_for_claims(claims, "SELECT ?s WHERE { ?s ?p ?o }")
        .unwrap()
        .len()
}

fn battery_soh(kg: &KnowledgeGraphStore, claims: &IsolationClaims) -> String {
    let rows = kg
        .query_sparql_for_claims(
            claims,
            "SELECT ?soh WHERE { <https://agentos.ontology/ev/Battery/BAT-001> <https://agentos.ontology/ev/prop/soh> ?soh }",
        )
        .unwrap();
    rows.first()
        .and_then(|row| row.get("soh").or_else(|| row.get("?soh")))
        .map(|value| match value {
            serde_json::Value::String(text) => text.clone(),
            other => other.to_string(),
        })
        .unwrap_or_else(|| "missing".into())
}

fn seed(store: &Arc<Store>, claims: &IsolationClaims) {
    let kg = KnowledgeGraphStore::with_shared_store(store.clone()).unwrap();
    let seed = "\
        <https://agentos.ontology/ev/Vehicle/LVIN123> a <https://agentos.ontology/ev/Vehicle> . \
        <https://agentos.ontology/ev/FaultCode/P0A80> a <https://agentos.ontology/ev/FaultCode> . \
        <https://agentos.ontology/ev/Battery/BAT-001> a <https://agentos.ontology/ev/Battery> . \
        <https://agentos.ontology/ev/Battery/BAT-001> <https://agentos.ontology/ev/prop/soh> \"80\"^^<http://www.w3.org/2001/XMLSchema#decimal> . \
        <https://agentos.ontology/ev/VehicleModel/M-001> a <https://agentos.ontology/ev/VehicleModel> . \
        <https://agentos.ontology/ev/Vehicle/LVIN123> <https://agentos.ontology/ev/hasBattery> <https://agentos.ontology/ev/Battery/BAT-001> .";
    kg.update_for_claims(claims, &ClaimsGraphUpdate::insert_data(seed))
        .unwrap();
}
