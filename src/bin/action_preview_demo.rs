//! End-to-end demonstration of ontology action preview, approval, conflict
//! detection, revert, and time-travel. Uses fictional EV-repair objects only.

use std::sync::Arc;

use oxigraph::store::Store;
use serde_json::json;
use wild_agent_os_core::action_preview::{ActionPreviewEngine, ApplyPolicy, ProposeRequest};
use wild_agent_os_core::isolation::IsolationClaims;
use wild_agent_os_core::knowledge_graph::store::{ClaimsGraphUpdate, KnowledgeGraphStore};

fn main() {
    let proposer =
        IsolationClaims::from_verified("demo-tenant", "repair", "agent-planner").unwrap();
    let reviewer =
        IsolationClaims::from_verified("demo-tenant", "repair", "human-reviewer").unwrap();
    let store = Arc::new(Store::new().expect("in-memory store"));
    seed(&store, &proposer);
    let engine = ActionPreviewEngine::new(store.clone());

    println!("Wild AgentOS — ontology action preview demo");
    println!("All objects below are fictional showcase data.\n");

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
    println!("1. Agent proposed GenerateRepairOrder on an isolated branch.");
    println!(
        "   production unchanged: {}",
        preview.preview.production_unchanged
    );
    println!(
        "   created objects: {}",
        preview
            .preview
            .objects
            .iter()
            .filter(|object| object.created)
            .count()
    );
    println!("   downstream links: {}", preview.preview.downstream.len());
    println!(
        "   permission checks: {}",
        preview.preview.permissions.len()
    );
    println!(
        "   submission criteria: {}",
        preview.preview.submission_criteria.len()
    );
    println!(
        "   estimated side effects: {}",
        preview.preview.estimated_side_effects.len()
    );
    println!(
        "   view sections: {}",
        preview.result_handle.view.children.len()
    );
    for object in &preview.preview.objects {
        println!(
            "   diff {} ({}) created={} properties={} links={}",
            object.iri,
            object.object_type.as_deref().unwrap_or("unknown"),
            object.created,
            object.properties.len(),
            object.links.len()
        );
    }
    println!();

    let applied = engine
        .apply(&proposer, &preview.proposal_id)
        .expect("apply");
    println!(
        "2. Applied proposal {} as journal seq {}.",
        applied.proposal_id,
        applied.applied_seq.unwrap_or(0)
    );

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
        "3. High-risk MarkRecall stayed {:?}; production was not written.",
        recall.status
    );
    let approved = engine
        .approve(&reviewer, &recall.proposal_id)
        .expect("reviewer approve");
    println!("   reviewer approved → {:?}\n", approved.status);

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
    engine
        .apply(&proposer, &first.proposal_id)
        .expect("first soh");
    match engine.apply(&proposer, &second.proposal_id) {
        Err(error) => println!("4. Concurrent SOH proposals: second apply refused ({error})."),
        Ok(_) => panic!("expected conflict"),
    }

    let state = engine
        .state_at(&proposer, &applied.proposal_id)
        .expect("time travel");
    println!(
        "5. Time-travel to repair-order proposal: {} triples.",
        state.triple_count
    );
    let replay = engine
        .replay(&proposer, &applied.proposal_id)
        .expect("replay");
    println!("   replay matched recorded diff: {}", replay.matched);
    println!("   {}", replay.explanation);

    engine
        .revert(&proposer, &first.proposal_id)
        .expect("revert");
    println!("6. Reverted the battery SOH change with the inverse change set.");
    println!("\nDemo finished without writing any non-demo environment.");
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
