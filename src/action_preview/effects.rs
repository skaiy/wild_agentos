//! Builtin action effect builders executed against a claims-minted branch.
//!
//! Parameter contracts and SPARQL shapes match the existing invoke path.
//! Existence checks run on the branch overlay so a proposal sees the same
//! isolated state it will later apply.

use oxigraph::store::Store;
use serde_json::{json, Value};

use crate::knowledge_graph::store::ClaimsGraphUpdate;

use super::error::PreviewError;
use super::graph;
use super::types::ProposeRequest;

const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
const RDFS_LABEL: &str = "http://www.w3.org/2000/01/rdf-schema#label";
const XSD_DECIMAL: &str = "http://www.w3.org/2001/XMLSchema#decimal";

pub const EXECUTABLE_ACTIONS: &[&str] = &[
    "GenerateRepairOrder",
    "UpdateBatterySoh",
    "MarkRecall",
    "AppendFaq",
];

pub fn is_high_risk_action(action_id: &str) -> bool {
    action_id == "MarkRecall"
}

pub struct BuiltEffects {
    pub statements: Vec<ClaimsGraphUpdate>,
    pub result_meta: Value,
}

pub fn build_effects(
    store: &Store,
    branch: &str,
    request: &ProposeRequest,
    now: &str,
) -> Result<BuiltEffects, PreviewError> {
    match request.action_id.as_str() {
        "GenerateRepairOrder" => generate_repair_order(store, branch, request, now),
        "UpdateBatterySoh" => update_battery_soh(store, branch, request, now),
        "MarkRecall" => mark_recall(store, branch, request, now),
        "AppendFaq" => append_faq(store, branch, request),
        other => Err(PreviewError::Unprocessable(format!(
            "action {other} is declared but not executable"
        ))),
    }
}

fn generate_repair_order(
    store: &Store,
    branch: &str,
    request: &ProposeRequest,
    now: &str,
) -> Result<BuiltEffects, PreviewError> {
    let fault_code = request
        .target
        .clone()
        .ok_or_else(|| PreviewError::InvalidRequest("missing target (fault code key)".into()))?;
    let vin = required_str(&request.params, "vehicle_vin")?;
    if !object_exists(store, branch, &instance_iri("Vehicle", &vin))? {
        return Err(PreviewError::Unprocessable(format!(
            "precondition failed: vehicle VIN is not in the ontology ({vin})"
        )));
    }
    if !object_exists(store, branch, &instance_iri("FaultCode", &fault_code))? {
        return Err(PreviewError::Unprocessable(format!(
            "precondition failed: fault code is not in the ontology ({fault_code})"
        )));
    }
    let order_id = format!("RO-{}", uuid::Uuid::new_v4().hyphenated());
    let order_iri = instance_iri("RepairOrder", &order_id);
    let mut triples = vec![
        format!("<{order_iri}> <{RDF_TYPE}> <{}>", term_iri("RepairOrder")),
        format!(
            "<{order_iri}> <{}> {}",
            prop_iri("order_id"),
            lit(&order_id)
        ),
        format!("<{order_iri}> <{}> {}", prop_iri("vehicle_vin"), lit(&vin)),
        format!(
            "<{order_iri}> <{}> {}",
            prop_iri("fault_code"),
            lit(&fault_code)
        ),
        format!("<{order_iri}> <{}> {}", prop_iri("status"), lit("待处理")),
        format!("<{order_iri}> <{}> {}", prop_iri("created_at"), lit(now)),
        format!(
            "<{order_iri}> <{}> <{}>",
            term_iri("forVehicle"),
            instance_iri("Vehicle", &vin)
        ),
        format!(
            "<{order_iri}> <{}> <{}>",
            term_iri("diagnoses"),
            instance_iri("FaultCode", &fault_code)
        ),
        format!("<{order_iri}> <{RDFS_LABEL}> {}", lit(&order_id)),
    ];
    if let Some(assigned) = optional_str(&request.params, "assigned_to") {
        triples.push(format!(
            "<{order_iri}> <{}> {}",
            prop_iri("assigned_to"),
            lit(&assigned)
        ));
    }
    if let Some(cost) = optional_num(&request.params, "estimated_cost") {
        triples.push(format!(
            "<{order_iri}> <{}> {}",
            prop_iri("estimated_cost"),
            lit_decimal(cost)
        ));
    }
    Ok(BuiltEffects {
        statements: vec![ClaimsGraphUpdate::insert_data(format!(
            "{} .",
            triples.join(" .\n")
        ))],
        result_meta: json!({
            "order_id": order_id,
            "order_iri": order_iri,
            "vehicle": instance_iri("Vehicle", &vin),
            "fault_code": instance_iri("FaultCode", &fault_code),
        }),
    })
}

fn update_battery_soh(
    store: &Store,
    branch: &str,
    request: &ProposeRequest,
    now: &str,
) -> Result<BuiltEffects, PreviewError> {
    let battery_id = required_str(&request.params, "battery_id")?;
    let soh = optional_num(&request.params, "soh")
        .ok_or_else(|| PreviewError::InvalidRequest("soh must be a number".into()))?;
    if !(0.0..=100.0).contains(&soh) {
        return Err(PreviewError::Unprocessable(
            "precondition failed: SOH must be between 0 and 100".into(),
        ));
    }
    let battery_iri = instance_iri("Battery", &battery_id);
    if !object_exists(store, branch, &battery_iri)? {
        return Err(PreviewError::Unprocessable(format!(
            "precondition failed: battery object does not exist ({battery_id})"
        )));
    }
    let mut statements = upsert_prop(&battery_iri, &prop_iri("soh"), &lit_decimal(soh));
    statements.extend(upsert_prop(
        &battery_iri,
        &prop_iri("soh_updated_at"),
        &lit(now),
    ));
    Ok(BuiltEffects {
        statements,
        result_meta: json!({ "battery": battery_iri, "soh": soh }),
    })
}

fn mark_recall(
    store: &Store,
    branch: &str,
    request: &ProposeRequest,
    now: &str,
) -> Result<BuiltEffects, PreviewError> {
    let model_id = required_str(&request.params, "model_id")?;
    let reason = required_str(&request.params, "recall_reason")?;
    let model_iri = instance_iri("VehicleModel", &model_id);
    if !object_exists(store, branch, &model_iri)? {
        return Err(PreviewError::Unprocessable(format!(
            "precondition failed: vehicle model does not exist ({model_id})"
        )));
    }
    let mut statements = upsert_prop(&model_iri, &prop_iri("recalled"), &lit("true"));
    statements.extend(upsert_prop(
        &model_iri,
        &prop_iri("recall_reason"),
        &lit(&reason),
    ));
    statements.extend(upsert_prop(
        &model_iri,
        &prop_iri("recall_marked_at"),
        &lit(now),
    ));
    Ok(BuiltEffects {
        statements,
        result_meta: json!({ "model": model_iri, "recalled": true, "recall_reason": reason }),
    })
}

fn append_faq(
    store: &Store,
    branch: &str,
    request: &ProposeRequest,
) -> Result<BuiltEffects, PreviewError> {
    let code = request
        .target
        .clone()
        .or_else(|| optional_str(&request.params, "code"))
        .ok_or_else(|| {
            PreviewError::InvalidRequest("missing target/code (fault code key)".into())
        })?;
    let question = required_str(&request.params, "question")?;
    let answer = required_str(&request.params, "answer")?;
    if !object_exists(store, branch, &instance_iri("FaultCode", &code))? {
        return Err(PreviewError::Unprocessable(format!(
            "precondition failed: fault code object does not exist ({code})"
        )));
    }
    let faq_id = format!("FAQ-{}", uuid::Uuid::new_v4().hyphenated());
    let faq_iri = instance_iri("FAQ", &faq_id);
    let triples = [
        format!("<{faq_iri}> <{RDF_TYPE}> <{}>", term_iri("FAQ")),
        format!("<{faq_iri}> <{}> {}", prop_iri("faq_id"), lit(&faq_id)),
        format!("<{faq_iri}> <{}> {}", prop_iri("question"), lit(&question)),
        format!("<{faq_iri}> <{}> {}", prop_iri("answer"), lit(&answer)),
        format!("<{faq_iri}> <{RDFS_LABEL}> {}", lit(&question)),
        format!(
            "<{}> <{}> <{faq_iri}>",
            instance_iri("FaultCode", &code),
            term_iri("relatedFaq")
        ),
    ];
    Ok(BuiltEffects {
        statements: vec![ClaimsGraphUpdate::insert_data(format!(
            "{} .",
            triples.join(" .\n")
        ))],
        result_meta: json!({
            "faq_id": faq_id,
            "faq_iri": faq_iri,
            "fault_code": instance_iri("FaultCode", &code),
        }),
    })
}

fn object_exists(store: &Store, branch: &str, iri: &str) -> Result<bool, PreviewError> {
    let rows = graph::query_graph(
        store,
        branch,
        &format!("SELECT ?o WHERE {{ <{iri}> ?p ?o }} LIMIT 1"),
    )?;
    Ok(!rows.is_empty())
}

fn upsert_prop(subject: &str, predicate: &str, object: &str) -> Vec<ClaimsGraphUpdate> {
    vec![
        ClaimsGraphUpdate::delete_where(format!("<{subject}> <{predicate}> ?old")),
        ClaimsGraphUpdate::insert_data(format!("<{subject}> <{predicate}> {object}")),
    ]
}

fn required_str(
    params: &serde_json::Map<String, Value>,
    name: &str,
) -> Result<String, PreviewError> {
    optional_str(params, name)
        .ok_or_else(|| PreviewError::InvalidRequest(format!("missing required parameter {name}")))
}

fn optional_str(params: &serde_json::Map<String, Value>, name: &str) -> Option<String> {
    match params.get(name) {
        Some(Value::String(value)) if !value.trim().is_empty() => Some(value.clone()),
        Some(Value::Number(value)) => Some(value.to_string()),
        _ => None,
    }
}

fn optional_num(params: &serde_json::Map<String, Value>, name: &str) -> Option<f64> {
    match params.get(name) {
        Some(Value::Number(value)) => value.as_f64(),
        Some(Value::String(value)) => value.trim().parse().ok(),
        _ => None,
    }
}

pub fn instance_iri(object_type: &str, key: &str) -> String {
    format!(
        "https://agentos.ontology/ev/{object_type}/{}",
        iri_safe(key)
    )
}

pub fn term_iri(name: &str) -> String {
    format!("https://agentos.ontology/ev/{name}")
}

pub fn prop_iri(name: &str) -> String {
    format!("https://agentos.ontology/ev/prop/{name}")
}

fn iri_safe(value: &str) -> String {
    value
        .chars()
        .map(|ch| {
            if ch.is_whitespace()
                || matches!(ch, '<' | '>' | '"' | '{' | '}' | '|' | '^' | '`' | '\\')
            {
                '_'
            } else {
                ch
            }
        })
        .collect()
}

fn lit(value: &str) -> String {
    format!("\"{}\"", sparql_literal(value))
}

fn lit_decimal(value: f64) -> String {
    format!("\"{value}\"^^<{XSD_DECIMAL}>")
}

fn sparql_literal(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}
