//! Impact preview: object/link/property diff, downstream links, permissions,
//! submission criteria, guardrails, and estimated side effects.

use std::collections::{BTreeMap, BTreeSet};

use oxigraph::store::Store;

use crate::api::http::ontology_guardrails::EffectiveGuardrails;
use crate::isolation::IsolationClaims;
use crate::knowledge_graph::ontology_layer::{ActionType, OntologyDefinition, SideEffectKind};

use super::effects;
use super::error::PreviewError;
use super::graph;
use super::types::{
    ChangeSet, CriterionResult, DownstreamObject, EstimatedSideEffect, ImpactPreview, LinkDiff,
    ObjectDiff, PermissionCheck, PropertyDiff, ProposeRequest, Triple,
};

const RDF_TYPE: &str = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>";

pub struct PreviewInput<'a> {
    pub store: &'a Store,
    pub claims: &'a IsolationClaims,
    pub ontology: &'a OntologyDefinition,
    pub action: &'a ActionType,
    pub request: &'a ProposeRequest,
    pub before: &'a [Triple],
    pub after: &'a [Triple],
    pub change_set: &'a ChangeSet,
    pub guardrails: &'a EffectiveGuardrails,
    pub policy_high_risk: bool,
    pub branch: &'a str,
}

pub fn compute_preview(input: PreviewInput<'_>) -> Result<ImpactPreview, PreviewError> {
    let PreviewInput {
        store,
        claims,
        ontology,
        action,
        request,
        before,
        after,
        change_set,
        guardrails,
        policy_high_risk,
        branch,
    } = input;
    let objects = object_diffs(ontology, before, after, change_set);
    let downstream = downstream_objects(ontology, after, change_set);
    let permissions = permission_checks(claims, ontology, change_set, after);
    let submission_criteria = submission_criteria(claims, action, request, store, branch)?;
    let guardrail_violations = branch_guardrails(store, branch, change_set, guardrails)?;
    let estimated_side_effects = estimate_side_effects(action, change_set, after);
    let high_risk = effects::is_high_risk_action(&action.id) || policy_high_risk;
    Ok(ImpactPreview {
        change_set: change_set.clone(),
        objects,
        downstream,
        permissions,
        submission_criteria,
        guardrail_violations,
        estimated_side_effects,
        high_risk,
        production_unchanged: true,
    })
}

fn object_diffs(
    ontology: &OntologyDefinition,
    before: &[Triple],
    after: &[Triple],
    change_set: &ChangeSet,
) -> Vec<ObjectDiff> {
    let before_by_subject = group_by_subject(before);
    let after_by_subject = group_by_subject(after);
    let link_iris: BTreeSet<String> = ontology
        .link_types
        .iter()
        .map(|link| format!("<{}>", link.iri))
        .collect();
    change_set
        .touched_subjects()
        .into_iter()
        .map(|subject| {
            let before_triples = before_by_subject.get(&subject).cloned().unwrap_or_default();
            let after_triples = after_by_subject.get(&subject).cloned().unwrap_or_default();
            let created = before_triples.is_empty() && !after_triples.is_empty();
            let deleted = !before_triples.is_empty() && after_triples.is_empty();
            ObjectDiff {
                object_type: object_type_of(ontology, &after_triples)
                    .or_else(|| object_type_of(ontology, &before_triples)),
                iri: subject,
                created,
                deleted,
                properties: property_diffs(&before_triples, &after_triples, &link_iris),
                links: link_diffs(&before_triples, &after_triples, &link_iris),
            }
        })
        .collect()
}

fn property_diffs(
    before: &[Triple],
    after: &[Triple],
    link_iris: &BTreeSet<String>,
) -> Vec<PropertyDiff> {
    let mut predicates: BTreeSet<String> = BTreeSet::new();
    for triple in before.iter().chain(after.iter()) {
        if triple.predicate != RDF_TYPE && !link_iris.contains(&triple.predicate) {
            predicates.insert(triple.predicate.clone());
        }
    }
    predicates
        .into_iter()
        .filter_map(|predicate| {
            let before_value = first_object(before, &predicate);
            let after_value = first_object(after, &predicate);
            if before_value == after_value {
                None
            } else {
                Some(PropertyDiff {
                    predicate,
                    before: before_value,
                    after: after_value,
                })
            }
        })
        .collect()
}

fn link_diffs(before: &[Triple], after: &[Triple], link_iris: &BTreeSet<String>) -> Vec<LinkDiff> {
    let before_links: BTreeSet<(String, String)> = before
        .iter()
        .filter(|triple| link_iris.contains(&triple.predicate))
        .map(|triple| (triple.predicate.clone(), triple.object.clone()))
        .collect();
    let after_links: BTreeSet<(String, String)> = after
        .iter()
        .filter(|triple| link_iris.contains(&triple.predicate))
        .map(|triple| (triple.predicate.clone(), triple.object.clone()))
        .collect();
    let mut diffs = Vec::new();
    for (predicate, target) in after_links.difference(&before_links) {
        diffs.push(LinkDiff {
            predicate: predicate.clone(),
            target: target.clone(),
            change: "added".into(),
        });
    }
    for (predicate, target) in before_links.difference(&after_links) {
        diffs.push(LinkDiff {
            predicate: predicate.clone(),
            target: target.clone(),
            change: "removed".into(),
        });
    }
    diffs
}

fn downstream_objects(
    ontology: &OntologyDefinition,
    after: &[Triple],
    change_set: &ChangeSet,
) -> Vec<DownstreamObject> {
    let link_iris: BTreeSet<String> = ontology
        .link_types
        .iter()
        .map(|link| format!("<{}>", link.iri))
        .collect();
    let touched: BTreeSet<String> = change_set.touched_subjects().into_iter().collect();
    let after_by_subject = group_by_subject(after);
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    for triple in after {
        if !touched.contains(&triple.subject) || !link_iris.contains(&triple.predicate) {
            continue;
        }
        if !seen.insert((triple.subject.clone(), triple.object.clone())) {
            continue;
        }
        let neighbor = after_by_subject
            .get(&triple.object)
            .cloned()
            .unwrap_or_default();
        out.push(DownstreamObject {
            iri: triple.object.clone(),
            via_predicate: triple.predicate.clone(),
            from_iri: triple.subject.clone(),
            object_type: object_type_of(ontology, &neighbor),
        });
    }
    // Incoming links: objects that point at a changed object.
    for triple in after {
        if touched.contains(&triple.object) && link_iris.contains(&triple.predicate) {
            if !seen.insert((triple.subject.clone(), triple.object.clone())) {
                continue;
            }
            let neighbor = after_by_subject
                .get(&triple.subject)
                .cloned()
                .unwrap_or_default();
            out.push(DownstreamObject {
                iri: triple.subject.clone(),
                via_predicate: triple.predicate.clone(),
                from_iri: triple.object.clone(),
                object_type: object_type_of(ontology, &neighbor),
            });
        }
    }
    out
}

fn permission_checks(
    claims: &IsolationClaims,
    ontology: &OntologyDefinition,
    change_set: &ChangeSet,
    after: &[Triple],
) -> Vec<PermissionCheck> {
    let allowed_prefixes = [
        "https://agentos.ontology/ev/",
        "http://www.w3.org/2000/01/rdf-schema#",
        "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
    ];
    let after_by_subject = group_by_subject(after);
    change_set
        .touched_subjects()
        .into_iter()
        .map(|subject| {
            if claims.actor_id().is_empty() {
                return PermissionCheck {
                    object_iri: subject,
                    allowed: false,
                    reason: "verified actor identity is required".into(),
                };
            }
            let triples = after_by_subject.get(&subject).cloned().unwrap_or_default();
            let unknown_predicate = change_set
                .added
                .iter()
                .chain(change_set.removed.iter())
                .filter(|triple| triple.subject == subject)
                .any(|triple| {
                    let pred = triple.predicate.trim_matches(|ch| ch == '<' || ch == '>');
                    !allowed_prefixes
                        .iter()
                        .any(|prefix| pred.starts_with(prefix))
                });
            if unknown_predicate {
                return PermissionCheck {
                    object_iri: subject,
                    allowed: false,
                    reason: "change writes a predicate outside the ontology vocabulary".into(),
                };
            }
            if !triples.is_empty() && object_type_of(ontology, &triples).is_none() {
                return PermissionCheck {
                    object_iri: subject,
                    allowed: false,
                    reason: "changed object is not an instance of a known object type".into(),
                };
            }
            PermissionCheck {
                object_iri: subject,
                allowed: true,
                reason: format!(
                    "actor {} may edit this object in tenant {} / project {}",
                    claims.actor_id(),
                    claims.tenant_id(),
                    claims.project_id()
                ),
            }
        })
        .collect()
}

fn submission_criteria(
    claims: &IsolationClaims,
    action: &ActionType,
    request: &ProposeRequest,
    store: &Store,
    branch: &str,
) -> Result<Vec<CriterionResult>, PreviewError> {
    let mut results = vec![CriterionResult {
        code: "verified_actor".into(),
        passed: !claims.actor_id().is_empty(),
        message: "proposal requires a verified actor identity".into(),
    }];
    for param in &action.parameters {
        if param.required {
            let present = request
                .params
                .get(&param.name)
                .map(|value| match value {
                    serde_json::Value::String(text) => !text.trim().is_empty(),
                    serde_json::Value::Number(_) => true,
                    _ => false,
                })
                .unwrap_or(false);
            results.push(CriterionResult {
                code: format!("param_{}", param.name),
                passed: present,
                message: format!("required parameter {} must be present", param.name),
            });
        }
    }
    if action.id == "UpdateBatterySoh" {
        let soh = request.params.get("soh").and_then(|value| match value {
            serde_json::Value::Number(number) => number.as_f64(),
            serde_json::Value::String(text) => text.parse().ok(),
            _ => None,
        });
        results.push(CriterionResult {
            code: "soh_range".into(),
            passed: soh.is_some_and(|value| (0.0..=100.0).contains(&value)),
            message: "battery SOH must be between 0 and 100".into(),
        });
    }
    if action.id == "GenerateRepairOrder" {
        if let Some(vin) = request.params.get("vehicle_vin").and_then(|v| v.as_str()) {
            let iri = effects::instance_iri("Vehicle", vin);
            let exists = !graph::query_graph(
                store,
                branch,
                &format!("SELECT ?o WHERE {{ <{iri}> ?p ?o }} LIMIT 1"),
            )?
            .is_empty();
            results.push(CriterionResult {
                code: "vehicle_exists".into(),
                passed: exists,
                message: "target vehicle must exist on the proposal branch".into(),
            });
        }
    }
    Ok(results)
}

fn branch_guardrails(
    store: &Store,
    branch: &str,
    change_set: &ChangeSet,
    policy: &EffectiveGuardrails,
) -> Result<Vec<String>, PreviewError> {
    let mut violations = Vec::new();
    let delta = change_set.added.len() + change_set.removed.len();
    if delta > policy.max_triples {
        violations.push(format!(
            "triple_cap: change set size {delta} exceeds limit {}",
            policy.max_triples
        ));
    }
    for triple in &change_set.added {
        let predicate = triple.predicate.trim_matches(|ch| ch == '<' || ch == '>');
        if !policy
            .allowed_predicate_prefixes
            .iter()
            .any(|prefix| predicate.starts_with(prefix))
        {
            violations.push(
                "predicate_whitelist: change set writes a predicate outside the allow list".into(),
            );
            break;
        }
    }
    for assertion in &policy.assertions {
        let rows = graph::query_graph(store, branch, &assertion.query)?;
        if rows
            .first()
            .and_then(|row| row.get("result"))
            .and_then(|value| value.as_bool())
            .unwrap_or(false)
        {
            violations.push(format!(
                "assertion:{}: SPARQL ASK assertion failed",
                assertion.code
            ));
        }
    }
    Ok(violations)
}

fn estimate_side_effects(
    action: &ActionType,
    change_set: &ChangeSet,
    after: &[Triple],
) -> Vec<EstimatedSideEffect> {
    action
        .side_effects
        .iter()
        .map(|effect| {
            let type_iri = format!("<{}>", effects::term_iri(&effect.target_object_type));
            let observed = match effect.kind {
                SideEffectKind::CreateObject => after.iter().any(|triple| {
                    triple.predicate == RDF_TYPE
                        && triple.object == type_iri
                        && change_set
                            .added
                            .iter()
                            .any(|added| added.subject == triple.subject)
                }),
                SideEffectKind::UpdateProperty => !change_set.added.is_empty(),
                SideEffectKind::CreateLink => change_set.added.iter().any(|triple| {
                    triple
                        .predicate
                        .contains(&format!("/{}", effect.target_object_type))
                        || after.iter().any(|candidate| {
                            candidate.predicate == RDF_TYPE && candidate.object == type_iri
                        })
                }),
            };
            EstimatedSideEffect {
                kind: format!("{:?}", effect.kind),
                target_object_type: effect.target_object_type.clone(),
                description: effect.description.clone(),
                observed,
            }
        })
        .collect()
}

fn group_by_subject(triples: &[Triple]) -> BTreeMap<String, Vec<Triple>> {
    let mut map: BTreeMap<String, Vec<Triple>> = BTreeMap::new();
    for triple in triples {
        map.entry(triple.subject.clone())
            .or_default()
            .push(triple.clone());
    }
    map
}

fn object_type_of(ontology: &OntologyDefinition, triples: &[Triple]) -> Option<String> {
    let type_object = triples
        .iter()
        .find(|triple| triple.predicate == RDF_TYPE)
        .map(|triple| {
            triple
                .object
                .trim_matches(|ch| ch == '<' || ch == '>')
                .to_string()
        })?;
    ontology
        .object_types
        .iter()
        .find(|object| object.iri == type_object)
        .map(|object| object.id.clone())
}

fn first_object(triples: &[Triple], predicate: &str) -> Option<String> {
    triples
        .iter()
        .find(|triple| triple.predicate == predicate)
        .map(|triple| triple.object.clone())
}
