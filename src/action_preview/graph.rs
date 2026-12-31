//! Claims-minted graph helpers for action-preview branches, journals, and snapshots.
//!
//! Callers never supply a graph IRI. Every name is derived from verified
//! [`IsolationClaims`] plus an opaque identifier.

#![allow(deprecated)]

use std::collections::BTreeSet;

use oxigraph::model::{GraphNameRef, NamedNodeRef, Term};
use oxigraph::sparql::QueryResults;
use oxigraph::store::Store;

use crate::isolation::IsolationClaims;
use crate::knowledge_graph::store::ClaimsGraphUpdate;

use super::error::PreviewError;
use super::types::{ChangeSet, Triple};

const PROPOSAL_JSON_PRED: &str = "https://wildagentos.org/ontology/action-preview#json";
const JOURNAL_JSON_PRED: &str = "https://wildagentos.org/ontology/action-preview#journal";

pub fn validate_opaque_id(value: &str, kind: &str) -> Result<(), PreviewError> {
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(PreviewError::InvalidRequest(format!(
            "{kind} must contain only ASCII letters, digits, '-' or '_'"
        )));
    }
    Ok(())
}

pub fn production_graph(claims: &IsolationClaims) -> Result<String, PreviewError> {
    claims
        .graph_iri()
        .map_err(|error| PreviewError::Storage(error.to_string()))
}

pub fn branch_graph(claims: &IsolationClaims, proposal_id: &str) -> Result<String, PreviewError> {
    validate_opaque_id(proposal_id, "proposal identifier")?;
    Ok(format!(
        "{}/action-branch/{proposal_id}",
        production_graph(claims)?
    ))
}

pub fn snapshot_graph(claims: &IsolationClaims, snapshot_id: &str) -> Result<String, PreviewError> {
    validate_opaque_id(snapshot_id, "snapshot identifier")?;
    Ok(format!(
        "{}/action-snapshot/{snapshot_id}",
        production_graph(claims)?
    ))
}

pub fn proposal_graph(claims: &IsolationClaims) -> Result<String, PreviewError> {
    Ok(format!("{}/action-proposals", production_graph(claims)?))
}

pub fn journal_graph(claims: &IsolationClaims) -> Result<String, PreviewError> {
    Ok(format!("{}/action-journal", production_graph(claims)?))
}

pub fn copy_graph(store: &Store, from: &str, to: &str) -> Result<(), PreviewError> {
    store
        .update(&format!("COPY SILENT GRAPH <{from}> TO <{to}>"))
        .map_err(|error| PreviewError::Storage(format!("graph copy failed: {error}")))
}

pub fn drop_graph(store: &Store, graph: &str) -> Result<(), PreviewError> {
    store
        .update(&format!("DROP SILENT GRAPH <{graph}>"))
        .map_err(|error| PreviewError::Storage(format!("graph drop failed: {error}")))
}

pub fn update_graph(
    store: &Store,
    graph: &str,
    update: &ClaimsGraphUpdate,
) -> Result<(), PreviewError> {
    let payload = match update {
        ClaimsGraphUpdate::InsertData(triples) => triples,
        ClaimsGraphUpdate::DeleteWhere(pattern) => pattern,
    };
    if payload.to_uppercase().contains("GRAPH") {
        return Err(PreviewError::InvalidRequest(
            "branch updates must not contain GRAPH".into(),
        ));
    }
    let sparql = match update {
        ClaimsGraphUpdate::InsertData(triples) => {
            format!("INSERT DATA {{ GRAPH <{graph}> {{ {triples} }} }}")
        }
        ClaimsGraphUpdate::DeleteWhere(pattern) => {
            format!("DELETE WHERE {{ GRAPH <{graph}> {{ {pattern} }} }}")
        }
    };
    store
        .update(&sparql)
        .map_err(|error| PreviewError::Storage(format!("branch update failed: {error}")))
}

pub fn query_graph(
    store: &Store,
    graph: &str,
    sparql: &str,
) -> Result<Vec<serde_json::Value>, PreviewError> {
    if sparql.to_uppercase().contains("GRAPH") {
        return Err(PreviewError::InvalidRequest(
            "scoped queries must not contain GRAPH".into(),
        ));
    }
    let wrapped = wrap_in_named_graph(sparql, &format!("<{graph}>"));
    let results = store
        .query(&wrapped)
        .map_err(|error| PreviewError::Storage(format!("branch query failed: {error}")))?;
    let mut values = Vec::new();
    match results {
        QueryResults::Solutions(solutions) => {
            for solution in solutions {
                let solution = solution.map_err(|error| {
                    PreviewError::Storage(format!("failed to read query result: {error}"))
                })?;
                let mut obj = serde_json::Map::new();
                for (var, value) in solution.iter() {
                    obj.insert(
                        var.to_string(),
                        serde_json::Value::String(normalize_term(&value.to_string())),
                    );
                }
                values.push(serde_json::Value::Object(obj));
            }
        }
        QueryResults::Boolean(flag) => {
            values.push(serde_json::json!({ "result": flag }));
        }
        QueryResults::Graph(_) => {}
    }
    Ok(values)
}

pub fn list_triples(store: &Store, graph: &str) -> Result<Vec<Triple>, PreviewError> {
    let graph_name = NamedNodeRef::new(graph)
        .map_err(|error| PreviewError::Storage(format!("invalid graph IRI: {error}")))?;
    let mut triples = Vec::new();
    for quad in store.iter() {
        let quad =
            quad.map_err(|error| PreviewError::Storage(format!("graph scan failed: {error}")))?;
        if quad.graph_name.as_ref() == GraphNameRef::NamedNode(graph_name) {
            triples.push(Triple {
                subject: encode_subject(&quad.subject),
                predicate: format!("<{}>", quad.predicate.as_str()),
                object: encode_term(&quad.object),
            });
        }
    }
    triples.sort();
    Ok(triples)
}

pub fn diff_triples(before: &[Triple], after: &[Triple]) -> ChangeSet {
    let before_set: BTreeSet<String> = before.iter().map(Triple::key).collect();
    let after_set: BTreeSet<String> = after.iter().map(Triple::key).collect();
    let added = after
        .iter()
        .filter(|triple| !before_set.contains(&triple.key()))
        .cloned()
        .collect();
    let removed = before
        .iter()
        .filter(|triple| !after_set.contains(&triple.key()))
        .cloned()
        .collect();
    ChangeSet { added, removed }
}

pub fn fingerprint(triples: &[Triple]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    for triple in triples {
        hasher.update(triple.key().as_bytes());
        hasher.update(b"\n");
    }
    hex::encode(hasher.finalize())
}

pub fn fingerprint_subjects(triples: &[Triple], subjects: &[String]) -> String {
    let wanted: BTreeSet<&str> = subjects.iter().map(String::as_str).collect();
    let filtered: Vec<Triple> = triples
        .iter()
        .filter(|triple| wanted.contains(triple.subject.as_str()))
        .cloned()
        .collect();
    fingerprint(&filtered)
}

pub fn apply_changeset(
    store: &Store,
    graph: &str,
    change_set: &ChangeSet,
) -> Result<(), PreviewError> {
    let mut ops = Vec::new();
    if !change_set.removed.is_empty() {
        ops.push(format!(
            "DELETE DATA {{ GRAPH <{graph}> {{\n  {}\n}} }}",
            triples_to_sparql(&change_set.removed)
        ));
    }
    if !change_set.added.is_empty() {
        ops.push(format!(
            "INSERT DATA {{ GRAPH <{graph}> {{\n  {}\n}} }}",
            triples_to_sparql(&change_set.added)
        ));
    }
    if ops.is_empty() {
        return Ok(());
    }
    store
        .update(&ops.join(" ; "))
        .map_err(|error| PreviewError::Storage(format!("atomic change-set apply failed: {error}")))
}

pub fn delete_json_record(
    store: &Store,
    graph: &str,
    subject: &str,
    predicate: &str,
) -> Result<(), PreviewError> {
    let delete = format!("DELETE WHERE {{ GRAPH <{graph}> {{ <{subject}> <{predicate}> ?old }} }}");
    store
        .update(&delete)
        .map_err(|error| PreviewError::Storage(format!("record delete failed: {error}")))
}

pub fn write_json_record(
    store: &Store,
    graph: &str,
    subject: &str,
    predicate: &str,
    json: &str,
) -> Result<(), PreviewError> {
    // One SPARQL update replaces the previous literal. A crash cannot leave
    // the subject with the old value deleted and the new value missing.
    let sparql = format!(
        "DELETE {{ GRAPH <{graph}> {{ <{subject}> <{predicate}> ?old }} }} \
         INSERT {{ GRAPH <{graph}> {{ <{subject}> <{predicate}> \"{}\" }} }} \
         WHERE {{ OPTIONAL {{ GRAPH <{graph}> {{ <{subject}> <{predicate}> ?old }} }} }}",
        escape_literal(json)
    );
    store
        .update(&sparql)
        .map_err(|error| PreviewError::Storage(format!("record write failed: {error}")))
}

pub fn read_json_records(
    store: &Store,
    graph: &str,
    predicate: &str,
) -> Result<Vec<String>, PreviewError> {
    let query = format!("SELECT ?json WHERE {{ GRAPH <{graph}> {{ ?s <{predicate}> ?json }} }}");
    let results = store
        .query(&query)
        .map_err(|error| PreviewError::Storage(format!("record query failed: {error}")))?;
    let mut out = Vec::new();
    if let QueryResults::Solutions(solutions) = results {
        for solution in solutions {
            let solution = solution.map_err(|error| {
                PreviewError::Storage(format!("failed to read record: {error}"))
            })?;
            if let Some(value) = solution.get("json") {
                out.push(literal_value(value));
            }
        }
    }
    Ok(out)
}

pub fn proposal_subject(proposal_id: &str) -> String {
    format!("https://wildagentos.org/ontology/action-preview/proposal/{proposal_id}")
}

pub fn journal_subject(seq: u64) -> String {
    format!("https://wildagentos.org/ontology/action-preview/journal/{seq}")
}

pub fn proposal_predicate() -> &'static str {
    PROPOSAL_JSON_PRED
}

pub fn journal_predicate() -> &'static str {
    JOURNAL_JSON_PRED
}

fn triples_to_sparql(triples: &[Triple]) -> String {
    triples
        .iter()
        .map(|triple| {
            format!(
                "{} {} {} .",
                triple.subject, triple.predicate, triple.object
            )
        })
        .collect::<Vec<_>>()
        .join("\n  ")
}

fn encode_subject(subject: &oxigraph::model::NamedOrBlankNode) -> String {
    match subject {
        oxigraph::model::NamedOrBlankNode::NamedNode(node) => format!("<{}>", node.as_str()),
        oxigraph::model::NamedOrBlankNode::BlankNode(node) => format!("_:{}", node.as_str()),
    }
}

fn encode_term(term: &Term) -> String {
    match term {
        Term::NamedNode(node) => format!("<{}>", node.as_str()),
        Term::BlankNode(node) => format!("_:{}", node.as_str()),
        Term::Literal(literal) => literal.to_string(),
        other => other.to_string(),
    }
}

fn normalize_term(value: &str) -> String {
    value
        .trim_start_matches('<')
        .trim_end_matches('>')
        .to_string()
}

fn literal_value(term: &Term) -> String {
    match term {
        Term::Literal(literal) => literal.value().to_string(),
        other => other.to_string(),
    }
}

fn escape_literal(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

fn wrap_in_named_graph(sparql: &str, graph: &str) -> String {
    let upper = sparql.to_uppercase();
    let open_abs = match upper.find("WHERE") {
        Some(where_pos) => {
            let after_where = &sparql[where_pos + 5..];
            match after_where.find('{') {
                Some(open_rel) => where_pos + 5 + open_rel,
                None => return sparql.to_string(),
            }
        }
        None => match sparql.find('{') {
            Some(open_pos) => open_pos,
            None => return sparql.to_string(),
        },
    };
    let bytes = sparql.as_bytes();
    let mut depth = 0usize;
    let mut close_abs = None;
    for (i, &byte) in bytes.iter().enumerate().skip(open_abs) {
        match byte {
            b'{' => depth += 1,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    close_abs = Some(i);
                    break;
                }
            }
            _ => {}
        }
    }
    let Some(close_abs) = close_abs else {
        return sparql.to_string();
    };
    let prefix = &sparql[..=open_abs];
    let inner = sparql[open_abs + 1..close_abs].trim();
    let suffix = sparql[close_abs + 1..].trim();
    if suffix.is_empty() {
        format!("{prefix} GRAPH {graph} {{ {inner} }} }}")
    } else {
        format!("{prefix} GRAPH {graph} {{ {inner} }} }} {suffix}")
    }
}
