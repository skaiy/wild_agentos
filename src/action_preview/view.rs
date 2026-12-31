//! Presentation-safe ViewTree for action previews.
//!
//! The execution layer emits a ResultHandle whose tree may only use the
//! component whitelist below. Unknown components are rejected at construction
//! so the presentation layer never receives executable markup.

use serde::{Deserialize, Serialize};

use super::error::PreviewError;
use super::types::{ImpactPreview, ProposalRecord};

/// Components the presentation layer is allowed to render.
pub const COMPONENT_WHITELIST: &[&str] = &[
    "page",
    "section",
    "heading",
    "text",
    "badge",
    "table",
    "list",
    "diff_row",
    "key_value",
    "warning",
    "metric",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ViewNode {
    pub component: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tone: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rows: Vec<Vec<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<ViewNode>,
}

impl ViewNode {
    pub fn new(component: &str) -> Result<Self, PreviewError> {
        if !COMPONENT_WHITELIST.contains(&component) {
            return Err(PreviewError::Unprocessable(format!(
                "view component {component} is not on the presentation whitelist"
            )));
        }
        Ok(Self {
            component: component.to_string(),
            title: None,
            text: None,
            tone: None,
            columns: Vec::new(),
            rows: Vec::new(),
            children: Vec::new(),
        })
    }

    fn titled(component: &str, title: &str) -> Result<Self, PreviewError> {
        let mut node = Self::new(component)?;
        node.title = Some(title.to_string());
        Ok(node)
    }
}

/// Handle the presentation layer can fetch and render.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreviewResultHandle {
    pub kind: String,
    pub proposal_id: String,
    pub status: String,
    pub view: ViewNode,
}

pub fn render_preview(record: &ProposalRecord) -> Result<PreviewResultHandle, PreviewError> {
    let preview = &record.preview;
    let mut page = ViewNode::titled("page", "Ontology action preview")?;
    page.children.push(summary_section(record, preview)?);
    page.children.push(diff_section(preview)?);
    page.children.push(downstream_section(preview)?);
    page.children.push(checks_section(preview)?);
    Ok(PreviewResultHandle {
        kind: "ontology_action_preview".into(),
        proposal_id: record.proposal_id.clone(),
        status: format!("{:?}", record.status).to_ascii_lowercase(),
        view: page,
    })
}

fn summary_section(
    record: &ProposalRecord,
    preview: &ImpactPreview,
) -> Result<ViewNode, PreviewError> {
    let mut section = ViewNode::titled("section", "Decision")?;
    let mut badge = ViewNode::new("badge")?;
    badge.text = Some(format!("{:?}", record.status));
    badge.tone = Some(if preview.high_risk {
        "warning".into()
    } else {
        "neutral".into()
    });
    section.children.push(badge);

    let mut kv = ViewNode::new("key_value")?;
    kv.rows = vec![
        vec!["action".into(), record.action_id.clone()],
        vec!["proposal".into(), record.proposal_id.clone()],
        vec![
            "production unchanged".into(),
            preview.production_unchanged.to_string(),
        ],
        vec![
            "added triples".into(),
            preview.change_set.added.len().to_string(),
        ],
        vec![
            "removed triples".into(),
            preview.change_set.removed.len().to_string(),
        ],
    ];
    section.children.push(kv);
    Ok(section)
}

fn diff_section(preview: &ImpactPreview) -> Result<ViewNode, PreviewError> {
    let mut section = ViewNode::titled("section", "Object, property, and link diff")?;
    let mut table = ViewNode::new("table")?;
    table.columns = vec![
        "object".into(),
        "type".into(),
        "change".into(),
        "detail".into(),
    ];
    for object in &preview.objects {
        let change = if object.created {
            "created"
        } else if object.deleted {
            "deleted"
        } else {
            "updated"
        };
        let mut details = Vec::new();
        for property in &object.properties {
            details.push(format!(
                "{}: {} → {}",
                property.predicate,
                property.before.as_deref().unwrap_or("∅"),
                property.after.as_deref().unwrap_or("∅")
            ));
        }
        for link in &object.links {
            details.push(format!(
                "{} {} {}",
                link.change, link.predicate, link.target
            ));
        }
        table.rows.push(vec![
            object.iri.clone(),
            object
                .object_type
                .clone()
                .unwrap_or_else(|| "unknown".into()),
            change.into(),
            details.join("; "),
        ]);
    }
    section.children.push(table);
    Ok(section)
}

fn downstream_section(preview: &ImpactPreview) -> Result<ViewNode, PreviewError> {
    let mut section = ViewNode::titled("section", "Downstream objects via links")?;
    let mut list = ViewNode::new("list")?;
    if preview.downstream.is_empty() {
        let mut text = ViewNode::new("text")?;
        text.text = Some("No linked objects beyond the changed set.".into());
        list.children.push(text);
    } else {
        for item in &preview.downstream {
            let mut row = ViewNode::new("text")?;
            row.text = Some(format!(
                "{} —{}→ {} ({})",
                item.from_iri,
                item.via_predicate,
                item.iri,
                item.object_type.as_deref().unwrap_or("unknown")
            ));
            list.children.push(row);
        }
    }
    section.children.push(list);
    Ok(section)
}

fn checks_section(preview: &ImpactPreview) -> Result<ViewNode, PreviewError> {
    let mut section = ViewNode::titled("section", "Permissions, criteria, and side effects")?;
    let mut table = ViewNode::new("table")?;
    table.columns = vec!["check".into(), "result".into(), "detail".into()];
    for permission in &preview.permissions {
        table.rows.push(vec![
            format!("permission {}", permission.object_iri),
            if permission.allowed { "pass" } else { "fail" }.into(),
            permission.reason.clone(),
        ]);
    }
    for criterion in &preview.submission_criteria {
        table.rows.push(vec![
            criterion.code.clone(),
            if criterion.passed { "pass" } else { "fail" }.into(),
            criterion.message.clone(),
        ]);
    }
    for violation in &preview.guardrail_violations {
        let mut warning = ViewNode::new("warning")?;
        warning.text = Some(violation.clone());
        section.children.push(warning);
    }
    for effect in &preview.estimated_side_effects {
        table.rows.push(vec![
            format!("side effect {}", effect.kind),
            if effect.observed {
                "observed"
            } else {
                "declared"
            }
            .into(),
            effect.description.clone(),
        ]);
    }
    section.children.push(table);
    Ok(section)
}
