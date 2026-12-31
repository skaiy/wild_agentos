//! Explain one invocation: the full step timeline and the first failing step.

use serde::Serialize;

use super::timeline::{load_from_data_dir, Timeline, TimelineStep};

/// Operator-facing explain report.
#[derive(Debug, Clone, Serialize)]
pub struct ExplainReport {
    pub invocation_id: String,
    pub trace_id: String,
    pub replay_ref: String,
    pub failing_step: Option<FailingStep>,
    pub steps: Vec<TimelineStep>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FailingStep {
    pub step_id: String,
    pub kind: String,
    pub name: String,
    pub error_class: Option<String>,
    pub latency_ms: Option<u64>,
    pub span_id: String,
}

/// Load the timeline for `invocation_id` from `data_dir`.
pub fn explain_invocation(
    data_dir: &std::path::Path,
    invocation_id: &str,
) -> Option<ExplainReport> {
    let timeline = load_from_data_dir(data_dir, invocation_id)
        .or_else(|| super::runtime().timelines.load(invocation_id))?;
    Some(report_from_timeline(timeline))
}

pub fn report_from_timeline(timeline: Timeline) -> ExplainReport {
    let failing_step = timeline
        .steps
        .iter()
        .find(|step| is_failure(step) && step.kind != "invocation")
        .or_else(|| timeline.steps.iter().find(|step| is_failure(step)))
        .map(|step| FailingStep {
            step_id: step.step_id.clone(),
            kind: step.kind.clone(),
            name: step.name.clone(),
            error_class: step.error_class.clone(),
            latency_ms: step.latency_ms,
            span_id: step.span_id.clone(),
        });
    ExplainReport {
        invocation_id: timeline.invocation_id,
        trace_id: timeline.trace_id,
        replay_ref: timeline.replay_ref,
        failing_step,
        steps: timeline.steps,
    }
}

fn is_failure(step: &TimelineStep) -> bool {
    matches!(
        step.outcome.as_str(),
        "error" | "failed" | "denied" | "timeout"
    )
}

/// Plain-text walkthrough used by the CLI and the docs/35 test.
pub fn render_explain_text(report: &ExplainReport) -> String {
    let mut out = String::new();
    out.push_str(&format!("invocation: {}\n", report.invocation_id));
    out.push_str(&format!("trace_id: {}\n", report.trace_id));
    out.push_str(&format!("replay_ref: {}\n", report.replay_ref));
    if let Some(fail) = &report.failing_step {
        out.push_str(&format!(
            "failing_step: {} {} name={} error_class={} latency_ms={} span_id={}\n",
            fail.kind,
            fail.step_id,
            fail.name,
            fail.error_class.as_deref().unwrap_or(""),
            fail.latency_ms.unwrap_or(0),
            fail.span_id
        ));
    } else {
        out.push_str("failing_step: none\n");
    }
    out.push_str("steps:\n");
    for step in &report.steps {
        out.push_str(&format!(
            "  - {} {} outcome={} latency_ms={} span_id={}\n",
            step.kind,
            step.name,
            step.outcome,
            step.latency_ms.unwrap_or(0),
            step.span_id
        ));
    }
    out
}

/// CLI entry: `explain invocation <id> [--data-dir PATH] [--json]`.
pub fn run_cli(args: &[String]) -> Result<String, String> {
    let mut data_dir = std::env::var("AGENTOS_DATA_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::path::PathBuf::from("data"));
    let mut json = false;
    let mut invocation_id = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "invocation" => {
                i += 1;
                invocation_id = args.get(i).cloned();
            }
            "--data-dir" => {
                i += 1;
                let path = args
                    .get(i)
                    .ok_or_else(|| "--data-dir requires a path".to_string())?;
                data_dir = std::path::PathBuf::from(path);
            }
            "--json" => json = true,
            "--help" | "-h" => {
                return Ok(
                    "Usage: wild-agent-os-core explain invocation <id> [--data-dir PATH] [--json]"
                        .to_string(),
                );
            }
            other if invocation_id.is_none() && !other.starts_with('-') => {
                invocation_id = Some(other.to_string());
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    let id = invocation_id.ok_or_else(|| {
        "Usage: wild-agent-os-core explain invocation <id> [--data-dir PATH] [--json]".to_string()
    })?;
    let report = explain_invocation(&data_dir, &id)
        .ok_or_else(|| format!("no timeline for invocation {id}"))?;
    if json {
        serde_json::to_string_pretty(&report).map_err(|e| e.to_string())
    } else {
        Ok(render_explain_text(&report))
    }
}
