//! Observability unit tests: hierarchy, redaction, metrics, explain, OTLP.

use super::explain::{explain_invocation, render_explain_text};
use super::redact::redact_text;
use super::spans::{record_llm_call, record_skill_execution, record_tool_call, InvocationGuard};
use super::timeline::{Timeline, TimelineStep, TimelineStore};
use super::{context, metrics::MetricsRegistry, otlp};

fn sample_step(kind: &str, name: &str, outcome: &str, error: Option<&str>) -> TimelineStep {
    TimelineStep {
        step_id: format!("{kind}-{name}"),
        parent_step_id: Some("root".into()),
        kind: kind.into(),
        name: name.into(),
        trace_id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        span_id: "bbbbbbbbbbbbbbbb".into(),
        started_at: "2026-12-31T00:00:00Z".into(),
        ended_at: Some("2026-12-31T00:00:01Z".into()),
        latency_ms: Some(12),
        outcome: outcome.into(),
        error_class: error.map(str::to_string),
        attrs: serde_json::Map::new(),
    }
}

#[test]
fn redact_text_removes_api_keys_and_passwords() {
    let fields = vec![
        "api_key".to_string(),
        "password".to_string(),
        "token".to_string(),
        "secret".to_string(),
    ];
    let line = r#"login api_key=sk-abcdefghijklmnopqrstuvwxyz password=hunter2 token=abcd"#;
    let redacted = redact_text(line, &fields);
    assert!(
        !redacted.contains("sk-abcdefghijklmnopqrstuvwxyz"),
        "api key leaked: {redacted}"
    );
    assert!(!redacted.contains("hunter2"), "password leaked: {redacted}");
    assert!(redacted.contains("[REDACTED]"));
}

#[test]
fn prometheus_registry_emits_red_and_cost_counters() {
    let registry = MetricsRegistry::new();
    registry.record_invocation("ok", 0.2);
    registry.record_llm("ok", 0.05, 11, 7, Some(18000));
    registry.record_tool("error", 0.01);
    registry.record_skill("ok", 0.02);
    let text = registry.encode().expect("encode");
    assert!(text.contains("wao_invocations_total"));
    assert!(text.contains("wao_llm_calls_total"));
    assert!(text.contains("wao_tool_calls_total"));
    assert!(text.contains("wao_skill_executions_total"));
    assert!(text.contains("wao_tokens_total"));
    assert!(text.contains("wao_cost_micro_usd_total"));
    assert!(text.contains("wao_invocation_duration_seconds"));
}

#[test]
fn explain_finds_the_failing_tool_step() {
    let dir = tempfile::tempdir().unwrap();
    let store = TimelineStore::from_data_dir(dir.path());
    store.start_invocation(Timeline {
        invocation_id: "inv_walkthrough".into(),
        trace_id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        tenant: Some("tenant-a".into()),
        project: Some("project-a".into()),
        agent: Some("planner@1".into()),
        task_iri: Some("iri://task_1".into()),
        replay_ref: "inv_walkthrough iri://task_1".into(),
        steps: vec![
            sample_step("invocation", "invocation", "error", Some("task_failed")),
            sample_step("llm", "demo-model", "ok", None),
            sample_step("tool", "web_fetch", "error", Some("tool_timeout")),
        ],
    });
    let report = explain_invocation(dir.path(), "inv_walkthrough").expect("timeline");
    let fail = report.failing_step.clone().expect("failing step");
    assert_eq!(fail.kind, "tool");
    assert_eq!(fail.name, "web_fetch");
    assert_eq!(fail.error_class.as_deref(), Some("tool_timeout"));
    let text = render_explain_text(&report);
    assert!(text.contains("web_fetch"));
    assert!(text.contains("tool_timeout"));
    assert!(text.contains("replay_ref: inv_walkthrough iri://task_1"));
}

#[test]
fn docs_35_walkthrough_finds_failing_step() {
    // Same sequence an operator follows in docs/35: persist a timeline, then
    // explain the invocation and read the failing step.
    let dir = tempfile::tempdir().unwrap();
    let store = TimelineStore::from_data_dir(dir.path());
    store.start_invocation(Timeline {
        invocation_id: "inv_docs35".into(),
        trace_id: "cccccccccccccccccccccccccccccccc".into(),
        tenant: Some("tenant-a".into()),
        project: Some("project-a".into()),
        agent: Some("writer@2".into()),
        task_iri: None,
        replay_ref: "inv_docs35".into(),
        steps: vec![
            sample_step("plan", "plan", "ok", None),
            sample_step("llm", "demo-model", "ok", None),
            sample_step("skill", "file_read@1.0.0", "ok", None),
            sample_step("tool", "http_request", "error", Some("upstream_5xx")),
        ],
    });
    let report = explain_invocation(dir.path(), "inv_docs35").unwrap();
    let fail = report
        .failing_step
        .clone()
        .expect("docs walkthrough needs a failing step");
    assert_eq!(fail.name, "http_request");
    assert_eq!(fail.error_class.as_deref(), Some("upstream_5xx"));
    let text = render_explain_text(&report);
    assert!(text.contains("failing_step: tool"));
    assert!(text.contains("http_request"));
    assert!(text.contains("upstream_5xx"));
}

#[tokio::test]
async fn invocation_guard_records_child_llm_tool_and_skill_steps() {
    let guard = InvocationGuard::start(
        "inv_hierarchy",
        "tenant-a",
        "project-a",
        Some("planner".into()),
        Some("3".into()),
    );
    super::spans::scope_invocation(&guard, async {
        record_llm_call("demo-model", 10, 4, Some(12), 8, "ok", None);
        record_tool_call("web_fetch", 5, "ok", None);
        record_skill_execution("file_read", "1.0.0", 3, "ok", None);
        let ctx = context::current_context().expect("context");
        assert_eq!(ctx.invocation_id.as_deref(), Some("inv_hierarchy"));
        assert_eq!(ctx.agent_label().as_deref(), Some("planner@3"));
    })
    .await;
    guard.finish("ok", None);
    let timeline = super::runtime()
        .timelines
        .load("inv_hierarchy")
        .expect("timeline");
    let kinds: Vec<_> = timeline.steps.iter().map(|s| s.kind.as_str()).collect();
    assert!(kinds.contains(&"invocation"));
    assert!(kinds.contains(&"llm"));
    assert!(kinds.contains(&"tool"));
    assert!(kinds.contains(&"skill"));
    assert_eq!(timeline.agent.as_deref(), Some("planner@3"));
}

#[test]
fn otlp_json_encodes_trace_and_span_ids() {
    let body = otlp::encode_otlp_json(&[sample_step("llm", "demo-model", "ok", None)]);
    let span = &body["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
    assert_eq!(span["traceId"], "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    assert_eq!(span["spanId"], "bbbbbbbbbbbbbbbb");
    assert_eq!(span["name"], "demo-model");
}

#[test]
fn prometheus_registry_encodes_help_and_type_lines() {
    let registry = MetricsRegistry::new();
    let text = registry.encode().expect("encode");
    assert!(text.contains("# HELP wao_invocations_total"), "{text}");
    assert!(
        text.contains("# TYPE wao_invocations_total counter"),
        "{text}"
    );
    assert!(
        text.contains("wao_invocations_total{outcome=\"ok\"} 0"),
        "{text}"
    );
    assert!(text.contains("# HELP wao_llm_calls_total"), "{text}");
    assert!(text.contains("# TYPE wao_tokens_total counter"), "{text}");
    assert!(
        text.contains("wao_tokens_total{direction=\"in\"} 0"),
        "{text}"
    );
}

#[test]
fn otlp_stays_disabled_by_default() {
    let exporter = otlp::OtlpExporter::disabled();
    assert!(!exporter.enabled());
}

#[test]
fn json_log_line_includes_trace_and_span_ids_after_redaction() {
    let fields = vec!["api_key".to_string()];
    let raw = r#"{"message":"llm call","api_key":"sk-abcdefghijklmnopqrstuvwxyz","trace_id":"abc","span_id":"def"}"#;
    let redacted = redact_text(raw, &fields);
    let parsed: serde_json::Value =
        serde_json::from_str(&redacted).expect("redacted JSON log stays parseable");
    assert_eq!(parsed["trace_id"], "abc");
    assert_eq!(parsed["span_id"], "def");
    assert!(!redacted.contains("sk-abcdefghijklmnopqrstuvwxyz"));
    assert_eq!(parsed["api_key"], "[REDACTED]");
}

#[test]
fn json_log_redacts_assignment_text_without_breaking_json() {
    let fields = vec!["api_key".to_string(), "password".to_string()];
    let raw = r#"{"message":"Cycle started","input":"note api_key=sk-abcdefghijklmnopqrstuvwxyz password=hunter2","trace_id":"abc","span_id":"def"}"#;
    let redacted = redact_text(raw, &fields);
    let parsed: serde_json::Value =
        serde_json::from_str(&redacted).expect("assignment redaction must keep JSON parseable");
    assert_eq!(parsed["trace_id"], "abc");
    assert_eq!(parsed["span_id"], "def");
    let input = parsed["input"].as_str().expect("input");
    assert!(
        !input.contains("sk-abcdefghijklmnopqrstuvwxyz"),
        "{redacted}"
    );
    assert!(!input.contains("hunter2"), "{redacted}");
    assert!(input.contains("[REDACTED]"), "{redacted}");
}
