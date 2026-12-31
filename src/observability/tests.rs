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
        owner_pid: None,
        owner_start_ticks: None,
        owner_boot_id: None,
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
        owner_pid: None,
        owner_start_ticks: None,
        owner_boot_id: None,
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

#[tokio::test]
async fn otlp_export_does_not_follow_redirects() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let redirected_hits = Arc::new(AtomicUsize::new(0));
    let redirected_hits_handler = redirected_hits.clone();
    let sink = axum::Router::new().route(
        "/v1/traces",
        axum::routing::post(move || {
            let redirected_hits_handler = redirected_hits_handler.clone();
            async move {
                redirected_hits_handler.fetch_add(1, Ordering::SeqCst);
                axum::http::StatusCode::OK
            }
        }),
    );
    let sink_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sink_addr = sink_listener.local_addr().unwrap();
    let sink_server = tokio::spawn(async move {
        axum::serve(sink_listener, sink).await.unwrap();
    });

    let redirect = axum::Router::new().route(
        "/v1/traces",
        axum::routing::post(move || async move {
            axum::response::Redirect::temporary(&format!("http://{sink_addr}/v1/traces"))
        }),
    );
    let redirect_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let redirect_addr = redirect_listener.local_addr().unwrap();
    let redirect_server = tokio::spawn(async move {
        axum::serve(redirect_listener, redirect).await.unwrap();
    });

    let exporter = otlp::OtlpExporter::from_settings(&crate::config::settings::OtlpSettings {
        enabled: true,
        endpoint: format!("http://{redirect_addr}"),
        timeout_ms: 3000,
    })
    .expect("production OTLP exporter");
    let client = exporter
        .http_client()
        .expect("enabled exporter has the production client");
    let response = client
        .post(format!("http://{redirect_addr}/v1/traces"))
        .header("content-type", "application/json")
        .body("{}")
        .send()
        .await
        .expect("redirect response");
    assert!(
        response.status().is_redirection(),
        "OTLP client must return the redirect instead of following it"
    );
    assert_eq!(
        redirected_hits.load(Ordering::SeqCst),
        0,
        "redirect target must not receive telemetry"
    );
    sink_server.abort();
    redirect_server.abort();
}

#[tokio::test]
async fn completed_stream_records_ok_and_dropped_stream_records_error() {
    async fn spawn_sse(hold_open: bool) -> (String, tokio::task::JoinHandle<()>) {
        let app = axum::Router::new().route(
            "/sse",
            axum::routing::get(move || async move {
                let body = if hold_open {
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"}}]}\n\n"
                } else {
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
                };
                let stream = async_stream::stream! {
                    yield Ok::<_, std::convert::Infallible>(body.to_string());
                    if hold_open {
                        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    }
                };
                axum::body::Body::from_stream(stream)
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}/sse"), server)
    }

    let (complete_url, complete_server) = spawn_sse(false).await;
    let complete_guard =
        InvocationGuard::start("inv_stream_ok", "tenant-a", "project-a", None, None);
    crate::observability::spans::scope_invocation(&complete_guard, async {
        let response = reqwest::Client::new()
            .get(&complete_url)
            .send()
            .await
            .unwrap();
        let mut stream = crate::llm::stream_processor::MessageStream::new(response)
            .with_observability("demo-model");
        stream.collect_all().await.expect("complete stream");
    })
    .await;
    complete_guard.finish("ok", None);
    let complete = super::runtime()
        .timelines
        .load("inv_stream_ok")
        .expect("complete timeline");
    let complete_llm = complete
        .steps
        .iter()
        .find(|step| step.kind == "llm")
        .expect("completed stream records an llm step");
    assert_eq!(complete_llm.outcome, "ok");
    complete_server.abort();

    let (hold_url, hold_server) = spawn_sse(true).await;
    let drop_guard = InvocationGuard::start("inv_stream_drop", "tenant-a", "project-a", None, None);
    crate::observability::spans::scope_invocation(&drop_guard, async {
        let response = reqwest::Client::new().get(&hold_url).send().await.unwrap();
        let mut stream = crate::llm::stream_processor::MessageStream::new(response)
            .with_observability("demo-model");
        let _ = stream.next_event().await.expect("first event");
        drop(stream);
    })
    .await;
    drop_guard.finish("error", Some("llm_stream_incomplete"));
    let dropped = super::runtime()
        .timelines
        .load("inv_stream_drop")
        .expect("dropped timeline");
    let dropped_llm = dropped
        .steps
        .iter()
        .find(|step| step.kind == "llm")
        .expect("dropped stream records an llm step");
    assert_eq!(dropped_llm.outcome, "error");
    assert_ne!(dropped_llm.outcome, "ok");
    assert_eq!(
        dropped_llm.error_class.as_deref(),
        Some("llm_stream_incomplete")
    );
    hold_server.abort();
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

#[tokio::test(flavor = "current_thread")]
async fn spawned_task_does_not_write_another_tenant_timeline() {
    let guard = InvocationGuard::start("inv_spawn_iso_a", "tenant-a", "project-a", None, None);
    crate::observability::spans::scope_invocation(&guard, async {
        let seen = tokio::spawn(async {
            let ctx = context::current_context();
            record_llm_call("spawned-model", 1, 1, None, 1, "ok", None);
            ctx
        })
        .await
        .expect("spawned task");
        assert!(
            seen.is_none(),
            "an independent spawn must not inherit the parent tenant"
        );

        let passed = context::spawn_with_context(async {
            context::current_context()
                .and_then(|ctx| ctx.tenant)
                .unwrap_or_default()
        })
        .await
        .expect("spawn with context");
        assert_eq!(passed, "tenant-a");
    })
    .await;
    guard.finish("ok", None);

    let timeline = super::runtime()
        .timelines
        .load("inv_spawn_iso_a")
        .expect("timeline");
    assert_eq!(timeline.tenant.as_deref(), Some("tenant-a"));
    assert!(
        timeline
            .steps
            .iter()
            .all(|step| step.kind != "llm" || step.name != "spawned-model"),
        "an unscoped spawn must not write the parent tenant timeline"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_scope_does_not_leave_tenant_on_later_records() {
    let guard = InvocationGuard::start(
        "inv_cancel_iso",
        "tenant-cancel",
        "project-cancel",
        None,
        None,
    );
    let timed_out = tokio::time::timeout(
        std::time::Duration::from_millis(20),
        crate::observability::spans::scope_invocation(&guard, async {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        }),
    )
    .await;
    assert!(timed_out.is_err(), "the scoped future must be cancelled");
    assert!(
        context::current_context().is_none(),
        "a cancelled scope must not leave tenant context on the worker"
    );
    record_llm_call("after-cancel", 1, 1, None, 1, "ok", None);
    guard.finish("error", Some("cancelled"));

    let timeline = super::runtime()
        .timelines
        .load("inv_cancel_iso")
        .expect("timeline");
    assert!(
        timeline
            .steps
            .iter()
            .all(|step| step.kind != "llm" || step.name != "after-cancel"),
        "a later record must not carry the cancelled tenant"
    );
}

#[test]
fn otlp_endpoint_refuses_link_local_and_metadata_hosts() {
    for endpoint in [
        "http://169.254.169.254",
        "http://169.254.1.1:4318",
        "http://[fe80::1]:4318",
        "http://metadata.google.internal",
        "http://100.100.100.200",
    ] {
        let err = otlp::normalize_endpoint(endpoint).expect_err(endpoint);
        assert!(err.contains("link-local or metadata"), "{endpoint}: {err}");
    }
    for endpoint in [
        "http://[::ffff:169.254.169.254]",
        "http://[::169.254.169.254]",
        "http://[::a9fe:a9fe]",
        "http://[64:ff9b::a9fe:a9fe]",
        "http://METADATA.GOOGLE.INTERNAL.",
        "http://168.63.129.16",
        "http://[::ffff:168.63.129.16]",
    ] {
        let err = otlp::normalize_endpoint(endpoint).expect_err(endpoint);
        assert!(err.contains("link-local or metadata"), "{endpoint}: {err}");
    }
    let resolved = [
        "169.254.169.254".parse().unwrap(),
        "168.63.129.16".parse().unwrap(),
    ];
    let err = otlp::refuse_otlp_resolved_addrs(&resolved).expect_err("resolved metadata");
    assert!(err.contains("link-local or metadata"), "{err}");
    assert!(otlp::normalize_endpoint("http://127.0.0.1:4318").is_ok());
    assert!(otlp::normalize_endpoint("http://10.0.0.8:4318").is_ok());
    assert!(otlp::normalize_endpoint("http://localhost:4318").is_ok());
    assert!(otlp::normalize_endpoint("http://[::1]:4318").is_ok());
    assert!(otlp::normalize_endpoint("http://192.168.1.20:4318").is_ok());
    let unresolved =
        otlp::resolved_otlp_addrs_from_lookup(Err(std::io::Error::other("dns lookup failed")))
            .expect_err("failed lookup");
    assert!(unresolved.contains("could not be resolved"), "{unresolved}");
    let empty = otlp::resolved_otlp_addrs_from_lookup(Ok(Vec::new())).expect_err("empty lookup");
    assert!(empty.contains("could not be resolved"), "{empty}");
    let pinned =
        otlp::resolved_otlp_addrs("http://localhost:4318/v1/traces").expect("localhost collector");
    assert!(
        !pinned.is_empty() && pinned.iter().all(|addr| addr.ip().is_loopback()),
        "localhost must resolve to the addresses export will pin: {pinned:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn async_scope_does_not_leave_thread_local_context() {
    let ctx = context::ObsContext::invocation(
        "inv_thread_local",
        "tenant-thread",
        "project-thread",
        None,
        None,
    );
    context::scope(ctx, async {
        tokio::task::yield_now().await;
        assert!(
            context::thread_local_context().is_none(),
            "an async scope must not write the thread-local slot"
        );
        assert_eq!(
            context::current_context()
                .and_then(|ctx| ctx.tenant)
                .as_deref(),
            Some("tenant-thread")
        );
    })
    .await;
    let leftover = std::thread::spawn(context::thread_local_context)
        .join()
        .expect("sync reader");
    assert!(
        leftover.is_none(),
        "sync code outside the runtime must not see a leftover tenant"
    );
}

#[test]
fn scope_sync_drop_clears_thread_local_context() {
    let ctx = context::ObsContext::invocation(
        "inv_sync_scope",
        "tenant-sync",
        "project-sync",
        None,
        None,
    );
    context::scope_sync(ctx, || {
        assert_eq!(
            context::thread_local_context()
                .and_then(|ctx| ctx.tenant)
                .as_deref(),
            Some("tenant-sync")
        );
    });
    assert!(
        context::thread_local_context().is_none(),
        "scope_sync Drop must restore the previous thread-local value"
    );
}
