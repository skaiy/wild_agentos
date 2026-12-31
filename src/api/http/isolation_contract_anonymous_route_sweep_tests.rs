//! Anonymous route sweep over the real `build_router`.
//!
//! Every `(method, path)` registered in `build_router` is parsed from the
//! router source (not a hand-maintained list) and called twice: with no
//! credentials and with a fake bearer key. Only 401 counts as protected.
//! `ANONYMOUS_ALLOWLIST` is intentionally public. `KNOWN_GAPS` and
//! `INCONCLUSIVE` must stay empty; an open or inconclusive route fails the sweep.

// Test-only lock held for the whole test by design (serializes process-global env/state);
// code under test never takes it, so holding it across `.await` cannot deadlock.
#![allow(clippy::await_holding_lock)]

use std::time::Duration;

use axum::{
    body::{to_bytes, Body},
    http::{Method, Request, StatusCode},
    routing::get,
    Router,
};
use tower::ServiceExt;

use super::{
    control_plane_route_auth_tests::{test_state, EnvGuard},
    iam::PLATFORM_ADMIN_TENANT_ENV,
    TEST_ENV_LOCK,
};

/// Routes that are intentionally reachable without credentials.
pub(crate) const ANONYMOUS_ALLOWLIST: &[(&str, &str)] = &[("GET", "/health"), ("GET", "/ready")];

/// Routes known to answer anonymous calls. Must stay empty: an open route
/// fails the sweep, and a listed route that answers 401 must be removed.
const KNOWN_GAPS: &[(&str, &str, &str)] = &[];

/// Routes whose anonymous probe is rejected by a request extractor before
/// the handler runs. Must stay empty now that authentication runs first.
const INCONCLUSIVE: &[(&str, &str)] = &[];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProbeClass {
    /// Both probes answered 401.
    Protected,
    /// No probe was open, but at least one was an extractor rejection.
    Inconclusive,
    /// Any other answer, including 403 (only 401 counts as protected).
    Open,
}

fn classify(status: &str) -> ProbeClass {
    match status {
        "401" => ProbeClass::Protected,
        "400" | "413" | "415" | "422" => ProbeClass::Inconclusive,
        _ => ProbeClass::Open,
    }
}

/// Query strings that let a probe get past a required `Query` extractor, so the
/// sweep observes the handler instead of a 400.
const PROBE_QUERIES: &[(&str, &str)] = &[
    ("/api/v1/skills/manifest", "iri=a&iri=b"),
    ("/api/v1/skills/pipeline-runs", "limit=not-a-number"),
    ("/api/v1/market/packages", "name=%FF"),
    ("/api/v1/api-audit", "limit=not-a-number"),
    ("/api/v1/tasks/trends", "days=not-a-number"),
    ("/api/v1/blackboard/nodes", "task_iri=a&task_iri=b"),
    ("/api/v1/skills", "iri=a&iri=b"),
    ("/api/v1/mcp/skill-exposures", "skill_iri=a&skill_iri=b"),
    ("/api/v1/prompts/resolve", "role=%FF"),
    // Duplicate unknown `kind` must be 401 for an anonymous caller. A query
    // parser that runs first answers 400 and this route leaves the protected set.
    ("/api/v1/ontology/health", "kind=a&kind=b"),
];

const JSON: &str = "application/json";
const MULTIPART: &str = "multipart/form-data; boundary=sweep";
const MULTIPART_BODY: &str = "--sweep\r\nContent-Disposition: form-data; name=\"file\"; filename=\"probe.txt\"\r\nContent-Type: text/plain\r\n\r\nprobe\r\n--sweep--\r\n";
const SKILL_BODY: &str = r#"{"skill_iri":"skill://sweep/probe","name":"s","description":"d","version":"1.0.0","category":"test","security_level":"standard","allowed_roles":["DA"],"input_schema":{"type":"object"},"output_schema":{"type":"object"},"compiled_template":"{{x}}"}"#;
const PROMPT_BODY: &str =
    r#"{"name":"p","template":"hello {{tenant_id}}","model":"m","version":"1.0.0"}"#;

/// Well-formed bodies so a write probe gets past the request extractor.
/// Authentication is then the deciding check. Every POST and PUT route
/// registered in `build_router` must appear here.
const PROBE_BODIES: &[(&str, &str, &str, &str)] = &[
    ("POST", "/api/v1/agents", JSON, r#"{"name":"sweep"}"#),
    (
        "POST",
        "/api/v1/agents/:id/chat",
        JSON,
        r#"{"message":"sweep"}"#,
    ),
    (
        "POST",
        "/api/v1/agents/:id/revisions",
        JSON,
        r#"{"name":"sweep"}"#,
    ),
    (
        "POST",
        "/api/v1/agents/:id/revisions/:revision/activate",
        JSON,
        "{}",
    ),
    ("POST", "/api/v1/api-clients", JSON, r#"{"name":"sweep"}"#),
    ("POST", "/api/v1/api-clients/:id/keys", JSON, "{}"),
    (
        "POST",
        "/api/v1/artifacts",
        JSON,
        r#"{"kind":"input_snapshot","content_base64":"cHJvYmU="}"#,
    ),
    (
        "POST",
        "/api/v1/audit/client-events",
        JSON,
        r#"{"events":[]}"#,
    ),
    (
        "POST",
        "/api/v1/batch/agents/:name/control",
        JSON,
        r#"{"action":"pause"}"#,
    ),
    ("POST", "/api/v1/control-events/cycle-iteration", JSON, "{}"),
    (
        "POST",
        "/api/v1/control-events/human-approval-result",
        JSON,
        "{}",
    ),
    (
        "POST",
        "/api/v1/control-events/intervention-required",
        JSON,
        "{}",
    ),
    (
        "POST",
        "/api/v1/control-events/threshold-exceeded",
        JSON,
        "{}",
    ),
    (
        "POST",
        "/api/v1/control-events/user-supplementary-input",
        JSON,
        "{}",
    ),
    (
        "POST",
        "/api/v1/embedding/activate",
        JSON,
        r#"{"resource_id":"embedding-a"}"#,
    ),
    (
        "POST",
        "/api/v1/events",
        JSON,
        r#"{"event_type":"sweep","payload":{}}"#,
    ),
    ("POST", "/api/v1/images/upload", MULTIPART, MULTIPART_BODY),
    (
        "POST",
        "/api/v1/kb/bases",
        JSON,
        r#"{"name":"sweep","kb_type":"vector"}"#,
    ),
    (
        "POST",
        "/api/v1/kb/bases/:id/import-graph",
        MULTIPART,
        MULTIPART_BODY,
    ),
    (
        "POST",
        "/api/v1/kb/bases/:id/ingest",
        JSON,
        r#"{"text":"sweep"}"#,
    ),
    (
        "POST",
        "/api/v1/kb/bases/:id/materialize-rml",
        MULTIPART,
        MULTIPART_BODY,
    ),
    ("POST", "/api/v1/kb/bases/:id/reindex", JSON, "{}"),
    (
        "POST",
        "/api/v1/kb/bases/:id/search",
        JSON,
        r#"{"query":"sweep"}"#,
    ),
    (
        "POST",
        "/api/v1/kb/bases/:id/upload",
        MULTIPART,
        MULTIPART_BODY,
    ),
    ("POST", "/api/v1/kb/categories", JSON, r#"{"name":"sweep"}"#),
    (
        "POST",
        "/api/v1/kg/import",
        JSON,
        r#"{"nodes":[],"edges":[],"graph":"sweep"}"#,
    ),
    (
        "POST",
        "/api/v1/kg/query",
        JSON,
        r#"{"sparql":"SELECT * WHERE { ?s ?p ?o } LIMIT 1"}"#,
    ),
    (
        "POST",
        "/api/v1/knowledge-packs",
        JSON,
        r#"{"name":"sweep"}"#,
    ),
    (
        "POST",
        "/api/v1/market/packages",
        JSON,
        r#"{"name":"sweep","version":"1.0.0","input_schema":{},"output_schema":{},"side_effect_level":"none"}"#,
    ),
    (
        "POST",
        "/api/v1/market/packages/:name/install",
        JSON,
        r#"{"version":"1.0.0"}"#,
    ),
    ("POST", "/api/v1/market/packages/:name/rollback", JSON, "{}"),
    (
        "POST",
        "/api/v1/market/packages/:name/upgrade",
        JSON,
        r#"{"version":"1.0.0"}"#,
    ),
    (
        "POST",
        "/api/v1/mcp/servers",
        JSON,
        r#"{"name":"sweep","endpoint":"https://example.invalid"}"#,
    ),
    (
        "POST",
        "/api/v1/mcp/servers/invoke",
        JSON,
        r#"{"server":"sweep","tool_name":"sweep","arguments":{}}"#,
    ),
    (
        "POST",
        "/api/v1/mcp/skill-exposures",
        JSON,
        r#"{"skill_iri":"skill://sweep/probe","tool_name":"sweep"}"#,
    ),
    (
        "POST",
        "/api/v1/models/test",
        JSON,
        r#"{"resource_id":"missing"}"#,
    ),
    (
        "POST",
        "/api/v1/nodes",
        JSON,
        r#"{"task_iri":"iri://sweep","json_ld":"{}"}"#,
    ),
    (
        "POST",
        "/api/v1/online-corpus-jobs",
        JSON,
        r#"{"source":{"id":"sweep","version":"1"}}"#,
    ),
    ("POST", "/api/v1/online-corpus-jobs/:id/cancel", JSON, "{}"),
    (
        "POST",
        "/api/v1/online-corpus-jobs/:id/run",
        JSON,
        r#"{"text":"sweep","extractor":"sweep","candidates":{"nodes":[],"edges":[]},"quality_gate":{}}"#,
    ),
    (
        "POST",
        "/api/v1/ontology/action-approvals/:approval_id/approve",
        JSON,
        "{}",
    ),
    (
        "POST",
        "/api/v1/ontology/action-approvals/:approval_id/discard",
        JSON,
        "{}",
    ),
    (
        "POST",
        "/api/v1/ontology/action-approvals/:approval_id/reject",
        JSON,
        "{}",
    ),
    (
        "POST",
        "/api/v1/ontology/action-types",
        JSON,
        r#"{"id":"SweepAction","iri":"https://example.invalid/SweepAction","label":"Sweep","description":"","applies_to":"FaultCode","parameters":[],"preconditions":[],"side_effects":[],"icon":"Zap"}"#,
    ),
    ("POST", "/api/v1/ontology/actions/:id/invoke", JSON, "{}"),
    (
        "POST",
        "/api/v1/ontology/constrained-extractions",
        JSON,
        r#"{"text":"sweep","source":{"blob_id":"b","version":"1"},"extractor":"sweep","candidates":{"nodes":[],"edges":[]}}"#,
    ),
    (
        "POST",
        "/api/v1/ontology/constrained-extractions/:id/materialize",
        JSON,
        r#"{"confirm":true}"#,
    ),
    (
        "POST",
        "/api/v1/ontology/constrained-extractions/:id/quality-gate",
        JSON,
        "{}",
    ),
    (
        "POST",
        "/api/v1/ontology/entity-resolution/suggestions",
        JSON,
        r#"{"source_iri":"https://example.invalid/s","mention":"sweep"}"#,
    ),
    (
        "POST",
        "/api/v1/ontology/extraction-reviews/:id/:decision",
        JSON,
        "{}",
    ),
    (
        "POST",
        "/api/v1/ontology/function-defs",
        JSON,
        r#"{"id":"SweepFn","label":"Sweep","description":"","applies_to":"FaultCode","returns":"number","expression":"1"}"#,
    ),
    (
        "POST",
        "/api/v1/ontology/link-types",
        JSON,
        r#"{"id":"SweepLink","iri":"https://example.invalid/SweepLink","label":"Sweep","description":"","source":"FaultCode","target":"FaultCode","cardinality":"one_to_many"}"#,
    ),
    (
        "POST",
        "/api/v1/ontology/object-types",
        JSON,
        r#"{"id":"SweepObject","iri":"https://example.invalid/SweepObject","label":"Sweep","description":"","icon":"Box","color":"blue","primary_key":"name","title_property":"name","properties":[]}"#,
    ),
    (
        "POST",
        "/api/v1/ontology/readiness-report",
        JSON,
        r#"{"required_object_types":[],"required_link_types":[]}"#,
    ),
    (
        "POST",
        "/api/v1/ontology/type-drafts/:draft_id/promote",
        JSON,
        r#"{"confirm":true}"#,
    ),
    (
        "POST",
        "/api/v1/ontology/type-drafts/from-csv",
        JSON,
        r#"{"csv":"id\n1"}"#,
    ),
    (
        "POST",
        "/api/v1/ontology/type-drafts/from-induction",
        JSON,
        r#"{"rule_version":"sweep-v1"}"#,
    ),
    (
        "POST",
        "/api/v1/ontology/type-drafts/from-json-schema",
        JSON,
        r#"{"schema":{"type":"object"}}"#,
    ),
    (
        "POST",
        "/api/v1/ontology/type-drafts/from-openapi",
        JSON,
        r#"{"document":{"openapi":"3.0.0","info":{"title":"s","version":"1"},"paths":{}}}"#,
    ),
    (
        "POST",
        "/api/v1/ontology/type-drafts/from-sql-ddl",
        JSON,
        r#"{"ddl":"CREATE TABLE sweep (id TEXT);"}"#,
    ),
    (
        "POST",
        "/api/v1/projections",
        JSON,
        r#"{"task_iri":"iri://sweep"}"#,
    ),
    ("POST", "/api/v1/prompts", JSON, PROMPT_BODY),
    ("POST", "/api/v1/prompts/:id/activate", JSON, "{}"),
    (
        "POST",
        "/api/v1/providers/models",
        JSON,
        r#"{"base_url":"","api_key":""}"#,
    ),
    (
        "POST",
        "/api/v1/public/agents/:id/chat",
        JSON,
        r#"{"message":"sweep"}"#,
    ),
    (
        "POST",
        "/api/v1/public/agents/:id/chat/stream",
        JSON,
        r#"{"message":"sweep"}"#,
    ),
    ("POST", "/api/v1/skills", JSON, SKILL_BODY),
    (
        "POST",
        "/api/v1/skills/import-git",
        JSON,
        r#"{"repo_url":"https://example.invalid/skill.git"}"#,
    ),
    (
        "POST",
        "/api/v1/skills/pipeline-rerun",
        JSON,
        r#"{"skill_iri":"skill://sweep/probe"}"#,
    ),
    (
        "POST",
        "/api/v1/tasks",
        JSON,
        r#"{"user_input":"sweep probe"}"#,
    ),
    ("POST", "/api/v1/tasks/:task_id/cancel", JSON, "{}"),
    (
        "POST",
        "/api/v1/tasks/stream",
        JSON,
        r#"{"prompt":"sweep probe"}"#,
    ),
    (
        "POST",
        "/mcp",
        JSON,
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#,
    ),
    (
        "POST",
        "/v1/chat/completions",
        JSON,
        r#"{"model":"sweep","messages":[{"role":"user","content":"sweep"}]}"#,
    ),
    (
        "POST",
        "/v1/invocations",
        JSON,
        r#"{"agent_id":"sweep","input":"sweep"}"#,
    ),
    ("POST", "/v1/invocations/:id/cancel", JSON, "{}"),
    ("PUT", "/api/v1/agents/:id", JSON, r#"{"name":"sweep"}"#),
    (
        "PUT",
        "/api/v1/api-clients/:id",
        JSON,
        r#"{"name":"sweep"}"#,
    ),
    ("PUT", "/api/v1/config", JSON, "{}"),
    ("PUT", "/api/v1/kb/bases/:id", JSON, r#"{"name":"sweep"}"#),
    (
        "PUT",
        "/api/v1/kb/categories/:id",
        JSON,
        r#"{"name":"sweep"}"#,
    ),
    (
        "PUT",
        "/api/v1/knowledge-packs/:id",
        JSON,
        r#"{"name":"sweep"}"#,
    ),
    (
        "PUT",
        "/api/v1/ontology/action-types/:id",
        JSON,
        r#"{"id":"SweepAction","iri":"https://example.invalid/SweepAction","label":"Sweep","description":"","applies_to":"FaultCode","parameters":[],"preconditions":[],"side_effects":[],"icon":"Zap"}"#,
    ),
    (
        "PUT",
        "/api/v1/ontology/function-defs/:id",
        JSON,
        r#"{"id":"SweepFn","label":"Sweep","description":"","applies_to":"FaultCode","returns":"number","expression":"1"}"#,
    ),
    ("PUT", "/api/v1/ontology/guardrails", JSON, "{}"),
    (
        "PUT",
        "/api/v1/ontology/link-types/:id",
        JSON,
        r#"{"id":"SweepLink","iri":"https://example.invalid/SweepLink","label":"Sweep","description":"","source":"FaultCode","target":"FaultCode","cardinality":"one_to_many"}"#,
    ),
    (
        "PUT",
        "/api/v1/ontology/object-types/:id",
        JSON,
        r#"{"id":"SweepObject","iri":"https://example.invalid/SweepObject","label":"Sweep","description":"","icon":"Box","color":"blue","primary_key":"name","title_property":"name","properties":[]}"#,
    ),
    (
        "PUT",
        "/api/v1/prompts/:id/canary",
        JSON,
        r#"{"percent":10}"#,
    ),
];

fn probe_request(method: &str, path: &str) -> (&'static str, &'static str) {
    PROBE_BODIES
        .iter()
        .find(|(m, p, _, _)| *m == method && *p == path)
        .map(|(_, _, content_type, body)| (*content_type, *body))
        .unwrap_or((JSON, "{}"))
}

/// Routes that must stay protected (401 for both probes). Guards against a
/// regression being absorbed by a status change into another list.
const MUST_BE_PROTECTED: &[(&str, &str)] = &[
    ("POST", "/api/v1/tasks"),
    ("POST", "/api/v1/tasks/stream"),
    ("GET", "/api/v1/kb/bases/:id/documents"),
    ("GET", "/api/v1/knowledge-packs/:id"),
    ("GET", "/api/v1/batch/events"),
    ("POST", "/v1/invocations"),
    ("GET", "/v1/invocations"),
    ("GET", "/v1/invocations/:id"),
    ("POST", "/v1/invocations/:id/cancel"),
    ("GET", "/v1/invocations/:id/events"),
    ("GET", "/api/v1/ontology/health"),
    ("GET", "/api/v1/skills/manifest"),
    ("GET", "/api/v1/skills/pipeline-runs"),
    ("GET", "/api/v1/market/packages"),
    ("GET", "/api/v1/api-audit"),
    ("GET", "/api/v1/audit/integrity"),
    ("GET", "/api/v1/audit/actions"),
    ("GET", "/api/v1/skills"),
    ("GET", "/api/v1/prompts"),
    ("GET", "/api/v1/ontology/types"),
    ("GET", "/api/v1/memory/unified-stats"),
    ("GET", "/metrics"),
    ("GET", "/api/v1/tasks/trends"),
    ("GET", "/api/v1/blackboard/nodes"),
    ("DELETE", "/api/v1/skills"),
    ("DELETE", "/api/v1/mcp/skill-exposures"),
    ("GET", "/api/v1/prompts/resolve"),
];

const ROUTER_SOURCE: &str = include_str!("mod.rs");
const FAKE_KEY: &str = "wao_fake_0000000000000000000000000000";

/// The `Router::new() ... .with_state(state)` chain of `build_router`, plus
/// whatever follows `.with_state(state)` up to the end of the function.
fn router_chain(source: &str) -> (&str, &str) {
    let start = source
        .find("pub fn build_router(")
        .expect("build_router present");
    let body = &source[start..];
    let chain_start = body
        .find("Router::new()")
        .expect("Router::new() in build_router");
    let body = &body[chain_start..];
    let end = body
        .find(".with_state(state)")
        .expect("build_router calls .with_state(state)");
    let after = &body[end + ".with_state(state)".len()..];
    (&body[..end], after)
}

fn has_call(chain: &str, name: &str) -> bool {
    let needle = format!("{name}(");
    let bytes = chain.as_bytes();
    let mut from = 0;
    while let Some(pos) = chain[from..].find(&needle) {
        let at = from + pos;
        let prev = if at == 0 { b' ' } else { bytes[at - 1] };
        if !(prev.is_ascii_alphanumeric() || prev == b'_') {
            return true;
        }
        from = at + needle.len();
    }
    false
}

/// Constructs the route parser does not understand. Any of them would let a
/// route escape the sweep, so the guard fails instead.
fn router_source_violations(source: &str) -> Vec<String> {
    let (chain, after) = router_chain(source);
    let mut violations = Vec::new();
    for token in [".merge(", ".nest(", "route_service(", ".fallback("] {
        if chain.contains(token) {
            violations.push(format!("build_router uses {token}"));
        }
    }
    for name in ["any", "on"] {
        if has_call(chain, name) {
            violations.push(format!("build_router uses {name}(...)"));
        }
    }
    if chain.contains("_service(") {
        violations.push("build_router uses a *_service(...) call".to_string());
    }
    if !after.trim_start().starts_with('}') {
        violations.push(".with_state(state) is not the last call in build_router".to_string());
    }
    violations
}

/// Parse `(METHOD, path)` pairs from the `.route(...)` calls in `build_router`.
/// Returns the routes and the paths whose `.route(` block had no method.
fn parse_routes(source: &str) -> (Vec<(String, String)>, Vec<String>) {
    let (chain, _) = router_chain(source);
    let mut routes = Vec::new();
    let mut unparsed = Vec::new();
    for chunk in chain.split(".route(").skip(1) {
        let open = chunk.find('"').expect("route path literal");
        let close = open + 1 + chunk[open + 1..].find('"').expect("route path end");
        let path = chunk[open + 1..close].to_string();
        let rest = &chunk[close + 1..];
        let mut found = false;
        for method in ["get", "post", "put", "delete", "patch"] {
            if has_call(rest, method) {
                routes.push((method.to_uppercase(), path.clone()));
                found = true;
            }
        }
        if !found {
            unparsed.push(path);
        }
    }
    routes.sort();
    routes.dedup();
    (routes, unparsed)
}

fn registered_routes() -> Vec<(String, String)> {
    let (routes, unparsed) = parse_routes(ROUTER_SOURCE);
    assert!(
        unparsed.is_empty(),
        "route blocks with no parsed method: {unparsed:?}"
    );
    routes
}

fn concrete_path(path: &str) -> String {
    path.split('/')
        .map(|segment| {
            if segment.starts_with(':') || segment.starts_with('*') {
                uuid::Uuid::new_v4().hyphenated().to_string()
            } else {
                segment.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn probe_uri(path: &str) -> String {
    let uri = concrete_path(path);
    match PROBE_QUERIES.iter().find(|(p, _)| *p == path) {
        Some((_, query)) => format!("{uri}?{query}"),
        None => uri,
    }
}

fn setup(dir: &std::path::Path) -> EnvGuard {
    EnvGuard::set(&[
        ("AGENTOS_AUTH_MODE", "hs256".into()),
        ("AGENTOS_AUTH_STRICT", "true".into()),
        (
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long".into(),
        ),
        ("AGENTOS_DATA_DIR", dir.to_string_lossy().into_owned()),
        ("MCP_JWT_SUBJECT", "route-sweep-test".into()),
        (PLATFORM_ADMIN_TENANT_ENV, "platform".into()),
        (
            "MCP_OUTBOUND_ALLOWED_ORIGINS",
            "https://example.invalid".into(),
        ),
        ("AGENTOS_ALLOW_ANONYMOUS_READS", "false".into()),
        ("AGENTOS_METRICS_PUBLIC", "false".into()),
        ("AGENTOS_METRICS_SCRAPE_TOKEN", String::new()),
    ])
}

fn real_router(dir: &std::path::Path) -> Router {
    let state = test_state(dir);
    super::build_router(
        state.core.clone(),
        state.gateway.clone(),
        state.kg_store.clone(),
        serde_json::json!({}),
        state.agents_info.clone(),
        state.vector_store.clone(),
        None,
        None,
        crate::config::OnlineCorpusWatcherSettings::default(),
        state.shutdown.clone(),
    )
}

async fn status_for(router: &Router, method: &str, path: &str, key: Option<&str>) -> String {
    let (content_type, payload) = probe_request(method, path);
    let mut builder = Request::builder()
        .method(Method::from_bytes(method.as_bytes()).unwrap())
        .uri(probe_uri(path))
        .header("content-type", content_type);
    if let Some(key) = key {
        builder = builder
            .header("authorization", format!("Bearer {key}"))
            .header("x-api-key", key);
    }
    let body = if method == "GET" || method == "DELETE" {
        Body::empty()
    } else {
        Body::from(payload)
    };
    match tokio::time::timeout(
        Duration::from_secs(10),
        router.clone().oneshot(builder.body(body).unwrap()),
    )
    .await
    {
        Ok(Ok(response)) => response.status().as_u16().to_string(),
        Ok(Err(error)) => format!("error:{error}"),
        Err(_) => "timeout".to_string(),
    }
}

/// Probes every non-allowlisted route anonymously and with a fake key.
/// Returns `(method, path, class, "anon=<status> fake_key=<status>")`.
async fn sweep(
    router: &Router,
    routes: &[(String, String)],
) -> Vec<(String, String, ProbeClass, String)> {
    let mut results = Vec::new();
    for (method, path) in routes {
        if ANONYMOUS_ALLOWLIST
            .iter()
            .any(|(m, p)| m == method && p == path)
        {
            continue;
        }
        let anonymous = status_for(router, method, path, None).await;
        let fake_key = status_for(router, method, path, Some(FAKE_KEY)).await;
        let classes = [classify(&anonymous), classify(&fake_key)];
        let class = if classes.contains(&ProbeClass::Open) {
            ProbeClass::Open
        } else if classes.contains(&ProbeClass::Inconclusive) {
            ProbeClass::Inconclusive
        } else {
            ProbeClass::Protected
        };
        results.push((
            method.clone(),
            path.clone(),
            class,
            format!("anon={anonymous} fake_key={fake_key}"),
        ));
    }
    results
}

fn listed(list: &[(&str, &str)], method: &str, path: &str) -> bool {
    list.iter().any(|(m, p)| *m == method && *p == path)
}

fn known_gap(method: &str, path: &str) -> bool {
    KNOWN_GAPS
        .iter()
        .any(|(m, p, _)| *m == method && *p == path)
}

#[test]
fn isolation_contract_anonymous_route_sweep_router_source_guard() {
    let violations = router_source_violations(ROUTER_SOURCE);
    assert!(violations.is_empty(), "{violations:?}");
    let (_, unparsed) = parse_routes(ROUTER_SOURCE);
    assert!(
        unparsed.is_empty(),
        "route blocks with no parsed method: {unparsed:?}"
    );
}

#[test]
fn isolation_contract_anonymous_route_sweep_guard_rejects_unparsed_constructs() {
    let (chain, _) = router_chain(ROUTER_SOURCE);
    let original = format!("{chain}.with_state(state)");
    for canary in [
        ".route(\"/api/v1/__canary_any\", any(health_handler))",
        ".merge(Router::new())",
        ".nest(\"/x\", Router::new())",
        ".route_service(\"/x\", svc)",
        ".fallback(health_handler)",
        ".route(\"/x\", on(MethodFilter::GET, health_handler))",
        ".route(\"/x\", get_service(svc))",
    ] {
        let mutated =
            ROUTER_SOURCE.replacen(&original, &format!("{chain}{canary}.with_state(state)"), 1);
        assert_ne!(mutated, ROUTER_SOURCE);
        assert!(
            !router_source_violations(&mutated).is_empty(),
            "guard missed {canary}"
        );
    }
    let trailing = ROUTER_SOURCE.replacen(
        &original,
        &format!("{original}.layer(tower::layer::util::Identity::new())"),
        1,
    );
    assert!(!router_source_violations(&trailing).is_empty());
    let unparsed = ROUTER_SOURCE.replacen(
        &original,
        &format!("{chain}.route(\"/api/v1/__canary_any\", any(health_handler)).with_state(state)"),
        1,
    );
    assert_eq!(
        parse_routes(&unparsed).1,
        vec!["/api/v1/__canary_any".to_string()]
    );
}

#[tokio::test]
async fn isolation_contract_anonymous_route_sweep() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = setup(dir.path());
    let routes = registered_routes();
    assert!(
        routes.len() >= 100,
        "route parser found only {} routes",
        routes.len()
    );
    assert!(KNOWN_GAPS.is_empty(), "KNOWN_GAPS must stay empty");
    assert!(INCONCLUSIVE.is_empty(), "INCONCLUSIVE must stay empty");
    for (method, path) in &routes {
        if method == "POST" || method == "PUT" {
            assert!(
                PROBE_BODIES
                    .iter()
                    .any(|(m, p, _, _)| m == method && p == path),
                "POST/PUT {method} {path} needs a well-formed probe body"
            );
        }
    }
    let registered = |m: &str, p: &str| routes.iter().any(|(rm, rp)| rm == m && rp == p);
    for (method, path) in ANONYMOUS_ALLOWLIST {
        assert!(
            registered(method, path),
            "allowlisted {method} {path} not registered"
        );
    }
    for (method, path, _) in KNOWN_GAPS {
        assert!(
            registered(method, path),
            "KNOWN_GAPS {method} {path} not registered"
        );
        assert!(
            !listed(ANONYMOUS_ALLOWLIST, method, path),
            "{method} {path} in ANONYMOUS_ALLOWLIST and KNOWN_GAPS"
        );
    }
    for (method, path) in INCONCLUSIVE {
        assert!(
            registered(method, path),
            "INCONCLUSIVE {method} {path} not registered"
        );
        assert!(
            !listed(ANONYMOUS_ALLOWLIST, method, path) && !known_gap(method, path),
            "{method} {path} in INCONCLUSIVE and another list"
        );
    }

    for (method, path) in MUST_BE_PROTECTED {
        assert!(
            registered(method, path),
            "MUST_BE_PROTECTED {method} {path} not registered"
        );
        assert!(
            !listed(ANONYMOUS_ALLOWLIST, method, path)
                && !known_gap(method, path)
                && !listed(INCONCLUSIVE, method, path),
            "MUST_BE_PROTECTED {method} {path} is also in another list"
        );
    }

    let router = real_router(dir.path());
    let results = sweep(&router, &routes).await;
    for (method, path) in MUST_BE_PROTECTED {
        let result = results
            .iter()
            .find(|(m, p, _, _)| m == method && p == path)
            .expect("protected route was probed");
        assert_eq!(
            result.2,
            ProbeClass::Protected,
            "{method} {path} must answer 401: {}",
            result.3
        );
    }
    let count = |class: ProbeClass| results.iter().filter(|r| r.2 == class).count();
    eprintln!(
        "anonymous sweep: routes={} protected_401={} inconclusive={} open={}",
        routes.len(),
        count(ProbeClass::Protected),
        count(ProbeClass::Inconclusive),
        count(ProbeClass::Open)
    );

    let mut failures = Vec::new();
    for (method, path, class, statuses) in &results {
        let gap = known_gap(method, path);
        let inconclusive = listed(INCONCLUSIVE, method, path);
        match class {
            ProbeClass::Open if !gap => failures.push(format!(
                "open route not in KNOWN_GAPS: {method} {path} -> {statuses}"
            )),
            ProbeClass::Inconclusive if !inconclusive => failures.push(format!(
                "inconclusive route not in INCONCLUSIVE: {method} {path} -> {statuses}"
            )),
            ProbeClass::Protected if gap || inconclusive => failures.push(format!(
                "now protected, remove from KNOWN_GAPS/INCONCLUSIVE: {method} {path}"
            )),
            ProbeClass::Inconclusive if gap => failures.push(format!(
                "KNOWN_GAPS entry no longer open: {method} {path} -> {statuses}"
            )),
            _ => {}
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A verified caller with the sweep's write body must get past the request
/// extractor. 400/415/422 here means the probe body is not well-formed, so
/// an anonymous probe could be rejected before authentication.
#[tokio::test]
async fn isolation_contract_anonymous_route_sweep_write_bodies_reach_auth() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = setup(dir.path());
    let router = real_router(dir.path());
    let token = jwt_for("tenant-a", &["DA"], "project-a");
    let mut failures = Vec::new();
    for (method, path, content_type, body) in PROBE_BODIES {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::from_bytes(method.as_bytes()).unwrap())
                    .uri(probe_uri(path))
                    .header("content-type", *content_type)
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::from(*body))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        let text = String::from_utf8_lossy(&bytes);
        let extractor_reject = matches!(status.as_u16(), 413 | 415)
            || text.contains("Failed to deserialize")
            || text.contains("missing field")
            || text.contains("Invalid `boundary`")
            || text.contains("Expected request");
        if extractor_reject {
            failures.push(format!("{method} {path} -> {status} {text}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Negative control: an unauthenticated route added to the real router must
/// be reported by the sweep.
#[tokio::test]
async fn isolation_contract_anonymous_route_sweep_catches_unguarded_route() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = setup(dir.path());
    let router = real_router(dir.path()).route(
        "/api/v1/__sweep_canary/:id",
        get(|| async { StatusCode::OK }),
    );
    let routes = vec![("GET".to_string(), "/api/v1/__sweep_canary/:id".to_string())];
    let results = sweep(&router, &routes).await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].2, ProbeClass::Open);
    assert_eq!(results[0].3, "anon=200 fake_key=200");
}

#[test]
fn isolation_contract_anonymous_route_sweep_parses_kb_documents_route() {
    let routes = registered_routes();
    for expected in [
        ("GET", "/api/v1/kb/bases/:id/documents"),
        ("GET", "/api/v1/knowledge-packs"),
        ("GET", "/api/v1/knowledge-packs/:id"),
        ("DELETE", "/api/v1/kb/categories/:id"),
        ("PUT", "/api/v1/kb/categories/:id"),
        ("POST", "/api/v1/public/agents/:id/chat"),
    ] {
        assert!(
            routes
                .iter()
                .any(|(m, p)| m == expected.0 && p == expected.1),
            "parser missed {expected:?}"
        );
    }
}

fn jwt_for(tenant: &str, roles: &[&str], project: &str) -> String {
    jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &super::iam::JwtClaims {
            sub: format!("{tenant}-sweep-user"),
            tenant_id: tenant.into(),
            project_id: Some(project.into()),
            roles: roles.iter().map(|role| (*role).into()).collect(),
            exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                as usize,
        },
        &jsonwebtoken::EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
            .expect("non-empty HMAC secret"),
    )
    .unwrap()
}

async fn call(
    router: &Router,
    method: Method,
    uri: &str,
    token: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}

/// Knowledge packs and KB categories are platform-level shared objects:
/// tenant DA may list but not write; only a platform admin may write.
#[tokio::test]
async fn isolation_contract_kb_shared_registries_require_platform_admin_writes() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = setup(dir.path());
    let router = real_router(dir.path());
    let admin = jwt_for("platform", &[super::iam::PLATFORM_ADMIN_ROLE], "ops");
    let tenant_da = jwt_for("tenant-a", &["DA"], "project-a");

    for (collection, list_key, item_key) in [
        ("/api/v1/kb/categories", "categories", "category"),
        (
            "/api/v1/knowledge-packs",
            "knowledge_packs",
            "knowledge_pack",
        ),
    ] {
        let (status, _) = call(
            &router,
            Method::POST,
            collection,
            &tenant_da,
            serde_json::json!({"name": "tenant-made"}),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{collection} DA create");

        let (status, created) = call(
            &router,
            Method::POST,
            collection,
            &admin,
            serde_json::json!({"name": "shared"}),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{collection} PA create");
        let id = created["id"].as_str().unwrap().to_string();
        let item = format!("{collection}/{id}");

        let (status, _) = call(
            &router,
            Method::PUT,
            &item,
            &tenant_da,
            serde_json::json!({"name": "hijacked"}),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{item} DA update");
        let (status, _) = call(
            &router,
            Method::DELETE,
            &item,
            &tenant_da,
            serde_json::Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{item} DA delete");

        // Tenant DA may read; data is unchanged.
        let (status, listed) = call(
            &router,
            Method::GET,
            collection,
            &tenant_da,
            serde_json::Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{collection} DA list");
        let entry = listed[list_key]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["id"] == id.as_str())
            .cloned()
            .expect("entry survives DA delete");
        assert_eq!(entry["name"], "shared");

        let (status, updated) = call(
            &router,
            Method::PUT,
            &item,
            &admin,
            serde_json::json!({"name": "renamed"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{item} PA update");
        assert_eq!(updated[item_key]["name"], "renamed");
        let (status, _) = call(
            &router,
            Method::DELETE,
            &item,
            &admin,
            serde_json::Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{item} PA delete");
    }
}

/// The batch SSE endpoint rejects anonymous callers before opening a stream.
#[tokio::test]
async fn isolation_contract_batch_events_sse_rejects_before_stream() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = setup(dir.path());
    let router = real_router(dir.path());
    let response = tokio::time::timeout(
        Duration::from_secs(5),
        router.clone().oneshot(
            Request::builder()
                .uri("/api/v1/batch/events")
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .await
    .expect("anonymous SSE must not hang")
    .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    assert!(!content_type.contains("text/event-stream"));
    let body = tokio::time::timeout(
        Duration::from_secs(5),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("body is finite")
    .unwrap();
    assert!(!String::from_utf8_lossy(&body).contains("data:"));
}
