//! Table-driven cross-tenant probes for audit and related read paths.
//!
//! Every case must fail closed: the foreign tenant sees the same empty or
//! not-found result as a missing record, never the other tenant's payload.

#![allow(clippy::await_holding_lock)]

use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    Router,
};
use jsonwebtoken::{encode, EncodingKey, Header};
use serde_json::{json, Value};
use tower::ServiceExt;

use super::{
    control_plane_route_auth_tests::{test_state, EnvGuard},
    iam::{JwtClaims, PLATFORM_ADMIN_TENANT_ENV},
    TEST_ENV_LOCK,
};

const SECRET: &[u8] = b"test-hs256-secret-at-least-32-bytes-long";

fn token(tenant: &str, project: &str, roles: &[&str]) -> String {
    encode(
        &Header::default(),
        &JwtClaims {
            sub: format!("actor-{tenant}"),
            tenant_id: tenant.to_string(),
            project_id: Some(project.to_string()),
            roles: roles.iter().map(|role| (*role).to_string()).collect(),
            exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                as usize,
        },
        &EncodingKey::from_secret(SECRET).expect("non-empty HMAC secret"),
    )
    .unwrap()
}

fn setup(dir: &std::path::Path) -> EnvGuard {
    EnvGuard::set(&[
        ("AGENTOS_AUTH_MODE", "hs256".into()),
        ("AGENTOS_AUTH_STRICT", "true".into()),
        (
            "AGENTOS_JWT_SECRET",
            String::from_utf8(SECRET.to_vec()).unwrap(),
        ),
        ("AGENTOS_DATA_DIR", dir.to_string_lossy().into_owned()),
        (PLATFORM_ADMIN_TENANT_ENV, "platform".into()),
        (
            "MCP_OUTBOUND_ALLOWED_ORIGINS",
            "https://example.invalid".into(),
        ),
        ("AGENTOS_ALLOW_ANONYMOUS_READS", "false".into()),
        ("AGENTOS_METRICS_PUBLIC", "false".into()),
    ])
}

fn real_router(dir: &std::path::Path) -> Router {
    let state = test_state(dir);
    super::build_router(
        state.core.clone(),
        state.gateway.clone(),
        state.kg_store.clone(),
        json!({}),
        state.agents_info.clone(),
        state.vector_store.clone(),
        None,
        None,
        crate::config::OnlineCorpusWatcherSettings::default(),
        state.shutdown.clone(),
    )
}

async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    bearer: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(bearer) = bearer {
        builder = builder.header("authorization", format!("Bearer {bearer}"));
    }
    let response = router
        .clone()
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let value =
        serde_json::from_slice(&body).unwrap_or(json!({ "raw": String::from_utf8_lossy(&body) }));
    (status, value)
}

#[tokio::test]
async fn isolation_contract_cross_tenant_audit_reads_fail_closed() {
    let _env = TEST_ENV_LOCK
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _audit = crate::tools::tool_guard::GUARD_AUDIT_TEST_LOCK.lock();
    let dir = tempfile::tempdir().unwrap();
    let _guard = setup(dir.path());
    let router = real_router(dir.path());

    crate::tools::tool_guard::GUARD_AUDIT_LOG.write().push(
        crate::tools::tool_guard::GuardAuditEntry {
            timestamp: 1,
            tool_name: "http_request".into(),
            agent_id: "agent-a".into(),
            tenant_id: Some("tenant-a".into()),
            project_id: Some("project-a".into()),
            pre_injected: true,
            validation_passed: true,
            retry_count: 0,
            error: Some("tenant-a-secret-marker".into()),
            policy_denied_by: None,
        },
    );

    let tenant_b = token("tenant-b", "project-b", &["DA"]);
    let anonymous_paths = [
        ("GET", "/api/v1/guard/audit"),
        ("GET", "/api/v1/guard/stats"),
        ("GET", "/api/v1/api-audit"),
        ("GET", "/api/v1/audit/client-events"),
        ("GET", "/api/v1/audit/integrity"),
        ("GET", "/api/v1/audit/actions"),
        ("GET", "/api/v1/skills"),
        ("GET", "/api/v1/prompts"),
        ("GET", "/api/v1/ontology/types"),
        ("GET", "/api/v1/memory/unified-stats"),
        ("GET", "/metrics"),
        ("GET", "/api/v1/tasks"),
        ("GET", "/api/v1/agents"),
        ("GET", "/api/v1/blackboard/tasks"),
        ("GET", "/api/v1/blackboard/nodes"),
        ("GET", "/api/v1/tasks/trends"),
        ("GET", "/api/v1/ontology/health"),
        ("GET", "/api/v1/skills/manifest"),
        ("GET", "/api/v1/market/packages"),
        ("GET", "/v1/invocations"),
        ("GET", "/api/v1/kb/bases"),
        ("GET", "/api/v1/knowledge-packs"),
        ("GET", "/api/v1/prompts/resolve"),
    ];
    for (method, path) in anonymous_paths {
        let (status, _) = send(&router, method, path, None).await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "{method} {path} must reject anonymous callers"
        );
    }

    let (status, body) = send(&router, "GET", "/api/v1/guard/audit", Some(&tenant_b)).await;
    assert_eq!(status, StatusCode::OK);
    let encoded = body.to_string();
    assert!(
        !encoded.contains("tenant-a-secret-marker"),
        "guard audit leaked another tenant's entry"
    );
    assert_eq!(body["total"], 0);

    let (status, body) = send(&router, "GET", "/api/v1/api-audit", Some(&tenant_b)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 0);

    let (status, body) = send(
        &router,
        "GET",
        "/api/v1/audit/client-events",
        Some(&tenant_b),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["total"], 0);

    crate::tools::tool_guard::GUARD_AUDIT_LOG
        .write()
        .retain(|entry| entry.error.as_deref() != Some("tenant-a-secret-marker"));
}
