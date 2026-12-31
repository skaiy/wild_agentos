//! Default-deny authentication for every route except liveness and readiness.
//!
//! Anonymous callers receive `401` before a handler or body extractor runs.
//! A verified JWT, a valid API key, or a non-strict `X-Identity` header
//! counts as authenticated. `GET /metrics` stays closed unless a scrape
//! token matches, a caller is authenticated, or `AGENTOS_METRICS_PUBLIC=true`.
//! `AGENTOS_ALLOW_ANONYMOUS_READS=true` restores the previous anonymous GET
//! behavior for a short compatibility list. Both switches default off.

use std::sync::Arc;

use axum::{
    body::Body,
    extract::State,
    http::{header, Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

use super::{iam, AppState};

pub(crate) const ALLOW_ANONYMOUS_READS_ENV: &str = "AGENTOS_ALLOW_ANONYMOUS_READS";
pub(crate) const METRICS_PUBLIC_ENV: &str = "AGENTOS_METRICS_PUBLIC";
pub(crate) const METRICS_SCRAPE_TOKEN_ENV: &str = "AGENTOS_METRICS_SCRAPE_TOKEN";

const LEGACY_ANONYMOUS_READS: &[&str] = &[
    "/api/v1/skills",
    "/api/v1/prompts",
    "/api/v1/ontology/types",
    "/api/v1/memory/unified-stats",
];

pub(crate) fn anonymous_reads_allowed() -> bool {
    std::env::var(ALLOW_ANONYMOUS_READS_ENV).as_deref() == Ok("true")
}

fn metrics_public() -> bool {
    std::env::var(METRICS_PUBLIC_ENV).as_deref() == Ok("true")
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({
            "error": "authentication_required",
            "message": "Verified credentials are required",
        })),
    )
        .into_response()
}

fn bearer_token(headers: &axum::http::HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let mut parts = value.split_ascii_whitespace();
    if !parts
        .next()
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("bearer"))
    {
        return None;
    }
    parts.next().filter(|token| !token.is_empty())
}

fn constant_time_eq(left: &str, right: &str) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.bytes()
        .zip(right.bytes())
        .fold(0u8, |acc, (a, b)| acc | (a ^ b))
        == 0
}

fn scrape_token_matches(headers: &axum::http::HeaderMap) -> bool {
    let Ok(expected) = std::env::var(METRICS_SCRAPE_TOKEN_ENV) else {
        return false;
    };
    if expected.is_empty() {
        return false;
    }
    if let Some(token) = bearer_token(headers) {
        if constant_time_eq(token, &expected) {
            return true;
        }
    }
    headers
        .get("x-metrics-token")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|token| constant_time_eq(token, &expected))
}

async fn api_key_is_valid(state: &AppState, token: &str) -> bool {
    let keys = state.api_keys.read().await;
    let clients = state.api_clients.read().await;
    super::api_gov::resolve_bearer_token(token, &keys, &clients).is_ok()
}

async fn caller_is_authenticated(state: &AppState, headers: &axum::http::HeaderMap) -> bool {
    if let Some(token) = bearer_token(headers) {
        if token.starts_with("sk-") {
            return api_key_is_valid(state, token).await;
        }
        return iam::bearer_jwt_is_valid(token).await;
    }
    if headers.get("x-identity").is_some() && iam::dev_identity_allowed() {
        return true;
    }
    false
}

/// Whether `GET /metrics` may be served. Default closed.
pub(crate) async fn metrics_allowed(state: &AppState, headers: &axum::http::HeaderMap) -> bool {
    scrape_token_matches(headers)
        || metrics_public()
        || caller_is_authenticated(state, headers).await
}

pub(crate) fn legacy_anonymous_read(method: &axum::http::Method, path: &str) -> bool {
    anonymous_reads_allowed()
        && method == axum::http::Method::GET
        && LEGACY_ANONYMOUS_READS.contains(&path)
}

/// Axum middleware: reject anonymous callers before the handler runs.
pub(crate) async fn enforce(
    State(state): State<Arc<AppState>>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let path = request.uri().path().to_string();
    if path == "/health" || path == "/ready" {
        return next.run(request).await;
    }
    if path == "/metrics" {
        if metrics_allowed(&state, request.headers()).await {
            return next.run(request).await;
        }
        return unauthorized();
    }
    if legacy_anonymous_read(request.method(), &path)
        || caller_is_authenticated(&state, request.headers()).await
    {
        return next.run(request).await;
    }
    unauthorized()
}

/// Handler helper for reads that honor the legacy anonymous-read switch.
pub(crate) fn require_read_claims(
    identity: &iam::UserIdentity,
    resource: &str,
) -> Result<(), Box<Response>> {
    if identity.isolation_claims().is_some() || anonymous_reads_allowed() {
        return Ok(());
    }
    Err(Box::new(
        identity
            .require_verified_isolation_claims(resource)
            .expect_err("missing claims")
            .into_response(),
    ))
}

#[cfg(test)]
mod tests {
    use axum::{
        body::{to_bytes, Body},
        http::{Request, StatusCode},
        Router,
    };
    use jsonwebtoken::{encode, EncodingKey, Header};
    use serde_json::json;
    use tower::ServiceExt;

    use super::super::{
        control_plane_route_auth_tests::{test_state, EnvGuard},
        iam::JwtClaims,
        TEST_ENV_LOCK,
    };

    const SECRET: &[u8] = b"test-hs256-secret-at-least-32-bytes-long";

    fn token() -> String {
        encode(
            &Header::default(),
            &JwtClaims {
                sub: "reader".into(),
                tenant_id: "tenant-a".into(),
                project_id: Some("project-a".into()),
                roles: vec!["DA".into()],
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_secret(SECRET).expect("non-empty HMAC secret"),
        )
        .unwrap()
    }

    fn router(dir: &std::path::Path) -> Router {
        let state = test_state(dir);
        super::super::build_router(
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

    async fn get(router: &Router, uri: &str, headers: &[(&str, &str)]) -> (StatusCode, String) {
        let mut builder = Request::builder().uri(uri);
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        let response = router
            .clone()
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    fn base_env(dir: &std::path::Path) -> EnvGuard {
        EnvGuard::set(&[
            ("AGENTOS_AUTH_MODE", "hs256".into()),
            ("AGENTOS_AUTH_STRICT", "true".into()),
            (
                "AGENTOS_JWT_SECRET",
                String::from_utf8(SECRET.to_vec()).unwrap(),
            ),
            ("AGENTOS_DATA_DIR", dir.to_string_lossy().into_owned()),
            ("AGENTOS_ALLOW_ANONYMOUS_READS", "false".into()),
            ("AGENTOS_METRICS_PUBLIC", "false".into()),
            ("AGENTOS_METRICS_SCRAPE_TOKEN", String::new()),
            (
                "MCP_OUTBOUND_ALLOWED_ORIGINS",
                "https://example.invalid".into(),
            ),
        ])
    }

    #[tokio::test]
    async fn isolation_contract_default_deny_closes_anonymous_reads() {
        let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let _env = base_env(dir.path());
        let app = router(dir.path());
        assert_eq!(get(&app, "/health", &[]).await.0, StatusCode::OK);
        assert_ne!(get(&app, "/ready", &[]).await.0, StatusCode::UNAUTHORIZED);
        for path in [
            "/api/v1/skills",
            "/api/v1/prompts",
            "/api/v1/ontology/types",
            "/api/v1/memory/unified-stats",
            "/metrics",
            "/api/v1/audit/actions",
        ] {
            assert_eq!(
                get(&app, path, &[]).await.0,
                StatusCode::UNAUTHORIZED,
                "{path}"
            );
        }
        let bearer = format!("Bearer {}", token());
        assert_eq!(
            get(&app, "/api/v1/skills", &[("authorization", &bearer)])
                .await
                .0,
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn legacy_anonymous_reads_switch_restores_listed_gets() {
        let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let _env = base_env(dir.path());
        std::env::set_var("AGENTOS_ALLOW_ANONYMOUS_READS", "true");
        let app = router(dir.path());
        assert_eq!(get(&app, "/api/v1/skills", &[]).await.0, StatusCode::OK);
        assert_eq!(
            get(&app, "/api/v1/audit/actions", &[]).await.0,
            StatusCode::UNAUTHORIZED
        );
        std::env::set_var("AGENTOS_ALLOW_ANONYMOUS_READS", "false");
    }

    #[tokio::test]
    async fn metrics_scrape_token_and_public_flag() {
        let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let _env = base_env(dir.path());
        let app = router(dir.path());
        assert_eq!(get(&app, "/metrics", &[]).await.0, StatusCode::UNAUTHORIZED);
        std::env::set_var("AGENTOS_METRICS_SCRAPE_TOKEN", "scrape-token-value");
        assert_eq!(
            get(
                &app,
                "/metrics",
                &[("x-metrics-token", "scrape-token-value")]
            )
            .await
            .0,
            StatusCode::OK
        );
        std::env::set_var("AGENTOS_METRICS_SCRAPE_TOKEN", "");
        std::env::set_var("AGENTOS_METRICS_PUBLIC", "true");
        assert_eq!(get(&app, "/metrics", &[]).await.0, StatusCode::OK);
        std::env::set_var("AGENTOS_METRICS_PUBLIC", "false");
    }
}
