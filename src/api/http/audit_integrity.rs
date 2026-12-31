//! Read-only audit-chain verification for the control plane.
//!
//! The response reports counts and a pass/fail only. It never returns
//! payloads, tenant identifiers, or the signing key.

use axum::{
    extract::RawQuery,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Deserialize;
use serde_json::json;

use super::iam::UserIdentity;
use crate::audit::{data_root, query_action_audit, verify_data_root};

#[derive(Debug, Deserialize)]
struct ActionAuditQuery {
    limit: Option<usize>,
    offset: Option<usize>,
}

/// `GET /api/v1/audit/integrity`
pub(crate) async fn audit_integrity_handler(identity: UserIdentity) -> Response {
    if let Err(error) = identity.require_control_plane_da("audit integrity") {
        return error.into_response();
    }
    let report = verify_data_root(&data_root());
    let status = if report.ok {
        StatusCode::OK
    } else {
        StatusCode::CONFLICT
    };
    (
        status,
        Json(json!({
            "ok": report.ok,
            "signed": report.signed,
            "entries": report.entries,
            "sources": report.sources,
            "error": report.error,
            "index": report.index,
        })),
    )
        .into_response()
}

/// `GET /api/v1/audit/actions`
///
/// Returns the caller's own action-audit records. Another tenant or project
/// sees an empty page. Anonymous callers are rejected.
pub(crate) async fn list_action_audit_handler(
    identity: UserIdentity,
    RawQuery(raw): RawQuery,
) -> Response {
    let claims = match identity.isolation_claims() {
        Some(claims) => claims,
        None => {
            return identity
                .require_verified_isolation_claims("action audit")
                .expect_err("missing claims")
                .into_response();
        }
    };
    let query: ActionAuditQuery = match super::parse_verified_query(raw.as_deref()) {
        Ok(query) => query,
        Err(response) => return *response,
    };
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let offset = query.offset.unwrap_or(0);
    let (total, events) =
        query_action_audit(claims.tenant_id(), claims.project_id(), limit, offset);
    (
        StatusCode::OK,
        Json(json!({
            "total": total,
            "limit": limit,
            "offset": offset,
            "events": events,
        })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::Request,
        routing::get,
        Router,
    };
    use jsonwebtoken::{encode, EncodingKey, Header};
    use tower::ServiceExt;

    use crate::api::http::{iam::JwtClaims, TEST_ENV_LOCK};

    fn token(tenant: &str, project: &str, roles: Vec<String>) -> String {
        encode(
            &Header::default(),
            &JwtClaims {
                sub: "audit-reader".to_string(),
                tenant_id: tenant.to_string(),
                project_id: Some(project.to_string()),
                roles,
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
                .expect("non-empty HMAC secret"),
        )
        .unwrap()
    }

    async fn get_integrity(
        router: &Router,
        bearer: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
        let mut request = Request::builder().uri("/integrity");
        if let Some(bearer) = bearer {
            request = request.header("authorization", format!("Bearer {bearer}"));
        }
        let response = router
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap_or(json!({})))
    }

    #[tokio::test]
    async fn isolation_contract_audit_integrity_requires_da_claims() {
        let _env = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let router = Router::new().route("/integrity", get(audit_integrity_handler));
        assert_eq!(
            get_integrity(&router, None).await.0,
            StatusCode::UNAUTHORIZED
        );
        let no_da = token("tenant-a", "project-a", vec![]);
        assert_eq!(
            get_integrity(&router, Some(&no_da)).await.0,
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn isolation_contract_action_audit_query_is_claims_scoped_and_paginated() {
        let _env = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let previous = std::env::var_os("AGENTOS_DATA_DIR");
        std::env::set_var("AGENTOS_DATA_DIR", dir.path());
        for index in 0..3 {
            crate::audit::persist_action_audit(&json!({
                "tenant_id": "tenant-a",
                "project_id": "project-a",
                "actor_id": "actor-a",
                "action_id": format!("action-{index}"),
                "staging_id": format!("stage-{index}"),
                "decision": "committed",
                "violations": [],
                "api_key": "sk-secret-value-should-redact",
            }))
            .unwrap();
        }
        crate::audit::persist_action_audit(&json!({
            "tenant_id": "tenant-b",
            "project_id": "project-b",
            "actor_id": "actor-b",
            "action_id": "foreign-action",
            "staging_id": "foreign-stage",
            "decision": "committed",
            "violations": [],
        }))
        .unwrap();

        let router = Router::new().route("/actions", get(list_action_audit_handler));
        assert_eq!(
            get_integrity_at(&router, "/actions", None).await.0,
            StatusCode::UNAUTHORIZED
        );

        let tenant_a = token("tenant-a", "project-a", vec!["DA".into()]);
        let (status, body) =
            get_integrity_at(&router, "/actions?limit=1&offset=1", Some(&tenant_a)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["total"], 3);
        assert_eq!(body["limit"], 1);
        assert_eq!(body["offset"], 1);
        assert_eq!(body["events"].as_array().unwrap().len(), 1);
        assert_eq!(body["events"][0]["action_id"], "action-1");
        let encoded = body.to_string();
        assert!(!encoded.contains("sk-secret-value-should-redact"));
        assert!(!encoded.contains("foreign-action"));

        let tenant_b = token("tenant-b", "project-b", vec!["DA".into()]);
        let (status, body) = get_integrity_at(&router, "/actions", Some(&tenant_b)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["total"], 1);
        assert_eq!(body["events"][0]["action_id"], "foreign-action");
        assert!(!body.to_string().contains("action-0"));

        match previous {
            Some(value) => std::env::set_var("AGENTOS_DATA_DIR", value),
            None => std::env::remove_var("AGENTOS_DATA_DIR"),
        }
    }

    async fn get_integrity_at(
        router: &Router,
        uri: &str,
        bearer: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
        let mut request = Request::builder().uri(uri);
        if let Some(bearer) = bearer {
            request = request.header("authorization", format!("Bearer {bearer}"));
        }
        let response = router
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap_or(json!({})))
    }
}
