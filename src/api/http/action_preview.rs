//! HTTP API for ontology action preview, approval, revert, and time-travel.
//!
//! Isolation claims are required before the body is parsed so anonymous
//! probes receive 401 rather than an extractor error.

use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

use super::action_preview_body::parse_propose_request;
use super::iam::UserIdentity;
use super::AppState;
use crate::action_preview::{ActionPreviewEngine, PreviewError};
use crate::isolation::IsolationClaims;

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({"error": "verified JWT isolation claims are required"})),
    )
        .into_response()
}

fn error_response(error: PreviewError) -> Response {
    (
        error.status(),
        Json(json!({
            "error": error.to_string(),
            "code": error.code(),
        })),
    )
        .into_response()
}

fn claims_of(identity: &UserIdentity) -> Result<&IsolationClaims, Box<Response>> {
    identity
        .isolation_claims()
        .ok_or_else(|| Box::new(unauthorized()))
}

fn json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
        })
}

fn engine(state: &AppState) -> ActionPreviewEngine {
    ActionPreviewEngine::new(state.kg_store.clone())
}

async fn emit_audit(
    state: &AppState,
    claims: &IsolationClaims,
    action_id: &str,
    proposal_id: &str,
    decision: &str,
) {
    let payload = json!({
        "tenant_id": claims.tenant_id(),
        "project_id": claims.project_id(),
        "actor_id": claims.actor_id(),
        "action_id": action_id,
        "proposal_id": proposal_id,
        "decision": decision,
    })
    .to_string();
    state
        .core
        .events
        .emit(
            &claims
                .graph_iri()
                .unwrap_or_else(|_| "graph://invalid".to_string()),
            "ACTION_AUDIT",
            "ontology-action-preview",
            &payload,
        )
        .await;
}

pub(crate) async fn propose_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let claims = match claims_of(&identity) {
        Ok(claims) => claims,
        Err(response) => return *response,
    };
    if !json_content_type(&headers) {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Json(json!({"error": "content-type must be application/json"})),
        )
            .into_response();
    }
    let request = match parse_propose_request(&body) {
        Ok(request) => request,
        Err(response) => return *response,
    };
    let engine = engine(&state);
    match engine.propose(claims, request) {
        Ok(record) => {
            emit_audit(
                &state,
                claims,
                &record.action_id,
                &record.proposal_id,
                &format!("{:?}", record.status).to_ascii_lowercase(),
            )
            .await;
            (StatusCode::OK, Json(record)).into_response()
        }
        Err(error) => error_response(error),
    }
}

pub(crate) async fn list_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
) -> Response {
    let claims = match claims_of(&identity) {
        Ok(claims) => claims,
        Err(response) => return *response,
    };
    match engine(&state).list(claims) {
        Ok(records) => (StatusCode::OK, Json(json!({ "proposals": records }))).into_response(),
        Err(error) => error_response(error),
    }
}

pub(crate) async fn get_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    Path(proposal_id): Path<String>,
) -> Response {
    let claims = match claims_of(&identity) {
        Ok(claims) => claims,
        Err(response) => return *response,
    };
    match engine(&state).get(claims, &proposal_id) {
        Ok(record) => (StatusCode::OK, Json(record)).into_response(),
        Err(error) => error_response(error),
    }
}

async fn decide(
    state: Arc<AppState>,
    identity: UserIdentity,
    proposal_id: String,
    approve: bool,
    reason: Option<String>,
) -> Response {
    let claims = match claims_of(&identity) {
        Ok(claims) => claims,
        Err(response) => return *response,
    };
    let engine = engine(&state);
    let result = if approve {
        engine.approve(claims, &proposal_id, &identity.roles)
    } else {
        engine.reject(claims, &proposal_id, &identity.roles, reason.as_deref())
    };
    match result {
        Ok(record) => {
            let decision = if approve {
                "approved"
            } else {
                record.close_kind.as_deref().unwrap_or("rejected")
            };
            emit_audit(
                &state,
                claims,
                &record.action_id,
                &record.proposal_id,
                decision,
            )
            .await;
            (StatusCode::OK, Json(record)).into_response()
        }
        Err(error) => error_response(error),
    }
}

pub(crate) async fn approve_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    Path(proposal_id): Path<String>,
) -> Response {
    decide(state, identity, proposal_id, true, None).await
}

pub(crate) async fn reject_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    Path(proposal_id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if claims_of(&identity).is_err() {
        return unauthorized();
    }
    let reason = match parse_optional_reject_reason(&headers, &body) {
        Ok(reason) => reason,
        Err(response) => return *response,
    };
    decide(state, identity, proposal_id, false, reason).await
}

fn parse_optional_reject_reason(
    headers: &HeaderMap,
    body: &Bytes,
) -> Result<Option<String>, Box<Response>> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    if !json_content_type(headers) {
        return Err(Box::new(
            (
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                Json(json!({"error": "content-type must be application/json"})),
            )
                .into_response(),
        ));
    }
    super::action_preview_body::parse_reject_reason(body)
}

pub(crate) async fn apply_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    Path(proposal_id): Path<String>,
) -> Response {
    let claims = match claims_of(&identity) {
        Ok(claims) => claims,
        Err(response) => return *response,
    };
    match engine(&state).apply(claims, &proposal_id) {
        Ok(record) => {
            emit_audit(
                &state,
                claims,
                &record.action_id,
                &record.proposal_id,
                "applied",
            )
            .await;
            (StatusCode::OK, Json(record)).into_response()
        }
        Err(error) => error_response(error),
    }
}

pub(crate) async fn revert_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    Path(proposal_id): Path<String>,
) -> Response {
    let claims = match claims_of(&identity) {
        Ok(claims) => claims,
        Err(response) => return *response,
    };
    match engine(&state).revert(claims, &proposal_id) {
        Ok(record) => {
            emit_audit(
                &state,
                claims,
                &record.action_id,
                &record.proposal_id,
                "reverted",
            )
            .await;
            (StatusCode::OK, Json(record)).into_response()
        }
        Err(error) => error_response(error),
    }
}

pub(crate) async fn replay_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    Path(proposal_id): Path<String>,
) -> Response {
    let claims = match claims_of(&identity) {
        Ok(claims) => claims,
        Err(response) => return *response,
    };
    match engine(&state).replay(claims, &proposal_id) {
        Ok(report) => (StatusCode::OK, Json(report)).into_response(),
        Err(error) => error_response(error),
    }
}

pub(crate) async fn time_travel_handler(
    State(state): State<Arc<AppState>>,
    identity: UserIdentity,
    Path(proposal_id): Path<String>,
) -> Response {
    let claims = match claims_of(&identity) {
        Ok(claims) => claims,
        Err(response) => return *response,
    };
    match engine(&state).state_at(claims, &proposal_id) {
        Ok(state_at) => (StatusCode::OK, Json(state_at)).into_response(),
        Err(error) => error_response(error),
    }
}

#[cfg(test)]
mod http_tests {
    use super::*;
    use crate::api::http::control_plane_route_auth_tests::{test_state, EnvGuard};
    use crate::api::http::iam::JwtClaims;
    use crate::api::http::TEST_ENV_LOCK;
    use crate::isolation::IsolationClaims;
    use crate::knowledge_graph::store::{ClaimsGraphUpdate, KnowledgeGraphStore};
    use axum::body::{to_bytes, Body};
    use axum::http::Request;
    use axum::routing::{get, post};
    use axum::Router;
    use jsonwebtoken::{encode, EncodingKey, Header};
    use serde_json::Value;
    use tower::ServiceExt;

    fn jwt(tenant: &str, actor: &str) -> String {
        jwt_with_roles(tenant, actor, vec![])
    }

    fn jwt_with_roles(tenant: &str, actor: &str, roles: Vec<String>) -> String {
        encode(
            &Header::default(),
            &JwtClaims {
                sub: actor.to_string(),
                tenant_id: tenant.to_string(),
                project_id: Some("repair".into()),
                roles,
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
                .expect("non-empty HMAC secret"),
        )
        .unwrap()
    }

    fn app(state: Arc<AppState>) -> Router {
        Router::new()
            .route(
                "/api/v1/ontology/action-proposals",
                get(list_handler).post(propose_handler),
            )
            .route(
                "/api/v1/ontology/action-proposals/:proposal_id",
                get(get_handler),
            )
            .route(
                "/api/v1/ontology/action-proposals/:proposal_id/approve",
                post(approve_handler),
            )
            .route(
                "/api/v1/ontology/action-proposals/:proposal_id/reject",
                post(reject_handler),
            )
            .route(
                "/api/v1/ontology/action-proposals/:proposal_id/apply",
                post(apply_handler),
            )
            .route(
                "/api/v1/ontology/action-proposals/:proposal_id/revert",
                post(revert_handler),
            )
            .route(
                "/api/v1/ontology/action-proposals/:proposal_id/replay",
                post(replay_handler),
            )
            .route(
                "/api/v1/ontology/action-proposals/:proposal_id/time-travel",
                get(time_travel_handler),
            )
            .with_state(state)
    }

    #[tokio::test]
    async fn anonymous_proposal_is_unauthorized_before_body_parse() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let tmp = std::env::temp_dir().join(format!("preview_http_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let _env = EnvGuard::set(&[(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long".into(),
        )]);
        let app = app(test_state(&tmp));
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/ontology/action-proposals")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn preview_http_keeps_production_unchanged() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let tmp = std::env::temp_dir().join(format!("preview_http_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let _env = EnvGuard::set(&[(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long".into(),
        )]);
        let state = test_state(&tmp);
        let claims =
            IsolationClaims::from_verified("tenant-a", "repair", "ontology-tester").unwrap();
        let kg = KnowledgeGraphStore::with_shared_store(state.kg_store.clone()).unwrap();
        kg.update_for_claims(
            &claims,
            &ClaimsGraphUpdate::insert_data(
                "<https://agentos.ontology/ev/Vehicle/LVIN123> a <https://agentos.ontology/ev/Vehicle> . \
                 <https://agentos.ontology/ev/FaultCode/P0A80> a <https://agentos.ontology/ev/FaultCode> .",
            ),
        )
        .unwrap();
        let before = kg
            .query_sparql_for_claims(&claims, "SELECT ?s WHERE { ?s ?p ?o }")
            .unwrap()
            .len();
        let app = app(state);
        let token = jwt("tenant-a", "ontology-tester");
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/ontology/action-proposals")
                    .header("content-type", "application/json")
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::from(
                        json!({
                            "action_id": "GenerateRepairOrder",
                            "target": "P0A80",
                            "params": {"vehicle_vin": "LVIN123"},
                            "policy": "preview_only"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 1_000_000).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["status"], "previewed");
        assert_eq!(body["result_handle"]["kind"], "ontology_action_preview");
        let after = kg
            .query_sparql_for_claims(&claims, "SELECT ?s WHERE { ?s ?p ?o }")
            .unwrap()
            .len();
        assert_eq!(before, after);
        let proposal_id = body["proposal_id"].as_str().unwrap().to_string();
        let apply = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/v1/ontology/action-proposals/{proposal_id}/apply"
                    ))
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(apply.status(), StatusCode::OK);
        let applied = kg
            .query_sparql_for_claims(
                &claims,
                "SELECT ?s WHERE { ?s a <https://agentos.ontology/ev/RepairOrder> }",
            )
            .unwrap();
        assert_eq!(applied.len(), 1);
        let travel = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!(
                        "/api/v1/ontology/action-proposals/{proposal_id}/time-travel"
                    ))
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(travel.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn cross_tenant_http_proposal_is_not_found() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let tmp = std::env::temp_dir().join(format!("preview_http_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let _env = EnvGuard::set(&[(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long".into(),
        )]);
        let state = test_state(&tmp);
        let claims =
            IsolationClaims::from_verified("tenant-a", "repair", "ontology-tester").unwrap();
        let kg = KnowledgeGraphStore::with_shared_store(state.kg_store.clone()).unwrap();
        kg.update_for_claims(
            &claims,
            &ClaimsGraphUpdate::insert_data(
                "<https://agentos.ontology/ev/Vehicle/LVIN123> a <https://agentos.ontology/ev/Vehicle> . \
                 <https://agentos.ontology/ev/FaultCode/P0A80> a <https://agentos.ontology/ev/FaultCode> .",
            ),
        )
        .unwrap();
        let app = app(state);
        let token_a = jwt("tenant-a", "ontology-tester");
        let created = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/ontology/action-proposals")
                    .header("content-type", "application/json")
                    .header("authorization", format!("Bearer {token_a}"))
                    .body(Body::from(
                        json!({
                            "action_id": "GenerateRepairOrder",
                            "target": "P0A80",
                            "params": {"vehicle_vin": "LVIN123"},
                            "policy": "preview_only"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(created.status(), StatusCode::OK);
        let bytes = to_bytes(created.into_body(), 1_000_000).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        let proposal_id = body["proposal_id"].as_str().unwrap();
        let token_b = jwt("tenant-b", "other-actor");
        let hidden = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/v1/ontology/action-proposals/{proposal_id}"))
                    .header("authorization", format!("Bearer {token_b}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(hidden.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn missing_isolation_claims_fail_closed_on_every_proposal_route() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let tmp = std::env::temp_dir().join(format!("preview_http_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let _env = EnvGuard::set(&[(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long".into(),
        )]);
        let app = app(test_state(&tmp));
        let routes = [
            ("POST", "/api/v1/ontology/action-proposals"),
            ("GET", "/api/v1/ontology/action-proposals"),
            ("GET", "/api/v1/ontology/action-proposals/abc123"),
            ("POST", "/api/v1/ontology/action-proposals/abc123/approve"),
            ("POST", "/api/v1/ontology/action-proposals/abc123/reject"),
            ("POST", "/api/v1/ontology/action-proposals/abc123/apply"),
            ("POST", "/api/v1/ontology/action-proposals/abc123/revert"),
            ("POST", "/api/v1/ontology/action-proposals/abc123/replay"),
            (
                "GET",
                "/api/v1/ontology/action-proposals/abc123/time-travel",
            ),
        ];
        for (method, uri) in routes {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("content-type", "application/json")
                        .body(Body::from("{not-json"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::UNAUTHORIZED,
                "{method} {uri} must fail closed before body parse"
            );
        }

        let invalid = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/ontology/action-proposals")
                    .header("authorization", "Bearer not-a-jwt")
                    .header("content-type", "application/json")
                    .body(Body::from("{not-json"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(invalid.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn authenticated_invalid_proposal_json_is_rejected() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let tmp = std::env::temp_dir().join(format!("preview_http_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let _env = EnvGuard::set(&[(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long".into(),
        )]);
        let app = app(test_state(&tmp));
        let token = jwt("tenant-a", "ontology-tester");
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/ontology/action-proposals")
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(Body::from("{not-json"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn authenticated_proposal_requires_json_content_type() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let tmp = std::env::temp_dir().join(format!("preview_http_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let _env = EnvGuard::set(&[(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long".into(),
        )]);
        let app = app(test_state(&tmp));
        let token = jwt("tenant-a", "ontology-tester");
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/ontology/action-proposals")
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::from(
                        json!({
                            "action_id": "GenerateRepairOrder",
                            "target": "P0A80",
                            "params": {"vehicle_vin": "LVIN123"},
                            "policy": "preview_only"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    fn seed_repair_graph(state: &AppState, claims: &IsolationClaims) {
        let kg = KnowledgeGraphStore::with_shared_store(state.kg_store.clone()).unwrap();
        kg.update_for_claims(
            claims,
            &ClaimsGraphUpdate::insert_data(
                "<https://agentos.ontology/ev/VehicleModel/M-001> a <https://agentos.ontology/ev/VehicleModel> .",
            ),
        )
        .unwrap();
    }

    async fn propose_high_risk(app: Router, token: &str) -> String {
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/ontology/action-proposals")
                    .header("content-type", "application/json")
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::from(
                        json!({
                            "action_id": "MarkRecall",
                            "params": {"model_id": "M-001", "recall_reason": "cell batch drift"},
                            "policy": "preview_only"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 1_000_000).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["status"], "pending_approval");
        body["proposal_id"].as_str().unwrap().to_string()
    }

    async fn next_action_audit(
        audits: &mut tokio::sync::broadcast::Receiver<crate::core::event_bus::Event>,
    ) -> Value {
        loop {
            let event = audits.recv().await.unwrap();
            if event.event_type == "ACTION_AUDIT" {
                return serde_json::from_str(&event.payload).unwrap();
            }
        }
    }

    fn provenance_has_decision(
        store: &oxigraph::store::Store,
        claims: &IsolationClaims,
        decision: &str,
        actor: &str,
    ) -> bool {
        let graph = crate::knowledge_graph::provenance::prov_graph_iri_for_claims(claims).unwrap();
        let actor_claims =
            IsolationClaims::from_verified(claims.tenant_id(), claims.project_id(), actor).unwrap();
        let agent = crate::knowledge_graph::provenance::agent_iri_for_claims(&actor_claims);
        let query = format!(
            "SELECT ?activity WHERE {{ GRAPH <{graph}> {{ ?activity <https://wildagentos.org/ontology/prov#decision> \"{decision}\" . ?activity <http://www.w3.org/ns/prov#wasAssociatedWith> <{agent}> . }} }}"
        );
        #[allow(deprecated)]
        let results = store.query(&query).unwrap();
        match results {
            oxigraph::sparql::QueryResults::Solutions(solutions) => {
                solutions.into_iter().any(|row| row.is_ok())
            }
            _ => false,
        }
    }

    #[tokio::test]
    async fn reject_http_distinguishes_withdraw_and_da_reject() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let tmp = std::env::temp_dir().join(format!("preview_http_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let _env = EnvGuard::set(&[(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long".into(),
        )]);
        let state = test_state(&tmp);
        let proposer_claims =
            IsolationClaims::from_verified("tenant-a", "repair", "agent-1").unwrap();
        seed_repair_graph(&state, &proposer_claims);
        let mut audits = state.core.events.subscribe();
        let app = app(state.clone());

        let anonymous = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/ontology/action-proposals/abc123/reject")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(anonymous.status(), StatusCode::UNAUTHORIZED);

        let proposer = jwt("tenant-a", "agent-1");
        let proposal_id = propose_high_risk(app.clone(), &proposer).await;
        let _ = next_action_audit(&mut audits).await;

        let other = jwt("tenant-a", "agent-2");
        let forbidden = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/v1/ontology/action-proposals/{proposal_id}/reject"
                    ))
                    .header("authorization", format!("Bearer {other}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);
        let still_pending = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/v1/ontology/action-proposals/{proposal_id}"))
                    .header("authorization", format!("Bearer {proposer}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let pending_body: Value = serde_json::from_slice(
            &to_bytes(still_pending.into_body(), 1_000_000)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(pending_body["status"], "pending_approval");

        let other_tenant = jwt("tenant-b", "other-actor");
        let hidden = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/v1/ontology/action-proposals/{proposal_id}/reject"
                    ))
                    .header("authorization", format!("Bearer {other_tenant}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(hidden.status(), StatusCode::NOT_FOUND);

        let withdrawn = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/v1/ontology/action-proposals/{proposal_id}/reject"
                    ))
                    .header("authorization", format!("Bearer {proposer}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(withdrawn.status(), StatusCode::OK);
        let withdrawn_body: Value =
            serde_json::from_slice(&to_bytes(withdrawn.into_body(), 1_000_000).await.unwrap())
                .unwrap();
        assert_eq!(withdrawn_body["status"], "withdrawn");
        assert_eq!(withdrawn_body["close_kind"], "withdrawn");
        assert_eq!(withdrawn_body["closed_by"], "agent-1");
        let withdraw_audit = next_action_audit(&mut audits).await;
        assert_eq!(withdraw_audit["decision"], "withdrawn");
        assert_eq!(withdraw_audit["actor_id"], "agent-1");
        assert!(provenance_has_decision(
            &state.kg_store,
            &proposer_claims,
            "withdrawn",
            "agent-1"
        ));

        let reject_id = propose_high_risk(app.clone(), &proposer).await;
        let _ = next_action_audit(&mut audits).await;
        let reviewer = jwt_with_roles("tenant-a", "reviewer-1", vec!["DA".into()]);
        let rejected = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/v1/ontology/action-proposals/{reject_id}/reject"
                    ))
                    .header("authorization", format!("Bearer {reviewer}"))
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"reason":"not ready"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::OK);
        let rejected_body: Value =
            serde_json::from_slice(&to_bytes(rejected.into_body(), 1_000_000).await.unwrap())
                .unwrap();
        assert_eq!(rejected_body["status"], "rejected");
        assert_eq!(rejected_body["close_kind"], "rejected");
        assert_eq!(rejected_body["closed_by"], "reviewer-1");
        assert_eq!(rejected_body["close_reason"], "not ready");
        let reject_audit = next_action_audit(&mut audits).await;
        assert_eq!(reject_audit["decision"], "rejected");
        assert_eq!(reject_audit["actor_id"], "reviewer-1");
        let reviewer_claims =
            IsolationClaims::from_verified("tenant-a", "repair", "reviewer-1").unwrap();
        assert!(provenance_has_decision(
            &state.kg_store,
            &reviewer_claims,
            "rejected",
            "reviewer-1"
        ));

        let approved_id = propose_high_risk(app.clone(), &proposer).await;
        let _ = next_action_audit(&mut audits).await;
        let approved = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/v1/ontology/action-proposals/{approved_id}/approve"
                    ))
                    .header("authorization", format!("Bearer {reviewer}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(approved.status(), StatusCode::OK);
        let approved_body: Value =
            serde_json::from_slice(&to_bytes(approved.into_body(), 1_000_000).await.unwrap())
                .unwrap();
        assert_eq!(approved_body["status"], "approved");
        assert_eq!(approved_body["decided_by"], "reviewer-1");
        let _ = next_action_audit(&mut audits).await;
        let withdrawn_approved = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/v1/ontology/action-proposals/{approved_id}/reject"
                    ))
                    .header("authorization", format!("Bearer {proposer}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(withdrawn_approved.status(), StatusCode::OK);
        let withdrawn_approved_body: Value = serde_json::from_slice(
            &to_bytes(withdrawn_approved.into_body(), 1_000_000)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(withdrawn_approved_body["status"], "withdrawn");
        assert_eq!(withdrawn_approved_body["decided_by"], "reviewer-1");
        assert_eq!(withdrawn_approved_body["closed_by"], "agent-1");
        let apply = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/v1/ontology/action-proposals/{approved_id}/apply"
                    ))
                    .header("authorization", format!("Bearer {proposer}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(apply.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn reject_reason_is_readable_in_scope_and_secrets_return_400() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let tmp = std::env::temp_dir().join(format!("preview_http_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let _env = EnvGuard::set(&[(
            "AGENTOS_JWT_SECRET",
            "test-hs256-secret-at-least-32-bytes-long".into(),
        )]);
        let state = test_state(&tmp);
        let proposer_claims =
            IsolationClaims::from_verified("tenant-a", "repair", "agent-1").unwrap();
        seed_repair_graph(&state, &proposer_claims);
        let app = app(state);
        let proposer = jwt("tenant-a", "agent-1");
        let proposal_id = propose_high_risk(app.clone(), &proposer).await;

        let secret = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/v1/ontology/action-proposals/{proposal_id}/reject"
                    ))
                    .header("authorization", format!("Bearer {proposer}"))
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"reason":"password=hunter2"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(secret.status(), StatusCode::BAD_REQUEST);
        let still_open = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/v1/ontology/action-proposals/{proposal_id}"))
                    .header("authorization", format!("Bearer {proposer}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let open_body: Value =
            serde_json::from_slice(&to_bytes(still_open.into_body(), 1_000_000).await.unwrap())
                .unwrap();
        assert_eq!(open_body["status"], "pending_approval");
        assert!(open_body.get("close_reason").is_none());

        let closed = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/v1/ontology/action-proposals/{proposal_id}/reject"
                    ))
                    .header("authorization", format!("Bearer {proposer}"))
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"reason":"  scope changed  "}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(closed.status(), StatusCode::OK);
        let closed_body: Value =
            serde_json::from_slice(&to_bytes(closed.into_body(), 1_000_000).await.unwrap())
                .unwrap();
        assert_eq!(closed_body["close_reason"], "  scope changed  ");
        assert!(closed_body.get("decided_by").is_none() || closed_body["decided_by"].is_null());

        let peer = jwt("tenant-a", "agent-2");
        let readable = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/v1/ontology/action-proposals/{proposal_id}"))
                    .header("authorization", format!("Bearer {peer}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(readable.status(), StatusCode::OK);
        let readable_body: Value =
            serde_json::from_slice(&to_bytes(readable.into_body(), 1_000_000).await.unwrap())
                .unwrap();
        assert_eq!(readable_body["close_reason"], "  scope changed  ");

        let other_tenant = jwt("tenant-b", "other-actor");
        let hidden = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/v1/ontology/action-proposals/{proposal_id}"))
                    .header("authorization", format!("Bearer {other_tenant}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(hidden.status(), StatusCode::NOT_FOUND);
    }
}
