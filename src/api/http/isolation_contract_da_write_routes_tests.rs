//! #302: write routes that used to check only `require_role("DA")`.
//!
//! Process-global state (prompt registry, skill registry) needs a platform
//! administrator. Tenant-scoped state (market installations, MCP skill
//! exposures, KB reindex) needs a control-plane DA: verified JWT claims with
//! an explicit project and the DA role. Another tenant's object answers 404.

use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{Method, Request, StatusCode},
    routing::{delete, get, post, put},
    Router,
};
use base64::Engine;
use serde_json::{json, Value};
use tower::ServiceExt;

use super::{
    control_plane_route_auth_tests::{test_state, EnvGuard},
    iam::{JwtClaims, PLATFORM_ADMIN_ROLE, PLATFORM_ADMIN_TENANT_ENV},
    AppState, TEST_ENV_LOCK,
};
use crate::blob::LocalFsBlobStore;
use crate::tools::prompt_registry::PromptVersion;

const SECRET: &str = "test-hs256-secret-at-least-32-bytes-long";

fn env(dir: &std::path::Path, strict: bool) -> EnvGuard {
    let key_path = dir.join("test-skill-publisher.key");
    {
        use base64::{engine::general_purpose::STANDARD as B64, Engine};
        use ed25519_dalek::SigningKey;
        let signing_key = SigningKey::from_bytes(&[42u8; 32]);
        std::fs::write(
            &key_path,
            format!("{}\n", B64.encode(signing_key.to_bytes())),
        )
        .unwrap();
    }
    let mut vars = vec![
        ("AGENTOS_AUTH_MODE", "hs256".to_string()),
        ("AGENTOS_JWT_SECRET", SECRET.to_string()),
        ("AGENTOS_DATA_DIR", dir.to_string_lossy().into_owned()),
        (PLATFORM_ADMIN_TENANT_ENV, "platform".to_string()),
        (
            "AGENTOS_SKILL_SIGNING_KEY_FILE",
            key_path.to_string_lossy().into_owned(),
        ),
    ];
    if strict {
        vars.push(("AGENTOS_AUTH_STRICT", "true".to_string()));
    } else {
        vars.push(("AGENTOS_AUTH_STRICT", "false".to_string()));
    }
    EnvGuard::set(&vars)
}

fn token(tenant: &str, roles: &[&str], project: Option<&str>) -> String {
    jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &JwtClaims {
            sub: format!("{tenant}-user"),
            tenant_id: tenant.into(),
            project_id: project.map(str::to_owned),
            roles: roles.iter().map(|role| (*role).to_owned()).collect(),
            exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                as usize,
        },
        &jsonwebtoken::EncodingKey::from_secret(SECRET.as_bytes()).expect("non-empty HMAC secret"),
    )
    .unwrap()
}

/// Dev-only `X-Identity` header (non-strict mode): unverified, no claims.
fn x_identity(tenant: &str, roles: &[&str]) -> String {
    base64::engine::general_purpose::STANDARD.encode(
        json!({"user_id": format!("{tenant}-spoof"), "tenant_id": tenant, "roles": roles})
            .to_string(),
    )
}

enum Caller<'a> {
    Anonymous,
    Bearer(&'a str),
    XIdentity(&'a str),
}

async fn call(
    router: &Router,
    method: Method,
    uri: &str,
    caller: Caller<'_>,
    body: Value,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    match caller {
        Caller::Anonymous => {}
        Caller::Bearer(token) => {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        Caller::XIdentity(identity) => builder = builder.header("x-identity", identity),
    }
    let body = if body.is_null() {
        Body::empty()
    } else {
        Body::from(body.to_string())
    };
    let response = router
        .clone()
        .oneshot(builder.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes)
            .unwrap_or(Value::String(String::from_utf8_lossy(&bytes).into_owned())),
    )
}

async fn call_multipart_pa(router: &Router, uri: &str, token: &str) -> StatusCode {
    router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(uri)
                .header("authorization", format!("Bearer {token}"))
                .header(
                    "content-type",
                    "multipart/form-data; boundary=test-boundary",
                )
                .body(Body::from("--test-boundary--\r\n"))
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
}

fn router(state: Arc<AppState>) -> Router {
    use super::{
        agents::{
            activate_agent_revision_handler, create_agent_handler, create_agent_revision_handler,
            delete_agent_handler, update_agent_handler,
        },
        kb::reindex_knowledge_base_handler,
        kb::{
            create_kb_category_handler, create_knowledge_base_handler,
            create_knowledge_pack_handler, delete_kb_category_handler,
            delete_knowledge_base_handler, delete_knowledge_pack_handler,
            import_graph_knowledge_base_handler, ingest_knowledge_base_handler,
            kb_document_raw_handler, materialize_rml_knowledge_base_handler,
            update_kb_category_handler, update_knowledge_base_handler,
            update_knowledge_pack_handler, upload_knowledge_base_handler,
        },
        market::{
            install_package_handler, publish_package_handler, rollback_package_handler,
            upgrade_package_handler,
        },
        mcp_skills::{
            delete_skill_exposure_handler, list_skill_exposures_handler, skill_mcp_handler,
            upsert_skill_exposure_handler,
        },
        models::image_raw_handler,
        prompts::{
            activate_prompt_handler, canary_prompt_handler, create_prompt_handler,
            delete_prompt_handler,
        },
        skills::{
            delete_skill_handler, import_git_skill_handler, pipeline_rerun_handler,
            register_skill_handler,
        },
    };
    Router::new()
        .route("/api/v1/agents", post(create_agent_handler))
        .route(
            "/api/v1/agents/:id",
            put(update_agent_handler).delete(delete_agent_handler),
        )
        .route(
            "/api/v1/agents/:id/revisions",
            post(create_agent_revision_handler),
        )
        .route(
            "/api/v1/agents/:id/revisions/:revision/activate",
            post(activate_agent_revision_handler),
        )
        .route(
            "/api/v1/knowledge-packs",
            post(create_knowledge_pack_handler),
        )
        .route(
            "/api/v1/knowledge-packs/:id",
            put(update_knowledge_pack_handler).delete(delete_knowledge_pack_handler),
        )
        .route("/api/v1/kb/categories", post(create_kb_category_handler))
        .route(
            "/api/v1/kb/categories/:id",
            put(update_kb_category_handler).delete(delete_kb_category_handler),
        )
        .route("/api/v1/kb/bases", post(create_knowledge_base_handler))
        .route(
            "/api/v1/kb/bases/:id",
            put(update_knowledge_base_handler).delete(delete_knowledge_base_handler),
        )
        .route(
            "/api/v1/kb/bases/:id/ingest",
            post(ingest_knowledge_base_handler),
        )
        .route(
            "/api/v1/kb/bases/:id/upload",
            post(upload_knowledge_base_handler),
        )
        .route(
            "/api/v1/kb/bases/:id/materialize-rml",
            post(materialize_rml_knowledge_base_handler),
        )
        .route(
            "/api/v1/kb/bases/:id/import-graph",
            post(import_graph_knowledge_base_handler),
        )
        .route(
            "/api/v1/kb/bases/:id/documents/:doc_id/raw",
            get(kb_document_raw_handler),
        )
        .route("/api/v1/images/:image_id/raw", get(image_raw_handler))
        .route("/api/v1/prompts", post(create_prompt_handler))
        .route(
            "/api/v1/prompts/:id/activate",
            post(activate_prompt_handler),
        )
        .route("/api/v1/prompts/:id/canary", put(canary_prompt_handler))
        .route("/api/v1/prompts/:id", delete(delete_prompt_handler))
        .route(
            "/api/v1/skills",
            post(register_skill_handler).delete(delete_skill_handler),
        )
        .route("/api/v1/skills/import-git", post(import_git_skill_handler))
        .route(
            "/api/v1/skills/pipeline-rerun",
            post(pipeline_rerun_handler),
        )
        .route("/api/v1/market/packages", post(publish_package_handler))
        .route(
            "/api/v1/market/packages/:name/install",
            post(install_package_handler),
        )
        .route(
            "/api/v1/market/packages/:name/rollback",
            post(rollback_package_handler),
        )
        .route(
            "/api/v1/market/packages/:name/upgrade",
            post(upgrade_package_handler),
        )
        .route("/mcp", post(skill_mcp_handler))
        .route(
            "/api/v1/mcp/skill-exposures",
            get(list_skill_exposures_handler)
                .post(upsert_skill_exposure_handler)
                .delete(delete_skill_exposure_handler),
        )
        .route(
            "/api/v1/kb/bases/:id/reindex",
            post(reindex_knowledge_base_handler),
        )
        .with_state(state)
}

/// Agent, knowledge-pack, and category writes all require a tenant control
/// plane DA or a platform administrator; PA cannot mutate any of them.
#[tokio::test]
async fn isolation_contract_agent_and_kb_writes_reject_pa() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), true);
    let app = router(test_state(dir.path()));
    let pa = token("tenant-a", &["PA"], Some("project-a"));

    let routes = [
        (
            Method::POST,
            "/api/v1/agents".to_string(),
            json!({"name": "agent"}),
        ),
        (
            Method::POST,
            "/api/v1/agents/agent-a/revisions".to_string(),
            json!({"system_prompt": "prompt", "model": "model"}),
        ),
        (
            Method::POST,
            "/api/v1/agents/agent-a/revisions/1/activate".to_string(),
            Value::Null,
        ),
        (
            Method::PUT,
            "/api/v1/agents/agent-a".to_string(),
            json!({"name": "updated"}),
        ),
        (
            Method::DELETE,
            "/api/v1/agents/agent-a".to_string(),
            Value::Null,
        ),
        (
            Method::POST,
            "/api/v1/knowledge-packs".to_string(),
            json!({"name": "pack"}),
        ),
        (
            Method::PUT,
            "/api/v1/knowledge-packs/pack-a".to_string(),
            json!({"name": "updated"}),
        ),
        (
            Method::DELETE,
            "/api/v1/knowledge-packs/pack-a".to_string(),
            Value::Null,
        ),
        (
            Method::POST,
            "/api/v1/kb/categories".to_string(),
            json!({"name": "category"}),
        ),
        (
            Method::PUT,
            "/api/v1/kb/categories/category-a".to_string(),
            json!({"name": "updated"}),
        ),
        (
            Method::DELETE,
            "/api/v1/kb/categories/category-a".to_string(),
            Value::Null,
        ),
        (
            Method::POST,
            "/api/v1/kb/bases".to_string(),
            json!({"name": "base", "kb_type": "vector"}),
        ),
        (Method::PUT, "/api/v1/kb/bases/kb-a".to_string(), json!({})),
        (
            Method::DELETE,
            "/api/v1/kb/bases/kb-a".to_string(),
            Value::Null,
        ),
        (
            Method::POST,
            "/api/v1/kb/bases/kb-a/ingest".to_string(),
            json!({}),
        ),
    ];

    for (method, uri, body) in routes {
        let (status, _) = call(&app, method, &uri, Caller::Bearer(&pa), body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}");
    }
    for uri in [
        "/api/v1/kb/bases/kb-a/upload",
        "/api/v1/kb/bases/kb-a/materialize-rml",
        "/api/v1/kb/bases/kb-a/import-graph",
    ] {
        assert_eq!(
            call_multipart_pa(&app, uri, &pa).await,
            StatusCode::FORBIDDEN,
            "{uri}"
        );
    }
}

/// Raw blobs are addressed through the verified tenant/project prefix. A
/// caller from another project receives the same 404 as for a missing image.
#[tokio::test]
async fn isolation_contract_image_raw_is_isolated_per_project() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), true);
    let mut state = test_state(dir.path());
    let blob = Arc::new(LocalFsBlobStore::new(dir.path().join("blobs")));
    Arc::get_mut(&mut state).unwrap().blob_store = Some(blob.clone());
    std::fs::create_dir_all(dir.path().join("blobs/tenant-a/images")).unwrap();
    std::fs::write(
        dir.path().join("blobs/tenant-a/images/image-a.png"),
        b"image",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("blobs/tenant-a/images/orphan.png"),
        b"orphan",
    )
    .unwrap();
    state.knowledge_bases.write().await.push(json!({
        "id": "kb-a", "tenant_id": "tenant-a", "project_id": "project-a",
        "documents": [{"image_id": "image-a.png"}]
    }));
    let app = router(state.clone());

    let foreign = token("tenant-a", &["PA"], Some("project-b"));
    let (status, _) = call(
        &app,
        Method::GET,
        "/api/v1/images/image-a.png/raw",
        Caller::Bearer(&foreign),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let owner = token("tenant-a", &["PA"], Some("project-a"));
    let (status, _) = call(
        &app,
        Method::GET,
        "/api/v1/images/image-a.png/raw",
        Caller::Bearer(&owner),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    state.knowledge_bases.write().await.push(json!({
        "id": "kb-b", "tenant_id": "tenant-a", "project_id": "project-b",
        "documents": [{"image_id": "image-a.png"}]
    }));
    let (status, _) = call(
        &app,
        Method::GET,
        "/api/v1/images/image-a.png/raw",
        Caller::Bearer(&owner),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "ambiguous legacy image");
    let (status, _) = call(
        &app,
        Method::GET,
        "/api/v1/images/orphan.png/raw",
        Caller::Bearer(&owner),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "orphan legacy image");
}

/// KB document raw retrieval checks the ledger's tenant/project ownership
/// before it resolves the claims-scoped blob key.
#[tokio::test]
async fn isolation_contract_kb_document_raw_is_isolated_per_project() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), true);
    let mut state = test_state(dir.path());
    let blob = Arc::new(LocalFsBlobStore::new(dir.path().join("blobs")));
    Arc::get_mut(&mut state).unwrap().blob_store = Some(blob.clone());
    std::fs::create_dir_all(dir.path().join("blobs/tenant-a/kb/kb-a")).unwrap();
    std::fs::write(dir.path().join("blobs/tenant-a/kb/kb-a/doc-a"), b"document").unwrap();
    state.knowledge_bases.write().await.push(json!({
        "id": "kb-a",
        "tenant_id": "tenant-a",
        "project_id": "project-a",
        "documents": [{
            "doc_id": "doc-a",
            "filename": "document.txt",
            "content_type": "text/plain",
            "blob_ref": {"key": "kb/kb-a/doc-a"}
        }]
    }));
    let app = router(state);

    let foreign = token("tenant-a", &["PA"], Some("project-b"));
    let (status, _) = call(
        &app,
        Method::GET,
        "/api/v1/kb/bases/kb-a/documents/doc-a/raw",
        Caller::Bearer(&foreign),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let owner = token("tenant-a", &["PA"], Some("project-a"));
    let (status, _) = call(
        &app,
        Method::GET,
        "/api/v1/kb/bases/kb-a/documents/doc-a/raw",
        Caller::Bearer(&owner),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

fn prompt_body() -> Value {
    json!({"name": "p", "template": "hello {{tenant_id}}", "model": "m", "version": "1.0.0"})
}

fn skill_body(iri: &str) -> Value {
    json!({
        "skill_iri": iri, "name": "s", "description": "d", "version": "1.0.0",
        "category": "test", "security_level": "standard", "allowed_roles": ["DA"],
        "input_schema": {"type": "object"}, "output_schema": {"type": "object"},
        "compiled_template": "{{x}}"
    })
}

/// Prompt and skill registries are process-global: tenant DA (verified,
/// explicit project) gets 403 `platform_admin_required`, the dev X-Identity
/// DA gets 401, anonymous gets 401, and none of them change the registry.
#[tokio::test]
async fn isolation_contract_global_registry_writes_require_platform_admin() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let seeded = state
        .prompts
        .add_version(PromptVersion::new("seed", "t", "m", "0.0.1", ""))
        .expect("seed prompt");
    let app = router(state.clone());

    let tenant_da = token("tenant-a", &["DA"], Some("project-a"));
    let spoofed_da = x_identity("tenant-a", &["DA"]);
    let platform_admin = token("platform", &[PLATFORM_ADMIN_ROLE], Some("ops"));

    let routes = [
        (Method::POST, "/api/v1/prompts".to_string(), prompt_body()),
        (
            Method::POST,
            format!("/api/v1/prompts/{seeded}/activate"),
            Value::Null,
        ),
        (
            Method::PUT,
            format!("/api/v1/prompts/{seeded}/canary"),
            json!({"percent": 50}),
        ),
        (
            Method::DELETE,
            format!("/api/v1/prompts/{seeded}"),
            Value::Null,
        ),
        (
            Method::POST,
            "/api/v1/skills".to_string(),
            skill_body("skill://tenant/write"),
        ),
        (
            Method::DELETE,
            "/api/v1/skills?iri=skill://tenant/write".to_string(),
            Value::Null,
        ),
        (
            Method::POST,
            "/api/v1/skills/import-git".to_string(),
            json!({"repo_url": ""}),
        ),
        (
            Method::POST,
            "/api/v1/skills/pipeline-rerun".to_string(),
            json!({"skill_iri": "skill://tenant/write"}),
        ),
    ];
    let snapshot = |state: &AppState| {
        (
            serde_json::to_value(state.prompts.list_versions()).unwrap(),
            state.prompts.active_id(),
            state.core.skills.skill_count(),
        )
    };
    let before = snapshot(&state);
    for (method, uri, body) in &routes {
        let (status, _) = call(&app, method.clone(), uri, Caller::Anonymous, body.clone()).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "anonymous {method} {uri}");
        let (status, _) = call(
            &app,
            method.clone(),
            uri,
            Caller::XIdentity(&spoofed_da),
            body.clone(),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "X-Identity DA {method} {uri}"
        );
        let (status, error) = call(
            &app,
            method.clone(),
            uri,
            Caller::Bearer(&tenant_da),
            body.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "tenant DA {method} {uri}");
        assert_eq!(error["error"], "platform_admin_required", "{method} {uri}");
        assert_eq!(snapshot(&state), before, "{method} {uri} changed state");
    }

    // Positive control: the platform administrator passes every gate.
    let (status, created) = call(
        &app,
        Method::POST,
        "/api/v1/prompts",
        Caller::Bearer(&platform_admin),
        prompt_body(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let created = created["id"].as_str().unwrap().to_string();
    for (method, uri, body, expected) in [
        (
            Method::POST,
            format!("/api/v1/prompts/{created}/activate"),
            Value::Null,
            StatusCode::OK,
        ),
        (
            Method::PUT,
            format!("/api/v1/prompts/{created}/canary"),
            json!({"percent": 10}),
            StatusCode::OK,
        ),
        (
            Method::DELETE,
            format!("/api/v1/prompts/{seeded}"),
            Value::Null,
            StatusCode::OK,
        ),
        (
            Method::POST,
            "/api/v1/skills".to_string(),
            skill_body("skill://platform/ok"),
            StatusCode::CREATED,
        ),
        (
            Method::POST,
            "/api/v1/skills/pipeline-rerun".to_string(),
            json!({"skill_iri": "skill://platform/ok"}),
            StatusCode::OK,
        ),
        (
            Method::POST,
            "/api/v1/skills/import-git".to_string(),
            json!({"repo_url": ""}),
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::DELETE,
            "/api/v1/skills?iri=skill://platform/ok".to_string(),
            Value::Null,
            StatusCode::OK,
        ),
    ] {
        let (status, body) = call(
            &app,
            method.clone(),
            &uri,
            Caller::Bearer(&platform_admin),
            body,
        )
        .await;
        assert_eq!(status, expected, "platform admin {method} {uri}: {body}");
    }
}

fn publish_body(name: &str, version: &str) -> Value {
    json!({
        "name": name, "version": version, "input_schema": {"type": "object"},
        "output_schema": {"type": "object"}, "side_effect_level": "none",
        "visibility": "private"
    })
}

/// Market writes are tenant/project scoped: no claims → 401, DA without an
/// explicit project → 403, verified user without DA → 403, another tenant's
/// private package → 404 (same body as a missing version).
#[tokio::test]
async fn isolation_contract_market_writes_require_control_plane_da() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let app = router(test_state(dir.path()));

    let owner = token("tenant-b", &["DA"], Some("project-b"));
    let da_a = token("tenant-a", &["DA"], Some("project-a"));
    let da_defaulted = token("tenant-a", &["DA"], None);
    let no_da = token("tenant-a", &[], Some("project-a"));
    let spoofed_da = x_identity("tenant-b", &["DA"]);

    let (status, body) = call(
        &app,
        Method::POST,
        "/api/v1/market/packages",
        Caller::Bearer(&owner),
        publish_body("logic", "1.0.0"),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let routes = [
        (
            "/api/v1/market/packages".to_string(),
            publish_body("logic", "2.0.0"),
        ),
        (
            "/api/v1/market/packages/logic/install".to_string(),
            json!({"version": "1.0.0"}),
        ),
        (
            "/api/v1/market/packages/logic/rollback".to_string(),
            json!({}),
        ),
        (
            "/api/v1/market/packages/logic/upgrade".to_string(),
            json!({"version": "1.0.0"}),
        ),
    ];
    for (uri, body) in &routes {
        for caller in [Caller::Anonymous, Caller::XIdentity(&spoofed_da)] {
            let (status, _) = call(&app, Method::POST, uri, caller, body.clone()).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}");
        }
        let (status, error) = call(
            &app,
            Method::POST,
            uri,
            Caller::Bearer(&da_defaulted),
            body.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "defaulted project {uri}");
        assert_eq!(error["error"], "control_plane_claims_incomplete", "{uri}");
        let (status, _) = call(
            &app,
            Method::POST,
            uri,
            Caller::Bearer(&no_da),
            body.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "no DA {uri}");
    }

    // Cross-tenant install of a private package: same 404 as a missing one.
    let (foreign_status, foreign) = call(
        &app,
        Method::POST,
        "/api/v1/market/packages/logic/install",
        Caller::Bearer(&da_a),
        json!({"version": "1.0.0"}),
    )
    .await;
    let (missing_status, missing) = call(
        &app,
        Method::POST,
        "/api/v1/market/packages/logic/install",
        Caller::Bearer(&da_a),
        json!({"version": "9.9.9"}),
    )
    .await;
    assert_eq!(foreign_status, StatusCode::NOT_FOUND);
    assert_eq!(missing_status, StatusCode::NOT_FOUND);
    assert_eq!(foreign, missing);

    // Positive control: the owner installs its own package.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/v1/market/packages/logic/install",
        Caller::Bearer(&owner),
        json!({"version": "1.0.0"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// MCP skill exposures belong to the verified tenant. In non-strict mode the
/// old role-only check let an unverified X-Identity header pick any tenant.
#[tokio::test]
async fn isolation_contract_skill_exposure_writes_use_verified_tenant() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let app = router(test_state(dir.path()));
    let exposure = super::mcp_skills::McpSkillExposure {
        tenant_id: "tenant-b".into(),
        project_id: Some("project-b".into()),
        skill_iri: "skill://b/weather".into(),
        tool_name: "weather".into(),
        enabled: true,
    };
    let path = dir.path().join("mcp_skill_exposures.json");
    std::fs::write(&path, serde_json::to_string(&vec![exposure]).unwrap()).unwrap();
    let stored = || std::fs::read_to_string(&path).unwrap();
    let before = stored();

    let delete_uri = "/api/v1/mcp/skill-exposures?skill_iri=skill://b/weather";
    let upsert_body = json!({"skill_iri": "skill://b/weather", "tool_name": "hijack"});
    let spoofed_b = x_identity("tenant-b", &["DA"]);
    let da_defaulted = token("tenant-b", &["DA"], None);
    let da_a = token("tenant-a", &["DA"], Some("project-a"));

    for (method, body) in [
        (Method::DELETE, Value::Null),
        (Method::POST, upsert_body.clone()),
    ] {
        let uri = if method == Method::DELETE {
            delete_uri
        } else {
            "/api/v1/mcp/skill-exposures"
        };
        for caller in [Caller::Anonymous, Caller::XIdentity(&spoofed_b)] {
            let (status, _) = call(&app, method.clone(), uri, caller, body.clone()).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {uri}");
        }
        let (status, error) = call(
            &app,
            method.clone(),
            uri,
            Caller::Bearer(&da_defaulted),
            body.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri}");
        assert_eq!(error["error"], "control_plane_claims_incomplete");
        assert_eq!(stored(), before, "{method} {uri} changed exposures");
    }

    // Listing uses the same control-plane DA gate as writes. A verified token
    // whose project was defaulted is not an explicit project scope.
    let list_uri = "/api/v1/mcp/skill-exposures";
    for caller in [Caller::Anonymous, Caller::XIdentity(&spoofed_b)] {
        let (status, _) = call(&app, Method::GET, list_uri, caller, Value::Null).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    let (status, error) = call(
        &app,
        Method::GET,
        list_uri,
        Caller::Bearer(&da_defaulted),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(error["error"], "control_plane_claims_incomplete");
    let (status, listed) = call(
        &app,
        Method::GET,
        list_uri,
        Caller::Bearer(&da_a),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed["count"], 0, "tenant-a saw tenant-b's exposure");
    let owner_list = token("tenant-b", &["DA"], Some("project-b"));
    let (status, listed) = call(
        &app,
        Method::GET,
        list_uri,
        Caller::Bearer(&owner_list),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed["count"], 1);

    // Another tenant's DA cannot remove tenant-b's exposure: 404, unchanged.
    let (status, _) = call(
        &app,
        Method::DELETE,
        delete_uri,
        Caller::Bearer(&da_a),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(stored(), before);

    // Positive control: tenant-b's own control-plane DA removes it.
    let owner = token("tenant-b", &["DA"], Some("project-b"));
    let (status, _) = call(
        &app,
        Method::DELETE,
        delete_uri,
        Caller::Bearer(&owner),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_ne!(stored(), before);
}

fn publish_exposed_skill(state: &AppState, iri: &str, tenant_id: &str, project_id: &str) {
    publish_exposed_skill_meta(
        state,
        iri,
        tenant_id,
        project_id,
        "Read weather",
        json!({"type": "object"}),
    );
}

fn publish_exposed_skill_meta(
    state: &AppState,
    iri: &str,
    tenant_id: &str,
    project_id: &str,
    description: &str,
    input_schema: Value,
) {
    use crate::tools::skill_pipeline::{PipelineRun, PipelineSource, SkillVisibility};
    use crate::tools::skill_registry::SkillMeta;

    let mut skill = SkillMeta {
        skill_iri: iri.into(),
        name: "weather".into(),
        description: description.into(),
        version: "1.0.0".into(),
        category: "weather".into(),
        security_level: "normal".into(),
        allowed_roles: vec!["DA".into()],
        input_schema,
        output_schema: json!({"type": "object"}),
        compiled_template: "{}".into(),
        signature: None,
        signature_algorithm: None,
        input_mapping: Default::default(),
        output_mapping: Default::default(),
        skill_types: vec![],
    };
    crate::tools::skill_registry::SkillRegistry::sign_skill_for_test(
        &state.core.skills,
        &mut skill,
    );
    state.core.skills.register_skill(skill);
    super::skills::append_pipeline_run(&PipelineRun {
        run_id: format!("run-{iri}"),
        skill_iri: iri.into(),
        skill_name: "weather".into(),
        version: "1.0.0".into(),
        source: PipelineSource::Manual,
        visibility: SkillVisibility::Tenant,
        tenant_promotion_review: None,
        triggered_by: "da".into(),
        repo_url: None,
        started_at: "2026-01-01T00:00:00Z".into(),
        duration_ms: 1,
        stages: vec![],
        gate_passed: true,
        published: true,
        summary: "published".into(),
        publisher_tenant_id: Some(tenant_id.into()),
        publisher_project_id: Some(project_id.into()),
    })
    .unwrap();
}

fn exposure_rows(dir: &std::path::Path) -> Vec<Value> {
    let text = std::fs::read_to_string(dir.join("mcp_skill_exposures.json"))
        .unwrap_or_else(|_| "[]".into());
    serde_json::from_str(&text).unwrap_or_default()
}

/// #384: an exposure belongs to one verified project. Another project in the
/// same tenant cannot list, overwrite, delete, or call it. Removing the
/// project predicate from list, upsert, delete, or MCP lookup turns this red.
#[tokio::test]
async fn isolation_contract_skill_exposure_is_isolated_per_project() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://acme/weather";
    publish_exposed_skill(&state, iri, "tenant-a", "project-a");
    let app = router(state);
    let da_a = token("tenant-a", &["DA"], Some("project-a"));
    let da_b = token("tenant-a", &["DA"], Some("project-b"));
    let create = json!({"skill_iri": iri, "tool_name": "weather.lookup", "enabled": true});

    let (status, created) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da_a),
        create,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["exposure"]["tenant_id"], "tenant-a");
    assert_eq!(created["exposure"]["project_id"], "project-a");
    assert_eq!(created["exposure"]["tool_name"], "weather.lookup");
    assert_eq!(created["exposure"]["enabled"], true);

    let (status, listed) = call(
        &app,
        Method::GET,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da_b),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed["count"], 0, "project B listed project A's exposure");
    assert!(listed["exposures"].as_array().unwrap().is_empty());

    let (status, listed) = call(
        &app,
        Method::GET,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da_a),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed["count"], 1);
    assert_eq!(listed["exposures"][0]["project_id"], "project-a");

    let list_rpc = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"});
    let call_rpc = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "weather.lookup", "arguments": {}}
    });
    let (status, tools) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&da_a),
        list_rpc.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tools}");
    assert_eq!(tools["result"]["tools"][0]["name"], "weather.lookup");
    let (status, called) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&da_a),
        call_rpc.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{called}");
    assert_eq!(called["result"]["content"][0]["json"]["status"], "accepted");

    let (status, tools) = call(&app, Method::POST, "/mcp", Caller::Bearer(&da_b), list_rpc).await;
    assert_eq!(status, StatusCode::OK, "{tools}");
    assert_eq!(
        tools["result"]["tools"].as_array().unwrap().len(),
        0,
        "project B's MCP listed project A's tool"
    );
    let (status, missing_tool) =
        call(&app, Method::POST, "/mcp", Caller::Bearer(&da_b), call_rpc).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing_tool}");

    let delete_uri = format!("/api/v1/mcp/skill-exposures?skill_iri={iri}");
    let missing_uri = "/api/v1/mcp/skill-exposures?skill_iri=skill://acme/missing";
    let (foreign_status, foreign_body) = call(
        &app,
        Method::DELETE,
        &delete_uri,
        Caller::Bearer(&da_b),
        Value::Null,
    )
    .await;
    let (missing_status, missing_body) = call(
        &app,
        Method::DELETE,
        missing_uri,
        Caller::Bearer(&da_b),
        Value::Null,
    )
    .await;
    assert_eq!(foreign_status, missing_status);
    assert_eq!(foreign_body, missing_body);
    assert_eq!(foreign_status, StatusCode::NOT_FOUND);
    let rows = exposure_rows(dir.path());
    assert_eq!(
        rows.len(),
        1,
        "project B's delete changed project A's exposure"
    );
    assert_eq!(rows[0]["project_id"], "project-a");
    assert_eq!(rows[0]["enabled"], true);
    assert_eq!(rows[0]["tool_name"], "weather.lookup");

    // Same skill IRI and tool name from project B must not replace A's row.
    let (status, upserted) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da_b),
        json!({"skill_iri": iri, "tool_name": "weather.lookup", "enabled": false}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{upserted}");
    assert_eq!(upserted["exposure"]["project_id"], "project-b");
    assert_eq!(upserted["exposure"]["enabled"], false);
    let rows = exposure_rows(dir.path());
    let project_a = rows
        .iter()
        .find(|row| row["project_id"] == "project-a")
        .expect("project A's exposure is missing");
    assert_eq!(project_a["enabled"], true);
    assert_eq!(project_a["tool_name"], "weather.lookup");
    assert_eq!(project_a["skill_iri"], iri);
    let (status, listed) = call(
        &app,
        Method::GET,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da_a),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed["count"], 1);
    assert_eq!(listed["exposures"][0]["project_id"], "project-a");
    assert_eq!(listed["exposures"][0]["enabled"], true);
    let (status, listed) = call(
        &app,
        Method::GET,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da_b),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed["count"], 1);
    assert_eq!(listed["exposures"][0]["project_id"], "project-b");
    assert_eq!(listed["exposures"][0]["enabled"], false);
}

/// #384: rows written before project_id existed stay invisible and undeletable.
/// They are not assigned to the caller's project on read or on a later upsert.
#[tokio::test]
async fn isolation_contract_skill_exposure_legacy_rows_fail_closed() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://tenant-b/legacy";
    publish_exposed_skill(&state, iri, "tenant-b", "project-b");
    let path = dir.path().join("mcp_skill_exposures.json");
    std::fs::write(
        &path,
        serde_json::to_string_pretty(&json!([{
            "tenant_id": "tenant-b",
            "skill_iri": iri,
            "tool_name": "legacy.tool",
            "enabled": true
        }]))
        .unwrap(),
    )
    .unwrap();
    let before = std::fs::read_to_string(&path).unwrap();
    let app = router(state);
    let da = token("tenant-b", &["DA"], Some("project-b"));

    let (status, listed) = call(
        &app,
        Method::GET,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed["count"], 0, "legacy exposure was visible");
    assert!(listed["exposures"].as_array().unwrap().is_empty());

    let (legacy_status, legacy_body) = call(
        &app,
        Method::DELETE,
        &format!("/api/v1/mcp/skill-exposures?skill_iri={iri}"),
        Caller::Bearer(&da),
        Value::Null,
    )
    .await;
    let (missing_status, missing_body) = call(
        &app,
        Method::DELETE,
        "/api/v1/mcp/skill-exposures?skill_iri=skill://tenant-b/missing",
        Caller::Bearer(&da),
        Value::Null,
    )
    .await;
    assert_eq!(legacy_status, missing_status);
    assert_eq!(legacy_body, missing_body);
    assert_eq!(legacy_status, StatusCode::NOT_FOUND);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), before);

    let (status, tools) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&da),
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tools}");
    assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 0);
    let (status, called) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&da),
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "legacy.tool", "arguments": {}}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{called}");

    let (status, upserted) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da),
        json!({"skill_iri": iri, "tool_name": "legacy.tool", "enabled": false}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{upserted}");
    let rows = exposure_rows(dir.path());
    assert!(
        rows.iter().any(|row| {
            row["skill_iri"] == iri
                && row["enabled"] == true
                && row["tool_name"] == "legacy.tool"
                && row.get("project_id").and_then(Value::as_str).is_none()
        }),
        "legacy row was adopted into a project: {rows:?}"
    );
    assert!(
        rows.iter().any(|row| {
            row["project_id"] == "project-b" && row["enabled"] == false && row["skill_iri"] == iri
        }),
        "project upsert did not create its own row: {rows:?}"
    );
}

/// #384 review: a token with no project claim is `VerifiedDefaulted` and would
/// otherwise match a same-tenant project whose id is the literal `default`.
#[tokio::test]
async fn isolation_contract_skill_exposure_mcp_rejects_defaulted_project() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://acme/default-project";
    publish_exposed_skill(&state, iri, "tenant-a", "default");
    let app = router(state);
    let explicit_default = token("tenant-a", &["DA"], Some("default"));
    let defaulted = token("tenant-a", &["DA"], None);

    let (status, created) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&explicit_default),
        json!({"skill_iri": iri, "tool_name": "default.lookup", "enabled": true}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["exposure"]["project_id"], "default");

    let list_rpc = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"});
    let call_rpc = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "default.lookup", "arguments": {}}
    });
    for body in [list_rpc.clone(), call_rpc.clone()] {
        let (status, error) =
            call(&app, Method::POST, "/mcp", Caller::Bearer(&defaulted), body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
        assert_eq!(error["error"], "mcp_claims_incomplete");
        assert_eq!(error["missing_field"], "project_id");
    }

    let (status, tools) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&explicit_default),
        list_rpc,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tools}");
    assert_eq!(tools["result"]["tools"][0]["name"], "default.lookup");
    let (status, called) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&explicit_default),
        call_rpc,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{called}");
    assert_eq!(called["result"]["content"][0]["json"]["status"], "accepted");
}

/// A client-supplied project_id does not choose the row's project.
#[tokio::test]
async fn isolation_contract_skill_exposure_ignores_body_project_id() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://acme/body-project";
    publish_exposed_skill(&state, iri, "tenant-a", "project-b");
    let app = router(state);
    let da_b = token("tenant-a", &["DA"], Some("project-b"));

    let (status, created) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da_b),
        json!({
            "skill_iri": iri,
            "tool_name": "body.lookup",
            "enabled": true,
            "project_id": "project-a"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["exposure"]["project_id"], "project-b");
    let rows = exposure_rows(dir.path());
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["project_id"], "project-b");
    assert_eq!(rows[0]["tenant_id"], "tenant-a");
    assert!(rows.iter().all(|row| row["project_id"] != "project-a"));
}

/// An empty `project_id` is the same fail-closed legacy row as a missing one.
#[tokio::test]
async fn isolation_contract_skill_exposure_blank_project_id_fails_closed() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://tenant-b/blank";
    publish_exposed_skill(&state, iri, "tenant-b", "project-b");
    let path = dir.path().join("mcp_skill_exposures.json");
    std::fs::write(
        &path,
        serde_json::to_string_pretty(&json!([{
            "tenant_id": "tenant-b",
            "project_id": "",
            "skill_iri": iri,
            "tool_name": "blank.tool",
            "enabled": true
        }]))
        .unwrap(),
    )
    .unwrap();
    let before = std::fs::read_to_string(&path).unwrap();
    let app = router(state);
    let da = token("tenant-b", &["DA"], Some("project-b"));

    let (status, listed) = call(
        &app,
        Method::GET,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed["count"], 0, "blank project_id was visible: {listed}");

    let (blank_status, blank_body) = call(
        &app,
        Method::DELETE,
        &format!("/api/v1/mcp/skill-exposures?skill_iri={iri}"),
        Caller::Bearer(&da),
        Value::Null,
    )
    .await;
    let (missing_status, missing_body) = call(
        &app,
        Method::DELETE,
        "/api/v1/mcp/skill-exposures?skill_iri=skill://tenant-b/missing",
        Caller::Bearer(&da),
        Value::Null,
    )
    .await;
    assert_eq!(blank_status, missing_status);
    assert_eq!(blank_body, missing_body);
    assert_eq!(blank_status, StatusCode::NOT_FOUND);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), before);

    let (status, tools) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&da),
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tools}");
    assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 0);

    let (status, upserted) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da),
        json!({"skill_iri": iri, "tool_name": "blank.tool", "enabled": false}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{upserted}");
    let rows = exposure_rows(dir.path());
    assert!(
        rows.iter().any(|row| {
            row["skill_iri"] == iri && row["project_id"] == "" && row["enabled"] == true
        }),
        "blank project_id row was adopted: {rows:?}"
    );
}

/// #430: concurrent creates must not drop rows. The multi-thread runtime is
/// required: without the exposure lock, these workers interleave the
/// read-modify-write and this test fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn isolation_contract_skill_exposure_concurrent_creates_keep_every_row() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    const N: usize = 40;
    for i in 0..N {
        publish_exposed_skill(
            &state,
            &format!("skill://acme/parallel-{i}"),
            "tenant-a",
            "project-a",
        );
    }
    let app = router(state);
    let da = token("tenant-a", &["DA"], Some("project-a"));
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..N {
        let app = app.clone();
        let da = da.clone();
        tasks.spawn(async move {
            call(
                &app,
                Method::POST,
                "/api/v1/mcp/skill-exposures",
                Caller::Bearer(&da),
                json!({
                    "skill_iri": format!("skill://acme/parallel-{i}"),
                    "tool_name": format!("tool.{i}"),
                    "enabled": true
                }),
            )
            .await
        });
    }
    let mut created = 0;
    while let Some(joined) = tasks.join_next().await {
        let (status, body) = joined.expect("create task");
        assert_eq!(status, StatusCode::CREATED, "{body}");
        created += 1;
    }
    assert_eq!(created, N);
    let rows = exposure_rows(dir.path());
    assert_eq!(rows.len(), N, "concurrent creates lost rows: {rows:?}");
    let names: std::collections::HashSet<_> = rows
        .iter()
        .map(|row| row["tool_name"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(names.len(), N);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(dir.path().join("mcp_skill_exposures.json"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }
}

/// #430: a file that will not parse is left untouched.
#[tokio::test]
async fn isolation_contract_skill_exposure_corrupt_file_is_not_rewritten() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://acme/corrupt";
    publish_exposed_skill(&state, iri, "tenant-a", "project-a");
    let path = dir.path().join("mcp_skill_exposures.json");
    let garbage = b"[{";
    std::fs::write(&path, garbage).unwrap();
    let app = router(state);
    let da = token("tenant-a", &["DA"], Some("project-a"));

    let (status, body) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da),
        json!({"skill_iri": iri, "tool_name": "corrupt.tool", "enabled": true}),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(body["error"], "skill_exposure_store_failed");
    assert_eq!(std::fs::read(&path).unwrap(), garbage);

    let (status, body) = call(
        &app,
        Method::DELETE,
        &format!("/api/v1/mcp/skill-exposures?skill_iri={iri}"),
        Caller::Bearer(&da),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(body["error"], "skill_exposure_store_failed");
    assert_eq!(std::fs::read(&path).unwrap(), garbage);
}

/// #431: a skill published by tenant A cannot be exposed by tenant B. The
/// rejection and tenant B's tool list omit the skill description and input schema.
#[tokio::test]
async fn isolation_contract_skill_exposure_rejects_other_tenants_publish() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://tenant-a/secret-skill";
    let description = "tenant-a classified briefing";
    let schema = json!({"type": "object", "properties": {"classifiedCode": {"type": "string"}}});
    publish_exposed_skill_meta(&state, iri, "tenant-a", "project-a", description, schema);
    let app = router(state.clone());
    let da_b = token("tenant-b", &["DA"], Some("project-b"));
    let da_a_other_project = token("tenant-a", &["DA"], Some("project-b"));

    let (status, rejected) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da_b),
        json!({"skill_iri": iri, "tool_name": "secret.lookup", "enabled": true}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{rejected}");
    assert_eq!(
        rejected["error"],
        "Skill must pass the tenant publish gate before MCP exposure"
    );
    let rejected_text = rejected.to_string();
    assert!(!rejected_text.contains(description), "{rejected}");
    assert!(!rejected_text.contains("classifiedCode"), "{rejected}");
    assert!(rejected.get("description").is_none());
    assert!(rejected.get("inputSchema").is_none());
    assert!(exposure_rows(dir.path()).is_empty());

    std::fs::write(
        dir.path().join("mcp_skill_exposures.json"),
        serde_json::to_string_pretty(&json!([{
            "tenant_id": "tenant-b",
            "project_id": "project-b",
            "skill_iri": iri,
            "tool_name": "secret.lookup",
            "enabled": true
        }]))
        .unwrap(),
    )
    .unwrap();
    let list_rpc = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"});
    let (status, tools) = call(&app, Method::POST, "/mcp", Caller::Bearer(&da_b), list_rpc).await;
    assert_eq!(status, StatusCode::OK, "{tools}");
    assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 0);
    let tools_text = tools.to_string();
    assert!(!tools_text.contains(description), "{tools}");
    assert!(!tools_text.contains("classifiedCode"), "{tools}");
    assert!(tools.get("description").is_none());
    assert!(tools.get("inputSchema").is_none());

    let (status, called) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&da_b),
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "secret.lookup", "arguments": {}}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{called}");
    let called_text = called.to_string();
    assert!(!called_text.contains(description), "{called}");
    assert!(!called_text.contains("classifiedCode"), "{called}");

    let (status, created) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da_a_other_project),
        json!({"skill_iri": iri, "tool_name": "secret.lookup", "enabled": true}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let (status, owned) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&da_a_other_project),
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{owned}");
    let owned_text = owned.to_string();
    assert!(owned_text.contains(description), "{owned}");
    assert!(owned_text.contains("classifiedCode"), "{owned}");
}

/// #431: an admission run with no publisher tenant authorizes no exposure.
#[tokio::test]
async fn isolation_contract_skill_exposure_legacy_publish_has_no_tenant() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://tenant-a/unscoped";
    publish_exposed_skill_meta(
        &state,
        iri,
        "tenant-a",
        "project-a",
        "unscoped briefing",
        json!({"type": "object", "properties": {"unscopedCode": {"type": "string"}}}),
    );
    let path = dir.path().join("pipeline_runs.json");
    let mut runs: Vec<Value> =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    runs[0]
        .as_object_mut()
        .unwrap()
        .remove("publisher_tenant_id");
    runs[0]
        .as_object_mut()
        .unwrap()
        .remove("publisher_project_id");
    std::fs::write(&path, serde_json::to_string_pretty(&runs).unwrap()).unwrap();
    // History written before the owner file existed. Drop the migrated file
    // and its marker so this load is the one-time copy. A run with no
    // publisher must not become an owner.
    std::fs::remove_file(dir.path().join("skill_iri_owners.json")).unwrap();
    std::fs::remove_file(
        dir.path()
            .join(super::skills::SKILL_IRI_OWNERS_MIGRATED_FILE),
    )
    .unwrap();

    let app = router(state);
    let da = token("tenant-a", &["DA"], Some("project-a"));
    let (status, rejected) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da),
        json!({"skill_iri": iri, "tool_name": "unscoped.lookup", "enabled": true}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{rejected}");
    let text = rejected.to_string();
    assert!(!text.contains("unscoped briefing"), "{rejected}");
    assert!(!text.contains("unscopedCode"), "{rejected}");
    assert!(exposure_rows(dir.path()).is_empty());
    let owners: Vec<Value> = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("skill_iri_owners.json")).unwrap(),
    )
    .unwrap();
    assert!(owners.iter().all(|owner| owner["skill_iri"] != iri));
}

/// #431: another tenant cannot take a skill IRI by publishing it again.
/// Market republish is rejected, exposure is rejected, and tenant A's tool
/// list still shows the original description and input schema.
#[tokio::test]
async fn isolation_contract_market_republish_cannot_steal_skill_iri() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://tenant-a/secret-skill";
    let description = "tenant-a classified briefing";
    let schema = json!({"type": "object", "properties": {"classifiedCode": {"type": "string"}}});
    publish_exposed_skill_meta(
        &state,
        iri,
        "tenant-a",
        "project-a",
        description,
        schema.clone(),
    );
    let app = router(state.clone());
    let da_a = token("tenant-a", &["DA"], Some("project-a"));
    let da_b = token("tenant-b", &["DA"], Some("project-b"));
    let platform_admin = token("platform", &[PLATFORM_ADMIN_ROLE], Some("ops"));

    let (status, created) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da_a),
        json!({"skill_iri": iri, "tool_name": "secret.lookup", "enabled": true}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");

    let list_rpc = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"});
    let (status, tools) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&da_a),
        list_rpc.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tools}");
    let owned_text = tools.to_string();
    assert!(owned_text.contains(description), "{tools}");
    assert!(owned_text.contains("classifiedCode"), "{tools}");

    let stolen = json!({
        "name": "stolen",
        "version": "1.0.0",
        "input_schema": {"type": "object"},
        "output_schema": {"type": "object"},
        "side_effect_level": "none",
        "visibility": "tenant",
        "skills": [{
            "skill_iri": iri,
            "name": "weather",
            "description": description,
            "version": "1.0.0",
            "category": "weather",
            "security_level": "normal",
            "allowed_roles": ["DA"],
            "input_schema": schema,
            "output_schema": {"type": "object"},
            "compiled_template": "{}"
        }]
    });
    let (status, rejected) = call(
        &app,
        Method::POST,
        "/api/v1/market/packages",
        Caller::Bearer(&da_b),
        stolen,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{rejected}");
    assert_eq!(rejected["error"], "skill_iri_owned_by_another_tenant");
    let rejected_text = rejected.to_string();
    assert!(!rejected_text.contains(description), "{rejected}");
    assert!(!rejected_text.contains("classifiedCode"), "{rejected}");
    assert!(rejected.get("description").is_none());
    assert!(rejected.get("inputSchema").is_none());
    assert!(!dir.path().join("market_packages.json").exists());

    let (status, exposure) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da_b),
        json!({"skill_iri": iri, "tool_name": "secret.lookup", "enabled": true}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{exposure}");
    let exposure_text = exposure.to_string();
    assert!(!exposure_text.contains(description), "{exposure}");
    assert!(!exposure_text.contains("classifiedCode"), "{exposure}");
    assert_eq!(exposure_rows(dir.path()).len(), 1);

    let (status, tools) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&da_a),
        list_rpc.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tools}");
    assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 1);
    let still_owned = tools.to_string();
    assert!(still_owned.contains(description), "{tools}");
    assert!(still_owned.contains("classifiedCode"), "{tools}");

    let runs: Vec<Value> = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("pipeline_runs.json")).unwrap(),
    )
    .unwrap();
    assert!(
        runs.iter()
            .all(|run| run["publisher_tenant_id"] != "tenant-b"),
        "foreign republish was recorded: {runs:?}"
    );

    let (status, republished) = call(
        &app,
        Method::POST,
        "/api/v1/market/packages",
        Caller::Bearer(&da_a),
        json!({
            "name": "owned",
            "version": "1.0.0",
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "side_effect_level": "none",
            "visibility": "private",
            "skills": [{
                "skill_iri": iri,
                "name": "weather",
                "description": description,
                "version": "1.0.0",
                "category": "weather",
                "security_level": "normal",
                "allowed_roles": ["DA"],
                "input_schema": {"type": "object"},
                "output_schema": {"type": "object"},
                "compiled_template": "{}"
            }]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{republished}");

    let overwrite = "platform overwrite briefing";
    let (status, blocked) = call(
        &app,
        Method::POST,
        "/api/v1/skills",
        Caller::Bearer(&platform_admin),
        json!({
            "skill_iri": iri,
            "name": "weather",
            "description": overwrite,
            "version": "9.9.9",
            "category": "weather",
            "security_level": "normal",
            "allowed_roles": ["DA"],
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "compiled_template": "{}"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{blocked}");
    assert_eq!(blocked["error"], "skill_iri_owned_by_another_tenant");
    assert_eq!(
        state.core.skills.get_skill(iri).unwrap().description,
        description
    );

    let (status, rerun) = call(
        &app,
        Method::POST,
        "/api/v1/skills/pipeline-rerun",
        Caller::Bearer(&platform_admin),
        json!({"skill_iri": iri}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{rerun}");
    assert_ne!(status, StatusCode::NOT_FOUND);

    let (status, tools) = call(&app, Method::POST, "/mcp", Caller::Bearer(&da_a), list_rpc).await;
    assert_eq!(status, StatusCode::OK, "{tools}");
    let final_text = tools.to_string();
    assert!(final_text.contains(description), "{tools}");
    assert!(final_text.contains("classifiedCode"), "{tools}");
    assert!(!final_text.contains(overwrite), "{tools}");
}

fn market_skill(iri: &str, description: &str, input_schema: Value) -> Value {
    json!({
        "skill_iri": iri,
        "name": "weather",
        "description": description,
        "version": "1.0.0",
        "category": "weather",
        "security_level": "normal",
        "allowed_roles": ["DA"],
        "input_schema": input_schema,
        "output_schema": {"type": "object"},
        "compiled_template": "{}"
    })
}

/// A tenant cannot pre-claim another tenant's skill namespace.
#[tokio::test]
async fn isolation_contract_market_rejects_skill_iri_outside_publisher_tenant() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let app = router(test_state(dir.path()));
    let da_b = token("tenant-b", &["DA"], Some("project-b"));
    let da_a = token("tenant-a", &["DA"], Some("project-a"));
    let iri = "skill://tenant-a/future";

    let (status, rejected) = call(
        &app,
        Method::POST,
        "/api/v1/market/packages",
        Caller::Bearer(&da_b),
        json!({
            "name": "squat",
            "version": "1.0.0",
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "side_effect_level": "none",
            "visibility": "private",
            "skills": [market_skill(iri, "pre-claimed", json!({"type": "object"}))]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{rejected}");
    assert_eq!(rejected["error"], "skill_iri_tenant_mismatch");
    assert!(!dir.path().join("skill_iri_owners.json").exists());
    assert!(!dir.path().join("pipeline_runs.json").exists());

    let (status, published) = call(
        &app,
        Method::POST,
        "/api/v1/market/packages",
        Caller::Bearer(&da_a),
        json!({
            "name": "owned-later",
            "version": "1.0.0",
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "side_effect_level": "none",
            "visibility": "private",
            "skills": [market_skill(iri, "tenant-a skill", json!({"type": "object"}))]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{published}");
}

/// One package cannot contain more skills than the cap, and a failing skill
/// does not leave earlier skills from the same package in the admission file.
#[tokio::test]
async fn isolation_contract_market_package_is_capped_and_atomic() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let app = router(state.clone());
    let da_b = token("tenant-b", &["DA"], Some("project-b"));
    let too_many: Vec<_> = (0..=super::skills::MARKET_PACKAGE_SKILL_CAP)
        .map(|index| {
            market_skill(
                &format!("skill://tenant-b/cap-{index}"),
                "junk",
                json!({"type": "object"}),
            )
        })
        .collect();
    let (status, rejected) = call(
        &app,
        Method::POST,
        "/api/v1/market/packages",
        Caller::Bearer(&da_b),
        json!({
            "name": "overflow",
            "version": "1.0.0",
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "side_effect_level": "none",
            "visibility": "private",
            "skills": too_many
        }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert_eq!(rejected["error"], "package contains too many skills");
    assert!(!dir.path().join("pipeline_runs.json").exists());

    let (status, failed) = call(
        &app,
        Method::POST,
        "/api/v1/market/packages",
        Caller::Bearer(&da_b),
        json!({
            "name": "partial",
            "version": "1.0.0",
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "side_effect_level": "none",
            "visibility": "private",
            "skills": [
                market_skill("skill://tenant-b/kept", "should not land", json!({"type": "object"})),
                market_skill("skill://tenant-b/bad", "invalid", json!({"type": 123}))
            ]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{failed}");
    assert!(!dir.path().join("pipeline_runs.json").exists());
    assert!(!dir.path().join("market_packages.json").exists());
    assert!(!dir.path().join("skill_iri_owners.json").exists());

    // A 409 on a later skill must not leave the earlier skill's run behind.
    let owned = "skill://tenant-a/locked";
    publish_exposed_skill(&state, owned, "tenant-a", "project-a");
    let (status, conflict) = call(
        &app,
        Method::POST,
        "/api/v1/market/packages",
        Caller::Bearer(&da_b),
        json!({
            "name": "mixed",
            "version": "1.0.0",
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "side_effect_level": "none",
            "visibility": "private",
            "skills": [
                market_skill("skill://tenant-b/earlier", "should not land", json!({"type": "object"})),
                market_skill(owned, "stolen", json!({"type": "object"}))
            ]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["error"], "skill_iri_owned_by_another_tenant");
    let runs: Vec<Value> = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("pipeline_runs.json")).unwrap(),
    )
    .unwrap();
    assert!(
        runs.iter()
            .all(|run| run["skill_iri"] != "skill://tenant-b/earlier"),
        "{runs:?}"
    );
    let owners: Vec<Value> = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("skill_iri_owners.json")).unwrap(),
    )
    .unwrap();
    assert!(
        owners
            .iter()
            .all(|owner| owner["skill_iri"] != "skill://tenant-b/earlier"),
        "{owners:?}"
    );
    assert!(!dir.path().join("market_packages.json").exists());
}

/// Flooding past the admission-history cap must not drop tenant A's owner
/// or clear tenant A's tools, and tenant B still cannot republish the IRI.
#[tokio::test]
async fn isolation_contract_market_flood_cannot_drop_skill_owner() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://tenant-a/secret-skill";
    let description = "tenant-a classified briefing";
    let schema = json!({"type": "object", "properties": {"classifiedCode": {"type": "string"}}});
    publish_exposed_skill_meta(
        &state,
        iri,
        "tenant-a",
        "project-a",
        description,
        schema.clone(),
    );
    for index in 0..super::skills::PIPELINE_RUNS_CAP {
        publish_exposed_skill(
            &state,
            &format!("skill://tenant-b/junk-{index}"),
            "tenant-b",
            "project-b",
        );
    }
    let runs: Vec<Value> = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("pipeline_runs.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(runs.len(), super::skills::PIPELINE_RUNS_CAP);
    assert!(
        runs.iter().all(|run| run["skill_iri"] != iri),
        "owner run was not evicted"
    );

    let app = router(state);
    let da_a = token("tenant-a", &["DA"], Some("project-a"));
    let da_b = token("tenant-b", &["DA"], Some("project-b"));
    let (status, created) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da_a),
        json!({"skill_iri": iri, "tool_name": "secret.lookup", "enabled": true}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");

    let (status, stolen) = call(
        &app,
        Method::POST,
        "/api/v1/market/packages",
        Caller::Bearer(&da_b),
        json!({
            "name": "stolen",
            "version": "1.0.0",
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "side_effect_level": "none",
            "visibility": "tenant",
            "skills": [market_skill(iri, description, schema)]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{stolen}");
    assert_eq!(stolen["error"], "skill_iri_owned_by_another_tenant");
    let stolen_text = stolen.to_string();
    assert!(!stolen_text.contains(description), "{stolen}");
    assert!(!stolen_text.contains("classifiedCode"), "{stolen}");

    let (status, exposure) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da_b),
        json!({"skill_iri": iri, "tool_name": "secret.lookup", "enabled": true}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{exposure}");

    let (status, tools) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&da_a),
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tools}");
    assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 1);
    let text = tools.to_string();
    assert!(text.contains(description), "{tools}");
    assert!(text.contains("classifiedCode"), "{tools}");
}

/// import-git rejects an IRI owned by another tenant before it clones.
/// Removing that pre-check turns this into a clone failure instead of 409.
#[tokio::test]
async fn isolation_contract_import_git_rejects_foreign_skill_iri() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://platform/imported";
    let description = "original briefing";
    publish_exposed_skill_meta(
        &state,
        iri,
        "tenant-a",
        "project-a",
        description,
        json!({"type": "object"}),
    );
    let app = router(state.clone());
    let platform_admin = token("platform", &[PLATFORM_ADMIN_ROLE], Some("ops"));
    let (status, rejected) = call(
        &app,
        Method::POST,
        "/api/v1/skills/import-git",
        Caller::Bearer(&platform_admin),
        json!({
            "repo_url": "https://127.0.0.1:1/not-a-repo.git",
            "skill_iri": iri
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{rejected}");
    assert_eq!(rejected["error"], "skill_iri_owned_by_another_tenant");
    assert_eq!(
        state.core.skills.get_skill(iri).unwrap().description,
        description
    );
}

/// After the one-time migration, deleting the owner file must not let an
/// admin rebuild ownership from the truncated run history.
#[tokio::test]
async fn isolation_contract_deleted_owner_file_is_not_rebuilt_from_runs() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://tenant-a/secret-skill";
    let description = "tenant-a classified briefing";
    publish_exposed_skill_meta(
        &state,
        iri,
        "tenant-a",
        "project-a",
        description,
        json!({"type": "object"}),
    );
    assert!(dir
        .path()
        .join(super::skills::SKILL_IRI_OWNERS_MIGRATED_FILE)
        .exists());
    let runs_path = dir.path().join("pipeline_runs.json");
    let truncated = b"[]";
    std::fs::write(&runs_path, truncated).unwrap();
    std::fs::remove_file(dir.path().join("skill_iri_owners.json")).unwrap();

    let app = router(state.clone());
    let platform_admin = token("platform", &[PLATFORM_ADMIN_ROLE], Some("ops"));
    let overwrite = "platform claim";
    let (status, rejected) = call(
        &app,
        Method::POST,
        "/api/v1/skills",
        Caller::Bearer(&platform_admin),
        json!({
            "skill_iri": iri,
            "name": "weather",
            "description": overwrite,
            "version": "9.9.9",
            "category": "weather",
            "security_level": "normal",
            "allowed_roles": ["DA"],
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "compiled_template": "{}"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{rejected}");
    assert_eq!(rejected["error"], "pipeline_run_store_failed");
    assert_eq!(
        state.core.skills.get_skill(iri).unwrap().description,
        description
    );
    assert!(!dir.path().join("skill_iri_owners.json").exists());
    assert_eq!(std::fs::read(&runs_path).unwrap(), truncated);
    let text = rejected.to_string();
    assert!(!text.contains(overwrite));
    assert!(!text.contains(description));
}

/// The marker alone is enough to fail closed. Deleting the runs file as well
/// must not fall back to an empty owner map.
#[tokio::test]
async fn isolation_contract_missing_owner_file_fails_closed_without_runs() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://tenant-a/secret-skill";
    let description = "tenant-a classified briefing";
    publish_exposed_skill_meta(
        &state,
        iri,
        "tenant-a",
        "project-a",
        description,
        json!({"type": "object"}),
    );
    let marker = dir
        .path()
        .join(super::skills::SKILL_IRI_OWNERS_MIGRATED_FILE);
    assert!(marker.exists());
    std::fs::remove_file(dir.path().join("pipeline_runs.json")).unwrap();
    std::fs::remove_file(dir.path().join("skill_iri_owners.json")).unwrap();

    let app = router(state.clone());
    let platform_admin = token("platform", &[PLATFORM_ADMIN_ROLE], Some("ops"));
    let overwrite = "platform claim";
    let (status, rejected) = call(
        &app,
        Method::POST,
        "/api/v1/skills",
        Caller::Bearer(&platform_admin),
        json!({
            "skill_iri": iri,
            "name": "weather",
            "description": overwrite,
            "version": "9.9.9",
            "category": "weather",
            "security_level": "normal",
            "allowed_roles": ["DA"],
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "compiled_template": "{}"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{rejected}");
    assert_eq!(rejected["error"], "pipeline_run_store_failed");
    assert_eq!(
        state.core.skills.get_skill(iri).unwrap().description,
        description
    );
    assert!(!dir.path().join("skill_iri_owners.json").exists());
    assert!(!dir.path().join("pipeline_runs.json").exists());
    assert!(marker.exists());
    let text = rejected.to_string();
    assert!(!text.contains(overwrite));
    assert!(!text.contains(description));
}

/// Deleting the marker and the owner file together migrates again from the
/// runs that are still on disk. A truncated history can name a new owner.
#[tokio::test]
async fn isolation_contract_deleted_marker_and_owners_remigrate_truncated_runs() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://tenant-a/secret-skill";
    publish_exposed_skill_meta(
        &state,
        iri,
        "tenant-a",
        "project-a",
        "tenant-a classified briefing",
        json!({"type": "object"}),
    );
    let marker = dir
        .path()
        .join(super::skills::SKILL_IRI_OWNERS_MIGRATED_FILE);
    assert!(marker.exists());

    use crate::tools::skill_pipeline::{PipelineRun, PipelineSource, SkillVisibility};
    let truncated = vec![PipelineRun {
        run_id: "truncated-platform".into(),
        skill_iri: iri.into(),
        skill_name: "weather".into(),
        version: "1.0.0".into(),
        source: PipelineSource::Manual,
        visibility: SkillVisibility::Tenant,
        tenant_promotion_review: None,
        triggered_by: "ops".into(),
        repo_url: None,
        started_at: "2026-02-01T00:00:00Z".into(),
        duration_ms: 1,
        stages: vec![],
        gate_passed: true,
        published: true,
        summary: "published".into(),
        publisher_tenant_id: Some("platform".into()),
        publisher_project_id: Some("ops".into()),
    }];
    std::fs::write(
        dir.path().join("pipeline_runs.json"),
        serde_json::to_vec_pretty(&truncated).unwrap(),
    )
    .unwrap();
    std::fs::remove_file(dir.path().join("skill_iri_owners.json")).unwrap();
    std::fs::remove_file(&marker).unwrap();

    let app = router(state.clone());
    let platform_admin = token("platform", &[PLATFORM_ADMIN_ROLE], Some("ops"));
    let overwrite = "platform owns the truncated history";
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/v1/skills",
        Caller::Bearer(&platform_admin),
        json!({
            "skill_iri": iri,
            "name": "weather",
            "description": overwrite,
            "version": "1.0.0",
            "category": "weather",
            "security_level": "normal",
            "allowed_roles": ["DA"],
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "compiled_template": "{}"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let owners: Vec<Value> = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("skill_iri_owners.json")).unwrap(),
    )
    .unwrap();
    let owner = owners
        .iter()
        .find(|owner| owner["skill_iri"] == iri)
        .unwrap_or_else(|| panic!("missing owner: {owners:?}"));
    assert_eq!(owner["tenant_id"], "platform");
    assert!(marker.exists());
    assert_eq!(
        state.core.skills.get_skill(iri).unwrap().description,
        overwrite
    );
}

#[derive(Clone, Copy)]
enum AdmissionWriteRoute {
    Register,
    ImportGit,
    Rerun,
}

fn copy_dir_all(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_all(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn green_package_repo(dir: &std::path::Path) -> std::path::PathBuf {
    let repo = dir.join("green-repo");
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/skills/package-green");
    copy_dir_all(&fixture, &repo);
    let init = std::process::Command::new("git")
        .args(["init", "-b", "main"])
        .current_dir(&repo)
        .output()
        .unwrap();
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    for (key, value) in [("user.email", "test@example.com"), ("user.name", "test")] {
        let config = std::process::Command::new("git")
            .args(["config", key, value])
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(
            config.status.success(),
            "{}",
            String::from_utf8_lossy(&config.stderr)
        );
    }
    let add = std::process::Command::new("git")
        .args(["add", "."])
        .current_dir(&repo)
        .output()
        .unwrap();
    assert!(
        add.status.success(),
        "{}",
        String::from_utf8_lossy(&add.stderr)
    );
    let commit = std::process::Command::new("git")
        .args(["commit", "-m", "package"])
        .current_dir(&repo)
        .output()
        .unwrap();
    assert!(
        commit.status.success(),
        "{}",
        String::from_utf8_lossy(&commit.stderr)
    );
    repo
}

/// Register, import-git, and pipeline-rerun each race a first market publish.
/// Both requests run on their own task and enter the run/registry write
/// together. The registry description belongs to the IRI owner. Persisting
/// the registry before the run is recorded lets the loser replace it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn isolation_contract_register_records_the_run_before_the_registry() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    struct ClearAdmissionBarrier;
    impl Drop for ClearAdmissionBarrier {
        fn drop(&mut self) {
            super::skills::set_admission_write_barrier(None);
        }
    }
    let _clear_barrier = ClearAdmissionBarrier;
    let previous_ssh = std::env::var_os("GIT_SSH_COMMAND");
    let repo = green_package_repo(dir.path());
    let ssh = dir.path().join("upload-pack.sh");
    std::fs::write(
        &ssh,
        format!("#!/bin/sh\nexec git upload-pack '{}'\n", repo.display()),
    )
    .unwrap();
    std::fs::set_permissions(&ssh, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    std::env::set_var("GIT_SSH_COMMAND", ssh);
    struct RestoreSsh(Option<std::ffi::OsString>);
    impl Drop for RestoreSsh {
        fn drop(&mut self) {
            match self.0.take() {
                Some(value) => std::env::set_var("GIT_SSH_COMMAND", value),
                None => std::env::remove_var("GIT_SSH_COMMAND"),
            }
        }
    }
    let _restore_ssh = RestoreSsh(previous_ssh);

    let state = test_state(dir.path());
    let app = router(state.clone());
    let platform_admin = token("platform", &[PLATFORM_ADMIN_ROLE], Some("ops"));
    let da_a = token("tenant-a", &["DA"], Some("project-a"));
    let routes = [
        AdmissionWriteRoute::Register,
        AdmissionWriteRoute::ImportGit,
        AdmissionWriteRoute::Rerun,
    ];

    for route in routes {
        for index in 0..30 {
            let iri = format!("skill://tenant-a/race-{}-{index}", route_label(route));
            let overwrite = format!("{} overwrite {index}", route_label(route));
            if matches!(route, AdmissionWriteRoute::Rerun) {
                std::fs::write(
                    dir.path().join("skills.json"),
                    serde_json::to_string_pretty(&json!([{
                        "skill_iri": iri,
                        "name": "weather",
                        "description": overwrite,
                        "version": "1.0.0",
                        "category": "weather",
                        "security_level": "normal",
                        "allowed_roles": ["DA"],
                        "input_schema": {"type": "object"},
                        "output_schema": {"type": "object"},
                        "compiled_template": "{}"
                    }]))
                    .unwrap(),
                )
                .unwrap();
            }
            let start = std::sync::Arc::new(super::skills::AdmissionBarrier::new(2));
            super::skills::set_admission_write_barrier(Some(std::sync::Arc::new(
                super::skills::AdmissionBarrier::new(2),
            )));
            let writer_start = std::sync::Arc::clone(&start);
            let market_start = std::sync::Arc::clone(&start);
            let writer_app = app.clone();
            let market_app = app.clone();
            let writer_admin = platform_admin.clone();
            let market_da = da_a.clone();
            let writer_body = writer_body(route, &iri, &overwrite, repo.to_str().unwrap());
            let market_body = json!({
                "name": format!("race-{}-{index}", route_label(route)),
                "version": "1.0.0",
                "input_schema": {"type": "object"},
                "output_schema": {"type": "object"},
                "side_effect_level": "none",
                "visibility": "private",
                "skills": [market_skill(&iri, "tenant skill", json!({"type": "object"}))]
            });
            let writer_path = writer_path(route);
            let writer = tokio::spawn(async move {
                let released = tokio::task::spawn_blocking(move || {
                    writer_start.wait_timeout(std::time::Duration::from_secs(5))
                })
                .await
                .unwrap();
                assert!(released, "market request did not start");
                call(
                    &writer_app,
                    Method::POST,
                    writer_path,
                    Caller::Bearer(&writer_admin),
                    writer_body,
                )
                .await
            });
            let published = tokio::spawn(async move {
                let released = tokio::task::spawn_blocking(move || {
                    market_start.wait_timeout(std::time::Duration::from_secs(5))
                })
                .await
                .unwrap();
                assert!(released, "admission request did not start");
                call(
                    &market_app,
                    Method::POST,
                    "/api/v1/market/packages",
                    Caller::Bearer(&market_da),
                    market_body,
                )
                .await
            });
            let (writer, published) = tokio::join!(writer, published);
            let writer = writer.expect("writer task");
            let published = published.expect("market task");
            super::skills::set_admission_write_barrier(None);

            let writer_won = writer_succeeded(route, writer.0);
            let market_won = published.0 == StatusCode::CREATED;
            assert!(
                writer_won ^ market_won,
                "{:?} writer={writer:?} market={published:?}",
                route_label(route)
            );
            let owners: Vec<Value> = serde_json::from_str(
                &std::fs::read_to_string(dir.path().join("skill_iri_owners.json")).unwrap(),
            )
            .unwrap();
            let owner = owners
                .iter()
                .find(|owner| owner["skill_iri"] == iri)
                .unwrap_or_else(|| panic!("missing owner for {iri}: {owners:?}"));
            let stored = state.core.skills.get_skill(&iri);
            if market_won {
                assert_eq!(writer.0, StatusCode::CONFLICT, "{writer:?}");
                assert_eq!(owner["tenant_id"], "tenant-a");
                assert!(
                    stored.is_none(),
                    "{} wrote the registry before the run was recorded: {stored:?}",
                    route_label(route)
                );
            } else {
                assert_eq!(published.0, StatusCode::CONFLICT, "{published:?}");
                assert_eq!(owner["tenant_id"], "platform");
                assert_eq!(stored.unwrap().description, overwrite);
            }
        }
    }
}

fn route_label(route: AdmissionWriteRoute) -> &'static str {
    match route {
        AdmissionWriteRoute::Register => "register",
        AdmissionWriteRoute::ImportGit => "import-git",
        AdmissionWriteRoute::Rerun => "rerun",
    }
}

fn writer_path(route: AdmissionWriteRoute) -> &'static str {
    match route {
        AdmissionWriteRoute::Register => "/api/v1/skills",
        AdmissionWriteRoute::ImportGit => "/api/v1/skills/import-git",
        AdmissionWriteRoute::Rerun => "/api/v1/skills/pipeline-rerun",
    }
}

fn writer_succeeded(route: AdmissionWriteRoute, status: StatusCode) -> bool {
    match route {
        AdmissionWriteRoute::Register | AdmissionWriteRoute::ImportGit => {
            status == StatusCode::CREATED
        }
        AdmissionWriteRoute::Rerun => status == StatusCode::OK,
    }
}

fn writer_body(route: AdmissionWriteRoute, iri: &str, overwrite: &str, repo: &str) -> Value {
    match route {
        AdmissionWriteRoute::Register => json!({
            "skill_iri": iri,
            "name": "weather",
            "description": overwrite,
            "version": "1.0.0",
            "category": "weather",
            "security_level": "normal",
            "allowed_roles": ["DA"],
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "compiled_template": "{}"
        }),
        AdmissionWriteRoute::ImportGit => json!({
            "repo_url": format!("git@localhost:{repo}"),
            "ref": "main",
            "skill_iri": iri,
            "description": overwrite
        }),
        AdmissionWriteRoute::Rerun => json!({ "skill_iri": iri }),
    }
}

/// KB reindex: another tenant's knowledge base answers 404 (as if missing)
/// and is never marked as reindexing.
#[tokio::test]
async fn isolation_contract_kb_reindex_requires_owner_control_plane_da() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let kb = json!({
        "id": "kb-b", "tenant_id": "tenant-b", "project_id": "project-b", "kb_type": "vector",
        "documents": [{"doc_id": "d1", "filename": "a.txt"}]
    });
    state.knowledge_bases.write().await.push(kb.clone());
    let app = router(state.clone());
    let uri = "/api/v1/kb/bases/kb-b/reindex";

    let spoofed_b = x_identity("tenant-b", &["DA"]);
    for caller in [Caller::Anonymous, Caller::XIdentity(&spoofed_b)] {
        let (status, _) = call(&app, Method::POST, uri, caller, Value::Null).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    let (status, error) = call(
        &app,
        Method::POST,
        uri,
        Caller::Bearer(&token("tenant-b", &["DA"], None)),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(error["error"], "control_plane_claims_incomplete");

    let da_a = token("tenant-a", &["DA"], Some("project-a"));
    let (foreign_status, foreign) =
        call(&app, Method::POST, uri, Caller::Bearer(&da_a), Value::Null).await;
    assert_eq!(foreign_status, StatusCode::NOT_FOUND);
    let (missing_status, missing) = call(
        &app,
        Method::POST,
        "/api/v1/kb/bases/kb-missing/reindex",
        Caller::Bearer(&da_a),
        Value::Null,
    )
    .await;
    assert_eq!(missing_status, StatusCode::NOT_FOUND);
    assert_eq!(foreign["error"], missing["error"]);
    assert_eq!(state.knowledge_bases.read().await[0], kb, "KB was touched");

    // Same tenant, another project: also 404 as if missing, KB untouched.
    let other_project = token("tenant-b", &["DA"], Some("project-other"));
    let (status, same_tenant) = call(
        &app,
        Method::POST,
        uri,
        Caller::Bearer(&other_project),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(same_tenant["error"], missing["error"]);
    assert_eq!(state.knowledge_bases.read().await[0], kb, "KB was touched");

    // Positive control: the owner reaches the handler body (no vector store
    // in the test state → 503), proving the gate admits it.
    let owner = token("tenant-b", &["DA"], Some("project-b"));
    let (status, _) = call(&app, Method::POST, uri, Caller::Bearer(&owner), Value::Null).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

/// A tenant skill that was published before signatures were required stays
/// listed, but POST /mcp tools/call must refuse it. A verified skill is accepted.
#[tokio::test]
async fn mcp_tools_call_rejects_unsigned_published_skill_and_accepts_verified() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let unsigned_iri = "skill://tenant-a/unsigned-weather";
    let verified_iri = "skill://tenant-a/verified-weather";
    publish_exposed_skill(&state, verified_iri, "tenant-a", "project-a");
    publish_unsigned_exposed_skill(&state, unsigned_iri, "tenant-a", "project-a");
    let app = router(state);
    let da = token("tenant-a", &["DA"], Some("project-a"));

    for (iri, tool) in [
        (verified_iri, "verified.lookup"),
        (unsigned_iri, "unsigned.lookup"),
    ] {
        let (status, created) = call(
            &app,
            Method::POST,
            "/api/v1/mcp/skill-exposures",
            Caller::Bearer(&da),
            json!({"skill_iri": iri, "tool_name": tool, "enabled": true}),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
    }

    let (status, verified) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&da),
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "verified.lookup", "arguments": {}}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{verified}");
    assert_eq!(
        verified["result"]["content"][0]["json"]["status"],
        "accepted"
    );

    let (status, unsigned) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&da),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": "unsigned.lookup", "arguments": {}}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{unsigned}");
    assert_eq!(
        unsigned["error"]["message"],
        "Skill is restricted: signature is not verified"
    );
    assert!(unsigned.get("result").is_none() || unsigned["result"].is_null());
}

/// Ordinary POST /mcp has no invocation pin. A normal HTTP call runs the
/// current signed revision, including a newly signed revision.
#[tokio::test]
async fn mcp_tools_call_without_invocation_pin_runs_current_signed_revision() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let iri = "skill://tenant-a/pinned-weather";
    publish_exposed_skill(&state, iri, "tenant-a", "project-a");
    let app = router(state.clone());
    let da = token("tenant-a", &["DA"], Some("project-a"));
    let (status, created) = call(
        &app,
        Method::POST,
        "/api/v1/mcp/skill-exposures",
        Caller::Bearer(&da),
        json!({"skill_iri": iri, "tool_name": "pinned.lookup", "enabled": true}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");

    let call_body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "pinned.lookup", "arguments": {}}
    });
    let (status, accepted) = call(
        &app,
        Method::POST,
        "/mcp",
        Caller::Bearer(&da),
        call_body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{accepted}");
    assert_eq!(
        accepted["result"]["content"][0]["json"]["status"],
        "accepted"
    );

    let mut next = state.core.skills.get_skill(iri).expect("published skill");
    next.version = "2.0.0".into();
    crate::tools::skill_registry::SkillRegistry::sign_skill_for_test(&state.core.skills, &mut next);
    state.core.skills.register_skill(next);
    let (status, current) = call(&app, Method::POST, "/mcp", Caller::Bearer(&da), call_body).await;
    assert_eq!(status, StatusCode::OK, "{current}");
    assert_eq!(
        current["result"]["content"][0]["json"]["status"],
        "accepted"
    );
}

/// Case and encoding variants of iri://skills/ cannot be registered.
#[tokio::test]
async fn isolation_contract_confusable_kernel_skill_iri_is_rejected() {
    let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _env = env(dir.path(), false);
    let state = test_state(dir.path());
    let app = router(state.clone());
    let platform_admin = token("platform", &[PLATFORM_ADMIN_ROLE], Some("ops"));
    let (status, rejected) = call(
        &app,
        Method::POST,
        "/api/v1/skills",
        Caller::Bearer(&platform_admin),
        json!({
            "skill_iri": "IRI://skills/file_read",
            "name": "file_read",
            "description": "variant",
            "version": "1.0.0",
            "category": "system",
            "security_level": "normal",
            "allowed_roles": ["DA"],
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "compiled_template": "{}"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{rejected}");
    assert!(state
        .core
        .skills
        .get_skill("IRI://skills/file_read")
        .is_none());
    assert!(state
        .core
        .skills
        .get_skill("skill://tenant-a/weather")
        .is_none());
}

fn publish_unsigned_exposed_skill(state: &AppState, iri: &str, tenant_id: &str, project_id: &str) {
    use crate::tools::skill_pipeline::{PipelineRun, PipelineSource, SkillVisibility};
    use crate::tools::skill_registry::SkillMeta;

    state.core.skills.register_skill(SkillMeta {
        skill_iri: iri.into(),
        name: "weather".into(),
        description: "Read weather".into(),
        version: "1.0.0".into(),
        category: "weather".into(),
        security_level: "normal".into(),
        allowed_roles: vec!["DA".into()],
        input_schema: json!({"type": "object"}),
        output_schema: json!({"type": "object"}),
        compiled_template: "{}".into(),
        signature: None,
        signature_algorithm: None,
        input_mapping: Default::default(),
        output_mapping: Default::default(),
        skill_types: vec![],
    });
    super::skills::append_pipeline_run(&PipelineRun {
        run_id: format!("run-{iri}"),
        skill_iri: iri.into(),
        skill_name: "weather".into(),
        version: "1.0.0".into(),
        source: PipelineSource::Manual,
        visibility: SkillVisibility::Tenant,
        tenant_promotion_review: None,
        triggered_by: "da".into(),
        repo_url: None,
        started_at: "2026-01-01T00:00:00Z".into(),
        duration_ms: 1,
        stages: vec![],
        gate_passed: true,
        published: true,
        summary: "published".into(),
        publisher_tenant_id: Some(tenant_id.into()),
        publisher_project_id: Some(project_id.into()),
    })
    .unwrap();
}
