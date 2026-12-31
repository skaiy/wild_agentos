/*!
 * IAM 身份提取中间件（G7）。
 *
 * 优先级：
 *   1. Authorization: Bearer <JWT>        —— HS256（开发）或 OIDC/JWKS 验证
 *   2. X-Identity: base64(JSON)            —— 开发/测试模拟身份
 *   3. 匿名（user_id="anonymous"）         —— 无凭据回退
 *
 * AGENTOS_AUTH_MODE=hs256（默认）使用显式配置的 AGENTOS_JWT_SECRET，仅限本地开发；
 * AGENTOS_ENV=production 强制要求 AGENTOS_AUTH_MODE=oidc 和完整的
 * OIDC issuer/audience/JWKS 配置。
 * AGENTOS_AUTH_STRICT=true 强制执行角色校验，并拒绝 X-Identity（默认 false，
 * 适合本地开发）。严格模式中，JWT 是唯一可用的 HTTP 身份来源。
 */

use axum::{
    async_trait,
    extract::FromRequestParts,
    http::{request::Parts, StatusCode},
    Json,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use jsonwebtoken::{decode, decode_header, jwk::JwkSet, Algorithm, DecodingKey, Validation};
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::isolation::{IsolationClaims, IsolationScopeField, IsolationScopeProvenance};

pub(crate) const PLATFORM_ADMIN_ROLE: &str = "PLATFORM_ADMIN";
pub(crate) const PLATFORM_ADMIN_TENANT_ENV: &str = "AGENTOS_PLATFORM_ADMIN_TENANT";

// ─── JWT Claims ───────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JwtClaims {
    /// Subject = user_id
    pub sub: String,
    pub tenant_id: String,
    /// Project scope for isolation. Legacy tokens without this claim use
    /// the `default` project.
    #[serde(default)]
    pub project_id: Option<String>,
    #[serde(default)]
    pub roles: Vec<String>,
    /// Unix timestamp 过期时间。
    pub exp: usize,
}

// ─── UserIdentity ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum AuthMethod {
    Jwt,
    Base64Header,
    ApiKey,
    Anonymous,
}

#[derive(Debug, Clone)]
pub struct UserIdentity {
    pub user_id: String,
    pub tenant_id: String,
    pub roles: Vec<String>,
    pub auth_method: AuthMethod,
    isolation_claims: Option<IsolationClaims>,
    /// OAuth scopes from a verified JWT (`scope` and/or `scopes`).
    ///
    /// Empty for anonymous callers, `X-Identity`, and tokens that do not
    /// carry a scope claim. Never copied from an unsigned header.
    pub scopes: Vec<String>,
    /// Normalized OAuth grant (`gty` or `grant_type`).
    ///
    /// Empty when the token omits both claims. `client-credentials` is stored
    /// as `client_credentials`. Interactive grants are preserved so callers
    /// can reject them.
    pub grant_type: String,
}

impl UserIdentity {
    pub fn anonymous() -> Self {
        Self {
            user_id: "anonymous".to_string(),
            tenant_id: "default".to_string(),
            roles: vec![],
            auth_method: AuthMethod::Anonymous,
            isolation_claims: None,
            scopes: Vec::new(),
            grant_type: String::new(),
        }
    }
    /// True when the verified token carries `scope` exactly.
    ///
    /// Comparison is case-sensitive. Scope strings are trimmed and
    /// de-duplicated at verification time.
    pub(crate) fn has_scope(&self, scope: &str) -> bool {
        self.scopes.iter().any(|held| held == scope)
    }
    /// Returns claims only when the authentication boundary verified them.
    pub fn isolation_claims(&self) -> Option<&IsolationClaims> {
        self.isolation_claims.as_ref()
    }
    /// Require isolation claims that were verified at the authentication boundary.
    ///
    /// Control-plane routes must never infer tenant or project scope from
    /// caller-provided request data.
    pub(crate) fn require_verified_isolation_claims(
        &self,
        resource: &str,
    ) -> Result<(), (StatusCode, Json<Value>)> {
        if self.isolation_claims().is_some() {
            return Ok(());
        }
        Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "error": "verified_isolation_claims_required",
                "message": format!("verified isolation claims required for {resource}"),
            })),
        ))
    }
    /// Require the tenant-scoped DA role and an explicitly verified JWT scope.
    ///
    /// A defaulted tenant or project is not a platform-wide scope. Control-plane
    /// operations must therefore reject it even when the caller has the DA role.
    pub(crate) fn require_control_plane_da(
        &self,
        resource: &str,
    ) -> Result<(), (StatusCode, Json<Value>)> {
        self.require_verified_isolation_claims(resource)?;
        self.require_role("DA")?;

        match self
            .isolation_claims()
            .expect("verified claims were required above")
            .provenance()
        {
            IsolationScopeProvenance::VerifiedExplicit => Ok(()),
            IsolationScopeProvenance::VerifiedDefaulted => {
                let missing_field = self
                    .isolation_claims()
                    .and_then(IsolationClaims::missing_scope_field)
                    .map(IsolationScopeField::as_str)
                    .unwrap_or("project_id");
                Err((
                    StatusCode::FORBIDDEN,
                    Json(json!({
                        "error": "control_plane_claims_incomplete",
                        "missing_field": missing_field,
                    })),
                ))
            }
            IsolationScopeProvenance::DeploymentConfig => Err((
                StatusCode::FORBIDDEN,
                Json(json!({"error": "control_plane_claims_unverified"})),
            )),
        }
    }
    /// Require either a DA with verified isolation claims or the deployment's
    /// platform administrator. Platform administrators additionally require
    /// their configured platform tenant and explicit JWT scope.
    pub(crate) fn require_control_plane_da_or_platform_admin(
        &self,
        resource: &str,
    ) -> Result<(), (StatusCode, Json<Value>)> {
        self.require_verified_isolation_claims(resource)?;
        if self.has_role(PLATFORM_ADMIN_ROLE) {
            return self.require_platform_admin(resource);
        }
        self.require_role("DA")
    }
    /// Gate process-global configuration writes on a verified JWT with explicit
    /// non-empty tenant_id and project_id claims, the exact PLATFORM_ADMIN role,
    /// and tenant_id matching the deployment-configured platform tenant. DA is
    /// neither required nor sufficient. An unset, blank, or `default` platform
    /// tenant fails closed, regardless of the non-strict development role bypass.
    pub(crate) fn require_platform_admin(
        &self,
        resource: &str,
    ) -> Result<(), (StatusCode, Json<Value>)> {
        self.require_verified_isolation_claims(resource)?;
        let denied = || {
            (
                StatusCode::FORBIDDEN,
                Json(json!({
                    "error": "platform_admin_required",
                    "message": format!("platform administrator required for {resource}"),
                })),
            )
        };
        if self.auth_method != AuthMethod::Jwt {
            return Err(denied());
        }
        let claims = self
            .isolation_claims()
            .expect("verified claims required above");
        if claims.provenance() != IsolationScopeProvenance::VerifiedExplicit {
            return Err(denied());
        }
        if !self.has_role(PLATFORM_ADMIN_ROLE) {
            return Err(denied());
        }
        let tenant = std::env::var(PLATFORM_ADMIN_TENANT_ENV).unwrap_or_default();
        let tenant = tenant.trim();
        if tenant.is_empty() || tenant == "default" || claims.tenant_id() != tenant {
            return Err(denied());
        }
        Ok(())
    }
    /// 检查调用方是否具有指定角色（任一匹配）。
    pub fn has_role(&self, role: &str) -> bool {
        self.roles.iter().any(|r| r.as_str() == role)
    }
    /// 在严格模式下检查角色；非严格模式下匿名用户放行（便于本地开发）。
    pub fn require_role(&self, role: &str) -> Result<(), (StatusCode, Json<Value>)> {
        if self.has_role(role) {
            return Ok(());
        }
        if !auth_strict() && self.auth_method == AuthMethod::Anonymous {
            return Ok(());
        }
        tracing::debug!(user_id = %self.user_id, required_role = %role, "role required");
        Err((
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": "forbidden",
                "required_role": role,
            })),
        ))
    }
}

#[cfg(test)]
pub(crate) fn test_identity_from_verified_claims(
    claims: IsolationClaims,
    roles: Vec<String>,
) -> UserIdentity {
    UserIdentity {
        user_id: claims.actor_id().to_string(),
        tenant_id: claims.tenant_id().to_string(),
        roles,
        auth_method: AuthMethod::Jwt,
        isolation_claims: Some(claims),
        scopes: Vec::new(),
        grant_type: String::new(),
    }
}

// ─── Axum Extractor ───────────────────────────────────────────────────────────

#[async_trait]
impl<S: Send + Sync> FromRequestParts<S> for UserIdentity {
    type Rejection = (StatusCode, String);

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        // 1. JWT Bearer
        if let Some(auth) = parts.headers.get("authorization") {
            if let Ok(val) = auth.to_str() {
                let mut credentials = val.split_ascii_whitespace();
                if credentials
                    .next()
                    .is_some_and(|scheme| scheme.eq_ignore_ascii_case("bearer"))
                {
                    if let Some(token) = credentials.next().filter(|token| !token.is_empty()) {
                        if let Some(identity) = verify_jwt(token).await {
                            return Ok(identity);
                        }
                    }
                    return Err((
                        StatusCode::UNAUTHORIZED,
                        "Bearer token verification failed. Next step: mint a local token with ./scripts/mint_local_token.sh after Core is running, then send Authorization: Bearer <token>.".to_string(),
                    ));
                }
            }
        }
        // 2. X-Identity base64-JSON（开发模拟）
        if let Some(hdr) = parts.headers.get("x-identity") {
            if auth_strict() {
                return Err((
                    StatusCode::UNAUTHORIZED,
                    "X-Identity is not authorized".to_string(),
                ));
            }
            if let Ok(val) = hdr.to_str() {
                if let Ok(bytes) = STANDARD.decode(val) {
                    if let Ok(claims) = serde_json::from_slice::<Value>(&bytes) {
                        return Ok(UserIdentity {
                            user_id: str_field(&claims, "user_id", "anonymous"),
                            tenant_id: str_field(&claims, "tenant_id", "default"),
                            roles: arr_field(&claims, "roles"),
                            auth_method: AuthMethod::Base64Header,
                            isolation_claims: None,
                            // Unsigned header. Scope and grant stay empty so a
                            // simulated identity cannot pass a service-scope gate.
                            scopes: Vec::new(),
                            grant_type: String::new(),
                        });
                    }
                }
            }
        }
        // 3. Anonymous fallback
        Ok(UserIdentity::anonymous())
    }
}

// ─── JWT 验签 ─────────────────────────────────────────────────────────────────

fn auth_strict() -> bool {
    std::env::var("AGENTOS_AUTH_STRICT").as_deref() == Ok("true")
}

const DEFAULT_HS256_SECRET: &str = "agentos-dev-secret-change-in-prod";
#[cfg(test)]
const TEST_HS256_SECRET: &str = "test-hs256-secret-at-least-32-bytes-long";

fn jwt_secret() -> String {
    std::env::var("AGENTOS_JWT_SECRET").unwrap_or_else(|_| {
        #[cfg(test)]
        {
            TEST_HS256_SECRET.to_string()
        }
        #[cfg(not(test))]
        {
            DEFAULT_HS256_SECRET.to_string()
        }
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AuthMode {
    Hs256,
    Oidc,
}

fn auth_mode() -> Result<AuthMode, String> {
    match std::env::var("AGENTOS_AUTH_MODE")
        .unwrap_or_else(|_| "hs256".to_string())
        .as_str()
    {
        "hs256" => Ok(AuthMode::Hs256),
        "oidc" => Ok(AuthMode::Oidc),
        value => Err(format!("unsupported AGENTOS_AUTH_MODE {value:?}")),
    }
}

/// Next step after [`validate_startup_auth_configuration`] fails.
///
/// The advice follows the configured auth mode and the failure. Local HS256
/// advice must not be shown for production HS256 rejection or missing OIDC.
pub fn startup_auth_failure_next_step(error: &str) -> String {
    let mode = std::env::var("AGENTOS_AUTH_MODE").unwrap_or_else(|_| "hs256".to_string());
    if production_environment() && mode != "oidc" {
        return "Set AGENTOS_AUTH_MODE=oidc and configure AGENTOS_OIDC_JWKS_URL, \
                AGENTOS_OIDC_ISSUER, and AGENTOS_OIDC_AUDIENCE. HS256 is limited to local development."
            .to_string();
    }
    if error.contains("unsupported AGENTOS_AUTH_MODE") || (mode != "hs256" && mode != "oidc") {
        return "Set AGENTOS_AUTH_MODE to hs256 for local development, or oidc with \
                AGENTOS_OIDC_JWKS_URL, AGENTOS_OIDC_ISSUER, and AGENTOS_OIDC_AUDIENCE."
            .to_string();
    }
    if mode == "oidc" || error.contains("AGENTOS_OIDC_") {
        return "Set AGENTOS_OIDC_JWKS_URL, AGENTOS_OIDC_ISSUER, and AGENTOS_OIDC_AUDIENCE. \
                Use an HTTPS JWKS URL, except loopback HTTP in local development."
            .to_string();
    }
    "For local HS256 development, set AGENTOS_JWT_SECRET to at least 32 random bytes, \
     or run ./scripts/quickstart.sh. See docs/00-quickstart.md."
        .to_string()
}

fn production_environment() -> bool {
    std::env::var("AGENTOS_ENV").is_ok_and(|value| value.eq_ignore_ascii_case("production"))
}

/// Validates the authentication profile before the service starts listening.
///
/// Production may only use OIDC and OIDC mode always requires a complete,
/// safe configuration. This deliberately does not fetch JWKS at boot: an
/// unavailable identity provider must not make a previously valid process
/// restart-dependent, while individual token verification still fails closed.
pub fn validate_startup_auth_configuration() -> Result<(), String> {
    match auth_mode()? {
        AuthMode::Hs256 if production_environment() => Err(
            "AGENTOS_AUTH_MODE=oidc is required when AGENTOS_ENV=production; HS256 is limited to local development"
                .to_string(),
        ),
        AuthMode::Hs256 => validate_hs256_secret(),
        AuthMode::Oidc => oidc_config().map(|_| ()),
    }
}

fn validate_hs256_secret() -> Result<(), String> {
    let secret = required_env_for(
        "AGENTOS_JWT_SECRET",
        "HS256 authentication (local development only)",
    )
    .map_err(|error| {
        format!(
            "{error}. Export at least 32 random bytes, for example \
             AGENTOS_JWT_SECRET=\"$(openssl rand -hex 32)\", or run ./scripts/quickstart.sh. \
             See docs/00-quickstart.md."
        )
    })?;
    if secret == DEFAULT_HS256_SECRET {
        return Err(
            "AGENTOS_JWT_SECRET must be explicitly set to a non-default, randomly generated secret for HS256 authentication. \
             The built-in default is rejected. Next step: export AGENTOS_JWT_SECRET=\"$(openssl rand -hex 32)\" and restart, or run ./scripts/quickstart.sh."
                .to_string(),
        );
    }
    if secret.len() < 32 {
        return Err(
            "AGENTOS_JWT_SECRET must be at least 32 bytes of securely generated secret material for HS256 authentication. \
             Next step: generate a longer secret with openssl rand -hex 32, export it, and restart Core."
                .to_string(),
        );
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct OidcConfig {
    jwks_url: String,
    issuer: String,
    audience: String,
}

fn required_env(name: &str) -> Result<String, String> {
    required_env_for(name, "OIDC authentication")
}

fn required_env_for(name: &str, purpose: &str) -> Result<String, String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("{name} must be configured for {purpose}"))
}

fn oidc_config() -> Result<OidcConfig, String> {
    let jwks_url = required_env("AGENTOS_OIDC_JWKS_URL")?;
    let url = reqwest::Url::parse(&jwks_url)
        .map_err(|_| "AGENTOS_OIDC_JWKS_URL must be a valid HTTPS URL".to_string())?;
    let loopback_http = !production_environment()
        && url.scheme() == "http"
        && url
            .host_str()
            .is_some_and(|host| matches!(host, "127.0.0.1" | "localhost" | "::1"));
    if url.scheme() != "https" && !loopback_http {
        return Err(
            "AGENTOS_OIDC_JWKS_URL must use HTTPS (HTTP is limited to loopback development and test fixtures)"
                .to_string(),
        );
    }
    Ok(OidcConfig {
        jwks_url,
        issuer: required_env("AGENTOS_OIDC_ISSUER")?,
        audience: required_env("AGENTOS_OIDC_AUDIENCE")?,
    })
}

struct CachedJwks {
    url: String,
    fetched_at: Instant,
    keys: Arc<JwkSet>,
}

static JWKS_CACHE: Lazy<Mutex<Option<CachedJwks>>> = Lazy::new(|| Mutex::new(None));
const JWKS_CACHE_TTL: Duration = Duration::from_secs(300);

async fn jwks_for(config: &OidcConfig, refresh: bool) -> Option<Arc<JwkSet>> {
    if !refresh {
        let cache = JWKS_CACHE.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cached) = cache.as_ref().filter(|cached| {
            cached.url == config.jwks_url && cached.fetched_at.elapsed() < JWKS_CACHE_TTL
        }) {
            return Some(Arc::clone(&cached.keys));
        }
    }

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .ok()?;
    let keys = client
        .get(&config.jwks_url)
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?
        .json::<JwkSet>()
        .await
        .ok()?;
    let keys = Arc::new(keys);
    *JWKS_CACHE.lock().unwrap_or_else(|e| e.into_inner()) = Some(CachedJwks {
        url: config.jwks_url.clone(),
        fetched_at: Instant::now(),
        keys: Arc::clone(&keys),
    });
    Some(keys)
}

pub(crate) fn claims_identity(claims: JwtClaims) -> Option<UserIdentity> {
    if claims.tenant_id.trim().is_empty() {
        return None;
    }
    let (project_id, provenance, missing_scope_field) = match claims.project_id.as_deref() {
        Some(project_id) if !project_id.trim().is_empty() => {
            (project_id, IsolationScopeProvenance::VerifiedExplicit, None)
        }
        _ => (
            "default",
            IsolationScopeProvenance::VerifiedDefaulted,
            Some(IsolationScopeField::ProjectId),
        ),
    };
    let isolation_claims = IsolationClaims::from_verified_jwt(
        claims.tenant_id.clone(),
        project_id,
        claims.sub.clone(),
        provenance,
        missing_scope_field,
    )
    .ok()?;
    Some(UserIdentity {
        user_id: claims.sub,
        tenant_id: claims.tenant_id,
        roles: claims.roles,
        auth_method: AuthMethod::Jwt,
        isolation_claims: Some(isolation_claims),
        // Filled by `apply_token_access` after the signature check. This
        // constructor only sees the identity claims, not the raw token.
        scopes: Vec::new(),
        grant_type: String::new(),
    })
}

async fn verify_jwt(token: &str) -> Option<UserIdentity> {
    match auth_mode() {
        Ok(AuthMode::Hs256) => verify_hs256_jwt(token),
        Ok(AuthMode::Oidc) => verify_oidc_jwt(token).await,
        Err(error) => {
            tracing::warn!("JWT authentication configuration rejected: {}", error);
            None
        }
    }
}

/// Verify a bearer token with the same HS256 or OIDC rules as HTTP.
///
/// The gRPC interceptor is synchronous. HS256 verification does not perform
/// I/O. OIDC verification is the same async JWKS fetch as HTTP, driven on the
/// multi-thread server runtime. A current-thread runtime cannot host that
/// fetch without stalling its only worker, so OIDC fails closed there.
pub(crate) fn verify_bearer_blocking(token: &str) -> Option<UserIdentity> {
    match auth_mode() {
        Ok(AuthMode::Hs256) => verify_hs256_jwt(token),
        Err(error) => {
            tracing::warn!("JWT authentication configuration rejected: {}", error);
            None
        }
        Ok(AuthMode::Oidc) => {
            let token = token.to_owned();
            let verify = async move { verify_oidc_jwt(&token).await };
            match tokio::runtime::Handle::try_current() {
                Ok(handle)
                    if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread =>
                {
                    tokio::task::block_in_place(|| handle.block_on(verify))
                }
                Ok(_) => {
                    tracing::warn!(
                        "OIDC JWT verification from a gRPC interceptor requires a multi-thread runtime"
                    );
                    None
                }
                Err(_) => tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .ok()?
                    .block_on(verify),
            }
        }
    }
}

fn verify_hs256_jwt(token: &str) -> Option<UserIdentity> {
    let key = match DecodingKey::from_secret(jwt_secret().as_bytes()) {
        Ok(key) => key,
        Err(error) => {
            tracing::debug!("HS256 JWT secret rejected: {}", error);
            return None;
        }
    };
    let mut val = Validation::new(Algorithm::HS256);
    val.set_required_spec_claims(&["sub", "exp"]);
    match decode::<JwtClaims>(token, &key, &val) {
        Ok(data) => {
            let mut identity = claims_identity(data.claims)?;
            // Optional service-access claims. A failure here does not fail
            // the signature check; the token simply carries no scopes.
            if let Ok(access) = decode::<TokenAccess>(token, &key, &val) {
                apply_token_access(&mut identity, access.claims);
            }
            Some(identity)
        }
        Err(e) => {
            tracing::debug!("HS256 JWT verification failed: {}", e);
            None
        }
    }
}

async fn verify_oidc_jwt(token: &str) -> Option<UserIdentity> {
    let config = oidc_config()
        .map_err(|error| tracing::warn!("{}", error))
        .ok()?;
    let header = decode_header(token)
        .map_err(|error| tracing::debug!("OIDC JWT header decode failed: {}", error))
        .ok()?;
    if !matches!(
        header.alg,
        Algorithm::RS256
            | Algorithm::RS384
            | Algorithm::RS512
            | Algorithm::ES256
            | Algorithm::ES384
            | Algorithm::EdDSA
    ) {
        tracing::warn!(algorithm = ?header.alg, "OIDC JWT used a disallowed asymmetric algorithm");
        return None;
    }
    let kid = header
        .kid
        .as_deref()
        .filter(|kid| !kid.is_empty())
        .or_else(|| {
            tracing::debug!("OIDC JWT has no kid");
            None
        })?;
    let keys = jwks_for(&config, false).await?;
    let keys = if keys.find(kid).is_some() {
        keys
    } else {
        // A key rotation may have happened since the cache was populated.
        jwks_for(&config, true).await?
    };
    let jwk = keys.find(kid)?;
    let decoding_key = DecodingKey::from_jwk(jwk)
        .map_err(|error| tracing::debug!("OIDC JWK decode failed: {}", error))
        .ok()?;
    let mut validation = Validation::new(header.alg);
    validation.set_required_spec_claims(&["sub", "exp", "iss", "aud"]);
    validation.set_issuer(&[config.issuer.as_str()]);
    validation.set_audience(&[config.audience.as_str()]);
    match decode::<JwtClaims>(token, &decoding_key, &validation) {
        Ok(data) => {
            let mut identity = claims_identity(data.claims)?;
            // Same optional scope/grant read as HS256. JWKS already verified
            // the signature above; this decode only projects extra claims.
            if let Ok(access) = decode::<TokenAccess>(token, &decoding_key, &validation) {
                apply_token_access(&mut identity, access.claims);
            }
            Some(identity)
        }
        Err(error) => {
            tracing::debug!("OIDC JWT verification failed: {}", error);
            None
        }
    }
}

/// Optional OAuth claims that sit beside the identity claims.
///
/// `JwtClaims` stays limited to subject, tenant, project, roles, and expiry
/// so existing token constructors keep compiling. Scope and grant are read
/// in a second decode of the same verified payload.
#[derive(Debug, Deserialize)]
struct TokenAccess {
    /// Space-delimited string or a string array. Both are accepted.
    #[serde(default)]
    scope: Option<ScopeClaim>,
    /// Array form used by some authorization servers next to `scope`.
    #[serde(default)]
    scopes: Vec<String>,
    /// Auth0-style grant type.
    #[serde(default)]
    gty: String,
    /// Alternate grant claim. Used only when `gty` is empty.
    #[serde(default)]
    grant_type: String,
}

/// `scope` is a string in RFC 8693 and an array in some access tokens.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum ScopeClaim {
    List(Vec<String>),
    Text(String),
}

/// Copies scope and grant onto an identity that already passed signature checks.
fn apply_token_access(identity: &mut UserIdentity, access: TokenAccess) {
    identity.scopes = collect_scopes(access.scope, access.scopes);
    identity.grant_type = normalize_grant(&access.gty, &access.grant_type);
}

/// Trims, drops empties, and de-duplicates while keeping first-seen order.
fn collect_scopes(scope: Option<ScopeClaim>, extra: Vec<String>) -> Vec<String> {
    let mut scopes = Vec::new();
    match scope {
        Some(ScopeClaim::List(items)) => {
            for item in items {
                push_scope(&mut scopes, &item);
            }
        }
        Some(ScopeClaim::Text(text)) => {
            for item in text.split_whitespace() {
                push_scope(&mut scopes, item);
            }
        }
        None => {}
    }
    for item in extra {
        push_scope(&mut scopes, &item);
    }
    scopes
}

fn push_scope(scopes: &mut Vec<String>, raw: &str) {
    let trimmed = raw.trim();
    if trimmed.is_empty() || scopes.iter().any(|existing| existing == trimmed) {
        return;
    }
    scopes.push(trimmed.to_string());
}

/// Normalizes the grant claim. Hyphen and underscore forms of
/// client credentials collapse to one value. Any other grant is lowercased
/// and kept so the caller can reject interactive tokens.
fn normalize_grant(gty: &str, grant_type: &str) -> String {
    let raw = if gty.trim().is_empty() {
        grant_type.trim()
    } else {
        gty.trim()
    };
    match raw.to_ascii_lowercase().as_str() {
        "" => String::new(),
        "client-credentials" | "client_credentials" => "client_credentials".to_string(),
        other => other.to_string(),
    }
}

// ─── Helper ───────────────────────────────────────────────────────────────────

fn str_field(v: &Value, key: &str, default: &str) -> String {
    v.get(key)
        .and_then(|x| x.as_str())
        .unwrap_or(default)
        .to_string()
}
fn arr_field(v: &Value, key: &str) -> Vec<String> {
    v.get(key)
        .and_then(|x| x.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|r| r.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
// Test-only lock held for the whole test by design (serializes process-global env/state);
// code under test never takes it, so holding it across `.await` cannot deadlock.
#[allow(clippy::await_holding_lock)]
pub(crate) mod tests {
    use axum::{
        extract::FromRequestParts,
        http::{Request, StatusCode},
    };
    use base64::{engine::general_purpose::STANDARD, Engine};
    use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
    use serde::Serialize;

    use super::{
        claims_identity, startup_auth_failure_next_step, validate_startup_auth_configuration,
        verify_jwt, AuthMethod, JwtClaims, UserIdentity, DEFAULT_HS256_SECRET, PLATFORM_ADMIN_ROLE,
        PLATFORM_ADMIN_TENANT_ENV,
    };
    use crate::api::http::{control_plane_route_auth_tests::EnvGuard, TEST_ENV_LOCK};

    fn platform_identity(tenant: &str, project: Option<&str>, roles: &[&str]) -> UserIdentity {
        claims_identity(JwtClaims {
            sub: "test-actor".into(),
            tenant_id: tenant.into(),
            project_id: project.map(str::to_owned),
            roles: roles.iter().map(|role| (*role).into()).collect(),
            exp: 0,
        })
        .unwrap()
    }

    fn assert_platform_denied(identity: &UserIdentity) {
        let (status, body) = identity
            .require_platform_admin("configuration updates")
            .unwrap_err();
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            body.0,
            serde_json::json!({
                "error": "platform_admin_required",
                "message": "platform administrator required for configuration updates"
            })
        );
    }

    #[test]
    fn platform_admin_requires_verified_claims_even_in_non_strict_mode() {
        let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = EnvGuard::set(&[
            ("AGENTOS_AUTH_STRICT", "false".into()),
            (PLATFORM_ADMIN_TENANT_ENV, "platform".into()),
        ]);
        for mut identity in [
            UserIdentity::anonymous(),
            platform_identity("platform", Some("project-a"), &[PLATFORM_ADMIN_ROLE]),
        ] {
            if identity.auth_method == AuthMethod::Jwt {
                identity.auth_method = AuthMethod::Base64Header;
                identity.isolation_claims = None;
            }
            let (status, body) = identity
                .require_platform_admin("configuration updates")
                .unwrap_err();
            assert_eq!(status, StatusCode::UNAUTHORIZED);
            assert_eq!(body.0["error"], "verified_isolation_claims_required");
        }
    }

    #[test]
    fn platform_admin_requires_jwt_even_with_verified_claims() {
        let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = EnvGuard::set(&[(PLATFORM_ADMIN_TENANT_ENV, "platform".into())]);
        let mut identity = platform_identity("platform", Some("project-a"), &[PLATFORM_ADMIN_ROLE]);
        identity.auth_method = AuthMethod::ApiKey;
        assert_platform_denied(&identity);
    }

    #[test]
    fn platform_admin_requires_explicit_scope() {
        let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = EnvGuard::set(&[(PLATFORM_ADMIN_TENANT_ENV, "platform".into())]);
        assert_platform_denied(&platform_identity("platform", None, &[PLATFORM_ADMIN_ROLE]));
        assert_platform_denied(&platform_identity(
            "platform",
            Some("  "),
            &[PLATFORM_ADMIN_ROLE],
        ));
        let mut identity = platform_identity("platform", Some("project-a"), &[PLATFORM_ADMIN_ROLE]);
        identity.isolation_claims = Some(
            crate::isolation::IsolationClaims::from_verified("platform", "project-a", "test-actor")
                .unwrap(),
        );
        assert_platform_denied(&identity);
    }

    #[test]
    fn platform_admin_requires_exact_role_not_da() {
        let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = EnvGuard::set(&[(PLATFORM_ADMIN_TENANT_ENV, "platform".into())]);
        for roles in [&["DA"][..], &["platform_admin"][..], &[][..]] {
            assert_platform_denied(&platform_identity("platform", Some("project-a"), roles));
        }
    }

    #[test]
    fn platform_admin_tenant_fails_closed_and_matches_exactly() {
        let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = EnvGuard::set(&[(PLATFORM_ADMIN_TENANT_ENV, "platform".into())]);
        let identity = platform_identity("platform", Some("project-a"), &[PLATFORM_ADMIN_ROLE]);
        assert_platform_denied(&platform_identity(
            "other",
            Some("project-a"),
            &[PLATFORM_ADMIN_ROLE],
        ));
        assert_platform_denied(&platform_identity(
            "Platform",
            Some("project-a"),
            &[PLATFORM_ADMIN_ROLE],
        ));
        for setting in ["", "  ", "default"] {
            std::env::set_var(PLATFORM_ADMIN_TENANT_ENV, setting);
            assert_platform_denied(&identity);
        }
        std::env::remove_var(PLATFORM_ADMIN_TENANT_ENV);
        assert_platform_denied(&identity);
    }

    #[test]
    fn platform_admin_role_stands_alone() {
        let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = EnvGuard::set(&[(PLATFORM_ADMIN_TENANT_ENV, " platform ".into())]);
        assert!(
            platform_identity("platform", Some("project-a"), &[PLATFORM_ADMIN_ROLE])
                .require_platform_admin("configuration updates")
                .is_ok()
        );
    }

    #[test]
    fn require_role_does_not_echo_identity_or_bypass_hint() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous = std::env::var_os("AGENTOS_AUTH_STRICT");

        for strict in [false, true] {
            std::env::set_var("AGENTOS_AUTH_STRICT", if strict { "true" } else { "false" });

            for (user_id, roles, allowed) in [
                ("caller-without-roles", vec![], false),
                ("caller-with-other-role", vec!["PA".to_string()], false),
                ("caller-with-da", vec!["DA".to_string()], true),
            ] {
                let identity = UserIdentity {
                    user_id: user_id.to_string(),
                    tenant_id: "tenant-a".to_string(),
                    roles,
                    auth_method: AuthMethod::Jwt,
                    isolation_claims: None,
                    scopes: Vec::new(),
                    grant_type: String::new(),
                };
                if allowed {
                    assert!(identity.require_role("DA").is_ok());
                } else {
                    let (status, axum::Json(body)) = identity.require_role("DA").unwrap_err();
                    assert_eq!(status, StatusCode::FORBIDDEN);
                    let serialized = serde_json::to_string(&body).unwrap();
                    assert_eq!(serialized, r#"{"error":"forbidden","required_role":"DA"}"#);
                    for forbidden in [
                        "user_id",
                        "user_roles",
                        "hint",
                        "AGENTOS_AUTH_STRICT",
                        user_id,
                    ] {
                        assert!(!serialized.contains(forbidden));
                    }
                }
            }

            let anonymous = UserIdentity::anonymous();
            if strict {
                let (status, axum::Json(body)) = anonymous.require_role("DA").unwrap_err();
                assert_eq!(status, StatusCode::FORBIDDEN);
                let serialized = serde_json::to_string(&body).unwrap();
                assert_eq!(serialized, r#"{"error":"forbidden","required_role":"DA"}"#);
                for forbidden in [
                    "user_id",
                    "user_roles",
                    "hint",
                    "AGENTOS_AUTH_STRICT",
                    anonymous.user_id.as_str(),
                ] {
                    assert!(!serialized.contains(forbidden));
                }
            } else {
                assert!(anonymous.require_role("DA").is_ok());
            }
        }

        restore_strict_mode(previous);
    }

    #[tokio::test]
    async fn strict_mode_rejects_forged_x_identity_before_claims_are_created() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous = std::env::var_os("AGENTOS_AUTH_STRICT");
        std::env::set_var("AGENTOS_AUTH_STRICT", "true");
        let forged = STANDARD.encode(r#"{"tenant_id":"evil","roles":["DA"]}"#);
        let (mut parts, _) = Request::builder()
            .header("x-identity", forged)
            .body(())
            .unwrap()
            .into_parts();

        let rejection = UserIdentity::from_request_parts(&mut parts, &())
            .await
            .unwrap_err();
        assert_eq!(rejection.0, StatusCode::UNAUTHORIZED);
        assert_eq!(rejection.1, "X-Identity is not authorized");

        restore_strict_mode(previous);
    }

    #[tokio::test]
    async fn invalid_bearer_token_does_not_fall_back_to_x_identity() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let forged = STANDARD.encode(r#"{"user_id":"attacker","tenant_id":"evil"}"#);
        let (mut parts, _) = Request::builder()
            .header("authorization", "Bearer invalid.jwt.token")
            .header("x-identity", forged)
            .body(())
            .unwrap()
            .into_parts();

        let rejection = UserIdentity::from_request_parts(&mut parts, &())
            .await
            .unwrap_err();
        assert_eq!(rejection.0, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn strict_mode_does_not_read_tenant_identity_from_request_body() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous = std::env::var_os("AGENTOS_AUTH_STRICT");
        std::env::set_var("AGENTOS_AUTH_STRICT", "true");
        let (mut parts, _) = Request::builder()
            .body(r#"{"tenant":"evil","tenant_id":"also-evil","roles":["DA"]}"#)
            .unwrap()
            .into_parts();

        let identity = UserIdentity::from_request_parts(&mut parts, &())
            .await
            .unwrap();
        assert_eq!(identity.auth_method, AuthMethod::Anonymous);
        assert_ne!(identity.tenant_id, "evil");
        assert!(
            identity.isolation_claims().is_none(),
            "an unverified request body must not mint isolation claims"
        );
        assert!(identity.require_role("DA").is_err());

        restore_strict_mode(previous);
    }

    #[tokio::test]
    async fn isolation_contract_x_identity_never_creates_isolation_claims() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous = std::env::var_os("AGENTOS_AUTH_STRICT");
        std::env::remove_var("AGENTOS_AUTH_STRICT");
        let simulated = STANDARD.encode(r#"{"user_id":"developer","tenant_id":"dev-tenant"}"#);
        let (mut parts, _) = Request::builder()
            .header("x-identity", simulated)
            .body(())
            .unwrap()
            .into_parts();

        let identity = UserIdentity::from_request_parts(&mut parts, &())
            .await
            .unwrap();
        assert_eq!(identity.auth_method, AuthMethod::Base64Header);
        assert_eq!(identity.tenant_id, "dev-tenant");
        assert!(
            identity.isolation_claims().is_none(),
            "X-Identity is a development simulation, not a trusted claims source"
        );
        restore_strict_mode(previous);
    }

    #[test]
    fn verified_isolation_claims_gate_rejects_missing_claims_and_accepts_verified_claims() {
        let missing_claims = UserIdentity::anonymous();
        let rejection = missing_claims
            .require_verified_isolation_claims("control-plane operations")
            .unwrap_err();
        assert_eq!(rejection.0, StatusCode::UNAUTHORIZED);

        let verified_claims = UserIdentity {
            user_id: "service".to_string(),
            tenant_id: "acme".to_string(),
            roles: vec!["DA".to_string()],
            auth_method: AuthMethod::Jwt,
            isolation_claims: Some(
                crate::isolation::IsolationClaims::from_verified("acme", "default", "service")
                    .unwrap(),
            ),
            scopes: Vec::new(),
            grant_type: String::new(),
        };
        assert!(verified_claims
            .require_verified_isolation_claims("control-plane operations")
            .is_ok());
    }

    #[test]
    fn control_plane_da_gate_requires_explicit_jwt_scope() {
        let explicit = claims_identity(JwtClaims {
            sub: "service".to_string(),
            tenant_id: "acme".to_string(),
            project_id: Some("project-a".to_string()),
            roles: vec!["DA".to_string()],
            exp: 0,
        })
        .unwrap();
        assert!(explicit
            .require_control_plane_da("control-plane operations")
            .is_ok());

        let defaulted = claims_identity(JwtClaims {
            sub: "service".to_string(),
            tenant_id: "acme".to_string(),
            project_id: None,
            roles: vec!["DA".to_string()],
            exp: 0,
        })
        .unwrap();
        assert_eq!(
            defaulted
                .require_control_plane_da("control-plane operations")
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );

        let no_da = claims_identity(JwtClaims {
            sub: "service".to_string(),
            tenant_id: "acme".to_string(),
            project_id: Some("project-a".to_string()),
            roles: vec![],
            exp: 0,
        })
        .unwrap();
        assert_eq!(
            no_da
                .require_control_plane_da("control-plane operations")
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn strict_mode_accepts_a_valid_jwt_identity() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous = std::env::var_os("AGENTOS_AUTH_STRICT");
        let previous_mode = std::env::var_os("AGENTOS_AUTH_MODE");
        std::env::set_var("AGENTOS_AUTH_STRICT", "true");
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        let token = encode(
            &Header::default(),
            &JwtClaims {
                sub: "service".to_string(),
                tenant_id: "acme".to_string(),
                project_id: None,
                roles: vec!["DA".to_string()],
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
                .expect("non-empty HMAC secret"),
        )
        .unwrap();
        let (mut parts, _) = Request::builder()
            .header("authorization", format!("Bearer {token}"))
            .body(())
            .unwrap()
            .into_parts();

        let identity = UserIdentity::from_request_parts(&mut parts, &())
            .await
            .unwrap();
        assert_eq!(identity.auth_method, AuthMethod::Jwt);
        assert_eq!(identity.tenant_id, "acme");
        assert_eq!(
            identity.isolation_claims().unwrap().graph_iri().unwrap(),
            "graph://acme/default"
        );
        assert!(identity.require_role("DA").is_ok());

        restore_strict_mode(previous);
        restore_env("AGENTOS_AUTH_MODE", previous_mode);
    }

    #[tokio::test]
    async fn legacy_jwt_without_project_claim_uses_default_project() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous_mode = std::env::var_os("AGENTOS_AUTH_MODE");
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        #[derive(Serialize)]
        struct LegacyJwtClaims {
            sub: String,
            tenant_id: String,
            exp: usize,
        }

        let token = encode(
            &Header::default(),
            &LegacyJwtClaims {
                sub: "service".to_string(),
                tenant_id: "acme".to_string(),
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
                .expect("non-empty HMAC secret"),
        )
        .unwrap();

        let identity = verify_jwt(&token).await.unwrap();
        let claims = identity.isolation_claims().unwrap();
        assert_eq!(claims.project_id(), "default");
        assert_eq!(claims.graph_iri().unwrap(), "graph://acme/default");
        assert_eq!(claims.vector_namespace().unwrap(), "vector://acme/default");
        restore_env("AGENTOS_AUTH_MODE", previous_mode);
    }

    #[tokio::test]
    async fn jwt_with_empty_project_claim_uses_default_project() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous_mode = std::env::var_os("AGENTOS_AUTH_MODE");
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        let token = encode(
            &Header::default(),
            &JwtClaims {
                sub: "service".to_string(),
                tenant_id: "acme".to_string(),
                project_id: Some(String::new()),
                roles: vec![],
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
                .expect("non-empty HMAC secret"),
        )
        .unwrap();

        let claims = verify_jwt(&token)
            .await
            .unwrap()
            .isolation_claims()
            .unwrap()
            .clone();
        assert_eq!(claims.project_id(), "default");
        restore_env("AGENTOS_AUTH_MODE", previous_mode);
    }

    #[tokio::test]
    async fn jwt_project_claim_mints_project_scoped_names() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous_mode = std::env::var_os("AGENTOS_AUTH_MODE");
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        let token = encode(
            &Header::default(),
            &JwtClaims {
                sub: "service".to_string(),
                tenant_id: "acme".to_string(),
                project_id: Some("research_1".to_string()),
                roles: vec![],
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
                .expect("non-empty HMAC secret"),
        )
        .unwrap();

        let claims = verify_jwt(&token)
            .await
            .unwrap()
            .isolation_claims()
            .unwrap()
            .clone();
        assert_eq!(claims.project_id(), "research_1");
        assert_eq!(claims.graph_iri().unwrap(), "graph://acme/research_1");
        assert_eq!(
            claims.vector_namespace().unwrap(),
            "vector://acme/research_1"
        );
        restore_env("AGENTOS_AUTH_MODE", previous_mode);
    }

    #[tokio::test]
    async fn jwt_scope_and_grant_are_projected_without_rejecting_legacy_tokens() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous_mode = std::env::var_os("AGENTOS_AUTH_MODE");
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        let exp =
            (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second() as usize;
        let secret = EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
            .expect("non-empty HMAC secret");

        // String `scope` plus hyphenated `gty` is the common client-credentials shape.
        #[derive(Serialize)]
        struct StringScopeToken<'a> {
            sub: &'a str,
            tenant_id: &'a str,
            project_id: &'a str,
            roles: Vec<String>,
            exp: usize,
            scope: &'a str,
            gty: &'a str,
        }
        let service = encode(
            &Header::default(),
            &StringScopeToken {
                sub: "gateway",
                tenant_id: "tenant-a",
                project_id: "project-a",
                roles: vec![],
                exp,
                scope: "audit:client-events:write openid",
                gty: "client-credentials",
            },
            &secret,
        )
        .unwrap();
        let identity = verify_jwt(&service).await.unwrap();
        assert!(identity.has_scope("audit:client-events:write"));
        assert!(identity.has_scope("openid"));
        assert_eq!(identity.scopes.len(), 2);
        assert_eq!(identity.grant_type, "client_credentials");
        assert_eq!(identity.user_id, "gateway");

        // Array `scopes` and `grant_type` are the other claim spellings we accept.
        #[derive(Serialize)]
        struct ArrayScopeToken<'a> {
            sub: &'a str,
            tenant_id: &'a str,
            project_id: &'a str,
            roles: Vec<String>,
            exp: usize,
            scopes: Vec<&'a str>,
            grant_type: &'a str,
        }
        let array_token = encode(
            &Header::default(),
            &ArrayScopeToken {
                sub: "gateway",
                tenant_id: "tenant-a",
                project_id: "project-a",
                roles: vec![],
                exp,
                scopes: vec!["audit:client-events:write", " audit:client-events:write "],
                grant_type: "CLIENT_CREDENTIALS",
            },
            &secret,
        )
        .unwrap();
        let array_identity = verify_jwt(&array_token).await.unwrap();
        assert_eq!(array_identity.scopes, vec!["audit:client-events:write"]);
        assert_eq!(array_identity.grant_type, "client_credentials");

        // A legacy identity token with neither claim still verifies, with empty scope.
        let plain = encode(
            &Header::default(),
            &JwtClaims {
                sub: "user".into(),
                tenant_id: "tenant-a".into(),
                project_id: Some("project-a".into()),
                roles: vec![],
                exp,
            },
            &secret,
        )
        .unwrap();
        let plain_identity = verify_jwt(&plain).await.unwrap();
        assert!(plain_identity.scopes.is_empty());
        assert!(plain_identity.grant_type.is_empty());
        restore_env("AGENTOS_AUTH_MODE", previous_mode);
    }

    #[tokio::test]
    async fn unsafe_jwt_project_claims_fail_closed() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous_mode = std::env::var_os("AGENTOS_AUTH_MODE");
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        for project_id in [".", "..", "a/b"] {
            let token = encode(
                &Header::default(),
                &JwtClaims {
                    sub: "service".to_string(),
                    tenant_id: "acme".to_string(),
                    project_id: Some(project_id.to_string()),
                    roles: vec![],
                    exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                        as usize,
                },
                &EncodingKey::from_secret(b"test-hs256-secret-at-least-32-bytes-long")
                    .expect("non-empty HMAC secret"),
            )
            .unwrap();

            assert!(
                verify_jwt(&token).await.is_none(),
                "{project_id:?} was accepted"
            );
        }
        restore_env("AGENTOS_AUTH_MODE", previous_mode);
    }

    #[test]
    fn production_profile_rejects_hs256_before_startup() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let saved: Vec<_> = ["AGENTOS_ENV", "AGENTOS_AUTH_MODE", "AGENTOS_JWT_SECRET"]
            .into_iter()
            .map(|name| (name, std::env::var_os(name)))
            .collect();
        std::env::set_var("AGENTOS_ENV", "production");
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");
        std::env::set_var(
            "AGENTOS_JWT_SECRET",
            "a-test-secret-that-is-not-used-in-production",
        );

        let error = validate_startup_auth_configuration().unwrap_err();
        assert!(error.contains("AGENTOS_AUTH_MODE=oidc"));
        assert!(error.contains("HS256"));
        let next = startup_auth_failure_next_step(&error);
        assert!(next.contains("AGENTOS_AUTH_MODE=oidc"));
        assert!(next.contains("AGENTOS_OIDC_JWKS_URL"));
        assert!(
            !next.contains("AGENTOS_JWT_SECRET"),
            "production HS256 rejection must not advise a local JWT secret: {next}"
        );
        assert!(
            !next.contains("quickstart"),
            "production HS256 rejection must not send the operator to local quickstart: {next}"
        );

        for (name, value) in saved {
            restore_env(name, value);
        }
    }

    #[test]
    fn hs256_startup_rejects_missing_or_default_secret() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let saved: Vec<_> = ["AGENTOS_ENV", "AGENTOS_AUTH_MODE", "AGENTOS_JWT_SECRET"]
            .into_iter()
            .map(|name| (name, std::env::var_os(name)))
            .collect();
        std::env::remove_var("AGENTOS_ENV");
        std::env::set_var("AGENTOS_AUTH_MODE", "hs256");

        std::env::remove_var("AGENTOS_JWT_SECRET");
        let missing = validate_startup_auth_configuration().unwrap_err();
        assert!(missing.contains("AGENTOS_JWT_SECRET"));
        assert!(missing.contains("HS256"));
        assert!(
            !missing.contains("OIDC"),
            "local HS256 startup must not report a missing secret as OIDC: {missing}"
        );
        let next = startup_auth_failure_next_step(&missing);
        assert!(next.contains("AGENTOS_JWT_SECRET"));
        assert!(
            !next.contains("OIDC"),
            "local HS256 next step must not mention OIDC: {next}"
        );

        std::env::set_var("AGENTOS_JWT_SECRET", DEFAULT_HS256_SECRET);
        assert!(validate_startup_auth_configuration()
            .unwrap_err()
            .contains("non-default"));

        std::env::set_var(
            "AGENTOS_JWT_SECRET",
            "a-test-secret-that-is-not-used-in-production",
        );
        assert!(validate_startup_auth_configuration().is_ok());

        for (name, value) in saved {
            restore_env(name, value);
        }
    }

    #[test]
    fn oidc_startup_requires_complete_https_configuration() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let saved: Vec<_> = [
            "AGENTOS_ENV",
            "AGENTOS_AUTH_MODE",
            "AGENTOS_OIDC_JWKS_URL",
            "AGENTOS_OIDC_ISSUER",
            "AGENTOS_OIDC_AUDIENCE",
        ]
        .into_iter()
        .map(|name| (name, std::env::var_os(name)))
        .collect();
        std::env::set_var("AGENTOS_ENV", "production");
        std::env::set_var("AGENTOS_AUTH_MODE", "oidc");
        std::env::set_var("AGENTOS_OIDC_JWKS_URL", "https://issuer.example.test/jwks");
        std::env::set_var("AGENTOS_OIDC_ISSUER", "https://issuer.example.test");
        std::env::set_var("AGENTOS_OIDC_AUDIENCE", "wild-agent-os");
        assert!(validate_startup_auth_configuration().is_ok());

        std::env::remove_var("AGENTOS_OIDC_AUDIENCE");
        let missing_audience = validate_startup_auth_configuration().unwrap_err();
        assert!(missing_audience.contains("AGENTOS_OIDC_AUDIENCE"));
        let next = startup_auth_failure_next_step(&missing_audience);
        assert!(next.contains("AGENTOS_OIDC_AUDIENCE"));
        assert!(
            !next.contains("AGENTOS_JWT_SECRET"),
            "missing OIDC config must not advise a local JWT secret: {next}"
        );
        assert!(
            !next.contains("quickstart"),
            "missing OIDC config must not send the operator to local quickstart: {next}"
        );

        std::env::set_var("AGENTOS_OIDC_AUDIENCE", "wild-agent-os");
        std::env::set_var("AGENTOS_OIDC_JWKS_URL", "http://localhost/jwks");
        assert!(validate_startup_auth_configuration()
            .unwrap_err()
            .contains("must use HTTPS"));

        for (name, value) in saved {
            restore_env(name, value);
        }
    }

    #[derive(Serialize)]
    struct OidcJwtClaims {
        sub: String,
        tenant_id: String,
        project_id: String,
        roles: Vec<String>,
        iss: String,
        aud: String,
        exp: usize,
    }

    pub(crate) const TEST_RSA_PRIVATE_KEY: &str = "-----BEGIN RSA PRIVATE KEY-----
MIIEowIBAAKCAQEAhURhZoOh6atOtKyK4W56CRODmWSVKPNA6zF96o9G/+WXpfeI
64BASV9IFnad820UY9eHeXmOP6zmJl/emcRBh5i5UKLWXVQ1NrvMBUpF7+HQU9Zr
ulbPsgnhMII1vLMAp6Wdfj+ejj0YzjSrx/peId0S2fOlJg64ENwUzRZm+w01ch2s
1myb5Vci3MPCPDMiygTBRH+ixZeuOjgQUJeTXzwvaHPJviXPFEtZ+72j4ZQ7lDtM
9sQqP9UT+HXTAgeWgWbtrK8bIhkWVPT3CGwQpi/YIc5OSDD0IP7HPBamQw7si4ia
saKypFMstSWwT3fJc0Pl1aPvAjrcPOFIigr2JwIDAQABAoIBACCqpNdsn8U37SiD
fN2KZ5aO9nykt51cl0avkIZtDYHPhQ81MJZNjzSNCw4akFgpnkxk+fvQTIqWNqok
aNu3TDrROGeoKrSg3hRnDzkivibxatAKKMj525pwKodp+4MgO6JcidD3BkYmesyd
A5iW6fkSCDttqkc8Z2kWkXC+M4sJFMU7OlcY8KWQSHtQI+lb2s+uiP0TW53lp4kV
Q8OMcZDzdeEWbLzqQ+wFtlCDOFjk1EXmi23vp+YZ1ssxbNP6pSEDRXnDO2FYOYqh
vF3UwfhNyj1+uPsQMyBdQ/de3SzBouFWm/0GdVi5DRyCvGU3WuW5CdHBbhIAV3Hm
S8pUR60CgYEAvHLeaYcBv1imwz/PYaOEFYhZaG3eh2AWtyUb8oJe0LwhSOViN5Fb
4UIv46JYOq3yqo1SiTT1SRyEKruCkqi4IsZ8OMkqvmGDdinrmHKvNosot0ZLH1ce
KQMa3QzdJftflz87FTB1ZtNIsqCtf8b71HrsT+1yVBaizhJ8FD9SP20CgYEAtQm7
ndH1bVFimSnfYN4KObuOcd8oS4KthcqW5VspiCeSFjDmJhnnpNB+4VB8zIT9At5O
zdY0XGmzVP7D8BDoG2E5V38me4PaBAowRtLZb5kTV6fv24+t3HxX38CZ7XpW95y0
9I8Kub8bWwEWCObT77nZ4CvB5fR0pZ1+14UVy2MCgYEAmRVfI65udvgXEAkn+BMS
20MWDkUiPiqKiWB14XySdVI+X68nKCjG0KgpqutYbOKdfHqtD5SbpTarDuOf4G96
lZVTl/Wi6WDhn/3RytdvCgnlm2xY3i6w63QAQI2QoKghMQZGgqII3OzJ44GvL1t/
e04X5Z3n//MbcfeGIBSIRckCgYAOkZvxlWXkyDnhDYeWagf0oW1TKJw7h2ajb6w5
BN8Qv+53rrO2uTr0/npXc3y3kLQzuOQqmGRaU39FBcOK3DFxkp9ktSzJn9C5poBA
EtPAsVbnJPKefq+FINSJgxxgCgpZntjJHYHFdOWkqy+0w66mihRIf/z4nnWMpmIA
wgsA9QKBgBMCSFjZWXNyoglccresoPzUcahcofydurIOHoaWzelJaafNiGDYXqW3
vX/Fd5UxB4QtKVYIN7dTj+xzNCeotUwPJCx22JnqC40gUiQ2qZtyF9LQTSZuATUQ
rOaa4PuObG218MVBl8eR9G5Ni7YF7jSktxKJi14QJr2E00x2h4Ih
-----END RSA PRIVATE KEY-----";
    pub(crate) const TEST_RSA_N: &str = "hURhZoOh6atOtKyK4W56CRODmWSVKPNA6zF96o9G_-WXpfeI64BASV9IFnad820UY9eHeXmOP6zmJl_emcRBh5i5UKLWXVQ1NrvMBUpF7-HQU9ZrulbPsgnhMII1vLMAp6Wdfj-ejj0YzjSrx_peId0S2fOlJg64ENwUzRZm-w01ch2s1myb5Vci3MPCPDMiygTBRH-ixZeuOjgQUJeTXzwvaHPJviXPFEtZ-72j4ZQ7lDtM9sQqP9UT-HXTAgeWgWbtrK8bIhkWVPT3CGwQpi_YIc5OSDD0IP7HPBamQw7si4iasaKypFMstSWwT3fJc0Pl1aPvAjrcPOFIigr2Jw";

    #[tokio::test]
    async fn oidc_jwks_verifies_claims_and_fails_closed_for_invalid_claims() {
        use axum::{routing::get, Json, Router};
        use serde_json::json;

        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let jwks = json!({"keys": [{
            "kty": "RSA", "kid": "test-rsa", "use": "sig", "alg": "RS256",
            "n": TEST_RSA_N, "e": "AQAB"
        }]});
        let app = Router::new().route(
            "/jwks",
            get(move || {
                let jwks = jwks.clone();
                async move { Json(jwks) }
            }),
        );
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let saved: Vec<_> = [
            "AGENTOS_ENV",
            "AGENTOS_AUTH_MODE",
            "AGENTOS_OIDC_JWKS_URL",
            "AGENTOS_OIDC_ISSUER",
            "AGENTOS_OIDC_AUDIENCE",
        ]
        .into_iter()
        .map(|name| (name, std::env::var_os(name)))
        .collect();
        std::env::remove_var("AGENTOS_ENV");
        std::env::set_var("AGENTOS_AUTH_MODE", "oidc");
        std::env::set_var("AGENTOS_OIDC_JWKS_URL", format!("http://{address}/jwks"));
        std::env::set_var("AGENTOS_OIDC_ISSUER", "https://issuer.example.test");
        std::env::set_var("AGENTOS_OIDC_AUDIENCE", "wild-agent-os");

        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some("test-rsa".to_string());
        let token = encode(
            &header,
            &OidcJwtClaims {
                sub: "service".to_string(),
                tenant_id: "acme".to_string(),
                project_id: "research_1".to_string(),
                roles: vec!["DA".to_string()],
                iss: "https://issuer.example.test".to_string(),
                aud: "wild-agent-os".to_string(),
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_rsa_pem(TEST_RSA_PRIVATE_KEY.as_bytes()).unwrap(),
        )
        .unwrap();
        let identity = verify_jwt(&token).await.expect("valid OIDC token");
        assert_eq!(identity.tenant_id, "acme");
        assert_eq!(
            identity.isolation_claims().unwrap().project_id(),
            "research_1"
        );
        assert_eq!(
            identity.isolation_claims().unwrap().actor_id(),
            "service",
            "the verified OIDC subject must become the isolation actor"
        );
        assert_eq!(
            identity.isolation_claims().unwrap().graph_iri().unwrap(),
            "graph://acme/research_1"
        );

        let wrong_audience = encode(
            &header,
            &OidcJwtClaims {
                sub: "service".to_string(),
                tenant_id: "acme".to_string(),
                project_id: "research_1".to_string(),
                roles: vec![],
                iss: "https://issuer.example.test".to_string(),
                aud: "another-service".to_string(),
                exp: (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_rsa_pem(TEST_RSA_PRIVATE_KEY.as_bytes()).unwrap(),
        )
        .unwrap();
        assert!(
            verify_jwt(&wrong_audience).await.is_none(),
            "a wrong OIDC audience must not mint claims"
        );

        let expired = encode(
            &header,
            &OidcJwtClaims {
                sub: "service".to_string(),
                tenant_id: "acme".to_string(),
                project_id: "research_1".to_string(),
                roles: vec![],
                iss: "https://issuer.example.test".to_string(),
                aud: "wild-agent-os".to_string(),
                exp: (jiff::Timestamp::now() - jiff::SignedDuration::from_hours(1)).as_second()
                    as usize,
            },
            &EncodingKey::from_rsa_pem(TEST_RSA_PRIVATE_KEY.as_bytes()).unwrap(),
        )
        .unwrap();
        assert!(
            verify_jwt(&expired).await.is_none(),
            "an expired OIDC token must not mint claims"
        );

        let missing_tenant = encode(
            &header,
            &json!({
                "sub": "service",
                "project_id": "research_1",
                "roles": [],
                "iss": "https://issuer.example.test",
                "aud": "wild-agent-os",
                "exp": (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second(),
            }),
            &EncodingKey::from_rsa_pem(TEST_RSA_PRIVATE_KEY.as_bytes()).unwrap(),
        )
        .unwrap();
        assert!(
            verify_jwt(&missing_tenant).await.is_none(),
            "an OIDC token without tenant_id must not mint claims"
        );

        std::env::set_var("AGENTOS_OIDC_ISSUER", "https://other-issuer.example.test");
        assert!(
            verify_jwt(&token).await.is_none(),
            "an invalid OIDC issuer must not mint claims"
        );

        server.abort();
        for (name, value) in saved {
            restore_env(name, value);
        }
    }

    fn restore_strict_mode(previous: Option<std::ffi::OsString>) {
        restore_env("AGENTOS_AUTH_STRICT", previous);
    }

    fn restore_env(name: &str, previous: Option<std::ffi::OsString>) {
        if let Some(value) = previous {
            std::env::set_var(name, value);
        } else {
            std::env::remove_var(name);
        }
    }
}
