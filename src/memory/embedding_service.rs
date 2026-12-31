use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use serde::Deserialize;
use tracing::{info, warn};

const DEFAULT_VEC_SIZE: usize = 128;

/// Trait for embedding text into vectors.
#[async_trait]
pub trait EmbeddingService: Send + Sync {
    async fn embed(&self, text: &str) -> Result<Vec<f32>, String>;
    fn dimension(&self) -> usize;

    /// Stable provider identifier for health/status panels ("ollama" | "oneapi" | "fallback").
    fn provider(&self) -> &'static str {
        "unknown"
    }

    /// Lightweight connectivity probe. `Err` means the remote embedding backend is unreachable
    /// and semantic search will silently degrade to the local fallback.
    async fn health_check(&self) -> Result<(), String> {
        Ok(())
    }
}

pub struct OneApiEmbeddingService {
    client: reqwest::Client,
    api_url: String,
    api_key: String,
    model: String,
    dimension: usize,
}

#[derive(Deserialize)]
struct EmbeddingResponse {
    data: Vec<EmbeddingData>,
}

#[derive(Deserialize)]
struct EmbeddingData {
    embedding: Vec<f32>,
}

impl OneApiEmbeddingService {
    pub fn new(api_url: &str, api_key: &str, model: &str, dimension: usize) -> Self {
        Self {
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("embedding HTTP client"),
            api_url: api_url.to_string(),
            api_key: api_key.to_string(),
            model: model.to_string(),
            dimension,
        }
    }
}

#[async_trait]
impl EmbeddingService for OneApiEmbeddingService {
    async fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
        let url = format!(
            "{}/v1/embeddings",
            crate::config::settings::normalize_api_base(&self.api_url)
        );
        let body = serde_json::json!({
            "model": self.model,
            "input": text
        });
        let resp = self
            .client
            .post(&url)
            .header("Authorization", format!("Bearer {}", self.api_key))
            .header("Content-Type", "application/json")
            .json(&body)
            .send()
            .await
            .map_err(|e| format!("Embedding request failed: {}", e))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(format!(
                "Embedding API returned error: {} - {}",
                status, body
            ));
        }
        let result: EmbeddingResponse = resp
            .json()
            .await
            .map_err(|e| format!("Embedding response parse failed: {}", e))?;
        result
            .data
            .into_iter()
            .next()
            .map(|d| d.embedding)
            .ok_or_else(|| "No data in Embedding response".to_string())
    }

    fn dimension(&self) -> usize {
        self.dimension
    }

    fn provider(&self) -> &'static str {
        "oneapi"
    }

    async fn health_check(&self) -> Result<(), String> {
        let url = format!(
            "{}/v1/models",
            crate::config::settings::normalize_api_base(&self.api_url)
        );
        let resp = self
            .client
            .get(&url)
            .header("Authorization", format!("Bearer {}", self.api_key))
            .send()
            .await
            .map_err(|e| format!("OneAPI health check failed: {}", e))?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(format!(
                "OneAPI health check returned status {}",
                resp.status()
            ))
        }
    }
}

pub struct FallbackEmbeddingService {
    dimension: usize,
}

/// Represents an invalid non-fallback provider configuration. It preserves the
/// configured dimension but rejects every operation instead of silently
/// returning local hash embeddings.
pub struct UnavailableEmbeddingService {
    dimension: usize,
}

impl UnavailableEmbeddingService {
    pub fn new(dimension: usize) -> Self {
        Self { dimension }
    }
}

#[async_trait]
impl EmbeddingService for UnavailableEmbeddingService {
    async fn embed(&self, _text: &str) -> Result<Vec<f32>, String> {
        Err("embedding provider configuration unavailable".into())
    }

    fn dimension(&self) -> usize {
        self.dimension
    }

    fn provider(&self) -> &'static str {
        "unavailable"
    }

    async fn health_check(&self) -> Result<(), String> {
        Err("embedding provider configuration unavailable".into())
    }
}

impl FallbackEmbeddingService {
    pub fn new() -> Self {
        Self {
            dimension: DEFAULT_VEC_SIZE,
        }
    }

    pub fn with_dimension(dimension: usize) -> Self {
        Self { dimension }
    }

    pub fn embed_fallback(&self, text: &str) -> Vec<f32> {
        let dim = self.dimension;
        let mut v = vec![0.0f32; dim];
        for word in text.split_whitespace() {
            v[(fnv_hash(word) % dim as u64) as usize] += 1.0;
        }
        let mag: f32 = v.iter().map(|x| x * x).sum::<f32>().sqrt();
        if mag > 0.0 {
            for x in &mut v {
                *x /= mag;
            }
        }
        v
    }
}

impl Default for FallbackEmbeddingService {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl EmbeddingService for FallbackEmbeddingService {
    async fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
        Ok(self.embed_fallback(text))
    }

    fn dimension(&self) -> usize {
        self.dimension
    }

    fn provider(&self) -> &'static str {
        "fallback"
    }
}

pub struct OllamaEmbeddingService {
    client: reqwest::Client,
    base_url: String,
    model: String,
    dimension: usize,
}

#[derive(Deserialize)]
struct OllamaEmbedResponse {
    embeddings: Vec<Vec<f32>>,
}

impl OllamaEmbeddingService {
    pub fn new(base_url: &str, model: &str, dimension: usize, timeout_secs: u64) -> Self {
        Self {
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(timeout_secs))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap_or_default(),
            base_url: base_url.trim_end_matches('/').to_string(),
            model: model.to_string(),
            dimension,
        }
    }
}

#[async_trait]
impl EmbeddingService for OllamaEmbeddingService {
    async fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
        let url = format!("{}/api/embed", self.base_url);
        let body = serde_json::json!({
            "model": self.model,
            "input": text
        });
        let resp = self
            .client
            .post(&url)
            .header("Content-Type", "application/json")
            .json(&body)
            .send()
            .await
            .map_err(|e| format!("Ollama Embedding request failed: {}", e))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(format!(
                "Ollama Embedding API returned error: {} - {}",
                status, body
            ));
        }

        let result: OllamaEmbedResponse = resp
            .json()
            .await
            .map_err(|e| format!("Ollama Embedding response parse failed: {}", e))?;

        result
            .embeddings
            .into_iter()
            .next()
            .ok_or_else(|| "No embeddings data in Ollama Embedding response".to_string())
    }

    fn dimension(&self) -> usize {
        self.dimension
    }

    fn provider(&self) -> &'static str {
        "ollama"
    }

    async fn health_check(&self) -> Result<(), String> {
        let url = format!("{}/api/tags", self.base_url);
        let resp = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("Ollama health check failed: {}", e))?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(format!(
                "Ollama health check returned status {}",
                resp.status()
            ))
        }
    }
}

pub fn create_embedding_service_from_config(
    config: &crate::config::settings::EmbeddingSettings,
    timeout_secs: u64,
) -> Arc<dyn EmbeddingService> {
    if !config.enabled || config.provider == "fallback" {
        info!("Using explicit Fallback Embedding service");
        return Arc::new(FallbackEmbeddingService::with_dimension(
            config.fallback.dimension,
        ));
    }

    match config.provider.as_str() {
        "ollama" => {
            info!(
                url = %config.ollama.base_url,
                model = %config.ollama.model,
                dim = config.ollama.dimension,
                "Using Ollama Embedding service"
            );
            Arc::new(OllamaEmbeddingService::new(
                &config.ollama.base_url,
                &config.ollama.model,
                config.ollama.dimension,
                timeout_secs,
            ))
        }
        "oneapi" => {
            if config.oneapi.base_url.is_empty() || config.oneapi.api_key.is_empty() {
                warn!("OneAPI Embedding config incomplete; rejecting embedding operations");
                return Arc::new(UnavailableEmbeddingService::new(config.oneapi.dimension));
            }
            info!(
                url = %config.oneapi.base_url,
                model = %config.oneapi.model,
                dim = config.oneapi.dimension,
                "Using OneAPI Embedding service"
            );
            Arc::new(OneApiEmbeddingService::new(
                &config.oneapi.base_url,
                &config.oneapi.api_key,
                &config.oneapi.model,
                config.oneapi.dimension,
            ))
        }
        "" => Arc::new(UnavailableEmbeddingService::new(config.fallback.dimension)),
        other => {
            warn!(
                provider = other,
                "Unknown Embedding provider; rejecting embedding operations"
            );
            Arc::new(UnavailableEmbeddingService::new(config.fallback.dimension))
        }
    }
}

static EMBEDDING_DEGRADED: AtomicBool = AtomicBool::new(false);
static EMBEDDING_CHECKED: AtomicBool = AtomicBool::new(false);
static EMBEDDING_PROVIDER: std::sync::Mutex<&'static str> = std::sync::Mutex::new("unknown");
static EMBEDDING_SERVICE: std::sync::Mutex<Option<Arc<dyn EmbeddingService>>> =
    std::sync::Mutex::new(None);
static EMBEDDING_PROBED_AT_MS: AtomicU64 = AtomicU64::new(0);
static EMBEDDING_GENERATION: AtomicU64 = AtomicU64::new(0);
static EMBEDDING_WRITE: std::sync::Mutex<()> = std::sync::Mutex::new(());
static EMBEDDING_PROBE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// How long a readiness probe result is reused before `/ready` probes again.
const EMBEDDING_PROBE_CACHE: Duration = Duration::from_secs(5);
/// Upper bound for one remote embedding health probe.
const EMBEDDING_PROBE_TIMEOUT: Duration = Duration::from_secs(3);

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

fn remember_embedding_service(service: Arc<dyn EmbeddingService>) -> u64 {
    let _write = EMBEDDING_WRITE
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    *EMBEDDING_SERVICE
        .lock()
        .unwrap_or_else(|error| error.into_inner()) = Some(service);
    EMBEDDING_GENERATION.fetch_add(1, Ordering::SeqCst) + 1
}

fn current_embedding_service() -> Option<(Arc<dyn EmbeddingService>, u64)> {
    let _write = EMBEDDING_WRITE
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let service = EMBEDDING_SERVICE
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone()?;
    Some((service, EMBEDDING_GENERATION.load(Ordering::SeqCst)))
}

fn cache_is_fresh() -> bool {
    let probed_at = EMBEDDING_PROBED_AT_MS.load(Ordering::Relaxed);
    probed_at != 0 && now_ms().saturating_sub(probed_at) < EMBEDDING_PROBE_CACHE.as_millis() as u64
}

/// Write a probe result only when `generation` is still the active service.
fn record_embedding_health_if_current(generation: u64, provider: &'static str, ok: bool) {
    let _write = EMBEDDING_WRITE
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    if EMBEDDING_GENERATION.load(Ordering::SeqCst) != generation {
        return;
    }
    record_embedding_health(provider, ok);
}

/// Record a health-probe result for Admin / TUI status panels (no secrets).
pub fn record_embedding_health(provider: &'static str, ok: bool) {
    *EMBEDDING_PROVIDER
        .lock()
        .unwrap_or_else(|error| error.into_inner()) = provider;
    EMBEDDING_CHECKED.store(true, Ordering::Relaxed);
    EMBEDDING_DEGRADED.store(!ok, Ordering::Relaxed);
    EMBEDDING_PROBED_AT_MS.store(now_ms(), Ordering::Relaxed);
}

/// Probe a service created by the server and record the result.
///
/// `UnavailableEmbeddingService` is always degraded. Fallback is a local
/// service and records healthy. Remote providers are probed with a timeout.
/// The probe runs on its own thread so this can be called from the
/// synchronous server constructor, including from inside a Tokio runtime.
pub fn record_created_embedding_health(service: Arc<dyn EmbeddingService>) {
    let generation = remember_embedding_service(service.clone());
    let provider = service.provider();
    if provider == "unavailable" {
        record_embedding_health_if_current(generation, provider, false);
        return;
    }
    if provider == "fallback" {
        record_embedding_health_if_current(generation, provider, true);
        return;
    }
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let ok = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .ok()
            .map(|runtime| {
                runtime.block_on(async {
                    matches!(
                        tokio::time::timeout(EMBEDDING_PROBE_TIMEOUT, service.health_check()).await,
                        Ok(Ok(()))
                    )
                })
            })
            .unwrap_or(false);
        let _ = tx.send(ok);
    });
    let ok = rx
        .recv_timeout(std::time::Duration::from_secs(4))
        .unwrap_or(false);
    record_embedding_health_if_current(generation, provider, ok);
}

/// Re-probe the active embedding service when the cached result is older than
/// [`EMBEDDING_PROBE_CACHE`]. Concurrent callers share one in-flight probe.
/// A result is discarded when hot reload has already replaced the service.
pub async fn refresh_embedding_health_if_stale() {
    if cache_is_fresh() {
        return;
    }
    let _probe = EMBEDDING_PROBE.lock().await;
    if cache_is_fresh() {
        return;
    }
    let Some((service, generation)) = current_embedding_service() else {
        return;
    };
    let provider = service.provider();
    if provider == "unavailable" {
        record_embedding_health_if_current(generation, provider, false);
        return;
    }
    if provider == "fallback" {
        record_embedding_health_if_current(generation, provider, true);
        return;
    }
    let ok = matches!(
        tokio::time::timeout(EMBEDDING_PROBE_TIMEOUT, service.health_check()).await,
        Ok(Ok(()))
    );
    record_embedding_health_if_current(generation, provider, ok);
}

/// Test helper: make the next readiness refresh probe again.
#[cfg(test)]
pub fn expire_embedding_probe_cache_for_test() {
    EMBEDDING_PROBED_AT_MS.store(0, Ordering::Relaxed);
}

/// Cheap Admin snapshot of embedding health.
pub fn embedding_health_snapshot() -> serde_json::Value {
    let provider = *EMBEDDING_PROVIDER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    serde_json::json!({
        "provider": provider,
        "checked": EMBEDDING_CHECKED.load(Ordering::Relaxed),
        "degraded": EMBEDDING_DEGRADED.load(Ordering::Relaxed),
    })
}

fn fnv_hash(s: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in s.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fallback_embed() {
        let svc = FallbackEmbeddingService::new();
        let v = svc.embed_fallback("hello world");
        assert_eq!(v.len(), DEFAULT_VEC_SIZE);
        assert!(v.iter().any(|x| *x > 0.0));
    }

    #[test]
    fn test_fallback_embed_custom_dimension() {
        let svc = FallbackEmbeddingService::with_dimension(256);
        let v = svc.embed_fallback("hello world");
        assert_eq!(v.len(), 256);
        assert!(v.iter().any(|x| *x > 0.0));
    }

    #[tokio::test]
    async fn test_fallback_embedding_service_trait() {
        let svc = FallbackEmbeddingService::new();
        let v = svc.embed("hello world").await.unwrap();
        assert_eq!(v.len(), DEFAULT_VEC_SIZE);
        assert!(v.iter().any(|x| *x > 0.0));
    }

    #[test]
    fn test_fnv() {
        assert_eq!(fnv_hash("a"), fnv_hash("a"));
        assert_ne!(fnv_hash("a"), fnv_hash("b"));
    }

    #[tokio::test]
    async fn fallback_health_check_ok() {
        let svc = FallbackEmbeddingService::new();
        assert_eq!(svc.provider(), "fallback");
        assert!(svc.health_check().await.is_ok());
    }

    #[tokio::test]
    async fn oneapi_embedding_client_does_not_follow_redirects() {
        let hits = Arc::new(AtomicBool::new(false));
        let hits_clone = hits.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = axum::Router::new()
            .route(
                "/v1/models",
                axum::routing::get(|| async { axum::response::Redirect::temporary("/followed") }),
            )
            .route(
                "/followed",
                axum::routing::get(move || {
                    let hits_clone = hits_clone.clone();
                    async move {
                        hits_clone.store(true, Ordering::SeqCst);
                        "followed"
                    }
                }),
            );
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let service =
            OneApiEmbeddingService::new(&format!("http://{address}"), "test-key", "embed-test", 3);
        assert!(service.health_check().await.is_err());
        assert!(!hits.load(Ordering::SeqCst));
    }

    struct CountingEmbed {
        probes: Arc<std::sync::atomic::AtomicUsize>,
        delay: Duration,
        ok: bool,
    }

    #[async_trait]
    impl EmbeddingService for CountingEmbed {
        async fn embed(&self, _text: &str) -> Result<Vec<f32>, String> {
            Ok(vec![0.0; 4])
        }

        fn dimension(&self) -> usize {
            4
        }

        fn provider(&self) -> &'static str {
            "ollama"
        }

        async fn health_check(&self) -> Result<(), String> {
            self.probes.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(self.delay).await;
            if self.ok {
                Ok(())
            } else {
                Err("unreachable".into())
            }
        }
    }

    #[tokio::test]
    async fn concurrent_stale_refreshes_share_one_probe() {
        let _guard = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let probes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let service = Arc::new(CountingEmbed {
            probes: probes.clone(),
            delay: Duration::from_millis(80),
            ok: true,
        });
        record_created_embedding_health(service);
        assert_eq!(probes.load(Ordering::SeqCst), 1);
        expire_embedding_probe_cache_for_test();

        let refreshes = (0..8).map(|_| refresh_embedding_health_if_stale());
        futures::future::join_all(refreshes).await;

        assert_eq!(probes.load(Ordering::SeqCst), 2);
        let snapshot = embedding_health_snapshot();
        assert_eq!(snapshot["checked"], true);
        assert_eq!(snapshot["degraded"], false);
        assert_eq!(snapshot["provider"], "ollama");
    }

    #[tokio::test]
    async fn stale_probe_does_not_overwrite_a_replaced_service() {
        let _guard = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let probes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let old = Arc::new(CountingEmbed {
            probes,
            delay: Duration::from_millis(200),
            ok: false,
        });
        record_created_embedding_health(old);
        expire_embedding_probe_cache_for_test();

        let refresh = tokio::spawn(refresh_embedding_health_if_stale());
        tokio::time::sleep(Duration::from_millis(40)).await;
        record_created_embedding_health(Arc::new(FallbackEmbeddingService::new()));
        refresh.await.unwrap();

        let snapshot = embedding_health_snapshot();
        assert_eq!(snapshot["provider"], "fallback");
        assert_eq!(snapshot["checked"], true);
        assert_eq!(snapshot["degraded"], false);
    }
}
