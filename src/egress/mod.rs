//! Outbound HTTP egress policy for caller-influenced URLs.
//!
//! Deny-by-default in strict or production mode: an origin must be listed in
//! `AGENTOS_EGRESS_ALLOWED_ORIGINS`. In local development, public addresses
//! are allowed and private/loopback addresses are refused unless the origin
//! is listed. Link-local, metadata, unspecified, multicast, and broadcast
//! addresses are never allowed.
//!
//! The host is resolved once, every answer is checked, and the client is
//! pinned to those addresses with proxies disabled. Redirects are not
//! followed.

use std::{
    future::Future,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    pin::Pin,
    time::Duration,
};

use ipnet::IpNet;

/// Comma-separated exact origins, e.g. `https://docs.example,http://127.0.0.1:9`.
pub const EGRESS_ALLOWED_ORIGINS_ENV: &str = "AGENTOS_EGRESS_ALLOWED_ORIGINS";

const DNS_TIMEOUT: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Why a target was refused. Never carries the URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EgressError {
    NotAllowed,
    Unresolved,
}

impl std::fmt::Display for EgressError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotAllowed => write!(f, "outbound destination is not allowed"),
            Self::Unresolved => write!(f, "outbound destination did not resolve"),
        }
    }
}

/// A vetted target: host plus the addresses the client is pinned to.
#[derive(Debug, Clone)]
pub struct VettedTarget {
    pub host: String,
    pub addresses: Vec<SocketAddr>,
    pub url: reqwest::Url,
}

/// Resolver used by [`vet_url_with`]. Tests inject a fake to model rebinding.
pub trait EgressResolver: Send + Sync {
    fn resolve<'a>(
        &'a self,
        host: &'a str,
        port: u16,
    ) -> Pin<Box<dyn Future<Output = std::io::Result<Vec<SocketAddr>>> + Send + 'a>>;
}

struct SystemResolver;

impl EgressResolver for SystemResolver {
    fn resolve<'a>(
        &'a self,
        host: &'a str,
        port: u16,
    ) -> Pin<Box<dyn Future<Output = std::io::Result<Vec<SocketAddr>>> + Send + 'a>> {
        Box::pin(async move { Ok(tokio::net::lookup_host((host, port)).await?.collect()) })
    }
}

fn origin_of(url: &reqwest::Url) -> Option<String> {
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return None;
    }
    Some(url.origin().ascii_serialization())
}

fn strict_egress() -> bool {
    std::env::var("AGENTOS_AUTH_STRICT").as_deref() == Ok("true")
        || std::env::var("AGENTOS_ENV").as_deref() == Ok("production")
}

/// `None` when unset or blank. An invalid entry yields an empty set (deny all).
pub fn configured_allowed_origins() -> Option<std::collections::HashSet<String>> {
    let configured = std::env::var(EGRESS_ALLOWED_ORIGINS_ENV).ok()?;
    if configured.trim().is_empty() {
        return None;
    }
    let mut origins = std::collections::HashSet::new();
    for entry in configured
        .split(',')
        .map(str::trim)
        .filter(|e| !e.is_empty())
    {
        match reqwest::Url::parse(entry).ok().as_ref().and_then(origin_of) {
            Some(origin) => {
                origins.insert(origin);
            }
            None => return Some(std::collections::HashSet::new()),
        }
    }
    Some(origins)
}

/// True when `ip` is never a usable destination.
pub fn never_permitted_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, _, _] = ip.octets();
            a == 0
                || a == 169 && b == 254
                || (224..240).contains(&a)
                || ip.is_broadcast()
                || ip == Ipv4Addr::new(100, 100, 100, 200)
        }
        IpAddr::V6(ip) => {
            let first = ip.segments()[0];
            ip.is_unspecified()
                || first & 0xff00 == 0xff00
                || first & 0xffc0 == 0xfe80
                || ip == Ipv6Addr::new(0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x254)
                || embedded_ipv4(ip).is_some_and(|v4| never_permitted_ip(IpAddr::V4(v4)))
        }
    }
}

/// True when `ip` is private, loopback, CGNAT, documentation, or otherwise
/// not a public destination.
pub fn blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            a == 0
                || a == 10
                || a == 127
                || a == 169 && b == 254
                || a == 172 && (16..=31).contains(&b)
                || a == 192 && (b == 168 || b == 0 && c == 0)
                || a == 100 && (64..=127).contains(&b)
                || a == 198 && (18..=19).contains(&b)
                || a >= 224
                || matches!(
                    ip.octets(),
                    [192, 0, 2, _] | [198, 51, 100, _] | [203, 0, 113, _]
                )
        }
        IpAddr::V6(ip) => {
            if ip.is_unspecified() || ip.is_loopback() {
                return true;
            }
            if let Some(v4) = embedded_ipv4(ip) {
                return blocked_ip(IpAddr::V4(v4));
            }
            if ip.segments()[..2] == [0x2001, 0x0db8] {
                return true;
            }
            let first = ip.segments()[0];
            first & 0xffc0 == 0xfe80 || first & 0xfe00 == 0xfc00 || first & 0xff00 == 0xff00
        }
    }
}

fn embedded_ipv4(ip: Ipv6Addr) -> Option<Ipv4Addr> {
    if ip.is_loopback() || ip.is_unspecified() {
        return None;
    }
    if let Some(v4) = ip.to_ipv4() {
        return Some(v4);
    }
    let segments = ip.segments();
    if segments[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
        let [_, _, _, _, _, _, _, _, _, _, _, _, a, b, c, d] = ip.octets();
        return Some(Ipv4Addr::new(a, b, c, d));
    }
    None
}

fn local_development_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, _, _] = ip.octets();
            a == 127 || a == 10 || a == 172 && (16..=31).contains(&b) || a == 192 && b == 168
        }
        IpAddr::V6(ip) => {
            ip.is_loopback()
                || embedded_ipv4(ip).is_some_and(|v4| local_development_ip(IpAddr::V4(v4)))
                || ip.segments()[0] & 0xfe00 == 0xfc00
        }
    }
}

fn ip_in_cidr(ip: IpAddr, cidr: &IpNet) -> bool {
    cidr.contains(&ip)
        || matches!((ip, cidr), (IpAddr::V6(v6), IpNet::V4(v4)) if embedded_ipv4(v6).is_some_and(|ip| v4.contains(&ip)))
}

/// Vet `url` with the system resolver.
pub async fn vet_url(url: &str) -> Result<VettedTarget, EgressError> {
    vet_url_with(url, &SystemResolver, &[]).await
}

/// Vet `url` with an injected resolver and optional private CIDR exceptions.
pub async fn vet_url_with(
    url: &str,
    resolver: &dyn EgressResolver,
    private_cidrs: &[IpNet],
) -> Result<VettedTarget, EgressError> {
    let parsed = reqwest::Url::parse(url).map_err(|_| EgressError::NotAllowed)?;
    let origin = origin_of(&parsed).ok_or(EgressError::NotAllowed)?;
    let allowed = configured_allowed_origins();
    let origin_listed = match &allowed {
        Some(origins) if origins.contains(&origin) => true,
        Some(_) => return Err(EgressError::NotAllowed),
        None if strict_egress() => return Err(EgressError::NotAllowed),
        None => false,
    };
    if strict_egress() && allowed.is_none() {
        return Err(EgressError::NotAllowed);
    }
    let host = parsed
        .host_str()
        .ok_or(EgressError::NotAllowed)?
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    let port = parsed
        .port_or_known_default()
        .ok_or(EgressError::NotAllowed)?;
    let literal = host.parse::<IpAddr>().ok();
    let addresses = if let Some(ip) = literal {
        vec![SocketAddr::new(ip, port)]
    } else {
        tokio::time::timeout(DNS_TIMEOUT, resolver.resolve(&host, port))
            .await
            .map_err(|_| EgressError::Unresolved)?
            .map_err(|_| EgressError::Unresolved)?
    };
    if addresses.is_empty() {
        return Err(EgressError::Unresolved);
    }
    let permits_blocked = |ip: IpAddr| {
        origin_listed
            || if literal.is_some() {
                allowed.is_none() && !strict_egress() && local_development_ip(ip)
            } else {
                private_cidrs.iter().any(|cidr| ip_in_cidr(ip, cidr))
            }
    };
    if addresses.iter().any(|address| {
        let ip = address.ip();
        address.port() != port || never_permitted_ip(ip) || blocked_ip(ip) && !permits_blocked(ip)
    }) {
        return Err(EgressError::NotAllowed);
    }
    Ok(VettedTarget {
        host,
        addresses,
        url: parsed,
    })
}

/// HTTP client pinned to the vetted addresses: no proxy, no redirects.
pub fn pinned_client(
    target: &VettedTarget,
    timeout_seconds: u64,
) -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(Duration::from_secs(timeout_seconds.clamp(1, 60)))
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .resolve_to_addrs(&target.host, &target.addresses)
        .build()
}

/// GET `url` after vetting. Redirect responses are errors.
pub async fn get_vetted(url: &str, timeout_seconds: u64) -> Result<reqwest::Response, String> {
    let target = vet_url(url).await.map_err(|error| error.to_string())?;
    let client = pinned_client(&target, timeout_seconds).map_err(|error| error.to_string())?;
    let response = client
        .get(target.url.clone())
        .send()
        .await
        .map_err(|error| error.to_string())?;
    if response.status().is_redirection() {
        return Err("outbound destination returned a redirect".to_string());
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    fn with_env<T>(pairs: &[(&str, Option<&str>)], body: impl FnOnce() -> T) -> T {
        let _guard = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let saved: Vec<_> = pairs
            .iter()
            .map(|(name, _)| (*name, std::env::var_os(name)))
            .collect();
        for (name, value) in pairs {
            match value {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }
        let out = body();
        for (name, value) in saved {
            match value {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }
        out
    }

    struct StaticResolver {
        answers: Vec<SocketAddr>,
        calls: AtomicUsize,
    }

    impl EgressResolver for StaticResolver {
        fn resolve<'a>(
            &'a self,
            _host: &'a str,
            _port: u16,
        ) -> Pin<Box<dyn Future<Output = std::io::Result<Vec<SocketAddr>>> + Send + 'a>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let answers = self.answers.clone();
            Box::pin(async move { Ok(answers) })
        }
    }

    #[test]
    fn strict_mode_denies_when_allowlist_is_unset() {
        with_env(
            &[
                ("AGENTOS_AUTH_STRICT", Some("true")),
                ("AGENTOS_ENV", None),
                (EGRESS_ALLOWED_ORIGINS_ENV, None),
            ],
            || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let err = runtime
                    .block_on(vet_url("https://example.com/"))
                    .unwrap_err();
                assert_eq!(err, EgressError::NotAllowed);
            },
        );
    }

    #[test]
    fn loopback_literal_is_denied_unless_allowlisted() {
        with_env(
            &[
                ("AGENTOS_AUTH_STRICT", None),
                ("AGENTOS_ENV", None),
                (EGRESS_ALLOWED_ORIGINS_ENV, None),
            ],
            || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                // Local development permits loopback literals so fixture
                // servers keep working; metadata stays blocked.
                let metadata = runtime.block_on(vet_url("http://169.254.169.254/latest"));
                assert_eq!(metadata.unwrap_err(), EgressError::NotAllowed);
                assert!(runtime.block_on(vet_url("http://127.0.0.1:9/")).is_ok());
            },
        );
        with_env(
            &[
                ("AGENTOS_AUTH_STRICT", Some("true")),
                ("AGENTOS_ENV", None),
                (EGRESS_ALLOWED_ORIGINS_ENV, None),
            ],
            || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                assert_eq!(
                    runtime
                        .block_on(vet_url("http://127.0.0.1:9/"))
                        .unwrap_err(),
                    EgressError::NotAllowed
                );
            },
        );
        with_env(
            &[
                ("AGENTOS_AUTH_STRICT", Some("true")),
                ("AGENTOS_ENV", None),
                (EGRESS_ALLOWED_ORIGINS_ENV, Some("http://127.0.0.1:9")),
            ],
            || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                assert!(runtime.block_on(vet_url("http://127.0.0.1:9/")).is_ok());
            },
        );
    }

    #[test]
    fn production_and_unlisted_origins_are_denied() {
        with_env(
            &[
                ("AGENTOS_AUTH_STRICT", None),
                ("AGENTOS_ENV", Some("production")),
                (EGRESS_ALLOWED_ORIGINS_ENV, None),
            ],
            || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                assert_eq!(
                    runtime
                        .block_on(vet_url("https://example.com/"))
                        .unwrap_err(),
                    EgressError::NotAllowed
                );
            },
        );
        with_env(
            &[
                ("AGENTOS_AUTH_STRICT", Some("true")),
                ("AGENTOS_ENV", None),
                (EGRESS_ALLOWED_ORIGINS_ENV, Some("https://allowed.example")),
            ],
            || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                assert_eq!(
                    runtime
                        .block_on(vet_url("https://other.example/"))
                        .unwrap_err(),
                    EgressError::NotAllowed
                );
            },
        );
    }

    #[test]
    fn dns_rebinding_mixed_answers_are_refused() {
        with_env(
            &[
                ("AGENTOS_AUTH_STRICT", None),
                ("AGENTOS_ENV", None),
                (EGRESS_ALLOWED_ORIGINS_ENV, None),
            ],
            || {
                let resolver = StaticResolver {
                    answers: vec![
                        "1.1.1.1:443".parse().unwrap(),
                        "127.0.0.1:443".parse().unwrap(),
                    ],
                    calls: AtomicUsize::new(0),
                };
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let err = runtime
                    .block_on(vet_url_with("https://public.example/", &resolver, &[]))
                    .unwrap_err();
                assert_eq!(err, EgressError::NotAllowed);
                assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
            },
        );
    }

    #[test]
    fn hostname_resolving_only_to_loopback_is_refused() {
        with_env(
            &[
                ("AGENTOS_AUTH_STRICT", None),
                ("AGENTOS_ENV", None),
                (EGRESS_ALLOWED_ORIGINS_ENV, None),
            ],
            || {
                let resolver = StaticResolver {
                    answers: vec!["127.0.0.1:80".parse().unwrap()],
                    calls: AtomicUsize::new(0),
                };
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let err = runtime
                    .block_on(vet_url_with("http://rebind.example/", &resolver, &[]))
                    .unwrap_err();
                assert_eq!(err, EgressError::NotAllowed);
            },
        );
    }

    #[tokio::test]
    async fn redirect_is_not_followed() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = hits.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let target = format!("http://{addr}/secret");
        let app = axum::Router::new()
            .route(
                "/start",
                axum::routing::get({
                    let target = target.clone();
                    move || {
                        let target = target.clone();
                        async move { axum::response::Redirect::temporary(&target) }
                    }
                }),
            )
            .route(
                "/secret",
                axum::routing::get(move || {
                    let hits_clone = hits_clone.clone();
                    async move {
                        hits_clone.fetch_add(1, Ordering::SeqCst);
                        "leaked"
                    }
                }),
            );
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let origin = format!("http://{addr}");
        let _guard = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let saved_strict = std::env::var_os("AGENTOS_AUTH_STRICT");
        let saved_allow = std::env::var_os(EGRESS_ALLOWED_ORIGINS_ENV);
        std::env::remove_var("AGENTOS_AUTH_STRICT");
        std::env::set_var(EGRESS_ALLOWED_ORIGINS_ENV, &origin);
        let result = get_vetted(&format!("http://{addr}/start"), 5).await;
        match saved_strict {
            Some(value) => std::env::set_var("AGENTOS_AUTH_STRICT", value),
            None => std::env::remove_var("AGENTOS_AUTH_STRICT"),
        }
        match saved_allow {
            Some(value) => std::env::set_var(EGRESS_ALLOWED_ORIGINS_ENV, value),
            None => std::env::remove_var(EGRESS_ALLOWED_ORIGINS_ENV),
        }
        assert!(result.is_err());
        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn userinfo_and_file_urls_are_refused() {
        with_env(
            &[
                ("AGENTOS_AUTH_STRICT", None),
                (EGRESS_ALLOWED_ORIGINS_ENV, None),
            ],
            || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                assert_eq!(
                    runtime
                        .block_on(vet_url("https://user:pass@example.com/"))
                        .unwrap_err(),
                    EgressError::NotAllowed
                );
                assert_eq!(
                    runtime.block_on(vet_url("file:///etc/passwd")).unwrap_err(),
                    EgressError::NotAllowed
                );
            },
        );
    }
}
