//! Optional OTLP/HTTP JSON trace export.
//!
//! Disabled by default. The HTTP client is the crate's existing rustls
//! `reqwest` stack; this module never enables native-tls.

use std::net::ToSocketAddrs;
use std::sync::Mutex;
use std::time::Duration;

use serde_json::{json, Value};

use crate::config::settings::OtlpSettings;

use super::timeline::TimelineStep;

/// Finished spans waiting to be exported.
pub struct OtlpExporter {
    enabled: bool,
    endpoint: String,
    timeout: Duration,
    client: Option<reqwest::Client>,
    pending: Mutex<Vec<TimelineStep>>,
}

impl OtlpExporter {
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            endpoint: String::new(),
            timeout: Duration::from_secs(3),
            client: None,
            pending: Mutex::new(Vec::new()),
        }
    }

    pub fn from_settings(settings: &OtlpSettings) -> Result<Self, String> {
        if !settings.enabled {
            return Ok(Self::disabled());
        }
        let endpoint = normalize_endpoint(&settings.endpoint)?;
        let client = production_client(Duration::from_millis(settings.timeout_ms.max(1)))?;
        Ok(Self {
            enabled: true,
            endpoint,
            timeout: Duration::from_millis(settings.timeout_ms.max(1)),
            client: Some(client),
            pending: Mutex::new(Vec::new()),
        })
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// HTTP client used for OTLP export. Tests use this production client.
    #[cfg(test)]
    pub(crate) fn http_client(&self) -> Option<&reqwest::Client> {
        self.client.as_ref()
    }

    pub fn record(&self, step: TimelineStep) {
        if !self.enabled {
            return;
        }
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        pending.push(step);
        if pending.len() >= 16 {
            let batch = std::mem::take(&mut *pending);
            drop(pending);
            self.export_blocking(batch);
        }
    }

    pub fn flush(&self) {
        if !self.enabled {
            return;
        }
        let batch = {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *pending)
        };
        if !batch.is_empty() {
            self.export_blocking(batch);
        }
    }

    fn export_blocking(&self, batch: Vec<TimelineStep>) {
        let Some(stored_client) = self.client.clone() else {
            return;
        };
        let endpoint = self.endpoint.clone();
        let timeout = self.timeout;
        let body = encode_otlp_json(&batch);
        // Export must never stall the request path on a missing collector.
        std::thread::spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(_) => return,
            };
            runtime.block_on(async move {
                let target = match resolve_otlp_target(&endpoint) {
                    Ok(target) => target,
                    Err(error) => {
                        tracing::warn!(error = %error, "otlp export refused the collector");
                        return;
                    }
                };
                // Hostname collectors must connect to the addresses just
                // checked. A second lookup could land on a different host.
                let client = if target.host.parse::<std::net::IpAddr>().is_ok() {
                    stored_client
                } else {
                    match pinned_production_client(timeout, &target.host, &target.addrs) {
                        Ok(client) => client,
                        Err(error) => {
                            tracing::warn!(error = %error, "otlp export could not pin the collector");
                            return;
                        }
                    }
                };
                match client
                    .post(&endpoint)
                    .timeout(timeout)
                    .header("content-type", "application/json")
                    .json(&body)
                    .send()
                    .await
                {
                    Ok(response) if response.status().is_redirection() => {
                        tracing::warn!(
                            status = %response.status(),
                            "otlp export refused a redirect"
                        );
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(error = %error, "otlp export failed");
                    }
                }
            });
        });
    }
}

fn production_client(timeout: Duration) -> Result<reqwest::Client, String> {
    production_client_builder(timeout)
        .build()
        .map_err(|e| format!("otlp client: {e}"))
}

fn production_client_builder(timeout: Duration) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .timeout(timeout)
        .use_rustls_tls()
        // A collector redirect must not send telemetry to another host.
        .redirect(reqwest::redirect::Policy::none())
}

/// Client that connects only to the addresses already checked for this export.
fn pinned_production_client(
    timeout: Duration,
    host: &str,
    addrs: &[std::net::SocketAddr],
) -> Result<reqwest::Client, String> {
    let mut builder = production_client_builder(timeout);
    if host.parse::<std::net::IpAddr>().is_err() {
        builder = builder.resolve_to_addrs(host, addrs);
    }
    builder.build().map_err(|e| format!("otlp client: {e}"))
}

pub(crate) fn normalize_endpoint(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("observability.otlp.endpoint is empty".to_string());
    }
    if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
        return Err("observability.otlp.endpoint must be an http(s) URL".to_string());
    }
    resolve_otlp_target(trimmed)?;
    if trimmed.ends_with("/v1/traces") {
        Ok(trimmed.to_string())
    } else {
        Ok(format!("{}/v1/traces", trimmed.trim_end_matches('/')))
    }
}

/// One resolved collector target. Export connects only to these addresses.
struct ResolvedOtlpTarget {
    host: String,
    addrs: Vec<std::net::SocketAddr>,
}

/// Loopback and private collectors stay allowed. Link-local and cloud
/// metadata hosts are refused, including mapped, compatible, and NAT64 forms.
/// A hostname that does not resolve is refused.
fn resolve_otlp_target(endpoint: &str) -> Result<ResolvedOtlpTarget, String> {
    let url = reqwest::Url::parse(endpoint)
        .map_err(|_| "observability.otlp.endpoint must be an http(s) URL".to_string())?;
    let Some(host) = url.host_str() else {
        return Err("observability.otlp.endpoint must include a host".to_string());
    };
    let host = host.trim_matches(|c| c == '[' || c == ']');
    let host = host.trim_end_matches('.');
    let lowered = host.to_ascii_lowercase();
    if matches!(
        lowered.as_str(),
        "metadata.google.internal" | "metadata.goog" | "metadata" | "instance-data"
    ) {
        return Err(
            "observability.otlp.endpoint must not use a link-local or metadata host".to_string(),
        );
    }
    let port = url.port_or_known_default().unwrap_or(80);
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        refuse_unsafe_otlp_addrs(std::iter::once(ip))?;
        return Ok(ResolvedOtlpTarget {
            host: host.to_string(),
            addrs: vec![std::net::SocketAddr::new(ip, port)],
        });
    }
    let addrs = collect_resolved_otlp_addrs((host, port).to_socket_addrs())?;
    refuse_unsafe_otlp_addrs(addrs.iter().map(|addr| addr.ip()))?;
    Ok(ResolvedOtlpTarget {
        host: lowered,
        addrs,
    })
}

fn collect_resolved_otlp_addrs(
    lookup: std::io::Result<impl IntoIterator<Item = std::net::SocketAddr>>,
) -> Result<Vec<std::net::SocketAddr>, String> {
    let addrs: Vec<std::net::SocketAddr> = lookup
        .map_err(|_| "observability.otlp.endpoint could not be resolved".to_string())?
        .into_iter()
        .collect();
    if addrs.is_empty() {
        return Err("observability.otlp.endpoint could not be resolved".to_string());
    }
    Ok(addrs)
}

fn refuse_unsafe_otlp_addrs(
    addrs: impl IntoIterator<Item = std::net::IpAddr>,
) -> Result<(), String> {
    for ip in addrs {
        if is_link_local_or_metadata_ip(ip) {
            return Err(
                "observability.otlp.endpoint must not use a link-local or metadata host"
                    .to_string(),
            );
        }
    }
    Ok(())
}

/// IPv4 carried inside IPv6: mapped, compatible, or NAT64 `64:ff9b::/96`.
fn embedded_otlp_ipv4(ip: std::net::Ipv6Addr) -> Option<std::net::Ipv4Addr> {
    if ip.is_loopback() || ip.is_unspecified() {
        return None;
    }
    if let Some(v4) = ip.to_ipv4() {
        return Some(v4);
    }
    let segments = ip.segments();
    if segments[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
        let [_, _, _, _, _, _, _, _, _, _, _, _, a, b, c, d] = ip.octets();
        return Some(std::net::Ipv4Addr::new(a, b, c, d));
    }
    None
}

fn is_link_local_or_metadata_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(ip) => {
            let [a, b, _, _] = ip.octets();
            (a == 169 && b == 254)
                || ip == std::net::Ipv4Addr::new(100, 100, 100, 200)
                || ip == std::net::Ipv4Addr::new(168, 63, 129, 16)
        }
        std::net::IpAddr::V6(ip) => {
            let first = ip.segments()[0];
            first & 0xffc0 == 0xfe80
                || ip == std::net::Ipv6Addr::new(0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x254)
                || embedded_otlp_ipv4(ip)
                    .is_some_and(|v4| is_link_local_or_metadata_ip(std::net::IpAddr::V4(v4)))
        }
    }
}

#[cfg(test)]
pub(crate) fn refuse_otlp_resolved_addrs(addrs: &[std::net::IpAddr]) -> Result<(), String> {
    refuse_unsafe_otlp_addrs(addrs.iter().copied())
}

#[cfg(test)]
pub(crate) fn resolved_otlp_addrs(endpoint: &str) -> Result<Vec<std::net::SocketAddr>, String> {
    resolve_otlp_target(endpoint).map(|target| target.addrs)
}

#[cfg(test)]
pub(crate) fn resolved_otlp_addrs_from_lookup(
    lookup: std::io::Result<Vec<std::net::SocketAddr>>,
) -> Result<Vec<std::net::SocketAddr>, String> {
    collect_resolved_otlp_addrs(lookup)
}

/// Encode finished steps as an OTLP/HTTP JSON ExportTraceServiceRequest.
pub fn encode_otlp_json(steps: &[TimelineStep]) -> Value {
    let spans: Vec<Value> = steps
        .iter()
        .map(|step| {
            json!({
                "traceId": hex_pad(&step.trace_id, 32),
                "spanId": hex_pad(&step.span_id, 16),
                "name": step.name,
                "kind": 1,
                "attributes": attrs_to_otlp(step),
                "status": {
                    "code": if step.outcome == "ok" { 1 } else { 2 }
                }
            })
        })
        .collect();
    json!({
        "resourceSpans": [{
            "resource": {
                "attributes": [{
                    "key": "service.name",
                    "value": { "stringValue": "wild-agent-os" }
                }]
            },
            "scopeSpans": [{
                "scope": { "name": "wild-agent-os-core" },
                "spans": spans
            }]
        }]
    })
}

fn hex_pad(value: &str, width: usize) -> String {
    let hex: String = value.chars().filter(|c| c.is_ascii_hexdigit()).collect();
    if hex.len() >= width {
        hex[..width].to_string()
    } else {
        format!("{hex:0>width$}")
    }
}

fn attrs_to_otlp(step: &TimelineStep) -> Vec<Value> {
    let mut attrs = vec![
        json!({"key": "wao.kind", "value": {"stringValue": step.kind}}),
        json!({"key": "wao.outcome", "value": {"stringValue": step.outcome}}),
    ];
    if let Some(error) = &step.error_class {
        attrs.push(json!({"key": "wao.error_class", "value": {"stringValue": error}}));
    }
    if let Some(latency) = step.latency_ms {
        attrs.push(json!({"key": "wao.latency_ms", "value": {"intValue": latency.to_string()}}));
    }
    for (key, value) in &step.attrs {
        let encoded = match value {
            Value::Number(n) => json!({"intValue": n.to_string()}),
            Value::Bool(b) => json!({"boolValue": b}),
            other => json!({"stringValue": other.as_str().unwrap_or(&other.to_string())}),
        };
        attrs.push(json!({"key": format!("wao.{key}"), "value": encoded}));
    }
    attrs
}
