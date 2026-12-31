//! End-to-end observability and cost attribution.
//!
//! Every invocation, plan/step, LLM call, tool call, and skill execution can
//! be joined by `trace_id` / `span_id` / `invocation_id`. OTLP export stays
//! off until an operator turns it on. `GET /metrics` serves Prometheus text.
//! The previous JSON snapshot lives at `GET /api/v1/runtime/metrics`.

pub mod context;
pub mod explain;
pub mod metrics;
pub mod otlp;
pub mod redact;
pub mod spans;
pub mod timeline;

use std::sync::OnceLock;

use crate::config::settings::ObservabilitySettings;

pub use context::{
    current_context, mark_permanent_llm_config_error, permanent_llm_config_error_seen,
    spawn_with_context, ObsContext,
};
pub use explain::{explain_invocation, render_explain_text, ExplainReport};
pub use metrics::{encode_prometheus, MetricsRegistry};
pub use spans::{record_llm_call, record_skill_execution, record_tool_call, InvocationGuard};
pub use timeline::{Timeline, TimelineStep};

static RUNTIME: OnceLock<ObservabilityRuntime> = OnceLock::new();

/// Process-wide observability handles. Safe to call before [`init`]; the
/// default runtime records timelines under `AGENTOS_DATA_DIR` and keeps
/// OTLP disabled.
pub fn runtime() -> &'static ObservabilityRuntime {
    RUNTIME.get_or_init(ObservabilityRuntime::from_env_defaults)
}

/// Install the process runtime from loaded settings. Later calls are ignored
/// so tests and embedders can install a fixture runtime first.
pub fn init(settings: &ObservabilitySettings) -> Result<(), String> {
    settings.validate()?;
    let runtime = ObservabilityRuntime::from_settings(settings)?;
    let _ = RUNTIME.set(runtime);
    Ok(())
}

/// Handles shared by logging, metrics, the invocation bridge, and explain.
pub struct ObservabilityRuntime {
    pub metrics: MetricsRegistry,
    pub timelines: timeline::TimelineStore,
    pub otlp: otlp::OtlpExporter,
}

impl ObservabilityRuntime {
    fn from_env_defaults() -> Self {
        Self {
            metrics: MetricsRegistry::new(),
            timelines: timeline::TimelineStore::from_data_dir(crate::api::http::data_dir()),
            otlp: otlp::OtlpExporter::disabled(),
        }
    }

    fn from_settings(settings: &ObservabilitySettings) -> Result<Self, String> {
        Ok(Self {
            metrics: MetricsRegistry::new(),
            timelines: timeline::TimelineStore::from_data_dir(crate::api::http::data_dir()),
            otlp: otlp::OtlpExporter::from_settings(&settings.otlp)?,
        })
    }
}

/// Generate a W3C-style 32-hex trace id.
pub fn new_trace_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// Generate a 16-hex span id.
pub fn new_span_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..16].to_string()
}

#[cfg(test)]
mod tests;
