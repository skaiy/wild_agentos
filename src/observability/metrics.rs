//! Prometheus RED metrics and token/cost counters.
//!
//! Label cardinality stays bounded: outcome and direction only. Tenant cost
//! attribution lives on the invocation timeline and `result.usage`, not on
//! unbounded Prometheus labels.

use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, Opts, Registry, TextEncoder,
};

/// Process metrics registry.
#[derive(Clone)]
pub struct MetricsRegistry {
    registry: Registry,
    invocations: IntCounterVec,
    invocation_duration: HistogramVec,
    llm_calls: IntCounterVec,
    llm_duration: HistogramVec,
    tool_calls: IntCounterVec,
    tool_duration: HistogramVec,
    skill_executions: IntCounterVec,
    skill_duration: HistogramVec,
    tokens: IntCounterVec,
    cost_micro_usd: IntCounter,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        let registry = Registry::new();
        let invocations = IntCounterVec::new(
            Opts::new(
                "wao_invocations_total",
                "Invocations that reached a terminal outcome",
            ),
            &["outcome"],
        )
        .expect("invocations counter");
        let invocation_duration = HistogramVec::new(
            HistogramOpts::new(
                "wao_invocation_duration_seconds",
                "Invocation wall time in seconds",
            )
            .buckets(latency_buckets()),
            &["outcome"],
        )
        .expect("invocation histogram");
        let llm_calls = IntCounterVec::new(
            Opts::new("wao_llm_calls_total", "LLM calls by outcome"),
            &["outcome"],
        )
        .expect("llm counter");
        let llm_duration = HistogramVec::new(
            HistogramOpts::new(
                "wao_llm_call_duration_seconds",
                "LLM call latency in seconds",
            )
            .buckets(latency_buckets()),
            &["outcome"],
        )
        .expect("llm histogram");
        let tool_calls = IntCounterVec::new(
            Opts::new("wao_tool_calls_total", "Tool calls by outcome"),
            &["outcome"],
        )
        .expect("tool counter");
        let tool_duration = HistogramVec::new(
            HistogramOpts::new(
                "wao_tool_call_duration_seconds",
                "Tool call latency in seconds",
            )
            .buckets(latency_buckets()),
            &["outcome"],
        )
        .expect("tool histogram");
        let skill_executions = IntCounterVec::new(
            Opts::new("wao_skill_executions_total", "Skill executions by outcome"),
            &["outcome"],
        )
        .expect("skill counter");
        let skill_duration = HistogramVec::new(
            HistogramOpts::new(
                "wao_skill_execution_duration_seconds",
                "Skill execution latency in seconds",
            )
            .buckets(latency_buckets()),
            &["outcome"],
        )
        .expect("skill histogram");
        let tokens = IntCounterVec::new(
            Opts::new("wao_tokens_total", "LLM tokens by direction"),
            &["direction"],
        )
        .expect("token counter");
        let cost_micro_usd = IntCounter::new(
            "wao_cost_micro_usd_total",
            "Attributed cost in integer micro-USD",
        )
        .expect("cost counter");

        registry
            .register(Box::new(invocations.clone()))
            .expect("register invocations");
        registry
            .register(Box::new(invocation_duration.clone()))
            .expect("register invocation duration");
        registry
            .register(Box::new(llm_calls.clone()))
            .expect("register llm");
        registry
            .register(Box::new(llm_duration.clone()))
            .expect("register llm duration");
        registry
            .register(Box::new(tool_calls.clone()))
            .expect("register tools");
        registry
            .register(Box::new(tool_duration.clone()))
            .expect("register tool duration");
        registry
            .register(Box::new(skill_executions.clone()))
            .expect("register skills");
        registry
            .register(Box::new(skill_duration.clone()))
            .expect("register skill duration");
        registry
            .register(Box::new(tokens.clone()))
            .expect("register tokens");
        registry
            .register(Box::new(cost_micro_usd.clone()))
            .expect("register cost");

        let metrics = Self {
            registry,
            invocations,
            invocation_duration,
            llm_calls,
            llm_duration,
            tool_calls,
            tool_duration,
            skill_executions,
            skill_duration,
            tokens,
            cost_micro_usd,
        };
        metrics.init_zero_series();
        metrics
    }

    /// Touch the bounded label sets so a fresh scrape includes HELP/TYPE
    /// lines and zero samples before the first invocation.
    fn init_zero_series(&self) {
        for outcome in ["ok", "error", "cancelled"] {
            let _ = self.invocations.with_label_values(&[outcome]);
            let _ = self.invocation_duration.with_label_values(&[outcome]);
        }
        for outcome in ["ok", "error"] {
            let _ = self.llm_calls.with_label_values(&[outcome]);
            let _ = self.llm_duration.with_label_values(&[outcome]);
        }
        for outcome in ["ok", "error", "denied"] {
            let _ = self.tool_calls.with_label_values(&[outcome]);
            let _ = self.tool_duration.with_label_values(&[outcome]);
            let _ = self.skill_executions.with_label_values(&[outcome]);
            let _ = self.skill_duration.with_label_values(&[outcome]);
        }
        let _ = self.tokens.with_label_values(&["in"]);
        let _ = self.tokens.with_label_values(&["out"]);
    }

    pub fn record_invocation(&self, outcome: &str, latency_secs: f64) {
        self.invocations.with_label_values(&[outcome]).inc();
        self.invocation_duration
            .with_label_values(&[outcome])
            .observe(latency_secs);
    }

    pub fn record_llm(
        &self,
        outcome: &str,
        latency_secs: f64,
        input: u64,
        output: u64,
        cost: Option<u64>,
    ) {
        self.llm_calls.with_label_values(&[outcome]).inc();
        self.llm_duration
            .with_label_values(&[outcome])
            .observe(latency_secs);
        if input > 0 {
            self.tokens.with_label_values(&["in"]).inc_by(input);
        }
        if output > 0 {
            self.tokens.with_label_values(&["out"]).inc_by(output);
        }
        if let Some(cost) = cost {
            self.cost_micro_usd.inc_by(cost);
        }
    }

    pub fn record_tool(&self, outcome: &str, latency_secs: f64) {
        self.tool_calls.with_label_values(&[outcome]).inc();
        self.tool_duration
            .with_label_values(&[outcome])
            .observe(latency_secs);
    }

    pub fn record_skill(&self, outcome: &str, latency_secs: f64) {
        self.skill_executions.with_label_values(&[outcome]).inc();
        self.skill_duration
            .with_label_values(&[outcome])
            .observe(latency_secs);
    }

    pub fn encode(&self) -> Result<String, String> {
        let metric_families = self.registry.gather();
        let mut buffer = Vec::new();
        TextEncoder::new()
            .encode(&metric_families, &mut buffer)
            .map_err(|e| e.to_string())?;
        String::from_utf8(buffer).map_err(|e| e.to_string())
    }
}

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::new()
    }
}

fn latency_buckets() -> Vec<f64> {
    vec![
        0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
    ]
}

/// Encode the process registry as Prometheus text.
pub fn encode_prometheus() -> String {
    super::runtime()
        .metrics
        .encode()
        .unwrap_or_else(|e| format!("# error encoding metrics: {e}\n"))
}
