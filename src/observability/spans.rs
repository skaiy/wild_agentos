//! Span helpers that record the invocation > plan/step > llm/tool/skill tree.

use std::time::Instant;

use serde_json::{json, Map, Value};
use tracing::info_span;

use super::context::{self, ObsContext};
use super::runtime;
use super::timeline::{now_rfc3339, Timeline, TimelineStep};

/// Guard that opens an invocation span, timeline, and metrics sample.
pub struct InvocationGuard {
    ctx: ObsContext,
    started: Instant,
    finished: bool,
}

impl InvocationGuard {
    pub fn start(
        invocation_id: &str,
        tenant: &str,
        project: &str,
        agent_id: Option<String>,
        agent_revision: Option<String>,
    ) -> Self {
        let ctx = ObsContext::invocation(
            invocation_id,
            tenant,
            project,
            agent_id.clone(),
            agent_revision.clone(),
        );
        let agent = ctx.agent_label();
        runtime().timelines.start_invocation(Timeline {
            invocation_id: invocation_id.to_string(),
            trace_id: ctx.trace_id.clone(),
            tenant: Some(tenant.to_string()),
            project: Some(project.to_string()),
            agent: agent.clone(),
            task_iri: None,
            replay_ref: invocation_id.to_string(),
            owner_pid: Some(std::process::id()),
            owner_start_ticks: None,
            owner_boot_id: None,
            steps: Vec::new(),
        });
        let step = start_step(
            &ctx,
            None,
            "invocation",
            "invocation",
            attrs(&[
                ("tenant", json!(tenant)),
                ("project", json!(project)),
                ("invocation_id", json!(invocation_id)),
                ("agent", json!(agent)),
            ]),
        );
        let _ = step;
        let span = info_span!(
            "invocation",
            trace_id = %ctx.trace_id,
            span_id = %ctx.span_id,
            tenant = %tenant,
            invocation_id = %invocation_id,
            agent = agent.as_deref().unwrap_or(""),
        );
        let _enter = span.enter();
        tracing::info!(
            trace_id = %ctx.trace_id,
            span_id = %ctx.span_id,
            invocation_id,
            tenant,
            "invocation started"
        );
        Self {
            ctx,
            started: Instant::now(),
            finished: false,
        }
    }

    pub fn context(&self) -> &ObsContext {
        &self.ctx
    }

    pub fn bind_task(&self, task_iri: &str) {
        runtime()
            .timelines
            .set_task_iri(self.ctx.invocation_id.as_deref().unwrap_or(""), task_iri);
    }

    pub fn finish(mut self, outcome: &str, error_class: Option<&str>) {
        self.finish_inner(outcome, error_class);
    }

    fn finish_inner(&mut self, outcome: &str, error_class: Option<&str>) {
        if self.finished {
            return;
        }
        self.finished = true;
        let latency = self.started.elapsed();
        if let Some(id) = self.ctx.invocation_id.as_deref() {
            runtime().timelines.finish_step(
                id,
                &self.ctx.span_id,
                outcome,
                error_class.map(str::to_string),
                latency.as_millis() as u64,
                Map::new(),
            );
        }
        runtime()
            .metrics
            .record_invocation(outcome, latency.as_secs_f64());
        runtime().otlp.flush();
        tracing::info!(
            trace_id = %self.ctx.trace_id,
            span_id = %self.ctx.span_id,
            invocation_id = self.ctx.invocation_id.as_deref().unwrap_or(""),
            outcome,
            error_class = error_class.unwrap_or(""),
            latency_ms = latency.as_millis() as u64,
            "invocation finished"
        );
    }
}

impl Drop for InvocationGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.finish_inner("error", Some("dropped"));
        }
    }
}

/// Record a completed LLM call on the current invocation, if any.
pub fn record_llm_call(
    model: &str,
    input_tokens: u64,
    output_tokens: u64,
    cost_micro_usd: Option<u64>,
    latency_ms: u64,
    outcome: &str,
    error_class: Option<&str>,
) {
    let ctx = context::current_context()
        .map(|c| c.child())
        .unwrap_or_else(|| ObsContext {
            trace_id: super::new_trace_id(),
            span_id: super::new_span_id(),
            ..ObsContext::default()
        });
    let parent = context::current_context().map(|c| c.span_id);
    let mut attrs = attrs(&[
        ("model", json!(model)),
        ("token_in", json!(input_tokens)),
        ("token_out", json!(output_tokens)),
        ("latency_ms", json!(latency_ms)),
    ]);
    if let Some(cost) = cost_micro_usd {
        attrs.insert("cost".to_string(), json!(cost));
    }
    finish_recorded_step(
        &ctx,
        parent,
        "llm",
        model,
        latency_ms,
        outcome,
        error_class,
        attrs,
    );
    runtime().metrics.record_llm(
        outcome,
        latency_ms as f64 / 1000.0,
        input_tokens,
        output_tokens,
        cost_micro_usd,
    );
    tracing::info!(
        trace_id = %ctx.trace_id,
        span_id = %ctx.span_id,
        model,
        token_in = input_tokens,
        token_out = output_tokens,
        cost = cost_micro_usd.unwrap_or(0),
        latency_ms,
        outcome,
        error_class = error_class.unwrap_or(""),
        "llm call"
    );
}

/// Record a completed tool call.
pub fn record_tool_call(tool: &str, latency_ms: u64, outcome: &str, error_class: Option<&str>) {
    record_named_step("tool", tool, None, latency_ms, outcome, error_class);
    runtime()
        .metrics
        .record_tool(outcome, latency_ms as f64 / 1000.0);
}

/// Record a skill execution (`skill@version`).
pub fn record_skill_execution(
    skill: &str,
    version: &str,
    latency_ms: u64,
    outcome: &str,
    error_class: Option<&str>,
) {
    let name = format!("{skill}@{version}");
    record_named_step(
        "skill",
        &name,
        Some(("skill", json!(skill), "skill_version", json!(version))),
        latency_ms,
        outcome,
        error_class,
    );
    runtime()
        .metrics
        .record_skill(outcome, latency_ms as f64 / 1000.0);
}

/// Record a plan or named step.
pub fn record_plan_step(name: &str, latency_ms: u64, outcome: &str, error_class: Option<&str>) {
    record_named_step("step", name, None, latency_ms, outcome, error_class);
}

fn record_named_step(
    kind: &str,
    name: &str,
    extra: Option<(&str, Value, &str, Value)>,
    latency_ms: u64,
    outcome: &str,
    error_class: Option<&str>,
) {
    let ctx = context::current_context()
        .map(|c| c.child())
        .unwrap_or_else(|| ObsContext {
            trace_id: super::new_trace_id(),
            span_id: super::new_span_id(),
            ..ObsContext::default()
        });
    let parent = context::current_context().map(|c| c.span_id);
    let mut attrs = attrs(&[(kind, json!(name)), ("latency_ms", json!(latency_ms))]);
    if let Some((k1, v1, k2, v2)) = extra {
        attrs.insert(k1.to_string(), v1);
        attrs.insert(k2.to_string(), v2);
    }
    if let Some(ctx_now) = context::current_context() {
        if let Some(tenant) = ctx_now.tenant.as_ref() {
            attrs.insert("tenant".to_string(), json!(tenant));
        }
        if let Some(id) = ctx_now.invocation_id.as_ref() {
            attrs.insert("invocation_id".to_string(), json!(id));
        }
        if let Some(agent) = ctx_now.agent_label() {
            attrs.insert("agent".to_string(), json!(agent));
        }
    }
    finish_recorded_step(
        &ctx,
        parent,
        kind,
        name,
        latency_ms,
        outcome,
        error_class,
        attrs,
    );
    tracing::info!(
        trace_id = %ctx.trace_id,
        span_id = %ctx.span_id,
        kind,
        name,
        latency_ms,
        outcome,
        error_class = error_class.unwrap_or(""),
        "{kind} finished"
    );
}

fn start_step(
    ctx: &ObsContext,
    parent: Option<String>,
    kind: &str,
    name: &str,
    attrs: Map<String, Value>,
) -> TimelineStep {
    let step = TimelineStep {
        step_id: ctx.span_id.clone(),
        parent_step_id: parent,
        kind: kind.to_string(),
        name: name.to_string(),
        trace_id: ctx.trace_id.clone(),
        span_id: ctx.span_id.clone(),
        started_at: now_rfc3339(),
        ended_at: None,
        latency_ms: None,
        outcome: "running".to_string(),
        error_class: None,
        attrs,
    };
    if let Some(id) = ctx.invocation_id.as_deref() {
        runtime().timelines.push_step(id, step.clone());
    }
    step
}

#[allow(clippy::too_many_arguments)]
fn finish_recorded_step(
    ctx: &ObsContext,
    parent: Option<String>,
    kind: &str,
    name: &str,
    latency_ms: u64,
    outcome: &str,
    error_class: Option<&str>,
    attrs: Map<String, Value>,
) {
    let mut step = start_step(ctx, parent, kind, name, attrs.clone());
    step.ended_at = Some(now_rfc3339());
    step.latency_ms = Some(latency_ms);
    step.outcome = outcome.to_string();
    step.error_class = error_class.map(str::to_string);
    let invocation_id = ctx
        .invocation_id
        .clone()
        .or_else(|| context::current_context().and_then(|c| c.invocation_id));
    if let Some(id) = invocation_id.as_deref() {
        // start_step already pushed a running row; finish it in place.
        runtime().timelines.finish_step(
            id,
            &ctx.span_id,
            outcome,
            error_class.map(str::to_string),
            latency_ms,
            attrs,
        );
    }
    runtime().otlp.record(step);
}

fn attrs(pairs: &[(&str, Value)]) -> Map<String, Value> {
    let mut map = Map::new();
    for (k, v) in pairs {
        if !v.is_null() {
            map.insert((*k).to_string(), v.clone());
        }
    }
    map
}

/// Run an invocation future inside its correlation context.
pub async fn scope_invocation<F, T>(guard: &InvocationGuard, fut: F) -> T
where
    F: std::future::Future<Output = T>,
{
    context::scope(guard.context().clone(), fut).await
}
