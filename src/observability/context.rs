//! Request-scoped correlation context for logs, metrics, and timelines.

use std::cell::RefCell;

tokio::task_local! {
    static OBS_CONTEXT: ObsContext;
}

thread_local! {
    static THREAD_CONTEXT: RefCell<Option<ObsContext>> = const { RefCell::new(None) };
    static THREAD_LLM_CONFIG_FAILED: RefCell<bool> = const { RefCell::new(false) };
}

tokio::task_local! {
    static LLM_CONFIG_FAILED: std::cell::Cell<bool>;
}

/// Stable attributes carried on every span in one invocation or task.
#[derive(Debug, Clone, Default)]
pub struct ObsContext {
    pub trace_id: String,
    pub span_id: String,
    pub tenant: Option<String>,
    pub project: Option<String>,
    pub invocation_id: Option<String>,
    pub task_iri: Option<String>,
    pub agent_id: Option<String>,
    pub agent_revision: Option<String>,
    pub step_id: Option<String>,
}

impl ObsContext {
    pub fn invocation(
        invocation_id: impl Into<String>,
        tenant: impl Into<String>,
        project: impl Into<String>,
        agent_id: Option<String>,
        agent_revision: Option<String>,
    ) -> Self {
        Self {
            trace_id: super::new_trace_id(),
            span_id: super::new_span_id(),
            tenant: Some(tenant.into()),
            project: Some(project.into()),
            invocation_id: Some(invocation_id.into()),
            task_iri: None,
            agent_id,
            agent_revision,
            step_id: None,
        }
    }

    pub fn child(&self) -> Self {
        let mut child = self.clone();
        child.span_id = super::new_span_id();
        child
    }

    pub fn agent_label(&self) -> Option<String> {
        match (&self.agent_id, &self.agent_revision) {
            (Some(id), Some(rev)) => Some(format!("{id}@{rev}")),
            (Some(id), None) => Some(id.clone()),
            _ => None,
        }
    }
}

/// Current context from the Tokio task, then the thread fallback.
pub fn current_context() -> Option<ObsContext> {
    OBS_CONTEXT
        .try_with(|ctx| ctx.clone())
        .ok()
        .or_else(|| THREAD_CONTEXT.with(|slot| slot.borrow().clone()))
}

/// True after this invocation has already seen `llm_not_configured`.
pub fn permanent_llm_config_error_seen() -> bool {
    LLM_CONFIG_FAILED
        .try_with(|flag| flag.get())
        .unwrap_or_else(|_| THREAD_LLM_CONFIG_FAILED.with(|flag| *flag.borrow()))
}

/// Remember that the current invocation hit a permanent LLM configuration error.
pub fn mark_permanent_llm_config_error() {
    let _ = LLM_CONFIG_FAILED.try_with(|flag| flag.set(true));
    THREAD_LLM_CONFIG_FAILED.with(|flag| *flag.borrow_mut() = true);
}

fn reset_permanent_llm_config_error() -> bool {
    THREAD_LLM_CONFIG_FAILED.with(|flag| flag.replace(false))
}

fn restore_permanent_llm_config_error(previous: bool) {
    THREAD_LLM_CONFIG_FAILED.with(|flag| *flag.borrow_mut() = previous);
    let _ = LLM_CONFIG_FAILED.try_with(|flag| flag.set(previous));
}

/// Run `fut` with `ctx` installed on this task and thread.
pub async fn scope<F, T>(ctx: ObsContext, fut: F) -> T
where
    F: std::future::Future<Output = T>,
{
    let previous = THREAD_CONTEXT.with(|slot| slot.replace(Some(ctx.clone())));
    let previous_config_failure = reset_permanent_llm_config_error();
    let result = LLM_CONFIG_FAILED
        .scope(std::cell::Cell::new(false), OBS_CONTEXT.scope(ctx, fut))
        .await;
    restore_permanent_llm_config_error(previous_config_failure);
    THREAD_CONTEXT.with(|slot| {
        *slot.borrow_mut() = previous;
    });
    result
}

/// Install `ctx` on the current thread for synchronous work.
pub fn scope_sync<T>(ctx: ObsContext, f: impl FnOnce() -> T) -> T {
    let previous = THREAD_CONTEXT.with(|slot| slot.replace(Some(ctx)));
    let previous_config_failure = reset_permanent_llm_config_error();
    let result = f();
    restore_permanent_llm_config_error(previous_config_failure);
    THREAD_CONTEXT.with(|slot| {
        *slot.borrow_mut() = previous;
    });
    result
}
