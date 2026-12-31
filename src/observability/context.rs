//! Request-scoped correlation context for logs, metrics, and timelines.

use std::cell::RefCell;

tokio::task_local! {
    static OBS_CONTEXT: ObsContext;
}

thread_local! {
    static THREAD_CONTEXT: RefCell<Option<ObsContext>> = const { RefCell::new(None) };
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

/// True only inside the current invocation after `llm_not_configured`.
/// Out-of-scope calls do not keep a thread-local marker.
pub fn permanent_llm_config_error_seen() -> bool {
    LLM_CONFIG_FAILED
        .try_with(|flag| flag.get())
        .unwrap_or(false)
}

/// Remember that the current invocation hit a permanent LLM configuration error.
/// Calls outside an invocation scope are ignored so a later configured key is used.
pub fn mark_permanent_llm_config_error() {
    let _ = LLM_CONFIG_FAILED.try_with(|flag| flag.set(true));
}

/// Run `fut` with `ctx` installed on this task and thread.
pub async fn scope<F, T>(ctx: ObsContext, fut: F) -> T
where
    F: std::future::Future<Output = T>,
{
    let previous = THREAD_CONTEXT.with(|slot| slot.replace(Some(ctx.clone())));
    let result = LLM_CONFIG_FAILED
        .scope(std::cell::Cell::new(false), OBS_CONTEXT.scope(ctx, fut))
        .await;
    THREAD_CONTEXT.with(|slot| {
        *slot.borrow_mut() = previous;
    });
    result
}

/// Install `ctx` on the current thread for synchronous work.
pub fn scope_sync<T>(ctx: ObsContext, f: impl FnOnce() -> T) -> T {
    let previous = THREAD_CONTEXT.with(|slot| slot.replace(Some(ctx)));
    let result = f();
    THREAD_CONTEXT.with(|slot| {
        *slot.borrow_mut() = previous;
    });
    result
}
