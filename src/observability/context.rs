//! Request-scoped correlation context for logs, metrics, and timelines.

use std::cell::{Cell, RefCell};
use std::future::Future;

tokio::task_local! {
    static OBS_CONTEXT: ObsContext;
}

thread_local! {
    static THREAD_CONTEXT: RefCell<Option<ObsContext>> = const { RefCell::new(None) };
}

tokio::task_local! {
    static LLM_CONFIG_FAILED: Cell<bool>;
}

/// Restores the previous thread-local context when a scope ends or is dropped.
struct ThreadContextGuard {
    previous: Option<ObsContext>,
}

impl ThreadContextGuard {
    fn install(ctx: ObsContext) -> Self {
        let previous = THREAD_CONTEXT.with(|slot| slot.replace(Some(ctx)));
        Self { previous }
    }
}

impl Drop for ThreadContextGuard {
    fn drop(&mut self) {
        THREAD_CONTEXT.with(|slot| {
            *slot.borrow_mut() = self.previous.take();
        });
    }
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

/// Current correlation context.
///
/// Async tasks read only the task-local value. They never inherit a leftover
/// thread-local tenant. Synchronous work outside a Tokio runtime may still
/// read the thread-local installed by [`scope_sync`].
pub fn current_context() -> Option<ObsContext> {
    if let Ok(ctx) = OBS_CONTEXT.try_with(|ctx| ctx.clone()) {
        return Some(ctx);
    }
    if tokio::runtime::Handle::try_current().is_ok() {
        return None;
    }
    THREAD_CONTEXT.with(|slot| slot.borrow().clone())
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

/// Run `fut` with `ctx` installed on this task only. Async scopes do not
/// write the thread-local slot, so a cross-thread drop cannot leave residue
/// for later synchronous readers.
pub async fn scope<F, T>(ctx: ObsContext, fut: F) -> T
where
    F: Future<Output = T>,
{
    LLM_CONFIG_FAILED
        .scope(Cell::new(false), OBS_CONTEXT.scope(ctx, fut))
        .await
}

/// Install `ctx` on the current thread for synchronous work. The Drop guard
/// restores the previous value when the scope ends, panics, or is dropped.
pub fn scope_sync<T>(ctx: ObsContext, f: impl FnOnce() -> T) -> T {
    let _guard = ThreadContextGuard::install(ctx);
    f()
}

#[cfg(test)]
pub(crate) fn thread_local_context() -> Option<ObsContext> {
    THREAD_CONTEXT.with(|slot| slot.borrow().clone())
}

/// Spawn `fut` with the current task context copied in. A task with no
/// context records as untenanted and does not inherit a leftover thread value.
pub fn spawn_with_context<F>(fut: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let ctx = current_context();
    let failed = permanent_llm_config_error_seen();
    tokio::spawn(async move {
        match ctx {
            Some(ctx) => {
                LLM_CONFIG_FAILED
                    .scope(Cell::new(failed), OBS_CONTEXT.scope(ctx, fut))
                    .await
            }
            None => fut.await,
        }
    })
}
