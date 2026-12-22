//! Deploy-time corpus watcher scheduling.
//!
//! A watcher registration is trusted configuration, not an HTTP request. It
//! declares the claims scope it may enqueue for, and it can only create a
//! queued job through the same idempotent store path as the authenticated API.
//! It deliberately does not run jobs: `/run` needs explicit runner input and
//! retains all staging, quality-gate, ER-approval, and materialization gates.

use std::{collections::BTreeSet, path::PathBuf, time::Duration};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::{
    config::{OnlineCorpusWatcherRegistration, OnlineCorpusWatcherSettings},
    isolation::IsolationClaims,
};

use super::corpus_jobs::{
    enqueue_online_corpus_job, CorpusSource, CreateOnlineCorpusJobRequest,
    EnqueueOnlineCorpusJobError, OnlineCorpusJobStore,
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct WatcherTickReport {
    pub considered: usize,
    pub enqueued: usize,
    pub reused: usize,
    pub saturated: usize,
    pub invalid: usize,
    pub storage_errors: usize,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
struct WatcherCursor {
    registration_id: String,
    tenant_id: String,
    project_id: String,
    source_id: String,
    source_version: String,
}

fn watcher_cursors_path() -> PathBuf {
    super::data_dir().join("online_corpus_watcher_cursors.json")
}

fn load_watcher_cursors() -> std::io::Result<BTreeSet<WatcherCursor>> {
    let path = watcher_cursors_path();
    match std::fs::read(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(BTreeSet::new()),
        Err(error) => Err(error),
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
        }),
    }
}

fn save_watcher_cursors(cursors: &BTreeSet<WatcherCursor>) -> Result<(), String> {
    crate::utils::atomic_file::write_json_catalog(&watcher_cursors_path(), cursors)
        .map_err(|error| error.to_string())
}

fn registration_cursor(registration: &OnlineCorpusWatcherRegistration) -> WatcherCursor {
    WatcherCursor {
        registration_id: registration.id.clone(),
        tenant_id: registration.tenant_id.clone(),
        project_id: registration.project_id.clone(),
        source_id: registration.source_id.clone(),
        source_version: registration.source_version.clone(),
    }
}

fn watcher_idempotency_key(registration: &OnlineCorpusWatcherRegistration) -> String {
    let mut digest = Sha256::new();
    digest.update(registration.tenant_id.as_bytes());
    digest.update([0]);
    digest.update(registration.project_id.as_bytes());
    digest.update([0]);
    digest.update(registration.source_id.as_bytes());
    digest.update([0]);
    digest.update(registration.source_version.as_bytes());
    format!("watcher-v1:{:x}", digest.finalize())
}

fn registration_claims(
    registration: &OnlineCorpusWatcherRegistration,
) -> Result<IsolationClaims, String> {
    if registration.id.trim().is_empty()
        || registration.source_id.trim().is_empty()
        || registration.source_version.trim().is_empty()
    {
        return Err("watcher registration id, source_id, and source_version are required".into());
    }
    IsolationClaims::from_verified(
        &registration.tenant_id,
        &registration.project_id,
        &registration.actor_id,
    )
    .map_err(|error| error.to_string())
}

/// Evaluate each configured source version once. Cursors advance only after
/// the idempotent job store accepts (or reuses) the logical job, so a crash
/// before persistence is safe to retry and a restart cannot duplicate it.
pub(crate) async fn tick_online_corpus_watchers(
    store: &OnlineCorpusJobStore,
    settings: &OnlineCorpusWatcherSettings,
    next: &mut usize,
) -> WatcherTickReport {
    let mut report = WatcherTickReport::default();
    if !settings.enabled {
        return report;
    }

    let mut cursors = match load_watcher_cursors() {
        Ok(cursors) => cursors,
        Err(error) => {
            tracing::error!(%error, "watcher cursor unavailable; skipping tick");
            report.storage_errors += 1;
            return report;
        }
    };
    let registrations = &settings.registrations;
    if registrations.is_empty() {
        return report;
    }
    // This offset schedules polls, not job progress. Only durable cursors and
    // scoped idempotency keys decide whether work has been accepted.
    for _ in 0..registrations.len() {
        let i = *next % registrations.len();
        *next = (i + 1) % registrations.len();
        let registration = &registrations[i];
        if !registration.enabled {
            continue;
        }
        if report.considered == settings.max_concurrent_polls {
            *next = i;
            break;
        }
        report.considered += 1;
        let cursor = registration_cursor(registration);
        if cursors.contains(&cursor) {
            continue;
        }
        let claims = match registration_claims(registration) {
            Ok(claims) => claims,
            Err(error) => {
                report.invalid += 1;
                tracing::warn!(watcher_id = %registration.id, error, "online corpus watcher registration rejected");
                continue;
            }
        };

        let request = CreateOnlineCorpusJobRequest {
            source: CorpusSource {
                id: registration.source_id.clone(),
                version: registration.source_version.clone(),
                uri: registration.source_uri.clone(),
            },
            idempotency_key: Some(watcher_idempotency_key(registration)),
            watcher_id: Some(registration.id.clone()),
        };
        match enqueue_online_corpus_job(store, &claims, request, Some(settings.queue_capacity))
            .await
        {
            Ok(result) => {
                if result.reused {
                    report.reused += 1;
                } else {
                    report.enqueued += 1;
                }
                cursors.insert(cursor);
                if let Err(error) = save_watcher_cursors(&cursors) {
                    report.storage_errors += 1;
                    // The job's idempotency key makes this retry-safe after a
                    // cursor persistence failure.
                    tracing::error!(watcher_id = %registration.id, error, "online corpus watcher cursor was not persisted");
                }
            }
            Err(EnqueueOnlineCorpusJobError::Full) => {
                report.saturated += 1;
                tracing::warn!(
                    watcher_id = %registration.id,
                    queue_capacity = settings.queue_capacity,
                    "online corpus watcher queue is saturated"
                );
            }
            Err(EnqueueOnlineCorpusJobError::Store(error)) => {
                report.storage_errors += 1;
                tracing::error!(watcher_id = %registration.id, %error, "watcher job not persisted");
            }
            Err(error) => {
                report.invalid += 1;
                tracing::warn!(watcher_id = %registration.id, error = %error, "online corpus watcher enqueue rejected");
            }
        }
    }
    report
}

/// Run the bounded periodic scheduler until the process runtime is cancelled.
/// No task exists for an explicitly disabled watcher deployment.
pub(crate) async fn run_online_corpus_watcher_scheduler(
    store: OnlineCorpusJobStore,
    settings: OnlineCorpusWatcherSettings,
    shutdown: CancellationToken,
) {
    if !settings.enabled || settings.registrations.is_empty() {
        return;
    }
    let mut interval = tokio::time::interval(Duration::from_secs(settings.poll_interval_seconds));
    let mut next = 0;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                tracing::info!("online corpus watcher scheduler stopped");
                return;
            }
            _ = interval.tick() => {
                let report = tick_online_corpus_watchers(&store, &settings, &mut next).await;
                if report.saturated > 0 || report.invalid > 0 || report.storage_errors > 0 {
                    tracing::warn!(
                        ?report,
                        "online corpus watcher tick completed with deferred registrations"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
// Test-only lock held for the whole test by design (serializes process-global env/state);
// code under test never takes it, so holding it across `.await` cannot deadlock.
#[allow(clippy::await_holding_lock)]
mod tests {
    use super::*;
    use crate::api::http::{corpus_jobs::OnlineCorpusJobState, TEST_ENV_LOCK};
    use std::sync::Arc;

    fn registration(version: &str) -> OnlineCorpusWatcherRegistration {
        OnlineCorpusWatcherRegistration {
            id: "watch-docs".into(),
            enabled: true,
            source_id: "docs".into(),
            source_version: version.into(),
            source_uri: Some("https://example.test/docs".into()),
            tenant_id: "tenant-a".into(),
            project_id: "project-a".into(),
            actor_id: "watcher-service".into(),
        }
    }

    fn registration_for_scope(
        id: &str,
        source_id: &str,
        version: &str,
        tenant_id: &str,
        project_id: &str,
    ) -> OnlineCorpusWatcherRegistration {
        OnlineCorpusWatcherRegistration {
            id: id.into(),
            source_id: source_id.into(),
            source_version: version.into(),
            tenant_id: tenant_id.into(),
            project_id: project_id.into(),
            ..registration(version)
        }
    }

    #[tokio::test]
    async fn cursor_corruption_blocks_writes_and_poll_budget_does_not_starve_later_sources() {
        let _lock = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let old = std::env::var_os("AGENTOS_DATA_DIR");
        let dir = tempfile::tempdir().unwrap();
        std::env::set_var("AGENTOS_DATA_DIR", dir.path());
        let store = Arc::new(tokio::sync::RwLock::new(Vec::new()));
        let settings = OnlineCorpusWatcherSettings {
            max_concurrent_polls: 1,
            registrations: vec![
                registration_for_scope("invalid", "broken", "1", "a/b", "p"),
                registration("v1"),
                registration("v2"),
            ],
            ..Default::default()
        };
        let mut next = 0;
        let path = watcher_cursors_path();
        std::fs::write(&path, b"[").unwrap();
        let report = tick_online_corpus_watchers(&store, &settings, &mut next).await;
        assert_eq!(report.storage_errors, 1);
        assert_eq!(std::fs::read(&path).unwrap(), b"[");
        assert!(store.read().await.is_empty());
        std::fs::remove_file(&path).unwrap();
        for _ in 0..6 {
            let r = tick_online_corpus_watchers(&store, &settings, &mut next).await;
            assert_eq!(r.considered, 1);
        }
        assert_eq!(store.read().await.len(), 2);
        assert_eq!(load_watcher_cursors().unwrap().len(), 2);
        if let Some(v) = old {
            std::env::set_var("AGENTOS_DATA_DIR", v)
        } else {
            std::env::remove_var("AGENTOS_DATA_DIR")
        }
    }

    #[tokio::test]
    async fn saturated_queue_still_reuses_an_already_accepted_watcher_job() {
        let _lock = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let temp = tempfile::tempdir().unwrap();
        std::env::set_var("AGENTOS_DATA_DIR", temp.path());
        let store = Arc::new(tokio::sync::RwLock::new(vec![]));
        let settings = OnlineCorpusWatcherSettings {
            queue_capacity: 1,
            registrations: vec![registration("v1")],
            ..Default::default()
        };
        assert_eq!(
            tick_online_corpus_watchers(&store, &settings, &mut 0)
                .await
                .enqueued,
            1
        );
        std::fs::remove_file(watcher_cursors_path()).unwrap();
        let report = tick_online_corpus_watchers(&store, &settings, &mut 0).await;
        assert_eq!(report.reused, 1);
        assert_eq!(report.saturated, 0);
        assert_eq!(store.read().await.len(), 1);
        std::env::remove_var("AGENTOS_DATA_DIR");
    }

    #[tokio::test]
    async fn watchers_default_on_enqueue_once_and_survive_restart() {
        let _lock = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let temp = tempfile::tempdir().unwrap();
        std::env::set_var("AGENTOS_DATA_DIR", temp.path());
        let settings = OnlineCorpusWatcherSettings {
            registrations: vec![registration("v1")],
            ..Default::default()
        };
        let store = Arc::new(tokio::sync::RwLock::new(vec![]));

        assert!(settings.enabled);
        assert_eq!(
            tick_online_corpus_watchers(&store, &settings, &mut 0)
                .await
                .enqueued,
            1
        );
        assert_eq!(
            tick_online_corpus_watchers(&store, &settings, &mut 0)
                .await
                .enqueued,
            0
        );
        assert_eq!(store.read().await.len(), 1);

        let restarted_store = Arc::new(tokio::sync::RwLock::new(
            super::super::corpus_jobs::load_online_corpus_jobs().expect("online corpus jobs"),
        ));
        assert_eq!(
            tick_online_corpus_watchers(&restarted_store, &settings, &mut 0)
                .await
                .enqueued,
            0
        );
        assert_eq!(restarted_store.read().await.len(), 1);
        std::env::remove_var("AGENTOS_DATA_DIR");
    }

    #[tokio::test]
    async fn explicit_disable_does_not_enqueue_or_clear_existing_jobs() {
        let _lock = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let temp = tempfile::tempdir().unwrap();
        std::env::set_var("AGENTOS_DATA_DIR", temp.path());
        let store = Arc::new(tokio::sync::RwLock::new(vec![]));
        let enabled = OnlineCorpusWatcherSettings {
            registrations: vec![registration("v1")],
            ..Default::default()
        };
        tick_online_corpus_watchers(&store, &enabled, &mut 0).await;
        let disabled = OnlineCorpusWatcherSettings {
            enabled: false,
            registrations: vec![registration("v2")],
            ..Default::default()
        };
        assert_eq!(
            tick_online_corpus_watchers(&store, &disabled, &mut 0).await,
            WatcherTickReport::default()
        );
        assert_eq!(store.read().await.len(), 1);
        let reenabled = OnlineCorpusWatcherSettings {
            registrations: vec![registration("v2")],
            ..Default::default()
        };
        assert_eq!(
            tick_online_corpus_watchers(&store, &reenabled, &mut 0)
                .await
                .enqueued,
            1
        );
        assert_eq!(store.read().await.len(), 2);
        std::env::remove_var("AGENTOS_DATA_DIR");
    }

    #[tokio::test]
    async fn isolation_contract_watchers_are_claims_scoped_and_never_run_or_materialize_jobs() {
        let _lock = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let temp = tempfile::tempdir().unwrap();
        std::env::set_var("AGENTOS_DATA_DIR", temp.path());
        let store = Arc::new(tokio::sync::RwLock::new(vec![]));
        let kg = crate::knowledge_graph::store::KnowledgeGraphStore::new().unwrap();
        let tenant_a =
            IsolationClaims::from_verified("tenant-a", "project-a", "watcher-service").unwrap();
        let tenant_b =
            IsolationClaims::from_verified("tenant-b", "project-a", "watcher-service").unwrap();
        kg.update_for_claims(
            &tenant_a,
            &crate::knowledge_graph::store::ClaimsGraphUpdate::insert_data(
                "<urn:tenant-a> <urn:p> <urn:o> .",
            ),
        )
        .unwrap();
        let before_a = kg
            .query_sparql_for_claims(&tenant_a, "SELECT ?s WHERE { ?s ?p ?o }")
            .unwrap()
            .len();
        let before_b = kg
            .query_sparql_for_claims(&tenant_b, "SELECT ?s WHERE { ?s ?p ?o }")
            .unwrap()
            .len();
        std::fs::write(
            watcher_cursors_path(),
            r#"[{"registration_id":"watch-a","tenant_id":"tenant-b","project_id":"project-a","source_id":"docs","source_version":"v1"}]"#,
        )
        .unwrap();
        let settings = OnlineCorpusWatcherSettings {
            registrations: vec![
                registration_for_scope("watch-a", "docs", "v1", "tenant-a", "project-a"),
                registration_for_scope("watch-b", "docs", "v1", "tenant-a", "project-a"),
                registration_for_scope("watch-c", "docs", "v1", "tenant-b", "project-a"),
                registration_for_scope("invalid", "docs", "v1", "tenant/a", "project-a"),
            ],
            ..Default::default()
        };

        let report = tick_online_corpus_watchers(&store, &settings, &mut 0).await;
        assert_eq!(report.enqueued, 2);
        assert_eq!(report.reused, 1);
        assert_eq!(report.invalid, 1, "unsafe watcher scope must fail closed");
        let jobs = store.read().await;
        assert_eq!(jobs.len(), 2);
        assert!(jobs.iter().any(|job| job.tenant_id == "tenant-a"));
        assert!(jobs.iter().any(|job| job.tenant_id == "tenant-b"));
        assert_eq!(
            jobs.iter()
                .filter(|job| job.tenant_id == "tenant-a")
                .count(),
            1,
            "a forged cross-tenant cursor must not suppress or redirect a scoped enqueue"
        );
        assert!(
            jobs.iter()
                .all(|job| job.state == OnlineCorpusJobState::Queued),
            "watchers may enqueue only; they must never invoke a runner"
        );
        assert_eq!(
            kg.query_sparql_for_claims(&tenant_a, "SELECT ?s WHERE { ?s ?p ?o }")
                .unwrap()
                .len(),
            before_a,
            "watcher queueing must not write the production graph"
        );
        assert_eq!(
            kg.query_sparql_for_claims(&tenant_b, "SELECT ?s WHERE { ?s ?p ?o }")
                .unwrap()
                .len(),
            before_b,
            "a watcher must not write another tenant's production graph"
        );
        std::env::remove_var("AGENTOS_DATA_DIR");
    }

    #[tokio::test]
    async fn queue_capacity_defers_new_watcher_jobs_without_advancing_cursor() {
        let _lock = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let temp = tempfile::tempdir().unwrap();
        std::env::set_var("AGENTOS_DATA_DIR", temp.path());
        let store = Arc::new(tokio::sync::RwLock::new(vec![]));
        let settings = OnlineCorpusWatcherSettings {
            queue_capacity: 1,
            registrations: vec![
                registration_for_scope("watch-a", "docs", "v1", "tenant-a", "project-a"),
                registration_for_scope("watch-b", "handbook", "v1", "tenant-a", "project-a"),
            ],
            ..Default::default()
        };

        let report = tick_online_corpus_watchers(&store, &settings, &mut 0).await;
        assert_eq!(report.enqueued, 1);
        assert_eq!(report.saturated, 1);
        assert_eq!(store.read().await.len(), 1);
        std::env::remove_var("AGENTOS_DATA_DIR");
    }

    #[tokio::test]
    async fn scheduler_stops_when_runtime_is_cancelled() {
        let store = Arc::new(tokio::sync::RwLock::new(vec![]));
        let shutdown = CancellationToken::new();
        shutdown.cancel();

        tokio::time::timeout(
            Duration::from_millis(100),
            run_online_corpus_watcher_scheduler(
                store,
                OnlineCorpusWatcherSettings {
                    registrations: vec![registration("v1")],
                    ..Default::default()
                },
                shutdown,
            ),
        )
        .await
        .expect("cancelled scheduler should exit promptly");
    }

    #[tokio::test]
    async fn watcher_config_ignores_claim_presence_markers_and_only_enqueues_jobs() {
        let _lock = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let temp = tempfile::tempdir().unwrap();
        std::env::set_var("AGENTOS_DATA_DIR", temp.path());
        let settings: OnlineCorpusWatcherSettings = serde_json::from_value(serde_json::json!({
            "registrations": [{
                "id": "watch-config",
                "source_id": "docs",
                "source_version": "v1",
                "tenant_id": "tenant-config",
                "project_id": "project-config",
                "actor_id": "watcher-service",
                "explicit": true,
                "project_explicit": true,
            }],
        }))
        .unwrap();
        let registration = &settings.registrations[0];
        assert_eq!(registration.tenant_id, "tenant-config");
        assert_eq!(registration.project_id, "project-config");

        let store = Arc::new(tokio::sync::RwLock::new(vec![]));
        let report = tick_online_corpus_watchers(&store, &settings, &mut 0).await;
        assert_eq!(report.enqueued, 1);
        let jobs = store.read().await;
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].tenant_id, "tenant-config");
        assert_eq!(jobs[0].project_id, "project-config");
        assert_eq!(jobs[0].state, OnlineCorpusJobState::Queued);
        std::env::remove_var("AGENTOS_DATA_DIR");
    }

    #[tokio::test]
    async fn watcher_tick_does_not_mutate_configured_scope_or_accept_patch_data() {
        let _lock = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let temp = tempfile::tempdir().unwrap();
        std::env::set_var("AGENTOS_DATA_DIR", temp.path());
        let settings: OnlineCorpusWatcherSettings = serde_json::from_value(serde_json::json!({
            "registrations": [{
                "id": "watch-static",
                "source_id": "docs",
                "source_version": "v1",
                "tenant_id": "tenant-original",
                "project_id": "project-original",
                "actor_id": "watcher-service",
                "patch": {
                    "tenant_id": "tenant-replaced",
                    "project_id": "project-replaced",
                    "project_explicit": true,
                },
            }],
        }))
        .unwrap();
        let store = Arc::new(tokio::sync::RwLock::new(vec![]));
        tick_online_corpus_watchers(&store, &settings, &mut 0).await;
        assert_eq!(settings.registrations[0].tenant_id, "tenant-original");
        assert_eq!(settings.registrations[0].project_id, "project-original");
        let jobs = store.read().await;
        assert_eq!(jobs[0].tenant_id, "tenant-original");
        assert_eq!(jobs[0].project_id, "project-original");
        std::env::remove_var("AGENTOS_DATA_DIR");
    }

    #[tokio::test]
    async fn watcher_queued_job_uses_the_registration_scope() {
        let _lock = TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let temp = tempfile::tempdir().unwrap();
        std::env::set_var("AGENTOS_DATA_DIR", temp.path());
        let settings = OnlineCorpusWatcherSettings {
            registrations: vec![registration_for_scope(
                "watch-explicit-scope",
                "docs",
                "v1",
                "tenant-t1",
                "project-p1",
            )],
            ..Default::default()
        };
        let store = Arc::new(tokio::sync::RwLock::new(vec![]));
        assert_eq!(
            tick_online_corpus_watchers(&store, &settings, &mut 0)
                .await
                .enqueued,
            1
        );
        let jobs = store.read().await;
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].tenant_id, "tenant-t1");
        assert_eq!(jobs[0].project_id, "project-p1");
        assert_eq!(jobs[0].state, OnlineCorpusJobState::Queued);
        std::env::remove_var("AGENTOS_DATA_DIR");
    }
}
