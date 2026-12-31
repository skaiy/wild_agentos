//! Persisted per-invocation step timeline used by explain.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};

use crate::utils::atomic_file::write_file_atomically;

const MAX_STEPS: usize = 2_000;
/// In-memory timelines kept for live explain. Older finished runs stay on disk
/// until the retention sweep removes the file.
const MAX_MEMORY_TIMELINES: usize = 256;
/// Same default window as invocation terminal-record retention.
const TIMELINE_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const TIMELINE_DIR: &str = "invocation_timelines";

/// One recorded step in an invocation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TimelineStep {
    pub step_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_step_id: Option<String>,
    pub kind: String,
    pub name: String,
    pub trace_id: String,
    pub span_id: String,
    pub started_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<u64>,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_class: Option<String>,
    #[serde(default)]
    pub attrs: serde_json::Map<String, serde_json::Value>,
}

/// Full timeline of one invocation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Timeline {
    pub invocation_id: String,
    pub trace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_iri: Option<String>,
    /// Replay handle: the invocation id plus the task IRI when bound.
    pub replay_ref: String,
    /// Process that started a still-running timeline. A dead pid marks a
    /// crash leftover that retention may remove.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_pid: Option<u32>,
    /// Start time of `owner_pid`, in clock ticks. A live pid with a different
    /// start time is a reused pid, not the original process.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_start_ticks: Option<u64>,
    /// Boot id of the process that started the timeline. A new boot means the
    /// recorded pid cannot still be the original process.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_boot_id: Option<String>,
    pub steps: Vec<TimelineStep>,
}

/// File-backed timeline store. Writes are atomic and owner-only.
pub struct TimelineStore {
    dir: PathBuf,
    memory: Mutex<HashMap<String, Timeline>>,
}

impl TimelineStore {
    pub fn from_data_dir(data_dir: impl AsRef<Path>) -> Self {
        Self::open(data_dir, true)
    }

    fn open(data_dir: impl AsRef<Path>, sweep: bool) -> Self {
        let store = Self {
            dir: data_dir.as_ref().join(TIMELINE_DIR),
            memory: Mutex::new(HashMap::new()),
        };
        if sweep {
            store.sweep_expired();
        }
        store
    }

    pub fn path_for(&self, invocation_id: &str) -> PathBuf {
        self.dir.join(format!("{invocation_id}.json"))
    }

    pub fn start_invocation(&self, mut timeline: Timeline) {
        stamp_owner_identity(&mut timeline);
        let id = timeline.invocation_id.clone();
        {
            let mut memory = self.memory.lock().unwrap_or_else(|e| e.into_inner());
            memory.insert(id.clone(), timeline.clone());
            evict_memory(&mut memory, Some(&id));
        }
        let _ = self.persist(&timeline);
        self.sweep_expired();
    }

    pub fn push_step(&self, invocation_id: &str, step: TimelineStep) {
        let snapshot = {
            let mut memory = self.memory.lock().unwrap_or_else(|e| e.into_inner());
            if !memory.contains_key(invocation_id) {
                if let Some(loaded) = self.load_from_disk(invocation_id) {
                    memory.insert(invocation_id.to_string(), loaded);
                }
            }
            let Some(timeline) = memory.get_mut(invocation_id) else {
                // A missing running timeline must not be replaced by a
                // tenant-less stub that would overwrite the original file.
                return;
            };
            if timeline.steps.len() < MAX_STEPS {
                timeline.steps.push(step);
            }
            let snapshot = timeline.clone();
            evict_memory(&mut memory, Some(invocation_id));
            snapshot
        };
        let _ = self.persist(&snapshot);
    }

    pub fn finish_step(
        &self,
        invocation_id: &str,
        step_id: &str,
        outcome: &str,
        error_class: Option<String>,
        latency_ms: u64,
        extra: serde_json::Map<String, serde_json::Value>,
    ) {
        let snapshot = {
            let mut memory = self.memory.lock().unwrap_or_else(|e| e.into_inner());
            if !memory.contains_key(invocation_id) {
                if let Some(loaded) = self.load_from_disk(invocation_id) {
                    memory.insert(invocation_id.to_string(), loaded);
                }
            }
            let Some(timeline) = memory.get_mut(invocation_id) else {
                return;
            };
            if let Some(step) = timeline.steps.iter_mut().find(|s| s.step_id == step_id) {
                step.ended_at = Some(now_rfc3339());
                step.latency_ms = Some(latency_ms);
                step.outcome = outcome.to_string();
                step.error_class = error_class;
                for (k, v) in extra {
                    step.attrs.insert(k, v);
                }
            }
            let snapshot = timeline.clone();
            evict_memory(&mut memory, Some(invocation_id));
            snapshot
        };
        let _ = self.persist(&snapshot);
    }

    pub fn set_task_iri(&self, invocation_id: &str, task_iri: &str) {
        let snapshot = {
            let mut memory = self.memory.lock().unwrap_or_else(|e| e.into_inner());
            if !memory.contains_key(invocation_id) {
                if let Some(loaded) = self.load_from_disk(invocation_id) {
                    memory.insert(invocation_id.to_string(), loaded);
                }
            }
            let Some(timeline) = memory.get_mut(invocation_id) else {
                return;
            };
            timeline.task_iri = Some(task_iri.to_string());
            timeline.replay_ref = format!("{invocation_id} {task_iri}");
            timeline.clone()
        };
        let _ = self.persist(&snapshot);
    }

    pub fn load(&self, invocation_id: &str) -> Option<Timeline> {
        {
            let memory = self.memory.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(timeline) = memory.get(invocation_id) {
                return Some(timeline.clone());
            }
        }
        self.load_from_disk(invocation_id)
    }

    /// Drop expired timeline files and the matching in-memory entries.
    pub fn sweep_expired(&self) -> usize {
        self.sweep_expired_before(SystemTime::now())
    }

    fn sweep_expired_before(&self, now: SystemTime) -> usize {
        let cutoff = now
            .checked_sub(TIMELINE_RETENTION)
            .unwrap_or(SystemTime::UNIX_EPOCH);
        let mut removed = 0;
        let mut expired_ids = Vec::new();
        if let Ok(entries) = std::fs::read_dir(&self.dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
                    continue;
                }
                let expired = entry
                    .metadata()
                    .ok()
                    .and_then(|meta| meta.modified().ok())
                    .is_some_and(|modified| modified < cutoff);
                if !expired {
                    continue;
                }
                if timeline_file_still_live(&path) {
                    continue;
                }
                if std::fs::remove_file(&path).is_ok() {
                    removed += 1;
                    if let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) {
                        expired_ids.push(stem.to_string());
                    }
                }
            }
        }
        let mut memory = self.memory.lock().unwrap_or_else(|e| e.into_inner());
        for id in expired_ids {
            memory.remove(&id);
        }
        memory.retain(|id, timeline| {
            if timeline_still_live(timeline) {
                return true;
            }
            let path = self.path_for(id);
            if let Ok(modified) = std::fs::metadata(&path).and_then(|meta| meta.modified()) {
                return modified >= cutoff;
            }
            !timeline_older_than(timeline, cutoff)
        });
        removed
    }

    fn load_from_disk(&self, invocation_id: &str) -> Option<Timeline> {
        let path = self.path_for(invocation_id);
        let cutoff = SystemTime::now()
            .checked_sub(TIMELINE_RETENTION)
            .unwrap_or(SystemTime::UNIX_EPOCH);
        let bytes = std::fs::read(&path).ok()?;
        let timeline: Timeline = serde_json::from_slice(&bytes).ok()?;
        if timeline_still_live(&timeline) {
            return Some(timeline);
        }
        if std::fs::metadata(&path)
            .and_then(|meta| meta.modified())
            .is_ok_and(|modified| modified < cutoff)
        {
            let _ = std::fs::remove_file(&path);
            return None;
        }
        Some(timeline)
    }

    fn persist(&self, timeline: &Timeline) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let bytes = serde_json::to_vec_pretty(timeline)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        write_file_atomically(&self.path_for(&timeline.invocation_id), &bytes)
    }

    #[cfg(test)]
    fn memory_len(&self) -> usize {
        self.memory.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

fn timeline_finished(timeline: &Timeline) -> bool {
    timeline
        .steps
        .iter()
        .find(|step| step.kind == "invocation")
        .is_some_and(|step| step.outcome != "running")
}

fn timeline_is_running(timeline: &Timeline) -> bool {
    timeline
        .steps
        .iter()
        .find(|step| step.kind == "invocation")
        .is_some_and(|step| step.outcome == "running")
}

fn timeline_still_live(timeline: &Timeline) -> bool {
    timeline_is_running(timeline) && timeline_owner_alive(timeline)
}

fn stamp_owner_identity(timeline: &mut Timeline) {
    if timeline.owner_pid.is_none() {
        timeline.owner_pid = Some(std::process::id());
    }
    if timeline.owner_start_ticks.is_none() {
        timeline.owner_start_ticks = timeline.owner_pid.and_then(process_start_ticks);
    }
    if timeline.owner_boot_id.is_none() {
        timeline.owner_boot_id = current_boot_id();
    }
}

fn timeline_owner_alive(timeline: &Timeline) -> bool {
    let Some(pid) = timeline.owner_pid else {
        return false;
    };
    if !process_is_alive(pid) {
        return false;
    }
    let Some(recorded_start) = timeline.owner_start_ticks else {
        return false;
    };
    if process_start_ticks(pid) != Some(recorded_start) {
        return false;
    }
    match (&timeline.owner_boot_id, current_boot_id()) {
        (Some(recorded), Some(current)) => recorded == &current,
        (None, _) => false,
        (_, None) => true,
    }
}

fn process_is_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if rc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

fn process_start_ticks(pid: u32) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rest = stat.rsplit_once(')')?.1;
    rest.split_whitespace().nth(19)?.parse().ok()
}

fn current_boot_id() -> Option<String> {
    std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn timeline_file_still_live(path: &Path) -> bool {
    std::fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Timeline>(&bytes).ok())
        .is_some_and(|timeline| timeline_still_live(&timeline))
}

fn timeline_older_than(timeline: &Timeline, cutoff: SystemTime) -> bool {
    let stamp = timeline
        .steps
        .iter()
        .rev()
        .find_map(|step| step.ended_at.as_deref().or(Some(step.started_at.as_str())));
    let Some(stamp) = stamp else {
        return false;
    };
    let Ok(parsed) = stamp.parse::<jiff::Timestamp>() else {
        return false;
    };
    let Ok(cutoff) = jiff::Timestamp::try_from(cutoff) else {
        return false;
    };
    parsed < cutoff
}

fn evict_memory(memory: &mut HashMap<String, Timeline>, keep: Option<&str>) {
    while memory.len() > MAX_MEMORY_TIMELINES {
        let finished = memory
            .iter()
            .filter(|(id, timeline)| {
                keep.is_none_or(|keep_id| id.as_str() != keep_id) && timeline_finished(timeline)
            })
            .map(|(id, _)| id.clone())
            .next();
        let victim = finished.or_else(|| {
            memory
                .iter()
                .filter(|(id, _)| keep.is_none_or(|keep_id| id.as_str() != keep_id))
                .map(|(id, _)| id.clone())
                .next()
        });
        let Some(id) = victim else {
            break;
        };
        // Running files stay on disk. A later write or read reloads them.
        memory.remove(&id);
    }
}

pub fn now_rfc3339() -> String {
    jiff::Timestamp::now()
        .strftime("%Y-%m-%dT%H:%M:%S%.fZ")
        .to_string()
}

/// Load a timeline from an explicit data directory (CLI / tests).
/// Looks up `{invocation_id}.json` and does not scan the directory.
pub fn load_from_data_dir(data_dir: impl AsRef<Path>, invocation_id: &str) -> Option<Timeline> {
    TimelineStore::open(data_dir, false).load(invocation_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn running_timeline(id: &str) -> Timeline {
        Timeline {
            invocation_id: id.into(),
            trace_id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            tenant: Some("tenant-a".into()),
            project: Some("project-a".into()),
            agent: None,
            task_iri: None,
            replay_ref: id.into(),
            owner_pid: Some(std::process::id()),
            owner_start_ticks: process_start_ticks(std::process::id()),
            owner_boot_id: current_boot_id(),
            steps: vec![TimelineStep {
                step_id: format!("{id}-inv"),
                parent_step_id: None,
                kind: "invocation".into(),
                name: "invocation".into(),
                trace_id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                span_id: "bbbbbbbbbbbbbbbb".into(),
                started_at: "2026-12-31T00:00:00Z".into(),
                ended_at: None,
                latency_ms: None,
                outcome: "running".into(),
                error_class: None,
                attrs: serde_json::Map::new(),
            }],
        }
    }

    fn finished_timeline(id: &str) -> Timeline {
        let mut timeline = running_timeline(id);
        timeline.steps[0].outcome = "ok".into();
        timeline.steps[0].ended_at = Some("2026-12-31T00:00:01Z".into());
        timeline
    }

    #[test]
    fn memory_evicts_finished_timelines_over_the_bound() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::from_data_dir(dir.path());
        for i in 0..(MAX_MEMORY_TIMELINES + 3) {
            store.start_invocation(finished_timeline(&format!("inv_mem_{i}")));
        }
        assert!(
            store.memory_len() <= MAX_MEMORY_TIMELINES,
            "in-memory timelines must stay within the bound"
        );
        assert!(
            store.path_for("inv_mem_0").exists(),
            "evicted memory entries stay on disk until retention"
        );
        assert!(store.load("inv_mem_0").is_some());
    }

    #[test]
    fn retention_removes_expired_timeline_files_and_memory() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::from_data_dir(dir.path());
        store.start_invocation(finished_timeline("inv_old"));
        store.start_invocation(finished_timeline("inv_fresh"));
        let old = store.path_for("inv_old");
        let past = SystemTime::now() - TIMELINE_RETENTION - Duration::from_secs(60);
        let file = std::fs::File::options().write(true).open(&old).unwrap();
        file.set_modified(past).unwrap();
        drop(file);
        let removed = store.sweep_expired();
        assert!(removed >= 1, "expired timeline file must be removed");
        assert!(!old.exists());
        assert!(store.load("inv_old").is_none());
        assert!(store.load("inv_fresh").is_some());
        assert!(store.path_for("inv_fresh").exists());
    }

    #[test]
    fn retention_evicts_expired_in_memory_timelines_without_a_fresh_file() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::from_data_dir(dir.path());
        store.start_invocation(finished_timeline("inv_mem_old"));
        let path = store.path_for("inv_mem_old");
        std::fs::remove_file(&path).unwrap();
        {
            let mut memory = store.memory.lock().unwrap_or_else(|e| e.into_inner());
            let timeline = memory.get_mut("inv_mem_old").unwrap();
            timeline.steps[0].started_at = "2020-01-01T00:00:00Z".into();
            timeline.steps[0].ended_at = Some("2020-01-01T00:00:01Z".into());
        }
        store.sweep_expired();
        assert_eq!(store.memory_len(), 0);
        assert!(store.load("inv_mem_old").is_none());
    }

    #[test]
    fn retention_keeps_running_timelines_older_than_the_window() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::from_data_dir(dir.path());
        store.start_invocation(running_timeline("inv_running_old"));
        let path = store.path_for("inv_running_old");
        let past = SystemTime::now() - TIMELINE_RETENTION - Duration::from_secs(60);
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(past).unwrap();
        drop(file);
        store.sweep_expired();
        assert!(path.exists(), "a running timeline must not be deleted");
        let loaded = store.load("inv_running_old").expect("running timeline");
        assert_eq!(loaded.tenant.as_deref(), Some("tenant-a"));
        assert_eq!(loaded.steps[0].outcome, "running");
    }

    #[test]
    fn memory_does_not_evict_running_timelines_over_the_bound() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::from_data_dir(dir.path());
        for i in 0..(MAX_MEMORY_TIMELINES + 3) {
            store.start_invocation(running_timeline(&format!("inv_run_{i}")));
        }
        assert!(
            store.memory_len() <= MAX_MEMORY_TIMELINES,
            "concurrent running timelines must stay within the memory bound"
        );
        assert!(
            store.path_for("inv_run_0").exists(),
            "a running timeline dropped from memory stays on disk"
        );
        let loaded = store.load("inv_run_0").expect("running timeline");
        assert_eq!(loaded.tenant.as_deref(), Some("tenant-a"));
        assert_eq!(loaded.steps[0].outcome, "running");
    }

    #[test]
    fn retention_removes_expired_crash_leftover_running_files() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::from_data_dir(dir.path());
        let mut leftover = running_timeline("inv_crash_old");
        leftover.owner_pid = Some(dead_pid());
        store.start_invocation(leftover);
        let path = store.path_for("inv_crash_old");
        let past = SystemTime::now() - TIMELINE_RETENTION - Duration::from_secs(60);
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(past).unwrap();
        drop(file);
        store.sweep_expired();
        assert!(
            !path.exists(),
            "a crash leftover whose process is gone must follow retention"
        );
        assert!(store.load("inv_crash_old").is_none());
    }

    #[test]
    fn retention_removes_expired_running_file_when_pid_was_reused() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::from_data_dir(dir.path());
        let mut leftover = running_timeline("inv_pid_reuse");
        let current = leftover.owner_start_ticks.expect("current start ticks");
        leftover.owner_start_ticks = Some(if current == 1 { 2 } else { current - 1 });
        store.start_invocation(leftover);
        let path = store.path_for("inv_pid_reuse");
        let past = SystemTime::now() - TIMELINE_RETENTION - Duration::from_secs(60);
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(past).unwrap();
        drop(file);
        store.sweep_expired();
        assert!(
            !path.exists(),
            "a running leftover whose pid was reused must follow retention"
        );
        assert!(store.load("inv_pid_reuse").is_none());
        store.start_invocation(running_timeline("inv_running_keep_live"));
        let live = store.path_for("inv_running_keep_live");
        let file = std::fs::File::options().write(true).open(&live).unwrap();
        file.set_modified(past).unwrap();
        drop(file);
        store.sweep_expired();
        assert!(
            live.exists(),
            "the original live process must keep its running timeline"
        );
    }

    #[test]
    fn load_reads_one_timeline_file_by_id() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::from_data_dir(dir.path());
        store.start_invocation(finished_timeline("inv_by_id"));
        store.start_invocation(finished_timeline("inv_other"));
        {
            let mut memory = store.memory.lock().unwrap_or_else(|e| e.into_inner());
            memory.clear();
        }
        let loaded = store.load("inv_by_id").expect("id lookup");
        assert_eq!(loaded.invocation_id, "inv_by_id");
        assert_eq!(loaded.tenant.as_deref(), Some("tenant-a"));
        assert!(store.load("inv_missing").is_none());
    }

    fn dead_pid() -> u32 {
        let mut child = std::process::Command::new("sh")
            .args(["-c", "exit 0"])
            .spawn()
            .expect("spawn short-lived process");
        let pid = child.id();
        let _ = child.wait();
        pid
    }

    #[test]
    fn missing_running_timeline_is_not_replaced_by_a_tenantless_stub() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::from_data_dir(dir.path());
        store.start_invocation(running_timeline("inv_keep_tenant"));
        {
            let mut memory = store.memory.lock().unwrap_or_else(|e| e.into_inner());
            memory.remove("inv_keep_tenant");
        }
        store.push_step(
            "inv_keep_tenant",
            TimelineStep {
                step_id: "llm-1".into(),
                parent_step_id: None,
                kind: "llm".into(),
                name: "demo-model".into(),
                trace_id: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                span_id: "cccccccccccccccc".into(),
                started_at: "2026-12-31T00:00:02Z".into(),
                ended_at: Some("2026-12-31T00:00:03Z".into()),
                latency_ms: Some(1),
                outcome: "ok".into(),
                error_class: None,
                attrs: serde_json::Map::new(),
            },
        );
        let loaded = store.load("inv_keep_tenant").expect("original timeline");
        assert_eq!(loaded.tenant.as_deref(), Some("tenant-a"));
        assert!(loaded.steps.iter().any(|step| step.kind == "llm"));
    }
}
