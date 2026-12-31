//! Persisted per-invocation step timeline used by explain.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::utils::atomic_file::write_file_atomically;

const MAX_STEPS: usize = 2_000;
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
    pub steps: Vec<TimelineStep>,
}

/// File-backed timeline store. Writes are atomic and owner-only.
pub struct TimelineStore {
    dir: PathBuf,
    memory: Mutex<HashMap<String, Timeline>>,
}

impl TimelineStore {
    pub fn from_data_dir(data_dir: impl AsRef<Path>) -> Self {
        Self {
            dir: data_dir.as_ref().join(TIMELINE_DIR),
            memory: Mutex::new(HashMap::new()),
        }
    }

    pub fn path_for(&self, invocation_id: &str) -> PathBuf {
        self.dir.join(format!("{invocation_id}.json"))
    }

    pub fn start_invocation(&self, timeline: Timeline) {
        let id = timeline.invocation_id.clone();
        {
            let mut memory = self.memory.lock().unwrap_or_else(|e| e.into_inner());
            memory.insert(id.clone(), timeline.clone());
        }
        let _ = self.persist(&timeline);
    }

    pub fn push_step(&self, invocation_id: &str, step: TimelineStep) {
        let snapshot = {
            let mut memory = self.memory.lock().unwrap_or_else(|e| e.into_inner());
            let timeline = memory
                .entry(invocation_id.to_string())
                .or_insert_with(|| Timeline {
                    invocation_id: invocation_id.to_string(),
                    trace_id: step.trace_id.clone(),
                    tenant: None,
                    project: None,
                    agent: None,
                    task_iri: None,
                    replay_ref: invocation_id.to_string(),
                    steps: Vec::new(),
                });
            if timeline.steps.len() < MAX_STEPS {
                timeline.steps.push(step);
            }
            timeline.clone()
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
            timeline.clone()
        };
        let _ = self.persist(&snapshot);
    }

    pub fn set_task_iri(&self, invocation_id: &str, task_iri: &str) {
        let snapshot = {
            let mut memory = self.memory.lock().unwrap_or_else(|e| e.into_inner());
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
        let path = self.path_for(invocation_id);
        let bytes = std::fs::read(path).ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    fn persist(&self, timeline: &Timeline) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let bytes = serde_json::to_vec_pretty(timeline)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        write_file_atomically(&self.path_for(&timeline.invocation_id), &bytes)
    }
}

pub fn now_rfc3339() -> String {
    jiff::Timestamp::now()
        .strftime("%Y-%m-%dT%H:%M:%S%.fZ")
        .to_string()
}

/// Load a timeline from an explicit data directory (CLI / tests).
pub fn load_from_data_dir(data_dir: impl AsRef<Path>, invocation_id: &str) -> Option<Timeline> {
    TimelineStore::from_data_dir(data_dir).load(invocation_id)
}
