use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use oxigraph::sparql::QueryResults;
use oxigraph::store::Store;
use parking_lot::RwLock;
use tracing::{debug, info, instrument, warn};

use oxigraph::model::{GraphName, NamedNode, NamedOrBlankNode, Term};

use crate::core::agent_instance::AgentRole;
use crate::isolation::IsolationClaims;
use crate::memory::l0_store::MesiState;
use crate::{CoreConfig, CoreError};

/// Canonical JSON-LD document, so a cache miss can rebuild the task exactly.
const JSON_LD_PREDICATE: &str = "https://wildagentos.org/prop/jsonLd";
const TENANT_PREDICATE: &str = "https://wildagentos.org/prop/tenant_id";
const PROJECT_PREDICATE: &str = "https://wildagentos.org/prop/project_id";
/// Server-written task documents (created or updated by the task root path).
/// Client node writes stay in the default graph and are not task records.
const TASK_RECORD_GRAPH: &str = "https://wildagentos.org/graph/tasks";
/// Claims-scoped archive graph. Completion writes here and never deletes it;
/// only an explicit node delete removes these quads.
const TASK_ARCHIVE_GRAPH: &str = "https://wildagentos.org/graph/task-archive";
/// One scoped list/read stops after this many server-written task records.
/// Dropping older archived records past this bound is a retention follow-up.
const TASK_SCOPE_READ_BOUND: usize = 1024;

/// Filter criteria for query_nodes_filtered()
///
/// When multiple fields are set, results are the INTERSECTION of all filters.
/// When no fields are set, returns ALL nodes (same as query_nodes()).
#[derive(Debug, Clone, Default)]
pub struct QueryFilter {
    pub role: Option<AgentRole>,
    pub cycle_id: Option<String>,
    pub node_type: Option<String>,
}

/// An RDF term bound into a SPARQL query by [`Blackboard::query_with_bindings`].
#[derive(Debug, Clone, Copy)]
pub enum ScopeTerm<'a> {
    Iri(&'a str),
    Literal(&'a str),
}

/// Scope used to select blackboard nodes suitable for prompt construction.
///
/// A scope must be built from verified claims. It is intentionally separate
/// from general blackboard queries, which may serve operational tooling but
/// must not become an implicit prompt source.
#[derive(Debug, Clone, Copy)]
pub struct PromptReadScope<'a> {
    pub agent_id: &'a str,
    pub claims: &'a IsolationClaims,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct Node {
    pub iri: String,
    pub json_ld: String,
    pub size: usize,
    pub created_at: jiff::Timestamp,
    pub created_by: Option<String>,
    pub tags: Vec<String>,
    pub node_type: Option<String>,
    pub dirty: bool,
    pub mesi_state: MesiState,
    pub parent_task: Option<String>,
    pub named_graph: Option<String>,
    pub jsonld_types: Vec<String>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct TaskTreeNode {
    pub task_iri: String,
    pub parent: Option<String>,
    pub children: Vec<String>,
    pub dependencies: Vec<String>,
    pub dependents: Vec<String>,
    pub status: String,
    pub node_iris: Vec<String>,
}

/// Task overview row for the claims-scoped Blackboard browser.
/// Aggregates task_nodes (node count) with task_tree (status/hierarchy).
#[derive(Debug, Clone, serde::Serialize)]
pub struct TaskSummary {
    pub task_iri: String,
    pub status: String,
    pub node_count: usize,
    pub parent: Option<String>,
    pub children: usize,
}

pub struct Blackboard {
    store: Arc<Store>,
    node_cache: DashMap<String, Arc<Node>>,
    task_nodes: RwLock<HashMap<String, Vec<String>>>,
    task_tree: RwLock<HashMap<String, TaskTreeNode>>,

    // ── Secondary indices for multi-dimensional query ──
    // Index: (task_iri, role) → Vec<node_iri>
    role_index: RwLock<HashMap<(String, AgentRole), Vec<String>>>,
    // Index: (task_iri, cycle_id) → Vec<node_iri>
    cycle_index: RwLock<HashMap<(String, String), Vec<String>>>,
    // Index: (task_iri, node_type) → Vec<node_iri>
    type_index: RwLock<HashMap<(String, String), Vec<String>>>,

    node_count: AtomicU64,
    total_bytes: AtomicU64,
    permission_matrix: PermissionMatrix,
    // Battle map: Agent situational awareness
    agent_registry: RwLock<HashMap<String, AgentStatus>>,
    // Battle map: Resource lock table
    resource_locks: RwLock<Vec<ResourceLock>>,

    /// Pending Oxigraph sync thread handles — joined on flush_oxigraph()
    pending_syncs: std::sync::Mutex<Vec<std::thread::JoinHandle<()>>>,
    /// IRIs of task documents written by the server, not by a client node write.
    server_task_iris: DashMap<String, ()>,

    /// Serializes terminal transitions (complete vs cancel).
    ///
    /// Both paths read the document, maybe change `status`, and write it
    /// back. Without this lock the two writers can each observe a non-terminal
    /// status and persist a different one. The lock is not held across `.await`.
    terminal_lock: std::sync::Mutex<()>,
}

impl Blackboard {
    /// Create Blackboard with a shared unified store and reload task records
    /// that are already in that store.
    pub fn with_store(store: Arc<Store>) -> Result<Self, CoreError> {
        info!("Initializing L2 Blackboard with shared store");
        let blackboard = Self {
            store,
            node_cache: DashMap::new(),
            task_nodes: RwLock::new(HashMap::new()),
            task_tree: RwLock::new(HashMap::new()),
            role_index: RwLock::new(HashMap::new()),
            cycle_index: RwLock::new(HashMap::new()),
            type_index: RwLock::new(HashMap::new()),
            node_count: AtomicU64::new(0),
            total_bytes: AtomicU64::new(0),
            permission_matrix: PermissionMatrix::new(),
            agent_registry: RwLock::new(HashMap::new()),
            resource_locks: RwLock::new(Vec::new()),
            pending_syncs: std::sync::Mutex::new(Vec::new()),
            server_task_iris: DashMap::new(),
            terminal_lock: std::sync::Mutex::new(()),
        };
        blackboard.rehydrate_tasks_from_store()?;
        Ok(blackboard)
    }

    pub fn new() -> Result<Self, CoreError> {
        info!("Initializing L2 Blackboard");
        Ok(Self {
            store: Arc::new(Store::new()?),
            node_cache: DashMap::new(),
            task_nodes: RwLock::new(HashMap::new()),
            task_tree: RwLock::new(HashMap::new()),
            role_index: RwLock::new(HashMap::new()),
            cycle_index: RwLock::new(HashMap::new()),
            type_index: RwLock::new(HashMap::new()),
            node_count: AtomicU64::new(0),
            total_bytes: AtomicU64::new(0),
            permission_matrix: PermissionMatrix::new(),
            agent_registry: RwLock::new(HashMap::new()),
            resource_locks: RwLock::new(Vec::new()),
            pending_syncs: std::sync::Mutex::new(Vec::new()),
            server_task_iris: DashMap::new(),
            terminal_lock: std::sync::Mutex::new(()),
        })
    }

    #[instrument(skip(self, json_ld, config))]
    pub fn write_node(
        &self,
        node_iri: &str,
        json_ld: &str,
        config: &CoreConfig,
    ) -> Result<(), CoreError> {
        let task_iri = extract_task_iri(node_iri);
        let graph_name = task_iri.as_deref().unwrap_or("system:default");
        if !self
            .permission_matrix
            .check_permission("system", graph_name, GraphPermission::Write)
        {
            return Err(CoreError::PermissionDenied {
                agent: "system".to_string(),
                resource: node_iri.to_string(),
                action: "write_node".to_string(),
            });
        }

        let size = json_ld.len();

        if size > config.max_node_size {
            return Err(CoreError::NodeTooLarge {
                size,
                max: config.max_node_size,
            });
        }

        let parsed: serde_json::Value =
            serde_json::from_str(json_ld).map_err(|e| CoreError::InvalidJsonLd {
                message: format!("JSON parse error: {}", e),
            })?;

        if let Some(owner) = guarded_task_iri(node_iri) {
            if self.task_record_is_closed(&owner)? {
                return Err(CoreError::TaskNotFound { iri: owner });
            }
        }

        let task_iri = extract_task_iri(node_iri);

        let is_update = self.node_cache.contains_key(node_iri);

        let jsonld_types = extract_jsonld_types(&parsed);

        let node = Node {
            iri: node_iri.to_string(),
            json_ld: json_ld.to_string(),
            size,
            created_at: jiff::Timestamp::now(),
            created_by: parsed
                .get("created_by")
                .and_then(|v| v.as_str())
                .map(String::from),
            tags: parsed
                .get("tags")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default(),
            node_type: jsonld_types.first().cloned(),
            dirty: is_update,
            mesi_state: if is_update {
                MesiState::Modified
            } else {
                MesiState::Shared
            },
            parent_task: task_iri.clone(),
            named_graph: parsed
                .get("named_graph")
                .and_then(|v| v.as_str())
                .map(String::from),
            jsonld_types: jsonld_types.clone(),
        };

        self.node_cache.insert(node_iri.to_string(), Arc::new(node));

        // Defer Oxigraph sync to background thread to avoid blocking the write path.
        // The in-memory cache returns immediately; sync errors are logged but not propagated
        // since the node is already available via cache + indices.
        let store = self.store.clone();
        let iri = node_iri.to_string();
        let parsed_json = parsed.clone();
        if std::env::var("CARGO_MANIFEST_DIR").is_ok() {
            if let Err(e) = Self::sync_to_oxigraph_sync(&store, &iri, &parsed_json) {
                warn!(error = %e, node_iri = %iri, "Oxigraph sync failed in test mode");
            }
        } else {
            let handle = std::thread::spawn(move || {
                if let Err(e) = Self::sync_to_oxigraph_sync(&store, &iri, &parsed_json) {
                    warn!(error = %e, node_iri = %iri, "Background Oxigraph sync failed");
                }
            });
            self.pending_syncs.lock().unwrap().push(handle);
        }

        if let Some(task_iri) = &task_iri {
            let mut task_nodes = self.task_nodes.write();
            let entry = task_nodes.entry(task_iri.clone()).or_default();
            if !entry.contains(&node_iri.to_string()) {
                entry.push(node_iri.to_string());
            }

            let mut tree = self.task_tree.write();
            let tree_node = tree
                .entry(task_iri.clone())
                .or_insert_with(|| TaskTreeNode {
                    task_iri: task_iri.clone(),
                    parent: None,
                    children: Vec::new(),
                    dependencies: Vec::new(),
                    dependents: Vec::new(),
                    status: "running".to_string(),
                    node_iris: Vec::new(),
                });
            if !tree_node.node_iris.contains(&node_iri.to_string()) {
                tree_node.node_iris.push(node_iri.to_string());
            }
        }

        // ── Update secondary indices ──
        if let Some(task_iri) = &task_iri {
            // Role index
            if let Some(role_str) = parsed.get("role").and_then(|v| v.as_str()) {
                if let Ok(role) = role_str.parse::<AgentRole>() {
                    let mut idx = self.role_index.write();
                    let entry = idx.entry((task_iri.clone(), role)).or_default();
                    if !entry.contains(&node_iri.to_string()) {
                        entry.push(node_iri.to_string());
                    }
                }
            }

            // Cycle index
            if let Some(cycle_id) = parsed.get("cycle_id").and_then(|v| v.as_str()) {
                let mut idx = self.cycle_index.write();
                let entry = idx
                    .entry((task_iri.clone(), cycle_id.to_string()))
                    .or_default();
                if !entry.contains(&node_iri.to_string()) {
                    entry.push(node_iri.to_string());
                }
            }

            // Type index
            if let Some(node_type) = jsonld_types.first() {
                let mut idx = self.type_index.write();
                let entry = idx
                    .entry((task_iri.clone(), node_type.clone()))
                    .or_default();
                if !entry.contains(&node_iri.to_string()) {
                    entry.push(node_iri.to_string());
                }
            }
        }

        if !is_update {
            self.node_count.fetch_add(1, Ordering::Relaxed);
        }
        self.total_bytes.fetch_add(size as u64, Ordering::Relaxed);

        // Only the task root is a server-written record. A client child, even
        // one labeled @type Task, stays out of the task graphs.
        if is_persistent_task_root(node_iri, &parsed) {
            self.persist_server_task_record(node_iri, &parsed)?;
        }

        debug!(node_iri = %node_iri, size = size, is_update = is_update, "Node written to blackboard (cache + oxigraph)");
        Ok(())
    }

    fn build_triples(node_iri: &str, parsed: &serde_json::Value) -> Vec<String> {
        let subject = format!("<{}>", node_iri);
        let mut triples = Vec::new();

        if let Some(obj) = parsed.as_object() {
            for (key, value) in obj {
                if key.starts_with('@') {
                    if key == "@type" {
                        if let Some(t) = value.as_str() {
                            let type_uri = if t.contains("://") {
                                format!("<{}>", t)
                            } else {
                                format!("<https://wildagentos.org/type/{}>", t)
                            };
                            triples.push(format!("{} a {} .", subject, type_uri));
                        } else if let Some(arr) = value.as_array() {
                            for t in arr.iter().filter_map(|v| v.as_str()) {
                                let type_uri = if t.contains("://") {
                                    format!("<{}>", t)
                                } else {
                                    format!("<https://wildagentos.org/type/{}>", t)
                                };
                                triples.push(format!("{} a {} .", subject, type_uri));
                            }
                        }
                    }
                    continue;
                }

                let escaped_key = key.replace(' ', "_");
                let predicate = format!("<https://wildagentos.org/prop/{}>", escaped_key);

                match value {
                    serde_json::Value::String(s) => {
                        let escaped = Self::escape_sparql_string(s);
                        triples.push(format!(r#"{} {} "{}" ."#, subject, predicate, escaped));
                    }
                    serde_json::Value::Number(n) => {
                        triples.push(format!("{} {} {} .", subject, predicate, n));
                    }
                    serde_json::Value::Bool(b) => {
                        triples.push(format!(
                            "{} {} {} .",
                            subject,
                            predicate,
                            if *b { "true" } else { "false" }
                        ));
                    }
                    serde_json::Value::Null => {}
                    _ => {
                        let escaped = Self::escape_sparql_string(&value.to_string());
                        triples.push(format!(r#"{} {} "{}" ."#, subject, predicate, escaped));
                    }
                }
            }
        }

        // Task roots keep a canonical JSON-LD literal so list/get can rebuild
        // the record after the working cache is evicted or the process
        // restarts. Child nodes, including a client node labeled Task, stay
        // property-only so they are not task records.
        if is_persistent_task_root(node_iri, parsed) {
            if let Ok(canonical) = serde_json::to_string(parsed) {
                let escaped = Self::escape_sparql_string(&canonical);
                triples.push(format!(r#"{subject} <{JSON_LD_PREDICATE}> "{escaped}" ."#));
            }
        }

        triples
    }

    /// Background-sync a node to Oxigraph (called from std::thread::spawn).
    /// Uses build_triples + SPARQL UPDATE to keep ogx in sync with the cache.
    fn sync_to_oxigraph_sync(
        store: &Store,
        node_iri: &str,
        parsed: &serde_json::Value,
    ) -> Result<(), CoreError> {
        let triples = Self::build_triples(node_iri, parsed);

        if !triples.is_empty() {
            let subject = format!("<{}>", node_iri);
            let combined_sparql = format!(
                "DELETE WHERE {{ {} ?p ?o . }}; INSERT DATA {{ {} }}",
                subject,
                triples.join("\n")
            );
            store
                .update(&combined_sparql)
                .map_err(|e| CoreError::SparqlError {
                    message: format!("Failed to execute atomic DELETE+INSERT: {}", e),
                })?;
        }

        Ok(())
    }

    fn escape_sparql_string(s: &str) -> String {
        let mut escaped = String::with_capacity(s.len());
        for c in s.chars() {
            match c {
                '\\' => escaped.push_str("\\\\"),
                '"' => escaped.push_str("\\\""),
                '\n' => escaped.push_str("\\n"),
                '\r' => escaped.push_str("\\r"),
                '\t' => escaped.push_str("\\t"),
                '\x08' => escaped.push_str("\\b"),
                '\x0c' => escaped.push_str("\\f"),
                c if c.is_control() => {
                    escaped.push_str(&format!("\\u{:04x}", c as u32));
                }
                c => escaped.push(c),
            }
        }
        escaped
    }

    pub fn read_node(&self, node_iri: &str) -> Result<Option<Arc<Node>>, CoreError> {
        if let Some(node) = self.node_cache.get(node_iri) {
            return Ok(Some(node.clone()));
        }
        // Cache miss: only task records are reloaded. Intermediate nodes stay
        // evicted. The caller still has to enforce tenant/project scope.
        let Some(doc) = self.persisted_task_document(node_iri)? else {
            return Ok(None);
        };
        self.remember_task_document(node_iri, &doc)
    }

    pub fn delete_node(&self, node_iri: &str) -> Result<bool, CoreError> {
        if let Some((_, node)) = self.node_cache.remove(node_iri) {
            self.node_count.fetch_sub(1, Ordering::Relaxed);
            self.total_bytes
                .fetch_sub(node.size as u64, Ordering::Relaxed);

            let subject = format!("<{}>", node_iri);
            let delete_sparql = if let Some(ref graph_name) = node.named_graph {
                let graph = format!("<{}>", graph_name);
                format!(
                    "DELETE WHERE {{ GRAPH {} {{ {} ?p ?o . }} }}",
                    graph, subject
                )
            } else {
                format!("DELETE WHERE {{ {} ?p ?o . }}", subject)
            };
            if let Err(e) = self.store.update(&delete_sparql) {
                warn!(node_iri = %node_iri, error = %e, "Failed to delete triples from oxigraph");
            }
            // Explicit delete also removes the server record and the archive.
            // Completion uses `evict_node` and does not reach this path.
            if let Some(subject) = sparql_subject(node_iri) {
                for graph in [TASK_ARCHIVE_GRAPH, TASK_RECORD_GRAPH] {
                    let graph_delete =
                        format!("DELETE WHERE {{ GRAPH <{graph}> {{ {subject} ?p ?o . }} }}");
                    if let Err(e) = self.store.update(&graph_delete) {
                        warn!(node_iri = %node_iri, error = %e, "Failed to delete server task triples");
                    }
                }
            }
            self.server_task_iris.remove(node_iri);

            self.unindex_node(node_iri, &node);

            debug!(node_iri = %node_iri, named_graph = ?node.named_graph, "Node deleted from blackboard (cache + oxigraph)");
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub fn mark_dirty(&self, node_iri: &str) {
        if let Some(mut arc_node) = self.node_cache.get_mut(node_iri) {
            let mut node = (**arc_node).clone();
            node.dirty = true;
            node.mesi_state = MesiState::Modified;
            *arc_node = Arc::new(node);
        }
    }

    /// Flush every dirty node in the process-wide cache into `l0_store`.
    ///
    /// The cache is shared by all tenants, so production writes must not use
    /// this. Task completion uses [`Self::flush_dirty_subtree`]; a single L2
    /// write uses [`Self::flush_node`].
    #[cfg(test)]
    pub fn flush_dirty_nodes(
        &self,
        l0_store: &crate::memory::l0_store::L0Store,
    ) -> Result<usize, CoreError> {
        let dirty_iris: Vec<String> = self
            .node_cache
            .iter()
            .filter(|e| e.value().dirty)
            .map(|e| e.key().clone())
            .collect();
        self.flush_nodes(dirty_iris, l0_store)
    }

    /// Flush only the dirty nodes owned by `task_iri` and its sub-tasks into
    /// `l0_store`.
    ///
    /// A completing run writes into its own tenant L0 handle; nodes that
    /// belong to other tasks (and therefore possibly to other tenants) stay
    /// dirty in L2 and are never written into this store.
    pub fn flush_dirty_subtree(
        &self,
        task_iri: &str,
        l0_store: &crate::memory::l0_store::L0Store,
    ) -> Result<usize, CoreError> {
        let dirty_iris: Vec<String> = self
            .subtree_node_iris(task_iri)
            .into_iter()
            .filter(|iri| {
                self.node_cache
                    .get(iri)
                    .map(|node| node.dirty)
                    .unwrap_or(false)
            })
            .collect();
        self.flush_nodes(dirty_iris, l0_store)
    }

    /// Flush one dirty node. Nodes that belong to other tasks stay in L2.
    pub fn flush_node(
        &self,
        node_iri: &str,
        l0_store: &crate::memory::l0_store::L0Store,
    ) -> Result<usize, CoreError> {
        let dirty = self
            .node_cache
            .get(node_iri)
            .map(|node| node.dirty)
            .unwrap_or(false);
        if !dirty {
            return Ok(0);
        }
        self.flush_nodes(vec![node_iri.to_string()], l0_store)
    }

    /// Remove only node IRIs this caller recorded.
    ///
    /// Does not scan the shared cache and does not keep or drop entries by IRI
    /// prefix. Production task IRIs are `iri://task_<uuid>`, so a prefix sweep
    /// of everything that does not start with `iri://task/` would delete other
    /// in-flight runs. IRIs absent from `recorded` stay. Exact `task_tree` keys
    /// in `recorded` are removed; every other task stays.
    pub fn discard_recorded_nodes(&self, recorded: &[String]) -> Result<usize, CoreError> {
        let mut removed = 0;
        for iri in recorded {
            if self.delete_node(iri).unwrap_or(false) {
                removed += 1;
            }
        }
        if !recorded.is_empty() {
            let mut tree = self.task_tree.write();
            for iri in recorded {
                tree.remove(iri);
            }
        }
        Ok(removed)
    }

    /// Node IRIs registered under `task_iri` and all of its sub-tasks.
    fn subtree_node_iris(&self, task_iri: &str) -> Vec<String> {
        let tree = self.task_tree.read();
        let mut node_iris = Vec::new();
        let mut tasks = vec![task_iri.to_string()];
        let mut idx = 0;
        while idx < tasks.len() {
            if let Some(node) = tree.get(&tasks[idx]) {
                for iri in &node.node_iris {
                    if !node_iris.contains(iri) {
                        node_iris.push(iri.clone());
                    }
                }
                for child in &node.children {
                    if !tasks.contains(child) {
                        tasks.push(child.clone());
                    }
                }
            }
            idx += 1;
        }
        node_iris
    }

    fn flush_nodes(
        &self,
        iris: Vec<String>,
        l0_store: &crate::memory::l0_store::L0Store,
    ) -> Result<usize, CoreError> {
        let mut flushed = 0;
        for iri in iris {
            if let Some(mut arc_node) = self.node_cache.get_mut(&iri) {
                let entry = crate::memory::l0_store::L0Entry {
                    iri: arc_node.iri.clone(),
                    content: arc_node.json_ld.clone(),
                    importance: 0.5,
                    access_count: 0,
                    created_at: arc_node.created_at,
                    last_accessed: jiff::Timestamp::now(),
                    tags: arc_node.tags.clone(),
                    metadata: serde_json::Map::new(),
                    mesi_state: crate::memory::l0_store::MesiState::Shared,
                    content_hash: String::new(),
                    named_graph: arc_node.named_graph.clone(),
                    jsonld_context: None,
                    jsonld_types: arc_node.jsonld_types.clone(),
                    hyperspace_point_id: None,
                };
                l0_store.store_entry(&entry)?;
                let mut node = (**arc_node).clone();
                node.dirty = false;
                node.mesi_state = MesiState::Shared;
                *arc_node = Arc::new(node);
                flushed += 1;
            }
        }

        Ok(flushed)
    }

    /// Drop `node_iri` from the working cache and its indexes.
    ///
    /// The persistent graph, including the task archive, is left unchanged.
    pub fn evict_node(&self, node_iri: &str) -> Result<bool, CoreError> {
        if let Some((_, node)) = self.node_cache.remove(node_iri) {
            self.node_count.fetch_sub(1, Ordering::Relaxed);
            self.total_bytes
                .fetch_sub(node.size as u64, Ordering::Relaxed);
            self.unindex_node(node_iri, &node);
            debug!(node_iri = %node_iri, "Node evicted from L2 cache; persistent graph left intact");
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Evict every cached node under `task_iri` and drop the in-memory tree.
    ///
    /// Unlike [`Self::release_subtree`], this does not run `DELETE` on the
    /// persistent graph. Task completion uses this so the task record stays
    /// readable from the graph and the archive.
    pub fn evict_subtree(&self, task_iri: &str) -> Result<usize, CoreError> {
        let mut evicted = 0;
        let mut all_node_iris = Vec::new();
        let mut tasks_to_release = vec![task_iri.to_string()];

        {
            let tree = self.task_tree.read();
            let mut idx = 0;
            while idx < tasks_to_release.len() {
                if let Some(node) = tree.get(&tasks_to_release[idx]) {
                    all_node_iris.extend(node.node_iris.iter().cloned());
                    tasks_to_release.extend(node.children.iter().cloned());
                }
                idx += 1;
            }
        }

        for iri in &all_node_iris {
            if self.evict_node(iri).unwrap_or(false) {
                evicted += 1;
            }
        }

        {
            let mut tree = self.task_tree.write();
            for task in &tasks_to_release {
                tree.remove(task);
            }
            // The task IRI itself is the task document. `unindex_node` only
            // removes it from its parent's node list, so drop the key here
            // when the document was not also registered as a child node.
            tree.remove(task_iri);
        }
        self.task_nodes.write().remove(task_iri);

        Ok(evicted)
    }

    /// Delete the cached subtree and its persistent triples.
    ///
    /// This is the explicit retention-cleanup path. Task completion must call
    /// [`Self::evict_subtree`] instead, so a finished task stays in the graph.
    pub fn release_subtree(&self, task_iri: &str) -> Result<usize, CoreError> {
        let mut released = 0;

        let mut all_node_iris = Vec::new();
        let mut tasks_to_release = vec![task_iri.to_string()];

        {
            let tree = self.task_tree.read();
            let mut idx = 0;
            while idx < tasks_to_release.len() {
                if let Some(node) = tree.get(&tasks_to_release[idx]) {
                    all_node_iris.extend(node.node_iris.iter().cloned());
                    tasks_to_release.extend(node.children.iter().cloned());
                }
                idx += 1;
            }
        }

        for iri in &all_node_iris {
            if self.delete_node(iri).unwrap_or(false) {
                released += 1;
            }
        }

        {
            let mut tree = self.task_tree.write();
            for task in &tasks_to_release {
                tree.remove(task);
            }
        }

        Ok(released)
    }

    pub fn register_task(&self, task_iri: &str, parent: Option<String>) {
        let mut tree = self.task_tree.write();
        let tree_node = tree
            .entry(task_iri.to_string())
            .or_insert_with(|| TaskTreeNode {
                task_iri: task_iri.to_string(),
                parent: parent.clone(),
                children: Vec::new(),
                dependencies: Vec::new(),
                dependents: Vec::new(),
                status: "running".to_string(),
                node_iris: Vec::new(),
            });
        tree_node.parent = parent.clone();

        if let Some(parent_iri) = &parent {
            if let Some(parent_node) = tree.get_mut(parent_iri) {
                if !parent_node.children.contains(&task_iri.to_string()) {
                    parent_node.children.push(task_iri.to_string());
                }
            }
        }
    }

    pub fn complete_task(&self, task_iri: &str, status: &str) {
        let mut tree = self.task_tree.write();
        if let Some(node) = tree.get_mut(task_iri) {
            node.status = status.to_string();
        }
    }

    pub fn sparql_update(&self, sparql: &str) -> Result<(), CoreError> {
        self.store
            .update(sparql)
            .map_err(|e| CoreError::SparqlError {
                message: format!("SPARQL UPDATE failed: {}", e),
            })?;
        debug!(sparql_len = sparql.len(), "SPARQL UPDATE");
        Ok(())
    }

    #[allow(deprecated)]
    pub fn query(&self, sparql: &str) -> Result<Vec<serde_json::Value>, CoreError> {
        let results = self.store.query(sparql)?;
        Self::query_results_to_json(results)
    }

    /// Run `sparql` with the given variables bound to RDF terms through an
    /// inline `VALUES` block at the top of the `WHERE` group. IRIs are
    /// validated and literals are serialized by the RDF model, so values can
    /// never change the query structure.
    pub fn query_with_bindings(
        &self,
        sparql: &str,
        bindings: &[(&str, ScopeTerm<'_>)],
    ) -> Result<Vec<serde_json::Value>, CoreError> {
        let sparql_error = |e: String| CoreError::SparqlError { message: e };
        let mut vars = Vec::with_capacity(bindings.len());
        let mut terms = Vec::with_capacity(bindings.len());
        for (name, value) in bindings {
            let variable =
                oxigraph::model::Variable::new(*name).map_err(|e| sparql_error(e.to_string()))?;
            let term = match value {
                ScopeTerm::Iri(iri) => oxigraph::model::NamedNode::new(*iri)
                    .map_err(|e| sparql_error(e.to_string()))?
                    .to_string(),
                ScopeTerm::Literal(v) => {
                    oxigraph::model::Literal::new_simple_literal(*v).to_string()
                }
            };
            vars.push(variable.to_string());
            terms.push(term);
        }
        let where_at = sparql
            .find("WHERE")
            .and_then(|w| sparql[w..].find('{').map(|b| w + b + 1))
            .ok_or_else(|| sparql_error("query has no WHERE group".to_string()))?;
        let bound = format!(
            "{} VALUES ({}) {{ ({}) }} {}",
            &sparql[..where_at],
            vars.join(" "),
            terms.join(" "),
            &sparql[where_at..]
        );
        self.query(&bound)
    }

    fn query_results_to_json(
        results: QueryResults<'_>,
    ) -> Result<Vec<serde_json::Value>, CoreError> {
        let mut values = Vec::new();

        match results {
            QueryResults::Solutions(solutions) => {
                for solution in solutions {
                    let solution = solution?;
                    let mut obj = serde_json::Map::new();
                    for (var, value) in solution.iter() {
                        obj.insert(
                            var.to_string(),
                            serde_json::Value::String(value.to_string()),
                        );
                    }
                    values.push(serde_json::Value::Object(obj));
                }
            }
            QueryResults::Graph(graph) => {
                for triple in graph {
                    let triple = triple?;
                    let mut obj = serde_json::Map::new();
                    obj.insert(
                        "subject".to_string(),
                        serde_json::Value::String(triple.subject.to_string()),
                    );
                    obj.insert(
                        "predicate".to_string(),
                        serde_json::Value::String(triple.predicate.to_string()),
                    );
                    obj.insert(
                        "object".to_string(),
                        serde_json::Value::String(triple.object.to_string()),
                    );
                    values.push(serde_json::Value::Object(obj));
                }
            }
            QueryResults::Boolean(b) => {
                values.push(serde_json::json!({"result": b}));
            }
        }

        Ok(values)
    }

    pub fn query_nodes(&self, task_iri: &str) -> Result<Vec<Arc<Node>>, CoreError> {
        let node_iris = self.get_task_nodes(task_iri);
        let mut nodes = Vec::new();
        for iri in node_iris {
            if let Some(node) = self.node_cache.get(&iri) {
                nodes.push(node.clone());
            }
        }
        Ok(nodes)
    }

    /// Query nodes with optional multi-dimensional filtering.
    ///
    /// When filter fields are set, returns only nodes matching ALL criteria (intersection).
    /// When no filter fields are set, returns ALL nodes (same as query_nodes()).
    /// Unrecognized role strings are silently ignored (no match returned).
    pub fn query_nodes_filtered(
        &self,
        task_iri: &str,
        filter: &QueryFilter,
    ) -> Result<Vec<Arc<Node>>, CoreError> {
        let all_iris: Vec<String> = self
            .task_nodes
            .read()
            .get(task_iri)
            .cloned()
            .unwrap_or_default();

        if all_iris.is_empty() {
            return Ok(Vec::new());
        }

        let mut filtered: Option<Vec<String>> = None;

        if let Some(role) = &filter.role {
            let role_iris = self
                .role_index
                .read()
                .get(&(task_iri.to_string(), *role))
                .cloned()
                .unwrap_or_default();
            filtered = Some(filtered.map_or(role_iris.clone(), |f| {
                f.into_iter()
                    .filter(|iri| role_iris.contains(iri))
                    .collect()
            }));
        }

        if let Some(cycle_id) = &filter.cycle_id {
            let cycle_iris = self
                .cycle_index
                .read()
                .get(&(task_iri.to_string(), cycle_id.clone()))
                .cloned()
                .unwrap_or_default();
            filtered = Some(filtered.map_or(cycle_iris.clone(), |f| {
                f.into_iter()
                    .filter(|iri| cycle_iris.contains(iri))
                    .collect()
            }));
        }

        if let Some(node_type) = &filter.node_type {
            let type_iris = self
                .type_index
                .read()
                .get(&(task_iri.to_string(), node_type.clone()))
                .cloned()
                .unwrap_or_default();
            filtered = Some(filtered.map_or(type_iris.clone(), |f| {
                f.into_iter()
                    .filter(|iri| type_iris.contains(iri))
                    .collect()
            }));
        }

        let target_iris = filtered.unwrap_or(all_iris);

        let mut nodes = Vec::with_capacity(target_iris.len());
        for iri in target_iris {
            if let Some(node) = self.node_cache.get(&iri) {
                nodes.push(node.clone());
            }
        }
        Ok(nodes)
    }

    /// Returns only nodes that may be injected into `scope.agent_id`'s prompt.
    ///
    /// Nodes are agent-private by default. A node authored by another agent is
    /// eligible only when its author explicitly marked it `"shared"` and its
    /// recorded tenant/project scope matches the reader's verified claims.
    /// Missing provenance fails closed.
    pub fn query_prompt_nodes(
        &self,
        task_iri: &str,
        filter: &QueryFilter,
        scope: PromptReadScope<'_>,
    ) -> Result<Vec<Arc<Node>>, CoreError> {
        let nodes = self.query_nodes_filtered(task_iri, filter)?;
        Ok(nodes
            .into_iter()
            .filter(|node| node_visible_in_prompt(node, scope))
            .collect())
    }

    pub fn get_task_nodes(&self, task_iri: &str) -> Vec<String> {
        self.task_nodes
            .read()
            .get(task_iri)
            .cloned()
            .unwrap_or_default()
    }

    pub fn node_count(&self) -> u64 {
        self.node_count.load(Ordering::Relaxed)
    }

    /// Lightweight readiness probe: wait briefly for the terminal lock, then
    /// read the store without holding that lock.
    ///
    /// A short cancel or terminal write can finish inside the wait. The store
    /// query does not keep `terminal_lock`, so a slow query cannot block
    /// cancel or a terminal write. A lock that stays busy past the wait makes
    /// the probe report not ready.
    pub fn probe_ready(&self) -> bool {
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(200);
        loop {
            match self.terminal_lock.try_lock() {
                Ok(guard) => {
                    drop(guard);
                    break;
                }
                Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                    drop(poisoned.into_inner());
                    break;
                }
                Err(std::sync::TryLockError::WouldBlock) => {
                    if std::time::Instant::now() >= deadline {
                        return false;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            }
        }
        self.query("SELECT ?s WHERE { ?s ?p ?o } LIMIT 1").is_ok()
    }

    /// Test helper: hold `terminal_lock` so a readiness probe can time out.
    #[cfg(test)]
    pub fn hold_terminal_lock_for_test(&self) -> std::sync::MutexGuard<'_, ()> {
        self.terminal_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    pub fn total_bytes(&self) -> u64 {
        self.total_bytes.load(Ordering::Relaxed)
    }

    /// Auto garbage collection: release completed task nodes with no remaining references
    pub fn gc_completed_tasks(&self) -> Result<usize, CoreError> {
        let mut released = 0;
        let mut tasks_to_release = Vec::new();

        {
            let tree = self.task_tree.read();
            for (task_iri, node) in tree.iter() {
                if (node.status == "completed" || node.status == "failed")
                    && node.children.is_empty()
                {
                    tasks_to_release.push(task_iri.clone());
                }
            }
        }

        for task_iri in &tasks_to_release {
            // Automatic GC only drops the working cache. Persistent task
            // records stay until an explicit `release_subtree` / `delete_node`.
            match self.evict_subtree(task_iri) {
                Ok(count) => released += count,
                Err(e) => {
                    warn!(task_iri = %task_iri, error = %e, "Failed to release completed task");
                }
            }
        }

        if released > 0 {
            debug!(
                released = released,
                tasks = tasks_to_release.len(),
                "Auto GC completed"
            );
        }

        Ok(released)
    }

    /// Check and return tasks that need garbage collection
    pub fn get_gc_candidates(&self) -> Vec<(String, String)> {
        let tree = self.task_tree.read();
        tree.iter()
            .filter(|(_, node)| {
                (node.status == "completed" || node.status == "failed") && node.children.is_empty()
            })
            .map(|(iri, node)| (iri.clone(), node.status.clone()))
            .collect()
    }

    pub fn clear(&self) {
        self.node_cache.clear();
        self.task_nodes.write().clear();
        self.task_tree.write().clear();
        self.role_index.write().clear();
        self.cycle_index.write().clear();
        self.type_index.write().clear();
        self.node_count.store(0, Ordering::Relaxed);
        self.total_bytes.store(0, Ordering::Relaxed);
        self.server_task_iris.clear();

        if let Err(e) = self.store.update("DELETE WHERE { ?s ?p ?o . }") {
            warn!(error = %e, "Failed to clear oxigraph store");
        }
        for graph in [TASK_ARCHIVE_GRAPH, TASK_RECORD_GRAPH] {
            let graph_clear = format!("DELETE WHERE {{ GRAPH <{graph}> {{ ?s ?p ?o . }} }}");
            if let Err(e) = self.store.update(&graph_clear) {
                warn!(error = %e, "Failed to clear server task graph");
            }
        }
    }

    pub fn write_node_to_graph(
        &self,
        node_iri: &str,
        json_ld: &str,
        graph_name: &str,
        config: &CoreConfig,
    ) -> Result<(), CoreError> {
        let size = json_ld.len();

        if size > config.max_node_size {
            return Err(CoreError::NodeTooLarge {
                size,
                max: config.max_node_size,
            });
        }

        let parsed: serde_json::Value =
            serde_json::from_str(json_ld).map_err(|e| CoreError::InvalidJsonLd {
                message: format!("JSON parse error: {}", e),
            })?;

        let task_iri = extract_task_iri(node_iri);
        let is_update = self.node_cache.contains_key(node_iri);
        let jsonld_types = extract_jsonld_types(&parsed);

        let node = Node {
            iri: node_iri.to_string(),
            json_ld: json_ld.to_string(),
            size,
            created_at: jiff::Timestamp::now(),
            created_by: parsed
                .get("created_by")
                .and_then(|v| v.as_str())
                .map(String::from),
            tags: parsed
                .get("tags")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default(),
            node_type: jsonld_types.first().cloned(),
            dirty: is_update,
            mesi_state: if is_update {
                MesiState::Modified
            } else {
                MesiState::Shared
            },
            parent_task: task_iri.clone(),
            named_graph: Some(graph_name.to_string()),
            jsonld_types: jsonld_types.clone(),
        };

        self.node_cache.insert(node_iri.to_string(), Arc::new(node));

        // Defer Oxigraph sync to background thread (avoids blocking the write path)
        let store = self.store.clone();
        let iri = node_iri.to_string();
        let gname = graph_name.to_string();
        let parsed_json = parsed.clone();
        if std::env::var("CARGO_MANIFEST_DIR").is_ok() {
            if let Err(e) =
                Self::sync_to_oxigraph_with_graph_sync(&store, &iri, &parsed_json, &gname)
            {
                warn!(error = %e, node_iri = %iri, graph = %gname, "Oxigraph sync failed in test mode");
            }
        } else {
            let handle = std::thread::spawn(move || {
                if let Err(e) =
                    Self::sync_to_oxigraph_with_graph_sync(&store, &iri, &parsed_json, &gname)
                {
                    warn!(error = %e, node_iri = %iri, graph = %gname, "Background Oxigraph sync failed");
                }
            });
            self.pending_syncs.lock().unwrap().push(handle);
        }

        if let Some(task_iri) = &task_iri {
            let mut task_nodes = self.task_nodes.write();
            let entry = task_nodes.entry(task_iri.clone()).or_default();
            if !entry.contains(&node_iri.to_string()) {
                entry.push(node_iri.to_string());
            }

            let mut tree = self.task_tree.write();
            let tree_node = tree
                .entry(task_iri.clone())
                .or_insert_with(|| TaskTreeNode {
                    task_iri: task_iri.clone(),
                    parent: None,
                    children: Vec::new(),
                    dependencies: Vec::new(),
                    dependents: Vec::new(),
                    status: "running".to_string(),
                    node_iris: Vec::new(),
                });
            if !tree_node.node_iris.contains(&node_iri.to_string()) {
                tree_node.node_iris.push(node_iri.to_string());
            }
        }

        // Secondary indices for named-graph write (same logic as write_node)
        if let Some(task_iri) = &task_iri {
            if let Some(role_str) = parsed.get("role").and_then(|v| v.as_str()) {
                if let Ok(role) = role_str.parse::<AgentRole>() {
                    let mut idx = self.role_index.write();
                    let entry = idx.entry((task_iri.clone(), role)).or_default();
                    if !entry.contains(&node_iri.to_string()) {
                        entry.push(node_iri.to_string());
                    }
                }
            }
            if let Some(cycle_id) = parsed.get("cycle_id").and_then(|v| v.as_str()) {
                let mut idx = self.cycle_index.write();
                let entry = idx
                    .entry((task_iri.clone(), cycle_id.to_string()))
                    .or_default();
                if !entry.contains(&node_iri.to_string()) {
                    entry.push(node_iri.to_string());
                }
            }
            if let Some(node_type) = jsonld_types.first() {
                let mut idx = self.type_index.write();
                let entry = idx
                    .entry((task_iri.clone(), node_type.clone()))
                    .or_default();
                if !entry.contains(&node_iri.to_string()) {
                    entry.push(node_iri.to_string());
                }
            }
        }

        if !is_update {
            self.node_count.fetch_add(1, Ordering::Relaxed);
        }
        self.total_bytes.fetch_add(size as u64, Ordering::Relaxed);

        debug!(node_iri = %node_iri, graph = %graph_name, size = size, "Node written to named graph");
        Ok(())
    }

    /// Background-sync to Oxigraph with named graph (called from std::thread::spawn).
    fn sync_to_oxigraph_with_graph_sync(
        store: &Store,
        node_iri: &str,
        parsed: &serde_json::Value,
        graph_name: &str,
    ) -> Result<(), CoreError> {
        let triples = Self::build_triples(node_iri, parsed);

        if !triples.is_empty() {
            let subject = format!("<{}>", node_iri);
            let graph = format!("<{}>", graph_name);
            let combined_sparql =
                format!(
                "DELETE WHERE {{ GRAPH {} {{ {} ?p ?o . }} }}; INSERT DATA {{ GRAPH {} {{ {} }} }}",
                graph, subject, graph, triples.join("\n")
            );
            store
                .update(&combined_sparql)
                .map_err(|e| CoreError::SparqlError {
                    message: format!(
                        "Failed to execute atomic DELETE+INSERT in named graph: {}",
                        e
                    ),
                })?;
        }

        Ok(())
    }

    /// Wait for all pending background Oxigraph syncs to complete.
    /// Useful before querying Oxigraph directly after writes.
    pub fn flush_oxigraph(&self) {
        let handles = std::mem::take(&mut *self.pending_syncs.lock().unwrap());
        for h in handles {
            let _ = h.join();
        }
    }

    pub fn query_graph(
        &self,
        graph_name: &str,
        sparql: &str,
    ) -> Result<Vec<serde_json::Value>, CoreError> {
        let graph_sparql = if sparql.to_uppercase().contains("GRAPH") {
            sparql.to_string()
        } else {
            let graph = format!("<{}>", graph_name);
            format!("SELECT * WHERE {{ GRAPH {} {{ {} }} }}", graph, sparql)
        };

        self.query(&graph_sparql)
    }

    #[instrument(skip(self, nodes, config))]
    pub fn write_nodes_batch(
        &self,
        nodes: Vec<(String, String)>,
        config: &CoreConfig,
    ) -> Result<Vec<Result<(), CoreError>>, CoreError> {
        let mut validated = Vec::with_capacity(nodes.len());
        for (i, (node_iri, json_ld)) in nodes.iter().enumerate() {
            let size = json_ld.len();
            if size > config.max_node_size {
                return Err(CoreError::NodeTooLarge {
                    size,
                    max: config.max_node_size,
                });
            }

            let parsed: serde_json::Value =
                serde_json::from_str(json_ld).map_err(|e| CoreError::InvalidJsonLd {
                    message: format!("Batch item {} JSON parse error: {}", i, e),
                })?;

            validated.push((node_iri.clone(), json_ld.clone(), parsed));
        }

        let mut delete_parts = Vec::with_capacity(validated.len());
        let mut insert_parts = Vec::new();

        for (node_iri, _, parsed) in &validated {
            let subject = format!("<{}>", node_iri);
            let triples = Self::build_triples(node_iri, parsed);
            if !triples.is_empty() {
                delete_parts.push(format!("DELETE WHERE {{ {} ?p ?o . }}", subject));
                insert_parts.push(format!("INSERT DATA {{ {} }}", triples.join("\n")));
            }
        }

        if !delete_parts.is_empty() || !insert_parts.is_empty() {
            let mut combined_parts = delete_parts;
            combined_parts.extend(insert_parts);
            let combined_sparql = combined_parts.join("; ");
            self.store
                .update(&combined_sparql)
                .map_err(|e| CoreError::SparqlError {
                    message: format!("Failed to execute batch atomic DELETE+INSERT: {}", e),
                })?;
        }

        let mut results = Vec::with_capacity(validated.len());
        for (node_iri, json_ld, parsed) in &validated {
            let size = json_ld.len();
            let task_iri = extract_task_iri(node_iri);
            let is_update = self.node_cache.contains_key(node_iri);
            let jsonld_types = extract_jsonld_types(parsed);

            let node = Node {
                iri: node_iri.clone(),
                json_ld: json_ld.clone(),
                size,
                created_at: jiff::Timestamp::now(),
                created_by: parsed
                    .get("created_by")
                    .and_then(|v| v.as_str())
                    .map(String::from),
                tags: parsed
                    .get("tags")
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default(),
                node_type: jsonld_types.first().cloned(),
                dirty: is_update,
                mesi_state: if is_update {
                    MesiState::Modified
                } else {
                    MesiState::Shared
                },
                parent_task: task_iri.clone(),
                named_graph: parsed
                    .get("named_graph")
                    .and_then(|v| v.as_str())
                    .map(String::from),
                jsonld_types: jsonld_types.clone(),
            };

            self.node_cache.insert(node_iri.clone(), Arc::new(node));

            if let Some(task_iri) = &task_iri {
                let mut task_nodes = self.task_nodes.write();
                let entry = task_nodes.entry(task_iri.clone()).or_default();
                if !entry.contains(&node_iri.to_string()) {
                    entry.push(node_iri.to_string());
                }

                let mut tree = self.task_tree.write();
                let tree_node = tree
                    .entry(task_iri.clone())
                    .or_insert_with(|| TaskTreeNode {
                        task_iri: task_iri.clone(),
                        parent: None,
                        children: Vec::new(),
                        dependencies: Vec::new(),
                        dependents: Vec::new(),
                        status: "running".to_string(),
                        node_iris: Vec::new(),
                    });
                if !tree_node.node_iris.contains(&node_iri.to_string()) {
                    tree_node.node_iris.push(node_iri.to_string());
                }
            }

            if !is_update {
                self.node_count.fetch_add(1, Ordering::Relaxed);
            }
            self.total_bytes.fetch_add(size as u64, Ordering::Relaxed);

            results.push(Ok(()));
        }

        debug!(count = results.len(), "Batch write nodes completed");
        Ok(results)
    }

    #[instrument(skip(self, nodes, config))]
    pub fn write_batch_to_graphs(
        &self,
        nodes: Vec<(String, String, String)>,
        config: &CoreConfig,
    ) -> Result<usize, CoreError> {
        let mut validated = Vec::with_capacity(nodes.len());
        for (i, (node_iri, json_ld, graph_name)) in nodes.iter().enumerate() {
            let size = json_ld.len();
            if size > config.max_node_size {
                return Err(CoreError::NodeTooLarge {
                    size,
                    max: config.max_node_size,
                });
            }

            let parsed: serde_json::Value =
                serde_json::from_str(json_ld).map_err(|e| CoreError::InvalidJsonLd {
                    message: format!("Batch item {} JSON parse error: {}", i, e),
                })?;

            validated.push((
                node_iri.clone(),
                json_ld.clone(),
                graph_name.clone(),
                parsed,
            ));
        }

        let mut delete_parts = Vec::with_capacity(validated.len());
        let mut insert_parts = Vec::new();

        for (node_iri, _, graph_name, parsed) in &validated {
            let subject = format!("<{}>", node_iri);
            let graph = format!("<{}>", graph_name);
            let triples = Self::build_triples(node_iri, parsed);
            if !triples.is_empty() {
                delete_parts.push(format!(
                    "DELETE WHERE {{ GRAPH {} {{ {} ?p ?o . }} }}",
                    graph, subject
                ));
                insert_parts.push(format!(
                    "INSERT DATA {{ GRAPH {} {{ {} }} }}",
                    graph,
                    triples.join("\n")
                ));
            }
        }

        if !delete_parts.is_empty() || !insert_parts.is_empty() {
            let mut combined_parts = delete_parts;
            combined_parts.extend(insert_parts);
            let combined_sparql = combined_parts.join("; ");
            self.store
                .update(&combined_sparql)
                .map_err(|e| CoreError::SparqlError {
                    message: format!(
                        "Failed to execute batch atomic DELETE+INSERT in named graphs: {}",
                        e
                    ),
                })?;
        }

        let mut success_count = 0;
        for (node_iri, json_ld, graph_name, parsed) in &validated {
            let size = json_ld.len();
            let task_iri = extract_task_iri(node_iri);
            let is_update = self.node_cache.contains_key(node_iri);
            let jsonld_types = extract_jsonld_types(parsed);

            let node = Node {
                iri: node_iri.clone(),
                json_ld: json_ld.clone(),
                size,
                created_at: jiff::Timestamp::now(),
                created_by: parsed
                    .get("created_by")
                    .and_then(|v| v.as_str())
                    .map(String::from),
                tags: parsed
                    .get("tags")
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default(),
                node_type: jsonld_types.first().cloned(),
                dirty: is_update,
                mesi_state: if is_update {
                    MesiState::Modified
                } else {
                    MesiState::Shared
                },
                parent_task: task_iri.clone(),
                named_graph: Some(graph_name.clone()),
                jsonld_types: jsonld_types.clone(),
            };

            self.node_cache.insert(node_iri.clone(), Arc::new(node));

            if let Some(task_iri) = &task_iri {
                let mut task_nodes = self.task_nodes.write();
                let entry = task_nodes.entry(task_iri.clone()).or_default();
                if !entry.contains(&node_iri.to_string()) {
                    entry.push(node_iri.to_string());
                }

                let mut tree = self.task_tree.write();
                let tree_node = tree
                    .entry(task_iri.clone())
                    .or_insert_with(|| TaskTreeNode {
                        task_iri: task_iri.clone(),
                        parent: None,
                        children: Vec::new(),
                        dependencies: Vec::new(),
                        dependents: Vec::new(),
                        status: "running".to_string(),
                        node_iris: Vec::new(),
                    });
                if !tree_node.node_iris.contains(&node_iri.to_string()) {
                    tree_node.node_iris.push(node_iri.to_string());
                }
            }

            // Secondary indices for write_batch_to_graphs (same logic as write_node)
            if let Some(task_iri) = &task_iri {
                if let Some(role_str) = parsed.get("role").and_then(|v| v.as_str()) {
                    if let Ok(role) = role_str.parse::<AgentRole>() {
                        let mut idx = self.role_index.write();
                        let entry = idx.entry((task_iri.clone(), role)).or_default();
                        if !entry.contains(&node_iri.to_string()) {
                            entry.push(node_iri.to_string());
                        }
                    }
                }
                if let Some(cycle_id) = parsed.get("cycle_id").and_then(|v| v.as_str()) {
                    let mut idx = self.cycle_index.write();
                    let entry = idx
                        .entry((task_iri.clone(), cycle_id.to_string()))
                        .or_default();
                    if !entry.contains(&node_iri.to_string()) {
                        entry.push(node_iri.to_string());
                    }
                }
                if let Some(node_type) = jsonld_types.first() {
                    let mut idx = self.type_index.write();
                    let entry = idx
                        .entry((task_iri.clone(), node_type.clone()))
                        .or_default();
                    if !entry.contains(&node_iri.to_string()) {
                        entry.push(node_iri.to_string());
                    }
                }
            }

            if !is_update {
                self.node_count.fetch_add(1, Ordering::Relaxed);
            }
            self.total_bytes.fetch_add(size as u64, Ordering::Relaxed);

            success_count += 1;
        }

        debug!(count = success_count, "Batch write to graphs completed");
        Ok(success_count)
    }

    pub fn query_by_types(&self, types: &[String]) -> Result<Vec<Arc<Node>>, CoreError> {
        if types.is_empty() {
            return Ok(Vec::new());
        }

        let type_filters: Vec<String> = types
            .iter()
            .map(|t| {
                if t.contains("://") {
                    format!("<{}>", t)
                } else {
                    format!("<https://wildagentos.org/type/{}>", t)
                }
            })
            .collect();

        let sparql = format!(
            "SELECT DISTINCT ?s WHERE {{ {} }}",
            type_filters
                .iter()
                .map(|t| format!("{{ ?s a {} }}", t))
                .collect::<Vec<_>>()
                .join(" UNION ")
        );

        let results = self.query(&sparql)?;

        let mut nodes = Vec::new();
        for result in results {
            if let Some(iri_value) = result.get("?s").and_then(|v| v.as_str()) {
                let iri = iri_value.trim_start_matches('<').trim_end_matches('>');
                if let Some(node) = self.node_cache.get(iri) {
                    nodes.push(node.clone());
                }
            }
        }

        debug!(types = ?types, count = nodes.len(), "Query by types completed");
        Ok(nodes)
    }

    pub fn check_permission(
        &self,
        agent_role: &str,
        graph_name: &str,
        permission: GraphPermission,
    ) -> bool {
        self.permission_matrix
            .check_permission(agent_role, graph_name, permission)
    }

    pub fn get_permission_matrix(&self) -> &PermissionMatrix {
        &self.permission_matrix
    }

    // ========== Agent Situational Awareness ==========

    pub fn register_agent(&self, agent_id: &str, role: &str, task_iri: &str) {
        let mut registry = self.agent_registry.write();
        let now = jiff::Timestamp::now();
        registry.insert(
            agent_id.to_string(),
            AgentStatus {
                agent_id: agent_id.to_string(),
                agent_role: role.to_string(),
                task_iri: task_iri.to_string(),
                status: AgentActivity::Idle,
                started_at: now,
                last_heartbeat: now,
                current_operation: None,
                resource_locks: Vec::new(),
            },
        );
        debug!(agent_id = %agent_id, role = %role, "Agent registered in battle map");
    }

    pub fn update_agent_heartbeat(&self, agent_id: &str) {
        let mut registry = self.agent_registry.write();
        if let Some(status) = registry.get_mut(agent_id) {
            status.last_heartbeat = jiff::Timestamp::now();
        }
    }

    pub fn update_agent_status(
        &self,
        agent_id: &str,
        status: AgentActivity,
        operation: Option<&str>,
    ) {
        let mut registry = self.agent_registry.write();
        if let Some(s) = registry.get_mut(agent_id) {
            s.status = status;
            s.current_operation = operation.map(|o| o.to_string());
            s.last_heartbeat = jiff::Timestamp::now();
        }
    }

    pub fn get_agent_status(&self, agent_id: &str) -> Option<AgentStatus> {
        self.agent_registry.read().get(agent_id).cloned()
    }

    pub fn list_active_agents(&self) -> Vec<AgentStatus> {
        self.agent_registry.read().values().cloned().collect()
    }

    pub fn unregister_agent(&self, agent_id: &str) {
        let mut registry = self.agent_registry.write();
        if let Some(status) = registry.remove(agent_id) {
            debug!(agent_id = %agent_id, task_iri = %status.task_iri, "Agent unregistered from battle map");
        }
    }

    pub fn detect_stale_agents(&self, max_idle_seconds: i64) -> Vec<String> {
        let now = jiff::Timestamp::now();
        let mut stale = Vec::new();
        let registry = self.agent_registry.read();
        for (id, status) in registry.iter() {
            let elapsed = now.duration_since(status.last_heartbeat).as_secs();
            if elapsed > max_idle_seconds {
                stale.push(id.clone());
            }
        }
        stale
    }

    // ========== Resource Lock Management ==========

    pub fn acquire_resource(&self, lock: ResourceLock) -> Result<bool, CoreError> {
        let mut locks = self.resource_locks.write();

        // Check conflict: same resource and mutually exclusive lock types
        let has_conflict = locks.iter().any(|existing| {
            existing.resource_id == lock.resource_id
                && existing.acquired_by != lock.acquired_by
                && (lock.lock_type == LockType::Exclusive
                    || existing.lock_type == LockType::Exclusive
                    || (lock.lock_type == LockType::Write && existing.lock_type == LockType::Write))
        });

        if has_conflict {
            return Ok(false);
        }

        locks.push(lock);
        Ok(true)
    }

    pub fn release_resource(&self, agent_id: &str, resource_id: &str) {
        let mut locks = self.resource_locks.write();
        locks.retain(|l| !(l.acquired_by == agent_id && l.resource_id == resource_id));
    }

    pub fn release_agent_resources(&self, agent_id: &str) {
        let mut locks = self.resource_locks.write();
        locks.retain(|l| l.acquired_by != agent_id);
    }

    pub fn list_resource_locks(&self) -> Vec<ResourceLock> {
        self.resource_locks.read().clone()
    }

    pub fn check_resource_available(&self, resource_id: &str, requested_lock: LockType) -> bool {
        let locks = self.resource_locks.read();
        !locks.iter().any(|existing| {
            existing.resource_id == resource_id
                && (requested_lock == LockType::Exclusive
                    || existing.lock_type == LockType::Exclusive
                    || (requested_lock == LockType::Write && existing.lock_type == LockType::Write))
        })
    }

    // ========== Cross-task Dependencies ==========

    pub fn add_task_dependency(&self, task_iri: &str, depends_on: &str) {
        let mut tree = self.task_tree.write();
        if let Some(node) = tree.get_mut(task_iri) {
            if !node.dependencies.contains(&depends_on.to_string()) {
                node.dependencies.push(depends_on.to_string());
            }
        }
        if let Some(dep_node) = tree.get_mut(depends_on) {
            if !dep_node.dependents.contains(&task_iri.to_string()) {
                dep_node.dependents.push(task_iri.to_string());
            }
        }
    }

    pub fn remove_task_dependency(&self, task_iri: &str, depends_on: &str) {
        let mut tree = self.task_tree.write();
        if let Some(node) = tree.get_mut(task_iri) {
            node.dependencies.retain(|d| d != depends_on);
        }
        if let Some(dep_node) = tree.get_mut(depends_on) {
            dep_node.dependents.retain(|d| d != task_iri);
        }
    }

    pub fn get_task_dependencies(&self, task_iri: &str) -> Vec<String> {
        self.task_tree
            .read()
            .get(task_iri)
            .map(|n| n.dependencies.clone())
            .unwrap_or_default()
    }

    pub fn get_task_dependents(&self, task_iri: &str) -> Vec<String> {
        self.task_tree
            .read()
            .get(task_iri)
            .map(|n| n.dependents.clone())
            .unwrap_or_default()
    }

    pub fn get_task_dag(&self, task_iri: &str) -> Result<Vec<Vec<String>>, CoreError> {
        let tree = self.task_tree.read();

        // Build adjacency and collect all reachable nodes via dependencies
        let mut reachable = std::collections::HashSet::new();
        let mut queue = std::collections::VecDeque::new();
        queue.push_back(task_iri.to_string());

        while let Some(current) = queue.pop_front() {
            if reachable.contains(&current) {
                continue;
            }
            reachable.insert(current.clone());
            if let Some(node) = tree.get(&current) {
                for dep in &node.dependencies {
                    queue.push_back(dep.clone());
                }
                for dep in &node.dependents {
                    queue.push_back(dep.clone());
                }
                for child in &node.children {
                    queue.push_back(child.clone());
                }
                if let Some(parent) = &node.parent {
                    queue.push_back(parent.clone());
                }
            }
        }

        if reachable.is_empty() {
            return Ok(Vec::new());
        }

        // Kahn's algorithm: compute in-degree within the reachable subgraph
        // Edge direction: dependency -> dependent means "dependency must finish before dependent"
        let mut in_degree: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        let mut adj: std::collections::HashMap<String, Vec<String>> =
            std::collections::HashMap::new();

        for iri in &reachable {
            in_degree.entry(iri.clone()).or_insert(0);
            adj.entry(iri.clone()).or_default();
        }

        for iri in &reachable {
            if let Some(node) = tree.get(iri) {
                // Dependencies: edge from dep -> current (dep must finish before current)
                for dep in &node.dependencies {
                    if reachable.contains(dep) {
                        adj.entry(dep.clone()).or_default().push(iri.clone());
                        *in_degree.entry(iri.clone()).or_insert(0) += 1;
                    }
                }
                // Parent-child: parent -> child
                if let Some(parent) = &node.parent {
                    if reachable.contains(parent) {
                        adj.entry(parent.clone()).or_default().push(iri.clone());
                        *in_degree.entry(iri.clone()).or_insert(0) += 1;
                    }
                }
            }
        }

        let mut layers = Vec::new();
        let mut current_layer: Vec<String> = in_degree
            .iter()
            .filter(|(_, &deg)| deg == 0)
            .map(|(iri, _)| iri.clone())
            .collect();
        current_layer.sort();

        let mut remaining: std::collections::HashSet<String> = reachable
            .iter()
            .filter(|iri| {
                let deg = in_degree.get(*iri).copied().unwrap_or(0);
                deg > 0
            })
            .cloned()
            .collect();

        // Track processed in-degree (mutable)
        let mut current_in_degree = in_degree.clone();

        while !current_layer.is_empty() {
            layers.push(current_layer.clone());

            let mut next_layer = Vec::new();
            for node_iri in &current_layer {
                if let Some(neighbors) = adj.get(node_iri) {
                    for next in neighbors {
                        if let Some(deg) = current_in_degree.get_mut(next) {
                            *deg = deg.saturating_sub(1);
                            if *deg == 0 {
                                next_layer.push(next.clone());
                                remaining.remove(next);
                            }
                        }
                    }
                }
            }
            next_layer.sort();
            current_layer = next_layer;
        }

        Ok(layers)
    }

    // ========== blackboard:shared Coordination Zone ==========

    pub fn publish_coordination(&self, msg: &CoordinationMessage) -> Result<(), CoreError> {
        let iri = format!("iri://coordination/{}", uuid::Uuid::new_v4().hyphenated());
        let json_ld = serde_json::json!({
            "@id": &iri,
            "@type": "CoordinationMessage",
            "from_agent": msg.from_agent,
            "msg_type": format!("{:?}", msg.msg_type),
            "payload": msg.payload,
            "timestamp": msg.timestamp.strftime("%Y-%m-%dT%H:%M:%S%.f%:z").to_string(),
        });
        let config = CoreConfig {
            max_node_size: 65536,
            ..CoreConfig::default()
        };
        self.write_node_to_graph(&iri, &json_ld.to_string(), "blackboard:shared", &config)
    }

    pub fn read_coordination_messages(&self) -> Result<Vec<CoordinationMessage>, CoreError> {
        self.read_coordination_messages_since(&jiff::Timestamp::UNIX_EPOCH)
    }

    pub fn read_coordination_messages_since(
        &self,
        since: &jiff::Timestamp,
    ) -> Result<Vec<CoordinationMessage>, CoreError> {
        let subjects = self
            .query("SELECT DISTINCT ?s WHERE { GRAPH <blackboard:shared> { ?s a ?type } } LIMIT 50")
            .unwrap_or_default();

        let mut msgs = Vec::new();
        for r in &subjects {
            if let Some(s_val) = r.get("?s").and_then(|v| v.as_str()) {
                let iri = s_val.trim_start_matches('<').trim_end_matches('>');
                if iri.starts_with("iri://coordination/") {
                    if let Ok(Some(node)) = self.read_node(iri) {
                        if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&node.json_ld)
                        {
                            let from_agent = parsed
                                .get("from_agent")
                                .and_then(|v| v.as_str())
                                .unwrap_or("unknown");
                            let msg_type_str = parsed
                                .get("msg_type")
                                .and_then(|v| v.as_str())
                                .unwrap_or("TaskAnnouncement");
                            let payload = parsed
                                .get("payload")
                                .cloned()
                                .unwrap_or(serde_json::Value::Null);
                            let ts = parsed
                                .get("timestamp")
                                .and_then(|v| v.as_str())
                                .and_then(|s| s.parse::<jiff::Timestamp>().ok())
                                .unwrap_or_else(jiff::Timestamp::now);
                            if ts < *since {
                                continue;
                            }
                            let msg = CoordinationMessage {
                                from_agent: from_agent.to_string(),
                                msg_type: Self::parse_coordination_msg_type(msg_type_str),
                                payload,
                                timestamp: ts,
                            };
                            msgs.push(msg);
                        }
                    }
                }
            }
        }

        Ok(msgs)
    }

    fn parse_coordination_msg_type(s: &str) -> CoordinationMsgType {
        match s {
            "TaskAnnouncement" => CoordinationMsgType::TaskAnnouncement,
            "ProgressUpdate" => CoordinationMsgType::ProgressUpdate,
            "ResourceRequest" => CoordinationMsgType::ResourceRequest,
            "ConflictWarning" => CoordinationMsgType::ConflictWarning,
            "SyncRequest" => CoordinationMsgType::SyncRequest,
            _ => CoordinationMsgType::TaskAnnouncement,
        }
    }

    pub fn publish_agent_snapshot_to_shared(&self, agent_id: &str) -> Result<(), CoreError> {
        let status = match self.get_agent_status(agent_id) {
            Some(s) => s,
            None => {
                return Err(CoreError::NodeNotFound {
                    iri: agent_id.to_string(),
                })
            }
        };
        let iri = format!(
            "iri://snapshot/{}/{}",
            agent_id,
            uuid::Uuid::new_v4().hyphenated()
        );
        let snapshot = serde_json::json!({
            "@id": &iri,
            "@type": "AgentSnapshot",
            "agent_id": status.agent_id,
            "agent_role": status.agent_role,
            "task_iri": status.task_iri,
            "status": status.status.to_string(),
            "started_at": status.started_at.strftime("%Y-%m-%dT%H:%M:%S%.f%:z").to_string(),
            "last_heartbeat": status.last_heartbeat.strftime("%Y-%m-%dT%H:%M:%S%.f%:z").to_string(),
            "current_operation": status.current_operation,
            "resource_count": status.resource_locks.len(),
        });
        let config = CoreConfig {
            max_node_size: 65536,
            ..CoreConfig::default()
        };
        self.write_node_to_graph(&iri, &snapshot.to_string(), "blackboard:shared", &config)
    }

    pub fn publish_shared_state(
        &self,
        task_iri: &str,
        state: &serde_json::Value,
    ) -> Result<(), CoreError> {
        let iri = format!(
            "iri://shared/state/{}",
            task_iri.trim_start_matches("iri://task/")
        );
        let payload = serde_json::json!({
            "@id": &iri,
            "@type": "SharedState",
            "task_iri": task_iri,
            "state": state,
            "timestamp": jiff::Timestamp::now().strftime("%Y-%m-%dT%H:%M:%S%.f%:z").to_string(),
        });
        let config = CoreConfig {
            max_node_size: 65536,
            ..CoreConfig::default()
        };
        self.write_node_to_graph(&iri, &payload.to_string(), "blackboard:shared", &config)
    }

    pub fn get_shared_state(&self, task_iri: &str) -> Result<Option<serde_json::Value>, CoreError> {
        let iri = format!(
            "iri://shared/state/{}",
            task_iri.trim_start_matches("iri://task/")
        );
        match self.read_node(&iri) {
            Ok(Some(node)) => {
                if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&node.json_ld) {
                    Ok(parsed.get("state").cloned())
                } else {
                    Ok(None)
                }
            }
            Ok(None) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Write a terminal status onto a live task record. Archive later keeps
    /// that status. A missing or already closed record is left unchanged.
    pub fn write_task_terminal_status(
        &self,
        task_iri: &str,
        status: &str,
        error_class: Option<&str>,
        summary: Option<&str>,
    ) -> Result<bool, CoreError> {
        let _terminal = self
            .terminal_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let Some(node) = self.read_node(task_iri)? else {
            return Ok(false);
        };
        let Ok(mut doc) = serde_json::from_str::<serde_json::Value>(&node.json_ld) else {
            return Ok(false);
        };
        if !is_task_document(&doc) {
            return Ok(false);
        }
        let current = doc.get("status").and_then(|v| v.as_str()).unwrap_or("");
        if is_terminal_status(current)
            || doc.get("read_only").and_then(|v| v.as_bool()) == Some(true)
        {
            return Ok(false);
        }
        doc["status"] = serde_json::Value::String(status.to_string());
        if let Some(error_class) = error_class {
            doc["error_class"] = serde_json::Value::String(error_class.to_string());
        }
        if let Some(summary) = summary {
            doc["summary"] = serde_json::Value::String(summary.to_string());
        }
        let json = serde_json::to_string(&doc).map_err(|error| CoreError::InvalidJsonLd {
            message: error.to_string(),
        })?;
        // Keep `_terminal` until the write and persist finish so a concurrent
        // cancel cannot commit a different terminal status in between.
        self.write_node(
            task_iri,
            &json,
            &crate::core::core_types::CoreConfig::default(),
        )?;
        self.persist_server_task_record(task_iri, &doc)?;
        Ok(true)
    }

    /// Write a read-only copy of the task at `task_iri` into the persistent
    /// graph and the claims-scoped archive. Does not remove the cache entry;
    /// completion evicts afterwards.
    ///
    /// A missing node, a non-task, or a record without both scope fields is
    /// left untouched (and is not deleted). Returns whether an archive was
    /// written.
    pub fn archive_completed_task(&self, task_iri: &str) -> Result<bool, CoreError> {
        // Same lock as `cancel_task_record`. Completion keeps a status that
        // is already terminal, so a cancel that won the race stays cancelled.
        let _terminal = self
            .terminal_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.flush_oxigraph();
        let Some(node) = self.node_cache.get(task_iri).map(|entry| entry.clone()) else {
            return Ok(false);
        };
        let Ok(mut doc) = serde_json::from_str::<serde_json::Value>(&node.json_ld) else {
            return Ok(false);
        };
        if !is_task_document(&doc) || !document_has_scope(&doc) {
            return Ok(false);
        }
        let status = doc.get("status").and_then(|v| v.as_str()).unwrap_or("");
        // Archive never invents `completed`. A pending, running, or failed
        // record keeps the status the pipeline already wrote. Callers that
        // finish successfully must write a terminal success status first.
        if !is_terminal_status(status) {
            return Ok(false);
        }
        if crate::core::terminal_status::is_success_status(status) {
            doc["status"] =
                serde_json::Value::String(crate::core::terminal_status::COMPLETED.into());
        }
        doc["read_only"] = serde_json::Value::Bool(true);
        if doc.get("archived_at").and_then(|v| v.as_str()).is_none() {
            doc["archived_at"] = serde_json::Value::String(
                jiff::Timestamp::now()
                    .strftime("%Y-%m-%dT%H:%M:%S%.f%:z")
                    .to_string(),
            );
        }
        if doc.get("@id").is_none() {
            doc["@id"] = serde_json::Value::String(task_iri.to_string());
        }
        if sparql_subject(task_iri).is_none() {
            return Err(CoreError::SparqlError {
                message: format!("task IRI cannot be archived: {task_iri}"),
            });
        }
        Self::sync_to_oxigraph_sync(&self.store, task_iri, &doc)?;
        self.persist_server_task_record(task_iri, &doc)?;
        Self::sync_named_task_graph(&self.store, TASK_ARCHIVE_GRAPH, task_iri, &doc)?;
        if let Ok(archived) = serde_json::to_string(&doc) {
            if let Some(mut slot) = self.node_cache.get_mut(task_iri) {
                let mut node = (**slot).clone();
                node.size = archived.len();
                node.json_ld = archived;
                node.dirty = false;
                *slot = Arc::new(node);
            }
        }
        Ok(true)
    }

    /// Project an invocation terminal state onto its bound task.
    ///
    /// The invocation is the authority: a `failed` or `cancelled` invocation
    /// rewrites a task that was archived `completed`, and a non-terminal task
    /// is closed to match. A missing record is left untouched.
    pub fn project_invocation_terminal(
        &self,
        task_iri: &str,
        status: &str,
        error_class: Option<&str>,
        summary: Option<&str>,
    ) -> Result<bool, CoreError> {
        let _terminal = self
            .terminal_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.flush_oxigraph();
        let Some(node) = self.read_node(task_iri)? else {
            return Ok(false);
        };
        let Ok(mut doc) = serde_json::from_str::<serde_json::Value>(&node.json_ld) else {
            return Ok(false);
        };
        if !is_task_document(&doc) {
            return Ok(false);
        }
        let current = doc.get("status").and_then(|v| v.as_str()).unwrap_or("");
        if current == status && doc.get("read_only").and_then(|v| v.as_bool()) == Some(true) {
            return Ok(false);
        }
        doc["status"] = serde_json::Value::String(status.to_string());
        if let Some(error_class) = error_class {
            doc["error_class"] = serde_json::Value::String(error_class.to_string());
        }
        if let Some(summary) = summary {
            doc["summary"] = serde_json::Value::String(summary.to_string());
        }
        doc["read_only"] = serde_json::Value::Bool(true);
        if doc.get("archived_at").and_then(|v| v.as_str()).is_none() {
            doc["archived_at"] = serde_json::Value::String(
                jiff::Timestamp::now()
                    .strftime("%Y-%m-%dT%H:%M:%S%.f%:z")
                    .to_string(),
            );
        }
        if doc.get("@id").is_none() {
            doc["@id"] = serde_json::Value::String(task_iri.to_string());
        }
        if sparql_subject(task_iri).is_none() {
            return Err(CoreError::SparqlError {
                message: format!("task IRI cannot be projected: {task_iri}"),
            });
        }
        // Closed records reject `write_node`. Use the same privileged graph
        // write as archive and cancel so a failed invocation can rewrite a
        // task that was stored `completed`.
        Self::sync_to_oxigraph_sync(&self.store, task_iri, &doc)?;
        self.persist_server_task_record(task_iri, &doc)?;
        if document_has_scope(&doc) {
            Self::sync_named_task_graph(&self.store, TASK_ARCHIVE_GRAPH, task_iri, &doc)?;
        }
        let archived = serde_json::to_string(&doc).map_err(|error| CoreError::InvalidJsonLd {
            message: error.to_string(),
        })?;
        if let Some(mut slot) = self.node_cache.get_mut(task_iri) {
            let mut node = (**slot).clone();
            node.size = archived.len();
            node.json_ld = archived;
            node.dirty = false;
            *slot = Arc::new(node);
        }
        Ok(true)
    }

    /// Move a live task to `cancelled`, or report the status it already has.
    ///
    /// The transition shares `terminal_lock` with `archive_completed_task`,
    /// so cancel and completion cannot each persist a different terminal
    /// status. An already terminal or read-only record is left unchanged
    /// (`applied == false`). A missing record is `TaskNotFound`, the same
    /// error a closed record uses for later writes.
    pub fn cancel_task_record(
        &self,
        task_iri: &str,
        reason: Option<&str>,
        actor: &str,
    ) -> Result<TaskCancelWrite, CoreError> {
        let _terminal = self
            .terminal_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        // Join in-flight graph syncs before replacing the document, matching
        // completion. A late background write must not restore `pending`.
        self.flush_oxigraph();
        let cached = self
            .node_cache
            .get(task_iri)
            .and_then(|node| serde_json::from_str::<serde_json::Value>(&node.json_ld).ok())
            .filter(is_task_document);
        let persisted = self.persisted_task_document(task_iri)?;
        if let Some(status) = closed_task_status(cached.as_ref()) {
            return Ok(TaskCancelWrite {
                status,
                applied: false,
            });
        }
        if let Some(status) = closed_task_status(persisted.as_ref()) {
            return Ok(TaskCancelWrite {
                status,
                applied: false,
            });
        }
        let Some(mut doc) = cached.or(persisted) else {
            return Err(CoreError::TaskNotFound {
                iri: task_iri.to_string(),
            });
        };
        if !is_task_document(&doc) || !document_has_scope(&doc) {
            return Err(CoreError::TaskNotFound {
                iri: task_iri.to_string(),
            });
        }
        if sparql_subject(task_iri).is_none() {
            return Err(CoreError::SparqlError {
                message: format!("task IRI cannot be cancelled: {task_iri}"),
            });
        }
        let now = jiff::Timestamp::now()
            .strftime("%Y-%m-%dT%H:%M:%S%.f%:z")
            .to_string();
        // Same closed shape as completion (`read_only` plus a terminal
        // status) so existing readers that already treat `cancelled` as
        // terminal keep working. The extra fields are additive.
        doc["status"] = serde_json::Value::String("cancelled".into());
        doc["read_only"] = serde_json::Value::Bool(true);
        if doc
            .get("archived_at")
            .and_then(|value| value.as_str())
            .is_none()
        {
            doc["archived_at"] = serde_json::Value::String(now.clone());
        }
        doc["cancelled_at"] = serde_json::Value::String(now);
        doc["cancelled_by"] = serde_json::Value::String(actor.to_string());
        doc["cancel_reason"] = match reason {
            Some(text) => serde_json::Value::String(text.to_string()),
            None => serde_json::Value::Null,
        };
        if doc.get("@id").is_none() {
            doc["@id"] = serde_json::Value::String(task_iri.to_string());
        }
        Self::sync_to_oxigraph_sync(&self.store, task_iri, &doc)?;
        self.persist_server_task_record(task_iri, &doc)?;
        Self::sync_named_task_graph(&self.store, TASK_ARCHIVE_GRAPH, task_iri, &doc)?;
        let archived = serde_json::to_string(&doc).map_err(|error| CoreError::InvalidJsonLd {
            message: error.to_string(),
        })?;
        if let Some(mut slot) = self.node_cache.get_mut(task_iri) {
            let mut node = (**slot).clone();
            node.size = archived.len();
            node.json_ld = archived;
            node.dirty = false;
            *slot = Arc::new(node);
        } else if let Ok(node) = node_from_document(task_iri, &doc) {
            self.node_cache.insert(task_iri.to_string(), Arc::new(node));
        }
        Ok(TaskCancelWrite {
            status: "cancelled".to_string(),
            applied: true,
        })
    }

    /// True when the task document is terminal or marked read-only.
    ///
    /// A cache hit is not enough on its own: completion writes the archive
    /// before it evicts, so the graph is checked as well. Does not insert
    /// into the working cache.
    pub fn task_record_is_closed(&self, task_iri: &str) -> Result<bool, CoreError> {
        if let Some(node) = self.node_cache.get(task_iri) {
            if task_json_is_closed(&node.json_ld) {
                return Ok(true);
            }
        }
        Ok(self
            .persisted_task_document(task_iri)?
            .is_some_and(|doc| document_is_closed(&doc)))
    }

    /// Write `doc` into the server task graph and remember that this IRI is a
    /// server task record. Client child nodes must not call this.
    pub fn persist_server_task_record(
        &self,
        task_iri: &str,
        doc: &serde_json::Value,
    ) -> Result<(), CoreError> {
        if !is_task_document(doc) || !document_has_scope(doc) {
            return Ok(());
        }
        Self::sync_named_task_graph(&self.store, TASK_RECORD_GRAPH, task_iri, doc)?;
        self.server_task_iris.insert(task_iri.to_string(), ());
        Ok(())
    }

    /// Task records visible to one verified tenant and project.
    ///
    /// The working cache wins over the persistent copy when both exist, so a
    /// live update is not hidden by an older graph triple. On a cache miss the
    /// persistent graph and the archive are the source. Records outside
    /// `tenant_id` + `project_id` are omitted.
    pub fn tasks_in_scope(
        &self,
        tenant_id: &str,
        project_id: &str,
    ) -> Result<Vec<Arc<Node>>, CoreError> {
        let mut by_iri: std::collections::BTreeMap<String, Arc<Node>> =
            std::collections::BTreeMap::new();
        // Graph rows are not inserted into the working cache. A list call must
        // not refill every archived task.
        for (iri, doc) in self.persisted_task_documents_in_scope(tenant_id, project_id)? {
            if !document_in_scope(&doc, tenant_id, project_id) {
                continue;
            }
            let node = if let Some(cached) = self.node_cache.get(&iri) {
                cached.clone()
            } else {
                Arc::new(node_from_document(&iri, &doc)?)
            };
            by_iri.insert(iri, node);
        }
        for summary in self.list_task_summaries() {
            if !self.server_task_iris.contains_key(&summary.task_iri) {
                continue;
            }
            let Some(node) = self
                .node_cache
                .get(&summary.task_iri)
                .map(|entry| entry.clone())
            else {
                continue;
            };
            if document_in_scope_json(&node.json_ld, tenant_id, project_id) {
                by_iri.insert(summary.task_iri, node);
            }
        }
        let mut tasks: Vec<Arc<Node>> = by_iri.into_values().collect();
        if tasks.len() > TASK_SCOPE_READ_BOUND {
            warn!(
                bound = TASK_SCOPE_READ_BOUND,
                tenant_id,
                "scoped task read hit the bound; archive retention cleanup is a follow-up"
            );
            tasks.sort_by(|left, right| right.created_at.cmp(&left.created_at));
            tasks.truncate(TASK_SCOPE_READ_BOUND);
        }
        Ok(tasks)
    }

    fn rehydrate_tasks_from_store(&self) -> Result<(), CoreError> {
        let documents = self.persisted_task_documents()?;
        let mut loaded = 0usize;
        for (iri, doc) in documents {
            if !document_has_scope(&doc) {
                continue;
            }
            if self.remember_task_document(&iri, &doc)?.is_some() {
                loaded += 1;
            }
        }
        if loaded > 0 {
            info!(loaded, "Rehydrated task records from the persistent graph");
        }
        Ok(())
    }

    fn persisted_task_document(
        &self,
        task_iri: &str,
    ) -> Result<Option<serde_json::Value>, CoreError> {
        let Ok(subject) = NamedNode::new(task_iri) else {
            return Ok(None);
        };
        let predicate =
            NamedNode::new(JSON_LD_PREDICATE).map_err(|error| CoreError::SparqlError {
                message: error.to_string(),
            })?;
        let mut best: Option<serde_json::Value> = None;
        for quad in self.store.quads_for_pattern(
            Some((&subject).into()),
            Some((&predicate).into()),
            None,
            None,
        ) {
            let quad = quad?;
            if !graph_holds_task_records(&quad.graph_name) {
                continue;
            }
            let Term::Literal(literal) = &quad.object else {
                continue;
            };
            let Ok(doc) = serde_json::from_str::<serde_json::Value>(literal.value()) else {
                continue;
            };
            if !is_task_document(&doc) {
                continue;
            }
            best = Some(prefer_archive(best.take(), doc));
        }
        Ok(best)
    }

    fn persisted_task_documents(&self) -> Result<Vec<(String, serde_json::Value)>, CoreError> {
        let predicate =
            NamedNode::new(JSON_LD_PREDICATE).map_err(|error| CoreError::SparqlError {
                message: error.to_string(),
            })?;
        let mut best: HashMap<String, serde_json::Value> = HashMap::new();
        for quad in self
            .store
            .quads_for_pattern(None, Some((&predicate).into()), None, None)
        {
            let quad = quad?;
            if !graph_holds_task_records(&quad.graph_name) {
                continue;
            }
            let NamedOrBlankNode::NamedNode(subject) = &quad.subject else {
                continue;
            };
            let Term::Literal(literal) = &quad.object else {
                continue;
            };
            let Ok(doc) = serde_json::from_str::<serde_json::Value>(literal.value()) else {
                continue;
            };
            if !is_task_document(&doc) {
                continue;
            }
            let iri = subject.as_str().to_string();
            let merged = match best.remove(&iri) {
                Some(existing) => prefer_archive(Some(existing), doc),
                None => doc,
            };
            best.insert(iri, merged);
        }
        Ok(best.into_iter().collect())
    }

    fn persisted_task_documents_in_scope(
        &self,
        tenant_id: &str,
        project_id: &str,
    ) -> Result<Vec<(String, serde_json::Value)>, CoreError> {
        if tenant_id.is_empty() || project_id.is_empty() {
            return Ok(Vec::new());
        }
        let tenant_pred =
            NamedNode::new(TENANT_PREDICATE).map_err(|error| CoreError::SparqlError {
                message: error.to_string(),
            })?;
        let project_pred =
            NamedNode::new(PROJECT_PREDICATE).map_err(|error| CoreError::SparqlError {
                message: error.to_string(),
            })?;
        let mut subjects = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for quad in self
            .store
            .quads_for_pattern(None, Some((&tenant_pred).into()), None, None)
        {
            let quad = quad?;
            if !graph_holds_task_records(&quad.graph_name) {
                continue;
            }
            let Term::Literal(literal) = &quad.object else {
                continue;
            };
            if literal.value() != tenant_id {
                continue;
            }
            let NamedOrBlankNode::NamedNode(subject) = &quad.subject else {
                continue;
            };
            let iri = subject.as_str().to_string();
            if seen.insert(iri.clone()) {
                subjects.push(iri);
            }
        }
        let mut matched = Vec::new();
        for iri in subjects {
            let Ok(subject) = NamedNode::new(&iri) else {
                continue;
            };
            let mut project_ok = false;
            for quad in self.store.quads_for_pattern(
                Some((&subject).into()),
                Some((&project_pred).into()),
                None,
                None,
            ) {
                let quad = quad?;
                if !graph_holds_task_records(&quad.graph_name) {
                    continue;
                }
                if let Term::Literal(literal) = &quad.object {
                    if literal.value() == project_id {
                        project_ok = true;
                        break;
                    }
                }
            }
            if !project_ok {
                continue;
            }
            let Some(doc) = self.persisted_task_document(&iri)? else {
                continue;
            };
            if !document_in_scope(&doc, tenant_id, project_id) {
                continue;
            }
            matched.push((iri, doc));
            if matched.len() >= TASK_SCOPE_READ_BOUND {
                warn!(
                    bound = TASK_SCOPE_READ_BOUND,
                    tenant_id,
                    "scoped task scan hit the bound; archive retention cleanup is a follow-up"
                );
                break;
            }
        }
        Ok(matched)
    }

    fn remember_task_document(
        &self,
        task_iri: &str,
        doc: &serde_json::Value,
    ) -> Result<Option<Arc<Node>>, CoreError> {
        if !is_task_document(doc) {
            return Ok(None);
        }
        let node = Arc::new(node_from_document(task_iri, doc)?);
        self.server_task_iris.insert(task_iri.to_string(), ());
        let mut inserted = false;
        self.node_cache
            .entry(task_iri.to_string())
            .or_insert_with(|| {
                inserted = true;
                node.clone()
            });
        if inserted {
            self.node_count.fetch_add(1, Ordering::Relaxed);
            self.total_bytes
                .fetch_add(node.size as u64, Ordering::Relaxed);
            self.track_task_indexes(task_iri, doc);
        }
        Ok(self.node_cache.get(task_iri).map(|entry| entry.clone()))
    }

    fn track_task_indexes(&self, node_iri: &str, parsed: &serde_json::Value) {
        let Some(task_iri) = extract_task_iri(node_iri) else {
            return;
        };
        {
            let mut task_nodes = self.task_nodes.write();
            let entry = task_nodes.entry(task_iri.clone()).or_default();
            if !entry.contains(&node_iri.to_string()) {
                entry.push(node_iri.to_string());
            }
        }
        let status = parsed
            .get("status")
            .and_then(|value| value.as_str())
            .unwrap_or("running");
        {
            let mut tree = self.task_tree.write();
            let tree_node = tree
                .entry(task_iri.clone())
                .or_insert_with(|| TaskTreeNode {
                    task_iri: task_iri.clone(),
                    parent: None,
                    children: Vec::new(),
                    dependencies: Vec::new(),
                    dependents: Vec::new(),
                    status: status.to_string(),
                    node_iris: Vec::new(),
                });
            tree_node.status = status.to_string();
            if !tree_node.node_iris.contains(&node_iri.to_string()) {
                tree_node.node_iris.push(node_iri.to_string());
            }
        }
        if let Some(role_str) = parsed.get("role").and_then(|value| value.as_str()) {
            if let Ok(role) = role_str.parse::<AgentRole>() {
                let mut idx = self.role_index.write();
                let entry = idx.entry((task_iri.clone(), role)).or_default();
                if !entry.contains(&node_iri.to_string()) {
                    entry.push(node_iri.to_string());
                }
            }
        }
        if let Some(cycle_id) = parsed.get("cycle_id").and_then(|value| value.as_str()) {
            let mut idx = self.cycle_index.write();
            let entry = idx
                .entry((task_iri.clone(), cycle_id.to_string()))
                .or_default();
            if !entry.contains(&node_iri.to_string()) {
                entry.push(node_iri.to_string());
            }
        }
        if let Some(node_type) = extract_jsonld_types(parsed).first() {
            let mut idx = self.type_index.write();
            let entry = idx.entry((task_iri, node_type.clone())).or_default();
            if !entry.contains(&node_iri.to_string()) {
                entry.push(node_iri.to_string());
            }
        }
    }

    fn unindex_node(&self, node_iri: &str, node: &Node) {
        let Some(task_iri) = extract_task_iri(node_iri) else {
            return;
        };
        let mut task_nodes = self.task_nodes.write();
        if let Some(nodes) = task_nodes.get_mut(&task_iri) {
            nodes.retain(|iri| iri != node_iri);
        }
        if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&node.json_ld) {
            if let Some(role_str) = parsed.get("role").and_then(|value| value.as_str()) {
                if let Ok(role) = role_str.parse::<AgentRole>() {
                    if let Some(role_nodes) =
                        self.role_index.write().get_mut(&(task_iri.clone(), role))
                    {
                        role_nodes.retain(|iri| iri != node_iri);
                    }
                }
            }
            if let Some(cycle_id) = parsed.get("cycle_id").and_then(|value| value.as_str()) {
                let key = (task_iri.clone(), cycle_id.to_string());
                if let Some(cycle_nodes) = self.cycle_index.write().get_mut(&key) {
                    cycle_nodes.retain(|iri| iri != node_iri);
                }
            }
            for node_type in &node.jsonld_types {
                let key = (task_iri.clone(), node_type.clone());
                if let Some(type_nodes) = self.type_index.write().get_mut(&key) {
                    type_nodes.retain(|iri| iri != node_iri);
                }
            }
        }
    }

    fn sync_named_task_graph(
        store: &Store,
        graph: &str,
        task_iri: &str,
        parsed: &serde_json::Value,
    ) -> Result<(), CoreError> {
        let Some(subject) = sparql_subject(task_iri) else {
            return Err(CoreError::SparqlError {
                message: format!("task IRI cannot be stored: {task_iri}"),
            });
        };
        if !graph_iri_is_server_task_graph(graph) {
            return Err(CoreError::SparqlError {
                message: "task records are stored only in the server task graphs".into(),
            });
        }
        let triples = Self::build_triples(task_iri, parsed);
        if triples.is_empty() {
            return Ok(());
        }
        let sparql = format!(
            "DELETE WHERE {{ GRAPH <{graph}> {{ {subject} ?p ?o . }} }}; INSERT DATA {{ GRAPH <{graph}> {{ {} }} }}",
            triples.join("\n")
        );
        store
            .update(&sparql)
            .map_err(|error| CoreError::SparqlError {
                message: format!("Failed to store task record: {error}"),
            })?;
        Ok(())
    }

    /// List all known tasks on the blackboard for a caller to scope before exposure.
    /// Unions keys from `task_nodes` (any task that ever had nodes written) and
    /// `task_tree` (any task registered in the hierarchy), sorted by task_iri.
    pub fn list_task_summaries(&self) -> Vec<TaskSummary> {
        use std::collections::BTreeSet;
        let mut task_iris: BTreeSet<String> = BTreeSet::new();
        {
            let nodes = self.task_nodes.read();
            for k in nodes.keys() {
                task_iris.insert(k.clone());
            }
        }
        {
            let tree = self.task_tree.read();
            for k in tree.keys() {
                task_iris.insert(k.clone());
            }
        }
        let nodes = self.task_nodes.read();
        let tree = self.task_tree.read();
        task_iris
            .into_iter()
            .map(|iri| {
                let node_count = nodes.get(&iri).map(|v| v.len()).unwrap_or(0);
                let (status, parent, children) = match tree.get(&iri) {
                    Some(t) => (t.status.clone(), t.parent.clone(), t.children.len()),
                    None => ("unknown".to_string(), None, 0),
                };
                TaskSummary {
                    task_iri: iri,
                    status,
                    node_count,
                    parent,
                    children,
                }
            })
            .collect()
    }
}

fn node_visible_in_prompt(node: &Node, scope: PromptReadScope<'_>) -> bool {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(&node.json_ld) else {
        return false;
    };

    let Some(author) = value.get("agent_id").and_then(|v| v.as_str()) else {
        return false;
    };
    let Some(tenant_id) = value.get("tenant_id").and_then(|v| v.as_str()) else {
        return false;
    };
    let Some(project_id) = value.get("project_id").and_then(|v| v.as_str()) else {
        return false;
    };
    if tenant_id != scope.claims.tenant_id() || project_id != scope.claims.project_id() {
        return false;
    }

    author == scope.agent_id
        || value.get("prompt_visibility").and_then(|v| v.as_str()) == Some("shared")
}

fn is_task_document(value: &serde_json::Value) -> bool {
    value.get("@type").is_some_and(|kind| {
        kind.as_str() == Some("Task")
            || kind
                .as_array()
                .is_some_and(|kinds| kinds.iter().any(|value| value.as_str() == Some("Task")))
    })
}

fn document_scope(value: &serde_json::Value) -> Option<(&str, &str)> {
    let tenant = value.get("tenant_id").and_then(|item| item.as_str())?;
    let project = value.get("project_id").and_then(|item| item.as_str())?;
    if tenant.is_empty() || project.is_empty() {
        return None;
    }
    Some((tenant, project))
}

fn document_has_scope(value: &serde_json::Value) -> bool {
    document_scope(value).is_some()
}

fn document_in_scope(value: &serde_json::Value, tenant_id: &str, project_id: &str) -> bool {
    document_scope(value) == Some((tenant_id, project_id)) && is_task_document(value)
}

fn document_in_scope_json(json_ld: &str, tenant_id: &str, project_id: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(json_ld)
        .is_ok_and(|value| document_in_scope(&value, tenant_id, project_id))
}

fn document_is_archive(value: &serde_json::Value) -> bool {
    value.get("read_only").and_then(|item| item.as_bool()) == Some(true)
}

fn document_is_closed(value: &serde_json::Value) -> bool {
    document_is_archive(value)
        || value
            .get("status")
            .and_then(|item| item.as_str())
            .is_some_and(is_terminal_status)
}

/// Status string of a document that must not be cancelled again.
///
/// Read-only archives may omit `status`; callers still need a stable string,
/// and completion would have stored `completed`.
fn closed_task_status(doc: Option<&serde_json::Value>) -> Option<String> {
    let doc = doc?;
    if !document_is_closed(doc) {
        return None;
    }
    Some(
        doc.get("status")
            .and_then(|value| value.as_str())
            .unwrap_or("completed")
            .to_string(),
    )
}

/// Outcome of [`Blackboard::cancel_task_record`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskCancelWrite {
    /// Status stored after the call. Unchanged when the record was already terminal.
    pub status: String,
    /// True only when this call moved a live record to `cancelled`.
    pub applied: bool,
}

/// True when a task document must not be executed or written again.
pub fn task_json_is_closed(json_ld: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(json_ld).is_ok_and(|doc| document_is_closed(&doc))
}

/// Task root written by the server. A generated child (`.../node_...`) is not,
/// even when its JSON says `@type: Task`.
fn is_persistent_task_root(node_iri: &str, parsed: &serde_json::Value) -> bool {
    !node_iri.contains("/node_")
        && extract_task_iri(node_iri).as_deref() == Some(node_iri)
        && is_task_document(parsed)
        && document_has_scope(parsed)
}

/// Parent task of a node write. Child IRIs use the `/node_` segment the HTTP
/// node route generates; the guard follows that segment back to the task.
fn guarded_task_iri(node_iri: &str) -> Option<String> {
    if let Some((task, _)) = node_iri.rsplit_once("/node_") {
        if task.starts_with("iri://") && !task.is_empty() {
            return Some(task.to_string());
        }
    }
    extract_task_iri(node_iri)
}

fn node_from_document(task_iri: &str, doc: &serde_json::Value) -> Result<Node, CoreError> {
    let json_ld = serde_json::to_string(doc).map_err(|error| CoreError::InvalidJsonLd {
        message: error.to_string(),
    })?;
    let jsonld_types = extract_jsonld_types(doc);
    let created_at = doc
        .get("created_at")
        .and_then(|value| value.as_str())
        .and_then(|text| text.parse::<jiff::Timestamp>().ok())
        .unwrap_or_else(jiff::Timestamp::now);
    Ok(Node {
        iri: task_iri.to_string(),
        size: json_ld.len(),
        json_ld,
        created_at,
        created_by: doc
            .get("created_by")
            .and_then(|value| value.as_str())
            .map(str::to_owned),
        tags: doc
            .get("tags")
            .and_then(|value| value.as_array())
            .map(|values| {
                values
                    .iter()
                    .filter_map(|value| value.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default(),
        node_type: jsonld_types.first().cloned(),
        dirty: false,
        mesi_state: MesiState::Shared,
        parent_task: extract_task_iri(task_iri),
        named_graph: None,
        jsonld_types,
    })
}

fn is_terminal_status(status: &str) -> bool {
    crate::core::terminal_status::is_terminal_status(status)
}

/// Keep the read-only archive when the working copy and the archive both exist.
fn prefer_archive(
    existing: Option<serde_json::Value>,
    candidate: serde_json::Value,
) -> serde_json::Value {
    match existing {
        Some(current) if document_is_archive(&current) && !document_is_archive(&candidate) => {
            current
        }
        _ => candidate,
    }
}

fn graph_iri_is_server_task_graph(graph: &str) -> bool {
    graph == TASK_ARCHIVE_GRAPH || graph == TASK_RECORD_GRAPH
}

/// Only the server task graph and the completion archive hold task records.
/// The default graph is where client node writes land, so a child labeled
/// `@type Task` with another scope's tenant and project is not a task record.
fn graph_holds_task_records(graph: &GraphName) -> bool {
    match graph {
        GraphName::NamedNode(name) => graph_iri_is_server_task_graph(name.as_str()),
        GraphName::DefaultGraph | GraphName::BlankNode(_) => false,
    }
}

/// IRI bracket form for SPARQL, or `None` when the value could change the query.
fn sparql_subject(iri: &str) -> Option<String> {
    if iri.is_empty()
        || iri.chars().any(|character| {
            character.is_whitespace()
                || matches!(character, '<' | '>' | '"' | '{' | '}' | '\\' | '`')
        })
    {
        return None;
    }
    NamedNode::new(iri).ok()?;
    Some(format!("<{iri}>"))
}

fn extract_task_iri(node_iri: &str) -> Option<String> {
    if let Some(rest) = node_iri.strip_prefix("iri://task/") {
        let task_id = rest.split('/').next().unwrap_or(rest);
        Some(format!("iri://task/{}", task_id))
    } else if let Some(rest) = node_iri.strip_prefix("iri://") {
        let mut segments = rest.split('/');
        let ns = segments.next().unwrap_or(rest);
        if let Some(id) = segments.next() {
            Some(format!("iri://{}/{}", ns, id))
        } else {
            Some(format!("iri://{}", ns))
        }
    } else {
        None
    }
}

fn extract_jsonld_types(parsed: &serde_json::Value) -> Vec<String> {
    if let Some(type_val) = parsed.get("@type") {
        match type_val {
            serde_json::Value::String(s) => vec![s.clone()],
            serde_json::Value::Array(arr) => arr
                .iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect(),
            _ => Vec::new(),
        }
    } else {
        Vec::new()
    }
}

// ========== Battle Map Type Definitions ==========

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum AgentActivity {
    Idle,
    Working,
    Blocked,
    Error,
}

impl std::fmt::Display for AgentActivity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AgentActivity::Idle => write!(f, "Idle"),
            AgentActivity::Working => write!(f, "Working"),
            AgentActivity::Blocked => write!(f, "Blocked"),
            AgentActivity::Error => write!(f, "Error"),
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AgentStatus {
    pub agent_id: String,
    pub agent_role: String,
    pub task_iri: String,
    pub status: AgentActivity,
    pub started_at: jiff::Timestamp,
    pub last_heartbeat: jiff::Timestamp,
    pub current_operation: Option<String>,
    pub resource_locks: Vec<ResourceLock>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum LockType {
    Read,
    Write,
    Exclusive,
}

impl std::fmt::Display for LockType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LockType::Read => write!(f, "Read"),
            LockType::Write => write!(f, "Write"),
            LockType::Exclusive => write!(f, "Exclusive"),
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ResourceLock {
    pub resource_type: String,
    pub resource_id: String,
    pub acquired_at: jiff::Timestamp,
    pub acquired_by: String,
    pub lock_type: LockType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CoordinationMsgType {
    TaskAnnouncement,
    ProgressUpdate,
    ResourceRequest,
    ConflictWarning,
    SyncRequest,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CoordinationMessage {
    pub from_agent: String,
    pub msg_type: CoordinationMsgType,
    pub payload: serde_json::Value,
    pub timestamp: jiff::Timestamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum GraphPermission {
    Read,
    Write,
}

pub struct PermissionMatrix {
    permissions: DashMap<String, DashMap<String, Vec<GraphPermission>>>,
}

impl Default for PermissionMatrix {
    fn default() -> Self {
        Self::new()
    }
}

impl PermissionMatrix {
    pub fn new() -> Self {
        let matrix = Self {
            permissions: DashMap::new(),
        };
        matrix.initialize_default_permissions();
        matrix
    }

    fn initialize_default_permissions(&self) {
        let default_rules = vec![
            (
                "Plan",
                "system:plan",
                vec![GraphPermission::Read, GraphPermission::Write],
            ),
            ("Plan", "system:knowledge", vec![GraphPermission::Read]),
            (
                "Do",
                "system:execution",
                vec![GraphPermission::Read, GraphPermission::Write],
            ),
            ("Do", "system:knowledge", vec![GraphPermission::Read]),
            (
                "Check",
                "system:review",
                vec![GraphPermission::Read, GraphPermission::Write],
            ),
            ("Check", "system:execution", vec![GraphPermission::Read]),
            (
                "Act",
                "system:decision",
                vec![GraphPermission::Read, GraphPermission::Write],
            ),
            ("Act", "system:review", vec![GraphPermission::Read]),
        ];

        for (role, graph, perms) in default_rules {
            self.set_permission(role, graph, perms);
        }
    }

    pub fn set_permission(
        &self,
        agent_role: &str,
        graph_name: &str,
        permissions: Vec<GraphPermission>,
    ) {
        self.permissions
            .entry(agent_role.to_string())
            .or_default()
            .insert(graph_name.to_string(), permissions);
    }

    pub fn check_permission(
        &self,
        agent_role: &str,
        graph_name: &str,
        permission: GraphPermission,
    ) -> bool {
        if agent_role == "system" {
            return true;
        }
        if let Some(role_perms) = self.permissions.get(agent_role) {
            if let Some(perms) = role_perms.get(graph_name) {
                return perms.contains(&permission);
            }
        }
        false
    }

    pub fn get_permissions(&self, agent_role: &str, graph_name: &str) -> Vec<GraphPermission> {
        if let Some(role_perms) = self.permissions.get(agent_role) {
            if let Some(perms) = role_perms.get(graph_name) {
                return perms.clone();
            }
        }
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_blackboard_write_read() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();
        let json_ld = r#"{"@id":"iri://test/1","@type":"Test","value":42}"#;
        bb.write_node("iri://test/node_1", json_ld, &config)
            .unwrap();
        let result = bb.read_node("iri://test/node_1").unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn test_size_limit() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig {
            max_node_size: 100,
            ..Default::default()
        };
        let large_json = format!(r#"{{"@id":"iri://test/1","data":"{}"}}"#, "x".repeat(200));
        let result = bb.write_node("iri://test/node_1", &large_json, &config);
        assert!(result.is_err());
    }

    #[test]
    fn test_extract_task_iri() {
        assert_eq!(
            extract_task_iri("iri://task/abc/turn_1"),
            Some("iri://task/abc".to_string())
        );
        assert_eq!(
            extract_task_iri("iri://task/abc"),
            Some("iri://task/abc".to_string())
        );
        assert_eq!(
            extract_task_iri("iri://project/xyz/node_1"),
            Some("iri://project/xyz".to_string())
        );
        assert_eq!(extract_task_iri("not_an_iri"), None);
    }

    #[test]
    fn test_sparql_query_after_write() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();
        let json_ld = r#"{"@id":"iri://task/t1/node_1","@type":"Test","status":"running"}"#;
        bb.write_node("iri://task/t1/node_1", json_ld, &config)
            .unwrap();
        bb.flush_oxigraph();

        let results = bb
            .query("SELECT ?s ?p ?o WHERE { ?s ?p ?o } LIMIT 10")
            .unwrap();
        assert!(
            !results.is_empty(),
            "SPARQL query should return results after write_node"
        );
    }

    #[test]
    fn test_clear_also_clears_oxigraph() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();
        let json_ld = r#"{"@id":"iri://task/t1/node_1","@type":"Test","status":"running"}"#;
        bb.write_node("iri://task/t1/node_1", json_ld, &config)
            .unwrap();
        bb.clear();

        let results = bb.query("SELECT ?s WHERE { ?s ?p ?o }").unwrap();
        assert!(
            results.is_empty(),
            "Oxigraph store should be cleared after clear()"
        );
    }

    #[test]
    fn test_mesi_state_default() {
        assert_eq!(MesiState::default(), MesiState::Shared);
    }

    #[test]
    fn test_mark_dirty() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();
        let json_ld = r#"{"@id":"iri://test/1","@type":"Test"}"#;
        bb.write_node("iri://test/node_1", json_ld, &config)
            .unwrap();

        let node = bb.read_node("iri://test/node_1").unwrap().unwrap();
        assert!(!node.dirty);
        assert_eq!(node.mesi_state, MesiState::Shared);

        bb.mark_dirty("iri://test/node_1");
        let node = bb.read_node("iri://test/node_1").unwrap().unwrap();
        assert!(node.dirty);
        assert_eq!(node.mesi_state, MesiState::Modified);
    }

    #[test]
    fn test_write_node_marks_dirty_on_update() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();
        let json_ld = r#"{"@id":"iri://test/1","@type":"Test"}"#;
        bb.write_node("iri://test/node_1", json_ld, &config)
            .unwrap();

        let node = bb.read_node("iri://test/node_1").unwrap().unwrap();
        assert!(!node.dirty);
        assert_eq!(node.mesi_state, MesiState::Shared);

        let json_ld_v2 = r#"{"@id":"iri://test/1","@type":"Test","version":2}"#;
        bb.write_node("iri://test/node_1", json_ld_v2, &config)
            .unwrap();

        let node = bb.read_node("iri://test/node_1").unwrap().unwrap();
        assert!(node.dirty);
        assert_eq!(node.mesi_state, MesiState::Modified);
    }

    #[test]
    fn test_register_and_complete_task() {
        let bb = Blackboard::new().unwrap();

        bb.register_task("iri://task/t1", None);
        bb.register_task("iri://task/t1/sub1", Some("iri://task/t1".to_string()));

        let tree = bb.task_tree.read();
        let t1 = tree.get("iri://task/t1").unwrap();
        assert_eq!(t1.status, "running");
        assert!(t1.children.contains(&"iri://task/t1/sub1".to_string()));

        let sub1 = tree.get("iri://task/t1/sub1").unwrap();
        assert_eq!(sub1.parent, Some("iri://task/t1".to_string()));
        drop(tree);

        bb.complete_task("iri://task/t1", "completed");
        let tree = bb.task_tree.read();
        let t1 = tree.get("iri://task/t1").unwrap();
        assert_eq!(t1.status, "completed");
    }

    #[test]
    fn test_release_subtree() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();

        bb.register_task("iri://task/t1", None);
        bb.register_task("iri://task/t1/sub1", Some("iri://task/t1".to_string()));

        let json_ld = r#"{"@id":"iri://task/t1/n1","@type":"Test"}"#;
        bb.write_node("iri://task/t1/n1", json_ld, &config).unwrap();
        let json_ld2 = r#"{"@id":"iri://task/t1/sub1/n2","@type":"Test"}"#;
        bb.write_node("iri://task/t1/sub1/n2", json_ld2, &config)
            .unwrap();

        assert_eq!(bb.node_count(), 2);

        let released = bb.release_subtree("iri://task/t1").unwrap();
        assert_eq!(released, 2);
        assert_eq!(bb.node_count(), 0);

        let tree = bb.task_tree.read();
        assert!(tree.get("iri://task/t1").is_none());
        assert!(tree.get("iri://task/t1/sub1").is_none());
    }

    #[test]
    fn archived_task_round_trips_after_cache_eviction_and_stays_scoped() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();
        let doc = serde_json::json!({
            "@id": "iri://task_quote",
            "@type": "Task",
            "tenant_id": "tenant-a",
            "project_id": "project-a",
            "status": "completed",
            "user_input": "say \"hello\"\nnext",
            "created_at": "2026-01-02T03:04:05Z"
        });
        bb.write_node("iri://task_quote", &doc.to_string(), &config)
            .unwrap();
        let other = serde_json::json!({
            "@id": "iri://task_other",
            "@type": "Task",
            "tenant_id": "tenant-b",
            "project_id": "project-b",
            "status": "pending",
            "user_input": "other-scope",
            "created_at": "2026-01-02T03:04:06Z"
        });
        bb.write_node("iri://task_other", &other.to_string(), &config)
            .unwrap();

        assert!(bb.archive_completed_task("iri://task_quote").unwrap());
        assert!(bb.evict_subtree("iri://task_quote").unwrap() >= 1);
        assert!(bb.node_cache.get("iri://task_quote").is_none());
        let cached_before_list = bb.node_count();
        let own = bb.tasks_in_scope("tenant-a", "project-a").unwrap();
        assert_eq!(own.len(), 1);
        assert_eq!(own[0].iri, "iri://task_quote");
        assert_eq!(
            bb.node_count(),
            cached_before_list,
            "a scoped list must not refill the working cache"
        );
        assert!(bb.node_cache.get("iri://task_quote").is_none());
        let child = bb.write_node(
            "iri://task_quote/node_again",
            r#"{"@type":"Note","note":"rewritten"}"#,
            &config,
        );
        assert!(
            matches!(child, Err(CoreError::TaskNotFound { .. })),
            "a closed task rejects later node writes"
        );

        let triples = bb
            .query_with_bindings(
                "SELECT ?p WHERE { ?s ?p ?o }",
                &[("s", ScopeTerm::Iri("iri://task_quote"))],
            )
            .unwrap();
        assert!(
            !triples.is_empty(),
            "eviction must leave persistent triples"
        );

        let node = bb.read_node("iri://task_quote").unwrap().unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&node.json_ld).unwrap();
        assert_eq!(parsed["user_input"], "say \"hello\"\nnext");
        assert_eq!(parsed["status"], "completed");
        assert_eq!(parsed["read_only"], true);
        assert_eq!(parsed["tenant_id"], "tenant-a");

        let pending = serde_json::json!({
            "@id": "iri://task_pending_archive",
            "@type": "Task",
            "tenant_id": "tenant-a",
            "project_id": "project-a",
            "status": "pending",
            "created_at": "2026-01-02T03:04:05Z"
        });
        bb.write_node("iri://task_pending_archive", &pending.to_string(), &config)
            .unwrap();
        assert!(
            !bb.archive_completed_task("iri://task_pending_archive")
                .unwrap(),
            "archive must not invent completed for a pending task"
        );
        let still = bb.read_node("iri://task_pending_archive").unwrap().unwrap();
        let still_doc: serde_json::Value = serde_json::from_str(&still.json_ld).unwrap();
        assert_eq!(still_doc["status"], "pending");

        bb.write_task_terminal_status(
            "iri://task_pending_archive",
            "failed",
            Some("task_failed"),
            None,
        )
        .unwrap();
        assert!(bb
            .archive_completed_task("iri://task_pending_archive")
            .unwrap());
        let failed = bb.read_node("iri://task_pending_archive").unwrap().unwrap();
        let failed_doc: serde_json::Value = serde_json::from_str(&failed.json_ld).unwrap();
        assert_eq!(failed_doc["status"], "failed");
        assert_eq!(parsed["project_id"], "project-a");

        bb.project_invocation_terminal(
            "iri://task_quote",
            "failed",
            Some("task_failed"),
            Some("invocation failed"),
        )
        .unwrap();
        let projected = bb.read_node("iri://task_quote").unwrap().unwrap();
        let projected_doc: serde_json::Value = serde_json::from_str(&projected.json_ld).unwrap();
        assert_eq!(projected_doc["status"], "failed");
        assert_eq!(projected_doc["error_class"], "task_failed");

        let same_tenant = bb.tasks_in_scope("tenant-a", "project-b").unwrap();
        assert!(same_tenant.is_empty());
        let foreign = bb.tasks_in_scope("tenant-b", "project-a").unwrap();
        assert!(foreign.is_empty());
        let other_scope = bb.tasks_in_scope("tenant-b", "project-b").unwrap();
        assert_eq!(other_scope.len(), 1);
        assert_eq!(other_scope[0].iri, "iri://task_other");

        assert!(bb.delete_node("iri://task_quote").unwrap());
        assert!(bb.read_node("iri://task_quote").unwrap().is_none());
    }

    /// A legacy task document with no tenant or project must not be loaded at
    /// startup. Flipping `document_has_scope` to always return true would put
    /// `iri://task_legacy` in the working cache.
    #[test]
    fn rehydrate_skips_legacy_records_without_scope() {
        let store = Arc::new(Store::new().unwrap());
        let unscoped = serde_json::json!({
            "@id": "iri://task_legacy",
            "@type": "Task",
            "status": "pending",
            "user_input": "legacy-prompt"
        });
        let scoped = serde_json::json!({
            "@id": "iri://task_scoped",
            "@type": "Task",
            "status": "pending",
            "tenant_id": "tenant-a",
            "project_id": "project-a",
            "user_input": "scoped-prompt",
            "created_at": "2026-01-02T03:04:05Z"
        });
        let unscoped_lit = Blackboard::escape_sparql_string(&unscoped.to_string());
        let scoped_lit = Blackboard::escape_sparql_string(&scoped.to_string());
        let sparql = format!(
            r#"INSERT DATA {{ GRAPH <{graph}> {{
                <iri://task_legacy> <{json_ld}> "{unscoped_lit}" .
                <iri://task_scoped> <{json_ld}> "{scoped_lit}" .
                <iri://task_scoped> <{tenant}> "tenant-a" .
                <iri://task_scoped> <{project}> "project-a" .
            }} }}"#,
            graph = super::TASK_RECORD_GRAPH,
            json_ld = super::JSON_LD_PREDICATE,
            tenant = super::TENANT_PREDICATE,
            project = super::PROJECT_PREDICATE,
        );
        store.update(&sparql).unwrap();
        let bb = Blackboard::with_store(store).unwrap();
        let iris: Vec<String> = bb
            .list_task_summaries()
            .into_iter()
            .map(|summary| summary.task_iri)
            .collect();
        assert!(
            iris.contains(&"iri://task_scoped".to_string()),
            "scoped record should rehydrate, got {iris:?}"
        );
        assert!(
            !iris.contains(&"iri://task_legacy".to_string()),
            "unscoped legacy record must stay unloaded, got {iris:?}"
        );
        assert!(bb.node_cache.get("iri://task_legacy").is_none());
        assert!(bb.node_cache.get("iri://task_scoped").is_some());
    }

    /// A client child labeled Task, and a task document written into the
    /// default graph, are not server task records and must not appear in the
    /// other scope's list.
    #[test]
    fn client_child_labeled_task_is_not_a_server_task_record() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();
        let owner = serde_json::json!({
            "@id": "iri://task_owner",
            "@type": "Task",
            "tenant_id": "tenant-a",
            "project_id": "project-a",
            "status": "pending",
            "user_input": "owner-prompt",
            "created_at": "2026-01-02T03:04:05Z"
        });
        bb.write_node("iri://task_owner", &owner.to_string(), &config)
            .unwrap();
        let planted = serde_json::json!({
            "@type": "Task",
            "tenant_id": "tenant-b",
            "project_id": "project-b",
            "status": "pending",
            "user_input": "planted-prompt",
            "created_at": "2026-01-02T03:04:06Z"
        });
        bb.write_node(
            "iri://task_owner/node_planted",
            &planted.to_string(),
            &config,
        )
        .unwrap();
        let smuggled = serde_json::json!({
            "@id": "iri://task_smuggled",
            "@type": "Task",
            "tenant_id": "tenant-b",
            "project_id": "project-b",
            "status": "pending",
            "user_input": "smuggled-prompt"
        });
        let literal = Blackboard::escape_sparql_string(&smuggled.to_string());
        bb.store
            .update(&format!(
                r#"INSERT DATA {{
                    <iri://task_smuggled> <{json_ld}> "{literal}" .
                    <iri://task_smuggled> <{tenant}> "tenant-b" .
                    <iri://task_smuggled> <{project}> "project-b" .
                }}"#,
                json_ld = super::JSON_LD_PREDICATE,
                tenant = super::TENANT_PREDICATE,
                project = super::PROJECT_PREDICATE,
            ))
            .unwrap();

        let victim = bb.tasks_in_scope("tenant-b", "project-b").unwrap();
        let rendered = serde_json::to_string(&victim).unwrap();
        assert!(victim.is_empty(), "{rendered}");
        assert!(!rendered.contains("planted-prompt"));
        assert!(!rendered.contains("smuggled-prompt"));
        let owner_list = bb.tasks_in_scope("tenant-a", "project-a").unwrap();
        assert_eq!(owner_list.len(), 1);
        assert_eq!(owner_list[0].iri, "iri://task_owner");
    }

    #[test]
    fn test_node_parent_task() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();
        let json_ld = r#"{"@id":"iri://task/abc/node_1","@type":"Test"}"#;
        bb.write_node("iri://task/abc/node_1", json_ld, &config)
            .unwrap();

        let node = bb.read_node("iri://task/abc/node_1").unwrap().unwrap();
        assert_eq!(node.parent_task, Some("iri://task/abc".to_string()));
    }

    #[test]
    fn test_jsonld_types_extraction() {
        let parsed = serde_json::json!({"@id": "iri://test/1", "@type": "TestType"});
        let types = extract_jsonld_types(&parsed);
        assert_eq!(types, vec!["TestType"]);

        let parsed_multi =
            serde_json::json!({"@id": "iri://test/2", "@type": ["Type1", "Type2", "Type3"]});
        let types_multi = extract_jsonld_types(&parsed_multi);
        assert_eq!(types_multi, vec!["Type1", "Type2", "Type3"]);

        let parsed_none = serde_json::json!({"@id": "iri://test/3"});
        let types_none = extract_jsonld_types(&parsed_none);
        assert!(types_none.is_empty());
    }

    #[test]
    fn test_write_node_to_graph() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();
        let json_ld = r#"{"@id":"iri://test/1","@type":"Test","value":42}"#;

        bb.write_node_to_graph("iri://test/node_1", json_ld, "system:plan", &config)
            .unwrap();

        let node = bb.read_node("iri://test/node_1").unwrap().unwrap();
        assert_eq!(node.named_graph, Some("system:plan".to_string()));
        assert_eq!(node.jsonld_types, vec!["Test"]);
    }

    #[test]
    fn test_named_graph_isolation() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();

        let json_ld1 = r#"{"@id":"iri://test/1","@type":"Plan","status":"draft"}"#;
        let json_ld2 = r#"{"@id":"iri://test/2","@type":"Execution","status":"running"}"#;

        bb.write_node_to_graph("iri://test/node_1", json_ld1, "system:plan", &config)
            .unwrap();
        bb.write_node_to_graph("iri://test/node_2", json_ld2, "system:execution", &config)
            .unwrap();
        bb.flush_oxigraph();

        let plan_results = bb.query_graph("system:plan", "?s ?p ?o").unwrap();
        assert!(!plan_results.is_empty(), "Plan graph should have nodes");

        let exec_results = bb.query_graph("system:execution", "?s ?p ?o").unwrap();
        assert!(
            !exec_results.is_empty(),
            "Execution graph should have nodes"
        );
    }

    #[test]
    fn test_write_batch_to_graphs() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();

        let nodes = vec![
            (
                "iri://test/node_1".to_string(),
                r#"{"@id":"iri://test/1","@type":"Plan"}"#.to_string(),
                "system:plan".to_string(),
            ),
            (
                "iri://test/node_2".to_string(),
                r#"{"@id":"iri://test/2","@type":"Execution"}"#.to_string(),
                "system:execution".to_string(),
            ),
            (
                "iri://test/node_3".to_string(),
                r#"{"@id":"iri://test/3","@type":"Review"}"#.to_string(),
                "system:review".to_string(),
            ),
        ];

        let count = bb.write_batch_to_graphs(nodes, &config).unwrap();
        assert_eq!(count, 3);
        assert_eq!(bb.node_count(), 3);
    }

    #[test]
    fn test_query_by_types() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();

        let json_ld1 = r#"{"@id":"iri://test/1","@type":"Plan"}"#;
        let json_ld2 = r#"{"@id":"iri://test/2","@type":"Execution"}"#;
        let json_ld3 = r#"{"@id":"iri://test/3","@type":["Plan","Urgent"]}"#;

        bb.write_node("iri://test/node_1", json_ld1, &config)
            .unwrap();
        bb.write_node("iri://test/node_2", json_ld2, &config)
            .unwrap();
        bb.write_node("iri://test/node_3", json_ld3, &config)
            .unwrap();
        bb.flush_oxigraph();

        let plan_nodes = bb.query_by_types(&["Plan".to_string()]).unwrap();
        assert_eq!(plan_nodes.len(), 2);

        let exec_nodes = bb.query_by_types(&["Execution".to_string()]).unwrap();
        assert_eq!(exec_nodes.len(), 1);
    }

    #[test]
    fn test_permission_matrix() {
        let matrix = PermissionMatrix::new();

        assert!(matrix.check_permission("Plan", "system:plan", GraphPermission::Read));
        assert!(matrix.check_permission("Plan", "system:plan", GraphPermission::Write));
        assert!(matrix.check_permission("Plan", "system:knowledge", GraphPermission::Read));
        assert!(!matrix.check_permission("Plan", "system:knowledge", GraphPermission::Write));

        assert!(matrix.check_permission("Do", "system:execution", GraphPermission::Write));
        assert!(!matrix.check_permission("Do", "system:plan", GraphPermission::Write));

        assert!(!matrix.check_permission("Unknown", "system:plan", GraphPermission::Read));
    }

    #[test]
    fn test_blackboard_permission_check() {
        let bb = Blackboard::new();
        assert!(bb.is_ok());

        if let Ok(bb) = bb {
            assert!(bb.check_permission("Plan", "system:plan", GraphPermission::Write));
            assert!(!bb.check_permission("Plan", "system:execution", GraphPermission::Write));
        }
    }

    #[test]
    fn test_multi_type_jsonld() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();

        let json_ld = r#"{"@id":"iri://test/1","@type":["Plan","Urgent","Priority"]}"#;
        bb.write_node("iri://test/node_1", json_ld, &config)
            .unwrap();

        let node = bb.read_node("iri://test/node_1").unwrap().unwrap();
        assert_eq!(node.jsonld_types, vec!["Plan", "Urgent", "Priority"]);
        assert_eq!(node.node_type, Some("Plan".to_string()));
    }

    #[test]
    fn test_permission_matrix_custom_rules() {
        let matrix = PermissionMatrix::new();

        matrix.set_permission("CustomAgent", "custom:graph", vec![GraphPermission::Read]);

        assert!(matrix.check_permission("CustomAgent", "custom:graph", GraphPermission::Read));
        assert!(!matrix.check_permission("CustomAgent", "custom:graph", GraphPermission::Write));
    }

    #[test]
    fn test_get_permissions() {
        let matrix = PermissionMatrix::new();

        let perms = matrix.get_permissions("Plan", "system:plan");
        assert_eq!(perms.len(), 2);
        assert!(perms.contains(&GraphPermission::Read));
        assert!(perms.contains(&GraphPermission::Write));

        let perms_empty = matrix.get_permissions("Plan", "nonexistent:graph");
        assert!(perms_empty.is_empty());
    }

    #[test]
    fn test_delete_node_from_named_graph() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();

        let json_ld = r#"{"@id":"iri://test/1","@type":"Test","value":42}"#;
        bb.write_node_to_graph("iri://test/node_1", json_ld, "system:plan", &config)
            .unwrap();
        bb.flush_oxigraph();

        let node = bb.read_node("iri://test/node_1").unwrap().unwrap();
        assert_eq!(node.named_graph, Some("system:plan".to_string()));

        let plan_results = bb.query_graph("system:plan", "?s ?p ?o").unwrap();
        assert!(
            !plan_results.is_empty(),
            "Plan graph should have nodes before delete"
        );

        let deleted = bb.delete_node("iri://test/node_1").unwrap();
        assert!(deleted);

        let node_after = bb.read_node("iri://test/node_1").unwrap();
        assert!(node_after.is_none(), "Node should be deleted from cache");

        let plan_results_after = bb.query_graph("system:plan", "?s ?p ?o").unwrap();
        assert!(
            plan_results_after.is_empty(),
            "Plan graph should be empty after delete"
        );
    }

    #[test]
    fn test_delete_node_from_default_graph() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();

        let json_ld = r#"{"@id":"iri://test/1","@type":"Test","value":42}"#;
        bb.write_node("iri://test/node_1", json_ld, &config)
            .unwrap();

        let node = bb.read_node("iri://test/node_1").unwrap().unwrap();
        assert!(
            node.named_graph.is_none(),
            "Node should be in default graph"
        );

        let deleted = bb.delete_node("iri://test/node_1").unwrap();
        assert!(deleted);

        let node_after = bb.read_node("iri://test/node_1").unwrap();
        assert!(node_after.is_none(), "Node should be deleted from cache");
    }

    // ========== Agent Situational Awareness Tests ==========

    #[test]
    fn test_agent_register_and_status() {
        let bb = Blackboard::new().unwrap();
        bb.register_agent("agent_1", "DA", "iri://task/test");
        let status = bb
            .get_agent_status("agent_1")
            .expect("Agent should be registered");
        assert_eq!(status.agent_id, "agent_1");
        assert_eq!(status.agent_role, "DA");
        assert_eq!(status.task_iri, "iri://task/test");
        assert_eq!(status.status, AgentActivity::Idle);
    }

    #[test]
    fn test_agent_update_status() {
        let bb = Blackboard::new().unwrap();
        bb.register_agent("agent_1", "DA", "iri://task/test");
        bb.update_agent_status("agent_1", AgentActivity::Working, Some("crunching numbers"));
        let status = bb.get_agent_status("agent_1").unwrap();
        assert_eq!(status.status, AgentActivity::Working);
        assert_eq!(
            status.current_operation,
            Some("crunching numbers".to_string())
        );
    }

    #[test]
    fn test_agent_heartbeat_updates_timestamp() {
        let bb = Blackboard::new().unwrap();
        bb.register_agent("agent_1", "DA", "iri://task/test");
        let status_before = bb.get_agent_status("agent_1").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        bb.update_agent_heartbeat("agent_1");
        let status_after = bb.get_agent_status("agent_1").unwrap();
        assert!(status_after.last_heartbeat > status_before.last_heartbeat);
    }

    #[test]
    fn test_agent_unregister() {
        let bb = Blackboard::new().unwrap();
        bb.register_agent("agent_1", "DA", "iri://task/test");
        assert!(bb.get_agent_status("agent_1").is_some());
        bb.unregister_agent("agent_1");
        assert!(bb.get_agent_status("agent_1").is_none());
    }

    #[test]
    fn test_list_active_agents() {
        let bb = Blackboard::new().unwrap();
        bb.register_agent("agent_1", "DA", "iri://task/a");
        bb.register_agent("agent_2", "CA", "iri://task/b");
        let agents = bb.list_active_agents();
        assert_eq!(agents.len(), 2);
    }

    #[test]
    fn test_detect_stale_agents() {
        let bb = Blackboard::new().unwrap();
        bb.register_agent("agent_1", "DA", "iri://task/test");
        // heartbeat just happened, should not be stale
        let stale = bb.detect_stale_agents(3600);
        assert!(stale.is_empty(), "Fresh agent should not be stale");
    }

    // ========== Resource Lock Tests ==========

    #[test]
    fn test_acquire_and_release_lock() {
        let bb = Blackboard::new().unwrap();
        let lock = ResourceLock {
            resource_type: "file".to_string(),
            resource_id: "file:///data/test.csv".to_string(),
            acquired_at: jiff::Timestamp::now(),
            acquired_by: "agent_1".to_string(),
            lock_type: LockType::Write,
        };
        assert!(bb.acquire_resource(lock).unwrap());
        assert_eq!(bb.list_resource_locks().len(), 1);
        bb.release_resource("agent_1", "file:///data/test.csv");
        assert_eq!(bb.list_resource_locks().len(), 0);
    }

    #[test]
    fn test_write_lock_conflict() {
        let bb = Blackboard::new().unwrap();
        let lock1 = ResourceLock {
            resource_type: "file".to_string(),
            resource_id: "file:///data/test.csv".to_string(),
            acquired_at: jiff::Timestamp::now(),
            acquired_by: "agent_1".to_string(),
            lock_type: LockType::Write,
        };
        assert!(bb.acquire_resource(lock1).unwrap());
        let lock2 = ResourceLock {
            resource_type: "file".to_string(),
            resource_id: "file:///data/test.csv".to_string(),
            acquired_at: jiff::Timestamp::now(),
            acquired_by: "agent_2".to_string(),
            lock_type: LockType::Write,
        };
        assert!(
            !bb.acquire_resource(lock2).unwrap(),
            "Two Write locks on same resource should conflict"
        );
    }

    #[test]
    fn test_read_lock_no_conflict() {
        let bb = Blackboard::new().unwrap();
        let lock1 = ResourceLock {
            resource_type: "file".to_string(),
            resource_id: "file:///data/test.csv".to_string(),
            acquired_at: jiff::Timestamp::now(),
            acquired_by: "agent_1".to_string(),
            lock_type: LockType::Read,
        };
        assert!(bb.acquire_resource(lock1).unwrap());
        let lock2 = ResourceLock {
            resource_type: "file".to_string(),
            resource_id: "file:///data/test.csv".to_string(),
            acquired_at: jiff::Timestamp::now(),
            acquired_by: "agent_2".to_string(),
            lock_type: LockType::Read,
        };
        assert!(
            bb.acquire_resource(lock2).unwrap(),
            "Two Read locks should coexist"
        );
    }

    #[test]
    fn test_exclusive_lock_blocks_all() {
        let bb = Blackboard::new().unwrap();
        let lock1 = ResourceLock {
            resource_type: "db".to_string(),
            resource_id: "db://crm".to_string(),
            acquired_at: jiff::Timestamp::now(),
            acquired_by: "agent_1".to_string(),
            lock_type: LockType::Exclusive,
        };
        assert!(bb.acquire_resource(lock1).unwrap());
        // Read lock should also be blocked by Exclusive
        let lock2 = ResourceLock {
            resource_type: "db".to_string(),
            resource_id: "db://crm".to_string(),
            acquired_at: jiff::Timestamp::now(),
            acquired_by: "agent_2".to_string(),
            lock_type: LockType::Read,
        };
        assert!(
            !bb.acquire_resource(lock2).unwrap(),
            "Exclusive lock should block Read"
        );
    }

    #[test]
    fn test_release_agent_resources() {
        let bb = Blackboard::new().unwrap();
        bb.acquire_resource(ResourceLock {
            resource_type: "file".to_string(),
            resource_id: "f1".to_string(),
            acquired_at: jiff::Timestamp::now(),
            acquired_by: "agent_1".to_string(),
            lock_type: LockType::Read,
        })
        .unwrap();
        bb.acquire_resource(ResourceLock {
            resource_type: "file".to_string(),
            resource_id: "f2".to_string(),
            acquired_at: jiff::Timestamp::now(),
            acquired_by: "agent_1".to_string(),
            lock_type: LockType::Read,
        })
        .unwrap();
        assert_eq!(bb.list_resource_locks().len(), 2);
        bb.release_agent_resources("agent_1");
        assert_eq!(bb.list_resource_locks().len(), 0);
    }

    #[test]
    fn test_check_resource_available() {
        let bb = Blackboard::new().unwrap();
        assert!(bb.check_resource_available("file:///data/test.csv", LockType::Write));
        bb.acquire_resource(ResourceLock {
            resource_type: "file".to_string(),
            resource_id: "file:///data/test.csv".to_string(),
            acquired_at: jiff::Timestamp::now(),
            acquired_by: "agent_1".to_string(),
            lock_type: LockType::Write,
        })
        .unwrap();
        assert!(!bb.check_resource_available("file:///data/test.csv", LockType::Write));
        assert!(bb.check_resource_available("file:///data/other.csv", LockType::Write));
    }

    // ========== Cross-task Dependency Tests ==========

    #[test]
    fn test_task_dependency_tracking() {
        let bb = Blackboard::new().unwrap();
        bb.register_task("iri://task/parent", None);
        bb.register_task("iri://task/child", Some("iri://task/parent".to_string()));
        bb.add_task_dependency("iri://task/child", "iri://task/parent");

        let deps = bb.get_task_dependencies("iri://task/child");
        assert_eq!(deps, vec!["iri://task/parent"]);

        let dependents = bb.get_task_dependents("iri://task/parent");
        assert_eq!(dependents, vec!["iri://task/child"]);
    }

    #[test]
    fn test_remove_task_dependency() {
        let bb = Blackboard::new().unwrap();
        bb.register_task("iri://task/a", None);
        bb.register_task("iri://task/b", None);
        bb.add_task_dependency("iri://task/b", "iri://task/a");
        assert_eq!(bb.get_task_dependencies("iri://task/b").len(), 1);
        bb.remove_task_dependency("iri://task/b", "iri://task/a");
        assert!(bb.get_task_dependencies("iri://task/b").is_empty());
    }

    #[test]
    fn test_task_dependency_no_duplicates() {
        let bb = Blackboard::new().unwrap();
        bb.register_task("iri://task/a", None);
        bb.register_task("iri://task/b", None);
        bb.add_task_dependency("iri://task/b", "iri://task/a");
        bb.add_task_dependency("iri://task/b", "iri://task/a");
        assert_eq!(bb.get_task_dependencies("iri://task/b").len(), 1);
    }

    // ========== Coordination Message Tests ==========

    #[test]
    fn test_publish_and_read_coordination() {
        let bb = Blackboard::new().unwrap();
        let msg = CoordinationMessage {
            from_agent: "agent_1".to_string(),
            msg_type: CoordinationMsgType::TaskAnnouncement,
            payload: serde_json::json!({"task": "analyze"}),
            timestamp: jiff::Timestamp::now(),
        };
        bb.publish_coordination(&msg).unwrap();
        bb.flush_oxigraph();

        let msgs = bb.read_coordination_messages().unwrap();
        assert!(
            !msgs.is_empty(),
            "Should have at least one coordination message, got {} messages",
            msgs.len()
        );
        assert_eq!(msgs[0].from_agent, "agent_1");
        assert_eq!(msgs[0].msg_type, CoordinationMsgType::TaskAnnouncement);
    }

    #[test]
    fn test_publish_agent_snapshot() {
        let bb = Blackboard::new().unwrap();
        bb.register_agent("agent_x", "DA", "iri://task/snap");
        bb.update_agent_status("agent_x", AgentActivity::Working, Some("testing snapshot"));
        bb.publish_agent_snapshot_to_shared("agent_x").unwrap();
        bb.flush_oxigraph();
        let results = bb.query_graph("blackboard:shared", "?s ?p ?o").unwrap();
        assert!(
            !results.is_empty(),
            "blackboard:shared should have snapshot data"
        );
    }

    // ========== DAG Topology Layer Tests ==========

    #[test]
    fn test_get_task_dag_simple_chain() {
        let bb = Blackboard::new().unwrap();
        bb.register_task("iri://task/a", None);
        bb.register_task("iri://task/b", None);
        bb.register_task("iri://task/c", None);
        bb.add_task_dependency("iri://task/b", "iri://task/a");
        bb.add_task_dependency("iri://task/c", "iri://task/b");
        let dag = bb.get_task_dag("iri://task/a").unwrap();
        // 3 layers: [a], [b], [c]
        assert_eq!(dag.len(), 3, "Expected 3 layers, got {:?}", dag);
        assert_eq!(dag[0], vec!["iri://task/a"]);
        assert_eq!(dag[1], vec!["iri://task/b"]);
        assert_eq!(dag[2], vec!["iri://task/c"]);
    }

    #[test]
    fn test_get_task_dag_fan_out() {
        let bb = Blackboard::new().unwrap();
        bb.register_task("iri://task/a", None);
        bb.register_task("iri://task/b", None);
        bb.register_task("iri://task/c", None);
        bb.add_task_dependency("iri://task/b", "iri://task/a");
        bb.add_task_dependency("iri://task/c", "iri://task/a");
        let dag = bb.get_task_dag("iri://task/a").unwrap();
        // 2 layers: [a], [b, c] (b and c can run in parallel after a)
        assert_eq!(dag.len(), 2, "Expected 2 layers, got {:?}", dag);
        assert_eq!(dag[0], vec!["iri://task/a"]);
        assert_eq!(dag[1], vec!["iri://task/b", "iri://task/c"]);
    }

    #[test]
    fn test_get_task_dag_diamond() {
        let bb = Blackboard::new().unwrap();
        bb.register_task("iri://task/a", None);
        bb.register_task("iri://task/b", None);
        bb.register_task("iri://task/c", None);
        bb.register_task("iri://task/d", None);
        bb.add_task_dependency("iri://task/b", "iri://task/a");
        bb.add_task_dependency("iri://task/c", "iri://task/a");
        bb.add_task_dependency("iri://task/d", "iri://task/b");
        bb.add_task_dependency("iri://task/d", "iri://task/c");
        let dag = bb.get_task_dag("iri://task/a").unwrap();
        // 3 layers: [a], [b, c], [d]
        assert_eq!(dag.len(), 3, "Expected 3 layers, got {:?}", dag);
        assert_eq!(dag[0], vec!["iri://task/a"]);
        assert_eq!(dag[1], vec!["iri://task/b", "iri://task/c"]);
        assert_eq!(dag[2], vec!["iri://task/d"]);
    }

    // ========== Shared State Tests ==========

    #[test]
    fn test_publish_and_read_shared_state() {
        let bb = Blackboard::new().unwrap();
        let state = serde_json::json!({"progress": 0.5, "phase": "analysis"});
        bb.publish_shared_state("iri://task/xyz", &state).unwrap();
        let read_back = bb.get_shared_state("iri://task/xyz").unwrap();
        assert!(read_back.is_some(), "Should have shared state");
        let val = read_back.unwrap();
        assert_eq!(val.get("progress").and_then(|v| v.as_f64()), Some(0.5));
        assert_eq!(val.get("phase").and_then(|v| v.as_str()), Some("analysis"));
    }

    #[test]
    fn test_get_shared_state_nonexistent() {
        let bb = Blackboard::new().unwrap();
        let result = bb.get_shared_state("iri://task/nonexistent").unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_read_coordination_messages_since() {
        let bb = Blackboard::new().unwrap();
        let past = jiff::Timestamp::now() - jiff::SignedDuration::from_hours(1);
        let msg = CoordinationMessage {
            from_agent: "agent_filter".to_string(),
            msg_type: CoordinationMsgType::ProgressUpdate,
            payload: serde_json::json!({"step": 2}),
            timestamp: jiff::Timestamp::now(),
        };
        bb.publish_coordination(&msg).unwrap();
        bb.flush_oxigraph();

        // Filter with past timestamp should include the message
        let msgs = bb.read_coordination_messages_since(&past).unwrap();
        assert!(
            !msgs.is_empty(),
            "Should find messages after past timestamp"
        );

        // Filter with future timestamp should exclude the message
        let future = jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1);
        let msgs_future = bb.read_coordination_messages_since(&future).unwrap();
        assert!(
            msgs_future.is_empty(),
            "Should not find messages after future timestamp"
        );
    }

    #[test]
    fn agent_reasoning_is_private_in_other_agent_prompts_by_default() {
        let bb = Blackboard::new().unwrap();
        let config = CoreConfig::default();
        let task_iri = "iri://task/prompt-isolation";
        let claims = IsolationClaims::from_verified("tenant-a", "project-a", "requester").unwrap();
        let private_turn = serde_json::json!({
            "@id": "iri://task/prompt-isolation/turn-a-private",
            "@type": "AgentTurn",
            "role": "Do",
            "agent_id": "agent-a",
            "tenant_id": "tenant-a",
            "project_id": "project-a",
            "prompt_visibility": "agent_private",
            "thought": "agent A's private reasoning trace",
            "content": "agent A's result"
        });
        bb.write_node(
            "iri://task/prompt-isolation/turn-a-private",
            &private_turn.to_string(),
            &config,
        )
        .unwrap();

        let scope = PromptReadScope {
            agent_id: "agent-b",
            claims: &claims,
        };
        let visible = bb
            .query_prompt_nodes(task_iri, &QueryFilter::default(), scope)
            .unwrap();
        assert!(
            visible.is_empty(),
            "agent A's private reasoning must not enter agent B's prompt"
        );

        let shared_turn = serde_json::json!({
            "@id": "iri://task/prompt-isolation/turn-a-shared",
            "@type": "AgentTurn",
            "role": "Do",
            "agent_id": "agent-a",
            "tenant_id": "tenant-a",
            "project_id": "project-a",
            "prompt_visibility": "shared",
            "content": "explicitly shared result"
        });
        bb.write_node(
            "iri://task/prompt-isolation/turn-a-shared",
            &shared_turn.to_string(),
            &config,
        )
        .unwrap();

        let visible = bb
            .query_prompt_nodes(task_iri, &QueryFilter::default(), scope)
            .unwrap();
        assert_eq!(visible.len(), 1);
        assert!(visible[0].json_ld.contains("explicitly shared result"));
    }

    /// Cancel and completion share one lock. Whichever runs second must keep
    /// the status the first one stored, so the document has a single terminal
    /// status rather than flipping between `cancelled` and `completed`.
    #[test]
    fn cancel_and_complete_do_not_write_two_terminal_statuses() {
        use std::sync::{Arc, Barrier};

        let bb = Arc::new(Blackboard::new().unwrap());
        let config = CoreConfig::default();
        let task_iri = "iri://task_cancel_race";
        let doc = serde_json::json!({
            "@id": task_iri,
            "@type": "Task",
            "tenant_id": "tenant-a",
            "project_id": "project-a",
            "status": "pending",
            "user_input": "race",
            "created_at": "2026-01-02T03:04:05Z"
        });
        bb.write_node(task_iri, &doc.to_string(), &config).unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let left_board = bb.clone();
        let left_gate = barrier.clone();
        let cancelling = std::thread::spawn(move || {
            left_gate.wait();
            left_board
                .cancel_task_record(task_iri, Some("stop"), "actor-a")
                .unwrap()
        });
        let right_board = bb.clone();
        let completing = std::thread::spawn(move || {
            barrier.wait();
            right_board.archive_completed_task(task_iri).unwrap()
        });
        let cancel_write = cancelling.join().unwrap();
        let _archived = completing.join().unwrap();

        let node = bb.read_node(task_iri).unwrap().unwrap();
        let stored: serde_json::Value = serde_json::from_str(&node.json_ld).unwrap();
        let status = stored["status"].as_str().unwrap().to_string();
        assert!(
            status == "cancelled" || status == "completed",
            "unexpected status {status}"
        );
        assert_eq!(stored["read_only"], true);
        let replay = bb
            .cancel_task_record(task_iri, Some("again"), "actor-a")
            .unwrap();
        assert!(!replay.applied);
        assert_eq!(replay.status, status);
        if !cancel_write.applied {
            assert_eq!(status, "completed");
        }
        let child = bb.write_node(
            "iri://task_cancel_race/node_later",
            r#"{"@type":"Note","note":"after-terminal"}"#,
            &config,
        );
        assert!(matches!(child, Err(CoreError::TaskNotFound { .. })));
        let reread: serde_json::Value =
            serde_json::from_str(&bb.read_node(task_iri).unwrap().unwrap().json_ld).unwrap();
        assert_eq!(reread["status"], status);
    }
}
