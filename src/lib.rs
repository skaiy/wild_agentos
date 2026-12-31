pub mod a2a;
pub mod api;
/// Tamper-evident audit chain, verification, and secret redaction.
pub mod audit;
pub mod batch;
pub mod blob;
pub mod config;
pub mod core;
pub mod gateway;
pub mod jsonld;
pub mod knowledge_graph;
pub mod llm;
pub mod memory;
pub mod methodology;
pub mod perception;
pub mod permissions;
pub mod root_cause;
pub mod skill_graph;
pub mod templates;
pub mod tools;
pub mod utils;
pub mod worker;

/// Outbound HTTP egress policy for caller-influenced URLs.
pub mod egress;

pub mod causal;
/// Skill graph versioned snapshots & temporal hyperedges.
///
/// **Experimental** — API may change without notice.
/// Renamed from `temporal` to `snapshots` for clarity.
pub mod snapshots;

pub mod graph_backend;
/// Topological feature extraction & neighborhood aggregation.
///
/// **Experimental** — API may change without notice.
/// Renamed from `gnn` to `graph_features` for clarity.
pub mod graph_features;
/// Isolation contracts for verified tenant, project, and actor identity.
pub mod isolation;
/// Tenant-scoped hard caps for metered kernel actions.
pub mod spend;

#[cfg(feature = "ontology")]
pub mod ontology;

/// Bridge types for ontology embedding storage (OntologyEmbedStore, HyperspaceEmbedStore,
/// OntologySearchBridge).  This module was moved out of crates/hyperspace-engine/src/open_ontologies.rs
/// because it bridges two independent subsystems; it belongs at the application level.
#[cfg(feature = "ontology")]
pub mod ontology_bridge;

pub use config::Settings;
pub use core::{
    agent_instance::{AgentRole, AgentStatus},
    agent_runner::{TaskContext, TaskResult},
    sa::{CyclePhase, CycleState, ExecutionPlan, PlanStep, TaskComplexity},
    AgentInstance, AgentRunner, CoreConfig, CoreError, SupervisorAgent,
};
pub use gateway::UnifiedGateway;
pub use jsonld::JsonLdContext;
pub use memory::{Blackboard, L0Store, L1Session, ProjectionEngine};
pub use tools::SkillRegistry;
