//! Ontology action preview, approval, apply, revert, and time-travel.
//!
//! Agents never write production ontology state blindly. A typed action is
//! executed on a claims-minted copy-on-write branch, an impact preview is
//! computed, and policy decides auto-apply versus human approval. Apply is
//! atomic with an audit record. Revert writes the inverse change set.
//! Time-travel reconstructs state as of an applied proposal and replays it.

mod effects;
mod engine;
mod error;
mod graph;
mod preview;
mod types;
mod view;

#[cfg(test)]
mod tests;

pub use engine::ActionPreviewEngine;
pub use error::PreviewError;
pub use types::{
    ApplyPolicy, ChangeSet, ImpactPreview, ProposalRecord, ProposalStatus, ProposeRequest,
    ReplayReport, TimeTravelState,
};
pub use view::{PreviewResultHandle, ViewNode, COMPONENT_WHITELIST};
