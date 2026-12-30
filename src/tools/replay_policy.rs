//! Tool replay-policy metadata (docs/30 §6, issue #557).
//!
//! An absent declaration is [`SideEffectPolicy::NeverReplay`]. Sandbox
//! execution is always [`SideEffectPolicy::NeverReplay`], even when a tool
//! declared a weaker policy.

use serde::{Deserialize, Serialize};

/// Per-tool recovery rule recorded on the tool registry.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SideEffectPolicy {
    /// Replay is permitted. Normally a read-only tool.
    ReplaySafe,
    /// Call the tool's authoritative reconcile operation first. Replay only
    /// when that operation proves the effect did not occur.
    Reconcile,
    /// Replay only when the ledger proves execution never began. Otherwise
    /// route to human review.
    NeverReplay,
}

impl SideEffectPolicy {
    /// Stable spelling used in ledger records and tests.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReplaySafe => "replay_safe",
            Self::Reconcile => "reconcile",
            Self::NeverReplay => "never_replay",
        }
    }

    /// Parse a ledger or registry spelling. Unknown values are rejected.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "replay_safe" => Some(Self::ReplaySafe),
            "reconcile" => Some(Self::Reconcile),
            "never_replay" => Some(Self::NeverReplay),
            _ => None,
        }
    }
}

/// Effective policy for one call. Undeclared tools and sandbox execution
/// are [`SideEffectPolicy::NeverReplay`].
pub fn effective_side_effect_policy(
    declared: Option<SideEffectPolicy>,
    sandbox: bool,
) -> SideEffectPolicy {
    if sandbox {
        return SideEffectPolicy::NeverReplay;
    }
    declared.unwrap_or(SideEffectPolicy::NeverReplay)
}

/// Authoritative reconcile result for a [`SideEffectPolicy::Reconcile`] tool.
#[derive(Clone, Debug, PartialEq)]
pub enum ReconcileProof {
    /// The side effect did not occur. Replay is permitted.
    NoEffect,
    /// The side effect occurred. The recorded result is returned and the
    /// tool is not executed again.
    EffectOccurred { result: serde_json::Value },
    /// Reconcile could not prove either outcome.
    Unknown,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn undeclared_and_sandbox_are_never_replay() {
        assert_eq!(
            effective_side_effect_policy(None, false),
            SideEffectPolicy::NeverReplay
        );
        assert_eq!(
            effective_side_effect_policy(Some(SideEffectPolicy::ReplaySafe), true),
            SideEffectPolicy::NeverReplay
        );
        assert_eq!(
            effective_side_effect_policy(Some(SideEffectPolicy::ReplaySafe), false),
            SideEffectPolicy::ReplaySafe
        );
    }
}
