//! What asking the cluster (a lease op, a linearizable read) can fail
//! with, as callers need to tell it apart: whether to try again later, or
//! whether it was refused for good. A refusal of the op itself (someone
//! else holds the lease, ...) isn't one: that's its `Response`.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClusterError {
    /// No leader known: quorum lost, or an election under way.
    NoLeader,
    /// The node asked (or the leader it was forwarded to) didn't answer,
    /// or answered with something unreadable: what was tried, and why.
    Unreachable(String),
    /// No answer within this long (ms): it may still go through.
    Timeout { after_ms: u64 },
    /// Nowhere to ask: no cluster endpoints configured.
    NoEndpoints,
    /// Not allowed through this API.
    Forbidden(String),
    /// Raft failed it (fatal, or a membership/storage error).
    Raft(String),
    /// Failed locally (no randomness, its own storage).
    Internal(String),
}

impl ClusterError {
    /// Not about the op: the same op may go through once tried again.
    pub fn is_transient(&self) -> bool {
        matches!(
            self,
            ClusterError::NoLeader | ClusterError::Unreachable(_) | ClusterError::Timeout { .. }
        )
    }

    /// One error for what several nodes, each asked, failed with: one
    /// that isn't transient (a refusal, the same everywhere) if any; no
    /// leader if none knew of one; else unreachable, saying why for each.
    pub(crate) fn of_all(errors: Vec<ClusterError>) -> Self {
        if let Some(e) = errors.iter().find(|e| !e.is_transient()) {
            return e.clone();
        }
        if !errors.is_empty() && errors.iter().all(|e| *e == ClusterError::NoLeader) {
            return ClusterError::NoLeader;
        }
        match <[ClusterError; 1]>::try_from(errors) {
            Ok([e]) => e,
            Err(errors) if errors.is_empty() => ClusterError::NoEndpoints,
            Err(errors) => ClusterError::Unreachable(
                errors
                    .iter()
                    .map(|e| e.to_string())
                    .collect::<Vec<_>>()
                    .join("; "),
            ),
        }
    }

    pub(crate) fn timeout(after: std::time::Duration) -> Self {
        ClusterError::Timeout {
            after_ms: after.as_millis() as u64,
        }
    }
}

impl std::fmt::Display for ClusterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClusterError::NoLeader => f.write_str("no cluster leader (quorum lost?)"),
            ClusterError::Unreachable(m) => f.write_str(m),
            ClusterError::Timeout { after_ms } => write!(f, "no answer in {}ms", after_ms),
            ClusterError::NoEndpoints => f.write_str("no cluster endpoints"),
            ClusterError::Forbidden(m) => write!(f, "forbidden: {}", m),
            ClusterError::Raft(m) => write!(f, "raft: {}", m),
            ClusterError::Internal(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for ClusterError {}
