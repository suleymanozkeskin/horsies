//! The definitions that a workflow version starts or observes, and the wait edges that
//! follow from them.

use std::collections::BTreeSet;

/// Role of a static wait edge in `perennial_workflow_version_waits`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum WaitEdgeKind {
    /// Created and awaited by the run (`step_definitions`).
    Step = 1,
    /// Observed or awaited by reference (`observed_definitions`).
    Observed = 2,
}

impl WaitEdgeKind {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }
}

/// Target definition referenced by a workflow version's role lists.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum WaitTarget {
    Task(String),
    Workflow(String),
}

impl WaitTarget {
    pub const fn target_kind(&self) -> i16 {
        match self {
            Self::Task(_) => 1,
            Self::Workflow(_) => 2,
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::Task(name) | Self::Workflow(name) => name,
        }
    }
}

/// One static wait edge of a workflow version (`perennial_workflow_version_waits`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WaitEdgeSpec {
    pub edge_kind: WaitEdgeKind,
    pub target: WaitTarget,
}

/// The deduplicated static wait edges of a workflow version: one `Step` edge
/// for each target of `steps`, one `Observed` edge for each target of
/// `observed`, in their order. Pure.
pub(crate) fn wait_edges_of(steps: &[WaitTarget], observed: &[WaitTarget]) -> Vec<WaitEdgeSpec> {
    let mut edges = BTreeSet::new();
    for target in steps {
        edges.insert(WaitEdgeSpec {
            edge_kind: WaitEdgeKind::Step,
            target: target.clone(),
        });
    }
    for target in observed {
        edges.insert(WaitEdgeSpec {
            edge_kind: WaitEdgeKind::Observed,
            target: target.clone(),
        });
    }
    edges.into_iter().collect()
}
