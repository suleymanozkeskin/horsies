#![cfg_attr(test, allow(clippy::unwrap_used))]

// Deferred to subsequent workflow-engine milestones
// pub mod lifecycle;

pub mod args_merge;
pub mod change_waiters;
pub mod durable;
pub mod engine;
pub mod error;
pub mod graph_runtime;
pub mod hooks;
#[cfg(test)]
mod port_tests;
pub mod query;
pub mod signals;
pub mod spec_data;
pub mod start;
pub(crate) mod start_fingerprint;
pub(crate) mod start_statement;
pub mod steps;
pub mod wake_up;

pub use error::WorkflowError;

// Minimal ClientSpec definition kept active for spec_data.
pub mod child_spec {
    use std::collections::BTreeMap;

    use crate::core::workflow::WorkflowSpec;

    /// A spec that a client sent as data, read by the core: the spec, and the
    /// stored retention class key of each queue of its task nodes, as the
    /// client's queue mapping resolves it.
    #[derive(Debug, Clone)]
    pub struct ClientSpec {
        pub(crate) spec: WorkflowSpec,
        pub(crate) queue_classes: BTreeMap<String, String>,
    }

    impl ClientSpec {
        /// The spec and the classes. Only the parse of the spec data calls it.
        pub(crate) fn new(spec: WorkflowSpec, queue_classes: BTreeMap<String, String>) -> Self {
            Self {
                spec,
                queue_classes,
            }
        }

        /// The workflow name of the spec.
        pub fn name(&self) -> &str {
            &self.spec.name
        }

        /// The spec.
        pub fn spec(&self) -> &WorkflowSpec {
            &self.spec
        }
    }
}
