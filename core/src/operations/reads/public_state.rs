//! The public state of a run: the answer of `state`.
//!
//! The stored records of a run ([`TaskRunDetail`], [`WorkflowRunDetail`]) hold
//! facts that exist only inside the database: registry row ids, digests, the
//! transaction id of an end, the claim generation, the place in the wait line
//! of a run limit, the trace carrier. The public state holds the facts that a
//! client reads and no other. One type has one meaning on every transport: a
//! read through a direct attempt, through a relayed attempt and over the wire
//! gives the same value.
//!
//! - [`PublicTaskRunState`]: a task run, with its live attempt or its end.
//! - [`PublicWorkflowRunState`]: a workflow run, with its live wake-up, its
//!   result or its failure.
//!
//! Each public record is built from its stored record by `From`, which drops
//! the database-only facts and gives the typed form of the rest: the queue of
//! a run ([`RunQueue`]), the operation key of its chain ([`OperationKey`]), the
//! cause of its end. A caller that needs a database-only fact reads the stored
//! record through [`task_detail`](super::target::task_detail) or
//! [`workflow_detail`](super::target::workflow_detail), which are not
//! operations.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod task;
mod workflow;

pub use task::{
    OperationKey, PublicLiveAttempt, PublicTaskRunEnd, PublicTaskRunFacts, PublicTaskRunLifecycle,
    PublicTaskRunState,
};
pub use workflow::{
    PublicLiveWakeUp, PublicQuarantine, PublicWorkflowRunFacts, PublicWorkflowRunState,
};

#[cfg(test)]
pub(crate) mod tests;
