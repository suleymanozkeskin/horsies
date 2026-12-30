//! The public answers of the reads and the waits: the state of a run, its
//! attempts, its steps, and the end that a wait answers.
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
//! - [`PublicTaskAttempts`]: the attempts of a task run (`attempts`).
//! - [`PublicWorkflowStep`]: a step of a workflow run (`steps`, `step`).
//! - [`PublicTaskRunEnd`] and [`PublicWorkflowRunState`] are also the ends that
//!   the waits answer (`wait`, `wait_change`, `wait_output`).
//!
//! Each public record is built from its stored record by `From`, which drops
//! the database-only facts and gives the typed form of the rest: the queue of
//! a run ([`RunQueue`]), the operation key of its chain ([`OperationKey`]), the
//! cause of its end. A caller that needs a database-only fact reads the stored
//! record through [`task_detail`](crate::operations::reads::target::task_detail) or
//! [`workflow_detail`](crate::operations::reads::target::workflow_detail), which are not
//! operations.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod attempts;
mod origin;
mod steps;
mod task;
mod workflow;

pub use attempts::{PublicTaskAttempt, PublicTaskAttempts};
pub use origin::PublicRunOrigin;
pub use steps::{PublicStepOutcome, PublicWorkflowStep};
pub use task::{
    OperationKey, PublicLiveAttempt, PublicTaskRunEnd, PublicTaskRunFacts, PublicTaskRunLifecycle,
    PublicTaskRunState,
};
pub use workflow::{
    PublicLiveWakeUp, PublicQuarantine, PublicWorkflowRunEnd, PublicWorkflowRunFacts,
    PublicWorkflowRunState,
};

#[cfg(test)]
mod answer_tests;
#[cfg(test)]
pub(crate) mod tests;
