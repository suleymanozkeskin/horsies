//! The unified run list (`list_runs`): every list of the API in one call.
//!
//! One page is one statement, so the page and the feed position that it
//! returns share one snapshot: a reader that starts the feed at `position`
//! after the list sees every change that the list did not.
//!
//! A task run or workflow run in a list is the summary of the run: its id, its
//! name (and workflow version), its state, its send or start time, its end
//! when it ended, and its current quarantine.
//!
//! The list reads and writes nothing else. A failed read leaves no state.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod filter;
mod read;
pub(crate) mod statements;
pub(in crate::broker::ops) mod summary;

pub use filter::RunListRequestError;
pub use filter::{
    ChildRuns, RunFilter, RunListCursor, RunListRequest, RunSubject, RunsBefore, TaskTarget,
    WorkflowTarget,
};
pub use perennial_core_model::wire::forms::broker_ops_list_runs_filter::{
    NothingWanted, OpenTaskState, OpenWorkflowState, Wanted,
};
pub use read::{list_runs, ListRunsError, RunPage};
pub use summary::{RunForm, RunState, RunSummary};

#[cfg(test)]
mod tests;
