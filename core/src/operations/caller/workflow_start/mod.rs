//! The workflow start, the workflow start batch and the workflow rerun in
//! the caller's transaction.
//!
//! - `StartWorkflowInCaller`, `StartWorkflowBatchInCaller`: a start is always
//!   held (one `horsies_caller_commands` row on the horsies database, or one
//!   outbox row on a separate app database), because it takes the root start
//!   id lock and a key row that other writers can name.
//! - `RerunWorkflowRunInCaller`: unkeyed on the horsies database it writes the
//!   new run inline; keyed it is held; on an app database it is deferred.
//!
//! # The start core for later calls
//!
//! A call that starts a run inside the caller's transaction holds it. It does
//! not call an inline start. The signal-or-start of a caller's transaction
//! holds one row that holds both the start and the signal. It builds on
//! these functions of `crate::broker::outbox`, all generic over
//! `T: CallerTransaction` and run through
//! `crate::operations::caller::runner::CallerRun`:
//!
//! ```ignore
//! pub(crate) async fn hold_starts_in_caller<T: CallerTransaction>(
//!     run: &mut CallerRun<'_, T>,
//!     held: &HeldWrite<'_>,                    // command id, kind, payload
//!     items: &[PreparedWorkflowStart],         // the starts the row holds
//! ) -> Result<CallerTransactionId, HeldWriteError>;
//!
//! pub(crate) async fn write_outbox_row_in_caller<T: CallerTransaction>(
//!     run: &mut CallerRun<'_, T>,
//!     outbox: &AppOutbox,
//!     held: &HeldWrite<'_>,
//!     run_entries: Vec<(Uuid, i16)>,
//! ) -> Result<DeferredCallRecord, HeldWriteError>;
//! ```
//!
//! The one inline start is
//! `crate::workflow_engine::start_statement::inline::apply_start_inline_in_caller`
//! (one unkeyed run with its version, started by a `StartLineage`); only the
//! workflow rerun uses it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod answer;
pub mod rerun;
pub mod start;

pub use answer::HeldCallAnswer;
pub use rerun::RerunWorkflowRunInCaller;
pub use start::{StartWorkflowBatchInCaller, StartWorkflowInCaller};

#[cfg(test)]
mod tests;
