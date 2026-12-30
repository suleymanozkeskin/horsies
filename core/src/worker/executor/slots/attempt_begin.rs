//! The fresh-process confirmation of a task attempt as an isolated pool
//! takes it: the retry of an attempt lost in a reused child (seat end 16),
//! claimed by the worker and not begun. The isolated slot that takes it
//! begins it only once its fresh child is ready ([`AttemptBeginOnReady`]),
//! so a confirmation that never reaches a child was never begun, and the
//! code-16 row of the attempt it replaces stays the rule of its next claim.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::Pin;

use uuid::Uuid;

use super::dispatch::{AttemptLog, ClaimedTask};
use crate::worker::executor::protocol::TaskInputText;
use perennial_core_model::core::task::retry::StoredOptions;

/// The future of the begin of a task confirmation.
pub type AttemptBeginFuture = Pin<Box<dyn Future<Output = AttemptBegin> + Send>>;

/// What the begin of a task confirmation gave.
#[derive(Debug)]
pub enum AttemptBegin {
    /// The attempt began: its claimed task, with the begin time that the
    /// begin committed, goes to the fresh child.
    Begun(Box<ClaimedTask>),
    /// The begin began no attempt (the claim was lost, the deadline passed,
    /// a stop request reached it, the statement failed, ...). No child runs
    /// it; the submitter settles what its claim still owes.
    NotBegun,
}

/// The begin of one task confirmation, which the isolated slot calls once
/// its fresh child is ready, at most once.
pub struct AttemptBeginOnReady(Box<dyn FnOnce() -> AttemptBeginFuture + Send>);

impl AttemptBeginOnReady {
    /// The begin `begin`.
    pub fn new(begin: Box<dyn FnOnce() -> AttemptBeginFuture + Send>) -> Self {
        Self(begin)
    }

    /// Begins the confirmation.
    pub(super) async fn begin(self) -> AttemptBegin {
        (self.0)().await
    }
}

impl std::fmt::Debug for AttemptBeginOnReady {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AttemptBeginOnReady")
    }
}

/// A task confirmation as the worker submits it: what the routing and the
/// log of the pool read before the begin, its input text, and its begin.
#[derive(Debug)]
pub struct AttemptConfirmationRun {
    /// The task run of the attempt.
    pub task_id: Uuid,
    /// The claim generation of the claim that the begin fences.
    pub claim_generation: i64,
    /// The stored options of the task run: the isolated route of the run
    /// (its work, its deadline and its cancel stop) is read from them.
    pub options: StoredOptions,
    /// The log fields of the attempt.
    pub log: AttemptLog,
    /// The input text of the run frame.
    pub input: TaskInputText,
    /// The begin that the slot calls on the ready fresh child.
    pub begin: AttemptBeginOnReady,
}
