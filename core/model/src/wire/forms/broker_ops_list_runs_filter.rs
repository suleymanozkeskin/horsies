//! How types of this layer stand on the wire.

use crate::catalog::{QuarantineReason, RunEndKind};

/// An open state of a task run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenTaskState {
    Waiting,
    WaitsForWorkflowRun,
    Claimed,
    Running,
    Cancelling,
}

impl OpenTaskState {
    /// Every open state of a task run.
    pub const ALL: [Self; 5] = [
        Self::Waiting,
        Self::WaitsForWorkflowRun,
        Self::Claimed,
        Self::Running,
        Self::Cancelling,
    ];
}

/// An open state of a workflow run that is not quarantined.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenWorkflowState {
    Active,
    Paused,
    Ending,
}

impl OpenWorkflowState {
    /// Every open state of a workflow run that is not quarantined.
    pub const ALL: [Self; 3] = [Self::Active, Self::Paused, Self::Ending];
}

/// The states, the ends or the reasons that a list wants: at least one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wanted<T>(Vec<T>);

/// A list was asked for an empty set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the set is empty: name at least one member, or leave the set out for every one")]
pub struct NothingWanted;

impl<T> Wanted<T> {
    /// The states `states`.
    ///
    /// Errors: [`NothingWanted`] for an empty list.
    pub fn new(states: Vec<T>) -> Result<Self, NothingWanted> {
        match states.is_empty() {
            true => Err(NothingWanted),
            false => Ok(Self(states)),
        }
    }

    pub fn as_slice(&self) -> &[T] {
        &self.0
    }
}

impl Wanted<OpenTaskState> {
    /// Every open state of a task run.
    pub fn every_open_task_state() -> Self {
        Self(OpenTaskState::ALL.to_vec())
    }
}

impl Wanted<QuarantineReason> {
    /// Every reason of a quarantine.
    pub fn every_reason() -> Self {
        Self(QuarantineReason::ALL.to_vec())
    }
}

impl Wanted<RunEndKind> {
    /// Every end of a run.
    pub fn every_end() -> Self {
        Self(RunEndKind::ALL.to_vec())
    }
}

impl Wanted<OpenWorkflowState> {
    /// Every open state of a workflow run that is not quarantined.
    pub fn every_open_workflow_state() -> Self {
        Self(OpenWorkflowState::ALL.to_vec())
    }
}
