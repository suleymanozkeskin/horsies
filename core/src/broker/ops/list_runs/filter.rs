//! The closed filter of the run list, its page request and its cursor.
//!
//! One variant per list; a variant holds only the narrowing that its list
//! accepts, so a combination that no list serves cannot be built.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::repeat::{BinaryReader, PageCursorText, TextFormError, TextFormKind};
use crate::catalog::{QuarantineReason, RunEndKind, WorkflowRunStateCode};
use crate::core::defaults::DEFINITION_NAME_MAX_BYTES;
use crate::core::history::reads::pages::{validate_page_size, PageRequestError};
use crate::workflow_engine::quarantine::list::QuarantinedRunCursor;

/// The format version of a run list cursor.
const RUN_LIST_CURSOR_VERSION: u8 = 1;

/// The task runs that a list reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskTarget {
    EveryTask,
    /// The runs of the task with this registered name.
    Task {
        name: String,
    },
}

/// The workflow runs that a list reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowTarget {
    EveryWorkflow,
    /// The runs of every version of this workflow.
    AllVersions {
        name: String,
    },
    /// The runs of exactly this version.
    OneVersion {
        name: String,
        version: i16,
    },
}

/// The time bound of a list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunsBefore {
    NoBound,
    /// Only runs whose ordered time is before this time. The ordered time of
    /// a list is the id time of the run (open task runs, workflow runs, live
    /// task runs, reruns), the end time (not-completed lists), or the
    /// quarantine time (quarantined runs).
    Before(DateTime<Utc>),
}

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

/// The states or the ends that a list wants: at least one.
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

impl Wanted<RunEndKind> {
    /// Every end of a run.
    pub fn every_end() -> Self {
        Self(RunEndKind::ALL.to_vec())
    }
}

/// Whether a list of ended workflow runs holds the child runs too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildRuns {
    Included,
    LeftOut,
}

impl Wanted<OpenWorkflowState> {
    /// Every open state of a workflow run that is not quarantined.
    pub fn every_open_workflow_state() -> Self {
        Self(OpenWorkflowState::ALL.to_vec())
    }
}

/// The ends of a run that a command can act on again: not completed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotCompletedEnd {
    Failed,
    Cancelled,
    DeadlinePassed,
}

impl NotCompletedEnd {
    /// The stored outcome codes of `end`, or of all three ends when none.
    pub fn outcome_codes(end: Option<Self>) -> Vec<i16> {
        match end {
            None => vec![2, 3, 4],
            Some(Self::Failed) => vec![2],
            Some(Self::Cancelled) => vec![3],
            Some(Self::DeadlinePassed) => vec![4],
        }
    }
}

/// What the task run list reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskRunScope {
    /// Open task runs, then ended not-completed task runs.
    OpenAndNotCompleted,
    OpenInState(OpenTaskState),
    /// Ended task runs that are not completed and not steps.
    NotCompleted(Option<NotCompletedEnd>),
}

/// What the workflow run list reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowRunScope {
    EveryRun,
    InState(WorkflowRunStateCode),
    EndedAs(RunEndKind),
}

/// A task run or a workflow run, by id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunSubject {
    TaskRun(Uuid),
    WorkflowRun(Uuid),
}

/// The closed filter of `list_runs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunFilter {
    /// The task runs that did not end, newest first, the runs of steps
    /// included.
    OpenTaskRuns {
        target: TaskTarget,
        states: Wanted<OpenTaskState>,
        before: RunsBefore,
    },
    /// The workflow runs that did not end and are not quarantined, newest
    /// first, child runs included.
    OpenWorkflowRuns {
        target: WorkflowTarget,
        states: Wanted<OpenWorkflowState>,
        before: RunsBefore,
    },
    /// The task runs that ended, the last end first, without the runs of
    /// steps.
    EndedTaskRuns {
        target: TaskTarget,
        ends: Wanted<RunEndKind>,
        before: RunsBefore,
    },
    /// The workflow runs that ended, the last end first.
    EndedWorkflowRuns {
        target: WorkflowTarget,
        ends: Wanted<RunEndKind>,
        children: ChildRuns,
        before: RunsBefore,
    },
    TaskRuns {
        target: TaskTarget,
        scope: TaskRunScope,
        before: RunsBefore,
    },
    WorkflowRuns {
        target: WorkflowTarget,
        scope: WorkflowRunScope,
        before: RunsBefore,
    },
    /// Quarantined workflow runs of every version. An empty `reasons` reads
    /// every reason.
    Quarantined {
        target: WorkflowTarget,
        reasons: Vec<QuarantineReason>,
        before: RunsBefore,
    },
    /// Ended not-completed workflow runs (roots and end hook runs).
    NotCompletedWorkflowRuns {
        target: WorkflowTarget,
        end: Option<NotCompletedEnd>,
        before: RunsBefore,
    },
    /// Claimed and running task runs, from a bounded scan of the open entries.
    LiveTaskRuns {
        target: TaskTarget,
        before: RunsBefore,
    },
    /// The child workflow runs of a workflow run, in step order.
    ChildrenOf { parent: Uuid },
    /// The task runs of the steps of a workflow run, in step order.
    StepsOf { run: Uuid },
    /// The reruns of a run, newest first.
    RerunsOf { source: RunSubject },
}

/// Why a filter cannot be served.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RunFilterError {
    #[error("name must be 1..={DEFINITION_NAME_MAX_BYTES} UTF-8 bytes, got {actual_bytes}")]
    NameOutOfRange { actual_bytes: usize },
    #[error("workflow version must be at least 1, got {version}")]
    VersionBelowOne { version: i16 },
}

impl RunFilter {
    /// Checks the names and the version of the filter.
    ///
    /// Errors: [`RunFilterError`].
    pub fn validate(&self) -> Result<(), RunFilterError> {
        match self {
            Self::OpenTaskRuns { target, .. }
            | Self::EndedTaskRuns { target, .. }
            | Self::TaskRuns { target, .. }
            | Self::LiveTaskRuns { target, .. } => validate_task_target(target),
            Self::OpenWorkflowRuns { target, .. }
            | Self::EndedWorkflowRuns { target, .. }
            | Self::WorkflowRuns { target, .. }
            | Self::Quarantined { target, .. }
            | Self::NotCompletedWorkflowRuns { target, .. } => validate_workflow_target(target),
            Self::ChildrenOf { .. } | Self::StepsOf { .. } | Self::RerunsOf { .. } => Ok(()),
        }
    }
}

fn validate_name(name: &str) -> Result<(), RunFilterError> {
    match name.is_empty() || name.len() > DEFINITION_NAME_MAX_BYTES {
        true => Err(RunFilterError::NameOutOfRange {
            actual_bytes: name.len(),
        }),
        false => Ok(()),
    }
}

fn validate_task_target(target: &TaskTarget) -> Result<(), RunFilterError> {
    match target {
        TaskTarget::EveryTask => Ok(()),
        TaskTarget::Task { name } => validate_name(name),
    }
}

fn validate_workflow_target(target: &WorkflowTarget) -> Result<(), RunFilterError> {
    match target {
        WorkflowTarget::EveryWorkflow => Ok(()),
        WorkflowTarget::AllVersions { name } => validate_name(name),
        WorkflowTarget::OneVersion { name, version } => {
            validate_name(name)?;
            match *version >= 1 {
                true => Ok(()),
                false => Err(RunFilterError::VersionBelowOne { version: *version }),
            }
        }
    }
}

/// Where the next page starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunListCursor {
    /// After a run of an id-ordered list.
    RunId { run_id: Uuid, class: i16 },
    /// After an open task run (phase 1) of the task run list.
    OpenTask { run_id: Uuid, class: i16 },
    /// After an ended task run of the task run list, or a run of a
    /// not-completed list: by end position.
    EndedRun {
        end_position: i64,
        run_id: Uuid,
        class: i16,
    },
    /// After a step of a step-ordered list.
    Step { step_seq: i32 },
    /// After a quarantined run.
    Quarantined(QuarantinedRunCursor),
}

/// The list tag of a cursor, so a cursor of one list is refused by another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CursorTag {
    Id = 20,
    OpenTask = 21,
    End = 22,
    Step = 23,
}

impl RunListCursor {
    /// The cursor's text form (`pc_...`).
    ///
    /// Errors: the text form cannot be built.
    pub fn to_text(self) -> Result<String, TextFormError> {
        let mut payload = vec![RUN_LIST_CURSOR_VERSION];
        match self {
            Self::RunId { run_id, class } => push_id(&mut payload, CursorTag::Id, run_id, class),
            Self::OpenTask { run_id, class } => {
                push_id(&mut payload, CursorTag::OpenTask, run_id, class);
            }
            Self::EndedRun {
                end_position,
                run_id,
                class,
            } => {
                payload.push(CursorTag::End as u8);
                payload.extend_from_slice(&end_position.to_be_bytes());
                payload.extend_from_slice(run_id.as_bytes());
                payload.extend_from_slice(&class.to_be_bytes());
            }
            Self::Step { step_seq } => {
                payload.push(CursorTag::Step as u8);
                payload.extend_from_slice(&step_seq.to_be_bytes());
            }
            Self::Quarantined(cursor) => return cursor.to_text(),
        };
        PageCursorText(payload).to_text()
    }

    /// The cursor of a text form.
    ///
    /// Errors: a malformed or newer text; a cursor of another list.
    pub fn parse(text: &str) -> Result<Self, PageRequestError> {
        if let Ok(quarantine) = QuarantinedRunCursor::parse(text) {
            return Ok(Self::Quarantined(quarantine));
        }
        let wrapped = PageCursorText::parse(text)?;
        let mut reader = BinaryReader::new(&wrapped.0, TextFormKind::PageCursor);
        let version = reader.read_u8()?;
        if version == 0 {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::PageCursor,
                reason: "run list cursor version must be >= 1",
            }
            .into());
        }
        if version > RUN_LIST_CURSOR_VERSION {
            return Err(TextFormError::NewerFormat {
                expected: TextFormKind::PageCursor,
                version,
            }
            .into());
        }
        let cursor = match reader.read_u8()? {
            tag if tag == CursorTag::Id as u8 => Self::RunId {
                run_id: reader.read_uuid()?,
                class: reader.read_i16()?,
            },
            tag if tag == CursorTag::OpenTask as u8 => Self::OpenTask {
                run_id: reader.read_uuid()?,
                class: reader.read_i16()?,
            },
            tag if tag == CursorTag::End as u8 => Self::EndedRun {
                end_position: reader.read_i64()?,
                run_id: reader.read_uuid()?,
                class: reader.read_i16()?,
            },
            tag if tag == CursorTag::Step as u8 => Self::Step {
                step_seq: reader.read_i32()?,
            },
            _ => return Err(PageRequestError::CursorOfAnotherList),
        };
        reader.finish()?;
        Ok(cursor)
    }
}

fn push_id(payload: &mut Vec<u8>, tag: CursorTag, run_id: Uuid, class: i16) {
    payload.push(tag as u8);
    payload.extend_from_slice(run_id.as_bytes());
    payload.extend_from_slice(&class.to_be_bytes());
}

/// One page request: the filter, the size (1 to `PAGE_MAXIMUM`) and where it
/// starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunListRequest {
    pub filter: RunFilter,
    size: usize,
    pub after: Option<RunListCursor>,
}

impl RunListRequest {
    /// A request for the page of `size` runs after `after`.
    ///
    /// Errors: a size outside 1 to `PAGE_MAXIMUM`; a filter that
    /// [`RunFilter::validate`] refuses.
    pub fn new(
        filter: RunFilter,
        size: usize,
        after: Option<RunListCursor>,
    ) -> Result<Self, RunListRequestError> {
        validate_page_size(size)?;
        filter.validate()?;
        Ok(Self {
            filter,
            size,
            after,
        })
    }

    pub fn size(&self) -> usize {
        self.size
    }
}

/// Why a request cannot be built.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RunListRequestError {
    #[error(transparent)]
    Page(#[from] PageRequestError),
    #[error(transparent)]
    Filter(#[from] RunFilterError),
}
