//! The values of end hooks: a hook target id, a hook index, the hook list of
//! one subject, the subject itself, the run that owns a start, and the
//! outcome of one start.

use std::fmt;

use uuid::Uuid;

use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::core::defaults::HOOKS_PER_SUBJECT_MAXIMUM;

/// The id of one registered hook target (`perennial_hook_targets.hook_target_id`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HookTargetId(i32);

impl HookTargetId {
    /// Wraps a registered id. Registration writes ids from 1 up.
    pub fn new(id: i32) -> Result<Self, EndHookListError> {
        if id < 1 {
            return Err(EndHookListError::TargetIdNotPositive { id });
        }
        Ok(Self(id))
    }

    /// The stored id.
    pub const fn get(self) -> i32 {
        self.0
    }
}

/// The 1-based place of a hook in its subject's list (1 to
/// `HOOKS_PER_SUBJECT_MAXIMUM`), as `hook_index` stores it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HookIndex(i16);

impl HookIndex {
    /// The index of the element at `position` (0-based) of a hook list.
    pub(crate) fn of_position(position: usize) -> Result<Self, EndHookListError> {
        let one_based = position.saturating_add(1);
        if one_based > HOOKS_PER_SUBJECT_MAXIMUM {
            return Err(EndHookListError::TooManyHooks { count: one_based });
        }
        let stored = i16::try_from(one_based)
            .map_err(|_| EndHookListError::TooManyHooks { count: one_based })?;
        Ok(Self(stored))
    }

    /// A stored `hook_index` (1 to `HOOKS_PER_SUBJECT_MAXIMUM`).
    pub fn from_stored(stored: i16) -> Result<Self, EndHookListError> {
        let in_range = matches!(
            usize::try_from(stored),
            Ok(value) if (1..=HOOKS_PER_SUBJECT_MAXIMUM).contains(&value)
        );
        if !in_range {
            return Err(EndHookListError::IndexOutOfRange { stored });
        }
        Ok(Self(stored))
    }

    /// The stored 1-based index.
    pub const fn get(self) -> i16 {
        self.0
    }
}

/// The hooks of one subject: 1 to `HOOKS_PER_SUBJECT_MAXIMUM` targets in hook
/// index order. A subject with no hook has no list (see [`DeclaredEndHooks`]).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EndHookList {
    targets: Vec<HookTargetId>,
}

impl EndHookList {
    /// A list of 1 to `HOOKS_PER_SUBJECT_MAXIMUM` targets. A target may appear
    /// more than once: each place is one hook with its own index.
    pub fn new(targets: Vec<HookTargetId>) -> Result<Self, EndHookListError> {
        if targets.is_empty() {
            return Err(EndHookListError::EmptyList);
        }
        if targets.len() > HOOKS_PER_SUBJECT_MAXIMUM {
            return Err(EndHookListError::TooManyHooks {
                count: targets.len(),
            });
        }
        Ok(Self { targets })
    }

    /// The targets in hook index order.
    pub fn targets(&self) -> &[HookTargetId] {
        &self.targets
    }

    /// Each hook with its 1-based index. [`Self::new`] keeps a list at
    /// `HOOKS_PER_SUBJECT_MAXIMUM` targets or fewer, so every place has an
    /// index.
    pub(crate) fn indexed(&self) -> Vec<(HookIndex, HookTargetId)> {
        self.targets
            .iter()
            .enumerate()
            .map(|(position, target)| {
                let index = HookIndex::of_position(position).unwrap_or_else(|cause| {
                    panic!(
                        "hook list of {} targets: place {position}: {cause}",
                        self.targets.len()
                    )
                });
                (index, *target)
            })
            .collect()
    }

    /// The stored `integer[]` form.
    pub fn stored_ids(&self) -> Vec<i32> {
        self.targets.iter().map(|target| target.get()).collect()
    }
}

/// The hooks that a subject declares: none, or a list.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub enum DeclaredEndHooks {
    /// The subject starts nothing when it ends.
    #[default]
    NoHooks,
    /// The subject starts each hook of the list when it ends.
    Listed(EndHookList),
}

impl DeclaredEndHooks {
    /// The declaration of a list of targets: none for an empty list.
    pub fn from_targets(targets: Vec<HookTargetId>) -> Result<Self, EndHookListError> {
        if targets.is_empty() {
            return Ok(Self::NoHooks);
        }
        Ok(Self::Listed(EndHookList::new(targets)?))
    }

    /// The declaration of a stored `hook_target_ids` column (NULL: none).
    pub fn from_stored(stored: Option<Vec<i32>>) -> Result<Self, EndHookListError> {
        match stored {
            None => Ok(Self::NoHooks),
            Some(ids) => {
                let targets = ids
                    .into_iter()
                    .map(HookTargetId::new)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Self::Listed(EndHookList::new(targets)?))
            }
        }
    }

    /// The stored column value: NULL for none.
    pub fn stored_ids(&self) -> Option<Vec<i32>> {
        match self {
            Self::NoHooks => None,
            Self::Listed(list) => Some(list.stored_ids()),
        }
    }
}

/// A refused hook list or hook index.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EndHookListError {
    #[error("a hook list holds at least one hook")]
    EmptyList,
    #[error("a subject has {count} hooks; the maximum is {HOOKS_PER_SUBJECT_MAXIMUM}")]
    TooManyHooks { count: usize },
    #[error("hook target id {id} is not a registered id (ids start at 1)")]
    TargetIdNotPositive { id: i32 },
    #[error("stored hook index {stored} is outside 1..={HOOKS_PER_SUBJECT_MAXIMUM}")]
    IndexOutOfRange { stored: i16 },
}

/// What ended: the run itself, or one step of it that has work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HookSubject {
    /// The end of the run (run hooks; started in the end of the run).
    RunEnd,
    /// The end of one step that has work (step hooks).
    StepEnd { step_seq: i32 },
}

impl HookSubject {
    /// The step number that a hook run and a 'hook not started' event store.
    pub const fn stored_step_seq(self) -> Option<i32> {
        match self {
            Self::RunEnd => None,
            Self::StepEnd { step_seq } => Some(step_seq),
        }
    }
}

impl fmt::Display for HookSubject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RunEnd => write!(f, "the run end"),
            Self::StepEnd { step_seq } => write!(f, "the end of step {step_seq}"),
        }
    }
}

/// The run whose end, or whose step's end, starts hooks. Every hook run lives
/// in this run's tree: the root's id range and the run's retention class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HookOwnerRun {
    pub run: WorkflowRunLocation,
    pub root_workflow_run_id: Uuid,
    /// The run's depth in its tree (0 for a root).
    pub depth: i16,
    /// The wake-up priority of the run's version: the priority of every hook
    /// task run that the run starts.
    pub wake_up_priority: i16,
    /// The trace of the run: the trace of every hook run that the run starts.
    pub run_trace_id: Uuid,
    /// The span of the run: the parent span of the hook runs of its end. The
    /// hook runs of a step end have the span of the step as their parent.
    pub run_span_id: i64,
}

/// Why one hook started no run. The end goes on, and the owner run gets the
/// event 'end hook not started' with this cause as its code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HookNotStartedCause {
    /// A workflow target whose run would be deeper than the tree depth bound.
    DepthLimitReached,
    /// A target whose `REFUSE` run limit had no free place for the key.
    RunLimitFull,
    /// A task target whose task a later deploy made a database step task,
    /// which runs only inside a wake-up.
    TargetIsNotAQueuedTask,
}

impl HookNotStartedCause {
    /// Every cause, in code order.
    pub const ALL: [Self; 3] = [
        Self::DepthLimitReached,
        Self::RunLimitFull,
        Self::TargetIsNotAQueuedTask,
    ];

    /// The stored event code.
    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::DepthLimitReached => 1,
            Self::RunLimitFull => 2,
            Self::TargetIsNotAQueuedTask => 3,
        }
    }

    /// The cause of a stored event code.
    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::DepthLimitReached),
            2 => Some(Self::RunLimitFull),
            3 => Some(Self::TargetIsNotAQueuedTask),
            _ => None,
        }
    }

    /// The text of the cause in a metric label and in the web views.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DepthLimitReached => "DEPTH_LIMIT_REACHED",
            Self::RunLimitFull => "RUN_LIMIT_FULL",
            Self::TargetIsNotAQueuedTask => "TARGET_IS_NOT_A_QUEUED_TASK",
        }
    }
}

/// The run that one hook started.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HookRun {
    /// A hook task run (origin 5 for a step hook, 6 for a run hook).
    Task(Uuid),
    /// A hook workflow run (workflow run origin 6).
    Workflow(Uuid),
}

/// What one hook of one end did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HookStart {
    /// The hook run is written; with a `WAIT` limit at a full key it waits for
    /// a place.
    Started { index: HookIndex, run: HookRun },
    /// The hook run already existed with the same owner: a repeated end.
    AlreadyStarted { index: HookIndex, run: HookRun },
    /// No run; the owner run has the 'end hook not started' event.
    NotStarted {
        index: HookIndex,
        cause: HookNotStartedCause,
    },
}

/// What the hooks of one end did, in hook index order.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HookStartReport {
    pub starts: Vec<HookStart>,
}
