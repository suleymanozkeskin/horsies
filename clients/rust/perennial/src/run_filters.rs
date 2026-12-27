//! The filter of `ops().list_runs`: one list for each question. Each list has a type of its own with the narrowings that
//! it takes, so a narrowing that does not fit its list does not compile.

use perennial_core::operations::ops::{
    ChildRuns as CoreChildRuns, OpenTaskState, OpenWorkflowState, RunFilter as CoreRunFilter,
    RunSubject, RunsBefore, TaskTarget, Wanted, WorkflowTarget,
};

use crate::definitions::DefinitionRef;
use crate::reasons::{CallName, InvalidCall, InvalidCallCode, RunId};
use crate::runs::{
    QuarantineReason, RunEndKind, RunRef, TaskRunOpenCode, TaskRunRef, Timestamp, WorkflowRef,
    WorkflowRunId,
};
use crate::wire;

/// The ends of a run that did not complete.
pub const NOT_COMPLETED_ENDS: &[RunEndKind] = &[
    RunEndKind::Failed,
    RunEndKind::Cancelled,
    RunEndKind::DeadlinePassed,
];

/// The state of a workflow run that did not end and is not quarantined.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OpenWorkflowRunState {
    Active,
    Paused,
    Ending,
}

/// Whether a list of ended workflow runs holds the child runs too.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChildRuns {
    Included,
    LeftOut,
}

/// The filter of `ops().list_runs`: one list for each question. Each list has a type of its own with the narrowings
/// that it takes. A set of states, ends or reasons that is not given is every one; an empty set is an `InvalidCall`.
#[derive(Debug, Clone)]
#[must_use]
pub struct RunFilter {
    list: RunList,
}

#[derive(Debug, Clone)]
enum RunList {
    OpenTaskRuns(OpenTaskRuns),
    EndedTaskRuns(EndedTaskRuns),
    OpenWorkflowRuns(OpenWorkflowRuns),
    EndedWorkflowRuns(EndedWorkflowRuns),
    QuarantinedWorkflowRuns(QuarantinedWorkflowRuns),
    ChildrenOf(WorkflowRunId),
    StepsOf(WorkflowRunId),
    RerunsOf(RunId),
}

/// The task whose runs a list holds.
#[derive(Debug, Clone)]
enum TaskOfList {
    Every,
    Named(String),
}

/// The workflow whose runs a list holds.
#[derive(Debug, Clone)]
enum WorkflowOfList {
    Every,
    EveryVersion(String),
    Version(&'static str, Option<u16>),
}

/// The states, ends or reasons of a list.
#[derive(Debug, Clone)]
enum Members<T> {
    Every,
    Only(Vec<T>),
}

/// The time bound of a list.
#[derive(Debug, Clone, Copy)]
enum Bound {
    NoBound,
    Before(Timestamp),
}

impl RunFilter {
    /// The task runs that did not end, the newest first, the runs of steps included.
    pub fn open_task_runs() -> OpenTaskRuns {
        OpenTaskRuns {
            task: TaskOfList::Every,
            states: Members::Every,
            before: Bound::NoBound,
        }
    }
    /// The task runs that ended, the last end first. The runs of steps are left out: `steps_of` lists them.
    pub fn ended_task_runs() -> EndedTaskRuns {
        EndedTaskRuns {
            task: TaskOfList::Every,
            ends: Members::Every,
            before: Bound::NoBound,
        }
    }
    /// The workflow runs that did not end and are not quarantined, the newest first, child runs included.
    pub fn open_workflow_runs() -> OpenWorkflowRuns {
        OpenWorkflowRuns {
            workflow: WorkflowOfList::Every,
            states: Members::Every,
            before: Bound::NoBound,
        }
    }
    /// The workflow runs that ended, the last end first. `children`: whether the list holds the child runs too.
    pub fn ended_workflow_runs(children: ChildRuns) -> EndedWorkflowRuns {
        EndedWorkflowRuns {
            workflow: WorkflowOfList::Every,
            children,
            ends: Members::Every,
            before: Bound::NoBound,
        }
    }
    /// The quarantined workflow runs, also the ones that were paused or ending, child runs included.
    pub fn quarantined_workflow_runs() -> QuarantinedWorkflowRuns {
        QuarantinedWorkflowRuns {
            workflow: WorkflowOfList::Every,
            reasons: Members::Every,
            before: Bound::NoBound,
        }
    }
    /// The child runs of a workflow run, in step order.
    pub fn children_of<W: WorkflowRef>(run: &W) -> RunFilter {
        RunFilter {
            list: RunList::ChildrenOf(run.id().clone()),
        }
    }
    /// The task runs of the steps of a workflow run, in step order.
    pub fn steps_of<W: WorkflowRef>(run: &W) -> RunFilter {
        RunFilter {
            list: RunList::StepsOf(run.id().clone()),
        }
    }
    /// The reruns of a run, the newest first.
    pub fn reruns_of<R: RunRef>(run: &R) -> RunFilter {
        RunFilter {
            list: RunList::RerunsOf(run.to_run_id()),
        }
    }
}

/// The list of [`RunFilter::open_task_runs`].
#[derive(Debug, Clone)]
#[must_use]
pub struct OpenTaskRuns {
    task: TaskOfList,
    states: Members<TaskRunOpenCode>,
    before: Bound,
}

impl OpenTaskRuns {
    /// Only the runs of this task definition. The last call of `definition` or `name` counts.
    pub fn definition<In, T, E>(
        self,
        definition: DefinitionRef<TaskRunRef<In, T, E>>,
    ) -> OpenTaskRuns {
        OpenTaskRuns {
            task: TaskOfList::Named(definition.name().to_owned()),
            ..self
        }
    }
    /// Only the runs of the task with this registered name.
    pub fn name(self, name: &str) -> OpenTaskRuns {
        OpenTaskRuns {
            task: TaskOfList::Named(name.to_owned()),
            ..self
        }
    }
    /// Only runs in one of `states`.
    pub fn states(self, states: &[TaskRunOpenCode]) -> OpenTaskRuns {
        OpenTaskRuns {
            states: Members::Only(states.to_vec()),
            ..self
        }
    }
    /// Only runs whose id was made before `at`.
    pub fn before(self, at: Timestamp) -> OpenTaskRuns {
        OpenTaskRuns {
            before: Bound::Before(at),
            ..self
        }
    }
}

impl From<OpenTaskRuns> for RunFilter {
    fn from(filter: OpenTaskRuns) -> RunFilter {
        RunFilter {
            list: RunList::OpenTaskRuns(filter),
        }
    }
}

/// The list of [`RunFilter::ended_task_runs`].
#[derive(Debug, Clone)]
#[must_use]
pub struct EndedTaskRuns {
    task: TaskOfList,
    ends: Members<RunEndKind>,
    before: Bound,
}

impl EndedTaskRuns {
    /// Only the runs of this task definition. The last call of `definition` or `name` counts.
    pub fn definition<In, T, E>(
        self,
        definition: DefinitionRef<TaskRunRef<In, T, E>>,
    ) -> EndedTaskRuns {
        EndedTaskRuns {
            task: TaskOfList::Named(definition.name().to_owned()),
            ..self
        }
    }
    /// Only the runs of the task with this registered name.
    pub fn name(self, name: &str) -> EndedTaskRuns {
        EndedTaskRuns {
            task: TaskOfList::Named(name.to_owned()),
            ..self
        }
    }
    /// Only runs with one of `ends`. [`NOT_COMPLETED_ENDS`]: the runs that did not complete.
    pub fn ends(self, ends: &[RunEndKind]) -> EndedTaskRuns {
        EndedTaskRuns {
            ends: Members::Only(ends.to_vec()),
            ..self
        }
    }
    /// Only runs that ended before `at`.
    pub fn before(self, at: Timestamp) -> EndedTaskRuns {
        EndedTaskRuns {
            before: Bound::Before(at),
            ..self
        }
    }
}

impl From<EndedTaskRuns> for RunFilter {
    fn from(filter: EndedTaskRuns) -> RunFilter {
        RunFilter {
            list: RunList::EndedTaskRuns(filter),
        }
    }
}

/// The list of [`RunFilter::open_workflow_runs`].
#[derive(Debug, Clone)]
#[must_use]
pub struct OpenWorkflowRuns {
    workflow: WorkflowOfList,
    states: Members<OpenWorkflowRunState>,
    before: Bound,
}

impl OpenWorkflowRuns {
    /// Only the runs of this workflow definition: its version. The last call of `definition` or `name` counts.
    pub fn definition<W: WorkflowRef>(self, definition: DefinitionRef<W>) -> OpenWorkflowRuns {
        OpenWorkflowRuns {
            workflow: WorkflowOfList::Version(definition.name(), definition.version()),
            ..self
        }
    }
    /// Only the runs of the workflow with this registered name: every version.
    pub fn name(self, name: &str) -> OpenWorkflowRuns {
        OpenWorkflowRuns {
            workflow: WorkflowOfList::EveryVersion(name.to_owned()),
            ..self
        }
    }
    /// Only runs in one of `states`.
    pub fn states(self, states: &[OpenWorkflowRunState]) -> OpenWorkflowRuns {
        OpenWorkflowRuns {
            states: Members::Only(states.to_vec()),
            ..self
        }
    }
    /// Only runs whose id was made before `at`.
    pub fn before(self, at: Timestamp) -> OpenWorkflowRuns {
        OpenWorkflowRuns {
            before: Bound::Before(at),
            ..self
        }
    }
}

impl From<OpenWorkflowRuns> for RunFilter {
    fn from(filter: OpenWorkflowRuns) -> RunFilter {
        RunFilter {
            list: RunList::OpenWorkflowRuns(filter),
        }
    }
}

/// The list of [`RunFilter::ended_workflow_runs`].
#[derive(Debug, Clone)]
#[must_use]
pub struct EndedWorkflowRuns {
    workflow: WorkflowOfList,
    children: ChildRuns,
    ends: Members<RunEndKind>,
    before: Bound,
}

impl EndedWorkflowRuns {
    /// Only the runs of this workflow definition: its version. The last call of `definition` or `name` counts.
    pub fn definition<W: WorkflowRef>(self, definition: DefinitionRef<W>) -> EndedWorkflowRuns {
        EndedWorkflowRuns {
            workflow: WorkflowOfList::Version(definition.name(), definition.version()),
            ..self
        }
    }
    /// Only the runs of the workflow with this registered name: every version.
    pub fn name(self, name: &str) -> EndedWorkflowRuns {
        EndedWorkflowRuns {
            workflow: WorkflowOfList::EveryVersion(name.to_owned()),
            ..self
        }
    }
    /// Only runs with one of `ends`. [`NOT_COMPLETED_ENDS`]: the runs that did not complete.
    pub fn ends(self, ends: &[RunEndKind]) -> EndedWorkflowRuns {
        EndedWorkflowRuns {
            ends: Members::Only(ends.to_vec()),
            ..self
        }
    }
    /// Only runs that ended before `at`.
    pub fn before(self, at: Timestamp) -> EndedWorkflowRuns {
        EndedWorkflowRuns {
            before: Bound::Before(at),
            ..self
        }
    }
}

impl From<EndedWorkflowRuns> for RunFilter {
    fn from(filter: EndedWorkflowRuns) -> RunFilter {
        RunFilter {
            list: RunList::EndedWorkflowRuns(filter),
        }
    }
}

/// The list of [`RunFilter::quarantined_workflow_runs`].
#[derive(Debug, Clone)]
#[must_use]
pub struct QuarantinedWorkflowRuns {
    workflow: WorkflowOfList,
    reasons: Members<QuarantineReason>,
    before: Bound,
}

impl QuarantinedWorkflowRuns {
    /// Only the runs of this workflow definition: its version. The last call of `definition` or `name` counts.
    pub fn definition<W: WorkflowRef>(
        self,
        definition: DefinitionRef<W>,
    ) -> QuarantinedWorkflowRuns {
        QuarantinedWorkflowRuns {
            workflow: WorkflowOfList::Version(definition.name(), definition.version()),
            ..self
        }
    }
    /// Only the runs of the workflow with this registered name: every version.
    pub fn name(self, name: &str) -> QuarantinedWorkflowRuns {
        QuarantinedWorkflowRuns {
            workflow: WorkflowOfList::EveryVersion(name.to_owned()),
            ..self
        }
    }
    /// Only runs with one of `reasons`.
    pub fn reasons(self, reasons: &[QuarantineReason]) -> QuarantinedWorkflowRuns {
        QuarantinedWorkflowRuns {
            reasons: Members::Only(reasons.to_vec()),
            ..self
        }
    }
    /// Only runs whose quarantine began before `at`.
    pub fn before(self, at: Timestamp) -> QuarantinedWorkflowRuns {
        QuarantinedWorkflowRuns {
            before: Bound::Before(at),
            ..self
        }
    }
}

impl From<QuarantinedWorkflowRuns> for RunFilter {
    fn from(filter: QuarantinedWorkflowRuns) -> RunFilter {
        RunFilter {
            list: RunList::QuarantinedWorkflowRuns(filter),
        }
    }
}

const CALL: CallName = CallName::ListRuns;

/// Errors: `InvalidCall` for a name that is empty, above its bound or has a NUL character.
fn checked_name(name: &str) -> Result<String, InvalidCall> {
    wire::registered_name(CALL, "filter", name)?;
    Ok(name.to_owned())
}

fn task_target(task: &TaskOfList) -> Result<TaskTarget, InvalidCall> {
    match task {
        TaskOfList::Every => Ok(TaskTarget::EveryTask),
        TaskOfList::Named(name) => Ok(TaskTarget::Task {
            name: checked_name(name)?,
        }),
    }
}

/// Errors: `InvalidCall` for a wrong name. A workflow definition with no version, or with one that the store does not
/// hold, is a defect: the definition check refuses it before a client exists.
fn workflow_target(workflow: &WorkflowOfList) -> Result<WorkflowTarget, InvalidCall> {
    match workflow {
        WorkflowOfList::Every => Ok(WorkflowTarget::EveryWorkflow),
        WorkflowOfList::EveryVersion(name) => Ok(WorkflowTarget::AllVersions {
            name: checked_name(name)?,
        }),
        WorkflowOfList::Version(name, version) => match version.map(i16::try_from) {
            Some(Ok(version)) => Ok(WorkflowTarget::OneVersion {
                name: checked_name(name)?,
                version,
            }),
            Some(Err(_)) | None => crate::link::defect(
                "list_runs".to_owned(),
                format!("the workflow definition {name} has the version {version:?}"),
            ),
        },
    }
}

/// Errors: `InvalidCall` for an empty set.
fn wanted<T: Copy, C>(
    members: &Members<T>,
    every: fn() -> Wanted<C>,
    to_core: fn(T) -> C,
) -> Result<Wanted<C>, InvalidCall> {
    match members {
        Members::Every => Ok(every()),
        Members::Only(members) => Wanted::new(members.iter().copied().map(to_core).collect())
            .map_err(|empty| {
                wire::invalid_call(
                    CALL,
                    InvalidCallCode::CountOutOfRange,
                    "filter",
                    empty.to_string(),
                )
            }),
    }
}

/// Errors: `InvalidCall` for a time that the wire does not hold ([`wire::wire_instant`]).
fn runs_before(before: Bound) -> Result<RunsBefore, InvalidCall> {
    match before {
        Bound::NoBound => Ok(RunsBefore::NoBound),
        Bound::Before(at) => {
            wire::wire_instant(CALL, "filter", at)?;
            Ok(RunsBefore::Before(at))
        }
    }
}

fn open_task_state(state: TaskRunOpenCode) -> OpenTaskState {
    match state {
        TaskRunOpenCode::Waiting => OpenTaskState::Waiting,
        TaskRunOpenCode::WaitsForWorkflowRun => OpenTaskState::WaitsForWorkflowRun,
        TaskRunOpenCode::Claimed => OpenTaskState::Claimed,
        TaskRunOpenCode::Running => OpenTaskState::Running,
        TaskRunOpenCode::Cancelling => OpenTaskState::Cancelling,
    }
}

fn open_workflow_state(state: OpenWorkflowRunState) -> OpenWorkflowState {
    match state {
        OpenWorkflowRunState::Active => OpenWorkflowState::Active,
        OpenWorkflowRunState::Paused => OpenWorkflowState::Paused,
        OpenWorkflowRunState::Ending => OpenWorkflowState::Ending,
    }
}

impl RunFilter {
    /// The filter of the core. Pure.
    ///
    /// Errors: `InvalidCall` for a wrong name, an empty set, or a time that the wire does not hold.
    pub(crate) fn to_core(&self) -> Result<CoreRunFilter, InvalidCall> {
        let end = crate::mirror::run_end_kind_to_core;
        Ok(match &self.list {
            RunList::OpenTaskRuns(list) => CoreRunFilter::OpenTaskRuns {
                target: task_target(&list.task)?,
                states: wanted(&list.states, Wanted::every_open_task_state, open_task_state)?,
                before: runs_before(list.before)?,
            },
            RunList::EndedTaskRuns(list) => CoreRunFilter::EndedTaskRuns {
                target: task_target(&list.task)?,
                ends: wanted(&list.ends, Wanted::every_end, end)?,
                before: runs_before(list.before)?,
            },
            RunList::OpenWorkflowRuns(list) => CoreRunFilter::OpenWorkflowRuns {
                target: workflow_target(&list.workflow)?,
                states: wanted(
                    &list.states,
                    Wanted::every_open_workflow_state,
                    open_workflow_state,
                )?,
                before: runs_before(list.before)?,
            },
            RunList::EndedWorkflowRuns(list) => CoreRunFilter::EndedWorkflowRuns {
                target: workflow_target(&list.workflow)?,
                ends: wanted(&list.ends, Wanted::every_end, end)?,
                children: match list.children {
                    ChildRuns::Included => CoreChildRuns::Included,
                    ChildRuns::LeftOut => CoreChildRuns::LeftOut,
                },
                before: runs_before(list.before)?,
            },
            RunList::QuarantinedWorkflowRuns(list) => CoreRunFilter::QuarantinedWorkflowRuns {
                target: workflow_target(&list.workflow)?,
                reasons: wanted(
                    &list.reasons,
                    Wanted::every_reason,
                    crate::mirror::quarantine_reason_to_core,
                )?,
                before: runs_before(list.before)?,
            },
            RunList::ChildrenOf(run) => CoreRunFilter::ChildrenOf {
                parent: run.to_core().uuid(),
            },
            RunList::StepsOf(run) => CoreRunFilter::StepsOf {
                run: run.to_core().uuid(),
            },
            RunList::RerunsOf(run) => CoreRunFilter::RerunsOf {
                source: match run {
                    RunId::Task(id) => RunSubject::TaskRun(id.to_core().uuid()),
                    RunId::Workflow(id) => RunSubject::WorkflowRun(id.to_core().uuid()),
                },
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn code_of(filter: impl Into<RunFilter>) -> InvalidCallCode {
        filter
            .into()
            .to_core()
            .expect_err("the filter is refused")
            .code
    }

    #[test]
    fn an_empty_set_is_refused_and_a_set_that_is_not_given_is_every_member() {
        let count = InvalidCallCode::CountOutOfRange;
        assert_eq!(code_of(RunFilter::open_task_runs().states(&[])), count);
        assert_eq!(code_of(RunFilter::ended_task_runs().ends(&[])), count);
        assert_eq!(code_of(RunFilter::open_workflow_runs().states(&[])), count);
        let quarantined = RunFilter::quarantined_workflow_runs().reasons(&[]);
        assert_eq!(code_of(quarantined), count);

        let every = RunFilter::from(RunFilter::ended_workflow_runs(ChildRuns::Included));
        assert_eq!(
            every.to_core().expect("a filter"),
            CoreRunFilter::EndedWorkflowRuns {
                target: WorkflowTarget::EveryWorkflow,
                ends: Wanted::every_end(),
                children: CoreChildRuns::Included,
                before: RunsBefore::NoBound,
            }
        );
    }

    #[test]
    fn an_empty_name_is_refused() {
        let nameless = RunFilter::open_task_runs().name("");
        assert_eq!(code_of(nameless), InvalidCallCode::NameInvalid);
    }
}
