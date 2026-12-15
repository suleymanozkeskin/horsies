//! The run that a read or a wait targets, and the definition that a typed ref
//! expects of it.
//!
//! A typed ref of a client names the definition of its run (a task name, or a
//! workflow name). A ref made from an id alone names none. The check of the
//! name is one step, here, and its refusal is `RunOfAnotherDefinition`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::history_reads::{read_task_run_definition, read_task_run_detail};
use crate::broker::workflow_reads::WorkflowRunDetail;
use crate::broker::workflow_reads::{
    read_workflow_run, read_workflow_run_definition, WorkflowReadOutcome,
};
use crate::client::Connected;
use crate::core::history::reads::{TaskReadOutcome, TaskRunDetail};
use crate::operations::reads::context::{codec_of, read_failure, ReadContext};
use crate::operations::reads::convert::{task_absent_failure, workflow_absent_failure};
use crate::operations::CallName;
use crate::refusal::convert::database::defect;
use crate::refusal::{
    CoreComponent, DefectCause, Failure, NameKind, NamedTarget, RefusalKind, RegisteredName,
    StoredWhat, TaskRunId, WorkflowRunId,
};

/// The definition that the ref of a call names for its run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpectedDefinition {
    /// The ref names no definition (it was made from an id).
    Any,
    /// The ref names this definition: the run must be a run of it.
    Named(RegisteredName),
}

impl ExpectedDefinition {
    /// Checks that a run of the definition `found` is the run that the ref
    /// names.
    ///
    /// Errors: `RunOfAnotherDefinition` (with the name found) for another
    /// definition; the defect `StoredValueCorrupt` for a stored name that is no
    /// registered name.
    pub(super) fn check(&self, kind: NameKind, found: &str) -> Result<(), Failure> {
        match self {
            Self::Any => Ok(()),
            Self::Named(expected) if expected.as_str() == found => Ok(()),
            Self::Named(_) => match RegisteredName::new(found.to_owned()) {
                Ok(name) => Err(Failure::refused(
                    RefusalKind::RunOfAnotherDefinition {
                        found: NamedTarget { kind, name },
                    },
                    "the run is a run of another definition than the ref names",
                )),
                Err(_) => Err(defect(
                    DefectCause::StoredValueCorrupt {
                        what: StoredWhat::RowShape,
                    },
                    CoreComponent::Conversion,
                )),
            },
        }
    }
}

impl ExpectedDefinition {
    /// The failure of a wait that found a run of the definition `found` where
    /// this definition was expected: the refusal of [`Self::check`]. A found
    /// definition that this one accepts cannot be refused: that is a defect.
    pub(super) fn failure_of_found(&self, kind: NameKind, found: &str) -> Failure {
        match self.check(kind, found) {
            Err(failure) => failure,
            Ok(()) => defect(
                DefectCause::StoredValueCorrupt {
                    what: StoredWhat::RowShape,
                },
                CoreComponent::Conversion,
            ),
        }
    }
}

/// Reads the detail of a task run and checks its definition.
///
/// Errors: the absence of the run, `RunOfAnotherDefinition`, or the failure of
/// the read.
pub(super) async fn task_detail(
    on: &Connected,
    ctx: &ReadContext,
    call: CallName,
    run: TaskRunId,
    expected: &ExpectedDefinition,
) -> Result<TaskRunDetail, Failure> {
    let read = read_task_run_detail(ctx.pool(), ctx.log(), run.uuid(), None, codec_of(on), None)
        .await
        .map_err(|error| read_failure(call, error))?;
    match read {
        TaskReadOutcome::Found(detail) => {
            expected.check(NameKind::Task, &detail.run.task_name)?;
            Ok(detail)
        }
        TaskReadOutcome::Absent { reason, .. } => {
            Err(task_absent_failure(reason, &run.uuid().to_string()))
        }
    }
}

/// Reads the detail of a workflow run and checks its definition.
///
/// Errors: the absence of the run, `RunOfAnotherDefinition`, or the failure of
/// the read.
pub(super) async fn workflow_detail(
    on: &Connected,
    ctx: &ReadContext,
    call: CallName,
    run: WorkflowRunId,
    expected: &ExpectedDefinition,
) -> Result<WorkflowRunDetail, Failure> {
    let read = read_workflow_run(ctx.pool(), ctx.log(), run.uuid(), None, codec_of(on))
        .await
        .map_err(|error| read_failure(call, error))?;
    match read {
        WorkflowReadOutcome::Found(detail) => {
            expected.check(NameKind::Workflow, &detail.run.workflow_name)?;
            Ok(detail)
        }
        WorkflowReadOutcome::Absent(reason) => {
            Err(workflow_absent_failure(reason, &run.uuid().to_string()))
        }
    }
}

/// Checks the definition of a task run before a read that gives no name.
/// Reads nothing when the ref names no definition; otherwise reads the name
/// of the definition of the run and no value of the run.
///
/// Errors: the absence of the run, `RunOfAnotherDefinition`, or the failure of
/// the read.
pub(super) async fn check_task_definition(
    ctx: &ReadContext,
    call: CallName,
    run: TaskRunId,
    expected: &ExpectedDefinition,
) -> Result<(), Failure> {
    match expected {
        ExpectedDefinition::Any => Ok(()),
        ExpectedDefinition::Named(_) => {
            match read_task_run_definition(ctx.pool(), ctx.log(), run.uuid())
                .await
                .map_err(|error| read_failure(call, error))?
            {
                TaskReadOutcome::Found(found) => expected.check(NameKind::Task, &found),
                TaskReadOutcome::Absent { reason, .. } => {
                    Err(task_absent_failure(reason, &run.uuid().to_string()))
                }
            }
        }
    }
}

/// Checks the definition of a workflow run before a read that gives no name.
/// Reads nothing when the ref names no definition; otherwise reads the name
/// of the definition of the run and no value of the run.
///
/// Errors: as [`check_task_definition`].
pub(super) async fn check_workflow_definition(
    ctx: &ReadContext,
    call: CallName,
    run: WorkflowRunId,
    expected: &ExpectedDefinition,
) -> Result<(), Failure> {
    match expected {
        ExpectedDefinition::Any => Ok(()),
        ExpectedDefinition::Named(_) => {
            match read_workflow_run_definition(ctx.pool(), ctx.log(), run.uuid())
                .await
                .map_err(|error| read_failure(call, error))?
            {
                WorkflowReadOutcome::Found(found) => expected.check(NameKind::Workflow, &found),
                WorkflowReadOutcome::Absent(reason) => {
                    Err(workflow_absent_failure(reason, &run.uuid().to_string()))
                }
            }
        }
    }
}

/// Checks, before a command on a task run writes, that the run is a run of
/// the definition that the ref of the call names. Reads nothing when the ref
/// names no definition.
///
/// Errors: the absence of the run, `RunOfAnotherDefinition`, or the failure of
/// the read. The read writes nothing, so a lost reply is a transient refusal.
pub(crate) async fn check_task_run_target(
    on: &Connected,
    call: CallName,
    run: TaskRunId,
    expected: &ExpectedDefinition,
) -> Result<(), Failure> {
    match expected {
        ExpectedDefinition::Any => Ok(()),
        ExpectedDefinition::Named(_) => {
            let ctx = ReadContext::open(on, call)?;
            check_task_definition(&ctx, call, run, expected).await
        }
    }
}

/// Checks, before a command on a workflow run writes, that the run is a run
/// of the definition that the ref of the call names. Reads nothing when the
/// ref names no definition.
///
/// Errors: as [`check_task_run_target`].
pub(crate) async fn check_workflow_run_target(
    on: &Connected,
    call: CallName,
    run: WorkflowRunId,
    expected: &ExpectedDefinition,
) -> Result<(), Failure> {
    match expected {
        ExpectedDefinition::Any => Ok(()),
        ExpectedDefinition::Named(_) => {
            let ctx = ReadContext::open(on, call)?;
            check_workflow_definition(&ctx, call, run, expected).await
        }
    }
}
