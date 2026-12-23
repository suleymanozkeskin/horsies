//! The run that a read or a wait targets, and the definition that a typed ref
//! expects of it.
//!
//! A typed ref of a client names the definition of its run (a task name, or a
//! workflow name). A ref made from an id alone names none, but a ref of a
//! workflow run always names the form of its workflow. The check of the two
//! facts is one step, here, and its refusal is `RunOfAnotherDefinition`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::history_reads::{read_task_run_definition, read_task_run_detail};
use crate::broker::registries::WorkflowForm;
use crate::broker::workflow_reads::{
    locate_workflow_run, read_workflow_run, read_workflow_run_definition, WorkflowReadOutcome,
    WorkflowRunDefinition, WorkflowRunDetail, WorkflowRunLocation,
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
    pub(crate) fn check(&self, kind: NameKind, found: &str) -> Result<(), Failure> {
        match self {
            Self::Any => Ok(()),
            Self::Named(expected) if expected.as_str() == found => Ok(()),
            Self::Named(_) => Err(run_of_another_definition(
                kind,
                found,
                "the run is a run of another definition than the ref names",
            )),
        }
    }
}

/// The failure of a call on a run of the definition `found`, which the ref of
/// the call does not name: the refusal `RunOfAnotherDefinition` (with the name
/// found), or the defect `StoredValueCorrupt` for a stored name that is no
/// registered name.
fn run_of_another_definition(kind: NameKind, found: &str, detail: &str) -> Failure {
    match RegisteredName::new(found.to_owned()) {
        Ok(name) => Failure::refused(
            RefusalKind::RunOfAnotherDefinition {
                found: NamedTarget { kind, name },
            },
            detail,
        ),
        Err(_) => defect(
            DefectCause::StoredValueCorrupt {
                what: StoredWhat::RowShape,
            },
            CoreComponent::Conversion,
        ),
    }
}

/// The form that the ref of a call names for its workflow run. A client has
/// one ref type for each form, so a ref made from an id alone names it too.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum ExpectedForm {
    /// The call takes a run of either form.
    Any,
    Graph,
    DurableFunction,
}

impl ExpectedForm {
    /// The form that a ref of the form `named` expects. `None`: the call names
    /// no form. Pure.
    pub(crate) const fn of(named: Option<WorkflowForm>) -> Self {
        match named {
            None => Self::Any,
            Some(WorkflowForm::Graph) => Self::Graph,
            Some(WorkflowForm::DurableFunction) => Self::DurableFunction,
        }
    }

    /// Whether the call takes a run of the form `found`. Pure.
    pub(crate) const fn takes(self, found: WorkflowForm) -> bool {
        match (self, found) {
            (Self::Any, WorkflowForm::Graph | WorkflowForm::DurableFunction)
            | (Self::Graph, WorkflowForm::Graph)
            | (Self::DurableFunction, WorkflowForm::DurableFunction) => true,
            (Self::Graph, WorkflowForm::DurableFunction)
            | (Self::DurableFunction, WorkflowForm::Graph) => false,
        }
    }
}

/// What the ref of a call names for its workflow run. The run must fit both.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ExpectedWorkflow<'a> {
    pub definition: &'a ExpectedDefinition,
    pub form: ExpectedForm,
}

impl ExpectedWorkflow<'_> {
    /// Checks that a run of the workflow `found_name`, of the form
    /// `found_form`, is the run that the ref names. Pure.
    ///
    /// Errors: as [`ExpectedDefinition::check`].
    pub(crate) fn check(self, found_name: &str, found_form: WorkflowForm) -> Result<(), Failure> {
        self.definition.check(NameKind::Workflow, found_name)?;
        match self.form.takes(found_form) {
            true => Ok(()),
            false => Err(run_of_another_definition(
                NameKind::Workflow,
                found_name,
                "the run is a run of the other workflow form than the ref names",
            )),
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
    expected: ExpectedWorkflow<'_>,
) -> Result<WorkflowRunDetail, Failure> {
    let read = read_workflow_run(ctx.pool(), ctx.log(), run.uuid(), None, codec_of(on))
        .await
        .map_err(|error| read_failure(call, error))?;
    match read {
        WorkflowReadOutcome::Found(detail) => {
            expected.check(&detail.run.workflow_name, detail.run.form)?;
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

/// Reads the definition that a workflow run is a run of, and no value of the
/// run.
///
/// Errors: the absence of the run, or the failure of the read.
pub(super) async fn workflow_definition(
    ctx: &ReadContext,
    call: CallName,
    run: WorkflowRunId,
) -> Result<WorkflowRunDefinition, Failure> {
    match read_workflow_run_definition(ctx.pool(), ctx.log(), run.uuid(), None)
        .await
        .map_err(|error| read_failure(call, error))?
    {
        WorkflowReadOutcome::Found(found) => Ok(found),
        WorkflowReadOutcome::Absent(reason) => {
            Err(workflow_absent_failure(reason, &run.uuid().to_string()))
        }
    }
}

/// Checks the definition of a workflow run before a read that gives no name.
/// Reads nothing when the call names neither a definition nor a form;
/// otherwise reads the name and the form of the workflow of the run, and no
/// value of the run. Gives the location of the run when it read one, so the
/// call does not look for the run again.
///
/// Errors: as [`check_task_definition`].
pub(super) async fn check_workflow_definition(
    ctx: &ReadContext,
    call: CallName,
    run: WorkflowRunId,
    expected: ExpectedWorkflow<'_>,
) -> Result<Option<WorkflowRunLocation>, Failure> {
    if let (ExpectedDefinition::Any, ExpectedForm::Any) = (expected.definition, expected.form) {
        return Ok(None);
    }
    let found = workflow_definition(ctx, call, run).await?;
    expected.check(&found.workflow_name, found.form)?;
    Ok(Some(WorkflowRunLocation {
        workflow_run_id: run.uuid(),
        retention_class_id: found.retention_class_id,
    }))
}

/// The location of a workflow run of the definition `expected`, for a read that
/// needs both: one look for the run.
///
/// Errors: as [`check_workflow_definition`], and the absence of the run.
pub(super) async fn locate_workflow_of_definition(
    ctx: &ReadContext,
    call: CallName,
    run: WorkflowRunId,
    expected: ExpectedWorkflow<'_>,
) -> Result<WorkflowRunLocation, Failure> {
    if let Some(location) = check_workflow_definition(ctx, call, run, expected).await? {
        return Ok(location);
    }
    match locate_workflow_run(ctx.pool(), ctx.log(), run.uuid())
        .await
        .map_err(|error| read_failure(call, error))?
    {
        WorkflowReadOutcome::Found(location) => Ok(location),
        WorkflowReadOutcome::Absent(reason) => {
            Err(workflow_absent_failure(reason, &run.uuid().to_string()))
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
/// ref names no definition: a command names no form. Gives the location of the
/// run when it read one.
///
/// Errors: as [`check_task_run_target`].
pub(crate) async fn check_workflow_run_target(
    on: &Connected,
    call: CallName,
    run: WorkflowRunId,
    expected: &ExpectedDefinition,
) -> Result<Option<WorkflowRunLocation>, Failure> {
    match expected {
        ExpectedDefinition::Any => Ok(None),
        ExpectedDefinition::Named(_) => {
            let ctx = ReadContext::open(on, call)?;
            let expected = ExpectedWorkflow {
                definition: expected,
                form: ExpectedForm::Any,
            };
            check_workflow_definition(&ctx, call, run, expected).await
        }
    }
}
