//! The one path of the commands on a workflow run: find the run, run the
//! command with the issuer of the call, and read its answer.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use super::convert::{absence_failure, locate_failure, OnRun};
use super::WorkflowCommandFacts;
use crate::client_calls::refusal_of::database::defect;
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::commands::support::{issuer_of, no_op_time, open_pools};
use crate::operations::commands::types::{CommandApplied, CommandEffect};
use crate::operations::reads::{check_workflow_run_target, ExpectedWorkflow};
use crate::operations::{CallMode, CallSite};
use perennial_core_model::refusal::{ContractDefect, CoreComponent, DefectCause, Failure, RunId};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::workflow_reads::{
    locate_workflow_run, WorkflowReadOutcome, WorkflowRunLocation,
};
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, WorkflowRunCommand, WorkflowRunCommandAction,
};

/// One command on one workflow run: what to run and how it was called.
pub(super) struct LifecycleRequest<'a> {
    pub on: &'a Connected,
    pub mode: CallMode,
    pub site: &'a CallSite,
    pub facts: &'a WorkflowCommandFacts,
    pub action: WorkflowRunCommandAction,
}

/// The location of the run of a command, which is a run of the definition that the
/// ref of the call names. One look for the run finds both; the command reads the row
/// again under its locks.
///
/// Errors: the absence of the run, `RunOfAnotherDefinition`, or the failure of the
/// read. The read writes nothing.
pub(super) async fn target_of_command(
    on: &Connected,
    site: &CallSite,
    facts: &WorkflowCommandFacts,
) -> Result<WorkflowRunLocation, Failure> {
    let expected = ExpectedWorkflow {
        definition: &facts.expected,
        form: facts.form,
    };
    let checked = check_workflow_run_target(on, site.call, facts.run, expected).await?;
    if let Some(location) = checked {
        return Ok(location);
    }
    let pools = open_pools(on, site)?;
    match locate_workflow_run(pools.main(), on.statement_log(), facts.run.uuid()).await {
        Ok(WorkflowReadOutcome::Found(location)) => Ok(location),
        Ok(WorkflowReadOutcome::Absent(reason)) => Err(absence_failure(reason)),
        Err(error) => Err(locate_failure(error, site)),
    }
}

/// Runs the command of `request` and gives its answer.
///
/// The run is found first (a run that is absent is a refusal); the command
/// then runs in one transaction that commits or writes nothing. A lost commit
/// reply answers through the call site of the operation.
///
/// Errors: the refusal or the defect of the failure, at `request.site`.
pub(super) async fn run_lifecycle(request: LifecycleRequest<'_>) -> Result<CommandAnswer, Failure> {
    let LifecycleRequest {
        on,
        mode,
        site,
        facts,
        action,
    } = request;
    let target = target_of_command(on, site, facts).await?;
    let pools = open_pools(on, site)?;
    let log = on.statement_log();
    let command = WorkflowRunCommand {
        target,
        command_id: facts.command_id.uuid(),
        operator_reason: facts.reason.as_str().to_owned(),
        issuer: issuer_of(mode.origin),
        action,
    };
    run_workflow_run_command(pools.main(), log, Some(&pools), &command)
        .await
        .map_err(|error| {
            OnRun {
                error,
                run: RunId::Workflow(facts.run),
            }
            .failure(site)
        })
}

/// The answer of a command that is not a version move.
///
/// Errors: the read of the database time for an answer that stored none; the
/// defect of the answer of a version move.
pub(super) async fn applied_of(
    on: &Connected,
    site: &CallSite,
    answer: CommandAnswer,
) -> Result<CommandApplied, Failure> {
    match answer {
        CommandAnswer::Applied { applied_at } => Ok(applied(applied_at, CommandEffect::Applied)),
        CommandAnswer::AlreadyApplied { applied_at } => {
            Ok(applied(applied_at, CommandEffect::AlreadyApplied))
        }
        CommandAnswer::AlreadyInTargetState { .. } => {
            let at = time_of_no_op(on, site).await?;
            Ok(applied(at, CommandEffect::AlreadyInTargetState))
        }
        CommandAnswer::VersionMoveRecorded { .. } => Err(defect(
            DefectCause::ContractBroken {
                what: ContractDefect::CommandAnswerOfAnotherCommand,
            },
            CoreComponent::Conversion,
        )),
    }
}

fn applied(applied_at: DateTime<Utc>, effect: CommandEffect) -> CommandApplied {
    CommandApplied::of_effect(effect, applied_at)
}

/// The database time of a command that wrote nothing.
///
/// Errors: the failure of the read, at `site`.
async fn time_of_no_op(on: &Connected, site: &CallSite) -> Result<DateTime<Utc>, Failure> {
    let pools = open_pools(on, site)?;
    no_op_time(on, &pools, site).await
}
