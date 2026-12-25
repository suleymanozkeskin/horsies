//! The other-run members of a new wait: each one becomes the fact of a located
//! run that the wait reads, or its refusal.
//!
//! The order of the checks, the first that fails is the answer:
//! 1. the run has a row;
//! 2. the run is a run of the definition and the form that the ref names, else
//!    `RUN_OF_ANOTHER_DEFINITION`;
//! 3. its definition is in the version's `other_targets`, else the run of the wait is
//!    quarantined;
//! 4. the definition registers the published value, else
//!    `PUBLISHED_VALUE_NOT_DECLARED`;
//! 5. the token belongs to the run and the fact, else `TOKEN_OF_ANOTHER_RUN`.
//!
//! The place and the definition of a run come from the bulk read of a wait on many
//! other runs ([`OtherRuns`]), else from reads of its own.
//!
//! These functions do not commit; the caller owns the transaction. A caller that
//! reads the facts of the members holds the locks of the watched workflow runs.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::core_rows::StatementLog;
use crate::db::{Transaction, WorkDeadline};
use crate::workflow_engine::change_waiters::{
    read_change_fact_in_tx, ChangeMemberRefusal, MemberFactRead, SeenToken, TaskRunFact,
    WatchedFact, WorkflowRunFact,
};
use crate::workflow_engine::durable::expected_run::{
    DefinitionFit, ExpectedWorkflowRun, RefDefinition,
};
use crate::workflow_engine::durable::observed_definitions::{
    require_observed_in, watched_task_in, watched_workflow_in, ObservedDefinition, WatchedTask,
    WatchedWorkflow,
};
use crate::workflow_engine::durable::recorded_calls::{
    locate_task_target_in, locate_workflow_target_in, LocatedTaskTarget, LocatedWorkflowTarget,
    TaskRunTarget, WorkflowRunTarget,
};
use crate::workflow_engine::durable::registry_cache::{DurableRegistryCache, ValueNameOwner};
use crate::workflow_engine::durable::waits::store::{
    change_refusal_of_task_absence, change_refusal_of_workflow_absence,
};
use crate::workflow_engine::durable::waits::target_runs::{
    ObservedCheck, OtherRuns, RunLook, WatchedTaskRun, WatchedWorkflowRun,
};
use crate::workflow_engine::durable::waits::{
    AfterOfMember, PublishedValueOfMember, StoredMember, TaskFactOfMember, WatchedFactRequest,
    WorkflowFactOfMember,
};
use crate::workflow_engine::durable::DurableBodyError;

/// The version that waits and the step of its wait.
#[derive(Clone, Copy)]
pub(super) struct WaitingStep<'a> {
    pub registry: &'a DurableRegistryCache,
    pub log: StatementLog,
    pub workflow_version_id: i32,
    pub step_seq: i32,
    pub other_runs: &'a OtherRuns,
}

/// What a check of a member gives: the next check goes on with `Go`.
enum Checked<T> {
    Go(T),
    Refused(ChangeMemberRefusal),
}

/// The stored form of the member that asks for `watched` after `after`.
///
/// Errors: the quarantine of a run whose definition is not in the version's
/// `other_targets`; a failed statement.
pub(super) async fn resolve_observe_member(
    tx: &mut Transaction<'_>,
    of: WaitingStep<'_>,
    watched: &WatchedFactRequest,
    after: AfterOfMember,
    deadline: WorkDeadline,
) -> Result<StoredMember, DurableBodyError> {
    let checked = match watched {
        WatchedFactRequest::WorkflowRun {
            run,
            expected,
            fact,
        } => match find_workflow_run(tx, of, *run, deadline).await? {
            Checked::Go(found) => {
                watched_workflow_run(tx, of, found, (expected, fact), deadline).await?
            }
            Checked::Refused(reason) => Checked::Refused(reason),
        },
        WatchedFactRequest::TaskRun {
            run,
            expected,
            fact,
        } => match find_task_run(tx, of, *run, deadline).await? {
            Checked::Go(found) => {
                watched_task_run(tx, of, found, (expected, fact), deadline).await?
            }
            Checked::Refused(reason) => Checked::Refused(reason),
        },
    };
    let reason = match checked {
        Checked::Go(located) => match after.seen_of(located) {
            Ok(after) => {
                return Ok(StoredMember::Observe {
                    watched: located,
                    after,
                })
            }
            Err(cause) => ChangeMemberRefusal::TokenOfAnotherRun { cause },
        },
        Checked::Refused(reason) => reason,
    };
    Ok(StoredMember::AbsentChange {
        target_id: watched.target_id(),
        fact_code: watched.fact_kind(),
        value_name_id: 0,
        reason,
    })
}

/// The workflow run `target` with its definition, or the refusal of a run that
/// has no row.
async fn find_workflow_run(
    tx: &mut Transaction<'_>,
    of: WaitingStep<'_>,
    target: WorkflowRunTarget,
    deadline: WorkDeadline,
) -> Result<Checked<WatchedWorkflowRun>, DurableBodyError> {
    match of.other_runs.workflow_run(target.workflow_run_id()) {
        Some(RunLook::Found(found)) => return Ok(Checked::Go(found)),
        Some(RunLook::Absent(reason)) => {
            let refusal = change_refusal_of_workflow_absence(reason.into());
            return Ok(Checked::Refused(refusal));
        }
        None => {}
    }
    let at = match locate_workflow_target_in(tx, of.log, target, deadline).await? {
        LocatedWorkflowTarget::Located(at) => at,
        LocatedWorkflowTarget::NotFoundAnywhere(reason) => {
            return Ok(Checked::Refused(change_refusal_of_workflow_absence(reason)))
        }
    };
    match watched_workflow_in(tx, of.log, at, deadline).await? {
        WatchedWorkflow::Found { name, form } => Ok(Checked::Go(WatchedWorkflowRun {
            at,
            name,
            form,
            observed: ObservedCheck::Needed,
        })),
        WatchedWorkflow::NoRow => {
            let end = WatchedFact::WorkflowRun {
                run: at,
                fact: WorkflowRunFact::End,
            };
            Ok(Checked::Refused(
                absence_of(tx, of.log, end, deadline).await?,
            ))
        }
    }
}

/// As [`find_workflow_run`], for a task run.
async fn find_task_run(
    tx: &mut Transaction<'_>,
    of: WaitingStep<'_>,
    target: TaskRunTarget,
    deadline: WorkDeadline,
) -> Result<Checked<WatchedTaskRun>, DurableBodyError> {
    match of.other_runs.task_run(target.task_run_id()) {
        Some(RunLook::Found(found)) => return Ok(Checked::Go(found)),
        Some(RunLook::Absent(reason)) => {
            return Ok(Checked::Refused(change_refusal_of_task_absence(reason)))
        }
        None => {}
    }
    let at = match locate_task_target_in(tx, of.log, target, deadline).await? {
        LocatedTaskTarget::Located(at) => at,
        LocatedTaskTarget::NotFoundAnywhere(reason) => {
            return Ok(Checked::Refused(change_refusal_of_task_absence(reason)))
        }
    };
    match watched_task_in(tx, of.log, at, deadline).await? {
        WatchedTask::Found { name } => Ok(Checked::Go(WatchedTaskRun {
            at,
            name,
            observed: ObservedCheck::Needed,
        })),
        WatchedTask::NoRow => {
            let end = WatchedFact::TaskRun {
                run: at,
                fact: TaskRunFact::End,
            };
            Ok(Checked::Refused(
                absence_of(tx, of.log, end, deadline).await?,
            ))
        }
    }
}

async fn watched_workflow_run(
    tx: &mut Transaction<'_>,
    of: WaitingStep<'_>,
    found: WatchedWorkflowRun,
    (expected, fact): (&ExpectedWorkflowRun, &WorkflowFactOfMember),
    deadline: WorkDeadline,
) -> Result<Checked<WatchedFact>, DurableBodyError> {
    let WatchedWorkflowRun {
        at: run,
        name,
        form,
        observed,
    } = found;
    match expected.fit(&name, form)? {
        DefinitionFit::AnotherDefinition { found } => {
            return Ok(Checked::Refused(
                ChangeMemberRefusal::RunOfAnotherDefinition { found },
            ))
        }
        DefinitionFit::Fits => {}
    }
    require_member_observed(
        tx,
        of,
        (observed, ObservedDefinition::Workflow { name: &name }),
        deadline,
    )
    .await?;
    let fact = match fact {
        WorkflowFactOfMember::End => WorkflowRunFact::End,
        WorkflowFactOfMember::State => WorkflowRunFact::State,
        WorkflowFactOfMember::PublishedValue(value) => {
            match value_id_in(tx, of, ValueNameOwner::Workflow(name), value, deadline).await? {
                Checked::Go(value_name_id) => WorkflowRunFact::PublishedValue { value_name_id },
                Checked::Refused(reason) => return Ok(Checked::Refused(reason)),
            }
        }
    };
    Ok(Checked::Go(WatchedFact::WorkflowRun { run, fact }))
}

async fn watched_task_run(
    tx: &mut Transaction<'_>,
    of: WaitingStep<'_>,
    found: WatchedTaskRun,
    (expected, fact): (&RefDefinition, &TaskFactOfMember),
    deadline: WorkDeadline,
) -> Result<Checked<WatchedFact>, DurableBodyError> {
    let WatchedTaskRun {
        at: run,
        name,
        observed,
    } = found;
    match expected.fit_of_task(&name)? {
        DefinitionFit::AnotherDefinition { found } => {
            return Ok(Checked::Refused(
                ChangeMemberRefusal::RunOfAnotherDefinition { found },
            ))
        }
        DefinitionFit::Fits => {}
    }
    let definition = ObservedDefinition::Task { name: &name };
    require_member_observed(tx, of, (observed, definition), deadline).await?;
    let fact = match fact {
        TaskFactOfMember::End => TaskRunFact::End,
        TaskFactOfMember::PublishedValue(value) => {
            match value_id_in(tx, of, ValueNameOwner::Task(name), value, deadline).await? {
                Checked::Go(value_name_id) => TaskRunFact::PublishedValue { value_name_id },
                Checked::Refused(reason) => return Ok(Checked::Refused(reason)),
            }
        }
    };
    Ok(Checked::Go(WatchedFact::TaskRun { run, fact }))
}

/// Checks `definition` against the version's `other_targets`, when the bulk read did
/// not find it there.
async fn require_member_observed(
    tx: &mut Transaction<'_>,
    of: WaitingStep<'_>,
    (observed, definition): (ObservedCheck, ObservedDefinition<'_>),
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    match observed {
        ObservedCheck::Listed => return Ok(()),
        ObservedCheck::Needed => {}
    }
    let version = of.workflow_version_id;
    require_observed_in(tx, of.log, version, of.step_seq, definition, deadline).await
}

/// Why the run of `end` has no row. A run that has one now had none a moment
/// ago: its start committed between the two reads, so the first one stands.
async fn absence_of(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    end: WatchedFact,
    deadline: WorkDeadline,
) -> Result<ChangeMemberRefusal, DurableBodyError> {
    let read = read_change_fact_in_tx(tx, log, end, SeenToken::NotSeenYet, deadline).await?;
    Ok(match read {
        MemberFactRead::Refused(reason) => reason,
        MemberFactRead::Changed(_) | MemberFactRead::Unchanged(_) => {
            ChangeMemberRefusal::RunNotFoundMayStillCommit
        }
    })
}

/// The registered id of `value`, a published value of the definition `owner`.
async fn value_id_in(
    tx: &mut Transaction<'_>,
    of: WaitingStep<'_>,
    owner: ValueNameOwner,
    value: &PublishedValueOfMember,
    deadline: WorkDeadline,
) -> Result<Checked<i32>, DurableBodyError> {
    let name = match value {
        PublishedValueOfMember::Registered { value_name_id } => {
            return Ok(Checked::Go(*value_name_id))
        }
        PublishedValueOfMember::Named(name) => name,
    };
    let found = of
        .registry
        .resolve_value_name_id_in(tx, of.log, &owner, name, deadline)
        .await?;
    Ok(match found {
        Some(value_name_id) => Checked::Go(value_name_id),
        None => Checked::Refused(ChangeMemberRefusal::PublishedValueNotDeclared {
            value_name: name.clone(),
            definition: owner.name().to_owned(),
        }),
    })
}
