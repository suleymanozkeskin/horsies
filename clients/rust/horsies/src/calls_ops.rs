//! The operator calls: run lists, workers, registered workflows and the database time.

use horsies_core::operations::commands::types::VersionNumber;
use horsies_core::operations::ops::{
    DrainWorker, ListRuns, NotCompletedEnd, OpenTaskState, ReadDatabaseTime,
    ReadRegisteredWorkflow, RunFilter as CoreRunFilter, RunListCursor, RunPageScan, RunsBefore,
    TaskRunScope, TaskTarget, WorkflowRunScope, WorkflowTarget,
};
use horsies_core::operations::wire::families::feed_ops::{
    DrainWorkerRequest, ListRunsRequest, ReasonWire, RegisteredWorkflowRequest, VersionWire,
};

use crate::app::*;
use crate::link::Link;
use crate::refusal_map::{
    any_refusal_of_struct, refusal_of, refusal_of_repairable, AnyRefusal, FromAnyRefusal,
};
use crate::registry::ListKind;
use crate::results::*;
use crate::runs::*;
use crate::wire;

fn invalid<R: FromAnyRefusal>(invalid: InvalidCall) -> R {
    any_refusal_of_struct(AnyRefusal::InvalidCall(invalid))
}

/// A filter whose builders do not fit its list is a defect of the caller's program: it panics with the builder named.
fn misused(builder: &str, list: &ListKind) -> ! {
    crate::link::defect(
        "list_runs".to_owned(),
        format!("the builder {builder} does not apply to the list {list:?}"),
    )
}

fn not_completed_end(end: RunEndKind, list: &ListKind) -> NotCompletedEnd {
    match end {
        RunEndKind::Failed => NotCompletedEnd::Failed,
        RunEndKind::Cancelled => NotCompletedEnd::Cancelled,
        RunEndKind::DeadlinePassed => NotCompletedEnd::DeadlinePassed,
        RunEndKind::Completed => misused("end(Completed)", list),
    }
}

fn open_state(state: TaskRunStateCode, list: &ListKind) -> OpenTaskState {
    match state {
        TaskRunStateCode::Waiting => OpenTaskState::Waiting,
        TaskRunStateCode::WaitsForWorkflowRun => OpenTaskState::WaitsForWorkflowRun,
        TaskRunStateCode::Claimed => OpenTaskState::Claimed,
        TaskRunStateCode::Running => OpenTaskState::Running,
        TaskRunStateCode::Cancelling => OpenTaskState::Cancelling,
        TaskRunStateCode::Ended => misused("task_state(Ended)", list),
    }
}

fn task_target(filter: &RunFilter) -> TaskTarget {
    match (&filter.name, &filter.definition) {
        (None, None) => TaskTarget::EveryTask,
        (Some(name), None) => TaskTarget::Task { name: name.clone() },
        (None, Some((name, None))) => TaskTarget::Task {
            name: (*name).to_owned(),
        },
        (None, Some((_, Some(_)))) => misused("definition (a workflow)", &filter.list),
        (Some(_), Some(_)) => misused("name together with definition", &filter.list),
    }
}

fn workflow_target(filter: &RunFilter) -> WorkflowTarget {
    match (&filter.name, &filter.definition) {
        (None, None) => WorkflowTarget::EveryWorkflow,
        (Some(name), None) => WorkflowTarget::AllVersions { name: name.clone() },
        (None, Some((name, Some(version)))) => match i16::try_from(*version) {
            Ok(version) => WorkflowTarget::OneVersion {
                name: (*name).to_owned(),
                version,
            },
            Err(_) => misused("definition (a version above 15 bits)", &filter.list),
        },
        (None, Some((_, None))) => misused("definition (a task)", &filter.list),
        (Some(_), Some(_)) => misused("name together with definition", &filter.list),
    }
}

fn forbid(filter: &RunFilter, task_state: bool, workflow_state: bool, end: bool, reasons: bool) {
    let list = &filter.list;
    if filter.task_state.is_some() && !task_state {
        misused("task_state", list);
    }
    if filter.workflow_state.is_some() && !workflow_state {
        misused("workflow_state", list);
    }
    if filter.end.is_some() && !end {
        misused("end", list);
    }
    if !filter.reasons.is_empty() && !reasons {
        misused("reasons", list);
    }
}

/// The filter of the core for `filter`.
fn core_filter_of(filter: &RunFilter) -> CoreRunFilter {
    let before = filter
        .before
        .map_or(RunsBefore::NoBound, RunsBefore::Before);
    let list = &filter.list;
    match list {
        ListKind::TaskRuns => {
            forbid(filter, true, false, true, false);
            let scope = match (filter.task_state, filter.end) {
                (None, None) => TaskRunScope::OpenAndNotCompleted,
                (Some(state), None) => TaskRunScope::OpenInState(open_state(state, list)),
                (None, Some(end)) => TaskRunScope::NotCompleted(Some(not_completed_end(end, list))),
                (Some(_), Some(_)) => misused("task_state together with end", list),
            };
            CoreRunFilter::TaskRuns {
                target: task_target(filter),
                scope,
                before,
            }
        }
        ListKind::NotCompletedTaskRuns => {
            forbid(filter, false, false, true, false);
            CoreRunFilter::TaskRuns {
                target: task_target(filter),
                scope: TaskRunScope::NotCompleted(
                    filter.end.map(|end| not_completed_end(end, list)),
                ),
                before,
            }
        }
        ListKind::LiveTaskRuns => {
            forbid(filter, false, false, false, false);
            CoreRunFilter::LiveTaskRuns {
                target: task_target(filter),
                before,
            }
        }
        ListKind::WorkflowRuns => {
            forbid(filter, false, true, true, false);
            let scope = match (filter.workflow_state, filter.end) {
                (None, None) => WorkflowRunScope::EveryRun,
                (Some(state), None) => {
                    WorkflowRunScope::InState(crate::mirror::workflow_run_state_code_to_core(state))
                }
                (None, Some(end)) => {
                    WorkflowRunScope::EndedAs(crate::mirror::run_end_kind_to_core(end))
                }
                (Some(_), Some(_)) => misused("workflow_state together with end", list),
            };
            CoreRunFilter::WorkflowRuns {
                target: workflow_target(filter),
                scope,
                before,
            }
        }
        ListKind::NotCompletedWorkflowRuns => {
            forbid(filter, false, false, true, false);
            CoreRunFilter::NotCompletedWorkflowRuns {
                target: workflow_target(filter),
                end: filter.end.map(|end| not_completed_end(end, list)),
                before,
            }
        }
        ListKind::Quarantined => {
            forbid(filter, false, false, false, true);
            CoreRunFilter::Quarantined {
                target: workflow_target(filter),
                reasons: filter
                    .reasons
                    .iter()
                    .copied()
                    .map(crate::mirror::quarantine_reason_to_core)
                    .collect(),
                before,
            }
        }
        ListKind::ChildrenOf(run) => CoreRunFilter::ChildrenOf {
            parent: run.to_core().uuid(),
        },
        ListKind::StepsOf(run) => CoreRunFilter::StepsOf {
            run: run.to_core().uuid(),
        },
        ListKind::RerunsOf(run) => CoreRunFilter::RerunsOf {
            source: match run {
                RunId::Task(id) => {
                    horsies_core::operations::ops::RunSubject::TaskRun(id.to_core().uuid())
                }
                RunId::Workflow(id) => {
                    horsies_core::operations::ops::RunSubject::WorkflowRun(id.to_core().uuid())
                }
            },
        },
    }
}

pub(crate) async fn list_runs(
    link: &Link,
    filter: RunFilter,
    page: PageRequest,
) -> Result<RunPage, InfrastructureRefusal> {
    let after = match &page.after {
        None => None,
        Some(cursor) => match RunListCursor::parse(cursor.as_text()) {
            Ok(cursor) => Some(cursor),
            Err(error) => {
                return Err(invalid(wire::invalid_call(
                    CallName::ListRuns,
                    crate::results::InvalidCallCode::CursorOfAnotherList,
                    "after",
                    error.to_string(),
                )))
            }
        },
    };
    let page_size = match wire::int_of(CallName::ListRuns, "page.size", i64::from(page.size)) {
        Ok(size) => size,
        Err(refused) => return Err(invalid(refused)),
    };
    let request = ListRunsRequest {
        filter: core_filter_of(&filter),
        page_size,
        after,
    };
    match link.run::<ListRuns>(request).await {
        Ok(answer) => Ok(RunPage {
            items: answer
                .items
                .iter()
                .map(crate::convert::run_summary_of)
                .collect(),
            next_page: answer
                .next_after
                .map(|cursor| PageCursor::of_text(crate::link::text_of(cursor.to_text()))),
            position: FeedPosition::of_core(answer.position),
            scan_limit_reached: matches!(answer.scan, RunPageScan::ScanLimitReached),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn drain_worker(
    link: &Link,
    worker: &WorkerId,
    reason: &str,
) -> Result<CommandApplied, DrainError> {
    let reason = match wire::operator_reason(CallName::DrainWorker, reason) {
        Ok(reason) => reason,
        Err(refused) => return Err(invalid(refused)),
    };
    match link
        .run::<DrainWorker>(DrainWorkerRequest {
            worker: worker.to_core(),
            reason: ReasonWire(reason),
        })
        .await
    {
        Ok(applied) => Ok(crate::convert::command_applied_of(applied)),
        Err(refusal) => Err(refusal_of_repairable(
            refusal,
            &crate::repair::applied(CallName::DrainWorker),
        )),
    }
}

pub(crate) async fn registered_workflow(
    link: &Link,
    name: &str,
    version: Option<u16>,
) -> Result<RegisteredWorkflow, InfrastructureRefusal> {
    let call = CallName::RegisteredWorkflow;
    let name =
        wire::registered_name(call, "name", name).map_err(invalid::<InfrastructureRefusal>)?;
    let version = match version {
        None => None,
        Some(number) => match VersionNumber::new(number) {
            Ok(number) => Some(VersionWire(number)),
            Err(refused) => {
                let (code, field) = refused.invalid_call();
                return Err(invalid(wire::invalid_call(
                    call,
                    crate::mirror::invalid_call_code_of_core(code),
                    &field.text(horsies_core::client::ClientFamily::Rust),
                    refused.to_string(),
                )));
            }
        },
    };
    match link
        .run::<ReadRegisteredWorkflow>(RegisteredWorkflowRequest { name, version })
        .await
    {
        Ok(found) => Ok(RegisteredWorkflow {
            name: found.name,
            versions: found
                .versions
                .into_iter()
                .map(|version| RegisteredVersion {
                    version: match u16::try_from(version.version) {
                        Ok(number) => number,
                        Err(_) => crate::link::defect(
                            "registered_workflow".to_owned(),
                            format!("a stored version {} is below zero", version.version),
                        ),
                    },
                    queue: version.queue,
                    execution: crate::convert::execution_kind_of_mode(version.execution),
                    registered_at: version.registered_at,
                })
                .collect(),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn database_time(
    link: &Link,
) -> Result<chrono::DateTime<chrono::Utc>, ServiceRefusal> {
    match link.run::<ReadDatabaseTime>(ReadDatabaseTime).await {
        Ok(time) => Ok(time),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}
