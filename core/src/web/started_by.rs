//! Who started a run: the closed answer that the two run details show.
//!
//! The run rows keep the starter in one column whose meaning depends on the
//! origin (a durable function run or a task run). A view names the kind of the
//! starter beside its id, so no field names a run of another kind.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde::Serialize;
use uuid::Uuid;

use super::common::ApiError;
use super::time_text::{task_run, workflow_run};
use perennial_core_model::catalog::WorkflowOrigin;
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_store::broker::workflow_reads::WorkflowRunRecord;
use perennial_core_store::history::reads::TaskRunRecord;

/// What started a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum StartedByView {
    /// A call of the app, outside any run.
    App,
    /// A fire of the schedule `name`.
    Schedule { name: String },
    /// The attempt of a task run.
    TaskRun {
        #[serde(serialize_with = "task_run")]
        run_id: Uuid,
    },
    /// A workflow run: its step, its child start, its end hook or a call of
    /// its code. `step_seq` is absent for the end hook of the run itself.
    WorkflowRun {
        #[serde(serialize_with = "workflow_run")]
        run_id: Uuid,
        step_seq: Option<i32>,
    },
    /// The record names no starter: a rerun that no durable function made.
    None,
}

/// A stored run whose origin needs a fact that its row does not hold.
fn missing(run_id: Uuid, origin: &str, fact: &'static str) -> ApiError {
    let reason = format!("run {run_id} has the origin {origin} and no {fact}");
    ApiError::stored_row("starter of a run", &reason)
}

/// What started the task run `run`. Pure.
///
/// Errors: `STORED_ROW_REFUSED` when the row lacks a fact that its origin
/// needs. The checks of the table refuse such a row.
pub(crate) fn task_run_starter(run: &TaskRunRecord) -> Result<StartedByView, ApiError> {
    let absent = |fact| missing(run.task_run_id, &format!("{:?}", run.origin), fact);
    let owner = || {
        run.workflow_run_id
            .ok_or_else(|| absent("owning workflow run"))
    };
    let sender = || run.sent_by_workflow_run_id.ok_or_else(|| absent("sender"));
    Ok(match run.origin {
        TaskRunOrigin::Send => StartedByView::App,
        TaskRunOrigin::ScheduleFire => StartedByView::Schedule {
            name: run
                .schedule_name
                .clone()
                .ok_or_else(|| absent("schedule name"))?,
        },
        TaskRunOrigin::WorkflowStep | TaskRunOrigin::StepHook | TaskRunOrigin::RunHook => {
            StartedByView::WorkflowRun {
                run_id: owner()?,
                step_seq: run.step_seq,
            }
        }
        TaskRunOrigin::SentByDurableFunction => StartedByView::WorkflowRun {
            run_id: sender()?,
            step_seq: run.sent_by_step_seq,
        },
        TaskRunOrigin::SentByTaskRun => StartedByView::TaskRun { run_id: sender()? },
        TaskRunOrigin::Rerun => rerun_starter(run.sent_by_workflow_run_id, run.sent_by_step_seq),
    })
}

/// What started the workflow run `run`. Pure.
///
/// Errors: as [`task_run_starter`].
pub(crate) fn workflow_run_starter(run: &WorkflowRunRecord) -> Result<StartedByView, ApiError> {
    let absent = |fact| missing(run.workflow_run_id, run.origin.as_str(), fact);
    let starter = || {
        run.started_by_workflow_run_id
            .ok_or_else(|| absent("starter"))
    };
    Ok(match run.origin {
        WorkflowOrigin::CallerStart => StartedByView::App,
        WorkflowOrigin::ScheduleFire => StartedByView::Schedule {
            name: run
                .schedule_name
                .clone()
                .ok_or_else(|| absent("schedule name"))?,
        },
        WorkflowOrigin::ChildStart => StartedByView::WorkflowRun {
            run_id: run
                .parent_workflow_run_id
                .ok_or_else(|| absent("parent run"))?,
            step_seq: run.parent_step_seq,
        },
        WorkflowOrigin::DurableStart => StartedByView::WorkflowRun {
            run_id: starter()?,
            step_seq: run.started_by_step_seq,
        },
        WorkflowOrigin::EndHook => StartedByView::WorkflowRun {
            run_id: run
                .hook_of_workflow_run_id
                .ok_or_else(|| absent("subject of the end hook"))?,
            step_seq: run.hook_of_step_seq,
        },
        WorkflowOrigin::StartedByTaskRun => StartedByView::TaskRun { run_id: starter()? },
        WorkflowOrigin::Rerun => {
            rerun_starter(run.started_by_workflow_run_id, run.started_by_step_seq)
        }
    })
}

/// The starter of a rerun: the durable function whose step made it, or no
/// record of one.
fn rerun_starter(run_id: Option<Uuid>, step_seq: Option<i32>) -> StartedByView {
    match run_id {
        Some(run_id) => StartedByView::WorkflowRun { run_id, step_seq },
        None => StartedByView::None,
    }
}
