//! The public origin of a task run or a workflow run: who made it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use crate::broker::workflow_reads::WorkflowRunRecord;
use crate::history::reads::detail::TaskRunRecord;
use perennial_core_model::catalog::WorkflowOrigin;
use perennial_core_model::core::task::info::TaskRunOrigin;
use perennial_core_model::refusal::{RunId, TaskRunId, WorkflowRunId};

/// What made a task run or a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicRunOrigin {
    /// A caller outside every run sent or started it.
    SentByCaller,
    /// A schedule fired it.
    ScheduledFire {
        schedule: String,
        fire_time: DateTime<Utc>,
    },
    /// A run's code sent or started it (a workflow step, a child start, a
    /// durable send/start, or a task attempt's send/start).
    SentByRun { run: RunId, step: Option<u32> },
    /// A rerun of `source`.
    RerunOf { source: RunId },
    /// An end hook of `run`; `step` is `None` for the end of the run.
    EndHookOf {
        run: WorkflowRunId,
        step: Option<u32>,
    },
}

fn step_number(step: Option<i32>) -> Result<u32, &'static str> {
    let raw = step.ok_or("origin step_seq is absent")?;
    u32::try_from(raw)
        .ok()
        .filter(|value| *value >= 1)
        .ok_or("origin step_seq is below 1")
}

fn optional_step_number(step: Option<i32>) -> Result<Option<u32>, &'static str> {
    match step {
        None => Ok(None),
        Some(raw) => u32::try_from(raw)
            .ok()
            .filter(|value| *value >= 1)
            .map(Some)
            .ok_or("origin step_seq is below 1"),
    }
}

impl PublicRunOrigin {
    /// Builds the typed origin of a task run from its stored creation facts.
    pub fn from_task(run: &TaskRunRecord) -> Result<Self, &'static str> {
        match run.origin {
            TaskRunOrigin::Send => Ok(Self::SentByCaller),
            TaskRunOrigin::ScheduleFire => Ok(Self::ScheduledFire {
                schedule: run
                    .schedule_name
                    .clone()
                    .ok_or("scheduled task run has no schedule name")?,
                fire_time: run.fire_time.ok_or("scheduled task run has no fire time")?,
            }),
            TaskRunOrigin::Rerun => Ok(Self::RerunOf {
                source: RunId::Task(TaskRunId::new(
                    run.rerun_of_task_run_id
                        .ok_or("rerun task run has no rerun_of_task_run_id")?,
                )),
            }),
            TaskRunOrigin::WorkflowStep => Ok(Self::SentByRun {
                run: RunId::Workflow(WorkflowRunId::new(
                    run.workflow_run_id
                        .ok_or("workflow step task run has no workflow_run_id")?,
                )),
                step: Some(step_number(run.step_seq)?),
            }),
            TaskRunOrigin::StepHook => Ok(Self::EndHookOf {
                run: WorkflowRunId::new(
                    run.workflow_run_id
                        .ok_or("step hook task run has no workflow_run_id")?,
                ),
                step: Some(step_number(run.step_seq)?),
            }),
            TaskRunOrigin::RunHook => Ok(Self::EndHookOf {
                run: WorkflowRunId::new(
                    run.workflow_run_id
                        .ok_or("run hook task run has no workflow_run_id")?,
                ),
                step: None,
            }),
            TaskRunOrigin::SentByDurableFunction => Ok(Self::SentByRun {
                run: RunId::Workflow(WorkflowRunId::new(
                    run.sent_by_workflow_run_id
                        .ok_or("durable send task run has no sent_by_workflow_run_id")?,
                )),
                step: Some(step_number(run.sent_by_step_seq)?),
            }),
            TaskRunOrigin::SentByTaskRun => Ok(Self::SentByRun {
                run: RunId::Task(TaskRunId::new(
                    run.sent_by_workflow_run_id
                        .ok_or("task attempt send has no sender task_run_id")?,
                )),
                step: None,
            }),
        }
    }

    /// Builds the typed origin of a workflow run from its stored creation facts.
    pub fn from_workflow(run: &WorkflowRunRecord) -> Result<Self, &'static str> {
        match run.origin {
            WorkflowOrigin::CallerStart => Ok(Self::SentByCaller),
            WorkflowOrigin::ScheduleFire => Ok(Self::ScheduledFire {
                schedule: run
                    .schedule_name
                    .clone()
                    .ok_or("scheduled workflow run has no schedule name")?,
                fire_time: run
                    .fire_time
                    .ok_or("scheduled workflow run has no fire time")?,
            }),
            WorkflowOrigin::ChildStart => Ok(Self::SentByRun {
                run: RunId::Workflow(WorkflowRunId::new(
                    run.parent_workflow_run_id
                        .ok_or("child workflow run has no parent_workflow_run_id")?,
                )),
                step: Some(step_number(run.parent_step_seq)?),
            }),
            WorkflowOrigin::Rerun => Ok(Self::RerunOf {
                source: RunId::Workflow(WorkflowRunId::new(
                    run.rerun_of_workflow_run_id
                        .ok_or("rerun workflow run has no rerun_of_workflow_run_id")?,
                )),
            }),
            WorkflowOrigin::DurableStart => Ok(Self::SentByRun {
                run: RunId::Workflow(WorkflowRunId::new(
                    run.started_by_workflow_run_id
                        .ok_or("durable start workflow run has no started_by_workflow_run_id")?,
                )),
                step: Some(step_number(run.started_by_step_seq)?),
            }),
            WorkflowOrigin::StartedByTaskRun => Ok(Self::SentByRun {
                run: RunId::Task(TaskRunId::new(
                    run.started_by_workflow_run_id
                        .ok_or("task attempt workflow start has no sender task_run_id")?,
                )),
                step: None,
            }),
            WorkflowOrigin::EndHook => Ok(Self::EndHookOf {
                run: WorkflowRunId::new(
                    run.hook_of_workflow_run_id
                        .ok_or("end hook workflow run has no hook_of_workflow_run_id")?,
                ),
                step: optional_step_number(run.hook_of_step_seq)?,
            }),
        }
    }
}
