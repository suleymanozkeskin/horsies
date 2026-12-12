//! The operator command routes of the web handler: cancel a task run, command
//! a workflow run, pause or resume a queue, pause or resume a schedule. Each
//! route runs one v9 command with the operator issuer and answers by its
//! outcome. A command that the state refuses answers 409 with the cause as
//! its own code (a run that ended is `RUN_ALREADY_ENDED`); a command whose
//! commit reply was lost answers 503 `OUTCOME_UNKNOWN`: repeat it with the
//! same `command_id`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::routing::post;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::ops::drain::{drain_worker, DrainError, DrainOutcome, DrainWorkerRequest};
use crate::broker::queue_pauses::{
    pause_queue, resume_queue, QueuePauseOutcome, QueuePauseRequest, QueueResumeOutcome,
    QueueResumeRequest,
};
use crate::broker::schedules::{
    pause_schedule, resume_schedule, PauseScheduleOutcome, PauseScheduleRequest,
    ResumeScheduleOutcome, ResumeScheduleRequest,
};
use crate::broker::task_run_cancel::{
    cancel_task_run, CancelScope, CancelTaskRunError, CancelTaskRunOutcome, TaskRunCancel,
};
use crate::broker::workflow_reads::{locate_workflow_run, WorkflowReadOutcome};
use crate::catalog::{EndingTaskPolicy, WorkflowRunState};
use crate::core::history::identity::uuid7::mint_task_id;
use crate::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandError, CommandIssuer, CommandRefusal,
    QuarantineId, WorkflowRunCommand, WorkflowRunCommandAction,
};

use super::app::WebState;
use super::common::{parse_run_id, ApiCode, ApiError};
use super::routes::{queue_error, schedule_error, workflow_absence, workflow_read_error};
use super::time_text::optional_utc;

const LOG: StatementLog = StatementLog::Off;

/// The commands that the web serves, by the name that `/api/meta` lists.
pub(crate) const SERVED_COMMANDS: &[&str] = &[
    "task_cancel",
    "workflow_pause",
    "workflow_resume",
    "workflow_cancel",
    "workflow_fail",
    "workflow_unblock",
    "workflow_move_to_version",
    "queue_pause",
    "queue_resume",
    "schedule_pause",
    "schedule_resume",
    "worker_drain",
];

pub(crate) fn action_router() -> Router<WebState> {
    Router::new()
        .route("/tasks/{task_run_id}/cancel", post(task_cancel))
        .route(
            "/workflows/{workflow_run_id}/commands/{command}",
            post(workflow_command),
        )
        .route("/queues/{queue_name}/{command}", post(queue_command))
        .route(
            "/schedules/{schedule_name}/{command}",
            post(schedule_command),
        )
        .route("/workers/{worker_id}/drain", post(worker_drain))
}

/// What a command answered, in one record.
#[derive(Debug, Serialize)]
pub(crate) struct CommandView {
    pub command_id: Uuid,
    pub outcome: &'static str,
    #[serde(serialize_with = "optional_utc")]
    pub at: Option<DateTime<Utc>>,
    pub state: Option<WorkflowRunState>,
}

impl CommandView {
    fn at(command_id: Uuid, outcome: &'static str, at: DateTime<Utc>) -> Self {
        Self {
            command_id,
            outcome,
            at: Some(at),
            state: None,
        }
    }

    fn no_time(command_id: Uuid, outcome: &'static str) -> Self {
        Self {
            command_id,
            outcome,
            at: None,
            state: None,
        }
    }
}

/// The body of a command: its reason and, optionally, its own command id (a
/// client that retries gives the same one).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CommandBody {
    reason: String,
    command_id: Option<Uuid>,
}

fn parse_body<T: DeserializeOwned>(body: &Bytes) -> Result<T, ApiError> {
    serde_json::from_slice(body)
        .map_err(|error| ApiError::invalid(format!("the request body is refused: {error}")))
}

fn command_id_of(given: Option<Uuid>) -> Result<Uuid, ApiError> {
    match given {
        Some(id) => Ok(id),
        None => mint_task_id().map_err(|error| {
            ApiError::new(
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                ApiCode::ReadFailed,
                format!("a command id could not be minted: {error}"),
            )
        }),
    }
}

// ---- task cancel ----

#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum ScopeText {
    StopIfRunning,
    OnlyIfNotRunning,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskCancelBody {
    reason: String,
    command_id: Option<Uuid>,
    scope: ScopeText,
}

fn cancel_error(error: &CancelTaskRunError) -> ApiError {
    match error {
        CancelTaskRunError::Invalid(invalid) => ApiError::invalid(invalid.to_string()),
        CancelTaskRunError::Terminalization(_) => ApiError::stored_row("task cancel", error),
        CancelTaskRunError::OutcomeUnknown { .. } => ApiError::outcome_unknown("task cancel"),
        CancelTaskRunError::Broker(broker) => ApiError::from_broker("task cancel", broker),
    }
}

fn cancel_answer(
    command_id: Uuid,
    task_run_id: Uuid,
    outcome: CancelTaskRunOutcome,
) -> Result<CommandView, ApiError> {
    match outcome {
        CancelTaskRunOutcome::Cancelled { ended_at, .. } => {
            Ok(CommandView::at(command_id, "CANCELLED", ended_at))
        }
        CancelTaskRunOutcome::CancelRequested {
            stop_requested_at, ..
        } => Ok(CommandView::at(
            command_id,
            "CANCEL_REQUESTED",
            stop_requested_at,
        )),
        CancelTaskRunOutcome::AlreadyApplied { applied_at, .. } => {
            Ok(CommandView::at(command_id, "ALREADY_APPLIED", applied_at))
        }
        CancelTaskRunOutcome::AlreadyCancelling {
            stop_requested_at, ..
        } => Ok(CommandView::at(
            command_id,
            "ALREADY_CANCELLING",
            stop_requested_at,
        )),
        CancelTaskRunOutcome::RefusedTaskRunning => Err(ApiError::conflict(
            ApiCode::CommandNotAllowedInState,
            format!("task run {task_run_id} is running and the scope refuses a running run"),
        )),
        CancelTaskRunOutcome::AlreadyEnded { outcome, ended_at } => Err(ApiError::conflict(
            ApiCode::RunAlreadyEnded,
            format!("task run {task_run_id} ended as {outcome:?} at {ended_at}"),
        )),
        CancelTaskRunOutcome::TaskAbsent => Err(ApiError::not_found(
            ApiCode::RunNotFound,
            format!("no task run {task_run_id} has an entry or an end"),
        )),
        CancelTaskRunOutcome::TaskRunIsStepOfWorkflowRun { workflow_run_id } => {
            Err(ApiError::conflict(
                ApiCode::TaskRunIsStepOfWorkflowRun,
                format!("task run {task_run_id} is a step of workflow run {workflow_run_id}"),
            ))
        }
        CancelTaskRunOutcome::CommandOnOwnRun => Err(ApiError::conflict(
            ApiCode::CommandOnOwnRun,
            "a run cannot command itself",
        )),
        CancelTaskRunOutcome::RequestRecordLostToRetention { deleted_below } => {
            Err(ApiError::conflict(
                ApiCode::RequestRecordLostToRetention,
                format!("the record of the command id was deleted before {deleted_below}"),
            ))
        }
        CancelTaskRunOutcome::MissingLeaf { leaf_name } => Err(ApiError::new(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            ApiCode::RetentionLeafMissing,
            format!("the end leaf {leaf_name} of the task run does not exist yet"),
        )),
    }
}

async fn task_cancel(
    State(state): State<WebState>,
    Path(raw_id): Path<String>,
    body: Bytes,
) -> Result<Json<CommandView>, ApiError> {
    let task_run_id = parse_run_id(&raw_id)?;
    let body: TaskCancelBody = parse_body(&body)?;
    let command_id = command_id_of(body.command_id)?;
    let cancel = TaskRunCancel {
        task_run_id,
        retention_class_id: None,
        scope: match body.scope {
            ScopeText::StopIfRunning => CancelScope::StopIfRunning,
            ScopeText::OnlyIfNotRunning => CancelScope::OnlyIfNotRunning,
        },
        command_id,
        operator_reason: body.reason,
        issuer: CommandIssuer::Operator,
    };
    let pools = state.open().await?;
    let outcome = cancel_task_run(pools.main(), LOG, &cancel, Some(&pools))
        .await
        .map_err(|error| cancel_error(&error))?;
    cancel_answer(command_id, task_run_id, outcome).map(Json)
}

// ---- workflow commands ----

#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum RunningSteps {
    WaitingOrClaimedOnly,
    IncludeRunning,
}

impl RunningSteps {
    const fn policy(&self) -> EndingTaskPolicy {
        match self {
            Self::WaitingOrClaimedOnly => EndingTaskPolicy::WaitingOrClaimedOnly,
            Self::IncludeRunning => EndingTaskPolicy::IncludeRunning,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkflowCommandBody {
    reason: String,
    command_id: Option<Uuid>,
    running_steps: Option<RunningSteps>,
    quarantine_id: Option<i64>,
    version: Option<i16>,
}

fn require<T>(value: Option<T>, command: &str, field: &str) -> Result<T, ApiError> {
    value.ok_or_else(|| ApiError::invalid(format!("{command} needs the field {field}")))
}

fn refuse_extra(
    command: &str,
    body: &WorkflowCommandBody,
    allowed: &[&str],
) -> Result<(), ApiError> {
    let given = [
        ("running_steps", body.running_steps.is_some()),
        ("quarantine_id", body.quarantine_id.is_some()),
        ("version", body.version.is_some()),
    ];
    match given
        .iter()
        .find(|(name, present)| *present && !allowed.contains(name))
    {
        None => Ok(()),
        Some((name, _)) => Err(ApiError::invalid(format!(
            "{command} does not take the field {name}"
        ))),
    }
}

/// The action of the command `name` with the fields of `body`.
fn workflow_action(
    name: &str,
    body: &WorkflowCommandBody,
) -> Result<WorkflowRunCommandAction, ApiError> {
    match name {
        "pause" => {
            refuse_extra(name, body, &[])?;
            Ok(WorkflowRunCommandAction::Pause)
        }
        "resume" => {
            refuse_extra(name, body, &[])?;
            Ok(WorkflowRunCommandAction::Resume)
        }
        "cancel" => {
            refuse_extra(name, body, &["running_steps"])?;
            let steps = require(body.running_steps.as_ref(), name, "running_steps")?;
            Ok(WorkflowRunCommandAction::Cancel {
                running_steps: steps.policy(),
            })
        }
        "fail" => {
            refuse_extra(name, body, &["running_steps"])?;
            let steps = require(body.running_steps.as_ref(), name, "running_steps")?;
            Ok(WorkflowRunCommandAction::Fail {
                running_steps: steps.policy(),
            })
        }
        "unblock" => {
            refuse_extra(name, body, &["quarantine_id"])?;
            let id = require(body.quarantine_id, name, "quarantine_id")?;
            Ok(WorkflowRunCommandAction::Unblock {
                quarantine: QuarantineId::from_event_seq(id),
            })
        }
        "move_to_version" => {
            refuse_extra(name, body, &["version"])?;
            let version = require(body.version, name, "version")?;
            Ok(WorkflowRunCommandAction::MoveToVersion { version })
        }
        other => Err(ApiError::not_found(
            ApiCode::RouteNotFound,
            format!("{other:?} is not a workflow command"),
        )),
    }
}

fn refusal_error(refusal: &CommandRefusal) -> ApiError {
    let detail = format!("{refusal:?}");
    let code = match refusal {
        CommandRefusal::NotAllowedInState { .. } => ApiCode::CommandNotAllowedInState,
        CommandRefusal::RunAlreadyEnded { .. } => ApiCode::RunAlreadyEnded,
        CommandRefusal::NotQuarantined { .. } => ApiCode::NotQuarantined,
        CommandRefusal::QuarantineNotCurrent { .. } => ApiCode::QuarantineNotCurrent,
        CommandRefusal::CommandOnOwnRun => ApiCode::CommandOnOwnRun,
        CommandRefusal::RequestRecordLostToRetention { .. } => {
            ApiCode::RequestRecordLostToRetention
        }
        CommandRefusal::VersionMoveOfGraphRun => ApiCode::VersionMoveOfGraphRun,
        CommandRefusal::VersionNotRegistered { .. } => ApiCode::VersionNotRegistered,
        CommandRefusal::VersionMoveChangesRunLimit { .. } => ApiCode::VersionMoveChangesRunLimit,
        CommandRefusal::VersionMoveDropsBufferedSignal { .. } => {
            ApiCode::VersionMoveDropsBufferedSignal
        }
    };
    ApiError::conflict(code, detail)
}

fn command_error(error: &CommandError, run_id: Uuid) -> ApiError {
    match error {
        CommandError::Refused(refusal) => refusal_error(refusal),
        CommandError::Absent(reason) => workflow_absence(run_id, *reason),
        CommandError::Invalid(invalid) => ApiError::invalid(invalid.to_string()),
        CommandError::OutcomeUnknown { .. } => ApiError::outcome_unknown("workflow command"),
        CommandError::Broker(broker) => ApiError::from_broker("workflow command", broker),
    }
}

fn workflow_answer(command_id: Uuid, answer: CommandAnswer) -> CommandView {
    match answer {
        CommandAnswer::Applied { applied_at } => CommandView::at(command_id, "APPLIED", applied_at),
        CommandAnswer::AlreadyApplied { applied_at } => {
            CommandView::at(command_id, "ALREADY_APPLIED", applied_at)
        }
        CommandAnswer::AlreadyInTargetState { state } => CommandView {
            command_id,
            outcome: "ALREADY_IN_TARGET_STATE",
            at: None,
            state: Some(state),
        },
        CommandAnswer::VersionMoveRecorded { applied_at, .. } => {
            CommandView::at(command_id, "VERSION_MOVE_RECORDED", applied_at)
        }
    }
}

async fn workflow_command(
    State(state): State<WebState>,
    Path((raw_id, name)): Path<(String, String)>,
    body: Bytes,
) -> Result<Json<CommandView>, ApiError> {
    let run_id = parse_run_id(&raw_id)?;
    let body: WorkflowCommandBody = parse_body(&body)?;
    let action = workflow_action(&name, &body)?;
    let command_id = command_id_of(body.command_id)?;
    let pools = state.open().await?;
    let target = match locate_workflow_run(pools.main(), LOG, run_id)
        .await
        .map_err(|error| workflow_read_error(&error))?
    {
        WorkflowReadOutcome::Found(location) => location,
        WorkflowReadOutcome::Absent(reason) => return Err(workflow_absence(run_id, reason)),
    };
    let command = WorkflowRunCommand {
        target,
        command_id,
        operator_reason: body.reason,
        issuer: CommandIssuer::Operator,
        action,
    };
    let answer = run_workflow_run_command(pools.main(), LOG, Some(&pools), &command)
        .await
        .map_err(|error| command_error(&error, run_id))?;
    Ok(Json(workflow_answer(command_id, answer)))
}

// ---- queues ----

fn queue_pause_answer(command_id: Uuid, outcome: QueuePauseOutcome) -> CommandView {
    match outcome {
        QueuePauseOutcome::Applied { paused_at, .. } => {
            CommandView::at(command_id, "APPLIED", paused_at)
        }
        QueuePauseOutcome::AlreadyApplied { applied_at, .. } => {
            CommandView::at(command_id, "ALREADY_APPLIED", applied_at)
        }
        QueuePauseOutcome::AlreadyInTargetState { paused_at, .. } => {
            CommandView::at(command_id, "ALREADY_IN_TARGET_STATE", paused_at)
        }
    }
}

fn queue_resume_answer(command_id: Uuid, outcome: QueueResumeOutcome) -> CommandView {
    match outcome {
        QueueResumeOutcome::Applied { resumed_at, .. } => {
            CommandView::at(command_id, "APPLIED", resumed_at)
        }
        QueueResumeOutcome::AlreadyApplied { applied_at, .. } => {
            CommandView::at(command_id, "ALREADY_APPLIED", applied_at)
        }
        QueueResumeOutcome::AlreadyInTargetState { .. } => {
            CommandView::no_time(command_id, "ALREADY_IN_TARGET_STATE")
        }
    }
}

async fn queue_command(
    State(state): State<WebState>,
    Path((queue_name, command)): Path<(String, String)>,
    body: Bytes,
) -> Result<Json<CommandView>, ApiError> {
    let body: CommandBody = parse_body(&body)?;
    let command_id = command_id_of(body.command_id)?;
    let pools = state.open().await?;
    let view = match command.as_str() {
        "pause" => {
            let request = QueuePauseRequest {
                queue_name,
                command_id,
                operator_reason: body.reason,
            };
            let outcome = pause_queue(pools.main(), LOG, &request, Some(&pools))
                .await
                .map_err(|error| queue_error(&error))?;
            queue_pause_answer(command_id, outcome)
        }
        "resume" => {
            let request = QueueResumeRequest {
                queue_name,
                command_id,
                operator_reason: body.reason,
            };
            let outcome = resume_queue(pools.main(), LOG, &request, Some(&pools))
                .await
                .map_err(|error| queue_error(&error))?;
            queue_resume_answer(command_id, outcome)
        }
        other => {
            return Err(ApiError::not_found(
                ApiCode::RouteNotFound,
                format!("{other:?} is not a queue command"),
            ))
        }
    };
    Ok(Json(view))
}

// ---- schedules ----

fn schedule_pause_answer(command_id: Uuid, outcome: PauseScheduleOutcome) -> CommandView {
    match outcome {
        PauseScheduleOutcome::Applied { paused_at, .. } => {
            CommandView::at(command_id, "APPLIED", paused_at)
        }
        PauseScheduleOutcome::AlreadyApplied { applied_at, .. } => {
            CommandView::at(command_id, "ALREADY_APPLIED", applied_at)
        }
        PauseScheduleOutcome::AlreadyInTargetState { paused_at, .. } => {
            CommandView::at(command_id, "ALREADY_IN_TARGET_STATE", paused_at)
        }
    }
}

fn schedule_resume_answer(command_id: Uuid, outcome: ResumeScheduleOutcome) -> CommandView {
    match outcome {
        ResumeScheduleOutcome::Applied { resumed_at, .. } => {
            CommandView::at(command_id, "APPLIED", resumed_at)
        }
        ResumeScheduleOutcome::AlreadyApplied { applied_at, .. } => {
            CommandView::at(command_id, "ALREADY_APPLIED", applied_at)
        }
        ResumeScheduleOutcome::AlreadyInTargetState { .. } => {
            CommandView::no_time(command_id, "ALREADY_IN_TARGET_STATE")
        }
    }
}

async fn schedule_command(
    State(state): State<WebState>,
    Path((name, command)): Path<(String, String)>,
    body: Bytes,
) -> Result<Json<CommandView>, ApiError> {
    let body: CommandBody = parse_body(&body)?;
    let command_id = command_id_of(body.command_id)?;
    let pools = state.open().await?;
    let view = match command.as_str() {
        "pause" => {
            let request = PauseScheduleRequest {
                name,
                command_id,
                operator_reason: body.reason,
            };
            let outcome = pause_schedule(pools.main(), LOG, &request)
                .await
                .map_err(|error| schedule_error("schedule pause", &error))?;
            schedule_pause_answer(command_id, outcome)
        }
        "resume" => {
            let request = ResumeScheduleRequest {
                name,
                command_id,
                operator_reason: body.reason,
            };
            let outcome = resume_schedule(pools.main(), LOG, &request)
                .await
                .map_err(|error| schedule_error("schedule resume", &error))?;
            schedule_resume_answer(command_id, outcome)
        }
        other => {
            return Err(ApiError::not_found(
                ApiCode::RouteNotFound,
                format!("{other:?} is not a schedule command"),
            ))
        }
    };
    Ok(Json(view))
}

// ---- worker drain ----

fn drain_error(error: &DrainError) -> ApiError {
    let detail = error.to_string();
    match error {
        DrainError::InvalidOperatorReason { .. } | DrainError::InvalidCommandId { .. } => {
            ApiError::invalid(detail)
        }
        DrainError::WorkerNotFound { .. } => ApiError::not_found(ApiCode::ObjectNotFound, detail),
        DrainError::WorkerAlreadyDeclaredDead { .. } => {
            ApiError::conflict(ApiCode::WorkerDeclaredDead, detail)
        }
        DrainError::CommandIdReused { .. } => ApiError::conflict(ApiCode::CommandIdReused, detail),
        DrainError::RequestRecordLostToRetention { .. } => {
            ApiError::conflict(ApiCode::RequestRecordLostToRetention, detail)
        }
        DrainError::OutcomeUnknown { .. } => ApiError::outcome_unknown("worker drain"),
        DrainError::Broker(broker) => ApiError::from_broker("worker drain", broker),
    }
}

fn drain_answer(command_id: Uuid, outcome: DrainOutcome) -> CommandView {
    match outcome {
        DrainOutcome::Applied { requested_at } => {
            CommandView::at(command_id, "APPLIED", requested_at)
        }
        DrainOutcome::AlreadyApplied { applied_at } => {
            CommandView::at(command_id, "ALREADY_APPLIED", applied_at)
        }
        DrainOutcome::AlreadyDraining { requested_at } => {
            CommandView::at(command_id, "ALREADY_IN_TARGET_STATE", requested_at)
        }
    }
}

async fn worker_drain(
    State(state): State<WebState>,
    Path(raw_id): Path<String>,
    body: Bytes,
) -> Result<Json<CommandView>, ApiError> {
    let worker_id = raw_id
        .parse::<i32>()
        .ok()
        .filter(|id| *id >= 1)
        .ok_or_else(|| ApiError::invalid(format!("{raw_id:?} is not a worker id")))?;
    let body: CommandBody = parse_body(&body)?;
    let command_id = command_id_of(body.command_id)?;
    let request = DrainWorkerRequest {
        worker_id,
        command_id,
        operator_reason: body.reason,
    };
    let pools = state.open().await?;
    let outcome = drain_worker(pools.main(), LOG, &request)
        .await
        .map_err(|error| drain_error(&error))?;
    Ok(Json(drain_answer(command_id, outcome)))
}
