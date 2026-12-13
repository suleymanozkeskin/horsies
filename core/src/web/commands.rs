//! The operator command routes of the web handler: cancel a task run, command
//! a workflow run, pause or resume a queue, pause or resume a schedule, drain
//! a worker. Each route builds the typed value of one v9 command from the
//! path and the body and runs it through the client
//! ([`WebState::run`]), the call that an app makes. The answers and the
//! refusals are those of the call, one status and one code each
//! (`refusal_answer`): a command that the state refuses answers 409 with the
//! cause as its own code (a run that ended is `RUN_ALREADY_ENDED`); a command
//! whose commit reply was lost answers 503 `OUTCOME_UNKNOWN`: repeat it with
//! the same `command_id`.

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
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::broker::repeat::WorkerIdText;
use crate::broker::task_run_cancel::CancelScope;
use crate::catalog::EndingTaskPolicy;
use crate::operations::commands::{
    CancelTaskRun, CancelWorkflowRun, CommandApplied, CommandEffect, CommandId, FailWorkflowRun,
    MoveWorkflowToVersion, OperatorReason, PauseQueue, PauseSchedule, PauseWorkflowRun,
    ResumeQueue, ResumeSchedule, ResumeWorkflowRun, UnblockWorkflowRun, VersionMoveRecorded,
    VersionNumber, WorkflowCommandFacts,
};
use crate::operations::ops::DrainWorker;
use crate::refusal::{RegisteredName, TaskRunId, WorkflowRunId};
use crate::workflow_engine::quarantine::QuarantineId;

use super::app::WebState;
use super::common::{parse_run_id, ApiCode, ApiError};
use super::time_text::optional_utc;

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

/// What a command answered, in one record: the id of the command, what the
/// command did, and when it committed (a version move records no time).
#[derive(Debug, Serialize)]
pub(crate) struct CommandView {
    pub command_id: Uuid,
    pub outcome: &'static str,
    #[serde(serialize_with = "optional_utc")]
    pub at: Option<DateTime<Utc>>,
}

/// The text of what a command did.
const fn effect_text(effect: CommandEffect) -> &'static str {
    match effect {
        CommandEffect::Applied => "APPLIED",
        CommandEffect::AlreadyApplied => "ALREADY_APPLIED",
        CommandEffect::AlreadyInTargetState => "ALREADY_IN_TARGET_STATE",
    }
}

impl CommandView {
    fn applied(command_id: CommandId, answer: CommandApplied) -> Self {
        Self {
            command_id: command_id.uuid(),
            outcome: effect_text(answer.effect),
            at: Some(answer.applied_at),
        }
    }

    fn version_move(command_id: CommandId, answer: VersionMoveRecorded) -> Self {
        Self {
            command_id: command_id.uuid(),
            outcome: effect_text(answer.effect),
            at: None,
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

/// The command id of a request: the one that the caller gave (a client UUIDv7)
/// or a new one.
fn command_id_of(given: Option<Uuid>) -> Result<CommandId, ApiError> {
    match given {
        Some(id) => CommandId::new(id).map_err(|error| ApiError::invalid(error.to_string())),
        None => CommandId::mint().map_err(|error| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                ApiCode::ReadFailed,
                format!("a command id could not be minted: {error}"),
            )
        }),
    }
}

fn reason_of(text: String) -> Result<OperatorReason, ApiError> {
    OperatorReason::new(text).map_err(|error| ApiError::invalid(error.to_string()))
}

/// The registered name of a path segment.
fn name_of(kind: &str, raw: String) -> Result<RegisteredName, ApiError> {
    RegisteredName::new(raw).map_err(|error| ApiError::invalid(format!("{kind} name: {error}")))
}

/// What every command of a request has: its id and its reason.
struct CommandHead {
    command_id: CommandId,
    reason: OperatorReason,
}

fn head_of(body: CommandBody) -> Result<CommandHead, ApiError> {
    Ok(CommandHead {
        command_id: command_id_of(body.command_id)?,
        reason: reason_of(body.reason)?,
    })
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

async fn task_cancel(
    State(state): State<WebState>,
    Path(raw_id): Path<String>,
    body: Bytes,
) -> Result<Json<CommandView>, ApiError> {
    let run = TaskRunId::new(parse_run_id(&raw_id)?);
    let body: TaskCancelBody = parse_body(&body)?;
    let head = head_of(CommandBody {
        reason: body.reason,
        command_id: body.command_id,
    })?;
    let scope = match body.scope {
        ScopeText::StopIfRunning => CancelScope::StopIfRunning,
        ScopeText::OnlyIfNotRunning => CancelScope::OnlyIfNotRunning,
    };
    let answer = state
        .run(CancelTaskRun {
            run,
            scope,
            command_id: head.command_id,
            reason: head.reason,
        })
        .await?;
    Ok(Json(CommandView::applied(head.command_id, answer)))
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
    version: Option<u16>,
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

/// The command of a workflow run that a request names, with its own fields.
enum WorkflowAction {
    Pause,
    Resume,
    Cancel { running_steps: EndingTaskPolicy },
    Fail { running_steps: EndingTaskPolicy },
    Unblock { quarantine: QuarantineId },
    MoveToVersion { version: VersionNumber },
}

/// The action of the command `name` with the fields of `body`.
fn workflow_action(name: &str, body: &WorkflowCommandBody) -> Result<WorkflowAction, ApiError> {
    match name {
        "pause" => {
            refuse_extra(name, body, &[])?;
            Ok(WorkflowAction::Pause)
        }
        "resume" => {
            refuse_extra(name, body, &[])?;
            Ok(WorkflowAction::Resume)
        }
        "cancel" => {
            refuse_extra(name, body, &["running_steps"])?;
            let steps = require(body.running_steps.as_ref(), name, "running_steps")?;
            Ok(WorkflowAction::Cancel {
                running_steps: steps.policy(),
            })
        }
        "fail" => {
            refuse_extra(name, body, &["running_steps"])?;
            let steps = require(body.running_steps.as_ref(), name, "running_steps")?;
            Ok(WorkflowAction::Fail {
                running_steps: steps.policy(),
            })
        }
        "unblock" => {
            refuse_extra(name, body, &["quarantine_id"])?;
            let id = require(body.quarantine_id, name, "quarantine_id")?;
            Ok(WorkflowAction::Unblock {
                quarantine: QuarantineId::from_event_seq(id),
            })
        }
        "move_to_version" => {
            refuse_extra(name, body, &["version"])?;
            let number = require(body.version, name, "version")?;
            let version = VersionNumber::new(number)
                .map_err(|error| ApiError::invalid(error.to_string()))?;
            Ok(WorkflowAction::MoveToVersion { version })
        }
        other => Err(ApiError::not_found(
            ApiCode::RouteNotFound,
            format!("{other:?} is not a workflow command"),
        )),
    }
}

/// Runs the workflow command `action` on the run of `facts`.
async fn run_workflow_action(
    state: &WebState,
    facts: WorkflowCommandFacts,
    action: WorkflowAction,
) -> Result<CommandView, ApiError> {
    let command_id = facts.command_id;
    match action {
        WorkflowAction::Pause => {
            let answer = state.run(PauseWorkflowRun { facts }).await?;
            Ok(CommandView::applied(command_id, answer))
        }
        WorkflowAction::Resume => {
            let answer = state.run(ResumeWorkflowRun { facts }).await?;
            Ok(CommandView::applied(command_id, answer))
        }
        WorkflowAction::Cancel { running_steps } => {
            let answer = state
                .run(CancelWorkflowRun {
                    facts,
                    running_steps,
                })
                .await?;
            Ok(CommandView::applied(command_id, answer))
        }
        WorkflowAction::Fail { running_steps } => {
            let answer = state
                .run(FailWorkflowRun {
                    facts,
                    running_steps,
                })
                .await?;
            Ok(CommandView::applied(command_id, answer))
        }
        WorkflowAction::Unblock { quarantine } => {
            let answer = state.run(UnblockWorkflowRun { facts, quarantine }).await?;
            Ok(CommandView::applied(command_id, answer))
        }
        WorkflowAction::MoveToVersion { version } => {
            let answer = state.run(MoveWorkflowToVersion { facts, version }).await?;
            Ok(CommandView::version_move(command_id, answer))
        }
    }
}

async fn workflow_command(
    State(state): State<WebState>,
    Path((raw_id, name)): Path<(String, String)>,
    body: Bytes,
) -> Result<Json<CommandView>, ApiError> {
    let run = WorkflowRunId::new(parse_run_id(&raw_id)?);
    let body: WorkflowCommandBody = parse_body(&body)?;
    let action = workflow_action(&name, &body)?;
    let head = head_of(CommandBody {
        reason: body.reason,
        command_id: body.command_id,
    })?;
    let facts = WorkflowCommandFacts {
        run,
        command_id: head.command_id,
        reason: head.reason,
    };
    run_workflow_action(&state, facts, action).await.map(Json)
}

// ---- queues and schedules ----

/// A command that a queue or a schedule takes.
enum PauseCommand {
    Pause,
    Resume,
}

fn pause_command(kind: &str, name: &str) -> Result<PauseCommand, ApiError> {
    match name {
        "pause" => Ok(PauseCommand::Pause),
        "resume" => Ok(PauseCommand::Resume),
        other => Err(ApiError::not_found(
            ApiCode::RouteNotFound,
            format!("{other:?} is not a {kind} command"),
        )),
    }
}

async fn queue_command(
    State(state): State<WebState>,
    Path((queue_name, command)): Path<(String, String)>,
    body: Bytes,
) -> Result<Json<CommandView>, ApiError> {
    let body: CommandBody = parse_body(&body)?;
    let command = pause_command("queue", &command)?;
    let queue = name_of("queue", queue_name)?;
    let CommandHead { command_id, reason } = head_of(body)?;
    let answer = match command {
        PauseCommand::Pause => {
            state
                .run(PauseQueue {
                    queue,
                    command_id,
                    reason,
                })
                .await?
        }
        PauseCommand::Resume => {
            state
                .run(ResumeQueue {
                    queue,
                    command_id,
                    reason,
                })
                .await?
        }
    };
    Ok(Json(CommandView::applied(command_id, answer)))
}

async fn schedule_command(
    State(state): State<WebState>,
    Path((name, command)): Path<(String, String)>,
    body: Bytes,
) -> Result<Json<CommandView>, ApiError> {
    let body: CommandBody = parse_body(&body)?;
    let command = pause_command("schedule", &command)?;
    let name = name_of("schedule", name)?;
    let CommandHead { command_id, reason } = head_of(body)?;
    let answer = match command {
        PauseCommand::Pause => {
            state
                .run(PauseSchedule {
                    name,
                    command_id,
                    reason,
                })
                .await?
        }
        PauseCommand::Resume => {
            state
                .run(ResumeSchedule {
                    name,
                    command_id,
                    reason,
                })
                .await?
        }
    };
    Ok(Json(CommandView::applied(command_id, answer)))
}

// ---- worker drain ----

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
    let CommandHead { command_id, reason } = head_of(body)?;
    let answer = state
        .run(DrainWorker {
            worker: WorkerIdText(worker_id),
            command_id,
            reason,
        })
        .await?;
    Ok(Json(CommandView::applied(command_id, answer)))
}
