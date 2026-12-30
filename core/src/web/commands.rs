//! The operator command routes of the web handler: cancel a task run, command
//! a workflow run, pause or resume a queue, pause or resume a schedule, drain
//! a worker. Each route builds the typed value of one v9 command from the
//! path and the body and runs it through the client
//! ([`WebState::run`]), the call that an app makes. The answers and the
//! refusals are those of the call, one status and one code each
//! (`refusal_answer`): a command that the state refuses answers 409 with the
//! cause as its own code (a run that ended is `RUN_ALREADY_ENDED`); a command
//! whose commit reply was lost answers 503 `LOST_REPLY`: repeat it with
//! the same `command_id`. A request that gives its `command_id` runs as a
//! repeat ([`WebState::run_copy`]).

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

use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::id_texts::WorkerIdText;
use perennial_core_model::refusal::{RegisteredName, TaskRunId, WorkflowRunId};
use perennial_core_operations::operations::commands::{
    CancelTaskRun, CancelWorkflowRun, CommandApplied, CommandEffect, CommandId, FailWorkflowRun,
    MoveWorkflowToVersion, OperatorReason, PauseQueue, PauseSchedule, PauseWorkflowRun,
    ResumeQueue, ResumeSchedule, ResumeWorkflowRun, UnblockWorkflowRun, VersionMoveRecorded,
    WorkflowCommandFacts,
};
use perennial_core_operations::operations::ops::DrainWorker;
use perennial_core_operations::operations::reads::{ExpectedDefinition, ExpectedForm};
use perennial_core_operations::operations::CallCopy;
use perennial_core_store::broker::task_run_cancel::CancelScope;
use perennial_core_store::broker::wire_forms::commands_types::VersionNumber;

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
            outcome: effect_text(answer.effect()),
            at: answer.applied_at(),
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

/// Which copy of its command a request is. A caller that gives the id may send
/// the request again after a lost answer, and nothing in the request tells the
/// two apart, so it is a repeat. A new id is of a first copy.
const fn copy_of(given: Option<Uuid>) -> CallCopy {
    match given {
        Some(_) => CallCopy::Repeat,
        None => CallCopy::First,
    }
}

fn reason_of(text: String) -> Result<OperatorReason, ApiError> {
    OperatorReason::new(text).map_err(|error| ApiError::invalid(error.to_string()))
}

/// The registered name of a path segment.
fn name_of(kind: &str, raw: String) -> Result<RegisteredName, ApiError> {
    RegisteredName::new(raw).map_err(|error| ApiError::invalid(format!("{kind} name: {error}")))
}

/// What every command of a request has: its id, which copy of the command the
/// request is, and its reason.
struct CommandHead {
    command_id: CommandId,
    copy: CallCopy,
    reason: OperatorReason,
}

fn head_of(body: CommandBody) -> Result<CommandHead, ApiError> {
    Ok(CommandHead {
        command_id: command_id_of(body.command_id)?,
        copy: copy_of(body.command_id),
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
        .run_copy(
            CancelTaskRun {
                run,
                expected: ExpectedDefinition::Any,
                scope,
                command_id: head.command_id,
                reason: head.reason,
            },
            head.copy,
        )
        .await?;
    Ok(Json(CommandView::applied(head.command_id, answer)))
}

// ---- workflow commands ----

/// What the end of a workflow run does to its running steps, in the words of
/// the client library. The steps that wait or are claimed always stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum RunningSteps {
    LetRunningStepsFinish,
    StopRunningSteps,
}

impl RunningSteps {
    #[cfg(any(test, feature = "test-support"))]
    pub const ALL: [Self; 2] = [Self::LetRunningStepsFinish, Self::StopRunningSteps];

    const fn policy(self) -> EndingTaskPolicy {
        match self {
            Self::LetRunningStepsFinish => EndingTaskPolicy::WaitingOrClaimedOnly,
            Self::StopRunningSteps => EndingTaskPolicy::IncludeRunning,
        }
    }
}

impl From<EndingTaskPolicy> for RunningSteps {
    fn from(policy: EndingTaskPolicy) -> Self {
        match policy {
            EndingTaskPolicy::WaitingOrClaimedOnly => Self::LetRunningStepsFinish,
            EndingTaskPolicy::IncludeRunning => Self::StopRunningSteps,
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
            let steps = require(body.running_steps, name, "running_steps")?;
            Ok(WorkflowAction::Cancel {
                running_steps: steps.policy(),
            })
        }
        "fail" => {
            refuse_extra(name, body, &["running_steps"])?;
            let steps = require(body.running_steps, name, "running_steps")?;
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
            let version =
                VersionNumber::new(number).map_err(|error| ApiError::invalid(error.to_string()))?;
            Ok(WorkflowAction::MoveToVersion { version })
        }
        other => Err(ApiError::not_found(
            ApiCode::RouteNotFound,
            format!("{other:?} is not a workflow command"),
        )),
    }
}

/// Runs the workflow command `action` on the run of `facts`, as the copy
/// `copy` of the command.
async fn run_workflow_action(
    state: &WebState,
    facts: WorkflowCommandFacts,
    action: WorkflowAction,
    copy: CallCopy,
) -> Result<CommandView, ApiError> {
    let command_id = facts.command_id;
    match action {
        WorkflowAction::Pause => {
            let answer = state.run_copy(PauseWorkflowRun { facts }, copy).await?;
            Ok(CommandView::applied(command_id, answer))
        }
        WorkflowAction::Resume => {
            let answer = state.run_copy(ResumeWorkflowRun { facts }, copy).await?;
            Ok(CommandView::applied(command_id, answer))
        }
        WorkflowAction::Cancel { running_steps } => {
            let answer = state
                .run_copy(
                    CancelWorkflowRun {
                        facts,
                        running_steps,
                    },
                    copy,
                )
                .await?;
            Ok(CommandView::applied(command_id, answer))
        }
        WorkflowAction::Fail { running_steps } => {
            let answer = state
                .run_copy(
                    FailWorkflowRun {
                        facts,
                        running_steps,
                    },
                    copy,
                )
                .await?;
            Ok(CommandView::applied(command_id, answer))
        }
        WorkflowAction::Unblock { quarantine } => {
            let answer = state
                .run_copy(UnblockWorkflowRun { facts, quarantine }, copy)
                .await?;
            Ok(CommandView::applied(command_id, answer))
        }
        WorkflowAction::MoveToVersion { version } => {
            let answer = state
                .run_copy(MoveWorkflowToVersion { facts, version }, copy)
                .await?;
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
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        command_id: head.command_id,
        reason: head.reason,
    };
    run_workflow_action(&state, facts, action, head.copy)
        .await
        .map(Json)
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
    let CommandHead {
        command_id,
        copy,
        reason,
    } = head_of(body)?;
    let answer = match command {
        PauseCommand::Pause => {
            state
                .run_copy(
                    PauseQueue {
                        queue,
                        command_id,
                        reason,
                    },
                    copy,
                )
                .await?
        }
        PauseCommand::Resume => {
            state
                .run_copy(
                    ResumeQueue {
                        queue,
                        command_id,
                        reason,
                    },
                    copy,
                )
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
    let CommandHead {
        command_id,
        copy,
        reason,
    } = head_of(body)?;
    let answer = match command {
        PauseCommand::Pause => {
            state
                .run_copy(
                    PauseSchedule {
                        name,
                        command_id,
                        reason,
                    },
                    copy,
                )
                .await?
        }
        PauseCommand::Resume => {
            state
                .run_copy(
                    ResumeSchedule {
                        name,
                        command_id,
                        reason,
                    },
                    copy,
                )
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
    let CommandHead {
        command_id,
        copy,
        reason,
    } = head_of(body)?;
    let answer = state
        .run_copy(
            DrainWorker {
                worker: WorkerIdText(worker_id),
                command_id,
                reason,
            },
            copy,
        )
        .await?;
    Ok(Json(CommandView::applied(command_id, answer)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workflow_body(json: &str) -> Result<WorkflowCommandBody, ApiError> {
        parse_body(&Bytes::from(json.to_owned()))
    }

    /// The fields that a workflow command body may hold besides its reason.
    const OPTIONAL_FIELDS: [(&str, &str); 3] = [
        ("running_steps", r#""running_steps":"STOP_RUNNING_STEPS""#),
        ("quarantine_id", r#""quarantine_id":3"#),
        ("version", r#""version":2"#),
    ];

    /// Whether the command `name` takes the field `field` (and so needs it).
    fn takes(name: &str, field: &str) -> bool {
        matches!(
            (name, field),
            ("cancel" | "fail", "running_steps")
                | ("unblock", "quarantine_id")
                | ("move_to_version", "version")
        )
    }

    #[test]
    fn the_task_cancel_body_refuses_an_unknown_key_and_accepts_the_known_body() {
        let known = r#"{"reason":"stop","scope":"STOP_IF_RUNNING","command_id":"0190a3c0-0000-7000-8000-000000000001"}"#;
        let accepted: TaskCancelBody =
            parse_body(&Bytes::from(known.to_owned())).expect("the known body");
        assert_eq!(accepted.reason, "stop");
        assert!(accepted.command_id.is_some());

        for refused in [
            r#"{"reason":"stop","scope":"STOP_IF_RUNNING","bogus":1}"#,
            r#"{"reason":"stop"}"#,
            r#"{"scope":"STOP_IF_RUNNING"}"#,
            r#"{"reason":"stop","scope":"stop_if_running"}"#,
            "",
            "{",
        ] {
            let error =
                parse_body::<TaskCancelBody>(&Bytes::from(refused.to_owned())).expect_err(refused);
            assert_eq!(error.code(), ApiCode::InvalidInput, "{refused}");
            assert_eq!(error.status(), StatusCode::BAD_REQUEST, "{refused}");
        }
    }

    #[test]
    fn the_workflow_body_type_refuses_every_key_that_no_command_takes() {
        assert!(workflow_body(r#"{"reason":"stop","bogus":1}"#).is_err());
        assert!(workflow_body(r#"{"reason":"stop","scope":"STOP_IF_RUNNING"}"#).is_err());
        assert!(workflow_body(r#"{"reason":"stop","running_steps":"MAYBE"}"#).is_err());
        assert!(workflow_body(r#"{"reason":"stop","version":-1}"#).is_err());
        assert!(workflow_body(r#"{"reason":"stop","version":70000}"#).is_err());
        assert!(workflow_body(r#"{"command_id":"0190a3c0-0000-7000-8000-000000000001"}"#).is_err());
    }

    #[test]
    fn a_version_above_the_stored_column_is_refused_by_the_command() {
        let body = workflow_body(r#"{"reason":"stop","version":40000}"#).expect("parses");

        let refused = workflow_action("move_to_version", &body)
            .err()
            .expect("the version is outside 1 to 32767");

        assert_eq!(refused.code(), ApiCode::InvalidInput);
        assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn the_pause_body_refuses_every_field_that_is_not_its_own() {
        for (field, text) in OPTIONAL_FIELDS {
            let body = workflow_body(&format!(r#"{{"reason":"stop",{text}}}"#)).expect("parses");

            let refused = workflow_action("pause", &body)
                .err()
                .unwrap_or_else(|| panic!("pause takes no {field}"));

            assert_eq!(refused.code(), ApiCode::InvalidInput, "{field}");
            assert!(refused.detail().contains(field), "{}", refused.detail());
        }
        let plain = workflow_body(r#"{"reason":"stop"}"#).expect("parses");
        assert!(matches!(
            workflow_action("pause", &plain),
            Ok(WorkflowAction::Pause)
        ));
    }

    #[test]
    fn the_resume_body_refuses_every_field_that_is_not_its_own() {
        for (field, text) in OPTIONAL_FIELDS {
            let body = workflow_body(&format!(r#"{{"reason":"stop",{text}}}"#)).expect("parses");

            let refused = workflow_action("resume", &body)
                .err()
                .unwrap_or_else(|| panic!("resume takes no {field}"));

            assert_eq!(refused.code(), ApiCode::InvalidInput, "{field}");
        }
        let plain = workflow_body(r#"{"reason":"stop"}"#).expect("parses");
        assert!(matches!(
            workflow_action("resume", &plain),
            Ok(WorkflowAction::Resume)
        ));
    }

    #[test]
    fn the_cancel_body_needs_its_running_steps_and_refuses_every_other_field() {
        let own = workflow_body(r#"{"reason":"stop","running_steps":"LET_RUNNING_STEPS_FINISH"}"#)
            .expect("parses");
        assert!(matches!(
            workflow_action("cancel", &own),
            Ok(WorkflowAction::Cancel {
                running_steps: EndingTaskPolicy::WaitingOrClaimedOnly
            })
        ));
        let missing = workflow_body(r#"{"reason":"stop"}"#).expect("parses");
        let refused = workflow_action("cancel", &missing)
            .err()
            .expect("running_steps is needed");
        assert!(refused.detail().contains("running_steps"));
        for (field, text) in OPTIONAL_FIELDS {
            if takes("cancel", field) {
                continue;
            }
            let body = workflow_body(&format!(
                r#"{{"reason":"stop","running_steps":"STOP_RUNNING_STEPS",{text}}}"#
            ))
            .expect("parses");

            let refused = workflow_action("cancel", &body)
                .err()
                .unwrap_or_else(|| panic!("cancel takes no {field}"));

            assert_eq!(refused.code(), ApiCode::InvalidInput, "{field}");
            assert!(refused.detail().contains(field), "{}", refused.detail());
        }
    }

    #[test]
    fn each_command_takes_exactly_its_own_fields() {
        for name in [
            "pause",
            "resume",
            "cancel",
            "fail",
            "unblock",
            "move_to_version",
        ] {
            for (field, text) in OPTIONAL_FIELDS {
                let own = OPTIONAL_FIELDS
                    .iter()
                    .filter(|(candidate, _)| takes(name, candidate))
                    .map(|(_, own_text)| format!(",{own_text}"))
                    .collect::<String>();
                let extra = match takes(name, field) {
                    true => String::new(),
                    false => format!(",{text}"),
                };
                let body =
                    workflow_body(&format!(r#"{{"reason":"stop"{own}{extra}}}"#)).expect("parses");

                let answer = workflow_action(name, &body);

                assert_eq!(answer.is_ok(), extra.is_empty(), "{name} with {field}");
            }
        }
    }

    #[test]
    fn a_command_that_is_not_a_workflow_command_answers_route_not_found() {
        let body = workflow_body(r#"{"reason":"stop"}"#).expect("parses");

        let refused = workflow_action("explode", &body)
            .err()
            .expect("an unknown command");

        assert_eq!(refused.status(), StatusCode::NOT_FOUND);
        assert_eq!(refused.code(), ApiCode::RouteNotFound);
    }

    #[test]
    fn what_a_command_did_is_one_of_three_texts() {
        assert_eq!(effect_text(CommandEffect::Applied), "APPLIED");
        assert_eq!(
            effect_text(CommandEffect::AlreadyApplied),
            "ALREADY_APPLIED"
        );
        assert_eq!(
            effect_text(CommandEffect::AlreadyInTargetState),
            "ALREADY_IN_TARGET_STATE"
        );
    }
}
