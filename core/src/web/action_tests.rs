//! Tests of the action routes: the request text (a body that is absent,
//! malformed, over the bound or has a key that the route does not take), the
//! answer and the refusal of each command on a database, and a call that
//! meets a defect.

use std::sync::Arc;

use futures::FutureExt;

use super::app::WebState;
use super::common::ApiCode;
use super::db_tests::{handler_on, post, post_bytes, ACTION_ROUTES, BOTH};
use super::handler::GrantedAccess;
use super::spa::MemoryAssets;
use super::{
    Actions, Bytes, ServedHosts, StatusCode, WebHandler, WebUiConfig, MAX_REQUEST_BODY_BYTES,
};
use crate::client::operation_tests::wire_sends_test_support::{client_giving_up_after, client_on};
use crate::client::Connected;
use perennial_core_db::db_test_support::own_process::OwnProcess;
use perennial_core_model::core::config::app_databases::AppDatabasesManifest;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure, PerennialDefect,
    RefusalCode, RefusalDetail, RefusalKind, StoredWhat, SubjectTarget,
};
use perennial_core_operations::operations::commands::refusal_sets::{
    command_refusals, INFRASTRUCTURE_CODES,
};
use perennial_core_operations::operations::commands::test_kit::sweep_operator_commands;
use perennial_core_operations::operations::{
    CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::TestDatabase;

/// The module runs in a process of its own: a client call is refused in a
/// process that an in-process child host test marked as one that runs task
/// bodies.
const OWN_PROCESS: OwnProcess = OwnProcess::of_module("web::action_tests", "wa_");

/// A URL whose server never answers: nothing listens on port 1.
const UNREACHABLE_URL: &str = "postgresql://perennial@127.0.0.1:1/perennial";

const RUN: &str = "0190a3c0-0000-7000-8000-000000000001";

/// The workflow commands, each with a body that the command takes.
const WORKFLOW_COMMANDS: [(&str, &str); 6] = [
    ("pause", r#"{"reason":"stop"}"#),
    ("resume", r#"{"reason":"stop"}"#),
    (
        "cancel",
        r#"{"reason":"stop","running_steps":"LET_RUNNING_STEPS_FINISH"}"#,
    ),
    (
        "fail",
        r#"{"reason":"stop","running_steps":"STOP_RUNNING_STEPS"}"#,
    ),
    ("unblock", r#"{"reason":"stop","quarantine_id":7}"#),
    ("move_to_version", r#"{"reason":"stop","version":2}"#),
];

fn state_on(url: &str) -> WebState {
    WebState {
        client: Arc::new(client_on(url)),
        authorization_policy: Arc::new(GrantedAccess),
        actions: Actions::Enabled,
        ui_config: WebUiConfig::default(),
        assets: MemoryAssets::standard(),
        client_version: "test".to_owned(),
        stream_windows: Arc::new(tokio::sync::Semaphore::new(1)),
        stream_limits: super::feed_stream::StreamLimits::DESIGN,
        segment_limits: Arc::default(),
        sequencer_watch: Arc::default(),
        fleet: Arc::default(),
        due_history: Arc::new(super::due_history::DueHistory::not_sampled()),
        connected_cache: Arc::default(),
    }
}

/// A state whose client makes one try for each call: a scripted transient
/// refusal is answered at once, with no retry.
fn state_with_one_try(url: &str) -> WebState {
    let client = client_giving_up_after(
        url,
        AppDatabasesManifest::try_from(std::collections::BTreeMap::new())
            .expect("no app database is a valid set"),
        crate::client::FaultSeam::Production,
        crate::client::GiveUpAfter::from_micros(0),
    );
    WebState {
        client: Arc::new(client),
        ..state_on(url)
    }
}

// ---- the request text ----

#[tokio::test]
async fn an_absent_body_and_malformed_json_answer_400_on_every_action_route() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL);

    for (path, _body) in ACTION_ROUTES {
        for text in ["", "{", "[]", "null", r#"{"reason":1}"#] {
            let (status, answer) = post(&handler, path, text).await;

            assert_eq!(status, StatusCode::BAD_REQUEST, "{path} {text:?}: {answer}");
            assert_eq!(answer["code"], "INVALID_INPUT", "{path} {text:?}");
        }
    }
}

#[tokio::test]
async fn a_key_that_the_route_does_not_take_is_refused_on_every_action_route() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL);

    for (path, _body) in ACTION_ROUTES {
        let body = r#"{"reason":"stop","scope":"STOP_IF_RUNNING","bogus":1}"#;

        let (status, answer) = post(&handler, path, body).await;

        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {answer}");
        assert_eq!(answer["code"], "INVALID_INPUT", "{path}");
    }
}

#[tokio::test]
async fn an_empty_reason_and_a_command_id_that_is_no_uuid_v7_answer_400() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL);

    for (path, _body) in &ACTION_ROUTES[2..] {
        let (empty, empty_body) = post(&handler, path, r#"{"reason":""}"#).await;
        let (random_id, random_body) = post(
            &handler,
            path,
            r#"{"reason":"stop","command_id":"3f2504e0-4f89-41d3-9a0c-0305e82c3301"}"#,
        )
        .await;

        assert_eq!(empty, StatusCode::BAD_REQUEST, "{path}: {empty_body}");
        assert_eq!(empty_body["code"], "INVALID_INPUT", "{path}");
        assert_eq!(random_id, StatusCode::BAD_REQUEST, "{path}: {random_body}");
        assert_eq!(random_body["code"], "INVALID_INPUT", "{path}");
    }
}

#[tokio::test]
async fn a_path_id_that_is_no_id_answers_400_and_an_unknown_command_404() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL);
    let body = r#"{"reason":"stop"}"#;

    for path in [
        "/api/tasks/not-a-uuid/cancel",
        "/api/workflows/not-a-uuid/commands/pause",
        "/api/workers/zero/drain",
        "/api/workers/0/drain",
    ] {
        let (status, answer) = post(&handler, path, body).await;

        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {answer}");
        assert_eq!(answer["code"], "INVALID_INPUT", "{path}");
    }
    for path in [
        format!("/api/workflows/{RUN}/commands/explode"),
        "/api/queues/default/explode".to_owned(),
        "/api/schedules/nightly/explode".to_owned(),
    ] {
        let (status, answer) = post(&handler, &path, body).await;

        assert_eq!(status, StatusCode::NOT_FOUND, "{path}: {answer}");
        assert_eq!(answer["code"], "ROUTE_NOT_FOUND", "{path}");
    }
}

#[tokio::test]
async fn a_body_that_is_one_byte_over_the_bound_is_413_and_one_at_the_bound_is_read() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let handler = handler_on(UNREACHABLE_URL);
    let padded = |length: usize| {
        let head = r#"{"reason":""#;
        let tail = r#""}"#;
        let fill = "x".repeat(length - head.len() - tail.len());
        Bytes::from(format!("{head}{fill}{tail}"))
    };
    let (path, _body) = ACTION_ROUTES[4];

    let (over, over_body) =
        post_bytes(&handler, path, padded(MAX_REQUEST_BODY_BYTES + 1), BOTH).await;
    let (at_bound, at_bound_body) =
        post_bytes(&handler, path, padded(MAX_REQUEST_BODY_BYTES), BOTH).await;

    assert_eq!(over, StatusCode::PAYLOAD_TOO_LARGE, "{over_body}");
    assert_eq!(over_body["code"], "REQUEST_BODY_TOO_LARGE");
    assert_ne!(at_bound, StatusCode::PAYLOAD_TOO_LARGE, "{at_bound_body}");
}

// ---- the answers of each command on a database ----

#[tokio::test]
async fn a_task_cancel_answers_applied_then_already_applied_for_the_same_command_id() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let id = super::db_tests::send_plain_task(&fx).await;
    let command_id = fx.mint_id_at_db_now().await;
    let body =
        format!(r#"{{"reason":"stop","scope":"ONLY_IF_NOT_RUNNING","command_id":"{command_id}"}}"#);
    let path = format!("/api/tasks/{id}/cancel");

    let (first, first_body) = post(&handler, &path, &body).await;
    let (repeat, repeat_body) = post(&handler, &path, &body).await;

    assert_eq!(first, StatusCode::OK, "{first_body}");
    assert_eq!(first_body["outcome"], "APPLIED");
    assert_eq!(first_body["command_id"], command_id.to_string());
    assert!(first_body["at"].is_string(), "{first_body}");
    assert_eq!(repeat, StatusCode::OK, "{repeat_body}");
    assert_eq!(repeat_body["outcome"], "ALREADY_APPLIED");
}

#[tokio::test]
async fn a_task_cancel_of_a_run_that_was_never_sent_answers_404() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let id = fx.mint_id_at_db_now().await;

    let (status, body) = post(
        &handler,
        &format!("/api/tasks/{id}/cancel"),
        r#"{"reason":"stop","scope":"STOP_IF_RUNNING"}"#,
    )
    .await;

    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(
        body["code"] == "RUN_NOT_FOUND" || body["code"] == "RUN_NOT_FOUND_MAY_STILL_COMMIT",
        "{body}"
    );
}

#[tokio::test]
async fn every_workflow_command_of_a_run_that_does_not_exist_answers_404() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let id = fx.mint_id_at_db_now().await;

    for (command, body) in WORKFLOW_COMMANDS {
        let path = format!("/api/workflows/{id}/commands/{command}");

        let (status, answer) = post(&handler, &path, body).await;

        assert_eq!(status, StatusCode::NOT_FOUND, "{command}: {answer}");
        assert!(
            answer["code"] == "RUN_NOT_FOUND" || answer["code"] == "RUN_NOT_FOUND_MAY_STILL_COMMIT",
            "{command}: {answer}"
        );
    }
}

#[tokio::test]
async fn a_queue_pause_and_resume_answer_each_state_of_the_queue() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let command_id = fx.mint_id_at_db_now().await;
    let repeated = format!(r#"{{"reason":"stop","command_id":"{command_id}"}}"#);
    let path = |command: &str| format!("/api/queues/default/{command}");

    let (resume_idle, resume_idle_body) =
        post(&handler, &path("resume"), r#"{"reason":"idle"}"#).await;
    let (pause, pause_body) = post(&handler, &path("pause"), &repeated).await;
    let (repeat, repeat_body) = post(&handler, &path("pause"), &repeated).await;
    let (again, again_body) = post(&handler, &path("pause"), r#"{"reason":"again"}"#).await;
    let (listed, queues) = super::db_tests::get(&handler, "/api/queues").await;
    let (resume, resume_body) = post(&handler, &path("resume"), r#"{"reason":"go"}"#).await;

    assert_eq!(resume_idle, StatusCode::OK, "{resume_idle_body}");
    assert_eq!(resume_idle_body["outcome"], "ALREADY_IN_TARGET_STATE");
    assert_eq!(pause, StatusCode::OK, "{pause_body}");
    assert_eq!(pause_body["outcome"], "APPLIED");
    assert_eq!(repeat_body["outcome"], "ALREADY_APPLIED", "{repeat}");
    assert_eq!(again_body["outcome"], "ALREADY_IN_TARGET_STATE", "{again}");
    assert_eq!(listed, StatusCode::OK);
    assert_eq!(queues[0]["queue_name"], "default", "{queues}");
    assert_eq!(resume, StatusCode::OK, "{resume_body}");
    assert_eq!(resume_body["outcome"], "APPLIED");
}

#[tokio::test]
async fn a_command_id_that_another_command_used_answers_409_on_each_command() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let first = super::db_tests::send_plain_task(&fx).await;
    let second = super::db_tests::send_plain_task(&fx).await;
    let used = fx.mint_id_at_db_now().await;
    let cancel =
        format!(r#"{{"reason":"stop","command_id":"{used}","scope":"ONLY_IF_NOT_RUNNING"}}"#);
    let plain = format!(r#"{{"reason":"stop","command_id":"{used}"}}"#);
    let (status, answer) = post(&handler, &format!("/api/tasks/{first}/cancel"), &cancel).await;
    assert_eq!(status, StatusCode::OK, "{answer}");

    for (path, body) in [
        (format!("/api/tasks/{second}/cancel"), &cancel),
        ("/api/queues/default/pause".to_owned(), &plain),
        (format!("/api/workers/{}/drain", fx.ids.worker_id), &plain),
    ] {
        let (status, answer) = post(&handler, &path, body).await;

        assert_eq!(status, StatusCode::CONFLICT, "{path}: {answer}");
        assert_eq!(answer["code"], "COMMAND_ID_REUSED", "{path}: {answer}");
    }
}

/// The commands of `fx` that a swept record can lose, each with its path and
/// the text of the fields that its body has besides the reason and the id.
async fn commands_on(fx: &TaskSendFixture) -> [(String, &'static str); 3] {
    let run = super::db_tests::send_plain_task(fx).await;
    [
        (
            format!("/api/tasks/{run}/cancel"),
            r#","scope":"ONLY_IF_NOT_RUNNING""#,
        ),
        ("/api/queues/default/pause".to_owned(), ""),
        (format!("/api/workers/{}/drain", fx.ids.worker_id), ""),
    ]
}

#[tokio::test]
async fn a_repeat_of_a_command_whose_record_retention_deleted_answers_409() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let commands = commands_on(&fx).await;
    sweep_operator_commands(fx.pool.url()).await;

    for (path, fields) in commands {
        let command_id = fx.mint_id_at_db_now().await;
        let body = format!(r#"{{"reason":"stop","command_id":"{command_id}"{fields}}}"#);

        let (status, answer) = post(&handler, &path, &body).await;

        assert_eq!(answer["code"], "OUTCOME_UNKNOWABLE", "{path}: {answer}");
        assert_eq!(status, StatusCode::CONFLICT, "{path}: {answer}");
    }
}

#[tokio::test]
async fn a_new_command_from_a_clock_behind_the_deleted_records_is_no_lost_record() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let commands = commands_on(&fx).await;
    sweep_operator_commands(fx.pool.url()).await;

    for (path, fields) in commands {
        let body = format!(r#"{{"reason":"stop"{fields}}}"#);

        let (status, answer) = post(&handler, &path, &body).await;

        assert_eq!(answer["code"], "UNEXPECTED_REFUSAL", "{path}: {answer}");
        assert_eq!(
            status,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{path}: {answer}"
        );
    }
}

#[tokio::test]
async fn a_repeat_of_a_workflow_command_whose_record_retention_deleted_answers_409() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
    use perennial_core_store::history::identity::uuid7::mint_workflow_id;

    let h = GraphTestHarness::default_harness().await;
    let handler = handler_on(h.db.url());
    let run = h.start_graph("wf.main", 1, b"{}").await;
    sweep_operator_commands(h.db.url()).await;

    for (command, body) in WORKFLOW_COMMANDS {
        let command_id = mint_workflow_id().expect("a command id");
        let with_id = body.replacen('{', &format!(r#"{{"command_id":"{command_id}","#), 1);

        let (status, answer) = post(
            &handler,
            &format!("/api/workflows/{run}/commands/{command}"),
            &with_id,
        )
        .await;

        assert_eq!(answer["code"], "OUTCOME_UNKNOWABLE", "{command}: {answer}");
        assert_eq!(status, StatusCode::CONFLICT, "{command}: {answer}");
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_queue_and_a_schedule_that_are_not_registered_answer_404() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    for (path, code) in [
        ("/api/queues/nowhere/pause", "QUEUE_NOT_REGISTERED"),
        ("/api/queues/nowhere/resume", "QUEUE_NOT_REGISTERED"),
        ("/api/schedules/nowhere/pause", "SCHEDULE_NOT_REGISTERED"),
        ("/api/schedules/nowhere/resume", "SCHEDULE_NOT_REGISTERED"),
    ] {
        let (status, body) = post(&handler, path, r#"{"reason":"stop"}"#).await;

        assert_eq!(status, StatusCode::NOT_FOUND, "{path}: {body}");
        assert_eq!(body["code"], code, "{path}");
    }
}

// ---- a call that meets a defect or a refusal ----

/// What a scripted call does.
#[derive(Clone)]
enum Script {
    Refuses(RefusalKind),
    MeetsDefect(DefectCause),
}

/// A call that answers its script, whatever the request.
#[derive(Clone)]
struct ScriptedCall(Script);

impl perennial_core_model::core::operation_form::sealed::Sealed for ScriptedCall {}

impl CoreOperation for ScriptedCall {
    const CALL: CallName = CallName::PauseQueue;
    const REFUSALS: &'static [RefusalCode] =
        command_refusals!(INFRASTRUCTURE_CODES; RunNotFound, CommandIdReused);
    type Answer = ();

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, _on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, ()> {
        Box::pin(async move {
            Err(match self.0 {
                Script::Refuses(kind) => Failure::Refused {
                    kind,
                    detail: RefusalDetail::new("scripted"),
                    target: None,
                },
                Script::MeetsDefect(cause) => Failure::Defect(PerennialDefect {
                    subject: DefectSubject::Component(CoreComponent::Dispatch),
                    cause,
                }),
            })
        })
    }
}

#[tokio::test]
async fn a_refusal_of_a_call_is_its_status_and_code() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let database = perennial_core_store::test_support::installed_database().await;
    let state = state_on(database.url());

    let error = state
        .run(ScriptedCall(Script::Refuses(RefusalKind::RunNotFound)))
        .await
        .expect_err("the call refuses");

    assert_eq!(error.status(), StatusCode::NOT_FOUND);
    assert_eq!(error.code(), ApiCode::RunNotFound);
}

#[tokio::test]
async fn a_stored_row_that_does_not_decode_in_a_call_answers_500() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let database = perennial_core_store::test_support::installed_database().await;
    let state = state_on(database.url());
    let corrupt = DefectCause::StoredValueCorrupt {
        what: StoredWhat::RowShape,
    };

    let error = state
        .run(ScriptedCall(Script::MeetsDefect(corrupt)))
        .await
        .expect_err("the call meets a defect that the web answers");

    assert_eq!(error.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(error.code(), ApiCode::StoredRowRefused);
}

#[tokio::test]
async fn a_command_id_that_the_database_holds_for_another_command_answers_409() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let database = perennial_core_store::test_support::installed_database().await;
    let state = state_on(database.url());

    let error = state
        .run(ScriptedCall(Script::Refuses(RefusalKind::CommandIdReused)))
        .await
        .expect_err("the call refuses");

    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(error.code(), ApiCode::CommandIdReused);
}

#[tokio::test]
async fn a_defect_that_the_web_does_not_answer_unwinds_to_the_host() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let database = perennial_core_store::test_support::installed_database().await;
    let state = state_on(database.url());

    let unwound = std::panic::AssertUnwindSafe(state.run(ScriptedCall(Script::MeetsDefect(
        DefectCause::ClientUsedAfterClose,
    ))))
    .catch_unwind()
    .await;

    let payload = unwound.expect_err("the defect is not an answer");
    let defect = payload
        .downcast::<PerennialDefect>()
        .expect("the payload is the defect itself");
    assert_eq!(defect.cause, DefectCause::ClientUsedAfterClose);
}

#[tokio::test]
async fn a_handler_serves_through_a_client_that_it_shares_with_the_app() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let client = Arc::new(client_on(fx.pool.url()));
    let handler = WebHandler::from_client(Arc::clone(&client), ServedHosts::Every, true);
    let (path, body) = ACTION_ROUTES[2];

    let (status, answer) = post(&handler, path, body).await;
    let closed = client.close().await;

    assert_eq!(status, StatusCode::OK, "{answer}");
    assert!(
        matches!(closed, crate::client::CloseOutcome::Closed { .. }),
        "the web call connected the client: {closed:?}"
    );
}

#[tokio::test]
async fn a_refused_command_statement_answers_by_its_sqlstate_class() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    use perennial_core_db::db::{RefusalCause, StatementFailure};
    use perennial_core_operations::client_calls::refusal_of::database::database_failure;
    use perennial_core_operations::operations::{CallSite, StatementAccess};

    let database = perennial_core_store::test_support::installed_database().await;
    let state = state_with_one_try(database.url());
    for call in [
        CallName::CancelRun,
        CallName::PauseWorkflowRun,
        CallName::ResumeWorkflowRun,
    ] {
        let site = CallSite {
            call,
            access: StatementAccess::Writes,
            lost_reply: LostReplyRepair::CallAgain,
        };
        for (sqlstate, expected_status, expected_code) in [
            (
                "40001",
                StatusCode::SERVICE_UNAVAILABLE,
                ApiCode::DatabaseUnavailable,
            ),
            (
                "55P03",
                StatusCode::SERVICE_UNAVAILABLE,
                ApiCode::DatabaseUnavailable,
            ),
            (
                "57014",
                StatusCode::SERVICE_UNAVAILABLE,
                ApiCode::DatabaseUnavailable,
            ),
            (
                "42501",
                StatusCode::INTERNAL_SERVER_ERROR,
                ApiCode::ReadFailed,
            ),
            (
                "42P01",
                StatusCode::CONFLICT,
                ApiCode::DatabaseSchemaObjectMissing,
            ),
            (
                "53100",
                StatusCode::INTERNAL_SERVER_ERROR,
                ApiCode::ReadFailed,
            ),
            (
                "25006",
                StatusCode::INTERNAL_SERVER_ERROR,
                ApiCode::ReadFailed,
            ),
            (
                "XX000",
                StatusCode::SERVICE_UNAVAILABLE,
                ApiCode::DatabaseUnavailable,
            ),
            (
                "XX001",
                StatusCode::INTERNAL_SERVER_ERROR,
                ApiCode::ReadFailed,
            ),
            (
                "XX002",
                StatusCode::INTERNAL_SERVER_ERROR,
                ApiCode::ReadFailed,
            ),
        ] {
            let server = perennial_core_db::db_test_support::errors::raised_server_error(
                sqlstate,
                "test refusal",
            )
            .await;
            let failure = database_failure(
                &StatementFailure::StatementRefused {
                    statement: "web_command",
                    cause: RefusalCause::Server(Box::new(server)),
                },
                &site,
            );
            let Failure::Refused { kind, .. } = failure else {
                panic!("{call:?} {sqlstate}: expected a refusal, got {failure:?}");
            };
            let error = state
                .run(ScriptedCall(Script::Refuses(kind)))
                .await
                .expect_err("the scripted refusal");
            assert_eq!(error.status(), expected_status, "{call:?} {sqlstate}");
            assert_eq!(error.code(), expected_code, "{call:?} {sqlstate}");
        }
        for sqlstate in ["23514", "22023"] {
            let server = perennial_core_db::db_test_support::errors::raised_server_error(
                sqlstate,
                "test defect",
            )
            .await;
            let failure = database_failure(
                &StatementFailure::StatementRefused {
                    statement: "web_command",
                    cause: RefusalCause::Server(Box::new(server)),
                },
                &site,
            );
            let Failure::Defect(defect) = failure else {
                panic!("{call:?} {sqlstate}: expected a defect, got {failure:?}");
            };
            let unwound = std::panic::AssertUnwindSafe(
                state.run(ScriptedCall(Script::MeetsDefect(defect.cause))),
            )
            .catch_unwind()
            .await;
            let payload = unwound.expect_err("an unrecognized SQLSTATE unwinds");
            let raised = payload
                .downcast::<PerennialDefect>()
                .expect("the payload is the defect");
            assert!(
                matches!(raised.cause, DefectCause::UnrecognizedSqlState { .. }),
                "{call:?} {sqlstate}: {raised:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_task_cancel_diagnoses_running_ended_and_workflow_step_runs() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
    use perennial_core_store::test_support::sql;
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
    };

    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    // Running task with ONLY_IF_NOT_RUNNING answers 409 and keeps running.
    let running = super::db_tests::send_plain_task(&fx).await;
    sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1",
    )
    .bind(running)
    .bind(fx.ids.worker_id)
    .execute(&fx.pool)
    .await
    .expect("mark the task begun");
    let (status, body) = post(
        &handler,
        &format!("/api/tasks/{running}/cancel"),
        r#"{"reason":"stop","scope":"ONLY_IF_NOT_RUNNING"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "CANCEL_REFUSED_TASK_RUNNING", "{body}");
    let live_state: i16 = sql::query_scalar(
        "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(running)
    .fetch_one(&fx.pool)
    .await
    .expect("the task stays live");
    assert_eq!(live_state, 3);

    // Live and ended workflow step tasks answer 409 TASK_RUN_IS_STEP_OF_WORKFLOW_RUN.
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.echo"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let wf_live = h.start_graph("wf.main", 1, b"{}").await;
    let _dispatched = h.pump_one_wake_up(None).await;
    let wf_client = perennial_core_store::test_support::connect(h.db.url()).await;
    let step_live: uuid::Uuid = sql::query_scalar(
        "SELECT task_run_id FROM perennial.perennial_attempt_queue WHERE workflow_run_id = $1",
    )
    .bind(wf_live)
    .fetch_one(&wf_client)
    .await
    .expect("the live step task");
    let wf_handler = handler_on(h.db.url());
    let (live_status, live_body) = post(
        &wf_handler,
        &format!("/api/tasks/{step_live}/cancel"),
        r#"{"reason":"stop","scope":"STOP_IF_RUNNING"}"#,
    )
    .await;
    assert_eq!(live_status, StatusCode::CONFLICT, "{live_body}");
    assert_eq!(live_body["code"], "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN");
    let still_waiting: i16 = sql::query_scalar(
        "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(step_live)
    .fetch_one(&wf_client)
    .await
    .expect("the step stays waiting");
    assert_eq!(still_waiting, 1);

    h.drive_until_quiescent(None, 20).await;
    let (ended_status, ended_body) = post(
        &wf_handler,
        &format!("/api/tasks/{step_live}/cancel"),
        r#"{"reason":"stop","scope":"STOP_IF_RUNNING"}"#,
    )
    .await;
    assert_eq!(ended_status, StatusCode::CONFLICT, "{ended_body}");
    assert_eq!(ended_body["code"], "RUN_ALREADY_ENDED");
    h.teardown().await;
}

#[tokio::test]
async fn workflow_commands_answer_applied_already_applied_already_in_target_state_and_ended_conflict(
) {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
    use perennial_core_store::history::identity::uuid7::mint_workflow_id;
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
    };

    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.echo"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let handler = handler_on(h.db.url());

    // Pause -> APPLIED, repeat same command_id -> ALREADY_APPLIED, new id -> ALREADY_IN_TARGET_STATE,
    // resume -> APPLIED, resume again -> ALREADY_IN_TARGET_STATE, cancel -> APPLIED.
    let active = h.start_graph("wf.main", 1, b"{}").await;
    let pause_cmd = mint_workflow_id().expect("command id");
    let pause_body = format!(r#"{{"reason":"hold","command_id":"{pause_cmd}"}}"#);
    let pause_path = format!("/api/workflows/{active}/commands/pause");
    let resume_path = format!("/api/workflows/{active}/commands/resume");
    let cancel_path = format!("/api/workflows/{active}/commands/cancel");

    let (s1, b1) = post(&handler, &pause_path, &pause_body).await;
    assert_eq!(
        (s1, b1["outcome"].as_str()),
        (StatusCode::OK, Some("APPLIED")),
        "{b1}"
    );
    let (s2, b2) = post(&handler, &pause_path, &pause_body).await;
    assert_eq!(
        (s2, b2["outcome"].as_str()),
        (StatusCode::OK, Some("ALREADY_APPLIED")),
        "{b2}"
    );
    let (s3, b3) = post(&handler, &pause_path, r#"{"reason":"hold again"}"#).await;
    assert_eq!(
        (s3, b3["outcome"].as_str()),
        (StatusCode::OK, Some("ALREADY_IN_TARGET_STATE")),
        "{b3}"
    );
    let (s4, b4) = post(&handler, &resume_path, r#"{"reason":"go"}"#).await;
    assert_eq!(
        (s4, b4["outcome"].as_str()),
        (StatusCode::OK, Some("APPLIED")),
        "{b4}"
    );
    let (s5, b5) = post(&handler, &resume_path, r#"{"reason":"go again"}"#).await;
    assert_eq!(
        (s5, b5["outcome"].as_str()),
        (StatusCode::OK, Some("ALREADY_IN_TARGET_STATE")),
        "{b5}"
    );
    let (s6, b6) = post(
        &handler,
        &cancel_path,
        r#"{"reason":"stop","running_steps":"LET_RUNNING_STEPS_FINISH"}"#,
    )
    .await;
    assert_eq!(
        (s6, b6["outcome"].as_str()),
        (StatusCode::OK, Some("APPLIED")),
        "{b6}"
    );

    // Ended workflow refuses pause, resume and cancel with 409 RUN_ALREADY_ENDED.
    let completed = h.start_graph("wf.main", 1, b"{}").await;
    h.drive_until_quiescent(None, 20).await;
    for (command, body) in [
        ("pause", r#"{"reason":"stop"}"#),
        ("resume", r#"{"reason":"stop"}"#),
        (
            "cancel",
            r#"{"reason":"stop","running_steps":"LET_RUNNING_STEPS_FINISH"}"#,
        ),
    ] {
        let (status, answer) = post(
            &handler,
            &format!("/api/workflows/{completed}/commands/{command}"),
            body,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{command}: {answer}");
        assert_eq!(answer["code"], "RUN_ALREADY_ENDED", "{command}: {answer}");
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_version_move_of_a_graph_run_answers_its_own_conflict_code() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;

    let h = GraphTestHarness::default_harness().await;
    let handler = handler_on(h.db.url());
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let (status, answer) = post(
        &handler,
        &format!("/api/workflows/{run}/commands/move_to_version"),
        r#"{"reason":"the next version","version":2}"#,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{answer}");
    assert_eq!(answer["code"], "VERSION_MOVE_OF_GRAPH_RUN", "{answer}");
    h.teardown().await;
}

#[test]
fn every_refusal_of_every_web_command_maps_to_its_own_status_and_code() {
    use super::refusal_answer::api_error_of_kind;
    use perennial_core_model::catalog::{DeployCode, RunEndKind, WorkflowRunStateCode};
    use perennial_core_model::core::id_texts::QuarantineId;
    use perennial_core_model::refusal::{
        BoundedRunIds, CurrentQuarantine, RegisteredName, RunStateCode, RunsToReconcile,
        WorkflowRunId,
    };
    use perennial_core_operations::operations::{LostCallRecord, LostCallText};

    let wf_id = WorkflowRunId::new(uuid::Uuid::nil());
    let lost = LostCallRecord::new(
        CallName::CancelRun,
        BoundedRunIds::new(vec![]).expect("empty run ids"),
        LostCallText::new("{}".to_owned()).expect("lost call text"),
        perennial_core_operations::operations::LostCallKeying::Unkeyed,
    );
    let cases = [
        (
            RefusalKind::RunNotFound,
            StatusCode::NOT_FOUND,
            ApiCode::RunNotFound,
        ),
        (
            RefusalKind::RunDroppedByRetention,
            StatusCode::NOT_FOUND,
            ApiCode::RunDroppedByRetention,
        ),
        (
            RefusalKind::RunDroppedOutsideRetention,
            StatusCode::NOT_FOUND,
            ApiCode::RunDroppedOutsideRetention,
        ),
        (
            RefusalKind::RunNotFoundMayStillCommit,
            StatusCode::NOT_FOUND,
            ApiCode::RunNotFoundMayStillCommit,
        ),
        (
            RefusalKind::WorkerNotFound,
            StatusCode::NOT_FOUND,
            ApiCode::WorkerNotFound,
        ),
        (
            RefusalKind::RunAlreadyEnded {
                end: RunEndKind::Completed,
                ended_at: chrono::Utc::now(),
            },
            StatusCode::CONFLICT,
            ApiCode::RunAlreadyEnded,
        ),
        (
            RefusalKind::CancelRefusedTaskRunning,
            StatusCode::CONFLICT,
            ApiCode::CancelRefusedTaskRunning,
        ),
        (
            RefusalKind::CommandNotAllowedInState {
                state: RunStateCode::Workflow(WorkflowRunStateCode::Ending),
            },
            StatusCode::CONFLICT,
            ApiCode::CommandNotAllowedInState,
        ),
        (
            RefusalKind::TaskRunIsStepOfWorkflowRun {
                workflow_run: wf_id,
            },
            StatusCode::CONFLICT,
            ApiCode::TaskRunIsStepOfWorkflowRun,
        ),
        (
            RefusalKind::CommandOnOwnRun,
            StatusCode::CONFLICT,
            ApiCode::CommandOnOwnRun,
        ),
        (
            RefusalKind::NotQuarantined,
            StatusCode::CONFLICT,
            ApiCode::NotQuarantined,
        ),
        (
            RefusalKind::QuarantineNotCurrent {
                current: CurrentQuarantine::Quarantine(QuarantineId::from_event_seq(2)),
            },
            StatusCode::CONFLICT,
            ApiCode::QuarantineNotCurrent,
        ),
        (
            RefusalKind::VersionMoveChangesRunLimit,
            StatusCode::CONFLICT,
            ApiCode::VersionMoveChangesRunLimit,
        ),
        (
            RefusalKind::VersionMoveDropsBufferedSignal {
                signal: RegisteredName::new("s".to_owned()).expect("signal name"),
            },
            StatusCode::CONFLICT,
            ApiCode::VersionMoveDropsBufferedSignal,
        ),
        (
            RefusalKind::OutcomeUnknowable {
                run_ids: RunsToReconcile::NoRunExists,
            },
            StatusCode::CONFLICT,
            ApiCode::OutcomeUnknowable,
        ),
        (
            RefusalKind::WorkerAlreadyDeclaredDead {
                dead_at: chrono::Utc::now(),
            },
            StatusCode::CONFLICT,
            ApiCode::WorkerAlreadyDeclaredDead,
        ),
        (
            RefusalKind::ScheduleWasRemoved,
            StatusCode::CONFLICT,
            ApiCode::ScheduleWasRemoved,
        ),
        (
            RefusalKind::OutcomeUnknown {
                why: WhyUnknown::ReplyLost,
                lost_call: lost,
            },
            StatusCode::SERVICE_UNAVAILABLE,
            ApiCode::LostReply,
        ),
        (
            RefusalKind::OutcomeUnknownReadsTheState,
            StatusCode::SERVICE_UNAVAILABLE,
            ApiCode::LostReply,
        ),
        (
            RefusalKind::Deploy(DeployCode::QueueNotRegistered),
            StatusCode::NOT_FOUND,
            ApiCode::QueueNotRegistered,
        ),
        (
            RefusalKind::Deploy(DeployCode::ScheduleNotRegistered),
            StatusCode::NOT_FOUND,
            ApiCode::ScheduleNotRegistered,
        ),
        (
            RefusalKind::Deploy(DeployCode::RunLimitNotRegistered),
            StatusCode::NOT_FOUND,
            ApiCode::RunLimitNotRegistered,
        ),
        (
            RefusalKind::Deploy(DeployCode::WakeUpRouteNotRegistered),
            StatusCode::CONFLICT,
            ApiCode::WakeUpRouteNotRegistered,
        ),
        (
            RefusalKind::Deploy(DeployCode::WorkflowVersionNotRegistered),
            StatusCode::CONFLICT,
            ApiCode::WorkflowVersionNotRegistered,
        ),
    ];
    for (kind, expected_status, expected_code) in cases {
        let answer = api_error_of_kind(&kind, "detail");
        assert_eq!(answer.status(), expected_status, "{kind:?}");
        assert_eq!(answer.code(), expected_code, "{kind:?}");
        assert_ne!(answer.code(), ApiCode::UnexpectedRefusal, "{kind:?}");
    }
}

#[test]
fn the_action_tests_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}
