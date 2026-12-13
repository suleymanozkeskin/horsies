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
use super::{Actions, Bytes, StatusCode, WebHandler, WebUiConfig, MAX_REQUEST_BODY_BYTES};
use crate::client::Connected;
use crate::operations::commands::refusal_sets::{refusal_set, INFRASTRUCTURE_CODES};
use crate::operations::wire::families::sends::test_support::client_on;
use crate::operations::{
    sealed, CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture,
};
use crate::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure, HorsiesDefect, RefusalCode,
    RefusalDetail, RefusalKind, StoredWhat, SubjectTarget,
};
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::test_support::TestDatabase;

/// A URL whose server never answers: nothing listens on port 1.
const UNREACHABLE_URL: &str = "postgresql://horsies@127.0.0.1:1/horsies";

const RUN: &str = "0190a3c0-0000-7000-8000-000000000001";

/// The workflow commands, each with a body that the command takes.
const WORKFLOW_COMMANDS: [(&str, &str); 6] = [
    ("pause", r#"{"reason":"stop"}"#),
    ("resume", r#"{"reason":"stop"}"#),
    (
        "cancel",
        r#"{"reason":"stop","running_steps":"WAITING_OR_CLAIMED_ONLY"}"#,
    ),
    (
        "fail",
        r#"{"reason":"stop","running_steps":"INCLUDE_RUNNING"}"#,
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
        sequencer_watch: Arc::default(),
        fleet: Arc::default(),
    }
}

// ---- the request text ----

#[tokio::test]
async fn an_absent_body_and_malformed_json_answer_400_on_every_action_route() {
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
async fn a_queue_and_a_schedule_that_are_not_registered_answer_404() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    for path in [
        "/api/queues/nowhere/pause",
        "/api/queues/nowhere/resume",
        "/api/schedules/nowhere/pause",
        "/api/schedules/nowhere/resume",
    ] {
        let (status, body) = post(&handler, path, r#"{"reason":"stop"}"#).await;

        assert_eq!(status, StatusCode::NOT_FOUND, "{path}: {body}");
        assert_eq!(body["code"], "OBJECT_NOT_FOUND", "{path}");
    }
}

// ---- a call that meets a defect or a refusal ----

/// What a scripted call does.
enum Script {
    Refuses(RefusalKind),
    MeetsDefect(DefectCause),
}

/// A call that answers its script, whatever the request.
struct ScriptedCall(Script);

impl sealed::Sealed for ScriptedCall {}

impl CoreOperation for ScriptedCall {
    const CALL: CallName = CallName::PauseQueue;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(INFRASTRUCTURE_CODES; RunNotFound);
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
                },
                Script::MeetsDefect(cause) => Failure::Defect(HorsiesDefect {
                    subject: DefectSubject::Component(CoreComponent::Dispatch),
                    cause,
                }),
            })
        })
    }
}

#[tokio::test]
async fn a_refusal_of_a_call_is_its_status_and_code() {
    let database = TestDatabase::create().await;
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
    let database = TestDatabase::create().await;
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
    let database = TestDatabase::create().await;
    let state = state_on(database.url());
    let reused = DefectCause::ContractBroken {
        what: ContractDefect::CommandIdReused,
    };

    let error = state
        .run(ScriptedCall(Script::MeetsDefect(reused)))
        .await
        .expect_err("the call meets a defect that the web answers");

    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(error.code(), ApiCode::CommandIdReused);
}

#[tokio::test]
async fn a_defect_that_the_web_does_not_answer_unwinds_to_the_host() {
    let database = TestDatabase::create().await;
    let state = state_on(database.url());

    let unwound = std::panic::AssertUnwindSafe(state.run(ScriptedCall(Script::MeetsDefect(
        DefectCause::ClientUsedAfterClose,
    ))))
    .catch_unwind()
    .await;

    let payload = unwound.expect_err("the defect is not an answer");
    let defect = payload
        .downcast::<HorsiesDefect>()
        .expect("the payload is the defect itself");
    assert_eq!(defect.cause, DefectCause::ClientUsedAfterClose);
}

#[tokio::test]
async fn a_handler_serves_through_a_client_that_it_shares_with_the_app() {
    let fx = TaskSendFixture::new().await;
    let client = Arc::new(client_on(fx.pool.url()));
    let handler = WebHandler::from_client(Arc::clone(&client), true);
    let (path, body) = ACTION_ROUTES[2];

    let (status, answer) = post(&handler, path, body).await;
    let closed = client.close().await;

    assert_eq!(status, StatusCode::OK, "{answer}");
    assert!(
        matches!(closed, crate::client::CloseOutcome::Closed { .. }),
        "the web call connected the client: {closed:?}"
    );
}
