//! The live suite of the v9 reads that the web UI shows: one test per read,
//! each through the handler on a migrated database. The routes
//! (the event stream, health, the run lists, the holders of a run limit and
//! the worker drain) are tested with their refusals.

use std::time::Duration;

use chrono::Utc;
use uuid::Uuid;

use super::db_tests::{get, handler_on, send_plain_task, BOTH};
use super::feed_stream::StreamLimits;
use super::{AccessGrant, Bytes, Method, RequestParts, StatusCode, Verdict, WebHandler};
use super::{Actions, ServedHosts, WebHandlerConfig, WebUiConfig};
use crate::client::operation_tests::wire_sends_test_support::client_on;
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::output_chunks::cut_output_for_test;
use perennial_core_store::feed::sequencer::{sequence_until_idle, SequenceBatch};
use perennial_core_store::feed::support::{event_of, write_group};
use perennial_core_store::test_support::output_chunks::send_and_begin;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// A window that gives up quickly, so a test of an idle feed waits for
/// seconds, not for the design's 20.
const SHORT_LIMITS: StreamLimits = StreamLimits {
    window_wait: Duration::from_millis(400),
    poll_interval: Duration::from_millis(100),
    windows_maximum: 1,
};

fn handler_with_limits(url: &str, limits: StreamLimits) -> WebHandler {
    WebHandler::with_stream_limits(
        std::sync::Arc::new(client_on(url)),
        WebHandlerConfig {
            hosts: ServedHosts::Every,
            actions: Actions::Enabled,
            ui: WebUiConfig::default(),
            client_version: "test".to_owned(),
        },
        limits,
    )
}

/// A GET whose answer is text, not JSON: its status, its content type and
/// its body.
async fn get_text(handler: &WebHandler, path: &str) -> (StatusCode, String, String) {
    let (path, query) = match path.split_once('?') {
        Some((path, query)) => (path, Some(query.to_owned())),
        None => (path, None),
    };
    let request = RequestParts {
        method: Method::GET,
        path: path.to_owned(),
        raw_query: query,
        intent_header: None,
        content_type: None,
        host: None,
        body: Bytes::new(),
        base_path: String::new(),
    };
    let grant = AccessGrant {
        view: Verdict::Allowed,
        act: Verdict::NotAsked,
    };
    let parts = handler.handle(request, grant).await;
    let content_type = parts
        .headers
        .iter()
        .find(|(name, _)| name == http::header::CONTENT_TYPE)
        .and_then(|(_, value)| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let body = String::from_utf8(parts.body.to_vec()).expect("a text body");
    (parts.status, content_type, body)
}

async fn post_drain(
    handler: &WebHandler,
    worker_id: i32,
    body: &str,
    intent: bool,
) -> (StatusCode, serde_json::Value) {
    let request = RequestParts {
        method: Method::POST,
        path: format!("/api/workers/{worker_id}/drain"),
        raw_query: None,
        intent_header: intent.then(|| super::INTENT_VALUE.to_owned()),
        content_type: Some("application/json".to_owned()),
        host: None,
        body: Bytes::from(body.to_owned()),
        base_path: String::new(),
    };
    let parts = handler.handle(request, BOTH).await;
    let json = serde_json::from_slice(&parts.body).unwrap_or(serde_json::Value::Null);
    (parts.status, json)
}

async fn only_worker_id(fx: &TaskSendFixture) -> i32 {
    sql::query_scalar(
        "SELECT worker_id FROM perennial.perennial_workers ORDER BY worker_id LIMIT 1",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("the fixture's worker")
}

// ---- the reads of phase 1, served on a live database ----

#[tokio::test]
async fn the_task_list_read_lists_a_sent_run_with_its_state() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let id = send_plain_task(&fx).await;

    let (status, body) = get(&handler, "/api/tasks?size=10").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["entries"][0]["task_run_id"],
        perennial_core_model::core::id_texts::TaskRunIdText(id)
            .to_text()
            .expect("the API text")
    );
}

#[tokio::test]
async fn the_task_detail_read_answers_a_sent_run_and_404_for_an_unknown_id() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let id = send_plain_task(&fx).await;

    let (status, detail) = get(&handler, &format!("/api/tasks/{id}")).await;
    let (missing, _) = get(
        &handler,
        &format!("/api/tasks/{}", fx.mint_id_at_db_now().await),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(
        detail["run"]["task_run_id"],
        perennial_core_model::core::id_texts::TaskRunIdText(id)
            .to_text()
            .expect("the API text")
    );
    assert_eq!(missing, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_workflow_list_read_answers_an_empty_page_with_its_filters() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    let (status, body) = get(&handler, "/api/workflows?open_only=true&size=5").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["entries"], serde_json::json!([]));
}

#[tokio::test]
async fn the_workflow_detail_read_answers_404_for_an_unknown_run() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    let (status, body) = get(
        &handler,
        &format!("/api/workflows/{}", fx.mint_id_at_db_now().await),
    )
    .await;

    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

#[tokio::test]
async fn the_quarantine_read_answers_an_empty_page_for_a_reason() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    let (status, body) = get(&handler, "/api/quarantines?reason=SEGMENT_FULL").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["entries"], serde_json::json!([]));
}

#[tokio::test]
async fn the_schedule_read_answers_an_empty_page_for_an_owner() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    let (status, body) = get(&handler, "/api/schedules?owner=DATA").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["entries"], serde_json::json!([]));
}

#[tokio::test]
async fn the_paused_queue_read_answers_no_queue_on_a_fresh_database() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    let (status, body) = get(&handler, "/api/queues").await;

    assert_eq!((status, body), (StatusCode::OK, serde_json::json!([])));
}

// ---- the worker facts and the drain ----

#[tokio::test]
async fn the_worker_read_lists_the_worker_with_its_beat_and_no_snapshot() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    let (status, body) = get(&handler, "/api/workers").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let worker = &body["workers"][0];
    assert_eq!(worker["liveness"]["kind"], "live");
    assert!(worker["last_beat_at"].is_string(), "{body}");
    assert_eq!(worker["snapshot"], serde_json::Value::Null);
    assert!(body["database_time"].is_string());
}

#[tokio::test]
async fn a_drain_marks_the_worker_draining_and_a_repeat_changes_nothing() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let worker_id = only_worker_id(&fx).await;
    let command_id = fx.mint_id_at_db_now().await;
    let body = format!(r#"{{"reason":"rolling restart","command_id":"{command_id}"}}"#);

    let (first, first_body) = post_drain(&handler, worker_id, &body, true).await;
    let (repeat, repeat_body) = post_drain(&handler, worker_id, &body, true).await;
    let (listed, workers) = get(&handler, "/api/workers").await;

    assert_eq!(first, StatusCode::OK, "{first_body}");
    assert_eq!(first_body["outcome"], "APPLIED");
    assert_eq!(repeat, StatusCode::OK, "{repeat_body}");
    assert_eq!(repeat_body["outcome"], "ALREADY_APPLIED");
    assert_eq!(listed, StatusCode::OK);
    assert_eq!(workers["workers"][0]["liveness"]["kind"], "draining");
}

#[tokio::test]
async fn a_second_command_on_a_draining_worker_answers_already_in_target_state() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let worker_id = only_worker_id(&fx).await;
    let _first = post_drain(&handler, worker_id, r#"{"reason":"first"}"#, true).await;

    let (status, body) = post_drain(&handler, worker_id, r#"{"reason":"second"}"#, true).await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "ALREADY_IN_TARGET_STATE");
}

#[tokio::test]
async fn a_drain_of_an_unknown_worker_answers_404_and_without_the_intent_header_403() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let worker_id = only_worker_id(&fx).await;

    let (unknown, unknown_body) =
        post_drain(&handler, worker_id + 1000, r#"{"reason":"gone"}"#, true).await;
    let (no_intent, no_intent_body) =
        post_drain(&handler, worker_id, r#"{"reason":"gone"}"#, false).await;

    assert_eq!(unknown, StatusCode::NOT_FOUND, "{unknown_body}");
    assert_eq!(unknown_body["code"], "WORKER_NOT_FOUND");
    assert_eq!(no_intent, StatusCode::FORBIDDEN, "{no_intent_body}");
    assert_eq!(no_intent_body["code"], "INTENT_HEADER_MISSING");
}

// ---- health ----

#[tokio::test]
async fn the_health_read_answers_every_check_in_order_and_the_schema_passes() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    let (status, body) = get(&handler, "/api/health").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let names: Vec<&str> = body["checks"]
        .as_array()
        .expect("checks")
        .iter()
        .map(|check| check["name"].as_str().expect("a name"))
        .collect();
    assert_eq!(
        names,
        [
            "SCHEMA",
            "FUTURE_ID_RANGES",
            "FEED_READER_LAG",
            "TASK_BODY_MISSING",
            "FEED_SEQUENCER_LAG",
            "PINNED_RANGES",
            "ENDING_RUNS",
            "UNSERVED_ROUTES",
            "APP_DATABASE_RELAYS"
        ]
    );
    assert_eq!(body["checks"][0]["status"], "PASSING", "{body}");
    assert!(body["checks"][0]["detail"].is_string());
}

/// A task run waits and no worker serves its queue, so one check fails. A checker that
/// reads only the status sees it, and the body still has every check.
#[tokio::test]
async fn the_health_read_answers_503_with_its_checks_when_one_fails() {
    let fx = TaskSendFixture::new().await;
    let _waits = send_plain_task(&fx).await;
    let handler = handler_on(fx.pool.url());

    let (status, body) = get(&handler, "/api/health").await;

    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    let failing: Vec<&str> = body["checks"]
        .as_array()
        .expect("checks")
        .iter()
        .filter(|check| check["status"] == "FAILING")
        .map(|check| check["name"].as_str().expect("a name"))
        .collect();
    assert_eq!(failing, ["UNSERVED_ROUTES"], "{body}");
}

#[tokio::test]
async fn a_pending_group_is_counted_by_the_sequencer_check_and_its_first_sight_is_a_wait_of_zero() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    write_group(
        &client,
        &[event_of(
            FeedEventKind::TaskRunSent,
            Uuid::nil(),
            Utc::now(),
        )],
    )
    .await;

    let (_, first) = get(&handler, "/api/health").await;

    let sequencer = &first["checks"][4];
    assert_eq!(sequencer["name"], "FEED_SEQUENCER_LAG");
    assert_eq!(
        sequencer["status"], "PASSING",
        "a first sight waits 0: {first}"
    );
    assert!(
        sequencer["detail"]
            .as_str()
            .expect("detail")
            .contains("1 groups are pending"),
        "{first}"
    );
}

// ---- the run lists ----

#[tokio::test]
async fn every_run_list_answers_a_page_with_the_feed_position() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let id = fx.mint_id_at_db_now().await;
    let lists = [
        "list=OPEN_TASK_RUNS".to_owned(),
        "list=OPEN_TASK_RUNS&state=CLAIMED,RUNNING".to_owned(),
        "list=ENDED_TASK_RUNS&end=FAILED".to_owned(),
        "list=OPEN_WORKFLOW_RUNS&state=ACTIVE".to_owned(),
        "list=ENDED_WORKFLOW_RUNS&children=LEFT_OUT".to_owned(),
        "list=QUARANTINED_WORKFLOW_RUNS".to_owned(),
        format!("list=CHILDREN_OF&of={id}"),
        format!("list=STEPS_OF&of={id}"),
        format!("list=RERUNS_OF&of={id}&of_kind=TASK_RUN"),
    ];

    for list in lists {
        let (status, body) = get(&handler, &format!("/api/runs?{list}")).await;
        assert_eq!(status, StatusCode::OK, "{list}: {body}");
        assert!(body["position"].is_string(), "{list}: {body}");
    }
}

#[tokio::test]
async fn the_task_run_list_shows_a_sent_run_by_its_name_and_state() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let id = send_plain_task(&fx).await;

    let (status, body) = get(
        &handler,
        "/api/runs?list=OPEN_TASK_RUNS&task_name=plain_task",
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let run = &body["entries"][0];
    assert_eq!(
        run["run_id"],
        perennial_core_model::core::id_texts::TaskRunIdText(id)
            .to_text()
            .expect("the API text")
    );
    assert_eq!(run["kind"], "TASK_RUN");
    assert_eq!(run["name"], "plain_task");
    assert_eq!(run["state"], "WAITING");
}

#[tokio::test]
async fn a_run_list_refuses_a_parameter_of_another_list_and_a_cursor_of_another_list() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let _id = send_plain_task(&fx).await;

    let (foreign, foreign_body) = get(&handler, "/api/runs?list=OPEN_TASK_RUNS&end=FAILED").await;
    let (no_list, _) = get(&handler, "/api/runs").await;
    let (bad_cursor, _) = get(&handler, "/api/runs?list=OPEN_TASK_RUNS&after=nonsense").await;

    assert_eq!(foreign, StatusCode::BAD_REQUEST, "{foreign_body}");
    assert_eq!(foreign_body["code"], "INVALID_INPUT");
    assert_eq!(no_list, StatusCode::BAD_REQUEST);
    assert_eq!(bad_cursor, StatusCode::BAD_REQUEST);
}

// ---- run limits ----

#[tokio::test]
async fn the_run_limit_read_lists_the_limits_and_their_holders_page_is_empty() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let (_, limits) = get(&handler, "/api/run-limits?size=1").await;
    let name = limits["entries"][0]["name"]
        .as_str()
        .expect("a limit")
        .to_owned();

    let (status, holders) = get(
        &handler,
        &format!("/api/run-limits/{name}/runs?role=HOLDS_PLACE&key=EVERY_KEY"),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{holders}");
    assert_eq!(holders["entries"], serde_json::json!([]));
    assert!(holders["position"].is_string());
}

#[tokio::test]
async fn the_holders_of_an_unknown_limit_answer_404_and_a_bad_key_400() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    let (unknown, unknown_body) = get(&handler, "/api/run-limits/no_such_limit/runs").await;
    let (bad_key, _) = get(&handler, "/api/run-limits/no_such_limit/runs?key=SOME").await;

    assert_eq!(unknown, StatusCode::NOT_FOUND, "{unknown_body}");
    assert_eq!(unknown_body["code"], "RUN_LIMIT_NOT_REGISTERED");
    assert_eq!(bad_key, StatusCode::BAD_REQUEST);
}

/// Sends one task of the limit `wait_per_field`, keyed by the canonical
/// bytes `field_bytes` of its `tenant` field.
async fn send_keyed_task(fx: &TaskSendFixture, field_bytes: &[u8], tag: &str) -> Uuid {
    use perennial_core_store::broker::enqueue_task::{
        send_task, NoticeDrain, SendItemOutcome, SendMode,
    };
    use perennial_core_store::history::enqueue::{
        prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem,
    };
    let mut item = TaskSendItem::new(
        "wait_per_field_task",
        fx.period_14d_class,
        format!(r#"{{"tag":"{tag}"}}"#).into_bytes(),
    );
    item.declared_run_limit = Some(DeclaredRunLimitBinding::input_field(
        "wait_per_field",
        "tenant",
        field_bytes,
    ));
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let answer = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send");
    match answer.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

#[tokio::test]
async fn the_holders_of_a_keyed_limit_are_read_by_the_value_of_its_input_field() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let acme = send_keyed_task(&fx, br#""acme""#, "a1").await;
    send_keyed_task(&fx, br#""globex""#, "g1").await;
    let number = send_keyed_task(&fx, b"42", "n1").await;

    let (text_status, text) = get(
        &handler,
        "/api/run-limits/wait_per_field/runs?key=INPUT_VALUE&value_text=acme",
    )
    .await;
    let (int_status, int) = get(
        &handler,
        "/api/run-limits/wait_per_field/runs?key=INPUT_VALUE&value_int=42",
    )
    .await;
    let (absent_status, absent) = get(
        &handler,
        "/api/run-limits/wait_per_field/runs?key=INPUT_VALUE&value_text=initech",
    )
    .await;

    assert_eq!(text_status, StatusCode::OK, "{text}");
    assert_eq!(text["entries"].as_array().map(Vec::len), Some(1), "{text}");
    assert_eq!(
        text["entries"][0]["run"]["run_id"],
        perennial_core_model::core::id_texts::TaskRunIdText(acme)
            .to_text()
            .expect("the API text"),
        "{text}"
    );
    let standing = &text["entries"][0]["standing"];
    assert_eq!(standing["kind"], "holds_place", "{text}");
    assert!(standing["taken_at"].is_string(), "{text}");
    assert_eq!(int_status, StatusCode::OK, "{int}");
    assert_eq!(
        int["entries"][0]["run"]["run_id"],
        perennial_core_model::core::id_texts::TaskRunIdText(number)
            .to_text()
            .expect("the API text"),
        "{int}"
    );
    assert_eq!(absent_status, StatusCode::OK, "{absent}");
    assert_eq!(absent["entries"], serde_json::json!([]));
}

#[tokio::test]
async fn an_input_value_key_that_names_no_key_is_refused() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let base = "/api/run-limits/wait_per_field/runs?key=INPUT_VALUE";

    let (no_value, _) = get(&handler, base).await;
    let (both, _) = get(&handler, &format!("{base}&value_text=acme&value_int=1")).await;
    let (not_a_number, _) = get(&handler, &format!("{base}&value_int=forty")).await;
    let (stray, _) = get(
        &handler,
        "/api/run-limits/wait_per_field/runs?key=EVERY_KEY&value_text=acme",
    )
    .await;
    let (no_field, no_field_body) = get(
        &handler,
        "/api/run-limits/wait_whole/runs?key=INPUT_VALUE&value_text=acme",
    )
    .await;
    let (unknown, _) = get(
        &handler,
        "/api/run-limits/no_such_limit/runs?key=INPUT_VALUE&value_int=1",
    )
    .await;

    for refused in [no_value, both, not_a_number, stray, no_field] {
        assert_eq!(refused, StatusCode::BAD_REQUEST);
    }
    assert_eq!(no_field_body["code"], "RUN_LIMIT_HAS_NO_KEY_FIELD");
    assert_eq!(unknown, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_key_that_does_not_fit_the_scope_of_a_limit_answers_its_own_code() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let run = Uuid::from_u128(7);

    let (value_status, value_body) = get(
        &handler,
        "/api/run-limits/wait_per_creating_run/runs?key=INPUT_VALUE&value_int=1",
    )
    .await;
    let (run_status, run_body) = get(
        &handler,
        &format!("/api/run-limits/wait_whole/runs?key=CREATING_RUN&creating_run={run}"),
    )
    .await;
    let (no_run_status, no_run_body) = get(
        &handler,
        "/api/run-limits/wait_per_field/runs?key=CREATED_BY_NO_RUN",
    )
    .await;
    let (every_status, every_body) = get(
        &handler,
        "/api/run-limits/wait_per_creating_run/runs?key=EVERY_KEY",
    )
    .await;

    assert_eq!(value_status, StatusCode::BAD_REQUEST, "{value_body}");
    assert_eq!(value_body["code"], "RUN_LIMIT_HAS_NO_KEY_FIELD");
    assert_eq!(run_status, StatusCode::BAD_REQUEST, "{run_body}");
    assert_eq!(run_body["code"], "RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN");
    assert_eq!(no_run_status, StatusCode::BAD_REQUEST, "{no_run_body}");
    assert_eq!(no_run_body["code"], "RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN");
    assert_eq!(every_status, StatusCode::OK, "{every_body}");
}

#[tokio::test]
async fn the_key_whole_limit_is_refused_as_an_unknown_key_on_a_limit_of_every_scope() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    for limit in ["wait_whole", "wait_per_field", "wait_per_creating_run"] {
        let (status, body) = get(
            &handler,
            &format!("/api/run-limits/{limit}/runs?key=WHOLE_LIMIT"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{limit}: {body}");
        assert_eq!(body["code"], "QUERY_VALUE_NOT_ACCEPTED", "{limit}: {body}");
    }
}

// ---- the event stream ----

fn text_event_names(body: &str) -> Vec<&str> {
    body.lines()
        .filter_map(|line| line.strip_prefix("event: "))
        .collect()
}

#[tokio::test]
async fn a_stream_with_no_position_answers_the_current_position_at_once() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    let (status, content_type, body) = get_text(&handler, "/api/events").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        content_type.starts_with("text/event-stream"),
        "{content_type}"
    );
    assert_eq!(text_event_names(&body), ["position"], "{body}");
    assert!(body.starts_with("retry: 100\n"), "{body}");
}

#[tokio::test]
async fn a_stream_window_carries_the_group_that_the_sequencer_moved_after_its_position() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let (_, _, start) = get_text(&handler, "/api/events").await;
    let position = start
        .lines()
        .find_map(|line| line.strip_prefix("id: "))
        .expect("an id")
        .to_owned();
    let subject = Uuid::new_v4();
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    write_group(
        &client,
        &[event_of(FeedEventKind::TaskRunSent, subject, Utc::now())],
    )
    .await;
    let moved = sequence_until_idle(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("sequence");
    assert_eq!(moved.groups_moved, 1);

    let (status, _, body) = get_text(&handler, &format!("/api/events?after={position}")).await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(text_event_names(&body), ["group"], "{body}");
    let data = body
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .expect("data");
    let group: serde_json::Value = serde_json::from_str(data).expect("json");
    assert_eq!(group["events"][0]["kind"], "TASK_RUN_SENT");
    assert_eq!(
        body.lines().find_map(|line| line.strip_prefix("id: ")),
        group["position"].as_str(),
        "the id of a frame is the position of its last event"
    );
    assert_eq!(
        group["events"][0]["subject"],
        super::time_text::task_run_text(subject).expect("a task run id")
    );
    assert!(
        !data.contains("reason"),
        "a stream carries no reason text: {data}"
    );
}

/// The `id:` lines of a stream body, in order.
fn stream_ids(body: &str) -> Vec<&str> {
    body.lines()
        .filter_map(|line| line.strip_prefix("id: "))
        .collect()
}

/// The events that the `group` frames of a stream body hold, in order.
fn stream_event_count(body: &str) -> usize {
    body.lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(|data| {
            let group: serde_json::Value = serde_json::from_str(data).expect("json");
            group["events"].as_array().map_or(0, Vec::len)
        })
        .sum()
}

#[tokio::test]
async fn a_stream_window_cut_inside_a_group_resumes_at_the_next_event_after_its_last_id() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let (_, _, start) = get_text(&handler, "/api/events").await;
    let position = stream_ids(&start)[0].to_owned();
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    for _ in 0..2 {
        let events: Vec<_> = (0..600)
            .map(|_| event_of(FeedEventKind::TaskRunSent, Uuid::new_v4(), Utc::now()))
            .collect();
        write_group(&client, &events).await;
    }
    let moved = sequence_until_idle(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("sequence");
    assert_eq!(moved.groups_moved, 2);

    let (_, _, first) = get_text(&handler, &format!("/api/events?after={position}")).await;
    assert_eq!(
        stream_event_count(&first),
        1_000,
        "a window holds 1,000 events"
    );
    assert_eq!(text_event_names(&first), ["group", "group"], "{first}");
    let last_id = stream_ids(&first)
        .last()
        .copied()
        .expect("an id")
        .to_owned();
    let (_, _, rest) = get_text(&handler, &format!("/api/events?after={last_id}")).await;
    assert_eq!(
        stream_event_count(&rest),
        200,
        "the next window starts at the event after the last id, inside the group"
    );
    assert_eq!(text_event_names(&rest), ["group"], "{rest}");
}

#[tokio::test]
async fn an_idle_stream_window_ends_with_its_retry_and_no_group() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_with_limits(fx.pool.url(), SHORT_LIMITS);
    let (_, _, start) = get_text(&handler, "/api/events").await;
    let position = start
        .lines()
        .find_map(|line| line.strip_prefix("id: "))
        .expect("an id")
        .to_owned();

    let (status, _, body) = tokio::time::timeout(
        Duration::from_secs(20),
        get_text(&handler, &format!("/api/events?after={position}")),
    )
    .await
    .expect("an idle window ends at its wait limit");

    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.starts_with("retry: 1000\n"), "{body}");
    assert!(text_event_names(&body).is_empty(), "{body}");
}

#[tokio::test]
async fn a_waiting_stream_window_wakes_at_the_feed_doorbell_before_its_poll_interval() {
    let fx = TaskSendFixture::new().await;
    // The poll interval is longer than the window: only the doorbell notice
    // can end the wait before the window ends.
    let limits = StreamLimits {
        window_wait: Duration::from_secs(20),
        poll_interval: Duration::from_secs(3_600),
        windows_maximum: 1,
    };
    let handler = handler_with_limits(fx.pool.url(), limits);
    let (_, _, start) = get_text(&handler, "/api/events").await;
    let position = start
        .lines()
        .find_map(|line| line.strip_prefix("id: "))
        .expect("an id")
        .to_owned();
    let started = std::time::Instant::now();

    let path = format!("/api/events?after={position}");
    let ((status, _, body), ()) = tokio::join!(get_text(&handler, &path), async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
        write_group(
            &client,
            &[event_of(
                FeedEventKind::TaskRunSent,
                Uuid::new_v4(),
                Utc::now(),
            )],
        )
        .await;
        let _moved = sequence_until_idle(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
            .await
            .expect("the sequencer");
        perennial_core_store::test_support::owed_notices::send_every_owed_notice(&fx.pool).await;
    });

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(text_event_names(&body), ["group"], "{body}");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the window woke at the doorbell, not at its poll or at the end of its wait"
    );
}

#[tokio::test]
async fn a_stream_asked_above_the_feed_answers_409_and_a_bad_position_400() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let ahead = perennial_core_model::core::id_texts::FeedPositionText::end_of_group(1_000_000)
        .to_text()
        .expect("a position text");

    let (status, body) = get(&handler, &format!("/api/events?after={ahead}")).await;
    let (bad, _) = get(&handler, "/api/events?after=nonsense").await;

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "FEED_POSITION_AHEAD_OF_READER");
    assert_eq!(bad, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_second_waiting_window_past_the_maximum_answers_503_stream_limit_reached() {
    let fx = TaskSendFixture::new().await;
    let limits = StreamLimits {
        window_wait: Duration::from_secs(3),
        ..SHORT_LIMITS
    };
    let handler = handler_with_limits(fx.pool.url(), limits);
    let (_, _, start) = get_text(&handler, "/api/events").await;
    let position = start
        .lines()
        .find_map(|line| line.strip_prefix("id: "))
        .expect("an id")
        .to_owned();
    let path = format!("/api/events?after={position}");

    let (first, second) = tokio::join!(get_text(&handler, &path), async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        get(&handler, &path).await
    });

    assert_eq!(first.0, StatusCode::OK, "{}", first.2);
    assert_eq!(second.0, StatusCode::SERVICE_UNAVAILABLE, "{}", second.1);
    assert_eq!(second.1["code"], "STREAM_LIMIT_REACHED");
}

#[test]
fn the_routes_of_phase_two_need_the_verdicts_that_the_guards_read() {
    use super::{route_access, AccessNeed};
    let read = |path: &str| route_access(Actions::Enabled, &Method::GET, path).need;
    for path in [
        "/api/health",
        "/api/runs",
        "/api/events",
        "/api/run-limits/per_customer/runs",
    ] {
        assert_eq!(read(path), AccessNeed::View, "{path}");
    }
    assert_eq!(
        route_access(Actions::Enabled, &Method::POST, "/api/workers/3/drain").need,
        AccessNeed::ViewAndAct
    );
    assert_eq!(
        route_access(Actions::Disabled, &Method::POST, "/api/workers/3/drain").need,
        AccessNeed::View
    );
}

/// The output partition of a run is gone and the run is still there: the detail answers the run and
/// its attempt, and only its output says that the partition is gone, with no cause.
#[tokio::test]
async fn the_detail_of_a_run_answers_it_when_its_output_partition_is_gone() {
    let fx = TaskSendFixture::new().await;
    let (run, fence) = send_and_begin(&fx, "web-no-leaf").await;
    let _ = cut_output_for_test(&fx.core, fence, fx.period_14d_class)
        .await
        .expect("the output is cut");
    let leaf: String = sql::query_scalar(
        "SELECT tableoid::regclass::text FROM perennial.perennial_task_run_output \
         WHERE task_run_id = $1",
    )
    .bind(run)
    .fetch_one(&fx.pool)
    .await
    .expect("the partition of the output");
    sql::query(&format!("DROP TABLE {leaf}"))
        .execute(&fx.pool)
        .await
        .expect("the partition is dropped");

    let (status, body) = get(&handler_on(fx.pool.url()), &format!("/api/tasks/{run}")).await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let partition = leaf.trim_start_matches("perennial.");
    let gone = serde_json::json!({"kind": "gone", "partition": partition});
    assert_eq!(body["output"], gone, "{body}");
    assert_eq!(body["attempts"][0]["attempt"], 1, "{body}");
    assert_eq!(body["attempts"][0]["status"]["kind"], "live", "{body}");
}
