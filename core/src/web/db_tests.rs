//! Tests of the web routes on a database: the lists, a task run detail, the
//! schema gate on a database with no schema, and the 503 answer of a database
//! that cannot be reached (and the read that follows its return).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::{
    AccessGrant, Actions, Bytes, Method, RequestParts, ServedHosts, StatusCode, Verdict,
    WebHandler, WebHandlerConfig, WebUiConfig,
};
use crate::client::client_core::tests::empty_definitions;
use crate::client::operation_tests::wire_sends_test_support::{
    client_on, client_with_definitions_and_codec,
};
use perennial_core_model::core::config::app_databases::AppDatabasesManifest;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::fault_proxy::TaskFaultProxy;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::TestDatabase;

/// The longest that one request may take while the database is cut: the
/// pool's own bound for a unit of work, with slack for the retries inside it.
const CUT_DATABASE_REQUEST_BOUND: Duration = Duration::from_secs(45);

pub(super) const ALLOWED: AccessGrant = AccessGrant {
    view: Verdict::Allowed,
    act: Verdict::NotAsked,
};

pub(super) fn handler_on(url: &str) -> WebHandler {
    handler_of(client_on(url))
}

/// A codec whose sealed bytes are no text: it turns the top bit of each byte.
pub(super) struct NoTextCodec;

impl NoTextCodec {
    fn turned(data: &[u8]) -> Vec<u8> {
        data.iter().map(|byte| byte ^ 0x80).collect()
    }
}

impl ValueCodec for NoTextCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        Self::turned(data)
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(Self::turned(data))
    }
}

/// The handler of an app whose values `codec` seals.
pub(super) fn handler_with_codec(url: &str, codec: Arc<dyn ValueCodec>) -> WebHandler {
    let no_app_database =
        AppDatabasesManifest::try_from(BTreeMap::new()).expect("no app database is a valid set");
    handler_of(client_with_definitions_and_codec(
        url,
        no_app_database,
        empty_definitions(),
        codec,
    ))
}

/// The handler of the app of `client`.
pub(super) fn handler_of(client: crate::client::ClientCore) -> WebHandler {
    WebHandler::new(
        Arc::new(client),
        WebHandlerConfig {
            hosts: ServedHosts::Every,
            actions: Actions::Enabled,
            ui: WebUiConfig::default(),
            client_version: "test".to_owned(),
        },
    )
}

pub(super) async fn get(handler: &WebHandler, path: &str) -> (StatusCode, serde_json::Value) {
    get_as(handler, path, ALLOWED).await
}

/// `/api/meta` asks the act verdict too, to report it.
async fn get_meta(handler: &WebHandler) -> (StatusCode, serde_json::Value) {
    let grant = AccessGrant {
        view: Verdict::Allowed,
        act: Verdict::Allowed,
    };
    get_as(handler, "/api/meta", grant).await
}

pub(super) async fn get_as(
    handler: &WebHandler,
    path: &str,
    grant: AccessGrant,
) -> (StatusCode, serde_json::Value) {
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
    let parts = handler.handle(request, grant).await;
    let body = serde_json::from_slice(&parts.body).unwrap_or(serde_json::Value::Null);
    (parts.status, body)
}

pub(super) const BOTH: AccessGrant = AccessGrant {
    view: Verdict::Allowed,
    act: Verdict::Allowed,
};

/// The five action routes, each with a body that the route takes.
pub(super) const ACTION_ROUTES: [(&str, &str); 5] = [
    (
        "/api/tasks/0190a3c0-0000-7000-8000-000000000001/cancel",
        r#"{"reason":"stop","scope":"STOP_IF_RUNNING"}"#,
    ),
    (
        "/api/workflows/0190a3c0-0000-7000-8000-000000000001/commands/pause",
        r#"{"reason":"stop"}"#,
    ),
    ("/api/queues/default/pause", r#"{"reason":"stop"}"#),
    ("/api/schedules/nightly/pause", r#"{"reason":"stop"}"#),
    ("/api/workers/1/drain", r#"{"reason":"stop"}"#),
];

/// A POST of `body` to `path` with the intent header, as a caller who may
/// view and act.
pub(super) async fn post(
    handler: &WebHandler,
    path: &str,
    body: &str,
) -> (StatusCode, serde_json::Value) {
    post_bytes(handler, path, Bytes::from(body.to_owned()), BOTH).await
}

/// A POST of the bytes `body` to `path` with the intent header, as `grant`.
pub(super) async fn post_bytes(
    handler: &WebHandler,
    path: &str,
    body: Bytes,
    grant: AccessGrant,
) -> (StatusCode, serde_json::Value) {
    let request = RequestParts {
        method: Method::POST,
        path: path.to_owned(),
        raw_query: None,
        intent_header: Some(super::INTENT_VALUE.to_owned()),
        content_type: Some("application/json".to_owned()),
        host: None,
        body,
        base_path: String::new(),
    };
    let parts = handler.handle(request, grant).await;
    let body = serde_json::from_slice(&parts.body).unwrap_or(serde_json::Value::Null);
    (parts.status, body)
}

async fn cancel(handler: &WebHandler, id: Uuid) -> (StatusCode, serde_json::Value) {
    post(
        handler,
        &format!("/api/tasks/{id}/cancel"),
        r#"{"reason":"operator stop","scope":"STOP_IF_RUNNING"}"#,
    )
    .await
}

pub(super) async fn send_plain_task(fx: &TaskSendFixture) -> Uuid {
    let item = plain_task_item(fx);
    send_item(fx, &item, &PrepareSendConfig::default()).await
}

fn plain_task_item(fx: &TaskSendFixture) -> TaskSendItem {
    TaskSendItem::new(
        "plain_task",
        fx.period_14d_class,
        b"{\"secret\":1}".to_vec(),
    )
}

async fn send_item(
    fx: &TaskSendFixture,
    item: &TaskSendItem,
    config: &PrepareSendConfig<'_>,
) -> Uuid {
    let prepared = prepare_task_send(item, config).expect("prepare");
    let sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send the task");
    match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

/// The view of a task run does not show its key, and the read of the run
/// decodes it: a key that the codec of the app sealed must not fail the view.
#[tokio::test]
async fn a_task_run_with_a_sealed_key_has_a_detail() {
    let fx = TaskSendFixture::new().await;
    let codec: Arc<dyn ValueCodec> = Arc::new(NoTextCodec);
    let mut item = plain_task_item(&fx);
    item.once = Some(SendOnce {
        key: "order-17".to_owned(),
        keep_micros: None,
    });
    let config = PrepareSendConfig {
        codec: Some(codec.as_ref()),
        ..PrepareSendConfig::default()
    };
    let id = send_item(&fx, &item, &config).await;
    let handler = handler_with_codec(fx.pool.url(), codec);

    let (status, body) = get(&handler, &format!("/api/tasks/{id}")).await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["run"]["task_name"], "plain_task", "{body}");
}

#[tokio::test]
async fn every_list_route_answers_an_empty_page_on_a_migrated_database() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    for path in [
        "/api/tasks",
        "/api/workflows",
        "/api/quarantines",
        "/api/schedules",
    ] {
        let (status, body) = get(&handler, path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert_eq!(body["entries"], serde_json::json!([]), "{path}");
        assert_eq!(body["has_more"], false, "{path}");
    }
    let (status, queues) = get(&handler, "/api/queues").await;
    assert_eq!((status, queues), (StatusCode::OK, serde_json::json!([])));
}

#[tokio::test]
async fn the_registered_run_limits_are_listed_with_their_places_and_the_wait_line() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    let (status, body) = get(&handler, "/api/run-limits?size=3").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let entries = body["entries"].as_array().expect("entries");
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0]["name"], "refuse_delayed");
    assert_eq!(entries[0]["held"], 0);
    assert_eq!(body["has_more"], true);
    let cursor = body["next_cursor"].as_str().expect("a cursor");
    let (next_status, next) =
        get(&handler, &format!("/api/run-limits?size=10&after={cursor}")).await;
    assert_eq!(next_status, StatusCode::OK, "{next}");
    assert_eq!(next["entries"].as_array().expect("entries").len(), 5);
    assert_eq!(next["has_more"], false);
}

#[tokio::test]
async fn a_worker_is_listed_with_its_typed_liveness() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    let (status, body) = get(&handler, "/api/workers").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let workers = body["workers"].as_array().expect("a list of workers");
    assert_eq!(workers.len(), 1, "{body}");
    assert_eq!(workers[0]["liveness"]["kind"], "live");
    assert_eq!(workers[0]["snapshot"], serde_json::Value::Null);
}

#[tokio::test]
async fn a_sent_task_run_is_listed_and_its_detail_shows_a_size_and_no_value() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let id = send_plain_task(&fx).await;
    fx.end_task_run_completed(id, fx.period_14d_class).await;

    let (status, list) = get(&handler, "/api/tasks?size=10&live_only=false").await;
    let (detail_status, detail) = get(&handler, &format!("/api/tasks/{id}")).await;

    assert_eq!(status, StatusCode::OK, "{list}");
    assert_eq!(
        list["entries"][0]["task_run_id"],
        perennial_core_model::core::id_texts::TaskRunIdText(id)
            .to_text()
            .expect("the API text")
    );
    assert_eq!(detail_status, StatusCode::OK, "{detail}");
    let lifecycle = &detail["run"]["lifecycle"];
    assert_eq!(lifecycle["kind"], "ended");
    assert_eq!(lifecycle["outcome"], "COMPLETED");
    assert_eq!(lifecycle["result"]["kind"], "stored");
    let text = detail.to_string();
    assert!(
        !text.contains("secret"),
        "a view carries no user value: {text}"
    );
}

#[tokio::test]
async fn a_task_run_that_was_never_sent_answers_404_with_its_reason() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let id = fx.mint_id_at_db_now().await;

    let (status, body) = get(&handler, &format!("/api/tasks/{id}")).await;

    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(
        body["code"] == "RUN_NOT_FOUND" || body["code"] == "RUN_NOT_FOUND_MAY_STILL_COMMIT",
        "{body}"
    );
}

#[tokio::test]
async fn a_bad_page_request_answers_400_and_names_the_parameter() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());

    let (size_status, size_body) = get(&handler, "/api/tasks?size=5000").await;
    let (cursor_status, cursor_body) = get(&handler, "/api/tasks?after=not-a-cursor").await;
    let (unknown_status, unknown_body) = get(&handler, "/api/tasks?since=1").await;

    for (status, body) in [
        (size_status, size_body),
        (cursor_status, cursor_body),
        (unknown_status, unknown_body),
    ] {
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["code"], "INVALID_INPUT");
    }
}

#[tokio::test]
async fn a_read_on_a_database_with_no_schema_answers_409_and_creates_nothing() {
    let database = TestDatabase::create_empty().await;
    let handler = handler_on(database.url());

    let (status, body) = get(&handler, "/api/tasks").await;
    let (meta_status, meta) = get_meta(&handler).await;

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "DATABASE_SCHEMA_OBJECT_MISSING");
    assert_eq!(meta_status, StatusCode::OK);
    assert_eq!(meta["schema"]["state"], "ABSENT");
    assert_eq!(meta["actions_disabled_reason"], "SCHEMA_INCOMPATIBLE");
    let objects: i64 = database
        .client()
        .query_one(
            "SELECT (SELECT count(*) FROM pg_namespace WHERE nspname = 'perennial') \
                  + (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                      WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast'))",
            &[],
        )
        .await
        .expect("count the objects of the database")
        .get(0);
    assert_eq!(objects, 0, "the web layer ran no DDL");
}

#[tokio::test]
async fn a_cut_database_answers_503_in_bounded_time_and_the_read_after_the_return_answers_200() {
    let fx = TaskSendFixture::new().await;
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let handler = handler_on(&proxy.proxy_url_for(fx.pool.url()));
    let (warm, _) = get(&handler, "/api/tasks").await;
    assert_eq!(warm, StatusCode::OK);

    proxy.cut_connections();
    let started = Instant::now();
    let (cut, cut_body) = get(&handler, "/api/tasks").await;
    let elapsed = started.elapsed();
    proxy.restore_connections();
    let (back, back_body) = get(&handler, "/api/tasks").await;

    assert_eq!(cut, StatusCode::SERVICE_UNAVAILABLE, "{cut_body}");
    assert_eq!(cut_body["code"], "DATABASE_UNAVAILABLE");
    assert!(elapsed < CUT_DATABASE_REQUEST_BOUND, "{elapsed:?}");
    assert_eq!(back, StatusCode::OK, "{back_body}");
}

#[tokio::test]
async fn a_cold_failure_of_the_connect_is_not_kept() {
    let fx = TaskSendFixture::new().await;
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    proxy.cut_connections();
    let handler = handler_on(&proxy.proxy_url_for(fx.pool.url()));

    let (cold, cold_body) = get_meta(&handler).await;
    proxy.restore_connections();
    let (back, back_body) = get_meta(&handler).await;

    assert_eq!(cold, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(cold_body["code"], "DATABASE_UNAVAILABLE");
    assert_eq!(back, StatusCode::OK);
    assert_eq!(back_body["schema"]["state"], "MATCH", "{back_body}");
    let count: i64 = sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
        .fetch_one(&fx.pool)
        .await
        .expect("count");
    assert_eq!(count, 0);
}

#[tokio::test]
async fn cancel_ended_run_returns_409_run_already_ended() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let id = send_plain_task(&fx).await;
    fx.end_task_run_completed(id, fx.period_14d_class).await;

    let (status, body) = cancel(&handler, id).await;

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "RUN_ALREADY_ENDED");
}

#[tokio::test]
async fn concurrent_409() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let id = send_plain_task(&fx).await;

    let (first, second) = tokio::join!(cancel(&handler, id), cancel(&handler, id));

    let mut statuses = [first.0, second.0];
    statuses.sort();
    assert_eq!(
        statuses,
        [StatusCode::OK, StatusCode::CONFLICT],
        "{first:?} {second:?}"
    );
    let refused = if first.0 == StatusCode::CONFLICT {
        &first.1
    } else {
        &second.1
    };
    assert_eq!(refused["code"], "RUN_ALREADY_ENDED");
}

#[tokio::test]
async fn a_handler_of_a_client_serves_the_database_of_the_client_and_reports_its_command_switch() {
    let fx = TaskSendFixture::new().await;
    let client = Arc::new(client_on(fx.pool.url()));
    let (status, queues) = get(
        &WebHandler::from_client(Arc::clone(&client), ServedHosts::Every, false),
        "/api/queues",
    )
    .await;
    assert_eq!((status, queues), (StatusCode::OK, serde_json::json!([])));

    let (status, meta) = get_meta(&WebHandler::from_client(
        Arc::clone(&client),
        ServedHosts::Every,
        false,
    ))
    .await;
    assert_eq!(status, StatusCode::OK, "{meta}");
    assert_eq!(meta["actions"], "DISABLED", "{meta}");
    let (status, meta) = get_meta(&WebHandler::from_client(
        Arc::clone(&client),
        ServedHosts::Every,
        true,
    ))
    .await;
    assert_eq!(status, StatusCode::OK, "{meta}");
    assert_eq!(meta["actions"], "ENABLED", "{meta}");
}
