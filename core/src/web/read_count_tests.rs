//! The statements that each web read sends: one exact count for each read,
//! with little and with more history. A read whose count or bound grows with
//! the history of the database would fail here.
//!
//! The count is of the connections of the client's main pool, after one call
//! has prepared its statements: `BEGIN` and `ROLLBACK` count.

use std::sync::Arc;

use serde_json::{json, Value};

use super::db_tests::{get, send_plain_task};
use super::{Actions, ServedHosts, StatusCode, WebHandler, WebHandlerConfig, WebUiConfig};
use crate::client::operation_tests::wire_sends_test_support::client_on;
use crate::client::{CallForm, ClientCore, ConnectWait};
use perennial_core_durable::durable::DurableContext;
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig,
};
use perennial_core_durable::durable_test_support::run_end::durable_spec;
use perennial_core_model::refusal::SubjectTarget;
use perennial_core_operations::operations::commands::refusal_sets::SERVICE_CODES;
use perennial_core_operations::operations::CallName;
use perennial_core_store::broker::output_chunks::cut_output_for_test;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::test_support::child_exits::insert_incident;
use perennial_core_store::test_support::output_chunks::send_and_begin;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// A handler, and the pools that its reads use.
pub(super) struct CountedWeb {
    pub(super) handler: WebHandler,
    pools: Arc<OpenPools>,
}

impl CountedWeb {
    pub(super) async fn on(url: &str) -> Self {
        let client: Arc<ClientCore> = Arc::new(client_on(url));
        let connected = client
            .calls()
            .connected_for_wire(
                CallName::Health,
                SubjectTarget::NoTarget,
                SERVICE_CODES,
                CallForm::Async,
                ConnectWait::ForConnectBound,
            )
            .await
            .expect("the client connects");
        let pools = connected.open_pools().expect("the pools open");
        let handler = WebHandler::without_due_counts(
            client,
            WebHandlerConfig {
                hosts: ServedHosts::Every,
                actions: Actions::Enabled,
                ui: WebUiConfig::default(),
                client_version: "test".to_owned(),
            },
        );
        Self { handler, pools }
    }

    /// The statements of one `GET path`, after a first one that warms the
    /// connection, with the answer.
    pub(super) async fn count(&self, path: &str) -> (u64, Value) {
        let (warmed, body) = get(&self.handler, path).await;
        assert_eq!(warmed, StatusCode::OK, "{path}: {body}");
        let before = self.pools.main().statements_sent();
        let (status, body) = get(&self.handler, path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        (self.pools.main().statements_sent() - before, body)
    }
}

/// Publishes four times and goes on in a new segment.
fn four_steps_and_a_new_segment(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        for value in [b"1", b"2", b"3", b"4"] {
            ctx.publish("stage", value).await?;
        }
        ctx.new_segment(b"{}".to_vec(), None)
    })
}

/// A run with one ended segment and a run with three: the detail sends the
/// same statements, and it holds no step of an ended segment.
#[tokio::test]
async fn the_detail_of_a_long_run_costs_what_the_detail_of_a_short_run_costs() {
    let spec = durable_spec("dur.long").with_published_value("stage");
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    let run = h.start_graph("dur.long", 1, b"{}").await;
    let web = CountedWeb::on(h.db.url()).await;
    let path = format!("/api/workflows/{run}");
    let turn = || h.durable_turn_of("dur.long", four_steps_and_a_new_segment);

    let _first = turn().await;
    let (one_segment, short) = web.count(&path).await;
    let _second = turn().await;
    let _third = turn().await;
    let (three_segments, long) = web.count(&path).await;

    assert_eq!((one_segment, three_segments), (15, 15));
    assert_eq!((&short["steps"], &long["steps"]), (&json!([]), &json!([])));
    assert_eq!(long["run"]["segment"], 4, "{long}");
    h.teardown().await;
}

/// The worker list: its facts and the clock.
#[tokio::test]
async fn the_worker_list_sends_two_statements_and_measures_the_second() {
    let fx = TaskSendFixture::new().await;
    let web = CountedWeb::on(fx.pool.url()).await;

    let (statements, body) = web.count("/api/workers").await;

    assert_eq!(statements, 2);
    assert_eq!(
        body["workers"][0]["start"],
        json!({"death_span_ms": 30_000, "claim_lease_ms": 60_000, "profile": null}),
        "{body}"
    );
    let round_trip = body["database_round_trip_ms"].as_f64();
    assert!(round_trip.is_some_and(|ms| ms > 0.0), "{body}");
}

/// The holders and the line of a run limit: one statement for each page.
#[tokio::test]
async fn what_a_worker_started_with_is_one_statement() {
    let fx = TaskSendFixture::new().await;
    let web = CountedWeb::on(fx.pool.url()).await;
    let path = format!("/api/workers/{}/configuration", fx.ids.worker_id);

    let (statements, body) = web.count(&path).await;

    assert_eq!(statements, 1);
    assert_eq!(body["profile"], Value::Null, "{body}");
    assert_eq!(body["claim_lease_ms"], 60_000, "{body}");
    let (status, refusal) = get(&web.handler, "/api/workers/99999/configuration").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{refusal}");
}

#[tokio::test]
async fn a_page_of_the_runs_of_a_limit_sends_one_statement() {
    let fx = TaskSendFixture::new().await;
    let web = CountedWeb::on(fx.pool.url()).await;

    let (statements, _) = web.count("/api/run-limits/wait_whole/runs").await;

    assert_eq!(statements, 1);
}

/// The detail of a task run sends the same statements for an output that was cut and for one that was
/// not, and only the first one names its last stored chunk.
#[tokio::test]
async fn the_detail_of_a_task_run_costs_the_same_with_a_cut_output() {
    let fx = TaskSendFixture::new().await;
    let (run, fence) = send_and_begin(&fx, "web-cut").await;
    let web = CountedWeb::on(fx.pool.url()).await;
    let path = format!("/api/tasks/{run}");

    let (uncut, open) = web.count(&path).await;
    let _ = cut_output_for_test(&fx.core, fence, fx.period_14d_class)
        .await
        .expect("the output is cut");
    let (cut, ended) = web.count(&path).await;

    assert_eq!((uncut, cut), (20, 20));
    assert_eq!(
        open["output"],
        json!({"kind": "stored", "cuts": []}),
        "{open}"
    );
    let cuts = json!([{"attempt": 1, "last_chunk": 0}]);
    assert_eq!(
        ended["output"],
        json!({"kind": "stored", "cuts": cuts}),
        "{ended}"
    );
}

/// The list of task runs: one statement, with the attempt facts of each run.
#[tokio::test]
async fn a_page_of_task_runs_sends_one_statement() {
    let fx = TaskSendFixture::new().await;
    let id = send_plain_task(&fx).await;
    fx.end_task_run_completed(id, fx.period_14d_class).await;
    let web = CountedWeb::on(fx.pool.url()).await;

    let (every, body) = web.count("/api/tasks").await;
    let (live, _) = web.count("/api/tasks?live_only=true").await;

    assert_eq!((every, live), (1, 1));
    assert_eq!(body["entries"][0]["queue_name"], "default", "{body}");
}

/// The names of the filters: one statement, and a kind that is required.
#[tokio::test]
async fn the_registered_names_of_a_kind_are_one_statement() {
    let fx = TaskSendFixture::new().await;
    let web = CountedWeb::on(fx.pool.url()).await;

    let (tasks, names) = web.count("/api/names?kind=TASK").await;
    let (workflows, _) = web.count("/api/names?kind=WORKFLOW").await;
    let (no_kind, _) = get(&web.handler, "/api/names").await;
    let (unknown, _) = get(&web.handler, "/api/names?kind=QUEUE").await;

    assert_eq!((tasks, workflows), (1, 1));
    let listed = names["names"].as_array().expect("the names");
    assert!(listed.contains(&json!("plain_task")), "{names}");
    assert_eq!(names["truncated"], false);
    assert_eq!(
        (no_kind, unknown),
        (StatusCode::BAD_REQUEST, StatusCode::BAD_REQUEST)
    );
}

/// The deaths of child processes: one statement, one group for each worker and
/// exit kind.
#[tokio::test]
async fn the_child_process_deaths_are_one_statement() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    insert_incident(&client, fx.ids.worker_id, 1, Some(9), 30).await;
    insert_incident(&client, fx.ids.worker_id, 1, Some(11), 5).await;
    let web = CountedWeb::on(fx.pool.url()).await;

    let (statements, body) = web.count("/api/workers/incidents").await;

    assert_eq!(statements, 1);
    let group = &body["groups"][0];
    assert_eq!(group["exit_kind"], "OS_SIGNAL", "{body}");
    assert_eq!(group["latest_exit_value"], 11, "{body}");
    assert_eq!(group["incidents"], 2, "{body}");
}

/// The cluster now: the kept reading (11 statements) and the coverage once for
/// all viewers, and the pauses with each request.
#[tokio::test]
async fn the_fleet_is_read_once_for_all_viewers_and_the_pauses_with_each_request() {
    let fx = TaskSendFixture::new().await;
    let _sent = send_plain_task(&fx).await;
    let web = CountedWeb::on(fx.pool.url()).await;
    let sent = || web.pools.main().statements_sent();

    let before = sent();
    let (status, first) = get(&web.handler, "/api/fleet").await;
    let after_first = sent();
    let (_, second) = get(&web.handler, "/api/fleet").await;
    let after_second = sent();

    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!((after_first - before, after_second - after_first), (13, 1));
    let waiting = &first["waiting_tasks"];
    assert_eq!(waiting["kind"], "READ", "{first}");
    let sent_task =
        json!({"queue": "default", "execution": "ISOLATED", "count": 1, "capped": false});
    let classes = waiting["value"].as_array().expect("the classes");
    assert!(classes.contains(&sent_task), "{first}");
    assert_eq!(first["coverage"]["kind"], "READ", "{first}");
    assert_eq!(first["paused_queues"], json!([]));
    assert_eq!(first["waiting_tasks"], second["waiting_tasks"]);
}
