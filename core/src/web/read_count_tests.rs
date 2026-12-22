//! The statements that each web read sends: one exact count for each read,
//! with little and with more history. A read whose count or bound grows with
//! the history of the database would fail here.
//!
//! The count is of the connections of the client's main pool, after one call
//! has prepared its statements: `BEGIN` and `ROLLBACK` count.

use std::sync::Arc;

use serde_json::{json, Value};

use super::db_tests::get;
use super::{Actions, StatusCode, WebHandler, WebHandlerConfig, WebUiConfig};
use crate::broker::pools::OpenPools;
use crate::client::{CallForm, ClientCore, ConnectWait};
use crate::operations::commands::refusal_sets::SERVICE_CODES;
use crate::operations::wire::families::sends::test_support::client_on;
use crate::operations::CallName;
use crate::refusal::SubjectTarget;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::workflow_engine::durable::DurableContext;
use crate::workflow_engine::port_tests::run_end_support::durable_spec;
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig,
};

/// A handler, and the pools that its reads use.
struct CountedWeb {
    handler: WebHandler,
    pools: Arc<OpenPools>,
}

impl CountedWeb {
    async fn on(url: &str) -> Self {
        let client: Arc<ClientCore> = Arc::new(client_on(url));
        let connected = client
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
        let handler = WebHandler::new(
            client,
            WebHandlerConfig {
                actions: Actions::Enabled,
                ui: WebUiConfig::default(),
                client_version: "test".to_owned(),
            },
        );
        Self { handler, pools }
    }

    /// The statements of one `GET path`, after a first one that warms the
    /// connection, with the answer.
    async fn count(&self, path: &str) -> (u64, Value) {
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
            let _published = ctx.publish("stage", value).await?;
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

    assert_eq!((one_segment, three_segments), (22, 22));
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
    let round_trip = body["database_round_trip_ms"].as_f64();
    assert!(round_trip.is_some_and(|ms| ms > 0.0), "{body}");
}

/// The holders and the line of a run limit: one statement for each page.
#[tokio::test]
async fn a_page_of_the_runs_of_a_limit_sends_one_statement() {
    let fx = TaskSendFixture::new().await;
    let web = CountedWeb::on(fx.pool.url()).await;

    let (statements, _) = web.count("/api/run-limits/wait_whole/runs").await;

    assert_eq!(statements, 1);
}
