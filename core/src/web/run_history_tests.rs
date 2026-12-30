//! The history of a workflow run over the web: its events with their names,
//! page by page, and the statements of a page.

use serde_json::{json, Value};

use super::db_tests::get;
use super::read_count_tests::CountedWeb;
use super::StatusCode;
use perennial_core_durable::durable::DurableContext;
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig,
};
use perennial_core_durable::durable_test_support::run_end::durable_spec;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;

/// Publishes once and goes on in a new segment.
fn publishes_and_goes_on(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish("stage", b"1").await?;
        ctx.new_segment(b"{}".to_vec(), None)
    })
}

fn types(page: &Value) -> Vec<&str> {
    page["entries"]
        .as_array()
        .expect("the events")
        .iter()
        .map(|entry| entry["event"]["type"].as_str().expect("a type"))
        .collect()
}

#[tokio::test]
async fn the_events_of_a_run_have_names_and_a_page_costs_the_same_for_a_long_run() {
    let spec = durable_spec("dur.history").with_published_value("stage");
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    let run = h.start_graph("dur.history", 1, b"{}").await;
    let web = CountedWeb::on(h.db.url()).await;
    let path = format!("/api/workflows/{run}/history?size=3");
    let turn = || h.durable_turn_of("dur.history", publishes_and_goes_on);

    let _first = turn().await;
    let (short_run, first) = web.count(&path).await;
    let _second = turn().await;
    let _third = turn().await;
    let (long_run, page) = web.count(&path).await;
    let cursor = page["next_cursor"].as_str().expect("a next page");
    let (_, second) = web.count(&format!("{path}&after={cursor}")).await;

    let started = &first["entries"][0]["event"];
    assert_eq!(started["type"], "Started", "{first}");
    assert_eq!(started["workflow_name"], "dur.history", "{first}");
    assert_eq!(started["run"], json!(run.to_string()));
    assert_eq!(page["has_more"], true);
    assert_eq!(page["entries"].as_array().map(Vec::len), Some(3));
    assert!(types(&second).contains(&"WakeUpEnded"), "{second}");
    assert_eq!((short_run, long_run), (11, 11));
    h.teardown().await;
}

#[tokio::test]
async fn a_history_refuses_a_foreign_cursor_and_an_unknown_run() {
    let h = GraphTestHarness::default_harness().await;
    let web = CountedWeb::on(h.db.url()).await;
    let run = mint_workflow_id().expect("an id");

    let cursor = format!("/api/workflows/{run}/history?after=nonsense");
    let (malformed, _) = get(&web.handler, &cursor).await;
    let unknown = format!("/api/workflows/{run}/history");
    let (not_found, body) = get(&web.handler, &unknown).await;

    assert_eq!(malformed, StatusCode::BAD_REQUEST);
    assert_eq!(not_found, StatusCode::NOT_FOUND, "{body}");
    h.teardown().await;
}
