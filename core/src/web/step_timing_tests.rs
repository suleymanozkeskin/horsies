//! The times of the attempts of a step: a retried attempt, an open one and the
//! last one, the bound of the retried ones, and the statements of the read.

use std::time::Duration;

use serde_json::{json, Value};
use uuid::Uuid;

use super::db_tests::get;
use super::read_count_tests::CountedWeb;
use super::StatusCode;
use crate::broker::core_rows::StatementLog;
use crate::broker::ops::step_times::{read_step_times, StepAttemptEnd};
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::workflow_engine::durable::waits::{WaitMember, WaitUntil};
use crate::workflow_engine::durable::{DurableBodyResult, DurableContext, DurableTaskRequest};
use crate::workflow_engine::graph_runtime::GraphTimerTarget;
use crate::workflow_engine::port_tests::run_end_support::durable_spec;
use crate::workflow_engine::port_tests::support::{
    retrying_task_options, DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome,
};

/// Starts one task and waits for it.
fn starts_one_and_waits(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let task = ctx
            .start_task(DurableTaskRequest::new("t.a", b"{}".to_vec()))
            .await?;
        let an_hour = GraphTimerTarget::after_duration(Duration::from_secs(3_600));
        let _ended = ctx
            .wait_first(&[WaitMember::Step(task)], WaitUntil::Bound(an_hour))
            .await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

async fn harness() -> (GraphTestHarness, Uuid) {
    let config = HarnessConfig::default()
        .with_workflow(durable_spec("dur.timed"))
        .with_task_options("t.a", retrying_task_options(4, &["FLAKY"]));
    let h = GraphTestHarness::new(config).await;
    let run = h.start_graph("dur.timed", 1, b"{}").await;
    let _turn = h.durable_turn_of("dur.timed", starts_one_and_waits).await;
    (h, run)
}

/// Runs the due attempt to `outcome`.
async fn attempt(h: &GraphTestHarness, outcome: TaskHandlerOutcome) {
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("an attempt is due");
    h.finish_running_attempt(&running, outcome, None).await;
}

fn flaky() -> TaskHandlerOutcome {
    TaskHandlerOutcome::Failed {
        code: "FLAKY".to_owned(),
        message: None,
        data: None,
        retry_delay: Some(Duration::ZERO),
    }
}

fn ends(body: &Value) -> Vec<Value> {
    body["steps"][0]["attempts"]
        .as_array()
        .expect("the attempts")
        .iter()
        .map(|attempt| json!([attempt["attempt"], attempt["end"]["kind"]]))
        .collect()
}

#[tokio::test]
async fn each_attempt_of_a_step_has_its_times_and_the_read_a_steady_count() {
    let (h, run) = harness().await;
    let web = CountedWeb::on(h.db.url()).await;
    let path = format!("/api/workflows/{run}/timing");

    let (_, waiting) = web.count(&path).await;
    attempt(&h, flaky()).await;
    let (one_retry, open) = web.count(&path).await;
    attempt(&h, flaky()).await;
    attempt(&h, TaskHandlerOutcome::Completed(b"1".to_vec())).await;
    let (two_retries, ended) = web.count(&path).await;

    assert_eq!(ends(&waiting), [json!([1, "OPEN"])]);
    assert_eq!(
        waiting["steps"][0]["attempts"][0]["claimed_at"],
        Value::Null
    );
    assert_eq!(ends(&open), [json!([1, "RETRIED"]), json!([2, "OPEN"])]);
    assert_eq!(
        ends(&ended),
        [
            json!([1, "RETRIED"]),
            json!([2, "RETRIED"]),
            json!([3, "FINAL"])
        ]
    );
    let attempts = &ended["steps"][0]["attempts"];
    assert_eq!(attempts[0]["end"]["error_code"], "FLAKY");
    assert_eq!(attempts[2]["end"]["outcome"], "COMPLETED");
    assert!(attempts[2]["began_at"].is_string(), "{ended}");
    assert_eq!(ended["attempts_truncated"], false);
    assert_eq!((one_retry, two_retries), (0, 0), "the measured count");
    h.teardown().await;
}

/// With a bound of one, the older retried attempt is left out, and the kept
/// one still has the end of the backoff before it as its due time.
#[tokio::test]
async fn retried_attempts_over_the_bound_are_left_out_oldest_first() {
    let (h, run) = harness().await;
    attempt(&h, flaky()).await;
    attempt(&h, flaky()).await;

    let read = |maximum| read_step_times(&h.pool, StatementLog::Off, run, maximum);
    let whole = read(10).await.expect("the read").expect("the run");
    let cut = read(1).await.expect("the read").expect("the run");

    assert!(!whole.retried_left_out);
    assert!(cut.retried_left_out);
    assert_eq!(whole.steps[0].attempts.len(), 3);
    assert_eq!(cut.steps[0].attempts[..], whole.steps[0].attempts[1..]);
    assert_eq!(cut.steps[0].attempts[1].end, StepAttemptEnd::Open);
    h.teardown().await;
}

#[tokio::test]
async fn the_times_of_an_unknown_run_are_not_found() {
    let (h, _run) = harness().await;
    let web = CountedWeb::on(h.db.url()).await;

    let path = format!(
        "/api/workflows/{}/timing",
        mint_workflow_id().expect("an id")
    );
    let (status, body) = get(&web.handler, &path).await;

    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    h.teardown().await;
}
