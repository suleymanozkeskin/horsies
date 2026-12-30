//! The race of an end request against the release of a durable function
//! run's wake-up that arms its next timer at the run's deadline. The end
//! request waits for the run row, then writes its end request item and makes
//! the wake-up due now; the next wake-up arms the entry at the earliest of
//! the run's deadline, the end window's end and the time of its open wait.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{count, wait_until_blocked_by, Holder, LockWait};
use super::support::{at, declared, durable, until_hour, GO};
use perennial_core_durable::durable::{DurableBodyResult, DurableTurnOutcome};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig,
};
use perennial_core_model::core::declarations::WorkflowRunDeadline;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::lifecycle::CommandIssuer as EndRequestIssuer;
use perennial_core_store::workflow_engine::signals::{
    request_end, EndRequestAnswer, EndRequestCommand,
};

/// A durable function with the signal [`GO`] and a run deadline of one day.
const DEADLINED: &str = "dur.deadlined";
/// The run deadline of [`DEADLINED`].
const RUN_DEADLINE: Duration = Duration::from_secs(86_400);
/// The end window of the request: shorter than the deadline and the wait.
const END_WINDOW: Duration = Duration::from_secs(60);

async fn deadline_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(
            durable(DEADLINED)
                .with_signal(GO, 8)
                .with_run_deadline(WorkflowRunDeadline::AfterDue(RUN_DEADLINE)),
        )
        .observing_all_definitions();
    GraphTestHarness::new(cfg).await
}

/// The wake-up entry of `run`: its state and its due time.
async fn wake_up_entry(observer: &Client, run: Uuid) -> (i16, DateTime<Utc>) {
    let row = observer
        .query_one(
            "SELECT state, due_at FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("one wake-up entry");
    (row.get(0), row.get(1))
}

/// The end of the run's end window, or `None` when it has none.
async fn end_window_end(observer: &Client, run: Uuid) -> Option<DateTime<Utc>> {
    observer
        .query_one(
            "SELECT end_window_ends_at FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("the run row")
        .get(0)
}

/// Runs an operator's end request of `run` while the release of its begun
/// wake-up holds the run row with the entry armed at the run's deadline;
/// commits the release once the request waits for it.
async fn request_end_beside_a_held_release(h: &GraphTestHarness, run: Uuid) -> EndRequestAnswer {
    let begun = h.begin_next_wake_up_of(DEADLINED).await;
    let run_deadline = begun.deadline.expect("the run has a deadline");
    let observer = h.db.connect().await;
    let release = Holder::connect(h.db.url()).await;
    release.begin().await;
    let status: String = release
        .query(
            "SELECT perennial.perennial_release_wake_up($1, $2, $3, $4, 2::smallint, NULL, NULL, 0, $5)",
            &[
                &run,
                &begun.retention_class_id,
                &begun.worker_id,
                &begun.claim_generation,
                &run_deadline,
            ],
        )
        .await
        .first()
        .map(|row| row.get(0))
        .expect("one status row");
    assert_eq!(
        status, "RELEASED",
        "the release arms the entry at the deadline"
    );
    let command = EndRequestCommand {
        target: at(h, run),
        window: END_WINDOW,
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a race test".to_owned(),
        issuer: EndRequestIssuer::Operator,
    };
    let (answer, ()) = tokio::join!(
        request_end(&h.pool, StatementLog::Off, None, None, &command),
        async {
            let _request_waits =
                wait_until_blocked_by(&observer, release.pid(), LockWait::Row).await;
            release.commit().await;
        }
    );
    answer.expect("the end request")
}

#[tokio::test]
async fn an_end_request_that_waits_for_a_held_release_makes_the_wake_up_due_and_the_next_one_arms_the_window_end(
) {
    let h = deadline_fixture().await;
    let run = h.start_graph(DEADLINED, 1, b"{}").await;
    let answer = request_end_beside_a_held_release(&h, run).await;
    let window_ends_at = match answer {
        EndRequestAnswer::Recorded { window_ends_at } => window_ends_at,
        other @ (EndRequestAnswer::AlreadyRequested { .. }
        | EndRequestAnswer::AlreadyApplied { .. }) => {
            panic!("expected a recorded request, got {other:?}")
        }
    };
    let observer = h.db.connect().await;
    let now: DateTime<Utc> = observer
        .query_one("SELECT perennial.perennial_now()", &[])
        .await
        .expect("the database time")
        .get(0);
    let (state, due_at) = wake_up_entry(&observer, run).await;
    assert_eq!(state, 1, "the entry waits for a claim");
    assert!(
        due_at <= now,
        "the request pulled the wake-up to now: {due_at} > {now}"
    );
    assert_eq!(end_window_end(&observer, run).await, Some(window_ends_at));
    let items = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1",
        &[&run],
    )
    .await;
    assert_eq!(items, 1, "the end request's item");
    let report = h
        .durable_turn_of(DEADLINED, |ctx| {
            Box::pin(async move {
                ctx.wait_first(&[declared(GO)], until_hour()).await?;
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        })
        .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "got {:?}",
        report.outcome
    );
    let (_state, next_due) = wake_up_entry(&observer, run).await;
    assert_eq!(
        next_due, window_ends_at,
        "the earliest of the deadline, the end window's end and the wait's end"
    );
    h.teardown().await;
}
