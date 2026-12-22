//! Live PostgreSQL tests of the end of a wake-up whose database call failed
//! for a cause that can clear: the record names the failure, nobody is
//! blamed, and the run is due again. A time limit that fires inside a
//! database call keeps its own code. Each test runs the turn of the wake-up
//! host ([`WakeUpHost::run_turn`]), which writes the end to PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::sync::mpsc;
use uuid::Uuid;

use super::{BegunWakeUp, WakeUpPolicy, WakeUpReleaseOutcome};
use crate::broker::core_rows::StatementLog;
use crate::catalog::{SeatEndCode, WakeUpEndCode};
use crate::feed::event::{FeedEvent, WorkflowRunEvent};
use crate::worker::executor::protocol::WakeUpPhase;
use crate::worker::executor::wake_up_host::{
    BodyHosting, HostedWakeUp, PostgresWakeUpCommitter, WakeUpBodyDecision, WakeUpBodyPlace,
    WakeUpCommitOutcome, WakeUpHost, WakeUpSeatKind, WakeUpTurnContext, WakeUpTurnOutcome,
};
use crate::workflow_engine::port_tests::run_end_support::durable_spec;
use crate::workflow_engine::port_tests::support::{GraphTestHarness, HarnessConfig};

/// The durable function of these tests.
const FLOW: &str = "dur.cut";
/// A time limit that no body of these tests reaches.
const FAR_LIMIT: Duration = Duration::from_secs(60);
/// The time limit of the body that waits for it.
const NEAR_LIMIT: Duration = Duration::from_millis(40);
/// The time slice of the wake-ups: the least that the policy accepts below
/// [`NEAR_LIMIT`].
const TIME_SLICE: Duration = Duration::from_millis(10);
/// The time that a stopped body has to end.
const CANCEL_GRACE: Duration = Duration::from_secs(5);
/// The crash limit of the wake-ups: one blamed end passes it.
const CRASH_LIMIT: i16 = 1;

/// A run of [`FLOW`] whose first wake-up began.
async fn begun_run() -> (GraphTestHarness, BegunWakeUp) {
    let cfg = HarnessConfig::default().with_workflow(durable_spec(FLOW));
    let h = GraphTestHarness::new(cfg).await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(FLOW).await;
    assert_eq!(begun.workflow_run_id, run);
    (h, begun)
}

/// The decision of an engine whose database call failed for a cause that can
/// clear.
fn database_call_failed(retry_due_at: Option<DateTime<Utc>>) -> WakeUpBodyDecision {
    WakeUpBodyDecision::TransientDbFailure {
        steps_recorded: 0,
        retry_due_at,
    }
}

/// Runs the turn of `begun` on an isolated seat with the time limit `limit`
/// and the engine `body`, and writes its end. Gives the seat end that the
/// child reports to its worker.
async fn reported_end<F, Fut>(
    h: &GraphTestHarness,
    begun: &BegunWakeUp,
    limit: Duration,
    body: F,
) -> i16
where
    F: FnMut(WakeUpTurnContext) -> Fut,
    Fut: Future<Output = WakeUpBodyDecision> + Send + 'static,
{
    let hosted = HostedWakeUp {
        dispatch: None,
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        seat_kind: WakeUpSeatKind::Alone,
        body_place: WakeUpBodyPlace::RuntimeTask,
        body_hosting: BodyHosting::RuntimeTasks,
        policy: WakeUpPolicy::new(limit, TIME_SLICE, Duration::ZERO, CANCEL_GRACE, CRASH_LIMIT)
            .expect("a valid policy"),
    };
    let committer = PostgresWakeUpCommitter::new(Arc::clone(&h.pool), StatementLog::Off);
    let (_worker, mut control) = mpsc::channel(1);
    let outcome = WakeUpHost::run_turn(&hosted, &committer, &mut control, body)
        .await
        .expect("the end of the wake-up is written");
    match outcome {
        WakeUpTurnOutcome::Ended {
            frame,
            commit_outcome,
            ..
        } => {
            assert_eq!(
                commit_outcome,
                Some(WakeUpCommitOutcome::Committed(
                    WakeUpReleaseOutcome::Released
                ))
            );
            frame.ended_how
        }
        other @ (WakeUpTurnOutcome::Stuck(_) | WakeUpTurnOutcome::EnginePanicked(_)) => {
            panic!("the wake-up has no end: {other:?}")
        }
    }
}

/// The record of the only wake-up of a run, and what a blamed or a suspect
/// end changes on the run.
#[derive(Debug, PartialEq, Eq)]
struct EndFacts {
    seat_end: i16,
    crash_count: i16,
    suspect_count: i16,
    placement: i16,
}

impl EndFacts {
    /// The facts after an end with `seat_end` that blames nobody and changes
    /// no placement.
    const fn unblamed(seat_end: SeatEndCode) -> Self {
        Self {
            seat_end: seat_end.to_db_code(),
            crash_count: 0,
            suspect_count: 0,
            placement: 1,
        }
    }

    async fn read(h: &GraphTestHarness, run: Uuid) -> Self {
        let row =
            h.db.client()
                .query_one(
                    "SELECT w.ended_how, r.wake_up_crash_count, r.wake_up_suspect_count, \
                            r.wake_up_placement \
                     FROM horsies.horsies_workflow_runs r \
                     JOIN horsies.horsies_workflow_run_wake_ups w ON w.workflow_run_id = r.id \
                     WHERE r.id = $1",
                    &[&run],
                )
                .await
                .expect("the run and the record of its wake-up");
        Self {
            seat_end: row.get(0),
            crash_count: row.get(1),
            suspect_count: row.get(2),
            placement: row.get(3),
        }
    }
}

/// The seat ends of the wake-ups of `run` in the feed.
async fn ends_in_the_feed(h: &GraphTestHarness, run: Uuid) -> Vec<WakeUpEndCode> {
    crate::feed::support::assert_pending_events_known(h.db.url())
        .await
        .iter()
        .filter_map(|event| match event {
            FeedEvent::WorkflowRun(WorkflowRunEvent::WakeUpEnded { run: ended, facts })
                if *ended == run =>
            {
                Some(facts.ended_how)
            }
            FeedEvent::WorkflowRun(_)
            | FeedEvent::TaskRun(_)
            | FeedEvent::ChildProcessIncident(_)
            | FeedEvent::ScheduleFireRefused(_) => None,
        })
        .collect()
}

#[tokio::test]
async fn a_failed_database_call_ends_its_wake_up_with_its_own_code_and_the_run_is_due_at_once() {
    let (h, begun) = begun_run().await;
    let run = begun.workflow_run_id;

    let reported = reported_end(&h, &begun, FAR_LIMIT, |_turn| async {
        database_call_failed(None)
    })
    .await;

    assert_eq!(reported, SeatEndCode::DatabaseCallFailed.to_db_code());
    assert_eq!(
        EndFacts::read(&h, run).await,
        EndFacts::unblamed(SeatEndCode::DatabaseCallFailed)
    );
    assert_eq!(
        ends_in_the_feed(&h, run).await,
        vec![WakeUpEndCode::DatabaseCallFailed]
    );
    let again = h.begin_next_wake_up_of(FLOW).await;
    assert_eq!(again.workflow_run_id, run);
    h.teardown().await;
}

#[tokio::test]
async fn a_run_whose_database_call_failed_is_due_at_the_retry_time_that_the_engine_names() {
    let (h, begun) = begun_run().await;
    let run = begun.workflow_run_id;
    let retry_due_at = begun.began_at + TimeDelta::minutes(5);

    let reported = reported_end(&h, &begun, FAR_LIMIT, move |_turn| async move {
        database_call_failed(Some(retry_due_at))
    })
    .await;

    assert_eq!(reported, SeatEndCode::DatabaseCallFailed.to_db_code());
    let due_at: DateTime<Utc> =
        h.db.client()
            .query_one(
                "SELECT due_at FROM horsies.horsies_wake_up_queue \
                 WHERE workflow_run_id = $1 AND state = 1",
                &[&run],
            )
            .await
            .expect("the entry of the run waits")
            .get(0);
    assert_eq!(due_at, retry_due_at);
    h.teardown().await;
}

/// The time limit cuts the call that runs, so the call fails too: the wake-up
/// ends by its time limit.
#[tokio::test]
async fn a_time_limit_inside_a_database_call_keeps_the_code_of_the_time_limit() {
    let (h, begun) = begun_run().await;
    let run = begun.workflow_run_id;

    let reported = reported_end(&h, &begun, NEAR_LIMIT, |turn| async move {
        let _call = turn.phase.enter(WakeUpPhase::HorsiesDbCall);
        turn.cancel.cancelled().await;
        database_call_failed(None)
    })
    .await;

    assert_eq!(reported, SeatEndCode::TimeLimitInDatabaseCall.to_db_code());
    assert_eq!(
        EndFacts::read(&h, run).await,
        EndFacts::unblamed(SeatEndCode::TimeLimitInDatabaseCall)
    );
    assert_eq!(
        ends_in_the_feed(&h, run).await,
        vec![WakeUpEndCode::TimeLimitInDatabaseCall]
    );
    h.teardown().await;
}
