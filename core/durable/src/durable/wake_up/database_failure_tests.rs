//! Live PostgreSQL tests of the end of a wake-up whose database call failed
//! for a cause that can clear: the record names the failure, nobody is
//! blamed, and the run is due again, later after each failure in a row. A time
//! limit that fires inside a database call keeps its own code. Each test runs
//! the turn of the wake-up host ([`WakeUpHost::run_turn`]), which writes the
//! end to PostgreSQL.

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

use super::{
    record_wake_up_crash_or_quarantine, EngineStopCause, WakeUpCrashRecordRequest,
    WakeUpFailureKind, WakeUpPolicy,
};
use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use crate::durable_test_support::run_end::durable_spec;
use crate::host::running_body::wake_up_host::{
    BodyHosting, HostedWakeUp, PostgresWakeUpCommitter, WakeUpBodyDecision, WakeUpBodyPlace,
    WakeUpCommitOutcome, WakeUpHost, WakeUpSeatKind, WakeUpTurnContext, WakeUpTurnOutcome,
};
use crate::host::running_body::wake_up_report::WakeUpPhase;
use perennial_core_model::catalog::{SeatEndCode, WakeUpEndCode};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::feed::event::{FeedEvent, WorkflowRunEvent};
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    BegunWakeUp, StepsRecorded, WakeUpReleaseOutcome,
};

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
const DATABASE_CALL_FAILED: WakeUpBodyDecision = stopped_for(EngineStopCause::DatabaseCallFailed);

/// The decision of an engine that stopped for `cause`.
const fn stopped_for(cause: EngineStopCause) -> WakeUpBodyDecision {
    WakeUpBodyDecision::EngineStopped {
        cause,
        steps_recorded: 0,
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
                     FROM perennial.perennial_workflow_runs r \
                     JOIN perennial.perennial_workflow_run_wake_ups w ON w.workflow_run_id = r.id \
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
    perennial_core_store::feed::support::assert_pending_events_known(h.db.url())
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
            | FeedEvent::ScheduleFireRefused(_)
            | FeedEvent::TaskPlacementChanged(_)
            | FeedEvent::HeldCallRefused(_) => None,
        })
        .collect()
}

#[tokio::test]
async fn a_failed_database_call_ends_its_wake_up_with_its_own_code_and_the_run_is_due_at_once() {
    let (h, begun) = begun_run().await;
    let run = begun.workflow_run_id;

    let reported = reported_end(&h, &begun, FAR_LIMIT, |_turn| async {
        DATABASE_CALL_FAILED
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

/// Begins the next wake-up of the only run of [`FLOW`] once it is due, ends it
/// with `decision`, and gives the time from its end to the due time of the run.
async fn delay_after(h: &GraphTestHarness, decision: &WakeUpBodyDecision) -> TimeDelta {
    let begun = h.begin_next_wake_up_of(FLOW).await;
    let decision = decision.clone();
    let _end = reported_end(h, &begun, FAR_LIMIT, move |_turn| {
        let decision = decision.clone();
        async move { decision }
    })
    .await;
    let row =
        h.db.client()
            .query_one(
                "SELECT w.ended_at, e.due_at \
                 FROM perennial.perennial_workflow_run_wake_ups w \
                 JOIN perennial.perennial_wake_up_queue e USING (workflow_run_id) \
                 WHERE w.workflow_run_id = $1 AND w.wake_up_generation = $2 AND e.state = 1",
                &[&begun.workflow_run_id, &begun.claim_generation],
            )
            .await
            .expect("the record of the wake-up, and the entry of the run that waits");
    let (ended_at, due_at): (DateTime<Utc>, DateTime<Utc>) = (row.get(0), row.get(1));
    make_due_now(h, begun.workflow_run_id).await;
    due_at - ended_at
}

/// Makes the waiting entry of `run` due now, as the time that passes does.
async fn make_due_now(h: &GraphTestHarness, run: Uuid) {
    let moved =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_wake_up_queue SET due_at = perennial.perennial_now() \
                 WHERE workflow_run_id = $1 AND state = 1",
                &[&run],
            )
            .await
            .expect("make the entry due");
    assert_eq!(moved, 1);
}

/// The harness of a started run of [`FLOW`] that began no wake-up yet.
async fn started_run() -> (GraphTestHarness, Uuid) {
    let cfg = HarnessConfig::default().with_workflow(durable_spec(FLOW));
    let h = GraphTestHarness::new(cfg).await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    (h, run)
}

/// The run waits longer after each failure in a row, 30 s at the most, and it
/// goes on for ever: more failures than any crash limit blame nobody.
#[tokio::test]
async fn a_run_waits_longer_after_each_database_failure_in_a_row_and_is_never_quarantined() {
    let (h, run) = started_run().await;

    let mut delays = Vec::new();
    for _failure in 0..9 {
        delays.push(delay_after(&h, &DATABASE_CALL_FAILED).await.num_seconds());
    }

    assert_eq!(delays, vec![0, 1, 2, 4, 8, 16, 30, 30, 30]);
    let row =
        h.db.client()
            .query_one(
                "SELECT state, wake_up_crash_count, wake_up_placement \
                 FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("the run");
    let (state, crashes, placement): (i16, i16, i16) = (row.get(0), row.get(1), row.get(2));
    assert_eq!((state, crashes, placement), (1, 0, 1));
    h.teardown().await;
}

/// A failed database call, a refused statement and an unreadable record are one
/// row of failures for the delay. Only the last two count toward the crash
/// limit. The run keeps its route, and the release quarantines it for none of
/// them, also when its count is above the crash limit of the turn.
#[tokio::test]
async fn each_end_of_a_stopped_engine_grows_the_same_delay_and_two_of_them_count() {
    let (h, run) = started_run().await;
    let mut left = Vec::new();
    for cause in [
        EngineStopCause::DatabaseCallFailed,
        EngineStopCause::DatabaseStatementRefused,
        EngineStopCause::RecordUnreadable,
        EngineStopCause::DatabaseCallFailed,
    ] {
        let delay = delay_after(&h, &stopped_for(cause)).await.num_seconds();
        let row =
            h.db.client()
                .query_one(
                    "SELECT state, wake_up_crash_count, wake_up_placement \
                     FROM perennial.perennial_workflow_runs WHERE id = $1",
                    &[&run],
                )
                .await
                .expect("the run");
        let (state, count, placement): (i16, i16, i16) = (row.get(0), row.get(1), row.get(2));
        left.push((delay, state, count, placement));
    }

    assert_eq!(
        left,
        vec![(0, 1, 0, 1), (1, 1, 1, 1), (2, 1, 2, 1), (4, 1, 2, 1)],
        "(the delay, the state, the crash count, the placement) after each end"
    );
    assert_eq!(
        ends_in_the_feed(&h, run).await,
        vec![
            WakeUpEndCode::DatabaseCallFailed,
            WakeUpEndCode::DatabaseStatementRefused,
            WakeUpEndCode::RecordUnreadable,
            WakeUpEndCode::DatabaseCallFailed,
        ]
    );
    h.teardown().await;
}

/// A value codec that failed on the end of a run gives the longest delay from the first
/// time on, and each one counts. It stands in the row of failures of the others.
#[tokio::test]
async fn a_refused_end_waits_the_longest_delay_each_time_and_counts() {
    let (h, run) = started_run().await;
    let refused = stopped_for(EngineStopCause::ResultRefusedByValueCodec);
    let mut delays = Vec::new();
    for _failure in 0..3 {
        delays.push(delay_after(&h, &refused).await.num_seconds());
    }
    delays.push(delay_after(&h, &DATABASE_CALL_FAILED).await.num_seconds());

    assert_eq!(delays, vec![30, 30, 30, 4]);
    let row =
        h.db.client()
            .query_one(
                "SELECT state, wake_up_crash_count, wake_up_placement \
                 FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("the run");
    let (state, count, placement): (i16, i16, i16) = (row.get(0), row.get(1), row.get(2));
    assert_eq!((state, count, placement), (1, 3, 1));
    assert_eq!(
        ends_in_the_feed(&h, run).await,
        vec![
            WakeUpEndCode::ResultRefusedByValueCodec,
            WakeUpEndCode::ResultRefusedByValueCodec,
            WakeUpEndCode::ResultRefusedByValueCodec,
            WakeUpEndCode::DatabaseCallFailed,
        ]
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_wake_up_that_ends_without_a_database_failure_starts_the_delays_again() {
    let (h, _run) = started_run().await;
    for expected in [0, 1, 2] {
        let delay = delay_after(&h, &DATABASE_CALL_FAILED).await;
        assert_eq!(delay, TimeDelta::seconds(expected));
    }

    let yielded = WakeUpBodyDecision::Yield { steps_recorded: 0 };
    assert_eq!(delay_after(&h, &yielded).await, TimeDelta::zero());

    for expected in [0, 1] {
        let delay = delay_after(&h, &DATABASE_CALL_FAILED).await;
        assert_eq!(delay, TimeDelta::seconds(expected));
    }
    h.teardown().await;
}

/// The end of the run at its deadline is work of a wake-up: the delay after a
/// failure does not put it off.
#[tokio::test]
async fn a_delay_after_a_database_failure_does_not_pass_the_deadline_of_the_run() {
    let (h, run) = started_run().await;
    for _failure in 0..5 {
        let _delay = delay_after(&h, &DATABASE_CALL_FAILED).await;
    }
    let row =
        h.db.client()
            .query_one(
                "UPDATE perennial.perennial_workflow_runs \
                 SET deadline = perennial.perennial_clock_timestamp() + interval '8 seconds' \
                 WHERE id = $1 RETURNING deadline",
                &[&run],
            )
            .await
            .expect("set the deadline of the run");
    let deadline: DateTime<Utc> = row.get(0);
    let begun = h.begin_next_wake_up_of(FLOW).await;

    let _end = reported_end(&h, &begun, FAR_LIMIT, |_turn| async {
        DATABASE_CALL_FAILED
    })
    .await;

    let due_at: DateTime<Utc> =
        h.db.client()
            .query_one(
                "SELECT due_at FROM perennial.perennial_wake_up_queue \
                 WHERE workflow_run_id = $1 AND state = 1",
                &[&run],
            )
            .await
            .expect("the entry of the run waits")
            .get(0);
    assert_eq!(
        due_at, deadline,
        "the delay is 16 s, and the deadline comes first"
    );
    h.teardown().await;
}

/// The time limit cuts the call that runs, so the call fails too: the wake-up
/// ends by its time limit.
#[tokio::test]
async fn a_time_limit_inside_a_database_call_keeps_the_code_of_the_time_limit() {
    let (h, begun) = begun_run().await;
    let run = begun.workflow_run_id;

    let reported = reported_end(&h, &begun, NEAR_LIMIT, |turn| async move {
        let _call = turn.phase.enter(WakeUpPhase::PerennialDbCall);
        turn.cancel.cancelled().await;
        DATABASE_CALL_FAILED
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

/// The cancel grace of a wake-up that does not stop in it.
const SHORT_GRACE: Duration = Duration::from_millis(200);
/// Longer than [`NEAR_LIMIT`] and [`SHORT_GRACE`] together.
const PAST_THE_GRACE: Duration = Duration::from_secs(30);

/// Runs the turn of `begun` with [`NEAR_LIMIT`], [`SHORT_GRACE`] and an engine
/// `body` that does not stop. Gives the phase that the stuck report names.
async fn phase_of_the_stuck_report<F, Fut>(
    h: &GraphTestHarness,
    begun: &BegunWakeUp,
    body: F,
) -> WakeUpPhase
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
        policy: WakeUpPolicy::new(
            NEAR_LIMIT,
            TIME_SLICE,
            Duration::ZERO,
            SHORT_GRACE,
            CRASH_LIMIT,
        )
        .expect("a valid policy"),
    };
    let committer = PostgresWakeUpCommitter::new(Arc::clone(&h.pool), StatementLog::Off);
    let (_worker, mut control) = mpsc::channel(1);
    let outcome = WakeUpHost::run_turn(&hosted, &committer, &mut control, body)
        .await
        .expect("the turn has an outcome");
    match outcome {
        WakeUpTurnOutcome::Stuck(stuck) => stuck.phase,
        other @ (WakeUpTurnOutcome::Ended { .. } | WakeUpTurnOutcome::EnginePanicked(_)) => {
            panic!("the wake-up is not stuck: {other:?}")
        }
    }
}

/// The stuck report names the phase in which the host gave up, not the one at the
/// time limit: a call of the database that does not end holds the wake-up itself;
/// after a call that ended in the grace, the code of the run does.
#[tokio::test]
async fn a_stuck_report_names_what_held_the_wake_up_at_the_end_of_its_grace() {
    let (h, begun) = begun_run().await;

    let in_the_call = phase_of_the_stuck_report(&h, &begun, |turn| async move {
        let _call = turn.phase.enter(WakeUpPhase::PerennialDbCall);
        tokio::time::sleep(PAST_THE_GRACE).await;
        DATABASE_CALL_FAILED
    })
    .await;
    assert_eq!(in_the_call, WakeUpPhase::PerennialDbCall);

    let in_the_code = phase_of_the_stuck_report(&h, &begun, |turn| async move {
        {
            let _call = turn.phase.enter(WakeUpPhase::PerennialDbCall);
            turn.cancel.cancelled().await;
        }
        tokio::time::sleep(PAST_THE_GRACE).await;
        DATABASE_CALL_FAILED
    })
    .await;
    assert_eq!(in_the_code, WakeUpPhase::ReplayOrUserCode);
    h.teardown().await;
}

/// The worker killed the child of a wake-up whose database call did not end: the
/// record takes the end, nobody is blamed at a crash limit of 1, and the run is due
/// again.
#[tokio::test]
async fn the_kill_for_a_database_call_that_does_not_end_blames_nobody() {
    let (h, begun) = begun_run().await;
    let run = begun.workflow_run_id;
    let request = WakeUpCrashRecordRequest {
        workflow_run_id: run,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        crash_limit: CRASH_LIMIT,
        failure: WakeUpFailureKind::UnblamedSeatEnd {
            ended_how: SeatEndCode::TimeLimitInDatabaseCall,
            exit: None,
            steps_recorded: StepsRecorded::CountFromJournal,
            next_due_at: None,
            next_route_id: None,
        },
    };

    let written = record_wake_up_crash_or_quarantine(&h.pool, StatementLog::Off, &request)
        .await
        .expect("the worker writes the end");

    assert_eq!(written, WakeUpReleaseOutcome::Released);
    assert_eq!(
        EndFacts::read(&h, run).await,
        EndFacts::unblamed(SeatEndCode::TimeLimitInDatabaseCall)
    );
    make_due_now(&h, run).await;
    let again = h.begin_next_wake_up_of(FLOW).await;
    assert_eq!(again.workflow_run_id, run);
    h.teardown().await;
}
