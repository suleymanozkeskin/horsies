//! The write of each attempt end where the database cannot be reached, and
//! the ends that send no statement:
//!
//! - an end that writes nothing (a lost claim, an end that is not known at
//!   the stop of the worker) sends no statement and is never held;
//! - an end write and a release that cannot reach the database are held and
//!   sent again until they were held for the self-stop bound `T_self`; then
//!   the worker is asked to stop by the liveness rule, and the log names the
//!   task run and never the result;
//! - an error that no send can clear is not sent again;
//! - a held end or release whose database is cut by the TCP fault proxy is
//!   sent again and written once when the database answers again.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::*;
use crate::worker::executor::protocol::{FailureDetail, ProcessId};
use crate::worker::held_ends::{test_held_ends_on, HeldEnds};
use crate::worker::liveness::{EndPathStop, EndPathStopSeen, LivenessState};
use crate::worker::reconnect_flush::LockRegains;
use perennial_core_durable::durable::inline_step::END_RESEND_FIRST_WAIT;
use perennial_core_model::core::config::payload::PayloadPolicy;
use perennial_core_model::events::{LostClaimEnd, SpanEndState};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::test_support::fault_proxy::TaskFaultProxy;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::LogCapture;

/// No server listens on port 1: each connect is refused at once, a failure
/// that may clear.
const NO_SERVER_URL: &str = "postgresql://perennial@127.0.0.1:1/perennial";

/// `T_self` of the writers of these tests.
const SELF_STOP_AFTER: Duration = Duration::from_secs(2);

/// The longest a settlement runs past `T_self`: the last statement, which
/// fails at once on a refused connect, and the scheduling of the test.
const PAST_THE_BOUND: Duration = Duration::from_secs(1);

/// How long the fault proxy keeps the database cut off.
const CUT_FOR: Duration = Duration::from_millis(1_200);

/// The longest a settlement through the fault proxy may take.
const PROXY_SETTLE_BOUND: Duration = Duration::from_secs(30);

/// The text of the result of the success writes of these tests, to find it
/// in any log line.
const RESULT_TEXT: &str = "the-result-text-that-no-log-line-carries";

fn liveness() -> LivenessState {
    LivenessState::new(CancellationToken::new())
}

/// The outcome writer of worker 1 on `url`, holding its ends in `ends`.
fn writer_on(url: &str, ends: HeldEnds) -> OutcomeWriter {
    OutcomeWriter::new(
        Arc::new(perennial_core_store::broker::pools::session_core_pool_for_test_url(url, 1)),
        StatementLog::Off,
        1,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(url),
        ends,
    )
}

/// A writer on a database that cannot be reached, with `T_self` of
/// [`SELF_STOP_AFTER`] on the liveness gate of `state`.
fn unreachable_writer(state: &LivenessState) -> (OutcomeWriter, HeldEnds) {
    let ends = test_held_ends_on(state.gate(), LockRegains::new(), SELF_STOP_AFTER);
    (writer_on(NO_SERVER_URL, ends.clone()), ends)
}

/// A claimed task with its own id, no retry policy.
fn claimed_now() -> ClaimedTask {
    ClaimedTask {
        task_id: Uuid::new_v4(),
        ..task(ExecutionMode::Isolated, "{}")
    }
}

fn reported_value() -> AttemptEnd {
    AttemptEnd::Result {
        result: ReportedResult::of_envelope_text(format!(
            r#"{{"__h_task_result__":true,"ok":"{RESULT_TEXT}","err":null}}"#
        )),
        start: perennial_core_model::events::AttemptStart::Reported {
            started_at: chrono::DateTime::<Utc>::UNIX_EPOCH,
        },
    }
}

/// The end of a body that saw the stop request of a worker drain and returned.
fn returned_at_a_drain() -> AttemptEnd {
    AttemptEnd::ReleasedAtDrain {
        start: perennial_core_model::events::AttemptStart::Reported {
            started_at: chrono::DateTime::<Utc>::UNIX_EPOCH,
        },
    }
}

/// A failure end: the run ended at its deadline in its child
/// (`TASK_TIMEOUT`), no retry.
fn failed() -> AttemptEnd {
    AttemptEnd::TimedOut {
        timeout: crate::worker::executor::protocol::TaskTimeoutMicros::new(1_000_000)
            .expect("a timeout in its bounds"),
        retry: RetryPlacement::SameClass,
        cancel: TimeoutCancel::NoSignal,
        seen: crate::worker::executor::slots::TimeoutSeen::ReportedByChild {
            start: perennial_core_model::events::AttemptStart::Reported {
                started_at: chrono::DateTime::<Utc>::UNIX_EPOCH,
            },
        },
    }
}

/// An end of a run whose claim was lost sends no statement: the worker owes
/// no write.
#[tokio::test]
async fn a_claim_lost_end_sends_no_statement() {
    let state = liveness();
    let (writer, ends) = unreachable_writer(&state);
    let started = Instant::now();
    for end in [
        AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled),
        AttemptEnd::ClaimLost(LostClaimEnd::ChildLost),
    ] {
        let label = format!("{end:?}");
        assert_eq!(
            writer.settle(&claimed_now(), end).await,
            Settlement::NotHeld,
            "{label}"
        );
        assert_eq!(ends.ends_in_flight(), 0, "{label}");
    }
    assert!(started.elapsed() < END_RESEND_FIRST_WAIT);
}

/// An end that is not known (the worker stopped before the exit of the child
/// was seen) writes nothing: a reaper decides the row.
#[tokio::test]
async fn an_end_that_is_not_known_is_left_to_recovery() {
    let state = liveness();
    let (writer, ends) = unreachable_writer(&state);
    let settled = writer
        .settle(
            &claimed_now(),
            AttemptEnd::EndUnknown {
                pid: ProcessId::new(11).expect("a pid above zero"),
            },
        )
        .await;
    assert_eq!(settled, Settlement::LeftToRecovery);
    assert_eq!(ends.ends_in_flight(), 0);
}

/// A release that cannot reach the database is held and sent again, as an
/// end, until it was held for `T_self`: the release does not read as written,
/// the worker is asked to stop by the liveness rule, and the hold ends. The
/// failure is logged once with the task.
#[tokio::test]
async fn a_release_that_cannot_reach_the_database_is_held_until_t_self_and_stops_the_worker() {
    let capture = LogCapture::new();
    let _default = capture.set_default();
    for end in [
        AttemptEnd::NotDispatched(NotRunCause::QueueFull),
        returned_at_a_drain(),
    ] {
        let label = format!("{end:?}");
        let state = liveness();
        let (writer, ends) = unreachable_writer(&state);
        let claimed = claimed_now();
        let started = Instant::now();

        let settled = writer.settle(&claimed, end).await;

        let elapsed = started.elapsed();
        assert_eq!(settled, Settlement::LeftToRecovery, "{label}");
        assert!(
            elapsed >= SELF_STOP_AFTER && elapsed < SELF_STOP_AFTER + PAST_THE_BOUND,
            "{label}: {elapsed:?}"
        );
        let logged = capture.lines_starting(
            tracing::Level::ERROR,
            &format!("the release of the claim of task run {}", claimed.task_id),
        );
        assert_eq!(logged.len(), 1, "{label}: {logged:?}");
        assert!(
            matches!(
                state.end_path_stop(),
                EndPathStopSeen::Requested(EndPathStop::PastSelfStop {
                    subject: crate::worker::held_ends::EndSubject::TaskRun(task_run_id),
                    ..
                }) if task_run_id == claimed.task_id
            ),
            "{label}: {:?}",
            state.end_path_stop()
        );
        assert_eq!(ends.ends_in_flight(), 0, "{label}");
    }
}

/// The release of a body that returned at a worker drain, whose database the
/// fault proxy cuts off, is sent again while the cut lasts and applied once
/// when the database answers again: the same attempt waits in the queue, and
/// one row says that the worker released it. The worker is not asked to stop.
#[tokio::test]
async fn a_release_at_a_drain_is_sent_again_through_a_cut_database_and_applied_once() {
    let fx = TaskSendFixture::new().await;
    super::super::outcome_tests::seed_codes(&fx).await;
    let claimed = super::super::outcome_tests::make_claimed_task(&fx, 3, 1, None).await;
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let url = proxy.proxy_url_for(fx.pool.url());
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), LockRegains::new(), PROXY_SETTLE_BOUND);
    let writer = OutcomeWriter::new(
        Arc::new(perennial_core_store::broker::pools::session_core_pool_for_test_url(&url, 1)),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(&url),
        ends.clone(),
    );
    proxy.cut_connections();

    let (settled, ()) = tokio::join!(
        tokio::time::timeout(
            PROXY_SETTLE_BOUND,
            writer.settle(&claimed, returned_at_a_drain())
        ),
        async {
            tokio::time::sleep(CUT_FOR).await;
            proxy.restore_connections();
        },
    );

    let left: (i16, i16, i64) = sql::query_as(
        "SELECT q.state, q.attempt, \
                (SELECT count(*) FROM perennial.perennial_attempt_drain_releases d \
                 WHERE d.task_run_id = q.task_run_id) \
         FROM perennial.perennial_attempt_queue q WHERE q.task_run_id = $1",
    )
    .bind(claimed.task_id)
    .fetch_one(&fx.pool)
    .await
    .expect("the entry stays");
    assert_eq!(left, (1, 1, 1), "attempt 1 waits again, released once");
    assert_eq!(
        settled.expect("the settle ends within its bound"),
        Settlement::Written(WrittenEnd::ClaimReleased)
    );
    assert!(
        proxy.refused_connections() >= 2,
        "{}",
        proxy.refused_connections()
    );
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
    assert_eq!(ends.ends_in_flight(), 0);
    drop(proxy);
}

/// An end write that cannot reach the database is held and sent again
/// (after 0.5 s and 1 s) until it was held for `T_self`; then the worker is
/// asked to stop by the liveness rule, the end settles as a span that ended
/// with the row unchanged, and its hold ends. The log names the task run
/// and never carries the result.
#[tokio::test]
async fn a_write_that_cannot_reach_the_database_is_held_until_t_self_and_stops_the_worker() {
    let capture = LogCapture::new();
    let _default = capture.set_default();
    for end in [failed(), reported_value()] {
        let label = format!("{end:?}");
        let state = liveness();
        let (writer, ends) = unreachable_writer(&state);
        let claimed = claimed_now();
        let started = Instant::now();

        let settled = writer.settle(&claimed, end).await;

        let elapsed = started.elapsed();
        assert_eq!(
            settled,
            Settlement::EndWriteSpanEnded(SpanEndState::RowUnchanged),
            "{label}"
        );
        assert!(elapsed >= SELF_STOP_AFTER, "{label}: {elapsed:?}");
        assert!(
            elapsed < SELF_STOP_AFTER + PAST_THE_BOUND,
            "{label}: {elapsed:?}"
        );
        assert!(
            matches!(
                state.end_path_stop(),
                EndPathStopSeen::Requested(EndPathStop::PastSelfStop {
                    subject: crate::worker::held_ends::EndSubject::TaskRun(task_run_id),
                    ..
                }) if task_run_id == claimed.task_id
            ),
            "{label}: {:?}",
            state.end_path_stop()
        );
        assert!(!state.is_claim_allowed(), "{label}");
        assert_eq!(ends.ends_in_flight(), 0, "{label}");
        let stopped = capture.lines_starting(
            tracing::Level::ERROR,
            &format!("the end of task run {} was not written", claimed.task_id),
        );
        assert_eq!(stopped.len(), 1, "{label}: {stopped:?}");
    }
    for event in capture.events() {
        assert!(
            !format!("{event:?}").contains(RESULT_TEXT),
            "a log line carries the result: {event:?}"
        );
    }
}

/// A write error that cannot clear (the database does not exist) is not
/// sent again, and the end does not read as written; the worker is not
/// asked to stop.
#[tokio::test]
async fn a_write_error_that_cannot_clear_is_not_sent_again() {
    let missing = perennial_core_store::test_support::with_database(
        &perennial_core_store::test_support::server_url(),
        &format!("perennial_p2_missing_{}", Uuid::new_v4().simple()),
    );
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), LockRegains::new(), SELF_STOP_AFTER);
    let writer = writer_on(&missing, ends.clone());
    let started = Instant::now();

    let settled = writer.settle(&claimed_now(), failed()).await;

    assert_eq!(settled, Settlement::WriteFailed);
    assert!(
        started.elapsed() < END_RESEND_FIRST_WAIT,
        "a resend wait passed: {:?}",
        started.elapsed()
    );
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
    assert_eq!(ends.ends_in_flight(), 0);
}

/// A held end whose database the fault proxy cuts off is sent again while
/// the cut lasts, and written once when the database answers again: the
/// task run has one end row, the worker is not asked to stop, and the hold
/// ends.
#[tokio::test]
async fn a_held_end_is_sent_again_through_a_cut_database_and_written_once() {
    let fx = TaskSendFixture::new().await;
    super::super::outcome_tests::seed_codes(&fx).await;
    let claimed = super::super::outcome_tests::make_claimed_task(&fx, 3, 1, None).await;
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), LockRegains::new(), PROXY_SETTLE_BOUND);
    let writer = OutcomeWriter::new(
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(
                &proxy.proxy_url_for(fx.pool.url()),
                1,
            ),
        ),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(
            &proxy.proxy_url_for(fx.pool.url()),
        ),
        ends.clone(),
    );
    proxy.cut_connections();
    let started = Instant::now();

    let (settled, ()) = tokio::join!(
        tokio::time::timeout(
            PROXY_SETTLE_BOUND,
            writer.settle(&claimed, reported_value())
        ),
        async {
            tokio::time::sleep(CUT_FOR).await;
            proxy.restore_connections();
        },
    );

    let settled = settled.expect("the settle ends within its bound");
    assert_eq!(
        settled,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
    );
    assert!(started.elapsed() >= CUT_FOR, "{:?}", started.elapsed());
    assert!(
        proxy.refused_connections() >= 2,
        "{}",
        proxy.refused_connections()
    );
    let end_rows: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
    )
    .bind(claimed.task_id)
    .fetch_one(&fx.pool)
    .await
    .expect("count the end rows");
    assert_eq!(end_rows, 1);
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
    assert_eq!(ends.ends_in_flight(), 0);
    drop(proxy);
}

/// A failure write on a row that this claim no longer holds writes
/// nothing: the fence refuses it.
#[tokio::test]
async fn a_failure_write_on_a_row_this_claim_does_not_hold_writes_nothing() {
    let fx = TaskSendFixture::new().await;
    super::super::outcome_tests::seed_codes(&fx).await;
    let mut stale = super::super::outcome_tests::make_claimed_task(&fx, 3, 1, None).await;
    stale.claim_generation += 999;
    let state = liveness();
    let ends = test_held_ends_on(state.gate(), LockRegains::new(), SELF_STOP_AFTER);
    let writer = OutcomeWriter::new(
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 1),
        ),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
        ends,
    );

    let settled = writer.settle(&stale, failed()).await;

    assert_eq!(settled, Settlement::NotHeld);
    let (state_now, ends_count): (i16, i64) = sql::query_as(
        "SELECT q.state, (SELECT count(*) FROM perennial.perennial_task_run_ends e WHERE e.task_run_id = $1) \
         FROM perennial.perennial_attempt_queue q WHERE q.task_run_id = $1",
    )
    .bind(stale.task_id)
    .fetch_one(&fx.pool)
    .await
    .expect("the entry stays");
    assert_eq!((state_now, ends_count), (3, 0));
}

/// An end of an attempt with no fence (a claim generation of 0, which no
/// claim gives) is a defect of the caller: the writer fails loud with the
/// task run and the cause, and never reads it as a failed write.
#[tokio::test]
#[should_panic(expected = "has no attempt fence")]
async fn an_end_with_no_attempt_fence_fails_loud() {
    let state = liveness();
    let (writer, _ends) = unreachable_writer(&state);
    let defective = ClaimedTask {
        claim_generation: 0,
        ..claimed_now()
    };
    let _settled = writer.settle(&defective, failed()).await;
}
