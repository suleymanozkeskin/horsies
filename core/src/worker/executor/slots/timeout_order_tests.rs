//! The timeout write of a row in each state and its replay, the bound
//! of the wait for a killed child, and the end of an isolated task whose
//! body returned.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::outcome_tests::{make_claimed_task, seed_codes};
use super::report_tests::{
    attempt_entry_count, close, stored_end, timed_out, writer_of, TIMEOUT_RETRY_OPTIONS,
};
use super::scripted::{
    answer_of, boot, isolated_config, isolated_init, ok_envelope, read_frame, reported, send,
    shell, start_isolated, submit_isolated, task, SPAWNER_STOP_WAIT,
};
use super::*;
use crate::worker::executor::protocol::{BodyEnd, BodyReturnedFrame, ChildFrame};
use crate::worker::executor::supervisor::{Spawner, CHILD_KILL_WAIT};
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::core::reported_work::{LeftoverName, LoopHoldsTasks};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

// ---------------------------------------------------------------------------
// Bounds
// ---------------------------------------------------------------------------

/// After the kill at a deadline, the slot waits at most as long as the
/// worker parent waits for the exit of a killed child
/// ([`super::booting::lost_after_kill`]): one value, `CHILD_KILL_WAIT_MICROS`.
#[test]
fn the_wait_for_the_exit_of_a_killed_child_has_the_kill_bound() {
    assert_eq!(
        CHILD_KILL_WAIT,
        Duration::from_micros(perennial_core_model::core::defaults::CHILD_KILL_WAIT_MICROS)
    );
    assert_eq!(CHILD_KILL_WAIT, Duration::from_secs(5));
}

/// The leftover backstop follows from its named parts: the task's left-work
/// grace, the cancel rounds, and the margin.
#[test]
fn the_leftover_backstop_is_the_longest_child_end_and_the_margin() {
    use super::isolated::{isolated_leftover_backstop, longest_leftover_end};
    use super::seat_runs::SHARED_BACKSTOP_MARGIN;
    use crate::worker::executor::protocol::CancelGraceMicros;
    use perennial_core_model::core::reported_work::STUCK_REPORT_DELAY;
    use perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS;

    for micros in [DEFAULT_CANCEL_GRACE_MICROS, 3_000_000, 5_000_000] {
        let grace = CancelGraceMicros::new(micros).unwrap();
        let grace_duration = Duration::from_micros(micros);
        assert_eq!(
            longest_leftover_end(grace),
            grace_duration + STUCK_REPORT_DELAY
        );
        assert_eq!(
            isolated_leftover_backstop(grace),
            longest_leftover_end(grace) + SHARED_BACKSTOP_MARGIN
        );
    }
}

/// The times of the leftover backstop and its parts for the default 5 s grace
/// and a declared 1 s grace.
#[test]
fn the_leftover_backstop_keeps_its_time() {
    use super::isolated::{isolated_leftover_backstop, longest_leftover_end};
    use super::seat_runs::SHARED_BACKSTOP_MARGIN;
    use crate::worker::executor::protocol::CancelGraceMicros;
    use perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS;

    let default_grace = CancelGraceMicros::new(DEFAULT_CANCEL_GRACE_MICROS).unwrap();
    let one_second_grace = CancelGraceMicros::new(1_000_000).unwrap();
    assert_eq!(SHARED_BACKSTOP_MARGIN, Duration::from_secs(10));
    assert_eq!(
        longest_leftover_end(default_grace),
        Duration::from_millis(5_300)
    );
    assert_eq!(
        isolated_leftover_backstop(default_grace),
        Duration::from_millis(15_300)
    );
    assert_eq!(
        longest_leftover_end(one_second_grace),
        Duration::from_millis(1_300)
    );
    assert_eq!(
        isolated_leftover_backstop(one_second_grace),
        Duration::from_millis(11_300)
    );
}

// ---------------------------------------------------------------------------
// A second return
// ---------------------------------------------------------------------------

/// A second return report of one task is out of turn; the child is
/// killed, and the task ends with what its body returned first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_return_report_kills_the_child_and_keeps_the_first_return() {
    let first = task(1, ExecutionMode::Isolated);
    let returned = |value| {
        ChildFrame::BodyReturned(BodyReturnedFrame {
            task_id: first.task_id,
            returned: BodyEnd::Result(ok_envelope(value)),
            left: LoopHoldsTasks::new(
                std::num::NonZeroU64::MIN,
                vec![LeftoverName::cut("_write_after")],
            )
            .unwrap(),
            started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
        })
    };
    let script = format!(
        "{}{}{}exec sleep 60",
        boot(&isolated_init()),
        read_frame(),
        send(&[returned(1), returned(2)]),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = start_isolated(&spawner, 1, isolated_config(shell(&script)));

    let answer = answer_of(submit_isolated(&pool, &first, IsolatedDeadline::NoDeadline)).await;

    assert_eq!(answer, reported(1));
    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

// ---------------------------------------------------------------------------
// The timeout write of a row in each state
// ---------------------------------------------------------------------------

/// A timeout fails a running row once with `TASK_TIMEOUT` and its text; the
/// same end sent again writes nothing more.
#[tokio::test]
async fn a_timeout_fails_a_running_row_once_and_its_replay_writes_nothing() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = writer_of(&fx);
    let claimed = make_claimed_task(&fx, 3, 1, None).await;
    let end = || timed_out(RetryPlacement::SameClass, TimeoutCancel::NoSignal);

    let first = writer.settle(&claimed, end()).await;
    let after_first = stored_end(&fx, &claimed).await;
    let replay = writer.settle(&claimed, end()).await;

    let written = Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed));
    assert_eq!((first, replay), (written, written));
    let stored = after_first.expect("an end row");
    assert_eq!(stored.outcome, RunEndKind::Failed.to_db_code());
    assert_eq!(stored.code.as_deref(), Some("TASK_TIMEOUT"));
    assert_eq!(
        stored.message.as_deref(),
        Some("Task timed out after 1000000 microseconds")
    );
    assert_eq!(stored_end(&fx, &claimed).await, Some(stored));
    close(&writer).await;
}

/// A timeout of a row that was claimed and never begun changes nothing: the
/// end statement finds no running attempt.
#[tokio::test]
async fn a_timeout_of_a_claimed_row_that_never_began_changes_nothing() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = writer_of(&fx);
    let claimed = make_claimed_task(&fx, 2, 1, None).await;

    let settled = writer
        .settle(
            &claimed,
            timed_out(RetryPlacement::SameClass, TimeoutCancel::NoSignal),
        )
        .await;

    assert_eq!(settled, Settlement::NotHeld);
    assert_eq!(stored_end(&fx, &claimed).await, None);
    assert_eq!(attempt_entry_count(&fx, &claimed).await, 1);
    close(&writer).await;
}

/// The timeout write of a row that a later claim holds changes nothing.
#[tokio::test]
async fn a_timeout_of_a_row_this_claim_does_not_hold_changes_nothing() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = writer_of(&fx);
    let base = make_claimed_task(&fx, 3, 1, None).await;
    let stale = ClaimedTask {
        claim_generation: base.claim_generation.saturating_add(999),
        ..base.clone()
    };

    let settled = writer
        .settle(
            &stale,
            timed_out(RetryPlacement::SameClass, TimeoutCancel::NoSignal),
        )
        .await;

    assert_eq!(settled, Settlement::NotHeld);
    assert_eq!(stored_end(&fx, &base).await, None);
    assert_eq!(attempt_entry_count(&fx, &base).await, 1);
    close(&writer).await;
}

/// A timeout whose stored policy names `TASK_TIMEOUT` schedules the next
/// attempt on its placement: the row stays live, one attempt on.
#[tokio::test]
async fn a_timeout_with_a_policy_for_its_code_schedules_the_next_attempt() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = writer_of(&fx);
    let claimed = make_claimed_task(&fx, 3, 3, Some(TIMEOUT_RETRY_OPTIONS)).await;

    let settled = writer
        .settle(
            &claimed,
            timed_out(RetryPlacement::SameClass, TimeoutCancel::NoSignal),
        )
        .await;

    assert!(
        matches!(
            settled,
            Settlement::Written(WrittenEnd::RetryScheduled { retry_count: 1, .. })
        ),
        "{settled:?}"
    );
    let (state, attempt): (i16, i16) = sql::query_as(
        "SELECT state, attempt FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(claimed.task_id)
    .fetch_one(&fx.pool)
    .await
    .expect("read the queue entry");
    assert_eq!((state, attempt), (1, 2));
    assert_eq!(stored_end(&fx, &claimed).await, None);
    close(&writer).await;
}
