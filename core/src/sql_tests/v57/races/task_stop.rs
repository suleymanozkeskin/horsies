//! Races of the stop request of a running task run (a cancel with the scope
//! `StopIfRunning`) against the worker's end of the attempt, its retry
//! included, and against the reaper of the attempt's dead worker. The entry
//! row orders them: the second one waits for the first one's row lock.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{count, wait_until_blocked_by, LockWait};
use super::support::{checkout_statement, pid_in};
use super::task_support::{
    end_row, entry_state, plain_item, register_built_in_codes, retry_on_worker_loss, sent,
    take_entry, EndRow,
};
use perennial_core_db::db::IsolationLevel;
use perennial_core_model::catalog::{RunEndKind, SeatEndCode};
use perennial_core_model::core::lifecycle::{AttemptFence, AttemptQueueState};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::task_run_cancel::test_cancels::cancel_of;
use perennial_core_store::broker::task_run_cancel::{
    cancel_task_run, cancel_task_run_in_tx, CancelScope, CancelTaskRunCause, CancelTaskRunOutcome,
    CancelWrites,
};
use perennial_core_store::broker::terminalization::{
    end_task_run, end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome,
    EndTaskRunRetry,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_worker::worker::recovery::{
    reap_unreaped_workers, ReapWorkersOptions, ReapWorkersReport, TaskEndDeadWorkerReleaser,
};

/// The end of an attempt that a stop request reached: cancelled by the task
/// run cancel, with no result, whoever writes it; `ended_how` names how its
/// body ended on its seat.
fn stopped_end(ended_how: i16) -> EndRow {
    EndRow {
        outcome: 3,
        ended_by: 3,
        ended_how: Some(ended_how),
        error_code: Some("TASK_CANCELLED".to_owned()),
        result_stored: false,
    }
}

/// The attempts of the task runs of these races.
const MAX_ATTEMPTS: i16 = 3;

/// A begun first attempt of a new plain task run that has attempts left.
async fn begun_attempt(fx: &TaskSendFixture, observer: &Client) -> AttemptFence {
    let mut item = plain_item(fx, "stop");
    item.max_attempts = MAX_ATTEMPTS;
    let (task_run, _limit) = sent(fx, &item).await;
    take_entry(fx, observer, task_run, 3).await
}

/// Runs `waiter` while an operator's stop request of `task_run` holds the
/// entry row with its change not committed; commits the stop request once
/// `waiter` waits for it. Returns the waiter's output.
async fn beside_a_held_stop_request<T>(
    fx: &TaskSendFixture,
    observer: &Client,
    task_run: Uuid,
    waiter: impl std::future::Future<Output = T>,
) -> T {
    let cancel = cancel_of(
        task_run,
        Some(fx.period_14d_class),
        CancelTaskRunCause::Operator,
        CancelScope::StopIfRunning,
    );
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let stopper = pid_in(&mut tx, deadline).await;
    let (requested, writes) = cancel_task_run_in_tx(&mut tx, StatementLog::Off, &cancel, deadline)
        .await
        .expect("the stop request");
    assert!(
        matches!(requested, CancelTaskRunOutcome::CancelRequested { .. }),
        "got {requested:?}"
    );
    assert_eq!(writes, CancelWrites::WrittenWithNotice);
    assert_eq!(
        entry_state(observer, task_run).await,
        Some(3),
        "a reader sees the attempt begun until the stop request commits"
    );
    let (output, ()) = tokio::join!(waiter, async {
        let _waits = wait_until_blocked_by(observer, stopper, LockWait::Row).await;
        tx.commit(deadline).await.expect("commit the stop request");
    });
    output
}

#[tokio::test]
async fn a_worker_end_that_waits_for_a_held_stop_request_writes_the_cancelled_end_with_no_result() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let fence = begun_attempt(&fx, &observer).await;
    let item = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(b"{}".to_vec()));
    let ended = beside_a_held_stop_request(&fx, &observer, fence.task_run_id, async {
        end_task_run(
            &fx.core,
            StatementLog::Off,
            None,
            &item,
            EndBatchOptions::default(),
            None,
        )
        .await
    })
    .await;
    assert!(
        matches!(
            ended,
            Ok(EndTaskRunItemOutcome::Applied {
                next_attempt: None,
                ..
            })
        ),
        "got {ended:?}"
    );
    assert_eq!(end_row(&observer, fence.task_run_id).await, stopped_end(19));
    assert_eq!(entry_state(&observer, fence.task_run_id).await, None);
}

#[tokio::test]
async fn a_stop_request_that_waits_for_a_held_worker_end_answers_the_completed_end_and_writes_nothing(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let fence = begun_attempt(&fx, &observer).await;
    let item = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(b"{}".to_vec()));
    let cancel = cancel_of(
        fence.task_run_id,
        Some(fx.period_14d_class),
        CancelTaskRunCause::Operator,
        CancelScope::StopIfRunning,
    );
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let worker = pid_in(&mut tx, deadline).await;
    let written = end_task_run_batch_in_tx(
        &mut tx,
        StatementLog::Off,
        None,
        std::slice::from_ref(&item),
        EndBatchOptions::default(),
        deadline,
    )
    .await
    .expect("the worker's end");
    assert!(written
        .results
        .iter()
        .all(|(_, outcome)| outcome.is_applied_or_already()));
    let (answer, ()) = tokio::join!(
        cancel_task_run(&fx.core, StatementLog::Off, &cancel, None),
        async {
            let _waits = wait_until_blocked_by(&observer, worker, LockWait::Row).await;
            tx.commit(deadline).await.expect("commit the worker's end");
        }
    );
    assert!(
        matches!(
            answer,
            Ok(CancelTaskRunOutcome::AlreadyEnded {
                outcome: RunEndKind::Completed,
                ..
            })
        ),
        "got {answer:?}"
    );
    let end = end_row(&observer, fence.task_run_id).await;
    assert_eq!((end.outcome, end.ended_by, end.result_stored), (1, 1, true));
    let commands = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_operator_commands WHERE command_id = $1",
        &[&cancel.command_id],
    )
    .await;
    assert_eq!(commands, 0, "the stop request wrote nothing");
}

/// A retry replaces the entry of its attempt by the entry of the next one in
/// one transaction. A cancel that waits for it ends the task run at the next
/// attempt, which had not begun; it does not answer that the run is absent.
#[tokio::test]
async fn a_cancel_that_waits_for_a_held_retry_ends_the_task_run_before_its_next_attempt() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let fence = begun_attempt(&fx, &observer).await;
    let retry = EndTaskRunItem::worker_failed(
        fence,
        fx.period_14d_class,
        SeatEndCode::BodyEnded,
        None,
        "DECLARED_FAILURE",
        None,
        None,
        Some(EndTaskRunRetry {
            delay: Duration::ZERO,
            retry_route_id: None,
            next_suspect_count: None,
        }),
    );
    let cancel = cancel_of(
        fence.task_run_id,
        Some(fx.period_14d_class),
        CancelTaskRunCause::Operator,
        CancelScope::StopIfRunning,
    );
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let worker = pid_in(&mut tx, deadline).await;
    let written = end_task_run_batch_in_tx(
        &mut tx,
        StatementLog::Off,
        None,
        std::slice::from_ref(&retry),
        EndBatchOptions::default(),
        deadline,
    )
    .await
    .expect("the retry");
    assert!(written
        .results
        .iter()
        .all(|(_, outcome)| outcome.is_retry()));
    let (answer, ()) = tokio::join!(
        cancel_task_run(&fx.core, StatementLog::Off, &cancel, None),
        async {
            let _waits = wait_until_blocked_by(&observer, worker, LockWait::Row).await;
            tx.commit(deadline).await.expect("commit the retry");
        }
    );
    assert!(
        matches!(
            answer,
            Ok(CancelTaskRunOutcome::Cancelled {
                prior_state: AttemptQueueState::Waiting,
                ..
            })
        ),
        "got {answer:?}"
    );
    assert_eq!(entry_state(&observer, fence.task_run_id).await, None);
    let end = end_row(&observer, fence.task_run_id).await;
    assert_eq!((end.outcome, end.ended_by, end.ended_how), (3, 3, None));
}

#[tokio::test]
async fn a_reaper_that_waits_for_a_held_stop_request_ends_the_task_run_cancelled_with_no_retry_and_retries_a_lost_attempt_beside_it(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    register_built_in_codes(&observer).await;
    let stopped = begun_attempt(&fx, &observer).await;
    let lost = begun_attempt(&fx, &observer).await;
    for fence in [stopped, lost] {
        retry_on_worker_loss(&observer, fence.task_run_id).await;
    }
    let declared = observer
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1 AND dead_at IS NULL",
            &[&fx.ids.worker_id],
        )
        .await
        .expect("declare the worker dead");
    assert_eq!(declared, 1);
    let releaser = TaskEndDeadWorkerReleaser::new(
        perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
    );
    let reaped = beside_a_held_stop_request(&fx, &observer, stopped.task_run_id, async {
        reap_unreaped_workers(
            &fx.core,
            StatementLog::Off,
            ReapWorkersOptions::default(),
            Some(&releaser),
        )
        .await
    })
    .await;
    let report: ReapWorkersReport = reaped.expect("the reap");
    assert_eq!(report.total_begun_attempts_handled(), 2);
    assert_eq!(
        end_row(&observer, stopped.task_run_id).await,
        stopped_end(10)
    );
    assert_eq!(
        entry_state(&observer, stopped.task_run_id).await,
        None,
        "no retry of the stopped attempt"
    );
    let retried = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 AND attempt = 2",
        &[&lost.task_run_id],
    )
    .await;
    assert_eq!(
        retried, 1,
        "the reaper's read admits a retry of a lost attempt"
    );
}
