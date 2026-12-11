//! Live PostgreSQL tests of the task run cancel: each entry state, the scope,
//! the command id probe and the operator command row.

use super::test_cancels::cancel_of;
use super::*;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::terminalization::end_task_run;
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::history::identity::uuid7::mint_task_id;
use crate::core::lifecycle::AttemptFence;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;

const STOP: CancelScope = CancelScope::StopIfRunning;
const NOT_RUNNING: CancelScope = CancelScope::OnlyIfNotRunning;
const OPERATOR: CancelTaskRunCause = CancelTaskRunCause::Operator;
const BY_RUN: CancelTaskRunCause = CancelTaskRunCause::ByRun;

async fn fixture() -> TaskSendFixture {
    let fx = TaskSendFixture::new().await;
    for (id, code) in [(3001_i32, "TASK_CANCELLED"), (3002_i32, "CANCELLED_BY_RUN")] {
        sql::query(
            "INSERT INTO horsies.horsies_error_codes (error_code_id, code) \
             VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
        )
        .bind(id)
        .bind(code)
        .execute(&fx.pool)
        .await
        .unwrap();
    }
    fx
}

async fn send_plain(fx: &TaskSendFixture, tag: &str) -> Uuid {
    let cfg = PrepareSendConfig::default();
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, tag.as_bytes().to_vec());
    let prepared = prepare_task_send(&item, &cfg).unwrap();
    match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

/// A cancel of `task_run_id` in the fixture's class with a fresh command id.
fn cancel(
    fx: &TaskSendFixture,
    task_run_id: Uuid,
    cause: CancelTaskRunCause,
    scope: CancelScope,
) -> TaskRunCancel {
    cancel_of(task_run_id, Some(fx.period_14d_class), cause, scope)
}

async fn run(fx: &TaskSendFixture, cancel: &TaskRunCancel) -> CancelTaskRunOutcome {
    cancel_task_run(&fx.core, StatementLog::Off, cancel, None)
        .await
        .unwrap()
}

/// Moves the entry of `task_run_id` to `state` (2 claimed, 3 begun) with a new
/// claim generation, and returns the generation.
async fn claim_entry(fx: &TaskSendFixture, task_run_id: Uuid, state: i16) -> i64 {
    sql::query_scalar(
        "UPDATE horsies.horsies_attempt_queue \
         SET state = $3, worker_id = $2, \
             claim_generation = nextval('horsies.horsies_claim_generation'), \
             claimed_at = horsies.horsies_now(), \
             begun_at = CASE WHEN $3 = 3 THEN horsies.horsies_now() ELSE NULL END, \
             lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fx.ids.worker_id)
    .bind(state)
    .fetch_one(&fx.pool)
    .await
    .unwrap()
}

/// The operator command row of a command id: its kind, answer and issuer.
async fn command_row(fx: &TaskSendFixture, command_id: Uuid) -> Option<(i16, i16, Option<Uuid>)> {
    sql::query_as::<(i16, i16, Option<Uuid>)>(
        "SELECT kind, answer, issued_by_run_id FROM horsies.horsies_operator_commands WHERE command_id = $1",
    )
    .bind(command_id)
    .fetch_optional(&fx.pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn a_cancel_of_an_absent_task_run_answers_absent_and_a_waiting_one_ends_cancelled_once() {
    let fx = fixture().await;
    let absent = cancel(&fx, mint_task_id().unwrap(), OPERATOR, STOP);
    assert_eq!(run(&fx, &absent).await, CancelTaskRunOutcome::TaskAbsent);

    let waiting = send_plain(&fx, "cancel-waiting").await;
    assert!(matches!(
        run(&fx, &cancel(&fx, waiting, OPERATOR, STOP)).await,
        CancelTaskRunOutcome::Cancelled {
            prior_state: AttemptQueueState::Waiting,
            ..
        }
    ));
    assert!(matches!(
        run(&fx, &cancel(&fx, waiting, OPERATOR, STOP)).await,
        CancelTaskRunOutcome::AlreadyEnded {
            outcome: RunEndKind::Cancelled,
            ..
        }
    ));
}

#[tokio::test]
async fn a_cancel_by_a_run_of_a_claimed_task_run_ends_it_with_the_run_cause() {
    let fx = fixture().await;
    let claimed = send_plain(&fx, "cancel-claimed").await;
    let _generation = claim_entry(&fx, claimed, 2).await;
    assert!(matches!(
        run(&fx, &cancel(&fx, claimed, BY_RUN, STOP)).await,
        CancelTaskRunOutcome::Cancelled {
            prior_state: AttemptQueueState::Claimed,
            ..
        }
    ));
    let code: String = sql::query_scalar(
        "SELECT c.code FROM horsies.horsies_task_run_ends e \
         JOIN horsies.horsies_error_codes c ON c.error_code_id = e.error_code_id \
         WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
    )
    .bind(claimed)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(code, "CANCELLED_BY_RUN");
}

#[tokio::test]
async fn a_cancel_of_a_running_task_run_requests_its_stop_owes_the_notice_and_its_end_is_cancelled()
{
    let fx = fixture().await;
    let running = send_plain(&fx, "cancel-running").await;
    let generation = claim_entry(&fx, running, 3).await;
    assert!(matches!(
        run(&fx, &cancel(&fx, running, OPERATOR, STOP)).await,
        CancelTaskRunOutcome::CancelRequested { worker_id, claim_generation, .. }
            if worker_id == fx.ids.worker_id && claim_generation == generation
    ));
    let payload = format!(
        "{running} {generation} {}",
        AttemptEndedBy::TaskRunCancel.to_db_code()
    );
    let notices: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_notice_outbox WHERE channel = $1 AND payload = $2",
    )
    .bind(CANCEL_CHANNEL)
    .bind(&payload)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(notices, 1);
    assert!(matches!(
        run(&fx, &cancel(&fx, running, OPERATOR, STOP)).await,
        CancelTaskRunOutcome::AlreadyCancelling {
            stop_cause: AttemptEndedBy::TaskRunCancel,
            ..
        }
    ));
    let fence = AttemptFence::new(running, generation, fx.ids.worker_id, 1).unwrap();
    let end = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(b"x".to_vec()));
    let ended = end_task_run(
        &fx.core,
        StatementLog::Off,
        None,
        &end,
        EndBatchOptions::default(),
        None,
    )
    .await
    .unwrap();
    assert!(matches!(ended, EndTaskRunItemOutcome::Applied { .. }));
    assert!(matches!(
        run(&fx, &cancel(&fx, running, OPERATOR, STOP)).await,
        CancelTaskRunOutcome::AlreadyEnded {
            outcome: RunEndKind::Cancelled,
            ..
        }
    ));
}

#[tokio::test]
async fn the_scope_decides_a_running_cancel_and_a_stop_request_writes_its_command_row_with_answer_2(
) {
    let fx = fixture().await;
    let running = send_plain(&fx, "scope-running").await;
    let _generation = claim_entry(&fx, running, 3).await;
    let refused = cancel(&fx, running, OPERATOR, NOT_RUNNING);
    assert_eq!(
        run(&fx, &refused).await,
        CancelTaskRunOutcome::RefusedTaskRunning
    );
    assert_eq!(command_row(&fx, refused.command_id).await, None);
    let state: i16 =
        sql::query_scalar("SELECT state FROM horsies.horsies_attempt_queue WHERE task_run_id = $1")
            .bind(running)
            .fetch_one(&fx.pool)
            .await
            .unwrap();
    assert_eq!(state, 3, "the body still runs");

    let stop = cancel(&fx, running, OPERATOR, STOP);
    assert!(matches!(
        run(&fx, &stop).await,
        CancelTaskRunOutcome::CancelRequested { .. }
    ));
    assert_eq!(command_row(&fx, stop.command_id).await, Some((9, 2, None)));
    assert!(matches!(
        run(&fx, &stop).await,
        CancelTaskRunOutcome::AlreadyApplied {
            answer: StoredAnswer::StopRequested,
            ..
        }
    ));
    assert_eq!(
        run(&fx, &cancel(&fx, running, OPERATOR, NOT_RUNNING)).await,
        CancelTaskRunOutcome::RefusedTaskRunning,
        "a stopping body still runs"
    );
}

#[tokio::test]
async fn a_cancel_of_a_waiting_task_run_writes_its_command_row_and_its_repeat_answers_the_stored_answer(
) {
    let fx = fixture().await;
    let waiting = send_plain(&fx, "scope-waiting").await;
    let by_run = cancel(&fx, waiting, BY_RUN, NOT_RUNNING);
    assert!(matches!(
        run(&fx, &by_run).await,
        CancelTaskRunOutcome::Cancelled { .. }
    ));
    let CommandIssuer::TaskRun {
        task_run_id: issuer,
    } = by_run.issuer
    else {
        panic!("a cancel by a run")
    };
    assert_eq!(
        command_row(&fx, by_run.command_id).await,
        Some((9, 1, Some(issuer)))
    );
    assert!(matches!(
        run(&fx, &by_run).await,
        CancelTaskRunOutcome::AlreadyApplied {
            answer: StoredAnswer::Applied,
            ..
        }
    ));
    let another = cancel(&fx, waiting, OPERATOR, STOP);
    assert!(matches!(
        run(&fx, &another).await,
        CancelTaskRunOutcome::AlreadyEnded {
            outcome: RunEndKind::Cancelled,
            ..
        }
    ));
    assert_eq!(command_row(&fx, another.command_id).await, None);
}

#[tokio::test]
async fn a_task_runs_cancel_of_itself_is_refused_and_a_cancel_older_than_the_sweep_mark_is_lost() {
    let fx = fixture().await;
    let waiting = send_plain(&fx, "own-run").await;
    let mut own = cancel(&fx, waiting, OPERATOR, STOP);
    own.issuer = CommandIssuer::TaskRun {
        task_run_id: waiting,
    };
    assert_eq!(run(&fx, &own).await, CancelTaskRunOutcome::CommandOnOwnRun);

    let invalid = TaskRunCancel {
        operator_reason: String::new(),
        ..cancel(&fx, waiting, OPERATOR, STOP)
    };
    assert!(matches!(
        cancel_task_run(&fx.core, StatementLog::Off, &invalid, None).await,
        Err(CancelTaskRunError::Invalid(
            TaskRunCancelValidationError::ReasonLength { bytes: 0 }
        ))
    ));

    sql::query(
        "INSERT INTO horsies.horsies_sweep_marks (deleted_below, record_kind) \
         VALUES (horsies.horsies_now() + interval '1 day', 2) \
         ON CONFLICT (record_kind) DO UPDATE SET deleted_below = EXCLUDED.deleted_below",
    )
    .execute(&fx.pool)
    .await
    .unwrap();
    let absent = cancel(&fx, mint_task_id().unwrap(), OPERATOR, STOP);
    assert!(matches!(
        run(&fx, &absent).await,
        CancelTaskRunOutcome::RequestRecordLostToRetention { .. }
    ));
}
