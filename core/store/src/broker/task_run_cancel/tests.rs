//! Live PostgreSQL tests of the task run cancel: each entry state, the scope,
//! the command id probe and the operator command row.

use super::test_cancels::cancel_of;
use super::*;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::process_listener::CANCEL_CHANNEL;
use crate::broker::terminalization::{end_task_run, EndTaskRunRetry};
use crate::history::ddl::runtime_names::period_leaf_name;
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::history::identity::uuid7::mint_task_id;
use crate::test_support::broken_rows::{breach_text, change_one_row, lift_checks};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::lifecycle::AttemptFence;

const STOP: CancelScope = CancelScope::StopIfRunning;
const NOT_RUNNING: CancelScope = CancelScope::OnlyIfNotRunning;
const OPERATOR: CancelTaskRunCause = CancelTaskRunCause::Operator;
const BY_RUN: CancelTaskRunCause = CancelTaskRunCause::ByRun;

async fn fixture() -> TaskSendFixture {
    let fx = TaskSendFixture::new().await;
    for (id, code) in [(3001_i32, "TASK_CANCELLED"), (3002_i32, "CANCELLED_BY_RUN")] {
        sql::query(
            "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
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
    send_plain_with_attempts(fx, tag, 1).await
}

async fn send_plain_with_attempts(fx: &TaskSendFixture, tag: &str, max_attempts: i16) -> Uuid {
    let cfg = PrepareSendConfig::default();
    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, tag.as_bytes().to_vec());
    item.max_attempts = max_attempts;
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
        "UPDATE perennial.perennial_attempt_queue \
         SET state = $3, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), \
             begun_at = CASE WHEN $3 = 3 THEN perennial.perennial_now() ELSE NULL END, \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fx.ids.worker_id)
    .bind(state)
    .fetch_one(&fx.pool)
    .await
    .unwrap()
}

/// Gives every id range that covers `task_run_id`, of each class, the column
/// values `assignments`.
async fn change_covering_ranges(fx: &TaskSendFixture, task_run_id: Uuid, assignments: &str) {
    let changed = sql::query(&format!(
        "UPDATE perennial.perennial_partition_ranges SET {assignments} \
         WHERE lower_id <= $1 AND upper_id > $1"
    ))
    .bind(task_run_id)
    .execute(&fx.pool)
    .await
    .unwrap()
    .rows_affected();
    assert!(changed > 0, "no id range covers {task_run_id}");
}

/// The operator command row of a command id: its kind, answer and issuer.
async fn command_row(fx: &TaskSendFixture, command_id: Uuid) -> Option<(i16, i16, Option<Uuid>)> {
    sql::query_as::<(i16, i16, Option<Uuid>)>(
        "SELECT kind, answer, issued_by_run_id FROM perennial.perennial_operator_commands WHERE command_id = $1",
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
    assert_eq!(
        run(&fx, &absent).await,
        CancelTaskRunOutcome::TaskAbsent {
            reason: TaskAbsenceReason::RunNotFoundMayStillCommit
        }
    );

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
        "SELECT c.code FROM perennial.perennial_task_run_ends e \
         JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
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
        "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = $1 AND payload = $2",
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
    let state: i16 = sql::query_scalar(
        "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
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
        "INSERT INTO perennial.perennial_sweep_marks (deleted_below, record_kind) \
         VALUES (perennial.perennial_now() + interval '1 day', 2) \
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

/// The attempts of `task_run_id` as the history read gives them: the number
/// and the status of each.
async fn attempts_of(
    fx: &TaskSendFixture,
    task_run_id: Uuid,
) -> Vec<(i16, crate::history::reads::TaskAttemptEntryStatus)> {
    use crate::broker::history_reads::read_task_run_attempts;
    use crate::history::reads::TaskReadOutcome;

    let TaskReadOutcome::Found(read) =
        read_task_run_attempts(&fx.core, StatementLog::Off, task_run_id, None, None, None)
            .await
            .expect("the attempts read")
    else {
        panic!("the task run has attempts");
    };
    read.attempts
        .iter()
        .map(|entry| (entry.attempt, entry.status))
        .collect()
}

/// Runs the first attempt of `task_run_id` to a failure that retries at
/// once, and returns the entry as attempt 2, waiting.
async fn fail_the_first_attempt_with_a_retry(fx: &TaskSendFixture, task_run_id: Uuid) {
    sql::query(
        "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
         VALUES (3003, 'RETRY_ME') ON CONFLICT (code) DO NOTHING",
    )
    .execute(&fx.pool)
    .await
    .unwrap();
    let generation = claim_entry(fx, task_run_id, 3).await;
    let fence = AttemptFence::new(task_run_id, generation, fx.ids.worker_id, 1).unwrap();
    let end = EndTaskRunItem::worker_failed(
        fence,
        fx.period_14d_class,
        perennial_core_model::catalog::SeatEndCode::BodyEnded,
        None,
        "RETRY_ME",
        Some("transient".to_owned()),
        None,
        Some(EndTaskRunRetry {
            delay: std::time::Duration::from_secs(0),
            retry_route_id: None,
            next_suspect_count: None,
        }),
    );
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
    assert!(
        matches!(
            ended,
            EndTaskRunItemOutcome::Applied {
                next_attempt: Some(2),
                ..
            }
        ),
        "{ended:?}"
    );
}

/// A cancel of a task run that failed once and waits for its retry ends the
/// run as cancelled and keeps the failed first attempt: the history reads
/// attempt 1 as superseded, and no attempt 2, which no worker began.
#[tokio::test]
async fn a_cancel_of_a_waiting_retry_keeps_the_failed_attempt_and_ends_the_next_one_cancelled() {
    use crate::history::reads::TaskAttemptEntryStatus;

    let fx = fixture().await;
    let run_id = send_plain_with_attempts(&fx, "cancel-after-retry", 3).await;
    fail_the_first_attempt_with_a_retry(&fx, run_id).await;

    let cancelled = run(&fx, &cancel(&fx, run_id, OPERATOR, STOP)).await;

    assert!(
        matches!(
            cancelled,
            CancelTaskRunOutcome::Cancelled {
                prior_state: AttemptQueueState::Waiting,
                ..
            }
        ),
        "{cancelled:?}"
    );
    assert_eq!(
        attempts_of(&fx, run_id).await,
        vec![(1, TaskAttemptEntryStatus::Superseded)]
    );
    assert!(matches!(
        run(&fx, &cancel(&fx, run_id, OPERATOR, STOP)).await,
        CancelTaskRunOutcome::AlreadyEnded {
            outcome: RunEndKind::Cancelled,
            ..
        }
    ));
}

/// A cancel of a task run whose retry attempt runs requests the stop of that
/// attempt: the history reads attempt 1 as superseded and attempt 2 as live
/// with its stop requested; when the worker ends the stopped attempt, attempt
/// 2 is the cancelled end.
#[tokio::test]
async fn a_cancel_of_a_running_retry_requests_its_stop_and_keeps_the_failed_attempt() {
    use crate::history::reads::TaskAttemptEntryStatus;

    let fx = fixture().await;
    let run_id = send_plain_with_attempts(&fx, "stop-after-retry", 3).await;
    fail_the_first_attempt_with_a_retry(&fx, run_id).await;
    let generation = claim_entry(&fx, run_id, 3).await;

    let requested = run(&fx, &cancel(&fx, run_id, OPERATOR, STOP)).await;

    assert!(
        matches!(requested, CancelTaskRunOutcome::CancelRequested { .. }),
        "{requested:?}"
    );
    assert_eq!(
        attempts_of(&fx, run_id).await,
        vec![
            (1, TaskAttemptEntryStatus::Superseded),
            (
                2,
                TaskAttemptEntryStatus::Live(AttemptQueueState::StopRequested)
            ),
        ]
    );

    let fence = AttemptFence::new(run_id, generation, fx.ids.worker_id, 2).unwrap();
    let end = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(b"x".to_vec()));
    end_task_run(
        &fx.core,
        StatementLog::Off,
        None,
        &end,
        EndBatchOptions::default(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        attempts_of(&fx, run_id).await,
        vec![
            (1, TaskAttemptEntryStatus::Superseded),
            (2, TaskAttemptEntryStatus::Final(RunEndKind::Cancelled)),
        ]
    );
}

/// The cancel notices owed for `task_run_id`.
async fn cancel_notices_owed(fx: &TaskSendFixture) -> i64 {
    sql::query_scalar("SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = $1")
        .bind(CANCEL_CHANNEL)
        .fetch_one(&fx.pool)
        .await
        .unwrap()
}

/// A cancel owes a cancel notice only when it requests the stop of a running
/// attempt. A refused cancel (the scope forbids it, the run is its own
/// issuer), a replay of an applied cancel, a repeat on a stopping run and a
/// cancel of an ended run owe none: the one notice stays one.
#[tokio::test]
async fn a_refused_or_repeated_cancel_owes_no_notice() {
    let fx = fixture().await;
    let running = send_plain(&fx, "notice-running").await;
    let _generation = claim_entry(&fx, running, 3).await;

    let refused = run(&fx, &cancel(&fx, running, OPERATOR, NOT_RUNNING)).await;
    assert_eq!(refused, CancelTaskRunOutcome::RefusedTaskRunning);
    let mut own = cancel(&fx, running, OPERATOR, STOP);
    own.issuer = CommandIssuer::TaskRun {
        task_run_id: running,
    };
    assert_eq!(run(&fx, &own).await, CancelTaskRunOutcome::CommandOnOwnRun);
    assert_eq!(cancel_notices_owed(&fx).await, 0);

    let stop = cancel(&fx, running, OPERATOR, STOP);
    assert!(matches!(
        run(&fx, &stop).await,
        CancelTaskRunOutcome::CancelRequested { .. }
    ));
    assert_eq!(cancel_notices_owed(&fx).await, 1);

    assert!(matches!(
        run(&fx, &stop).await,
        CancelTaskRunOutcome::AlreadyApplied { .. }
    ));
    assert!(matches!(
        run(&fx, &cancel(&fx, running, OPERATOR, STOP)).await,
        CancelTaskRunOutcome::AlreadyCancelling { .. }
    ));
    assert_eq!(cancel_notices_owed(&fx).await, 1);

    let waiting = send_plain(&fx, "notice-waiting").await;
    assert!(matches!(
        run(&fx, &cancel(&fx, waiting, OPERATOR, STOP)).await,
        CancelTaskRunOutcome::Cancelled { .. }
    ));
    assert!(matches!(
        run(&fx, &cancel(&fx, waiting, OPERATOR, STOP)).await,
        CancelTaskRunOutcome::AlreadyEnded { .. }
    ));
    assert_eq!(
        cancel_notices_owed(&fx).await,
        1,
        "a cancel of a task run that had not begun owes no notice"
    );
}

async fn assert_cancelled_without_begin(fx: &TaskSendFixture, task_id: Uuid, round: usize) {
    let live: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(task_id)
    .fetch_one(&fx.pool)
    .await
    .expect("count live entries");
    assert_eq!(live, 0, "round {round}: no live entry remains after cancel");
    let end_outcome: i16 = sql::query_scalar(
        "SELECT outcome FROM perennial.perennial_task_run_ends \
         WHERE task_run_id = $1 AND retention_class_id = $2",
    )
    .bind(task_id)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .expect("end row exists");
    assert_eq!(end_outcome, RunEndKind::Cancelled.to_db_code());
    let superseded: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts \
         WHERE task_run_id = $1 AND retention_class_id = $2",
    )
    .bind(task_id)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .expect("count superseded attempts");
    assert_eq!(superseded, 0, "round {round}: no attempt began");
}

#[tokio::test]
async fn a_concurrent_claim_and_cancel_leave_one_consistent_outcome() {
    use crate::broker::claims::{
        claim_attempts, ClaimAttemptsRequest, ClaimRouteInput, SkippedTaskNameIds,
    };
    use crate::test_support::registries::registration_of;
    use perennial_core_model::core::task::ExecutionMode;

    let fx = fixture().await;
    let default_qid = fx.ids.queues["default"];
    let route_id: i32 = sql::query_scalar(
        "SELECT route_id FROM perennial.perennial_claim_routes \
         WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
    )
    .bind(default_qid)
    .fetch_one(&fx.pool)
    .await
    .expect("default isolated route");

    for round in 0..10 {
        let task_id = send_plain(&fx, &format!("race-{round}")).await;
        let cancel_req = cancel(&fx, task_id, OPERATOR, NOT_RUNNING);
        let claim_req = ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id: default_qid,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
            lease: std::time::Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        };
        let (cancelled, claimed) = tokio::join!(
            cancel_task_run(&fx.core, StatementLog::Off, &cancel_req, None),
            claim_attempts(&fx.core, StatementLog::Off, &claim_req),
        );
        let cancelled = cancelled.expect("cancel succeeds without deadlock");
        let claimed = claimed.expect("claim succeeds without deadlock");
        assert!(
            matches!(
                cancelled,
                CancelTaskRunOutcome::Cancelled {
                    prior_state: AttemptQueueState::Waiting | AttemptQueueState::Claimed,
                    ..
                }
            ),
            "round {round}: {cancelled:?}"
        );
        let claimed_ids: Vec<Uuid> = claimed.claimed.iter().map(|c| c.task_run_id).collect();
        assert!(
            claimed_ids.is_empty() || claimed_ids == [task_id],
            "round {round}: {claimed_ids:?}"
        );
        assert_cancelled_without_begin(&fx, task_id, round).await;
    }
}

/// The breach that refuses a cancel of `task_run_id`.
async fn refused_cancel(fx: &TaskSendFixture, task_run_id: Uuid) -> String {
    let cancel = cancel(fx, task_run_id, OPERATOR, STOP);
    match cancel_task_run(&fx.core, StatementLog::Off, &cancel, None).await {
        Err(CancelTaskRunError::Broker(refused)) => breach_text(&refused),
        other => panic!("task run {task_run_id}: expected a broken row, got {other:?}"),
    }
}

/// A cancel reads the queue entry of its task run, or its end row when it has
/// none: a broken one refuses the cancel with the task run.
#[tokio::test]
async fn a_broken_entry_or_end_refuses_the_cancel_with_the_task_run() {
    let fx = fixture().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let ended = send_plain(&fx, "broken-end").await;
    let _cancelled = run(&fx, &cancel(&fx, ended, OPERATOR, STOP)).await;
    let queued = send_plain(&fx, "broken-origin").await;
    let stopping = send_plain(&fx, "broken-stop").await;
    let _generation = claim_entry(&fx, stopping, 3).await;
    let _requested = run(&fx, &cancel(&fx, stopping, OPERATOR, STOP)).await;
    let of_ends = [
        "perennial_task_run_ends_outcome_known",
        "perennial_task_run_ends_stop_ends_cancelled",
    ];
    lift_checks(&client, "perennial_task_run_ends", &of_ends).await;
    let of_entries = [
        "perennial_attempt_queue_state_known",
        "perennial_attempt_queue_attempt_shape",
        "perennial_attempt_queue_stop_by_state",
    ];
    lift_checks(&client, "perennial_attempt_queue", &of_entries).await;

    let entry = |task_run: Uuid| format!("the queue entry of task run {task_run}");
    for (task_run, change, refusal) in [
        (
            ended,
            "UPDATE perennial.perennial_task_run_ends SET outcome = 9 WHERE task_run_id = $1",
            format!("the end of task run {ended} has the outcome 9, outside its CHECK"),
        ),
        (
            queued,
            "UPDATE perennial.perennial_attempt_queue SET state = 99 WHERE task_run_id = $1",
            format!("{} has the state 99, outside its CHECK", entry(queued)),
        ),
        (
            queued,
            "UPDATE perennial.perennial_attempt_queue SET origin = 99 WHERE task_run_id = $1",
            format!("{} has the origin 99, outside its CHECK", entry(queued)),
        ),
        (
            stopping,
            "UPDATE perennial.perennial_attempt_queue SET stop_cause = NULL WHERE task_run_id = $1",
            format!(
                "{} has no stop cause or stop time, and its stop is requested",
                entry(stopping)
            ),
        ),
    ] {
        change_one_row(&client, change, &[&task_run]).await;
        assert_eq!(refused_cancel(&fx, task_run).await, refusal);
    }
}

/// Drops the `perennial_task_run_ends` leaf partition of `task_run_id` and
/// returns its `(range_id, leaf_name)`.
async fn drop_ends_leaf_of(fx: &TaskSendFixture, task_run_id: Uuid) -> (i32, String) {
    let (range_id, lower_id): (i32, Uuid) = sql::query_as(
        "SELECT range_id, lower_id FROM perennial.perennial_partition_ranges \
         WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
    )
    .bind(fx.period_14d_class)
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .expect("range row exists");
    let lower_date = crate::history::periods::uuid_utc_date(lower_id).expect("range lower date");
    let leaf = period_leaf_name("perennial_task_run_ends", fx.period_14d_class, lower_date)
        .expect("end leaf name");
    sql::raw_sql(&format!("DROP TABLE perennial.{}", leaf.as_str()))
        .execute(&fx.pool)
        .await
        .expect("drop end leaf");
    (range_id, leaf.as_str().to_owned())
}

#[tokio::test]
async fn a_missing_end_leaf_is_distinguished_by_whether_maintenance_covers_its_window() {
    let fx = fixture().await;
    let waiting = send_plain(&fx, "leaf-covered-vs-uncovered").await;
    let (range_id, leaf_name) = drop_ends_leaf_of(&fx, waiting).await;

    // Today's open window: maintenance recreates it -> MissingLeaf.
    assert_eq!(
        run(&fx, &cancel(&fx, waiting, OPERATOR, STOP)).await,
        CancelTaskRunOutcome::MissingLeaf {
            leaf_name: leaf_name.clone(),
        }
    );

    // Closed-purged range even on today's date: maintenance leaves it as it is -> EndLeafNotCovered.
    sql::query(
        "UPDATE perennial.perennial_partition_ranges \
         SET state = 2, closed_at = perennial.perennial_now(), purged_at = perennial.perennial_now() \
         WHERE range_id = $1",
    )
    .bind(range_id)
    .execute(&fx.pool)
    .await
    .expect("mark range closed-purged");
    assert_eq!(
        run(&fx, &cancel(&fx, waiting, OPERATOR, STOP)).await,
        CancelTaskRunOutcome::EndLeafNotCovered {
            leaf_name: leaf_name.clone(),
        }
    );

    // Reopen the range, then advance database clock past its window -> EndLeafNotCovered.
    sql::query(
        "UPDATE perennial.perennial_partition_ranges \
         SET state = 1, closed_at = NULL, purged_at = NULL \
         WHERE range_id = $1",
    )
    .bind(range_id)
    .execute(&fx.pool)
    .await
    .expect("reopen range");
    let _now = fx
        .advance_clock(std::time::Duration::from_secs(2 * 86_400))
        .await;
    assert_eq!(
        run(&fx, &cancel(&fx, waiting, OPERATOR, STOP)).await,
        CancelTaskRunOutcome::EndLeafNotCovered { leaf_name }
    );
}

/// A cancel of an id with no run reads why the run is absent: an open id window
/// can still commit the run, a closed window cannot, and a purged window lost
/// it to retention. Before this, each of the three was `RUN_NOT_FOUND`.
#[tokio::test]
async fn a_cancel_of_an_absent_task_run_gives_the_reason_of_its_absence() {
    let fx = fixture().await;
    let id = mint_task_id().unwrap();
    let absence = |reason| CancelTaskRunOutcome::TaskAbsent { reason };
    let outcome = run(&fx, &cancel(&fx, id, OPERATOR, STOP)).await;
    assert_eq!(
        outcome,
        absence(TaskAbsenceReason::RunNotFoundMayStillCommit)
    );
    change_covering_ranges(&fx, id, "state = 2, closed_at = now()").await;
    let outcome = run(&fx, &cancel(&fx, id, OPERATOR, STOP)).await;
    assert_eq!(outcome, absence(TaskAbsenceReason::RunNotFound));
    change_covering_ranges(&fx, id, "purged_at = now()").await;
    let outcome = run(&fx, &cancel(&fx, id, OPERATOR, STOP)).await;
    assert_eq!(outcome, absence(TaskAbsenceReason::RunDroppedByRetention));
}
