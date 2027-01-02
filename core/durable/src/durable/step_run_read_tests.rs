//! The reads of the task run of an inline step: its live attempt while the
//! body runs, and its end values after. A wait for its end sees the same
//! states. A recorded read runs in a `READ COMMITTED` transaction: an attempt
//! that ends between two of its reads gives the end, or the wait for the next
//! attempt.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{mpsc, Notify};
use uuid::Uuid;

use super::end_statement_tests::{fails_an_inline_step_with_a_retry, runs_an_inline_step, turn};
use super::inline_step::InlineStepBodyError;
use super::tests::DurableFixture;
use super::{run_durable_wake_up, DurableBodyResult, DurableRunOptions, InlineStepConfig};
use perennial_core_db::db::step_gate::{with_step_gate, SessionIndex, StepGate};
use perennial_core_db::db::{CorePool, IsolationLevel, TypedStatement};
use perennial_core_model::catalog::{RunEndKind, TaskRunStateCode};
use perennial_core_model::core::lifecycle::AttemptQueueState;
use perennial_core_store::broker::claims::load_retention_classes_in;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::history_reads::{
    assert_reads_as_on_the_pool, detail_in_a_transaction, read_stored_task_run_state_in_tx,
    read_task_run_attempts, read_task_run_detail, END_READ, INLINE_ATTEMPT_STATEMENT,
};
use perennial_core_store::broker::public_state::PublicTaskRunLifecycle;
use perennial_core_store::broker::task_run_cancel::test_cancels::cancel_of;
use perennial_core_store::broker::task_run_cancel::{
    cancel_task_run, CancelScope, CancelTaskRunCause, CancelTaskRunOutcome,
};
use perennial_core_store::broker::task_waits::{
    wait_task_run_end, TaskWaitOptions, TaskWaitOutcome,
};
use perennial_core_store::history::reads::{
    DecodedValue, TaskAbsenceReason, TaskAttemptEntryStatus, TaskAttemptsRead, TaskReadOutcome,
    TaskRunDetail, TaskRunLifecycleState,
};
use perennial_core_store::workflow_engine::change_waiters::TaskRunLocation;
use perennial_core_store::workflow_engine::stored_run::StoredTaskRunState;

/// What the body of an inline step reads of its own task run while it runs.
#[derive(Default)]
struct SeenByBody {
    detail: Option<TaskRunDetail>,
    attempts: Option<TaskAttemptsRead>,
    waited: Option<TaskWaitOutcome>,
    worker_id: Option<i32>,
}

/// The detail of the task run `run`. A read in a transaction gives the same.
async fn detail_of(pool: &Arc<CorePool>, run: Uuid) -> TaskRunDetail {
    assert_reads_as_on_the_pool(pool, run, None, None).await;
    detail_on_the_pool(pool, run).await
}

/// The detail of the task run `run`, read in one snapshot.
async fn detail_on_the_pool(pool: &Arc<CorePool>, run: Uuid) -> TaskRunDetail {
    match read_task_run_detail(pool, StatementLog::Off, run, None, None, None)
        .await
        .expect("the task run reads")
    {
        TaskReadOutcome::Found(detail) => detail,
        TaskReadOutcome::Absent { reason, .. } => panic!("the task run is absent: {reason}"),
    }
}

async fn attempts_of(pool: &Arc<CorePool>, run: Uuid) -> TaskAttemptsRead {
    match read_task_run_attempts(pool, StatementLog::Off, run, None, None, None)
        .await
        .expect("the attempts read")
    {
        TaskReadOutcome::Found(attempts) => attempts,
        TaskReadOutcome::Absent { reason, .. } => panic!("the task run is absent: {reason}"),
    }
}

/// A wait of zero for the end of `run`, a run of the task `expected` or of any
/// task: it reads once.
pub(super) async fn wait_once(
    pool: &CorePool,
    run: Uuid,
    expected: Option<&str>,
) -> TaskWaitOutcome {
    let options = TaskWaitOptions {
        timeout: Some(Duration::ZERO),
        expected_task_name: expected.map(str::to_owned),
        ..TaskWaitOptions::default()
    };
    wait_task_run_end(pool, None, StatementLog::Off, run, &options, None)
        .await
        .expect("the wait reads")
}

/// Runs one wake-up of a durable run whose body runs the inline step
/// `work.inline` with `result` as the result of the closure, and reads the
/// task run of the step from inside the closure. Gives the run id of the
/// step's task run and what the closure saw.
async fn run_inline_step(
    fx: &DurableFixture,
    result: Result<Vec<u8>, InlineStepBodyError>,
) -> (Uuid, Arc<Mutex<SeenByBody>>) {
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let seen = Arc::new(Mutex::new(SeenByBody::default()));
    let task_run = Arc::new(Mutex::new(None::<Uuid>));
    let (pool, seen_in, task_in) = (
        Arc::clone(&fx.pool),
        Arc::clone(&seen),
        Arc::clone(&task_run),
    );
    let _report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let _outcome = ctx
                    .inline_step_attempt(
                        "work.inline",
                        b"{\"x\":7}".to_vec(),
                        InlineStepConfig::default(),
                        &[],
                        move |facts, _input| {
                            let (pool, seen, task, result) = (
                                Arc::clone(&pool),
                                Arc::clone(&seen_in),
                                Arc::clone(&task_in),
                                result.clone(),
                            );
                            async move {
                                let detail = detail_of(&pool, facts.step_task_run_id).await;
                                let attempts = attempts_of(&pool, facts.step_task_run_id).await;
                                let waited = wait_once(&pool, facts.step_task_run_id, None).await;
                                let mut seen = seen.lock().expect("the lock");
                                seen.detail = Some(detail);
                                seen.attempts = Some(attempts);
                                seen.waited = Some(waited);
                                seen.worker_id = Some(facts.worker_id);
                                *task.lock().expect("the lock") = Some(facts.step_task_run_id);
                                result
                            }
                        },
                    )
                    .await?;
                Ok(DurableBodyResult::Completed(b"{}".to_vec()))
            })
        },
    )
    .await
    .expect("the wake-up runs");
    let task_run = task_run.lock().expect("the lock").expect("the body ran");
    (task_run, seen)
}

#[tokio::test]
async fn the_state_of_an_inline_step_task_run_during_its_attempt_is_its_live_attempt() {
    let fx = DurableFixture::new().await;
    let (_task_run, seen) = run_inline_step(&fx, Ok(b"{\"y\":49}".to_vec())).await;
    let seen = seen.lock().expect("the lock");
    let detail = seen.detail.as_ref().expect("the body read its state");
    let TaskRunLifecycleState::Live(live) = &detail.state else {
        panic!("the run is live while its attempt runs: {:?}", detail.state);
    };
    assert_eq!(live.state, AttemptQueueState::Begun);
    assert_eq!(live.attempt, 1);
    assert_eq!(live.worker_id, seen.worker_id);
    assert!(live.claimed_at.is_some() && live.begun_at.is_some());
    assert_eq!(
        detail.run.queue,
        perennial_core_store::history::reads::RunQueue::InlineStep
    );
}

#[tokio::test]
async fn the_attempts_of_an_inline_step_task_run_during_its_attempt_list_the_running_attempt() {
    let fx = DurableFixture::new().await;
    let (_task_run, seen) = run_inline_step(&fx, Ok(b"{\"y\":49}".to_vec())).await;
    let seen = seen.lock().expect("the lock");
    let attempts = seen.attempts.as_ref().expect("the body read its attempts");
    let [entry] = attempts.attempts.as_slice() else {
        panic!("one running attempt: {:?}", attempts.attempts);
    };
    assert_eq!(entry.attempt, 1);
    assert_eq!(
        entry.status,
        TaskAttemptEntryStatus::Live(AttemptQueueState::Begun)
    );
    assert_eq!(entry.worker_id, seen.worker_id);
    assert!(entry.claimed_at.is_some());
}

#[tokio::test]
async fn the_end_of_a_step_task_run_that_succeeded_holds_the_result_of_its_step() {
    let fx = DurableFixture::new().await;
    let (task_run, _seen) = run_inline_step(&fx, Ok(b"{\"y\":49}".to_vec())).await;
    let detail = detail_of(&fx.pool, task_run).await;
    let TaskRunLifecycleState::Ended(end) = detail.state else {
        panic!("the run ended");
    };
    assert_eq!(end.outcome, RunEndKind::Completed);
    assert_eq!(
        end.result,
        Some(DecodedValue::Decoded(b"{\"y\":49}".to_vec()))
    );
    assert_eq!(end.error_message, None);
    assert_eq!(end.error_data, None);
    let attempts = attempts_of(&fx.pool, task_run).await;
    let last = attempts.attempts.last().expect("the final attempt");
    assert_eq!(
        last.status,
        TaskAttemptEntryStatus::Final(RunEndKind::Completed)
    );
}

/// An operator cancel of the task run of an inline step while its body runs:
/// the run has a row and no queue entry, and its workflow run owns its
/// commands. The cancel names that workflow run and writes nothing; before,
/// it answered that no run has the id.
#[tokio::test]
async fn a_cancel_of_the_task_run_of_a_running_inline_step_names_its_workflow_run() {
    let fx = DurableFixture::new().await;
    let workflow_run_id = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let answered = Arc::new(Mutex::new(None::<CancelTaskRunOutcome>));
    let (pool, answered_in) = (Arc::clone(&fx.pool), Arc::clone(&answered));
    let _report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let _outcome = ctx
                    .inline_step_attempt(
                        "work.inline",
                        b"{}".to_vec(),
                        InlineStepConfig::default(),
                        &[],
                        move |facts, input| {
                            let (pool, answered) = (Arc::clone(&pool), Arc::clone(&answered_in));
                            async move {
                                let cancel = cancel_of(
                                    facts.step_task_run_id,
                                    None,
                                    CancelTaskRunCause::Operator,
                                    CancelScope::StopIfRunning,
                                );
                                let outcome =
                                    cancel_task_run(&pool, StatementLog::Off, &cancel, None)
                                        .await
                                        .expect("the cancel answers");
                                *answered.lock().expect("the lock") = Some(outcome);
                                Ok(input)
                            }
                        },
                    )
                    .await?;
                Ok(DurableBodyResult::Completed(b"{}".to_vec()))
            })
        },
    )
    .await
    .expect("the wake-up runs");
    let outcome = answered
        .lock()
        .expect("the lock")
        .take()
        .expect("the body ran");
    assert_eq!(
        outcome,
        CancelTaskRunOutcome::TaskRunIsStepOfWorkflowRun { workflow_run_id }
    );
}

/// The task run of an inline step has no entry in the attempt queue. A wait for
/// its end finds it all the same: running while the body runs, then its end.
#[tokio::test]
async fn a_wait_for_the_task_run_of_an_inline_step_sees_its_attempt_and_its_end() {
    let fx = DurableFixture::new().await;
    let (task_run, seen) = run_inline_step(&fx, Ok(b"{\"y\":49}".to_vec())).await;
    let during = seen.lock().expect("the lock").waited.take();
    let after = wait_once(&fx.pool, task_run, Some("work.inline")).await;

    assert_eq!(
        during,
        Some(TaskWaitOutcome::TimedOut {
            task_run_id: task_run,
            last_state: TaskRunStateCode::Running,
        })
    );
    let TaskWaitOutcome::Ended(end) = after else {
        panic!("the task run ended: {after:?}");
    };
    assert_eq!(end.outcome, RunEndKind::Completed);
    assert_eq!(
        end.result,
        Some(DecodedValue::Decoded(b"{\"y\":49}".to_vec()))
    );
}

/// Between two attempts the step holds no live attempt, and its task run is
/// open. A wait for it waits, a wait for a run of another task is told the
/// task, and the id of no run in the same leaf stays absent.
#[tokio::test]
async fn a_wait_for_the_task_run_of_an_inline_step_between_two_attempts_finds_it_open() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let failure = InlineStepBodyError::Declared {
        error_code: "FLAKY".to_owned(),
        error_message: None,
        error_data: None,
        retryable: true,
    };
    let _report = turn(&fx, fails_an_inline_step_with_a_retry(failure))
        .await
        .expect("the wake-up runs");
    let task_run: Uuid = fx
        .db
        .client()
        .query_one(
            "SELECT id FROM perennial.perennial_task_runs WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the task run of the step")
        .get(0);
    let no_run = Uuid::from_u128(task_run.as_u128() ^ 1);

    let own_task = wait_once(&fx.pool, task_run, Some("work.inline")).await;
    let other_task = wait_once(&fx.pool, task_run, Some("work.echo")).await;
    let absent = wait_once(&fx.pool, no_run, None).await;

    assert_eq!(
        own_task,
        TaskWaitOutcome::TimedOut {
            task_run_id: task_run,
            last_state: TaskRunStateCode::Waiting,
        }
    );
    assert_eq!(
        other_task,
        TaskWaitOutcome::OfAnotherDefinition {
            task_run_id: task_run,
            found_name: "work.inline".to_owned(),
        }
    );
    assert_eq!(
        absent,
        TaskWaitOutcome::Absent {
            task_run_id: no_run,
            reason: TaskAbsenceReason::RunNotFoundMayStillCommit,
        }
    );
}

static READER_CHECKOUT: TypedStatement =
    TypedStatement::new("step_run_read_tests_checkout", "SELECT 1", &[]);

/// How many times a held write looks for its reader, and a reader for the held
/// write, [`LOOK_EVERY`] apart: 20 s, far above the time that either takes.
const LOOKS: u32 = 4_000;
const LOOK_EVERY: Duration = Duration::from_millis(5);

/// A lock of the database of the test on the table `$1` or on a leaf of it.
const LOCK_ON_TABLE: &str = "SELECT 1 FROM pg_locks l \
     JOIN pg_class c ON c.oid = l.relation \
     JOIN pg_database d ON d.oid = l.database \
     WHERE d.datname = current_database() AND starts_with(c.relname, $1)";

/// Makes each insert into `table` lock `held` and wait until a reader waits for
/// that lock. The reader has read the facts before `held`, and reads the rest
/// after the commit of the write.
async fn hold_the_write_for_a_reader(fx: &DurableFixture, table: &str, held: &str) {
    let waiting_reader = LOCK_ON_TABLE.replace("$1", &format!("'{held}'"));
    fx.db
        .client()
        .batch_execute(&format!(
            "CREATE FUNCTION public.wait_for_a_reader() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
                 LOCK TABLE perennial.{held} IN ACCESS EXCLUSIVE MODE; \
                 FOR look IN 1..{LOOKS} LOOP \
                     IF EXISTS ({waiting_reader} AND NOT l.granted) THEN \
                         RETURN NEW; \
                     END IF; \
                     PERFORM pg_sleep({every}); \
                 END LOOP; \
                 RAISE EXCEPTION 'no reader waits for {held}'; \
             END $$; \
             CREATE TRIGGER wait_for_a_reader BEFORE INSERT ON perennial.{table} \
             FOR EACH ROW EXECUTE FUNCTION public.wait_for_a_reader()",
            every = LOOK_EVERY.as_secs_f64(),
        ))
        .await
        .expect("hold the write for a reader");
}

/// The stored state of the task run of the only step of `run`, read as a
/// recorded read reads it, from the moment on at which the write of
/// [`hold_the_write_for_a_reader`] holds `held`.
async fn stored_state_beside_the_write(
    fx: &DurableFixture,
    run: Uuid,
    held: &str,
) -> StoredTaskRunState {
    let client = fx.db.connect().await;
    let write_holds = format!("SELECT EXISTS ({LOCK_ON_TABLE} AND l.mode = 'AccessExclusiveLock')");
    let mut looks = 0;
    while !client
        .query_one(&write_holds, &[&held])
        .await
        .expect("read the locks")
        .get::<_, bool>(0)
    {
        looks += 1;
        assert!(looks < LOOKS, "no write holds {held}");
        tokio::time::sleep(LOOK_EVERY).await;
    }
    let task_run = task_run_of_the_step(&client, run).await;
    stored_state_of(&fx.pool, fx.wf_rc_id, task_run)
        .await
        .expect("the run has a row")
}

/// The task run of the only step of `run`.
async fn task_run_of_the_step(client: &tokio_postgres::Client, run: Uuid) -> Uuid {
    client
        .query_one(
            "SELECT id FROM perennial.perennial_task_runs WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the task run of the step")
        .get(0)
}

/// The stored state of the task run `task_run` of the retention class `class`,
/// read as a recorded read reads it: in a `READ COMMITTED` transaction. `None`:
/// the run has no row.
async fn stored_state_of(
    pool: &CorePool,
    class: i16,
    task_run: Uuid,
) -> Option<StoredTaskRunState> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READER_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let classes = load_retention_classes_in(&mut tx, StatementLog::Off, &[class], deadline)
        .await
        .expect("read the class of the run");
    let location = TaskRunLocation {
        task_run_id: task_run,
        retention_class_id: class,
    };
    let read = read_stored_task_run_state_in_tx(
        &mut tx,
        StatementLog::Off,
        location,
        classes[&class],
        deadline,
    )
    .await;
    tx.commit(deadline).await.expect("end the read");
    read.expect("the parts of the run fit")
}

/// Each statement of a recorded read has a snapshot of its own. The purge
/// deletes the run after the read of its row and before the look for its end, so
/// the parts do not fit. The read looks at the run once more and finds no row.
#[tokio::test]
async fn a_recorded_read_whose_run_is_purged_between_its_reads_finds_no_run() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let _report = turn(&fx, runs_an_inline_step(Ok(b"{}".to_vec())))
        .await
        .expect("the wake-up runs");
    let client = fx.db.connect().await;
    let task_run = task_run_of_the_step(&client, run).await;
    let (arrivals, mut arrived) = mpsc::channel(1);
    let gate = StepGate::new(SessionIndex(0), arrivals);
    let (pool, class) = (Arc::clone(&fx.pool), fx.wf_rc_id);
    let reading = tokio::spawn(with_step_gate(gate, async move {
        stored_state_of(&pool, class, task_run).await
    }));

    let mut looks_for_the_end = 0;
    while let Some(arrival) = arrived.recv().await {
        if arrival.statement == END_READ {
            looks_for_the_end += 1;
            client
                .batch_execute(&format!(
                    "DELETE FROM perennial.perennial_task_run_ends WHERE task_run_id = '{task_run}'; \
                     DELETE FROM perennial.perennial_task_runs WHERE id = '{task_run}'"
                ))
                .await
                .expect("delete the run as the purge does");
        }
        arrival.release.send(()).expect("the read waits");
    }

    let read = reading.await.expect("the read ends");
    assert_eq!(looks_for_the_end, 1, "the second look finds no run row");
    assert!(
        read.is_none(),
        "a run that the purge deleted has no state: {read:?}"
    );
}

/// The end of an inline attempt commits after a recorded read found no end of
/// its task run and before it read the live attempt. The read gives the end.
#[tokio::test]
async fn a_recorded_read_whose_inline_attempt_ends_between_its_reads_gives_the_end() {
    let held = "perennial_workflow_run_steps";
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    hold_the_write_for_a_reader(&fx, "perennial_task_run_ends", held).await;

    let (ended, stored) = tokio::join!(
        turn(&fx, runs_an_inline_step(Ok(b"{\"y\":49}".to_vec()))),
        stored_state_beside_the_write(&fx, run, held)
    );

    let _report = ended.expect("the wake-up runs");
    let PublicTaskRunLifecycle::Ended(end) = stored.state else {
        panic!("the task run ended: {:?}", stored.state);
    };
    assert_eq!(end.outcome, RunEndKind::Completed);
    assert!(stored.stored_result.is_some(), "the result of the step");
}

/// An inline attempt fails with a retry, and its end commits after a recorded
/// read reached the superseded attempts of its task run. The live attempt that
/// the step held before and the superseded attempts after it do not fit: the
/// read gives the next attempt, which waits, and not that attempt as running.
#[tokio::test]
async fn a_recorded_read_whose_inline_attempt_retries_between_its_reads_gives_the_next_attempt() {
    let held = "perennial_task_run_superseded_attempts";
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    hold_the_write_for_a_reader(&fx, held, held).await;
    let failure = InlineStepBodyError::Declared {
        error_code: "FLAKY".to_owned(),
        error_message: None,
        error_data: None,
        retryable: true,
    };

    let (ended, stored) = tokio::join!(
        turn(&fx, fails_an_inline_step_with_a_retry(failure)),
        stored_state_beside_the_write(&fx, run, held)
    );

    let _report = ended.expect("the wake-up runs");
    let PublicTaskRunLifecycle::Live(live) = stored.state else {
        panic!("the task run waits for its retry: {:?}", stored.state);
    };
    assert_eq!((live.state, live.attempt), (AttemptQueueState::Waiting, 2));
    assert_eq!(live.begun_at, None);
}

#[tokio::test]
async fn the_end_of_a_step_task_run_that_failed_holds_the_message_and_the_data_of_its_step() {
    let fx = DurableFixture::new().await;
    let failure = InlineStepBodyError::Declared {
        error_code: "CARD_DECLINED".to_owned(),
        error_message: Some("the card was declined".to_owned()),
        error_data: Some(b"{\"why\":1}".to_vec()),
        retryable: false,
    };
    let (task_run, _seen) = run_inline_step(&fx, Err(failure)).await;
    let detail = detail_of(&fx.pool, task_run).await;
    let TaskRunLifecycleState::Ended(end) = detail.state else {
        panic!("the run ended");
    };
    assert_eq!(end.outcome, RunEndKind::Failed);
    assert_eq!(end.error_code.as_deref(), Some("CARD_DECLINED"));
    assert_eq!(end.error_message.as_deref(), Some("the card was declined"));
    assert_eq!(
        end.error_data,
        Some(DecodedValue::Decoded(b"{\"why\":1}".to_vec()))
    );
    assert_eq!(end.result, None);
    let attempts = attempts_of(&fx.pool, task_run).await;
    let last = attempts.attempts.last().expect("the final attempt");
    assert_eq!(last.error_message.as_deref(), Some("the card was declined"));
    assert_eq!(
        last.error_data,
        Some(DecodedValue::Decoded(b"{\"why\":1}".to_vec()))
    );
}

/// The longest wait for the end of the held step. Engine tuning: a longer one
/// changes only when a broken test fails.
const STEP_END_WAIT: Duration = Duration::from_secs(20);

/// The body of an inline step that runs until the test lets it end.
#[derive(Default)]
struct HeldBody {
    task_run: Mutex<Option<Uuid>>,
    runs: Notify,
    may_end: Notify,
}

/// Runs one wake-up of a durable run whose inline step has the body `held`.
async fn run_held_inline_step(fx: &DurableFixture, held: Arc<HeldBody>) {
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let _report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let _outcome = ctx
                    .inline_step_attempt(
                        "work.inline",
                        b"{}".to_vec(),
                        InlineStepConfig::default(),
                        &[],
                        move |facts, _input| {
                            let held = Arc::clone(&held);
                            async move {
                                *held.task_run.lock().expect("the lock") =
                                    Some(facts.step_task_run_id);
                                held.runs.notify_one();
                                held.may_end.notified().await;
                                Ok(b"{}".to_vec())
                            }
                        },
                    )
                    .await?;
                Ok(DurableBodyResult::Completed(b"{}".to_vec()))
            })
        },
    )
    .await
    .expect("the wake-up runs");
}

/// Waits until the task run `run` has its end.
async fn until_ended(pool: &Arc<CorePool>, run: Uuid) {
    let ended = async {
        while let TaskRunLifecycleState::Live(_) = detail_on_the_pool(pool, run).await.state {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(STEP_END_WAIT, ended)
        .await
        .expect("the held step ends");
}

/// Reads the run of the held step in a transaction. The step ends after the
/// read looked for the end of the run and before it looks at the step.
async fn read_while_the_step_ends(pool: &Arc<CorePool>, held: &HeldBody) -> TaskRunDetail {
    held.runs.notified().await;
    let run = held.task_run.lock().expect("the lock").expect("a body");
    let (arrivals, mut arrived) = mpsc::channel(1);
    let gate = StepGate::new(SessionIndex(0), arrivals);
    let of_reader = Arc::clone(pool);
    let reading = tokio::spawn(with_step_gate(gate, async move {
        detail_in_a_transaction(&of_reader, run).await
    }));
    while let Some(arrival) = arrived.recv().await {
        if arrival.statement == INLINE_ATTEMPT_STATEMENT {
            held.may_end.notify_one();
            until_ended(pool, run).await;
        }
        arrival.release.send(()).expect("the read waits");
    }
    reading.await.expect("the read ends")
}

/// Each statement of a `READ COMMITTED` transaction has its own snapshot. The
/// step shows no attempt after its end, and the look for the end came too
/// early: the read looks for the end once more, and does not call the stored
/// data broken.
#[tokio::test]
async fn a_read_in_a_transaction_finds_the_end_of_an_inline_step_that_ends_between_two_statements()
{
    let fx = DurableFixture::new().await;
    let held = Arc::new(HeldBody::default());
    let ((), detail) = tokio::join!(
        run_held_inline_step(&fx, Arc::clone(&held)),
        read_while_the_step_ends(&fx.pool, &held),
    );
    let TaskRunLifecycleState::Ended(end) = &detail.state else {
        panic!("the step ended: {:?}", detail.state);
    };
    assert_eq!(end.outcome, RunEndKind::Completed);
}
