//! The reads of the task run of an inline step: its live attempt while the
//! body runs, its end values after, and its end when the attempt ends while a
//! read runs.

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

use super::inline_step::InlineStepBodyError;
use super::tests::DurableFixture;
use super::{run_durable_wake_up, DurableBodyResult, DurableRunOptions, InlineStepConfig};
use crate::broker::core_rows::StatementLog;
use crate::broker::history_reads::{
    assert_reads_as_on_the_pool, detail_in_a_transaction, read_task_run_attempts,
    read_task_run_detail,
};
use crate::catalog::RunEndKind;
use crate::core::history::reads::{
    DecodedValue, TaskAttemptEntryStatus, TaskAttemptsRead, TaskReadOutcome, TaskRunDetail,
    TaskRunLifecycleState,
};
use crate::core::lifecycle::AttemptQueueState;
use crate::db::step_gate::{with_step_gate, SessionIndex, StepGate};
use crate::db::CorePool;

/// What the body of an inline step reads of its own task run while it runs.
#[derive(Default)]
struct SeenByBody {
    detail: Option<TaskRunDetail>,
    attempts: Option<TaskAttemptsRead>,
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
                                let mut seen = seen.lock().expect("the lock");
                                seen.detail = Some(detail);
                                seen.attempts = Some(attempts);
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
        crate::core::history::reads::RunQueue::InlineStep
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

/// The statement of a read that looks at the live facts of an inline step. The
/// look for the end of the run stands before it.
const LOOK_AT_THE_STEP: &str = "history_reads_inline_attempt_step";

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
        if arrival.statement == LOOK_AT_THE_STEP {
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
