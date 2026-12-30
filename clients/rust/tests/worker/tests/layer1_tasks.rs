//! Layer 1: task fundamentals on a live v0.9 worker — basic execution, inputs,
//! declared errors, complex outputs, timeouts, retries, panics, idempotency
//! keys, task-from-task sends, fencing tokens, reruns, delays, batches,
//! published values, output chunks, and pending cancel.

use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptEnded, AttemptFacts, BlockingTask, CancelScope, KeyedSendOutcome, Once,
    OutputWaitAnswer, PublishedReadAnswer, RunEndKind, SendOutcome, StartBy, Task, TaskRunQueue,
    TaskRunState, Timestamp, WaitAnswer, WaitError,
    sets::{
        ReadReason, SendInvalid, SendReason, TaskRunEndCancel, TaskRunEndDeadline,
        TaskRunEndFailure,
    },
};
use perennial_test_worker::harness::{
    Must, Suite, cancelled, deadline_passed, failed, succeeded, system_failure, wait_running,
};
use perennial_test_worker::instance::{DEFAULT_QUEUE, DEFAULT_QUEUE_PRIORITY, Instance, Profile};
use perennial_test_worker::tasks::basic::{
    AsyncSends, AsyncTimeoutSleeper, BasicCode, ComplexResultTask, DeliberateErrorTask,
    DurationInput, Idempotent, Kwargs, KwargsInput, NoRetryTask, PROGRESS_VALUE, Panics,
    RefusesItsInput, Simple, SimpleInput, Slow, TimeoutRetrySleeper, TimeoutSleeper, TokenInput,
    UnwritableInput,
};
use perennial_test_worker::tasks::fencing::{
    CHAIN_ATTEMPTS, CHAIN_FAILED_STARTS, ChainStart, FenceChain, FenceCode, FenceIsolatedAsync,
    FenceIsolatedBlocking, FenceRetry, FenceSharedAsync, FenceSharedThread, chain_marker,
};
use perennial_test_worker::tasks::retry::{
    Exponential, RetryCode, RetryErrorCode, RetryExhausted, RetryLongInterval, RetryOtherCode,
    RetrySuccess,
};
use perennial_test_worker::tasks::workflow::{MarkInput, MarkTask};
use serial_test::serial;
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);

#[tokio::test]
#[serial]
async fn test_basic_execution_kwargs_complex_output_published_and_chunks() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;

    let sent = suite
        .app
        .send(Simple::call(SimpleInput { x: 21 }))
        .await
        .must("send simple");
    assert_eq!(succeeded(&suite.app, &sent.run, RESULT_WAIT).await, 42);
    let published = suite
        .app
        .published(&sent.run, PROGRESS_VALUE)
        .await
        .must("read published");
    assert!(
        matches!(&published, PublishedReadAnswer::Published(text) if text == "x=21"),
        "published value: {published:?}"
    );
    let output = suite
        .app
        .wait_output(&sent.run, None, RESULT_WAIT)
        .await
        .must("read output chunks");
    let joined: Vec<u8> = match output {
        OutputWaitAnswer::OutputRead { chunks, .. } => {
            chunks.into_iter().flat_map(|c| c.data).collect()
        }
        other => panic!("expected output chunks, got {other:?}"),
    };
    assert_eq!(joined, b"simple:21");

    let kw = suite
        .app
        .send(Kwargs::call(KwargsInput {
            required: 7,
            optional: Some("hi".to_owned()),
            multiplier: Some(3),
        }))
        .await
        .must("send kwargs");
    assert_eq!(succeeded(&suite.app, &kw.run, RESULT_WAIT).await, "21_hi");

    let kw_def = suite
        .app
        .send(Kwargs::call(KwargsInput {
            required: 5,
            optional: None,
            multiplier: None,
        }))
        .await
        .must("send kwargs defaults");
    assert_eq!(
        succeeded(&suite.app, &kw_def.run, RESULT_WAIT).await,
        "5_default"
    );

    let complex = suite
        .app
        .send(ComplexResultTask::call(()))
        .await
        .must("send complex");
    let val = succeeded(&suite.app, &complex.run, RESULT_WAIT).await;
    assert_eq!(val.value, 42);
    assert_eq!(val.nested.get("a"), Some(&vec![1, 2, 3]));
}

#[tokio::test]
#[serial]
async fn test_declared_errors_panics_and_reruns() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;

    let err_run = suite
        .app
        .send(DeliberateErrorTask::call(()))
        .await
        .must("send error");
    match failed(&suite.app, &err_run.run, RESULT_WAIT).await {
        WaitError::Failed(BasicCode::DeliberateError { detail }) => {
            assert_eq!(detail, "This is intentional");
        }
        other => panic!("expected DeliberateError, got {other:?}"),
    }

    let rerun = suite
        .app
        .rerun(&err_run.run, "layer1 rerun")
        .await
        .must("rerun failed task");
    assert_ne!(rerun.run.id().to_string(), err_run.run.id().to_string());
    assert!(matches!(
        failed(&suite.app, &rerun.run, RESULT_WAIT).await,
        WaitError::Failed(BasicCode::DeliberateError { .. })
    ));

    let no_retry = suite
        .app
        .send(NoRetryTask::call(()))
        .await
        .must("send no_retry");
    assert!(matches!(
        failed(&suite.app, &no_retry.run, RESULT_WAIT).await,
        WaitError::Failed(BasicCode::Permanent { .. })
    ));
    let attempts = suite.app.attempts(&no_retry.run).await.must("attempts");
    assert_eq!(attempts.len(), 1);

    let panicked = suite.app.send(Panics::call(())).await.must("send panic");
    assert_eq!(
        system_failure(&failed(&suite.app, &panicked.run, RESULT_WAIT).await),
        TaskRunEndFailure::UnhandledException
    );
}

#[tokio::test]
#[serial]
async fn test_timeouts_and_retries() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;

    let blocking_to = suite
        .app
        .send(TimeoutSleeper::call(DurationInput {
            duration_ms: 10_000,
        }))
        .await
        .must("send blocking timeout");
    assert_eq!(
        system_failure(&failed(&suite.app, &blocking_to.run, RESULT_WAIT).await),
        TaskRunEndFailure::TaskTimeout
    );

    let async_to = suite
        .app
        .send(AsyncTimeoutSleeper::call(DurationInput {
            duration_ms: 10_000,
        }))
        .await
        .must("send async timeout");
    assert_eq!(
        system_failure(&failed(&suite.app, &async_to.run, RESULT_WAIT).await),
        TaskRunEndFailure::TaskTimeout
    );

    let retry_to = suite
        .app
        .send(TimeoutRetrySleeper::call(DurationInput {
            duration_ms: 10_000,
        }))
        .await
        .must("send timeout retry");
    assert_eq!(
        system_failure(&failed(&suite.app, &retry_to.run, RESULT_WAIT).await),
        TaskRunEndFailure::TaskTimeout
    );
    let to_attempts = suite.app.attempts(&retry_to.run).await.must("attempts");
    assert_eq!(to_attempts.len(), 2, "retried once on TaskTimeout");

    let token = format!("retry-ok-{}", Uuid::new_v4().simple());
    let ok_on_3 = suite
        .app
        .send(RetrySuccess::call(TokenInput { token }))
        .await
        .must("send retry_success");
    assert_eq!(
        succeeded(&suite.app, &ok_on_3.run, RESULT_WAIT).await,
        "succeeded_on_attempt_3"
    );

    let exhausted = suite
        .app
        .send(RetryExhausted::call(()))
        .await
        .must("send retry_exhausted");
    assert!(matches!(
        failed(&suite.app, &exhausted.run, RESULT_WAIT).await,
        WaitError::Failed(RetryCode::Transient { .. })
    ));
    assert_eq!(
        suite
            .app
            .attempts(&exhausted.run)
            .await
            .must("attempts")
            .len(),
        4
    );

    let exp = suite
        .app
        .send(Exponential::call(()))
        .await
        .must("send exponential");
    assert!(matches!(
        failed(&suite.app, &exp.run, RESULT_WAIT).await,
        WaitError::Failed(RetryCode::Transient { .. })
    ));
    assert_eq!(suite.app.attempts(&exp.run).await.must("attempts").len(), 4);

    let code_retried = suite
        .app
        .send(RetryErrorCode::call(()))
        .await
        .must("send retry_error_code");
    assert!(matches!(
        failed(&suite.app, &code_retried.run, RESULT_WAIT).await,
        WaitError::Failed(RetryCode::RetryableError { .. })
    ));
    assert_eq!(
        suite
            .app
            .attempts(&code_retried.run)
            .await
            .must("attempts")
            .len(),
        2
    );

    let code_not_retried = suite
        .app
        .send(RetryOtherCode::call(()))
        .await
        .must("send retry_other_code");
    assert!(matches!(
        failed(&suite.app, &code_not_retried.run, RESULT_WAIT).await,
        WaitError::Failed(RetryCode::RetryableError { .. })
    ));
    assert_eq!(
        suite
            .app
            .attempts(&code_not_retried.run)
            .await
            .must("attempts")
            .len(),
        1
    );
}

#[tokio::test]
#[serial]
async fn test_idempotency_keys_batches_delays_cancel_and_task_sends() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;

    let token = format!("idem-{}", Uuid::new_v4().simple());
    let key = Once::keep(format!("key-{token}"), Duration::from_secs(3600));
    let first = suite
        .app
        .send_keyed(
            Idempotent::call(TokenInput {
                token: token.clone(),
            }),
            key.clone(),
        )
        .await
        .must("first keyed send");
    let duplicate = suite
        .app
        .send_keyed(
            Idempotent::call(TokenInput {
                token: token.clone(),
            }),
            key.clone(),
        )
        .await;
    let perennial::KeyedSendOutcome::AlreadySent(dup) = duplicate else {
        panic!("the duplicate keyed send names the first run, got {duplicate:?}");
    };
    assert_eq!(first.run.id().to_string(), dup.run.id().to_string());
    assert_eq!(
        succeeded(&suite.app, &first.run, RESULT_WAIT).await,
        format!("done_{token}")
    );

    let conflict = suite
        .app
        .send_keyed(
            Idempotent::call(TokenInput {
                token: format!("{token}-different"),
            }),
            key,
        )
        .await;
    assert!(
        matches!(&conflict, KeyedSendOutcome::KeyConflict(named) if named.run.id() == first.run.id()),
        "different input under the same key must conflict with the first run: {conflict:?}"
    );

    // Task sending another task via attempt.app().send(...)
    let parent_send = suite
        .app
        .send(AsyncSends::call(SimpleInput { x: 15 }))
        .await
        .must("send async_sends");
    let child_id_text = succeeded(&suite.app, &parent_send.run, RESULT_WAIT).await;
    let child_id: perennial::TaskRunId = child_id_text.parse().must("valid child task id");
    let child_ref = Simple::ref_of(child_id);
    assert_eq!(succeeded(&suite.app, &child_ref, RESULT_WAIT).await, 30);

    // Delayed task cancelled before due time
    let delayed = suite
        .app
        .send(Simple::call(SimpleInput { x: 99 }).delay(Duration::from_secs(60)))
        .await
        .must("send delayed");
    suite
        .app
        .cancel(
            &delayed.run,
            CancelScope::OnlyIfNotRunning,
            "cancel delayed",
        )
        .await
        .must("cancel delayed task");
    assert_eq!(
        cancelled(&failed(&suite.app, &delayed.run, RESULT_WAIT).await),
        TaskRunEndCancel::TaskRunCancelledByOperator
    );

    // Batch send
    let batch = suite
        .app
        .send_batch(vec![
            Simple::call(SimpleInput { x: 1 }),
            Simple::call(SimpleInput { x: 2 }),
            Simple::call(SimpleInput { x: 3 }),
        ])
        .await
        .must("send batch");
    assert_eq!(batch.answers.len(), 3);
    let mut results = Vec::new();
    for item in &batch.answers {
        results.push(succeeded(&suite.app, &item.run, RESULT_WAIT).await);
    }
    assert_eq!(results, vec![2, 4, 6]);
}

#[tokio::test]
#[serial]
async fn test_fencing_tokens_across_execution_modes_and_retry() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let mut isolated_and_async = suite.worker(Profile::SplitShared1x4).await;

    let iso_a = suite
        .app
        .send(FenceIsolatedAsync::call(()))
        .await
        .must("send fence_isolated_async");
    let f1 = succeeded(&suite.app, &iso_a.run, RESULT_WAIT).await;
    assert_eq!(f1.task_id, iso_a.run.id().to_string());
    assert!(f1.value >= 1);
    assert_eq!(f1.attempt, 1);

    let iso_b = suite
        .app
        .send(FenceIsolatedBlocking::call(()))
        .await
        .must("send fence_isolated_blocking");
    let f2 = succeeded(&suite.app, &iso_b.run, RESULT_WAIT).await;
    assert_eq!(f2.attempt, 1);
    assert!(f2.value >= 1);

    let sh_a = suite
        .app
        .send(FenceSharedAsync::call(()))
        .await
        .must("send fence_shared_async");
    let f3 = succeeded(&suite.app, &sh_a.run, RESULT_WAIT).await;
    assert_eq!(f3.attempt, 1);

    // A second worker with a thread seat serves the thread task: the first one is stopped, so that no isolated
    // child of it can take the run.
    let _end = isolated_and_async.stop().await;
    let _isolated_and_thread = suite.worker(Profile::SplitThread1x4).await;
    let sh_t = suite
        .app
        .send(FenceSharedThread::call(()))
        .await
        .must("send fence_shared_thread");
    let f4 = succeeded(&suite.app, &sh_t.run, RESULT_WAIT).await;
    assert_eq!(f4.attempt, 1);

    let token = format!("fence-retry-{}", Uuid::new_v4().simple());
    let retry_run = suite
        .app
        .send(FenceRetry::call(TokenInput { token }))
        .await
        .must("send fence_retry");
    let fr = succeeded(&suite.app, &retry_run.run, RESULT_WAIT).await;
    assert_eq!(fr.counted_run, 2);
    assert_eq!(fr.fence.attempt, 2);
    assert!(fr.fence.value >= 2);
}

/// The token of a rerun is above the token of every attempt before it in the
/// chain, although the attempt numbers begin again in each run.
#[tokio::test]
#[serial]
async fn the_fencing_token_of_a_rerun_is_above_every_attempt_before_it_in_the_chain() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let token = format!("fence-chain-{}", Uuid::new_v4().simple());

    let sent = suite
        .app
        .send(FenceChain::call(TokenInput {
            token: token.clone(),
        }))
        .await
        .must("send fence_chain");
    let first = failed(&suite.app, &sent.run, RESULT_WAIT).await;
    assert!(
        matches!(first, WaitError::Failed(FenceCode::Transient { .. })),
        "the sent run: {first:?}"
    );
    let rerun = suite
        .app
        .rerun(&sent.run, "the first rerun")
        .await
        .must("rerun the sent run");
    let second = failed(&suite.app, &rerun.run, RESULT_WAIT).await;
    assert!(
        matches!(second, WaitError::Failed(FenceCode::Transient { .. })),
        "the first rerun: {second:?}"
    );
    let last = suite
        .app
        .rerun(&rerun.run, "the rerun of the rerun")
        .await
        .must("rerun the rerun");
    assert_eq!(
        succeeded(&suite.app, &last.run, RESULT_WAIT).await,
        CHAIN_FAILED_STARTS + 1
    );

    let starts: Vec<ChainStart> = suite
        .markers
        .read(&chain_marker(&token))
        .expect("the marker of the chain")
        .lines()
        .map(|line| serde_json::from_str(line).expect("a line of the chain"))
        .collect();
    let numbers: Vec<u32> = starts.iter().map(|start| start.attempt).collect();
    let of_a_failed_run = 1..=CHAIN_ATTEMPTS;
    let expected: Vec<u32> = of_a_failed_run
        .clone()
        .chain(of_a_failed_run)
        .chain([1])
        .collect();
    assert_eq!(numbers, expected, "the attempt numbers begin again");
    assert!(
        starts
            .iter()
            .all(|start| start.operation_key == starts[0].operation_key),
        "one chain has one operation key: {starts:?}"
    );
    assert!(
        starts
            .windows(2)
            .all(|pair| pair[0].fencing_token < pair[1].fencing_token),
        "the tokens of the chain do not strictly grow: {starts:?}"
    );
}

fn ended_attempt(facts: &AttemptFacts) -> &AttemptEnded {
    match facts {
        AttemptFacts::Ended(ended) => ended,
        other => panic!("expected an ended attempt, got {other:?}"),
    }
}

fn failed_code(attempt: &AttemptEnded) -> &str {
    match &attempt.end {
        AttemptEnd::Failed { error, .. } => error.code.as_str(),
        other => panic!("expected a failed attempt, got {other:?}"),
    }
}

fn attempt_ended_at(attempt: &AttemptEnded) -> Timestamp {
    match &attempt.end {
        AttemptEnd::Completed { ended_at }
        | AttemptEnd::Failed { ended_at, .. }
        | AttemptEnd::EndedByEngine { ended_at, .. }
        | AttemptEnd::Cancelled { ended_at, .. } => *ended_at,
    }
}

#[tokio::test]
#[serial]
async fn test_run_reads_and_attempt_records() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;

    // (a) a completed run has one attempt with its instants in order and the worker that ran it.
    let simple = suite
        .app
        .send(Simple::call(SimpleInput { x: 4 }))
        .await
        .must("send simple");
    assert_eq!(succeeded(&suite.app, &simple.run, RESULT_WAIT).await, 8);
    let attempts = suite
        .app
        .attempts(&simple.run)
        .await
        .must("attempts of simple");
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    let only = ended_attempt(&attempts[0]);
    assert!(matches!(only.end, AttemptEnd::Completed { .. }));
    let began = only.began_at.must("a completed attempt began");
    assert!(
        only.claimed_at <= began && began <= attempt_ended_at(only),
        "{only:?}"
    );
    assert!(!only.worker.to_string().is_empty(), "{only:?}");

    // (b) an exhausted retry policy: every attempt is numbered, failed with its code, and ordered in time.
    let exhausted = suite
        .app
        .send(RetryExhausted::call(()))
        .await
        .must("send retry_exhausted");
    assert!(matches!(
        failed(&suite.app, &exhausted.run, RESULT_WAIT).await,
        WaitError::Failed(RetryCode::Transient { .. })
    ));
    let attempts = suite.app.attempts(&exhausted.run).await.must("attempts");
    assert_eq!(attempts.len(), 4, "{attempts:?}");
    let mut previous_end: Option<Timestamp> = None;
    for (index, facts) in attempts.iter().enumerate() {
        let attempt = ended_attempt(facts);
        assert_eq!(attempt.number as usize, index + 1);
        assert_eq!(failed_code(attempt), "TRANSIENT");
        let began = attempt.began_at.must("a failed attempt began");
        if let Some(earlier) = previous_end {
            assert!(
                earlier <= began,
                "attempt {} began before the one before it ended",
                attempt.number
            );
        }
        previous_end = Some(attempt_ended_at(attempt));
    }

    // (c) a declared error with no retry: one attempt with its code.
    let deliberate = suite
        .app
        .send(DeliberateErrorTask::call(()))
        .await
        .must("send error");
    assert!(matches!(
        failed(&suite.app, &deliberate.run, RESULT_WAIT).await,
        WaitError::Failed(BasicCode::DeliberateError { .. })
    ));
    let attempts = suite.app.attempts(&deliberate.run).await.must("attempts");
    assert_eq!(attempts.len(), 1);
    assert_eq!(failed_code(ended_attempt(&attempts[0])), "DELIBERATE_ERROR");

    // (d) two failures and then a success: the first two attempts failed, the last completed.
    let token = format!("attempts-{}", Uuid::new_v4().simple());
    let recovering = suite
        .app
        .send(RetrySuccess::call(TokenInput { token }))
        .await
        .must("send retry_success");
    assert_eq!(
        succeeded(&suite.app, &recovering.run, RESULT_WAIT).await,
        "succeeded_on_attempt_3"
    );
    let attempts = suite.app.attempts(&recovering.run).await.must("attempts");
    assert_eq!(attempts.len(), 3);
    assert_eq!(failed_code(ended_attempt(&attempts[0])), "TRANSIENT");
    assert_eq!(failed_code(ended_attempt(&attempts[1])), "TRANSIENT");
    assert!(matches!(
        ended_attempt(&attempts[2]).end,
        AttemptEnd::Completed { .. }
    ));

    // (e) a delayed run cancelled before it is due reads as ended and cancelled.
    let delayed = suite
        .app
        .send(Simple::call(SimpleInput { x: 1 }).delay(Duration::from_secs(60)))
        .await
        .must("send delayed");
    // (g) a wait shorter than the delay is no error: the run is still open.
    assert!(matches!(
        suite
            .app
            .wait(&delayed.run, Duration::from_millis(300))
            .await,
        Ok(WaitAnswer::StillOpen(_))
    ));
    // (h) the open run names its task, its queue and the priority of that queue.
    let open = suite
        .app
        .state(&delayed.run)
        .await
        .must("state of the delayed run");
    assert_eq!(open.task_name, Simple::NAME);
    assert!(
        matches!(&open.queue, TaskRunQueue::OnQueue(on) if on.name == DEFAULT_QUEUE.name()),
        "{open:?}"
    );
    assert_eq!(open.priority, DEFAULT_QUEUE_PRIORITY);
    assert!(matches!(open.state, TaskRunState::Open(_)), "{open:?}");
    suite
        .app
        .cancel(
            &delayed.run,
            CancelScope::OnlyIfNotRunning,
            "attempt records",
        )
        .await
        .must("cancel delayed");
    let closed = suite
        .app
        .state(&delayed.run)
        .await
        .must("state after the cancel");
    assert!(
        matches!(&closed.state, TaskRunState::Ended(ended) if ended.end == RunEndKind::Cancelled),
        "{closed:?}"
    );

    // (f) a run id that no row holds yet.
    // The id of a run of another database: a well formed id (its text carries a checksum) that this database
    // holds no row for.
    let elsewhere = Suite::start(BIN, Instance::Default).await;
    let _elsewhere_worker = elsewhere.worker(Profile::Isolated1).await;
    let foreign = elsewhere
        .app
        .send(Simple::call(SimpleInput { x: 1 }))
        .await
        .must("send in the other database");
    let missing_id = foreign.run.id().clone();
    let missing = Simple::ref_of(missing_id);
    // The id is new, so its id range can still accept commits: the answer is `RunNotFoundMayStillCommit`;
    // `RunNotFound` is for an id of a closed range.
    assert!(matches!(
        suite.app.state(&missing).await,
        Err(ReadReason::RunNotFoundMayStillCommit(_))
    ));
}

#[tokio::test]
#[serial]
async fn test_start_deadlines() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;

    // (a) a first attempt that cannot start in time never starts: the only child process is busy, the start-by
    // passes while the run waits, and the body does not run. A start-by in the past is refused at the send.
    let blocker = suite
        .app
        .send(Slow::call(DurationInput { duration_ms: 6_000 }))
        .await
        .must("send the blocker")
        .run;
    wait_running(&suite.app, &blocker, RESULT_WAIT).await;
    let token = format!("late-{}", Uuid::new_v4().simple());
    let late = suite
        .app
        .send(
            MarkTask::call(MarkInput {
                token: token.clone(),
                label: "ran".to_owned(),
            })
            .start_by(StartBy::FirstAttempt(Duration::from_secs(1))),
        )
        .await
        .must("send a run that must start within one second")
        .run;
    assert_eq!(
        deadline_passed(&failed(&suite.app, &late, RESULT_WAIT).await),
        TaskRunEndDeadline::DeadlinePassedBeforeAttempt
    );
    assert!(
        suite.markers.read(&token).is_none(),
        "the body of a late run must not run"
    );
    assert!(suite.app.attempts(&late).await.must("attempts").is_empty());
    assert_eq!(
        succeeded(&suite.app, &blocker, RESULT_WAIT).await,
        "slept_6000"
    );
    let past = chrono::Utc::now() - chrono::Duration::seconds(10);
    assert!(matches!(
        suite
            .app
            .send(Simple::call(SimpleInput { x: 1 }).start_by(StartBy::FirstAttempt(past)))
            .await,
        SendOutcome::NotSent(_)
    ));

    // (b) a start-by one minute after the due time is met by a free worker.
    let timely = suite
        .app
        .send(
            Simple::call(SimpleInput { x: 6 })
                .start_by(StartBy::FirstAttempt(Duration::from_secs(60))),
        )
        .await
        .must("send a timely run");
    assert_eq!(succeeded(&suite.app, &timely.run, RESULT_WAIT).await, 12);

    // (c) a retry whose delay (60 s) is past the start-by of every attempt is not made.
    let no_room = suite
        .app
        .send(RetryLongInterval::call(()).start_by(StartBy::EveryAttempt(Duration::from_secs(10))))
        .await
        .must("send a run with no room to retry");
    let end = failed(&suite.app, &no_room.run, RESULT_WAIT).await;
    assert!(
        matches!(
            end,
            WaitError::Failed(RetryCode::Transient { .. }) | WaitError::NotCompleted(_)
        ),
        "{end:?}"
    );
    assert_eq!(
        suite
            .app
            .attempts(&no_room.run)
            .await
            .must("attempts")
            .len(),
        1,
        "the retry after 60 s is past the start-by of 10 s"
    );

    // (d) a start-by with room for the retries lets every attempt run.
    let token = format!("room-{}", Uuid::new_v4().simple());
    let room = suite
        .app
        .send(
            RetrySuccess::call(TokenInput { token })
                .start_by(StartBy::EveryAttempt(Duration::from_secs(60))),
        )
        .await
        .must("send a run with room to retry");
    assert_eq!(
        succeeded(&suite.app, &room.run, RESULT_WAIT).await,
        "succeeded_on_attempt_3"
    );
    assert_eq!(
        suite.app.attempts(&room.run).await.must("attempts").len(),
        3
    );
}

/// The number of task runs in the database of the suite.
async fn task_run_rows(database: &perennial_test_support::tokio_postgres::Client) -> i64 {
    database
        .query_one("SELECT count(*) FROM perennial.perennial_task_runs", &[])
        .await
        .must("count the task runs")
        .get(0)
}

/// The code and the name of the field of a send that the client refused as an invalid call.
fn refused_call<R: std::fmt::Debug>(answer: SendOutcome<R>) -> (SendInvalid, String) {
    match answer {
        SendOutcome::NotSent(SendReason::InvalidCall(invalid)) => (invalid.code, invalid.field),
        other => panic!("expected a send refused as an invalid call, got {other:?}"),
    }
}

#[tokio::test]
#[serial]
async fn test_a_send_with_an_argument_out_of_its_range_is_refused_and_writes_nothing() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await; // installs the schema
    let database = suite.client().await;
    let before = task_run_rows(&database).await;

    let priority_zero = suite
        .app
        .send(Simple::call(SimpleInput { x: 1 }).priority(0))
        .await;
    let priority_above = suite
        .app
        .send(Simple::call(SimpleInput { x: 1 }).priority(101))
        .await;
    let delay_above = suite
        .app
        .send(Simple::call(SimpleInput { x: 1 }).delay(Duration::from_secs(36_500 * 10 * 86_400)))
        .await;

    assert_eq!(
        refused_call(priority_zero),
        (SendInvalid::CountOutOfRange, "priority".to_owned())
    );
    assert_eq!(
        refused_call(priority_above),
        (SendInvalid::CountOutOfRange, "priority".to_owned())
    );
    assert_eq!(
        refused_call(delay_above),
        (SendInvalid::DurationOutOfRange, "delay".to_owned())
    );
    assert_eq!(
        task_run_rows(&database).await,
        before,
        "a refused send wrote a task run"
    );
}

#[tokio::test]
#[serial]
async fn test_an_input_that_cannot_be_written_is_refused_as_input_refused_and_writes_nothing() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await; // installs the schema
    let database = suite.client().await;
    let before = task_run_rows(&database).await;

    let answer = suite.app.send(RefusesItsInput::call(UnwritableInput)).await;

    assert_eq!(
        refused_call(answer),
        (SendInvalid::InputRefused, "input".to_owned())
    );
    assert_eq!(
        task_run_rows(&database).await,
        before,
        "a refused send wrote a task run"
    );
}
