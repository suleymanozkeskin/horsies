//! Layer 1: task fundamentals on a live v0.9 worker — basic execution, inputs,
//! declared errors, complex outputs, timeouts, retries, panics, idempotency
//! keys, task-from-task sends, fencing tokens, reruns, delays, batches,
//! published values, output chunks, and pending cancel.

use std::time::Duration;

use horsies::{
    BatchItem, BlockingTask, BuiltInCode, CancelScope, FailureCode, KeyedSendError, Once,
    OutputRead, Task, TaskWaitError,
};
use horsies_test_worker::harness::{failed, succeeded, Suite};
use horsies_test_worker::instance::{Instance, Profile};
use horsies_test_worker::tasks::basic::{
    AsyncSends, AsyncTimeoutSleeper, BasicCode, ComplexResultTask, DeliberateErrorTask,
    DurationInput, Idempotent, Kwargs, KwargsInput, NoRetryTask, Panics, Simple, SimpleInput,
    TimeoutRetrySleeper, TimeoutSleeper, TokenInput, PROGRESS_VALUE,
};
use horsies_test_worker::tasks::fencing::{
    FenceIsolatedAsync, FenceIsolatedBlocking, FenceRetry, FenceSharedAsync, FenceSharedThread,
};
use horsies_test_worker::tasks::retry::{
    Exponential, RetryCode, RetryErrorCode, RetryExhausted, RetryOtherCode, RetrySuccess,
};
use serial_test::serial;
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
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
        .expect("send simple");
    assert_eq!(succeeded(&suite.app, &sent.run, RESULT_WAIT).await, 42);
    let published = suite
        .app
        .published(&sent.run, PROGRESS_VALUE)
        .await
        .expect("read published");
    assert_eq!(published.as_deref(), Some("x=21"));
    let output = suite
        .app
        .wait_output(&sent.run, None, RESULT_WAIT)
        .await
        .expect("read output chunks");
    let joined: Vec<u8> = match output {
        OutputRead::Chunks { chunks, .. } => chunks.into_iter().flat_map(|c| c.data).collect(),
        OutputRead::Done { .. } => Vec::new(),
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
        .expect("send kwargs");
    assert_eq!(succeeded(&suite.app, &kw.run, RESULT_WAIT).await, "21_hi");

    let kw_def = suite
        .app
        .send(Kwargs::call(KwargsInput {
            required: 5,
            optional: None,
            multiplier: None,
        }))
        .await
        .expect("send kwargs defaults");
    assert_eq!(
        succeeded(&suite.app, &kw_def.run, RESULT_WAIT).await,
        "5_default"
    );

    let complex = suite
        .app
        .send(ComplexResultTask::call(()))
        .await
        .expect("send complex");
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
        .expect("send error");
    match failed(&suite.app, &err_run.run, RESULT_WAIT).await {
        TaskWaitError::Failed(BasicCode::DeliberateError { detail }) => {
            assert_eq!(detail, "This is intentional");
        }
        other => panic!("expected DeliberateError, got {other:?}"),
    }

    let rerun = suite
        .app
        .rerun(&err_run.run, "layer1 rerun")
        .await
        .expect("rerun failed task");
    assert_ne!(rerun.run.id().to_string(), err_run.run.id().to_string());
    assert!(matches!(
        failed(&suite.app, &rerun.run, RESULT_WAIT).await,
        TaskWaitError::Failed(BasicCode::DeliberateError { .. })
    ));

    let no_retry = suite
        .app
        .send(NoRetryTask::call(()))
        .await
        .expect("send no_retry");
    assert!(matches!(
        failed(&suite.app, &no_retry.run, RESULT_WAIT).await,
        TaskWaitError::Failed(BasicCode::Permanent { .. })
    ));
    let attempts = suite.app.attempts(&no_retry.run).await.expect("attempts");
    assert_eq!(attempts.len(), 1);

    let panicked = suite.app.send(Panics::call(())).await.expect("send panic");
    match failed(&suite.app, &panicked.run, RESULT_WAIT).await {
        TaskWaitError::SystemFailure(sf) => {
            assert_eq!(
                sf.code,
                FailureCode::BuiltIn(BuiltInCode::UnhandledException)
            );
        }
        other => panic!("expected UnhandledException, got {other:?}"),
    }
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
        .expect("send blocking timeout");
    match failed(&suite.app, &blocking_to.run, RESULT_WAIT).await {
        TaskWaitError::SystemFailure(sf) => {
            assert_eq!(sf.code, FailureCode::BuiltIn(BuiltInCode::TaskTimeout));
        }
        other => panic!("expected TaskTimeout, got {other:?}"),
    }

    let async_to = suite
        .app
        .send(AsyncTimeoutSleeper::call(DurationInput {
            duration_ms: 10_000,
        }))
        .await
        .expect("send async timeout");
    match failed(&suite.app, &async_to.run, RESULT_WAIT).await {
        TaskWaitError::SystemFailure(sf) => {
            assert_eq!(sf.code, FailureCode::BuiltIn(BuiltInCode::TaskTimeout));
        }
        other => panic!("expected TaskTimeout, got {other:?}"),
    }

    let retry_to = suite
        .app
        .send(TimeoutRetrySleeper::call(DurationInput {
            duration_ms: 10_000,
        }))
        .await
        .expect("send timeout retry");
    assert!(matches!(
        failed(&suite.app, &retry_to.run, RESULT_WAIT).await,
        TaskWaitError::SystemFailure(_)
    ));
    let to_attempts = suite.app.attempts(&retry_to.run).await.expect("attempts");
    assert_eq!(to_attempts.len(), 2, "retried once on TaskTimeout");

    let token = format!("retry-ok-{}", Uuid::new_v4().simple());
    let ok_on_3 = suite
        .app
        .send(RetrySuccess::call(TokenInput { token }))
        .await
        .expect("send retry_success");
    assert_eq!(
        succeeded(&suite.app, &ok_on_3.run, RESULT_WAIT).await,
        "succeeded_on_attempt_3"
    );

    let exhausted = suite
        .app
        .send(RetryExhausted::call(()))
        .await
        .expect("send retry_exhausted");
    assert!(matches!(
        failed(&suite.app, &exhausted.run, RESULT_WAIT).await,
        TaskWaitError::Failed(RetryCode::Transient { .. })
    ));
    assert_eq!(
        suite
            .app
            .attempts(&exhausted.run)
            .await
            .expect("attempts")
            .len(),
        4
    );

    let exp = suite
        .app
        .send(Exponential::call(()))
        .await
        .expect("send exponential");
    assert!(matches!(
        failed(&suite.app, &exp.run, RESULT_WAIT).await,
        TaskWaitError::Failed(RetryCode::Transient { .. })
    ));
    assert_eq!(
        suite.app.attempts(&exp.run).await.expect("attempts").len(),
        4
    );

    let code_retried = suite
        .app
        .send(RetryErrorCode::call(()))
        .await
        .expect("send retry_error_code");
    assert!(matches!(
        failed(&suite.app, &code_retried.run, RESULT_WAIT).await,
        TaskWaitError::Failed(RetryCode::RetryableError { .. })
    ));
    assert_eq!(
        suite
            .app
            .attempts(&code_retried.run)
            .await
            .expect("attempts")
            .len(),
        2
    );

    let code_not_retried = suite
        .app
        .send(RetryOtherCode::call(()))
        .await
        .expect("send retry_other_code");
    assert!(matches!(
        failed(&suite.app, &code_not_retried.run, RESULT_WAIT).await,
        TaskWaitError::Failed(RetryCode::RetryableError { .. })
    ));
    assert_eq!(
        suite
            .app
            .attempts(&code_not_retried.run)
            .await
            .expect("attempts")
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
    let key = Once::new(format!("key-{token}"), Duration::from_secs(3600));
    let first = suite
        .app
        .send_keyed(
            Idempotent::call(TokenInput {
                token: token.clone(),
            }),
            key.clone(),
        )
        .await
        .expect("first keyed send");
    let dup = suite
        .app
        .send_keyed(
            Idempotent::call(TokenInput {
                token: token.clone(),
            }),
            key.clone(),
        )
        .await
        .expect("duplicate keyed send replays");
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
        .await
        .expect_err("different input under same key must conflict");
    assert!(matches!(conflict, KeyedSendError::KeyConflict(_)));

    // Task sending another task via attempt.app().send(...)
    let parent_send = suite
        .app
        .send(AsyncSends::call(SimpleInput { x: 15 }))
        .await
        .expect("send async_sends");
    let child_id_text = succeeded(&suite.app, &parent_send.run, RESULT_WAIT).await;
    let child_id: horsies::TaskRunId = child_id_text.parse().expect("valid child task id");
    let child_ref = Simple::ref_of(child_id);
    assert_eq!(succeeded(&suite.app, &child_ref, RESULT_WAIT).await, 30);

    // Delayed task cancelled before due time
    let delayed = suite
        .app
        .send(Simple::call(SimpleInput { x: 99 }).delay(Duration::from_secs(60)))
        .await
        .expect("send delayed");
    suite
        .app
        .cancel(
            &delayed.run,
            CancelScope::OnlyIfNotRunning,
            "cancel delayed",
        )
        .await
        .expect("cancel delayed task");
    assert!(matches!(
        suite.app.wait(&delayed.run, RESULT_WAIT).await,
        Err(TaskWaitError::Cancelled(_))
    ));

    // Batch send
    let batch = suite
        .app
        .send_batch(vec![
            BatchItem::new(Simple::call(SimpleInput { x: 1 })),
            BatchItem::new(Simple::call(SimpleInput { x: 2 })),
            BatchItem::new(Simple::call(SimpleInput { x: 3 })),
        ])
        .await
        .expect("send batch");
    assert_eq!(batch.answers.len(), 3);
    let mut results = Vec::new();
    for item in &batch.answers {
        results.push(succeeded(&suite.app, &item.run, RESULT_WAIT).await);
    }
    assert_eq!(results, vec![2, 4, 6]);
}

#[tokio::test]
#[serial]
#[ignore = "core: a fallback-served claim is held forever (core follow-ups part 2, item 11)"]
async fn test_fencing_tokens_across_execution_modes_and_retry() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _w1 = suite.worker(Profile::SplitShared1x4).await;
    let _w2 = suite.worker(Profile::ThreadOnly1x4).await;

    let iso_a = suite
        .app
        .send(FenceIsolatedAsync::call(()))
        .await
        .expect("send fence_isolated_async");
    let f1 = succeeded(&suite.app, &iso_a.run, RESULT_WAIT).await;
    assert_eq!(f1.task_id, iso_a.run.id().to_string());
    assert!(f1.value >= 1);
    assert_eq!(f1.attempt, 1);

    let iso_b = suite
        .app
        .send(FenceIsolatedBlocking::call(()))
        .await
        .expect("send fence_isolated_blocking");
    let f2 = succeeded(&suite.app, &iso_b.run, RESULT_WAIT).await;
    assert_eq!(f2.attempt, 1);
    assert!(f2.value >= 1);

    let sh_a = suite
        .app
        .send(FenceSharedAsync::call(()))
        .await
        .expect("send fence_shared_async");
    let f3 = succeeded(&suite.app, &sh_a.run, RESULT_WAIT).await;
    assert_eq!(f3.attempt, 1);

    let sh_t = suite
        .app
        .send(FenceSharedThread::call(()))
        .await
        .expect("send fence_shared_thread");
    let f4 = succeeded(&suite.app, &sh_t.run, RESULT_WAIT).await;
    assert_eq!(f4.attempt, 1);

    let token = format!("fence-retry-{}", Uuid::new_v4().simple());
    let retry_run = suite
        .app
        .send(FenceRetry::call(TokenInput { token }))
        .await
        .expect("send fence_retry");
    let fr = succeeded(&suite.app, &retry_run.run, RESULT_WAIT).await;
    assert_eq!(fr.counted_run, 2);
    assert_eq!(fr.fence.attempt, 2);
    assert!(fr.fence.value >= 2);
}
