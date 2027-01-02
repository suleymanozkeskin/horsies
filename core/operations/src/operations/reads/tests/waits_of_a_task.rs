//! The waits of a task run on a database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::support::{
    begin_attempt, connect_app, connect_plain, defect_of_panic_payload, refusal_of, run,
    send_owed_notices, send_task_run, send_task_run_with, ErasableCodec, LONG_WAIT, NO_RUN,
};
use super::task_values::{publish_again, publish_progress, register_progress};
use crate::operations::reads::*;
use crate::operations::wire::families::reads::MaxWait;
use perennial_core_db::db_test_support::listening::until_the_wait_listens;
use perennial_core_model::catalog::{InvalidCallCode, RunEndKind, TaskRunStateCode};
use perennial_core_model::core::id_texts::ChangeToken;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_model::refusal::{
    CallField, DefectCause, RefusalKind, RegisteredName, TaskRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::output_chunks::{
    append_output_chunk, cut_output_for_test, AppendOutputChunkRequest, OutputChunkData,
};
use perennial_core_store::broker::workflow_waits::ChangeAfter;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The slice that the waits of the family use between two reads (the default
/// of the broker wait): a notice answers well before it.
const SLICE: Duration = Duration::from_secs(1);

/// The time inside which a notice must answer a wait: far under the slice.
const NOTICE_ANSWER_BOUND: Duration = Duration::from_millis(850);

fn wait_for_end(run: TaskRunId, max_wait: Duration) -> WaitTaskRun {
    WaitTaskRun {
        run,
        expected: ExpectedDefinition::Any,
        max_wait: MaxWait(max_wait),
    }
}

fn named(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a name")
}

fn invalid(code: InvalidCallCode, field: CallField) -> RefusalKind {
    RefusalKind::InvalidCall { code, field }
}

#[tokio::test]
async fn a_wait_for_the_end_wakes_at_the_task_done_notice_before_its_repoll_slice() {
    let fx = TaskSendFixture::new().await;
    let on = Arc::new(connect_plain(fx.pool.url()).await);
    let id = send_task_run(&fx, "plain_task").await;
    let waiting = {
        let on = Arc::clone(&on);
        tokio::spawn(async move {
            let started = Instant::now();
            let answer = run(&on, wait_for_end(id, LONG_WAIT)).await;
            (answer, started.elapsed())
        })
    };
    until_the_wait_listens(fx.pool.url()).await;
    assert!(!waiting.is_finished(), "the run is open: the wait waits");
    fx.end_task_run_completed(id.uuid(), fx.period_14d_class)
        .await;
    send_owed_notices(&fx).await;
    let (answer, elapsed) = waiting.await.expect("the wait task");
    assert!(
        elapsed < NOTICE_ANSWER_BOUND,
        "answered after {elapsed:?}, slice {SLICE:?}"
    );
    match answer.expect("the wait") {
        TaskWaitAnswer::Ended(end) => assert_eq!(end.outcome, RunEndKind::Completed),
        TaskWaitAnswer::TimedOut { .. } => panic!("the run ended"),
    }
}

#[tokio::test]
async fn a_wait_for_a_run_that_ended_answers_at_once() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    fx.end_task_run_completed(id.uuid(), fx.period_14d_class)
        .await;
    let answer = run(&on, wait_for_end(id, LONG_WAIT))
        .await
        .expect("the wait");
    assert!(matches!(answer, TaskWaitAnswer::Ended(_)));
}

#[tokio::test]
async fn a_wait_ends_at_max_wait_with_the_state_of_the_open_run() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    let started = Instant::now();
    let answer = run(&on, wait_for_end(id, Duration::from_millis(300)))
        .await
        .expect("the wait");
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert_eq!(
        answer,
        TaskWaitAnswer::TimedOut {
            last_state: TaskRunStateCode::Waiting
        }
    );
}

#[tokio::test]
async fn a_wait_of_zero_reads_the_run_once_and_answers_still_open() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    assert_eq!(
        run(&on, wait_for_end(id, Duration::ZERO))
            .await
            .expect("a wait of zero answers"),
        TaskWaitAnswer::TimedOut {
            last_state: TaskRunStateCode::Waiting
        }
    );
}

#[tokio::test]
async fn a_wait_for_an_unknown_run_or_a_run_of_another_definition_is_refused() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    assert_eq!(
        refusal_of(&on, wait_for_end(TaskRunId::new(NO_RUN), LONG_WAIT)).await,
        RefusalKind::RunNotFound
    );
    let id = send_task_run(&fx, "plain_task").await;
    let wrong = WaitTaskRun {
        run: id,
        expected: ExpectedDefinition::Named(named("shared_task")),
        max_wait: MaxWait(LONG_WAIT),
    };
    assert!(matches!(
        refusal_of(&on, wrong).await,
        RefusalKind::RunOfAnotherDefinition { .. }
    ));
}

#[tokio::test]
async fn a_wait_ends_with_the_defect_client_closed_during_call_when_the_client_closes() {
    let fx = TaskSendFixture::new().await;
    let on = Arc::new(connect_plain(fx.pool.url()).await);
    let id = send_task_run(&fx, "plain_task").await;
    let waiting = {
        let on = Arc::clone(&on);
        tokio::spawn(async move { run(&on, wait_for_end(id, LONG_WAIT)).await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    on.calls().cancel();
    let panic = waiting
        .await
        .expect_err("the wait ends with a defect, not an answer")
        .into_panic();
    let defect = defect_of_panic_payload(panic);
    assert_eq!(defect.cause, DefectCause::ClientClosedDuringCall);
}

#[tokio::test]
async fn a_published_wait_wakes_at_the_run_change_notice_and_the_token_names_the_publish() {
    let fx = TaskSendFixture::new().await;
    let on = Arc::new(connect_plain(fx.pool.url()).await);
    let id = send_task_run(&fx, "plain_task").await;
    register_progress(&fx).await;
    let generation = begin_attempt(&fx, id).await;
    let first = WaitTaskPublished {
        run: id,
        expected: ExpectedDefinition::Any,
        value: named("progress"),
        max_wait: MaxWait(LONG_WAIT),
    };
    let waiting = {
        let on = Arc::clone(&on);
        tokio::spawn(async move {
            let started = Instant::now();
            (run(&on, first).await, started.elapsed())
        })
    };
    until_the_wait_listens(fx.pool.url()).await;
    assert!(
        !waiting.is_finished(),
        "nothing is published: the wait waits"
    );
    publish_again(&fx, id, generation, b"{\"pct\":50}").await;
    send_owed_notices(&fx).await;
    let (answer, elapsed) = waiting.await.expect("the wait task");
    assert!(elapsed < NOTICE_ANSWER_BOUND, "answered after {elapsed:?}");
    let TaskPublishedWaitAnswer::Published(seen) = answer.expect("the wait") else {
        panic!("a value was published");
    };
    assert_eq!(seen.value.as_bytes(), b"{\"pct\":50}");
    assert_eq!(seen.skipped, 0);
    let after = WaitTaskPublishedAfter {
        run: id,
        expected: ExpectedDefinition::Any,
        value: named("progress"),
        after: seen.token,
        max_wait: MaxWait(Duration::from_millis(300)),
    };
    assert_eq!(
        run(&on, after).await.expect("the wait after the token"),
        TaskPublishedWaitAnswer::TimedOut {
            last_state: TaskRunStateCode::Running
        }
    );
}

#[tokio::test]
async fn a_published_wait_of_an_ended_run_with_no_newer_value_answers_at_once_that_none_can_come() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    register_progress(&fx).await;
    fx.end_task_run_completed(id.uuid(), fx.period_14d_class)
        .await;
    let wait = WaitTaskPublished {
        run: id,
        expected: ExpectedDefinition::Any,
        value: named("progress"),
        max_wait: MaxWait(LONG_WAIT),
    };
    assert_eq!(
        run(&on, wait).await.expect("the wait"),
        TaskPublishedWaitAnswer::NoMoreValues {
            end: RunEndKind::Completed
        }
    );
}

#[tokio::test]
async fn a_published_wait_refuses_a_token_of_another_run_another_kind_or_another_value() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    let other = send_task_run(&fx, "plain_task").await;
    let progress = register_progress(&fx).await;
    let wait = |after: ChangeToken| WaitTaskPublishedAfter {
        run: id,
        expected: ExpectedDefinition::Any,
        value: named("progress"),
        after,
        max_wait: MaxWait(Duration::from_millis(300)),
    };
    assert_eq!(
        refusal_of(
            &on,
            wait(ChangeToken::of_published(other.uuid(), progress, 1))
        )
        .await,
        RefusalKind::TokenOfAnotherRun
    );
    assert_eq!(
        refusal_of(&on, wait(ChangeToken::of_state_change_seq(id.uuid(), 1))).await,
        invalid(InvalidCallCode::TextOfAnotherKind, CallField::After)
    );
    assert_eq!(
        refusal_of(
            &on,
            wait(ChangeToken::of_published(id.uuid(), progress + 1, 1))
        )
        .await,
        invalid(InvalidCallCode::TextOfAnotherDefinition, CallField::After)
    );
}

#[tokio::test]
async fn a_published_wait_of_a_name_the_task_does_not_declare_is_published_value_not_declared() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    let wait = WaitTaskPublished {
        run: id,
        expected: ExpectedDefinition::Any,
        value: named("nothing"),
        max_wait: MaxWait(LONG_WAIT),
    };
    assert_eq!(
        refusal_of(&on, wait).await,
        invalid(
            InvalidCallCode::PublishedValueNotDeclared,
            CallField::Published
        )
    );
}

#[tokio::test]
async fn a_published_wait_of_a_value_whose_key_is_erased_is_value_erased() {
    let fx = TaskSendFixture::new().await;
    let codec = ErasableCodec::new();
    let on = connect_app(fx.pool.url(), Arc::clone(&codec) as Arc<dyn ValueCodec>).await;
    let id = send_task_run_with(&fx, "plain_task", b"{}", None).await;
    register_progress(&fx).await;
    let generation = begin_attempt(&fx, id).await;
    publish_again(&fx, id, generation, b"1").await;
    publish_with_codec(&fx, id, generation, codec.as_ref()).await;
    codec.erase();
    let wait = WaitTaskPublished {
        run: id,
        expected: ExpectedDefinition::Any,
        value: named("progress"),
        max_wait: MaxWait(LONG_WAIT),
    };
    assert_eq!(refusal_of(&on, wait).await, RefusalKind::ValueErased);
}

/// Publishes `progress` again with a value that `codec` encoded.
async fn publish_with_codec(
    fx: &TaskSendFixture,
    run: TaskRunId,
    generation: i64,
    codec: &dyn perennial_core_model::core::value_codec::ValueCodec,
) {
    use perennial_core_store::broker::enqueue_task::NoticeDrain;
    use perennial_core_store::broker::published_values::{
        publish_task_value, PublishTaskValueRequest,
    };
    let value_name_id: i32 = perennial_core_store::test_support::sql::query_scalar(
        "SELECT value_name_id FROM perennial.perennial_value_names WHERE owner_kind = 1 AND name = 'progress'",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("the value name id");
    let fence = AttemptFence::new(run.uuid(), generation, fx.ids.worker_id, 1).expect("a fence");
    publish_task_value(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &PublishTaskValueRequest {
            fence,
            retention_class_id: fx.period_14d_class,
            value_name_id,
            value: b"2".to_vec(),
            codec_root: perennial_core_model::core::value_codec::CodecRoot::task_run(
                fence.task_run_id,
            ),
            stored_value_limit: None,
        },
        Some(codec),
    )
    .await
    .expect("publish with the codec");
}

/// The position after the chunk `number` of the first attempt.
fn first_attempt_after(number: i32) -> OutputStart {
    OutputStart::After(OutputPosition { attempt: 1, number })
}

#[tokio::test]
async fn an_output_wait_answers_the_chunks_after_a_position_then_done_at_the_end() {
    let fx = TaskSendFixture::new().await;
    let on = Arc::new(connect_plain(fx.pool.url()).await);
    let id = send_task_run(&fx, "plain_task").await;
    let generation = begin_attempt(&fx, id).await;
    let fence = AttemptFence::new(id.uuid(), generation, fx.ids.worker_id, 1).expect("a fence");
    let waiting = {
        let on = Arc::clone(&on);
        tokio::spawn(async move {
            let wait = WaitOutput {
                run: id,
                expected: ExpectedDefinition::Any,
                after: OutputStart::Beginning,
                max_wait: MaxWait(LONG_WAIT),
            };
            run(&on, wait).await
        })
    };
    until_the_wait_listens(fx.pool.url()).await;
    assert!(!waiting.is_finished(), "no chunk yet: the wait waits");
    append_output_chunk(
        &fx.core,
        StatementLog::Off,
        &AppendOutputChunkRequest {
            fence,
            retention_class_id: fx.period_14d_class,
            data: b"chunk-one".to_vec(),
            codec_root: perennial_core_model::core::value_codec::CodecRoot::task_run(
                fence.task_run_id,
            ),
            limit: perennial_core_model::core::task::OutputLimit::Unlimited,
        },
        None,
    )
    .await
    .expect("append chunk 1");
    let answer = tokio::time::timeout(Duration::from_secs(20), waiting)
        .await
        .expect("the wait reads the chunk at its next slice")
        .expect("the wait task")
        .expect("the wait");
    let OutputWaitAnswer::Chunks { chunks, .. } = answer else {
        panic!("expected chunks, got {answer:?}");
    };
    assert_eq!(chunks[0].seq, 1);
    assert_eq!(
        chunks[0].data,
        OutputChunkData::Decoded(b"chunk-one".to_vec())
    );
    cut_output_for_test(&fx.core, fence, fx.period_14d_class)
        .await
        .expect("append the end marker");
    assert_cut_after(&on, id, 1, 2).await;
    end_begun_attempt(&fx, id, generation).await;
    let done = WaitOutput {
        run: id,
        expected: ExpectedDefinition::Any,
        after: first_attempt_after(2),
        max_wait: MaxWait(LONG_WAIT),
    };
    assert!(matches!(
        run(&on, done).await.expect("the wait"),
        OutputWaitAnswer::Done(_)
    ));
}

#[tokio::test]
async fn an_output_wait_of_a_run_with_no_chunk_times_out_in_its_state_and_refuses_a_negative_position(
) {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    begin_attempt(&fx, id).await;
    let wait = |after: i32, max_wait: Duration| WaitOutput {
        run: id,
        expected: ExpectedDefinition::Any,
        after: first_attempt_after(after),
        max_wait: MaxWait(max_wait),
    };
    assert_eq!(
        run(&on, wait(0, Duration::from_millis(300)))
            .await
            .expect("the wait"),
        OutputWaitAnswer::TimedOut {
            last_state: TaskRunStateCode::Running
        }
    );
    assert_eq!(
        refusal_of(&on, wait(-1, LONG_WAIT)).await,
        invalid(InvalidCallCode::CountOutOfRange, CallField::After)
    );
    assert_eq!(
        run(&on, wait(0, Duration::ZERO))
            .await
            .expect("a wait of zero reads once"),
        OutputWaitAnswer::TimedOut {
            last_state: TaskRunStateCode::Running
        }
    );
}

#[tokio::test]
async fn a_published_value_read_after_two_publishes_counts_both() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    register_progress(&fx).await;
    publish_progress(&fx, id, b"1").await;
    let generation: i64 = perennial_core_store::test_support::sql::query_scalar(
        "SELECT claim_generation FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(id.uuid())
    .fetch_one(&fx.pool)
    .await
    .expect("the claim generation");
    publish_again(&fx, id, generation, b"2").await;
    let read = ReadTaskPublished {
        run: id,
        expected: ExpectedDefinition::Any,
        value: named("progress"),
    };
    match run(&on, read).await.expect("the read") {
        PublishedRead::Published(fact) => {
            assert_eq!(fact.value.as_bytes(), b"2");
            assert_eq!(fact.publish_count, 2);
        }
        PublishedRead::NotPublishedYet => panic!("published twice"),
    }
}

/// Asserts that a wait for the output of `id` after the chunk `after` answers the cut at the
/// end marker `marker`.
async fn assert_cut_after(on: &Connected, id: TaskRunId, after: i32, marker: i32) {
    let marked = WaitOutput {
        run: id,
        expected: ExpectedDefinition::Any,
        after: first_attempt_after(after),
        max_wait: MaxWait(LONG_WAIT),
    };
    assert_eq!(
        run(on, marked).await.expect("the wait"),
        OutputWaitAnswer::Cut {
            attempt: 1,
            seq: marker
        }
    );
}

/// Ends the begun attempt of `run` as completed.
async fn end_begun_attempt(fx: &TaskSendFixture, run: TaskRunId, generation: i64) {
    let _ = perennial_core_store::test_support::sql::query(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, p_ended_by => 1::smallint, \
             p_outcome => 1::smallint, p_worker_id => $3, p_claim_generation => $4, \
             p_attempt => 1::smallint, p_ended_how => 19::smallint, p_result => '\\x007b7d'::bytea)",
    )
    .bind(run.uuid())
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(generation)
    .fetch_one(&fx.pool)
    .await
    .expect("end the begun attempt");
}
