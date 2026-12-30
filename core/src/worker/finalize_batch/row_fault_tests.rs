//! No row fails the other rows of its batch: a batch that one row can have
//! failed is sent again row by row, with a scripted write and on PostgreSQL.
//! The refusals that are about one row, a row that comes while the last
//! flusher ends, and a write that panics.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use super::statement::{classify_terminalization_error, row_fault_of};
use super::tests::{
    applied_outcome, gated_batcher, named_item, named_task, spawn_submit, submit_alone,
    submit_together, ScriptGate, WriteRecord,
};
use super::*;
use perennial_core_model::catalog::{RunEndKind, SeatEndCode};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec, CODEC_HEADER_CUSTOM};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::terminalization::{EndBatchOptions, TerminalizationError};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The longest wait for the answer of one submitted row. A row that no
/// flusher takes gets no answer; the bound ends the test then.
const ANSWER_BOUND: Duration = Duration::from_secs(20);

/// A batch write that fails each batch that holds `refused` with `error`,
/// and applies every other batch. Each write waits at `gate`.
struct RefusingWriter {
    record: Arc<WriteRecord>,
    gate: Arc<ScriptGate>,
    refused: Uuid,
    error: EndBatchWriteError,
}

impl EndBatchWriter for RefusingWriter {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        WorkDeadline::end_write(Duration::from_secs(5), span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        _deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        self.record.begin(batch);
        self.gate.pass().await;
        self.record.end();
        let holds_refused = batch
            .items()
            .iter()
            .any(|item| item.task_run_id == self.refused);
        match holds_refused {
            true => Err(self.error.clone()),
            false => Ok(applied_outcome(batch)),
        }
    }
}

fn unstorable(fault: RowFault) -> EndBatchWriteError {
    EndBatchWriteError::RowUnstorable {
        fault,
        detail: "the row is refused".to_owned(),
    }
}

async fn answer_of(row: JoinHandle<SubmitOutcome>) -> SubmitOutcome {
    tokio::time::timeout(ANSWER_BOUND, row)
        .await
        .expect("the row is answered")
        .expect("the submit does not panic")
}

/// The answers of the rows `a`, `refused` and `b`, and the batches that the
/// writer got. The three rows wait together while the one flusher writes the
/// row `lead`, so they are one batch; `error` fails each batch that holds
/// `refused`.
async fn answers_of_a_batch_that_one_row_fails(
    error: EndBatchWriteError,
) -> ([SubmitOutcome; 3], Vec<Vec<Uuid>>) {
    let record = Arc::new(WriteRecord::default());
    let gate = ScriptGate::shut();
    let writer = RefusingWriter {
        record: Arc::clone(&record),
        gate: Arc::clone(&gate),
        refused: named_task("refused"),
        error,
    };
    let batcher = FinalizeBatcher::new(writer, NonZeroUsize::MIN, 1_024, LockRegains::new());
    let lead = submit_alone(&batcher, "lead").await;
    let names = ["a", "refused", "b"].map(str::to_owned);
    let rows = submit_together(&batcher, &names).await;
    gate.open();

    assert!(matches!(answer_of(lead).await, SubmitOutcome::Written(_)));
    let mut answers = Vec::with_capacity(rows.len());
    for row in rows {
        answers.push(answer_of(row).await);
    }
    assert_eq!(
        batcher.counts(),
        (0, 0),
        "no row is in flight and none waits"
    );
    let answers = answers.try_into().expect("one answer per row");
    (answers, record.batches())
}

/// A batch that one of its rows can have failed is sent again row by row:
/// the other rows are written, and only the row that fails alone gets the
/// error, with its item. So for each error that one row can cause.
#[tokio::test]
async fn a_row_that_fails_its_batch_fails_alone_and_the_other_rows_are_written() {
    for error in [
        unstorable(RowFault::ValueRefusedByCodec),
        unstorable(RowFault::ErrorCodeNotRegistered),
        unstorable(RowFault::ContentRefused),
        EndBatchWriteError::Validation("an answer does not decode".to_owned()),
        EndBatchWriteError::Refused {
            transience: Transience::Permanent,
            detail: "a permit count is out of its range".to_owned(),
            sqlstate: Some("23514".to_owned()),
            cause: FailureCause::Connection,
        },
    ] {
        let ([a, refused, b], batches) = answers_of_a_batch_that_one_row_fails(error.clone()).await;

        assert!(
            matches!(
                (&a, &b),
                (SubmitOutcome::Written(_), SubmitOutcome::Written(_))
            ),
            "{error:?} fails the other rows: {a:?}, {b:?}"
        );
        assert_eq!(
            refused,
            SubmitOutcome::Failed {
                error,
                next_batching: RowBatching::Alone,
                item: named_item("refused"),
            }
        );
        assert_eq!(
            batches,
            vec![
                vec![named_task("lead")],
                vec![named_task("a"), named_task("refused"), named_task("b")],
                vec![named_task("a")],
                vec![named_task("refused")],
                vec![named_task("b")],
            ]
        );
    }
}

/// A failure that may clear for the same rows is no fault of one row: the
/// batch is not sent again row by row, and each row is answered to be sent
/// again.
#[tokio::test]
async fn a_failure_that_may_clear_does_not_send_its_batch_row_by_row() {
    let error = EndBatchWriteError::NotSent {
        transience: Transience::Transient,
        detail: "the database is down".to_owned(),
        cause: FailureCause::Connection,
    };

    let (answers, batches) = answers_of_a_batch_that_one_row_fails(error.clone()).await;

    for (answer, name) in answers.into_iter().zip(["a", "refused", "b"]) {
        assert_eq!(
            answer,
            SubmitOutcome::Failed {
                error: error.clone(),
                next_batching: RowBatching::Batchable,
                item: named_item(name),
            }
        );
    }
    assert_eq!(batches.len(), 2, "{batches:?}");
}

/// Rows that go back to the queue get a flusher when no steady one runs: the
/// surge flusher that sent their batch takes only full batches after it.
#[tokio::test]
async fn rows_of_a_split_batch_are_sent_when_only_a_surge_flusher_runs() {
    let (batcher, record) = gated_batcher(3, ScriptGate::opened());
    let mut sent = Vec::new();
    let mut items = Vec::new();
    let mut answers = Vec::new();
    for name in ["a", "b"] {
        let (reply, answer) = oneshot::channel();
        sent.push(SentRow {
            span_end: Instant::now() + ANSWER_BOUND,
            batching: RowBatching::Batchable,
            estimated_bytes: estimated_item_bytes(&named_item(name)),
            reply,
        });
        items.push(named_item(name));
        answers.push(answer);
    }
    {
        // The test is the surge flusher whose batch of two rows failed.
        let mut state = lock_state(&batcher.shared.state);
        state.surge_running = 1;
        state.in_flight_rows = 2;
    }

    let error = unstorable(RowFault::ContentRefused);
    put_back_alone(&batcher.shared, &error, sent, items);

    for answer in answers {
        let answered = tokio::time::timeout(ANSWER_BOUND, answer).await;
        assert!(
            matches!(answered, Ok(Ok(SubmitOutcome::Written(_)))),
            "a row that went back has no flusher: {answered:?}"
        );
    }
    assert_eq!(
        record.batches(),
        vec![vec![named_task("a")], vec![named_task("b")]]
    );
    assert_eq!(batcher.counts(), (0, 0));
}

/// A flusher that finds no batch does not count as running from that moment:
/// a row that is submitted before its task ended starts a flusher and is
/// written.
#[tokio::test]
async fn a_row_submitted_while_the_last_flusher_ends_is_written() {
    let (batcher, record) = gated_batcher(1, ScriptGate::opened());
    // The test is the one flusher, at its last look at the queue.
    lock_state(&batcher.shared.state).steady_running = 1;
    let last_look = take_next_batch(&batcher.shared, FlusherKind::Steady);
    assert!(last_look.is_none(), "the queue is empty");

    let late = spawn_submit(&batcher, "late");

    let answered = tokio::time::timeout(ANSWER_BOUND, late).await;
    assert!(
        matches!(answered, Ok(Ok(SubmitOutcome::Written(_)))),
        "the late row has no flusher: {answered:?}"
    );
    assert_eq!(record.batches(), vec![vec![named_task("late")]]);
}

/// A batch write that panics for each batch that holds `broken`, and applies
/// every other batch.
struct PanickingWriter {
    broken: Uuid,
}

impl EndBatchWriter for PanickingWriter {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        WorkDeadline::end_write(Duration::from_secs(5), span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        _deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        let holds_broken = batch
            .items()
            .iter()
            .any(|item| item.task_run_id == self.broken);
        match holds_broken {
            true => std::panic::resume_unwind(Box::new("the write broke")),
            false => Ok(applied_outcome(batch)),
        }
    }
}

/// A write that panics is a defect: the submit of its row panics and names the
/// task run. The one flusher goes on, so a later row is written.
#[tokio::test]
async fn a_write_that_panics_fails_its_submit_loud_and_the_flusher_goes_on() {
    let writer = PanickingWriter {
        broken: named_task("broken"),
    };
    let batcher = FinalizeBatcher::new(writer, NonZeroUsize::MIN, 1_024, LockRegains::new());

    let broken = tokio::time::timeout(ANSWER_BOUND, spawn_submit(&batcher, "broken"))
        .await
        .expect("the submit ends");
    let ended = broken.expect_err("the submit panics");
    let Ok(payload) = ended.try_into_panic() else {
        panic!("the submit was cancelled");
    };
    let Panicked(text) = Panicked::of_payload(payload.as_ref());
    assert!(text.contains(&named_task("broken").to_string()), "{text}");

    let later = answer_of(spawn_submit(&batcher, "later")).await;
    assert!(matches!(later, SubmitOutcome::Written(_)), "{later:?}");
    assert_eq!(batcher.counts(), (0, 0));
}

/// The server refusals that are about the content of a row: a code that is
/// not registered, a value that its type refuses, and a constraint of a
/// table of the end content or of a leaf of it. Every other one is not.
#[test]
fn a_server_refusal_is_about_a_row_by_its_code_and_its_table() {
    let content = Some(RowFault::ContentRefused);
    for (sqlstate, table, expected) in [
        ("22H02", None, Some(RowFault::ErrorCodeNotRegistered)),
        ("22021", None, content),
        ("22008", None, content),
        (
            "23514",
            Some("perennial_task_run_ends_c1_20261222"),
            content,
        ),
        (
            "23514",
            Some("perennial_task_run_superseded_attempts"),
            content,
        ),
        (
            "23514",
            Some("perennial_workflow_run_step_outcomes_c2"),
            content,
        ),
        ("23514", Some("perennial_queue_permits"), None),
        ("23514", None, None),
        ("42501", Some("perennial_task_run_ends"), None),
        ("40P01", None, None),
    ] {
        assert_eq!(
            row_fault_of(sqlstate, table),
            expected,
            "{sqlstate} {table:?}"
        );
    }
}

/// The seven engine invariants of `TerminalizationError` cannot come from user
/// input, a stored row, or a child frame: each crashes loud with subject and
/// cause instead of being disguised as a database refusal. A batch contract
/// violation stays `EndBatchWriteError::Validation`.
#[test]
fn engine_invariants_in_terminalization_crash_loud_with_subject_and_cause() {
    let task_run_id = named_task("a");
    let other_id = named_task("b");
    let exit_facts_err = perennial_core_model::core::lifecycle::ExitFacts::validate_for_seat_end(
        None,
        perennial_core_model::catalog::SeatEndCode::CrashedAloneInFreshChildProcess,
    )
    .expect_err("CrashedAloneInFreshChildProcess requires exit facts");
    let defects = [
        (
            TerminalizationError::MissingFence {
                task_run_id,
                ended_by: perennial_core_model::catalog::AttemptEndedBy::Worker,
            },
            "requires an attempt fence",
        ),
        (
            TerminalizationError::FenceTaskRunIdMismatch {
                expected: task_run_id,
                fence_task_run_id: other_id,
            },
            "does not match item task_run_id",
        ),
        (
            TerminalizationError::MissingSeatEnd {
                task_run_id,
                ended_by: perennial_core_model::catalog::AttemptEndedBy::Worker,
            },
            "requires a seat end code",
        ),
        (
            TerminalizationError::ExitFacts {
                task_run_id,
                source: exit_facts_err,
            },
            "invalid exit facts",
        ),
        (
            TerminalizationError::InvalidErrorCode {
                task_run_id,
                code: "not a code".to_owned(),
            },
            "not a code",
        ),
        (
            TerminalizationError::RetryDelayOverflow { task_run_id },
            "exceeds i64 microsecond range",
        ),
        (
            TerminalizationError::SuspectCountOutOfRange {
                task_run_id,
                got: 9,
            },
            "next_suspect_count 9",
        ),
    ];
    for (defect, cause_part) in defects {
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            classify_terminalization_error(defect)
        }));
        let payload = caught.expect_err("engine invariant must panic loud");
        let Panicked(text) = Panicked::of_payload(payload.as_ref());
        assert!(text.contains(&task_run_id.to_string()), "{text}");
        assert!(text.contains(cause_part), "{text}");
    }
    assert!(matches!(
        classify_terminalization_error(TerminalizationError::DuplicateTaskRunId { task_run_id }),
        EndBatchWriteError::Validation(_)
    ));
}

// ---------------------------------------------------------------------------
// On PostgreSQL
// ---------------------------------------------------------------------------

/// A codec that raises for the value `refused`, and stores every other value
/// as it is.
struct RefusingCodec {
    refused: &'static [u8],
}

impl ValueCodec for RefusingCodec {
    fn encode(&self, plain: &[u8], _context: &CodecContext) -> Vec<u8> {
        assert!(plain != self.refused, "the key service refused the value");
        plain.to_vec()
    }

    fn decode(&self, stored: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(stored.to_vec())
    }
}

/// The fence of the begun first attempt of a new run of `plain_task`.
pub(in crate::worker) async fn begun_attempt(fx: &TaskSendFixture) -> AttemptFence {
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send");
    let sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("the send")
    .item;
    let SendItemOutcome::Sent { task_run_id, .. } = sent else {
        panic!("expected a sent run, got {sent:?}");
    };
    let generation: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .expect("the attempt begins");
    AttemptFence::new(task_run_id, generation, fx.ids.worker_id, 1).expect("a valid fence")
}

/// The batch write of a worker on the database of `fx`, with `codec`.
pub(in crate::worker) fn core_writer(
    fx: &TaskSendFixture,
    codec: Option<Arc<dyn ValueCodec>>,
) -> CoreEndBatchWriter {
    CoreEndBatchWriter::new(
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 2),
        ),
        StatementLog::Off,
        codec,
        EndBatchOptions::default(),
        perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
    )
}

/// The stored end of a task run: its outcome, its error code, its message
/// and its result.
pub(in crate::worker) type StoredEnd = (i16, Option<String>, Option<String>, Option<Vec<u8>>);

/// The stored end of `task_run_id`; `None` while the run has none.
pub(in crate::worker) async fn stored_end(
    fx: &TaskSendFixture,
    task_run_id: Uuid,
) -> Option<StoredEnd> {
    sql::query_as(
        "SELECT e.outcome, c.code, e.error_message, e.result \
         FROM perennial.perennial_task_run_ends e \
         LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
         WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
    )
    .bind(task_run_id)
    .bind(fx.period_14d_class)
    .fetch_optional(&fx.pool)
    .await
    .expect("the end row")
}

/// The text of an exception can hold U+0000, which no PostgreSQL text holds.
/// Its end and the other ends of its batch are written, and the stored
/// message holds U+FFFD in its place.
#[tokio::test]
async fn a_message_with_a_nul_character_is_stored_and_its_batch_is_written() {
    let fx = TaskSendFixture::new().await;
    let completed = begun_attempt(&fx).await;
    let failed = begun_attempt(&fx).await;
    let writer = core_writer(&fx, None);
    let batch = EndBatch::new(vec![
        EndTaskRunItem::worker_completed(completed, fx.period_14d_class, Some(b"7".to_vec())),
        EndTaskRunItem::worker_failed(
            failed,
            fx.period_14d_class,
            SeatEndCode::BodyEnded,
            None,
            "UNHANDLED_EXCEPTION",
            Some("RuntimeError: out\0put".to_owned()),
            None,
            None,
        ),
    ])
    .expect("two items");

    let deadline = writer.end_write_deadline(ANSWER_BOUND);
    let written = writer.write_batch(&batch, deadline).await;

    assert!(written.is_ok(), "the batch is refused: {written:?}");
    let first = stored_end(&fx, completed.task_run_id).await;
    assert_eq!(
        first.map(|(outcome, ..)| outcome),
        Some(RunEndKind::Completed.to_db_code())
    );
    let second = stored_end(&fx, failed.task_run_id).await;
    assert_eq!(
        second.and_then(|(_, _, message, _)| message).as_deref(),
        Some("RuntimeError: out\u{FFFD}put")
    );
}

/// A codec that raises for one value fails only the end of that value: the
/// other end of the batch is stored with its value, and the refused one
/// comes back with its item, to be sent again alone.
#[tokio::test]
async fn a_value_that_the_codec_refuses_leaves_the_other_ends_of_its_batch() {
    let fx = TaskSendFixture::new().await;
    let kept = begun_attempt(&fx).await;
    let refused = begun_attempt(&fx).await;
    let codec = Arc::new(RefusingCodec { refused: b"13" });
    let batcher = FinalizeBatcher::new(
        core_writer(&fx, Some(codec)),
        NonZeroUsize::MIN,
        1_024,
        LockRegains::new(),
    );
    let span_end = Instant::now() + ANSWER_BOUND;
    let item_of = |fence: AttemptFence, value: &[u8]| {
        EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(value.to_vec()))
    };

    // Both submits run up to their wait before the flusher task starts, so
    // the two rows are one batch.
    let (kept_answer, refused_answer) = tokio::join!(
        batcher.submit(item_of(kept, b"7"), span_end, RowBatching::Batchable),
        batcher.submit(item_of(refused, b"13"), span_end, RowBatching::Batchable),
    );

    assert!(
        matches!(kept_answer, SubmitOutcome::Written(_)),
        "the refused value fails the other end: {kept_answer:?}"
    );
    let kept_end = stored_end(&fx, kept.task_run_id).await;
    assert_eq!(
        kept_end.and_then(|(.., result)| result),
        Some(vec![CODEC_HEADER_CUSTOM, b'7'])
    );
    match refused_answer {
        SubmitOutcome::Failed {
            error:
                EndBatchWriteError::RowUnstorable {
                    fault: RowFault::ValueRefusedByCodec,
                    ..
                },
            next_batching: RowBatching::Alone,
            item,
        } => assert_eq!(item, item_of(refused, b"13")),
        other @ (SubmitOutcome::Failed { .. }
        | SubmitOutcome::Written(_)
        | SubmitOutcome::LockHeld { .. }
        | SubmitOutcome::QueueFull { .. }
        | SubmitOutcome::SpanEndedInQueue { .. }
        | SubmitOutcome::Closed) => panic!("expected the refused value, got {other:?}"),
    }
    assert_eq!(stored_end(&fx, refused.task_run_id).await, None);
}
