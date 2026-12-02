//! The finalize batcher on a scripted batch write.
//!
//! Each test drives [`FinalizeBatcher`] with a write that records each
//! batch, counts the connections its writes hold (each write checks out one
//! for its statement), and answers from a script. Each test keeps the name
//! of its Python test; the tests of Python's held flusher connections are
//! tests of the per-batch checkout here.
//!
//! The runtime of `#[tokio::test]` has one thread: a flusher runs only when
//! the test yields, so rows submitted with no yield between them are queued
//! before any flusher takes one.

use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};

use chrono::TimeZone;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::*;
use crate::core::lifecycle::{ObservedTaskState, TerminalizationKind};
use crate::core::types::TaskStatus;
use crate::db::{
    CancelRequestOutcome, CheckoutFailure, NotSentCause, PoolRole, Reserve, UnknownOutcomeCause,
    WORKER_RESERVED_CONNECTIONS,
};
use crate::worker::held_ends::test_held_ends;
use crate::worker::stop_bounds::OutcomeWriteDrain;

const WORKER: &str = "worker-1";

/// A wait in a test fails, not hangs, when it never ends.
const OUTER_BOUND: Duration = Duration::from_secs(5);

/// A queue bound that no test reaches.
const QUEUE_BOUND: NonZeroUsize = match NonZeroUsize::new(1000) {
    Some(bound) => bound,
    None => panic!("the test queue bound is not zero"),
};

fn claimed_at() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 11, 9, 0, 0)
        .single()
        .expect("the test claim generation is a valid instant")
}

/// The task id of a test row named `name`.
fn task(name: &str) -> Uuid {
    Uuid::new_v5(&Uuid::NAMESPACE_OID, name.as_bytes())
}

fn tasks(names: &[&str]) -> Vec<Uuid> {
    names.iter().map(|name| task(name)).collect()
}

fn numbered(prefix: &str, count: usize) -> Vec<String> {
    (0..count).map(|index| format!("{prefix}{index}")).collect()
}

/// The span of a row in these tests: longer than any test runs.
const FAR_SPAN: Duration = Duration::from_secs(3_600);

/// The statement bound `I` of the batchers in these tests: a row with less
/// of its span left is written alone.
const STATEMENT_BOUND: Duration = Duration::from_secs(30);

/// The text length of a worker id that is a hyphenated UUID.
const TEST_WORKER_ID_BYTES: ByteSize = ByteSize::from_bytes(36);

/// A span end that no test reaches.
fn far_span_end() -> SpanEnd {
    tokio::time::Instant::now() + FAR_SPAN
}

fn row(name: &str) -> PlainSuccess {
    PlainSuccess {
        task_id: task(name),
        claimed_at: claimed_at(),
        result_json: r#"{"__type":"ok","value":null}"#.into(),
        placement: crate::core::lifecycle::AttemptPlacement::NotObserved,
    }
}

fn observed(worker_id: &str) -> ObservedTaskState {
    ObservedTaskState {
        status: Some(TaskStatus::Running),
        worker_id: Some(worker_id.to_owned()),
        claimed_at: Some(claimed_at()),
    }
}

fn applied(task_id: Uuid, position: usize) -> TerminalizationOutcome {
    TerminalizationOutcome::Applied {
        task_id,
        ordinality: Some(i64::try_from(position).expect("a test position fits i64")),
        terminal_at: claimed_at(),
        kind: TerminalizationKind::CompleteFused,
        observed: observed(WORKER),
    }
}

fn all_applied(batch: &SuccessBatch) -> Result<BatchOutcomes, BatchWriteError> {
    let outcomes = batch
        .rows()
        .iter()
        .enumerate()
        .map(|(index, row)| applied(row.task_id, index + 1))
        .collect();
    BatchOutcomes::for_batch(batch, outcomes)
}

fn refused() -> BatchWriteError {
    BatchWriteError::Refused {
        transience: Transience::Permanent,
        detail: "statement `complete_plain_successes` was refused: no partition for the row"
            .to_owned(),
        server_error: crate::failure_cause::ServerErrorFacts::new(
            tokio_postgres::error::SqlState::CHECK_VIOLATION,
            "no partition of relation found for row".to_owned(),
        ),
    }
}

fn not_sent() -> BatchWriteError {
    BatchWriteError::NotSent {
        transience: Transience::Transient,
        detail: "the worker profile pool had no free connection within 30s".to_owned(),
        cause: crate::failure_cause::FailureCause::Connection,
    }
}

fn commit_unknown() -> BatchWriteError {
    BatchWriteError::CommitUnknown {
        detail: "the connection was lost after the statement was sent".to_owned(),
        cause: crate::failure_cause::FailureCause::Connection,
    }
}

/// A flusher bound of `flushers`: the bound of a worker pool of
/// `flushers + 3` connections (the claim pass and the reserve of 2).
fn bound(flushers: u32) -> FlusherBound {
    let sizing = PoolSizing::new(flushers + 3, Reserve::KeepFree(WORKER_RESERVED_CONNECTIONS))
        .expect("a test pool keeps a batch connection");
    FlusherBound::of_worker_pool(&sizing).expect("a test pool leaves a flusher")
}

/// A flusher bound with no room for a surge flusher.
fn steady_only() -> FlusherBound {
    bound(FINALIZE_BATCH_FLUSHERS)
}

/// Opens once; every write waits at it until then.
struct Gate {
    open: watch::Sender<bool>,
}

impl Gate {
    fn shut() -> Arc<Gate> {
        Arc::new(Gate {
            open: watch::Sender::new(false),
        })
    }

    fn opened() -> Arc<Gate> {
        Arc::new(Gate {
            open: watch::Sender::new(true),
        })
    }

    fn open(&self) {
        let _was_open = self.open.send_replace(true);
    }

    async fn pass(&self) {
        let mut receiver = self.open.subscribe();
        // The `;` drops the borrow that `wait_for` returns before `receiver`.
        match receiver.wait_for(|open| *open).await {
            Ok(_open) => {}
            Err(_closed) => panic!("the gate lives as long as the write"),
        };
    }
}

/// What the scripted write saw.
#[derive(Default)]
struct Record {
    batches: Mutex<Vec<Vec<Uuid>>>,
    /// Connections the writes hold now: one per write in progress.
    connections_out: AtomicUsize,
    most_connections_out: AtomicUsize,
}

impl Record {
    fn begin(&self, batch: &SuccessBatch) {
        self.batches
            .lock()
            .expect("record lock")
            .push(batch.rows().iter().map(|row| row.task_id).collect());
        let out = self.connections_out.fetch_add(1, Ordering::SeqCst) + 1;
        let _previous = self.most_connections_out.fetch_max(out, Ordering::SeqCst);
    }

    fn end(&self) {
        let _previous = self.connections_out.fetch_sub(1, Ordering::SeqCst);
    }

    fn batches(&self) -> Vec<Vec<Uuid>> {
        self.batches.lock().expect("record lock").clone()
    }

    fn sizes(&self) -> Vec<usize> {
        self.batches().iter().map(Vec::len).collect()
    }

    fn out(&self) -> usize {
        self.connections_out.load(Ordering::SeqCst)
    }

    fn most_out(&self) -> usize {
        self.most_connections_out.load(Ordering::SeqCst)
    }
}

type Script = Box<dyn Fn(&SuccessBatch) -> Result<BatchOutcomes, BatchWriteError> + Send + Sync>;

/// A script that can also answer a cancel at the end-write deadline.
type FailureScript =
    Box<dyn Fn(&SuccessBatch) -> Result<BatchOutcomes, BatchFailure> + Send + Sync>;

/// A batch write that records each batch, waits at its gate, and answers
/// with its script. It holds one connection from its start to its answer.
struct ScriptedWrite {
    record: Arc<Record>,
    gate: Arc<Gate>,
    script: FailureScript,
}

impl SuccessBatchWrite for ScriptedWrite {
    fn worker_id_bytes(&self) -> ByteSize {
        TEST_WORKER_ID_BYTES
    }

    async fn write(
        &self,
        batch: &SuccessBatch,
        _span_end: SpanEnd,
    ) -> Result<BatchOutcomes, BatchFailure> {
        self.record.begin(batch);
        self.gate.pass().await;
        self.record.end();
        (self.script)(batch)
    }
}

/// A batcher on a scripted write, with the record and the gate of the write.
struct Harness {
    batcher: FinalizeBatcher<ScriptedWrite>,
    record: Arc<Record>,
    gate: Arc<Gate>,
}

fn harness_with(
    gate: Arc<Gate>,
    script: Script,
    max_queued_rows: NonZeroUsize,
    flushers: FlusherBound,
) -> Harness {
    harness_answering(
        gate,
        Box::new(move |batch| script(batch).map_err(BatchFailure::Failed)),
        max_queued_rows,
        flushers,
    )
}

/// [`harness_with`], with a script that can answer a cancel at the
/// end-write deadline.
fn harness_answering(
    gate: Arc<Gate>,
    script: FailureScript,
    max_queued_rows: NonZeroUsize,
    flushers: FlusherBound,
) -> Harness {
    let record = Arc::new(Record::default());
    let write = ScriptedWrite {
        record: Arc::clone(&record),
        gate: Arc::clone(&gate),
        script,
    };
    Harness {
        batcher: FinalizeBatcher::new(write, STATEMENT_BOUND, max_queued_rows, flushers),
        record,
        gate,
    }
}

/// Every write answers at once with every row applied.
fn open_harness(flushers: FlusherBound) -> Harness {
    harness_with(Gate::opened(), Box::new(all_applied), QUEUE_BOUND, flushers)
}

/// Every write waits for the gate, then applies every row.
fn gated_harness(flushers: FlusherBound) -> Harness {
    harness_with(Gate::shut(), Box::new(all_applied), QUEUE_BOUND, flushers)
}

/// Run every task that is ready until none is: a few turns of the runtime.
async fn settle() {
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
}

/// Submit `name` and wait for its answer in a task of its own.
fn call(batcher: &FinalizeBatcher<ScriptedWrite>, name: &str) -> JoinHandle<RowAnswer> {
    tokio::spawn(
        batcher
            .submit(row(name), far_span_end(), RowBatching::Batchable)
            .answer(),
    )
}

fn calls(batcher: &FinalizeBatcher<ScriptedWrite>, names: &[String]) -> Vec<JoinHandle<RowAnswer>> {
    names.iter().map(|name| call(batcher, name)).collect()
}

/// Submit one row and let the flushers take it before the next submit.
async fn submit_alone(
    batcher: &FinalizeBatcher<ScriptedWrite>,
    name: &str,
) -> JoinHandle<RowAnswer> {
    let handle = call(batcher, name);
    settle().await;
    handle
}

/// Submit rows with no yield between them, then let the flushers take them.
async fn submit_together(
    batcher: &FinalizeBatcher<ScriptedWrite>,
    names: &[String],
) -> Vec<JoinHandle<RowAnswer>> {
    let handles = calls(batcher, names);
    settle().await;
    handles
}

async fn answer_of(handle: JoinHandle<RowAnswer>) -> RowAnswer {
    tokio::time::timeout(OUTER_BOUND, handle)
        .await
        .expect("the answer came within the outer bound")
        .expect("the answer task ended without a panic")
}

async fn answers_of(handles: Vec<JoinHandle<RowAnswer>>) -> Vec<RowAnswer> {
    let mut answers = Vec::with_capacity(handles.len());
    for handle in handles {
        answers.push(answer_of(handle).await);
    }
    answers
}

fn ok_task_id(answer: &RowAnswer) -> Uuid {
    match answer {
        Ok(outcome) => outcome.task_id(),
        Err(not_written) => panic!("expected an outcome, got {not_written:?}"),
    }
}

fn panic_text(payload: &(dyn Any + Send)) -> String {
    match (
        payload.downcast_ref::<String>(),
        payload.downcast_ref::<&str>(),
    ) {
        (Some(text), _) => text.clone(),
        (None, Some(text)) => (*text).to_owned(),
        (None, None) => "a panic with no text".to_owned(),
    }
}

// ---------------------------------------------------------------------------
// Flush rule
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_lone_row_is_written_at_once() {
    let harness = open_harness(steady_only());

    let answer = tokio::time::timeout(
        OUTER_BOUND,
        harness
            .batcher
            .complete(row("a"), far_span_end(), RowBatching::Batchable),
    )
    .await
    .expect("the answer came within the outer bound");

    assert_eq!(ok_task_id(&answer), task("a"));
    assert_eq!(harness.record.batches(), vec![tasks(&["a"])]);
}

#[tokio::test]
async fn rows_that_arrive_while_the_flushers_write_form_the_next_batch() {
    let harness = gated_harness(steady_only());
    let first = vec![
        submit_alone(&harness.batcher, "a").await,
        submit_alone(&harness.batcher, "b").await,
    ];
    let later = calls(
        &harness.batcher,
        &["c".to_owned(), "d".to_owned(), "e".to_owned()],
    );
    settle().await;

    assert_eq!(harness.record.batches(), vec![tasks(&["a"]), tasks(&["b"])]);
    harness.gate.open();
    let mut answers = answers_of(first).await;
    answers.extend(answers_of(later).await);

    assert_eq!(
        harness.record.batches(),
        vec![tasks(&["a"]), tasks(&["b"]), tasks(&["c", "d", "e"])]
    );
    assert_eq!(
        answers.iter().map(ok_task_id).collect::<Vec<_>>(),
        tasks(&["a", "b", "c", "d", "e"])
    );
}

#[tokio::test]
async fn a_batch_holds_at_most_the_max_rows() {
    let harness = open_harness(steady_only());
    let names = numbered("t", FUSED_BATCH_MAX_ROWS + 10);

    let _answers = answers_of(calls(&harness.batcher, &names)).await;

    assert_eq!(harness.record.sizes(), vec![FUSED_BATCH_MAX_ROWS, 10]);
    let written: Vec<Uuid> = harness.record.batches().into_iter().flatten().collect();
    let expected: Vec<Uuid> = names.iter().map(|name| task(name)).collect();
    assert_eq!(written, expected);
}

#[tokio::test]
async fn no_more_than_the_flusher_bound_write_at_once() {
    let harness = gated_harness(steady_only());
    let mut handles = calls(&harness.batcher, &numbered("t", 5));
    for index in 5..40 {
        settle().await;
        handles.push(call(&harness.batcher, &format!("t{index}")));
    }
    settle().await;

    assert_eq!(harness.record.out(), STEADY_FLUSHERS);
    harness.gate.open();
    let _answers = answers_of(handles).await;
    assert_eq!(harness.record.most_out(), STEADY_FLUSHERS);
}

#[tokio::test]
async fn a_repeated_task_id_waits_for_the_next_batch() {
    let harness = open_harness(steady_only());
    let names = ["a", "b", "a", "c"].map(str::to_owned);

    let answers = answers_of(calls(&harness.batcher, &names)).await;

    assert_eq!(
        harness.record.batches(),
        vec![tasks(&["a", "b", "c"]), tasks(&["a"])]
    );
    assert_eq!(
        answers.iter().map(ok_task_id).collect::<Vec<_>>(),
        tasks(&["a", "b", "a", "c"])
    );
}

// ---------------------------------------------------------------------------
// Answers
// ---------------------------------------------------------------------------

#[tokio::test]
async fn each_row_gets_the_outcome_of_its_own_task() {
    let lost = task("lost");
    let script: Script = Box::new(move |batch| {
        let outcomes = batch
            .rows()
            .iter()
            .enumerate()
            .map(|(index, row)| match row.task_id == lost {
                true => TerminalizationOutcome::LostClaim {
                    task_id: lost,
                    ordinality: Some(i64::try_from(index + 1).expect("a test position fits i64")),
                    observed: observed("other"),
                },
                false => applied(row.task_id, index + 1),
            })
            .collect();
        BatchOutcomes::for_batch(batch, outcomes)
    });
    let harness = harness_with(Gate::opened(), script, QUEUE_BOUND, steady_only());

    let answers = answers_of(calls(
        &harness.batcher,
        &["mine".to_owned(), "lost".to_owned()],
    ))
    .await;

    match &answers[..] {
        [Ok(TerminalizationOutcome::Applied { task_id: mine, .. }), Ok(TerminalizationOutcome::LostClaim {
            task_id: lost_task, ..
        })] => {
            assert_eq!(*mine, task("mine"));
            assert_eq!(*lost_task, task("lost"));
        }
        other => panic!("expected Applied for mine and LostClaim for lost, got {other:?}"),
    }
}

#[tokio::test]
async fn the_answer_resolves_only_after_the_write_returned() {
    let harness = gated_harness(steady_only());

    let handle = call(&harness.batcher, "a");
    settle().await;

    assert_eq!(harness.record.batches(), vec![tasks(&["a"])]);
    assert!(!handle.is_finished());
    harness.gate.open();
    assert_eq!(ok_task_id(&answer_of(handle).await), task("a"));
}

#[tokio::test]
async fn a_refused_batch_writes_each_row_alone_once() {
    let single_good = [tasks(&["a"]), tasks(&["b"])];
    let script: Script = Box::new(move |batch| {
        let ids: Vec<Uuid> = batch.rows().iter().map(|row| row.task_id).collect();
        match single_good.contains(&ids) {
            true => all_applied(batch),
            false => Err(refused()),
        }
    });
    let harness = harness_with(Gate::opened(), script, QUEUE_BOUND, steady_only());

    let answers = answers_of(calls(
        &harness.batcher,
        &["a".to_owned(), "bad".to_owned(), "b".to_owned()],
    ))
    .await;

    // The first flusher takes the three rows; the second finds none.
    assert_eq!(
        harness.record.batches(),
        vec![
            tasks(&["a", "bad", "b"]),
            tasks(&["a"]),
            tasks(&["bad"]),
            tasks(&["b"]),
        ]
    );
    assert_eq!(ok_task_id(&answers[0]), task("a"));
    assert_eq!(ok_task_id(&answers[2]), task("b"));
    match &answers[1] {
        Err(RowNotWritten::WriteFailed {
            error: error @ BatchWriteError::Refused { .. },
            next_send: RowBatching::Batchable,
        }) => {
            assert_eq!(error.transience(), Transience::Permanent);
        }
        other => panic!("expected the refusal of the row alone, got {other:?}"),
    }
}

#[tokio::test]
async fn a_refused_row_of_one_is_not_written_again() {
    let harness = harness_with(
        Gate::opened(),
        Box::new(|_batch| Err(refused())),
        QUEUE_BOUND,
        steady_only(),
    );

    let answer = harness
        .batcher
        .complete(row("a"), far_span_end(), RowBatching::Batchable)
        .await;

    assert_eq!(harness.record.batches(), vec![tasks(&["a"])]);
    assert_eq!(
        answer,
        Err(RowNotWritten::WriteFailed {
            error: refused(),
            next_send: RowBatching::Batchable,
        })
    );
}

#[tokio::test]
async fn a_failure_of_the_connection_answers_every_row_without_a_split() {
    for error in [not_sent(), commit_unknown()] {
        let answered = error.clone();
        let harness = harness_with(
            Gate::opened(),
            Box::new(move |_batch| Err(answered.clone())),
            QUEUE_BOUND,
            steady_only(),
        );

        let answers = answers_of(calls(
            &harness.batcher,
            &["a".to_owned(), "b".to_owned(), "c".to_owned()],
        ))
        .await;

        assert_eq!(
            harness.record.batches(),
            vec![tasks(&["a", "b", "c"])],
            "{error}"
        );
        let expected = Err(RowNotWritten::WriteFailed {
            error: error.clone(),
            next_send: RowBatching::Batchable,
        });
        assert_eq!(
            answers,
            vec![expected.clone(), expected.clone(), expected],
            "{error}"
        );
    }
}

/// The server refusals (a deadlock is transient, an argument refusal is
/// not) need a real server error: the test database tests of the batch
/// statement read them.
#[test]
fn the_retryable_flag_follows_the_cause() {
    let checkout_timed_out = StatementFailure::NotSent {
        statement: "complete_plain_successes",
        cause: NotSentCause::Checkout(CheckoutFailure::TimedOut {
            role: PoolRole::WorkerProfile,
            waited: Duration::from_secs(30),
        }),
    };
    let pool_closed = StatementFailure::NotSent {
        statement: "complete_plain_successes",
        cause: NotSentCause::Checkout(CheckoutFailure::PoolClosed {
            role: PoolRole::WorkerProfile,
        }),
    };
    let no_reply = StatementFailure::OutcomeUnknown {
        statement: "complete_plain_successes",
        cause: UnknownOutcomeCause::NoReplyWithinBound {
            bound: Duration::from_secs(30),
            grace: Duration::from_secs(5),
            cancel: CancelRequestOutcome::Sent,
        },
    };

    let checkout = BatchWriteError::from(&checkout_timed_out);
    assert!(matches!(checkout, BatchWriteError::NotSent { .. }));
    assert_eq!(checkout.transience(), Transience::Transient);
    let closed = BatchWriteError::from(&pool_closed);
    assert!(matches!(closed, BatchWriteError::NotSent { .. }));
    assert_eq!(closed.transience(), Transience::Permanent);
    let unknown = BatchWriteError::from(&no_reply);
    assert!(matches!(unknown, BatchWriteError::CommitUnknown { .. }));
    assert_eq!(unknown.transience(), Transience::Transient);
    let broken = BatchWriteError::ContractBroken {
        detail: "a row without ordinality".to_owned(),
    };
    assert_eq!(broken.transience(), Transience::Permanent);
}

/// Python raises a defect of the write to every row of the batch. In the
/// core a broken row contract is the error of the write: every row of the
/// batch gets it, and the flusher goes on with the next batch.
#[tokio::test]
async fn a_defect_of_the_write_is_raised_to_every_row() {
    let writes = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&writes);
    let script: Script = Box::new(move |batch| match counted.fetch_add(1, Ordering::SeqCst) {
        0 => Err(BatchWriteError::ContractBroken {
            detail: "a row without ordinality".to_owned(),
        }),
        _ => all_applied(batch),
    });
    let harness = harness_with(Gate::opened(), script, QUEUE_BOUND, steady_only());

    let answers = answers_of(calls(&harness.batcher, &["a".to_owned(), "b".to_owned()])).await;
    let later = harness
        .batcher
        .complete(row("c"), far_span_end(), RowBatching::Batchable)
        .await;

    for answer in &answers {
        assert!(
            matches!(
                answer,
                Err(RowNotWritten::WriteFailed {
                    error: BatchWriteError::ContractBroken { .. },
                    next_send: RowBatching::Batchable,
                })
            ),
            "{answer:?}"
        );
    }
    assert_eq!(ok_task_id(&later), task("c"));
    assert_eq!(harness.record.sizes(), vec![2, 1]);
}

#[tokio::test]
async fn a_cancelled_caller_leaves_its_row_written() {
    let harness = gated_harness(steady_only());
    let held = submit_alone(&harness.batcher, "a").await;
    let queued = submit_alone(&harness.batcher, "b").await;
    let queued_later = submit_alone(&harness.batcher, "c").await;

    held.abort();
    queued_later.abort();
    harness.gate.open();
    assert_eq!(ok_task_id(&answer_of(queued).await), task("b"));
    settle().await;

    assert_eq!(
        harness.record.batches(),
        vec![tasks(&["a"]), tasks(&["b"]), tasks(&["c"])]
    );
    assert!(held
        .await
        .expect_err("the caller was cancelled")
        .is_cancelled());
    assert!(queued_later
        .await
        .expect_err("the caller was cancelled")
        .is_cancelled());
}

/// A submit on a full queue is not queued: its answer is `QueueFull` with
/// the bound, at once, and its row is never sent. The rows queued before it
/// are written.
#[tokio::test]
async fn a_submit_on_a_full_queue_is_answered_queue_full_and_not_sent() {
    let bound_of_two = NonZeroUsize::new(2).expect("2 is not zero");
    let harness = harness_with(
        Gate::opened(),
        Box::new(all_applied),
        bound_of_two,
        steady_only(),
    );
    let first = call(&harness.batcher, "a");
    let second = call(&harness.batcher, "b");

    // The three submit with no yield, before a flusher takes a row.
    let third = harness
        .batcher
        .submit(row("c"), far_span_end(), RowBatching::Batchable);

    assert_eq!(
        third.answer().await,
        Err(RowNotWritten::QueueFull {
            bound: bound_of_two
        })
    );
    let answers = answers_of(vec![first, second]).await;
    assert_eq!(
        answers.iter().map(ok_task_id).collect::<Vec<_>>(),
        tasks(&["a", "b"])
    );
    let written: Vec<Uuid> = harness.record.batches().into_iter().flatten().collect();
    assert_eq!(written, tasks(&["a", "b"]));
}

// ---------------------------------------------------------------------------
// Close
// ---------------------------------------------------------------------------

#[tokio::test]
async fn close_writes_the_queued_rows_first() {
    let harness = gated_harness(steady_only());
    let handles = calls(&harness.batcher, &["a", "b", "c"].map(str::to_owned));
    settle().await;

    let closer = harness.batcher.clone();
    let closing = tokio::spawn(async move { closer.close(OUTER_BOUND).await });
    settle().await;
    assert!(!closing.is_finished());
    harness.gate.open();

    let report = tokio::time::timeout(OUTER_BOUND, closing)
        .await
        .expect("the close ended within the outer bound")
        .expect("the close task ended without a panic");
    assert_eq!(report, CloseReport::FlushersDrained);
    let answers = answers_of(handles).await;
    assert_eq!(
        answers.iter().map(ok_task_id).collect::<Vec<_>>(),
        tasks(&["a", "b", "c"])
    );
    assert_eq!(harness.record.batches(), vec![tasks(&["a", "b", "c"])]);
}

#[tokio::test]
async fn close_cancels_the_flushers_at_its_timeout() {
    let harness = gated_harness(steady_only());
    let mut handles = Vec::new();
    for name in ["a", "b", "c", "d"] {
        handles.push(submit_alone(&harness.batcher, name).await);
    }

    let report = tokio::time::timeout(
        OUTER_BOUND,
        harness.batcher.close(Duration::from_millis(50)),
    )
    .await
    .expect("the close ended within the outer bound");

    assert_eq!(
        report,
        CloseReport::FlushersCancelled {
            rows_in_flight: 2,
            rows_unsent: 2,
        }
    );
    assert_eq!(
        answers_of(handles).await,
        vec![
            Err(RowNotWritten::StatementCancelledAtStop),
            Err(RowNotWritten::StatementCancelledAtStop),
            Err(RowNotWritten::NotSentAtStop),
            Err(RowNotWritten::NotSentAtStop),
        ]
    );
}

#[tokio::test]
async fn a_closed_batcher_refuses_rows() {
    let harness = open_harness(steady_only());

    assert_eq!(
        harness.batcher.close(OUTER_BOUND).await,
        CloseReport::FlushersDrained
    );
    assert_eq!(harness.batcher.state(), BatcherState::Closed);
    let refused = std::panic::catch_unwind(AssertUnwindSafe(|| {
        harness
            .batcher
            .submit(row("a"), far_span_end(), RowBatching::Batchable)
    }));
    let payload = match refused {
        Ok(_pending) => panic!("a closed batcher took a row"),
        Err(payload) => payload,
    };
    assert!(panic_text(payload.as_ref()).contains("after the finalize batcher closed"));
    assert_eq!(
        harness.batcher.close(OUTER_BOUND).await,
        CloseReport::FlushersDrained
    );
}

// ---------------------------------------------------------------------------
// The batch type
// ---------------------------------------------------------------------------

#[test]
fn a_batch_refuses_a_size_out_of_its_bound() {
    for size in [0, FUSED_BATCH_MAX_ROWS + 1] {
        let rows = numbered("t", size).iter().map(|name| row(name)).collect();
        assert_eq!(
            SuccessBatch::new(rows),
            Err(SuccessBatchError::SizeOutOfBound { size })
        );
    }
}

#[test]
fn a_batch_refuses_a_task_id_twice() {
    assert_eq!(
        SuccessBatch::new(vec![row("a"), row("a")]),
        Err(SuccessBatchError::TaskIdTwice { task_id: task("a") })
    );
}

#[test]
fn a_batch_takes_one_to_the_max_rows() {
    for size in [1, FUSED_BATCH_MAX_ROWS] {
        let rows = numbered("t", size).iter().map(|name| row(name)).collect();
        let batch = SuccessBatch::new(rows).expect("a batch inside its bound");
        assert_eq!(batch.rows().len(), size);
    }
}

#[test]
fn outcomes_of_another_count_or_another_task_break_the_contract() {
    let batch = SuccessBatch::new(vec![row("a"), row("b")]).expect("a batch of two");

    let short = BatchOutcomes::for_batch(&batch, vec![applied(task("a"), 1)]);
    let swapped =
        BatchOutcomes::for_batch(&batch, vec![applied(task("b"), 1), applied(task("a"), 2)]);

    assert!(matches!(short, Err(BatchWriteError::ContractBroken { .. })));
    assert!(matches!(
        swapped,
        Err(BatchWriteError::ContractBroken { .. })
    ));
    assert!(all_applied(&batch).is_ok());
}

// ---------------------------------------------------------------------------
// Surge flushers
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_surge_flusher_starts_only_when_a_full_batch_waits() {
    let harness = gated_harness(bound(4));
    let mut handles = vec![
        submit_alone(&harness.batcher, "a").await,
        submit_alone(&harness.batcher, "b").await,
    ];
    handles
        .extend(submit_together(&harness.batcher, &numbered("w", FUSED_BATCH_MAX_ROWS - 1)).await);

    assert_eq!(harness.record.out(), STEADY_FLUSHERS);

    handles.extend(submit_together(&harness.batcher, &["last".to_owned()]).await);

    assert_eq!(harness.record.out(), STEADY_FLUSHERS + 1);
    assert_eq!(harness.record.sizes(), vec![1, 1, FUSED_BATCH_MAX_ROWS]);
    harness.gate.open();
    let _answers = answers_of(handles).await;
}

/// With the steady flushers busy, 70 rows wait: the surge flusher writes 64
/// of them and ends; a steady flusher writes the other 6.
#[tokio::test]
async fn a_surge_flusher_writes_full_batches_only() {
    let harness = gated_harness(bound(3));
    let mut handles = vec![
        submit_alone(&harness.batcher, "a").await,
        submit_alone(&harness.batcher, "b").await,
    ];
    handles.extend(submit_together(&harness.batcher, &numbered("w", 70)).await);

    assert_eq!(harness.record.sizes(), vec![1, 1, FUSED_BATCH_MAX_ROWS]);
    harness.gate.open();
    let _answers = answers_of(handles).await;

    let mut sizes = harness.record.sizes();
    sizes.sort_unstable();
    assert_eq!(
        sizes,
        vec![1, 1, 70 - FUSED_BATCH_MAX_ROWS, FUSED_BATCH_MAX_ROWS]
    );
    assert_eq!(harness.record.most_out(), 3);
}

#[tokio::test]
async fn the_flusher_bound_holds_for_both_roles() {
    let harness = gated_harness(bound(3));
    let mut handles = vec![
        submit_alone(&harness.batcher, "a").await,
        submit_alone(&harness.batcher, "b").await,
    ];
    handles
        .extend(submit_together(&harness.batcher, &numbered("w", 4 * FUSED_BATCH_MAX_ROWS)).await);

    assert_eq!(harness.record.out(), 3);
    harness.gate.open();
    let _answers = answers_of(handles).await;
    assert_eq!(harness.record.most_out(), 3);
}

#[tokio::test]
async fn a_pool_of_one_connection_has_one_flusher() {
    let harness = gated_harness(bound(1));
    let mut handles = vec![
        submit_alone(&harness.batcher, "a").await,
        submit_alone(&harness.batcher, "b").await,
    ];
    handles
        .extend(submit_together(&harness.batcher, &numbered("w", 2 * FUSED_BATCH_MAX_ROWS)).await);

    assert_eq!(harness.record.out(), 1);
    harness.gate.open();
    let _answers = answers_of(handles).await;
    assert_eq!(harness.record.most_out(), 1);
}

/// Python refuses a bound below 1. The core bound is a `NonZeroUsize` from
/// the worker pool: a pool whose batch connections the claim pass takes in
/// full gives no bound.
#[test]
fn the_flusher_bound_must_be_positive() {
    let sizing = PoolSizing::new(3, Reserve::KeepFree(WORKER_RESERVED_CONNECTIONS))
        .expect("a pool of 3 keeps 1 batch connection");

    assert_eq!(
        FlusherBound::of_worker_pool(&sizing),
        Err(NoFlusherConnection { batch_limit: 1 })
    );
}

/// Python `test_the_worker_leaves_the_claim_loop_and_the_reserve_free`: the
/// flushers leave the claim pass and the reserve of 2 free.
#[test]
fn the_flusher_bound_leaves_the_claim_pass_and_the_reserve_free() {
    for (pool, flushers) in [(5, 2), (20, 17)] {
        let sizing = PoolSizing::new(pool, Reserve::KeepFree(WORKER_RESERVED_CONNECTIONS))
            .expect("a worker pool keeps batch connections");
        let bound = FlusherBound::of_worker_pool(&sizing).expect("the pool leaves flushers");
        assert_eq!(bound.get().get(), flushers, "a pool of {pool}");
    }
}

/// The steady flushers stay busy; the surge flusher finishes its full batch
/// and ends: the 10 rows left wait for a steady flusher.
#[tokio::test]
async fn a_surge_flusher_leaves_a_partial_batch_to_the_steady_flushers() {
    let gates = Arc::new(PerWriteGates::default());
    let record = Arc::new(Record::default());
    let write = PerWriteGatedWrite {
        record: Arc::clone(&record),
        gates: Arc::clone(&gates),
    };
    let batcher = FinalizeBatcher::new(write, STATEMENT_BOUND, QUEUE_BOUND, bound(3));
    let mut handles = Vec::new();
    for name in ["a", "b"] {
        handles.push(tokio::spawn(
            batcher
                .submit(row(name), far_span_end(), RowBatching::Batchable)
                .answer(),
        ));
        settle().await;
    }
    for name in numbered("w", FUSED_BATCH_MAX_ROWS + 10) {
        handles.push(tokio::spawn(
            batcher
                .submit(row(&name), far_span_end(), RowBatching::Batchable)
                .answer(),
        ));
    }
    settle().await;
    assert_eq!(record.sizes(), vec![1, 1, FUSED_BATCH_MAX_ROWS]);

    gates.open(2);
    settle().await;

    assert_eq!(record.sizes(), vec![1, 1, FUSED_BATCH_MAX_ROWS]);
    gates.open(0);
    settle().await;
    assert_eq!(record.sizes(), vec![1, 1, FUSED_BATCH_MAX_ROWS, 10]);
    gates.open(1);
    gates.open(3);
    for handle in handles {
        let _answer = tokio::time::timeout(OUTER_BOUND, handle)
            .await
            .expect("the answer came within the outer bound")
            .expect("the answer task ended without a panic");
    }
}

/// A gate per write, in the order the writes start.
#[derive(Default)]
struct PerWriteGates {
    gates: Mutex<Vec<Arc<Gate>>>,
}

impl PerWriteGates {
    fn next(&self) -> Arc<Gate> {
        let gate = Gate::shut();
        self.gates
            .lock()
            .expect("gates lock")
            .push(Arc::clone(&gate));
        gate
    }

    fn open(&self, write: usize) {
        let gate = Arc::clone(&self.gates.lock().expect("gates lock")[write]);
        gate.open();
    }
}

/// A batch write whose every call waits for its own gate.
struct PerWriteGatedWrite {
    record: Arc<Record>,
    gates: Arc<PerWriteGates>,
}

impl SuccessBatchWrite for PerWriteGatedWrite {
    fn worker_id_bytes(&self) -> ByteSize {
        TEST_WORKER_ID_BYTES
    }

    async fn write(
        &self,
        batch: &SuccessBatch,
        _span_end: SpanEnd,
    ) -> Result<BatchOutcomes, BatchFailure> {
        self.record.begin(batch);
        let gate = self.gates.next();
        gate.pass().await;
        self.record.end();
        all_applied(batch).map_err(BatchFailure::Failed)
    }
}

/// Python counts the asyncio tasks of surge flushers. The core counts the
/// running flushers of each role; a surge flusher is counted when its task
/// is spawned.
#[tokio::test]
async fn no_surge_flusher_is_created_while_less_than_a_full_batch_waits() {
    let harness = gated_harness(bound(4));
    let mut handles = vec![
        submit_alone(&harness.batcher, "a").await,
        submit_alone(&harness.batcher, "b").await,
    ];
    handles.extend(calls(
        &harness.batcher,
        &numbered("w", FUSED_BATCH_MAX_ROWS - 1),
    ));
    tokio::task::yield_now().await;

    assert_eq!(harness.batcher.running_flushers().surge, 0);

    handles.push(call(&harness.batcher, "last"));
    tokio::task::yield_now().await;

    assert_eq!(harness.batcher.running_flushers().surge, 1);
    harness.gate.open();
    let _answers = answers_of(handles).await;
}

// ---------------------------------------------------------------------------
// Connections: each write checks out one connection for its statement; no
// flusher holds one between batches (Python's held flusher connections)
// ---------------------------------------------------------------------------

/// Python `test_each_running_steady_flusher_writes_on_its_own_runner`.
#[tokio::test]
async fn each_running_steady_flusher_writes_on_a_connection_of_its_own() {
    let harness = gated_harness(steady_only());
    let handles = vec![
        submit_alone(&harness.batcher, "a").await,
        submit_alone(&harness.batcher, "b").await,
    ];

    assert_eq!(harness.batcher.running_flushers().steady, STEADY_FLUSHERS);
    assert_eq!(harness.record.out(), STEADY_FLUSHERS);
    harness.gate.open();
    let _answers = answers_of(handles).await;
    assert_eq!(harness.record.out(), 0);
}

/// Python `test_a_surge_flusher_writes_on_the_surge_runner`: a surge flusher
/// checks out its own connection, as a steady flusher does.
#[tokio::test]
async fn a_surge_flusher_writes_on_a_connection_of_its_own() {
    let harness = gated_harness(bound(3));
    let mut handles = vec![
        submit_alone(&harness.batcher, "a").await,
        submit_alone(&harness.batcher, "b").await,
    ];
    handles.extend(submit_together(&harness.batcher, &numbered("w", FUSED_BATCH_MAX_ROWS)).await);

    assert_eq!(harness.record.sizes(), vec![1, 1, FUSED_BATCH_MAX_ROWS]);
    assert_eq!(
        harness.batcher.running_flushers(),
        RunningFlushers {
            steady: STEADY_FLUSHERS,
            surge: 1,
        }
    );
    assert_eq!(harness.record.out(), 3);
    harness.gate.open();
    let _answers = answers_of(handles).await;
}

/// Python `test_a_steady_runner_goes_back_when_its_flusher_ends`: lone rows
/// one after another. Each flusher ends before the next row and holds no
/// connection after it; then two rows at once write on two connections.
#[tokio::test]
async fn a_flusher_holds_no_connection_after_its_batch() {
    let gate = Gate::opened();
    let harness = harness_with(
        Arc::clone(&gate),
        Box::new(all_applied),
        QUEUE_BOUND,
        steady_only(),
    );
    for name in ["a", "b", "c", "d", "e"] {
        let _answer = harness
            .batcher
            .complete(row(name), far_span_end(), RowBatching::Batchable)
            .await;
        settle().await;
        assert_eq!(harness.record.out(), 0);
        assert_eq!(
            harness.batcher.running_flushers(),
            RunningFlushers::default()
        );
    }
    assert_eq!(harness.record.batches().len(), 5);

    let _was_open = gate.open.send_replace(false);
    let handles = vec![
        submit_alone(&harness.batcher, "f").await,
        submit_alone(&harness.batcher, "g").await,
    ];

    assert_eq!(harness.record.out(), STEADY_FLUSHERS);
    gate.open();
    let _answers = answers_of(handles).await;
}

/// Python `test_a_pool_of_one_connection_writes_on_one_steady_runner`.
#[tokio::test]
async fn a_bound_of_one_writes_on_one_connection_at_a_time() {
    let harness = open_harness(bound(1));
    for name in ["a", "b", "c"] {
        let _answer = harness
            .batcher
            .complete(row(name), far_span_end(), RowBatching::Batchable)
            .await;
    }

    assert_eq!(harness.record.batches().len(), 3);
    assert_eq!(harness.record.most_out(), 1);
    assert_eq!(harness.batcher.max_flushers(), 1);
}

/// Python `test_the_worker_holds_a_connection_for_claims_and_one_per_steady_flusher`
/// and `test_fewer_runners_than_steady_flushers_is_refused`: the core holds
/// no flusher connection, so an idle batcher holds none and runs no
/// flusher. The bound and the connections come from one pool size
/// (`the_flusher_bound_must_be_positive`), so they cannot disagree.
#[tokio::test]
async fn an_idle_batcher_holds_no_connection() {
    let harness = open_harness(steady_only());

    assert_eq!(
        harness.batcher.running_flushers(),
        RunningFlushers::default()
    );
    assert_eq!(harness.record.out(), 0);
    let _answer = harness
        .batcher
        .complete(row("a"), far_span_end(), RowBatching::Batchable)
        .await;
    settle().await;

    assert_eq!(
        harness.batcher.running_flushers(),
        RunningFlushers::default()
    );
    assert_eq!(harness.record.out(), 0);
}

// ---------------------------------------------------------------------------
// The stop of the outcome writes
// ---------------------------------------------------------------------------

/// An outcome write that the drain cancels leaves its row in the batcher,
/// and the close, which runs after the drain, still writes that row.
///
/// Time is paused: the drain bound passes at 50 ms with the write gated;
/// the gate opens at 100 ms, inside the close. With the close before the
/// drain, the write would get its answer and the drain would cancel nothing.
#[tokio::test(start_paused = true)]
async fn stop_closes_the_finalize_batcher_after_the_outcome_write_drain() {
    let harness = gated_harness(steady_only());
    let mut writes: JoinSet<RowAnswer> = JoinSet::new();
    let writer = harness.batcher.clone();
    let _abort = writes.spawn(async move {
        writer
            .complete(row("a"), far_span_end(), RowBatching::Batchable)
            .await
    });
    settle().await;
    assert_eq!(harness.record.batches(), vec![tasks(&["a"])]);
    let gate = Arc::clone(&harness.gate);
    let _opener = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        gate.open();
    });

    let stopped = stop::drain_then_close(
        &mut writes,
        OutcomeWriteDrain::of_length(Duration::from_millis(50)),
        &test_held_ends(),
        &harness.batcher,
    )
    .await;

    assert_eq!(
        stopped,
        stop::OutcomeWritesStopped {
            drain: stop::DrainEnd::SettledWritesCancelled {
                writes: NonZeroUsize::new(1).expect("one"),
            },
            close: CloseReport::FlushersDrained,
        }
    );
    assert!(writes.is_empty());
    assert_eq!(harness.record.batches(), vec![tasks(&["a"])]);
    assert_eq!(harness.record.out(), 0);
    assert_eq!(harness.batcher.state(), BatcherState::Closed);
}

/// Python `test_stop_logs_the_rows_that_the_batcher_close_left`. The core
/// tests have no log capture; the line is built by a pure function that the
/// stop logs at warning level.
#[test]
fn stop_logs_the_rows_that_the_batcher_close_left() {
    let line = stop::rows_left_by_close(CloseReport::FlushersCancelled {
        rows_in_flight: 3,
        rows_unsent: 2,
    })
    .expect("a cancelled close leaves rows to log");

    assert!(line.contains("3 rows in a cancelled statement"), "{line}");
    assert!(line.contains("2 rows not sent"), "{line}");
    assert!(line.contains("after 10s"), "{line}");
    assert_eq!(stop::rows_left_by_close(CloseReport::FlushersDrained), None);
}

/// With the close timeout passed, the stop reports the rows the close left,
/// and every write still waiting gets its stop answer.
#[tokio::test(start_paused = true)]
async fn stop_reports_the_rows_of_a_close_that_timed_out() {
    let harness = gated_harness(steady_only());
    let mut writes: JoinSet<RowAnswer> = JoinSet::new();
    for name in ["a", "b", "c"] {
        let writer = harness.batcher.clone();
        let _abort = writes.spawn(async move {
            writer
                .complete(row(name), far_span_end(), RowBatching::Batchable)
                .await
        });
        settle().await;
    }

    let stopped = stop::drain_then_close(
        &mut writes,
        OutcomeWriteDrain::of_length(Duration::from_millis(50)),
        &test_held_ends(),
        &harness.batcher,
    )
    .await;

    assert_eq!(
        stopped,
        stop::OutcomeWritesStopped {
            drain: stop::DrainEnd::SettledWritesCancelled {
                writes: NonZeroUsize::new(3).expect("three"),
            },
            close: CloseReport::FlushersCancelled {
                rows_in_flight: 2,
                rows_unsent: 1,
            },
        }
    );
}

/// The rows and the span end of each statement of a [`DeadlineWrite`].
type Statements = Arc<Mutex<Vec<(Vec<Uuid>, SpanEnd)>>>;

/// A batch write as the worker pool's: a statement whose span end has
/// passed at its start is not sent (its checkout has no time), as
/// `checkout_before` answers at a deadline of 0. Every other statement waits
/// at the gate and applies every row. It notes the rows and the span end of
/// each statement.
struct DeadlineWrite {
    statements: Statements,
    gate: Arc<Gate>,
}

impl SuccessBatchWrite for DeadlineWrite {
    fn worker_id_bytes(&self) -> ByteSize {
        TEST_WORKER_ID_BYTES
    }

    async fn write(
        &self,
        batch: &SuccessBatch,
        span_end: SpanEnd,
    ) -> Result<BatchOutcomes, BatchFailure> {
        self.statements
            .lock()
            .expect("the statements lock is not poisoned")
            .push((
                batch.rows().iter().map(|row| row.task_id).collect(),
                span_end,
            ));
        if span_end <= tokio::time::Instant::now() {
            return Err(BatchFailure::Failed(not_sent()));
        }
        self.gate.pass().await;
        all_applied(batch).map_err(BatchFailure::Failed)
    }
}

/// A batcher of one flusher on a [`DeadlineWrite`] behind `gate`, and the
/// statements of the write.
fn deadline_batcher(gate: &Arc<Gate>) -> (FinalizeBatcher<DeadlineWrite>, Statements) {
    let statements = Arc::new(Mutex::new(Vec::new()));
    let batcher = FinalizeBatcher::new(
        DeadlineWrite {
            statements: Arc::clone(&statements),
            gate: Arc::clone(gate),
        },
        STATEMENT_BOUND,
        QUEUE_BOUND,
        bound(1),
    );
    (batcher, statements)
}

fn statements_of(statements: &Mutex<Vec<(Vec<Uuid>, SpanEnd)>>) -> Vec<(Vec<Uuid>, SpanEnd)> {
    statements
        .lock()
        .expect("the statements lock is not poisoned")
        .clone()
}

/// The reconnect burst: the one flusher is busy with a long statement. A
/// held row with 3 s left in its span and a row that is not held (its one
/// send, with the far span end of `F`) wait behind it, and the held row's
/// span ends in the queue. The held row is answered `SpanEndedInQueue` with
/// no statement; the row that is not held is written by a statement of its
/// own span end, so its one send is not lost.
#[tokio::test(start_paused = true)]
async fn a_row_whose_span_ended_in_the_queue_does_not_cut_the_send_of_another_row() {
    let gate = Gate::shut();
    let (batcher, statements) = deadline_batcher(&gate);
    let now = tokio::time::Instant::now();
    let busy = tokio::spawn(
        batcher
            .submit(row("busy"), now + FAR_SPAN, RowBatching::Batchable)
            .answer(),
    );
    settle().await;
    let held_end = now + Duration::from_secs(3);
    let held = tokio::spawn(
        batcher
            .submit(row("held"), held_end, RowBatching::Batchable)
            .answer(),
    );
    let single_send_end = now + FAR_SPAN;
    let single_send = tokio::spawn(
        batcher
            .submit(row("single-send"), single_send_end, RowBatching::Batchable)
            .answer(),
    );
    settle().await;

    tokio::time::advance(Duration::from_secs(4)).await;
    gate.open();

    assert!(busy.await.expect("the answer task ends").is_ok());
    assert_eq!(
        held.await.expect("the answer task ends"),
        Err(RowNotWritten::SpanEndedInQueue)
    );
    let written = single_send.await.expect("the answer task ends");
    assert!(
        matches!(written, Ok(TerminalizationOutcome::Applied { .. })),
        "{written:?}"
    );
    assert_eq!(
        statements_of(&statements),
        vec![
            (tasks(&["busy"]), now + FAR_SPAN),
            (tasks(&["single-send"]), single_send_end),
        ]
    );
}

/// A row with less than the statement bound of its span left is written
/// alone, with its own span end; the rows with at least that much left form
/// one batch whose statement has the full bound. So the short row cuts the
/// deadline of no other row.
#[tokio::test(start_paused = true)]
async fn a_row_with_less_than_the_statement_bound_left_is_written_alone() {
    let gate = Gate::shut();
    let (batcher, statements) = deadline_batcher(&gate);
    let now = tokio::time::Instant::now();
    let busy = tokio::spawn(
        batcher
            .submit(row("busy"), now + FAR_SPAN, RowBatching::Batchable)
            .answer(),
    );
    settle().await;
    let first_end = now + FAR_SPAN / 2;
    let short_end = now + STATEMENT_BOUND / 3;
    let last_end = now + FAR_SPAN / 4;
    let answers = [
        tokio::spawn(
            batcher
                .submit(row("first"), first_end, RowBatching::Batchable)
                .answer(),
        ),
        tokio::spawn(
            batcher
                .submit(row("short"), short_end, RowBatching::Batchable)
                .answer(),
        ),
        tokio::spawn(
            batcher
                .submit(row("last"), last_end, RowBatching::Batchable)
                .answer(),
        ),
    ];
    settle().await;
    gate.open();

    assert!(busy.await.expect("the answer task ends").is_ok());
    for answer in answers {
        let answered = answer.await.expect("the answer task ends");
        assert!(answered.is_ok(), "{answered:?}");
    }
    assert_eq!(
        statements_of(&statements),
        vec![
            (tasks(&["busy"]), now + FAR_SPAN),
            (tasks(&["first", "last"]), last_end),
            (tasks(&["short"]), short_end),
        ]
    );
}

// ---------------------------------------------------------------------------
// The byte cap of a fused batch and the take rule
// ---------------------------------------------------------------------------

/// One MiB: the envelope size of the byte cap tests.
const MIB: usize = 1_048_576;

/// The byte cap as a count of envelope bytes.
fn cap_bytes() -> usize {
    usize::try_from(FUSED_BATCH_MAX_BYTES.size_bytes()).expect("8 MiB fits usize")
}

/// The envelope lengths of `rows` test rows ([`row_of_bytes`]) whose
/// statement encodes exactly the cap: the rows share what the cap leaves
/// beside the framing of the statement, the first row takes the remainder,
/// and each envelope is its share less the framing of its row.
fn envelopes_at_the_cap(rows: usize) -> Vec<usize> {
    let count = u64::try_from(rows).expect("fits u64");
    let left = FUSED_BATCH_MAX_BYTES.size_bytes()
        - statement::encoded_statement_bytes(ByteSize::from_bytes(0), TEST_WORKER_ID_BYTES)
            .size_bytes();
    let framing = statement::encoded_row_bytes(&row_of_bytes("framing", 0)).size_bytes();
    let each = left / count;
    std::iter::once(each + left % count)
        .chain(std::iter::repeat_n(each, rows - 1))
        .map(|share| usize::try_from(share - framing).expect("an envelope fits usize"))
        .collect()
}

/// A test row named `name` whose result envelope is `bytes` long.
fn row_of_bytes(name: &str, bytes: usize) -> PlainSuccess {
    PlainSuccess {
        result_json: Arc::from("x".repeat(bytes)),
        ..row(name)
    }
}

/// A queued row of `row` with a span end that no test reaches; its key is
/// `key`.
fn queued(key: u64, row: PlainSuccess) -> QueuedRow {
    QueuedRow {
        key: RowKey(key),
        row,
        span_end: far_span_end(),
        batching: RowBatching::Batchable,
    }
}

/// A queue of `rows`, oldest first.
fn queue_of(rows: Vec<PlainSuccess>) -> VecDeque<QueuedRow> {
    rows.into_iter()
        .zip(0_u64..)
        .map(|(row, key)| queued(key, row))
        .collect()
}

fn task_ids_of(rows: &[QueuedRow]) -> Vec<Uuid> {
    rows.iter().map(|queued| queued.row.task_id).collect()
}

fn queued_task_ids(queue: &VecDeque<QueuedRow>) -> Vec<Uuid> {
    queue.iter().map(|queued| queued.row.task_id).collect()
}

/// The take stops at `FUSED_BATCH_MAX_ROWS` rows; the rows after them stay
/// queued in their order.
#[tokio::test(start_paused = true)]
async fn the_take_stops_at_the_max_rows() {
    let names = numbered("t", FUSED_BATCH_MAX_ROWS + 6);
    let mut queue = queue_of(names.iter().map(|name| row(name)).collect());

    let taken = take_rows(
        &mut queue,
        tokio::time::Instant::now(),
        STATEMENT_BOUND,
        TEST_WORKER_ID_BYTES,
    );

    let all: Vec<Uuid> = names.iter().map(|name| task(name)).collect();
    assert_eq!(task_ids_of(&taken), all[..FUSED_BATCH_MAX_ROWS].to_vec());
    assert_eq!(
        queued_task_ids(&queue),
        all[FUSED_BATCH_MAX_ROWS..].to_vec()
    );
}

/// The take stops at the byte cap, as the statement encodes the rows: eight
/// rows whose statement encodes exactly the cap form one batch, and the
/// ninth stays queued, first in line. With one byte more in the first
/// envelope, the eighth row stays queued.
#[tokio::test(start_paused = true)]
async fn the_take_stops_at_the_byte_cap() {
    let rows_at_cap = 8;
    let at_cap = envelopes_at_the_cap(rows_at_cap);
    let names = numbered("m", rows_at_cap + 1);
    let all: Vec<Uuid> = names.iter().map(|name| task(name)).collect();
    let rows_of = |lengths: &[usize]| -> Vec<PlainSuccess> {
        names
            .iter()
            .zip(lengths)
            .map(|(name, length)| row_of_bytes(name, *length))
            .collect()
    };

    let lengths: Vec<usize> = at_cap.iter().copied().chain([MIB]).collect();
    let mut queue = queue_of(rows_of(&lengths));
    let taken = take_rows(
        &mut queue,
        tokio::time::Instant::now(),
        STATEMENT_BOUND,
        TEST_WORKER_ID_BYTES,
    );
    assert_eq!(task_ids_of(&taken), all[..rows_at_cap].to_vec());
    assert_eq!(queued_task_ids(&queue), all[rows_at_cap..].to_vec());

    let mut above = at_cap;
    above[0] += 1;
    let mut queue = queue_of(rows_of(&above));
    let taken = take_rows(
        &mut queue,
        tokio::time::Instant::now(),
        STATEMENT_BOUND,
        TEST_WORKER_ID_BYTES,
    );
    assert_eq!(task_ids_of(&taken), all[..rows_at_cap - 1].to_vec());
    assert_eq!(
        queued_task_ids(&queue),
        all[rows_at_cap - 1..rows_at_cap].to_vec()
    );
}

/// 64 rows of 128 KiB and 8 rows of 1 MiB, queued together: each sums to
/// the cap in envelopes, so with their ids and framing the take writes 63
/// and 7 of them in one statement and the last row in the next. Each
/// statement encodes at most the cap, so it keeps its connection
/// (`encoded_cap_tests`).
#[tokio::test(start_paused = true)]
async fn the_take_writes_full_batches_within_the_cap() {
    for (envelope, rows, sizes) in [
        (128 * 1_024, FUSED_BATCH_MAX_ROWS, vec![63, 1]),
        (MIB, 8, vec![7, 1]),
    ] {
        assert_eq!(envelope * rows, cap_bytes());
        let names = numbered("full", rows);
        let mut queue = queue_of(
            names
                .iter()
                .map(|name| row_of_bytes(name, envelope))
                .collect(),
        );
        let mut taken_sizes = Vec::new();
        while !queue.is_empty() {
            let taken = take_rows(
                &mut queue,
                tokio::time::Instant::now(),
                STATEMENT_BOUND,
                TEST_WORKER_ID_BYTES,
            );
            let encoded_rows = taken
                .iter()
                .map(|queued| statement::encoded_row_bytes(&queued.row).size_bytes())
                .sum::<u64>();
            assert!(
                statement::encoded_statement_bytes(
                    ByteSize::from_bytes(encoded_rows),
                    TEST_WORKER_ID_BYTES
                ) <= FUSED_BATCH_MAX_BYTES,
                "{} rows of {envelope} bytes",
                taken.len(),
            );
            taken_sizes.push(taken.len());
        }
        assert_eq!(taken_sizes, sizes, "rows of {envelope} bytes");
    }
}

/// A row that would take the batch above the cap ends the batch and stays
/// first in line, behind a short row that the batch left queued.
#[tokio::test(start_paused = true)]
async fn a_row_above_what_the_cap_leaves_ends_the_batch_and_stays_in_line() {
    let now = tokio::time::Instant::now();
    let mut queue: VecDeque<QueuedRow> = VecDeque::from(vec![
        queued(0, row_of_bytes("first", MIB)),
        QueuedRow {
            span_end: now + STATEMENT_BOUND / 2,
            ..queued(1, row("short"))
        },
        queued(2, row_of_bytes("large", cap_bytes())),
        queued(3, row("after")),
    ]);

    let taken = take_rows(&mut queue, now, STATEMENT_BOUND, TEST_WORKER_ID_BYTES);

    assert_eq!(task_ids_of(&taken), tasks(&["first"]));
    assert_eq!(queued_task_ids(&queue), tasks(&["short", "large", "after"]));
}

/// A first row above the cap is taken alone: never refused, never split.
#[tokio::test(start_paused = true)]
async fn a_first_row_above_the_byte_cap_is_taken_alone() {
    let mut queue = queue_of(vec![
        row_of_bytes("large", cap_bytes() + 1),
        row("small-1"),
        row("small-2"),
    ]);

    let taken = take_rows(
        &mut queue,
        tokio::time::Instant::now(),
        STATEMENT_BOUND,
        TEST_WORKER_ID_BYTES,
    );

    assert_eq!(task_ids_of(&taken), tasks(&["large"]));
    assert_eq!(
        taken[0].row.result_json.len(),
        cap_bytes() + 1,
        "the large row is taken whole"
    );
    assert_eq!(queued_task_ids(&queue), tasks(&["small-1", "small-2"]));
}

/// The shapes of a fused batch: 1 to 64 rows whose statement encodes at
/// most the cap, or one row of any size; every other shape is a defect.
#[tokio::test(start_paused = true)]
async fn a_fused_batch_holds_its_rows_within_the_cap_or_one_row() {
    let within = queue_of(
        numbered("t", FUSED_BATCH_MAX_ROWS)
            .iter()
            .map(|name| row(name))
            .collect(),
    );
    let within: Vec<QueuedRow> = within.into_iter().collect();
    assert_eq!(FusedBatch::shape_of(&within, TEST_WORKER_ID_BYTES), Ok(()));
    let one_large = vec![queued(0, row_of_bytes("large", cap_bytes() + 1))];
    assert_eq!(
        FusedBatch::shape_of(&one_large, TEST_WORKER_ID_BYTES),
        Ok(())
    );
    let at_cap = envelopes_at_the_cap(2);
    let two_at_cap = vec![
        queued(0, row_of_bytes("a", at_cap[0])),
        queued(1, row_of_bytes("b", at_cap[1])),
    ];
    assert_eq!(
        FusedBatch::shape_of(&two_at_cap, TEST_WORKER_ID_BYTES),
        Ok(())
    );

    assert_eq!(
        FusedBatch::shape_of(&[], TEST_WORKER_ID_BYTES),
        Err(FusedBatchDefect::NoRow)
    );
    let too_many: Vec<QueuedRow> = queue_of(
        numbered("t", FUSED_BATCH_MAX_ROWS + 1)
            .iter()
            .map(|name| row(name))
            .collect(),
    )
    .into_iter()
    .collect();
    assert_eq!(
        FusedBatch::shape_of(&too_many, TEST_WORKER_ID_BYTES),
        Err(FusedBatchDefect::RowsAboveMax {
            rows: FUSED_BATCH_MAX_ROWS + 1
        })
    );
    let above_cap = vec![
        queued(0, row_of_bytes("a", at_cap[0] + 1)),
        queued(1, row_of_bytes("b", at_cap[1])),
    ];
    assert_eq!(
        FusedBatch::shape_of(&above_cap, TEST_WORKER_ID_BYTES),
        Err(FusedBatchDefect::BytesAboveCap {
            rows: 2,
            bytes: FUSED_BATCH_MAX_BYTES.size_bytes() + 1,
        })
    );
    let defect = std::panic::catch_unwind(AssertUnwindSafe(|| {
        FusedBatch::of_taken(above_cap, TEST_WORKER_ID_BYTES)
    }));
    let payload = match defect {
        Ok(_batch) => panic!("a batch above the cap was built"),
        Err(payload) => payload,
    };
    assert!(panic_text(payload.as_ref()).contains("above 8388608 bytes"));
}

/// Through the batcher: ten rows of 1 MiB queued together are written as a
/// batch of seven and a batch of three (eight rows of 1 MiB encode more than
/// the cap with their ids and framing); a row above the cap is written
/// alone, whole, and the rows behind it form the next batch.
#[tokio::test]
async fn the_batcher_writes_batches_within_the_byte_cap() {
    let harness = open_harness(steady_only());
    let names = numbered("m", 10);
    let handles: Vec<JoinHandle<RowAnswer>> = names
        .iter()
        .map(|name| {
            tokio::spawn(
                harness
                    .batcher
                    .submit(
                        row_of_bytes(name, MIB),
                        far_span_end(),
                        RowBatching::Batchable,
                    )
                    .answer(),
            )
        })
        .collect();
    let answers = answers_of(handles).await;
    assert!(answers.iter().all(Result::is_ok), "{answers:?}");
    assert_eq!(harness.record.sizes(), vec![7, 3]);

    let harness = open_harness(bound(1));
    let handles: Vec<JoinHandle<RowAnswer>> = [
        row_of_bytes("large", cap_bytes() + 1),
        row("small-1"),
        row("small-2"),
    ]
    .into_iter()
    .map(|row| {
        tokio::spawn(
            harness
                .batcher
                .submit(row, far_span_end(), RowBatching::Batchable)
                .answer(),
        )
    })
    .collect();
    let answers = answers_of(handles).await;
    assert!(answers.iter().all(Result::is_ok), "{answers:?}");
    assert_eq!(
        harness.record.batches(),
        vec![tasks(&["large"]), tasks(&["small-1", "small-2"])]
    );
}

// ---------------------------------------------------------------------------
// The reconnect ramp
// ---------------------------------------------------------------------------

/// For `RECONNECT_RAMP` after a lock confirmation after a loss, a full
/// batch that waits behind busy steady flushers starts no surge flusher;
/// after the ramp, the next submit starts one.
#[tokio::test(start_paused = true)]
async fn no_surge_flusher_starts_in_the_reconnect_ramp() {
    let harness = gated_harness(bound(3));
    let mut handles = vec![
        submit_alone(&harness.batcher, "a").await,
        submit_alone(&harness.batcher, "b").await,
    ];
    harness.batcher.lock_regains().note();

    // No yield between the submits and the read: `admit` raises the count
    // of a surge flusher in the submit itself, so the read sees a surge
    // flusher that the submit started before its first take could end it.
    handles.extend(calls(
        &harness.batcher,
        &numbered("w", FUSED_BATCH_MAX_ROWS),
    ));
    assert_eq!(harness.batcher.running_flushers().surge, 0);
    settle().await;

    assert_eq!(harness.record.out(), STEADY_FLUSHERS);
    assert_eq!(harness.batcher.running_flushers().surge, 0);
    assert_eq!(harness.record.sizes(), vec![1, 1]);

    tokio::time::advance(crate::worker::reconnect_flush::RECONNECT_RAMP).await;
    handles.extend(submit_together(&harness.batcher, &["last".to_owned()]).await);

    assert_eq!(harness.record.out(), STEADY_FLUSHERS + 1);
    assert_eq!(harness.record.sizes(), vec![1, 1, FUSED_BATCH_MAX_ROWS]);
    harness.gate.open();
    let answers = answers_of(handles).await;
    assert!(answers.iter().all(Result::is_ok), "{answers:?}");
}

/// A surge flusher that runs at the lock confirmation finishes its
/// statement and takes no new batch in the ramp, although full batches
/// wait: the rows wait for the steady flushers.
#[tokio::test(start_paused = true)]
async fn a_running_surge_flusher_takes_no_batch_in_the_reconnect_ramp() {
    let gates = Arc::new(PerWriteGates::default());
    let record = Arc::new(Record::default());
    let write = PerWriteGatedWrite {
        record: Arc::clone(&record),
        gates: Arc::clone(&gates),
    };
    let batcher = FinalizeBatcher::new(write, STATEMENT_BOUND, QUEUE_BOUND, bound(3));
    let mut handles = Vec::new();
    for name in ["a", "b"] {
        handles.push(tokio::spawn(
            batcher
                .submit(row(name), far_span_end(), RowBatching::Batchable)
                .answer(),
        ));
        settle().await;
    }
    for name in numbered("w", 2 * FUSED_BATCH_MAX_ROWS) {
        handles.push(tokio::spawn(
            batcher
                .submit(row(&name), far_span_end(), RowBatching::Batchable)
                .answer(),
        ));
    }
    settle().await;
    assert_eq!(record.sizes(), vec![1, 1, FUSED_BATCH_MAX_ROWS]);
    assert_eq!(batcher.running_flushers().surge, 1);

    batcher.lock_regains().note();
    gates.open(2);
    settle().await;

    assert_eq!(record.sizes(), vec![1, 1, FUSED_BATCH_MAX_ROWS]);
    assert_eq!(batcher.running_flushers().surge, 0);
    gates.open(0);
    settle().await;
    assert_eq!(
        record.sizes(),
        vec![1, 1, FUSED_BATCH_MAX_ROWS, FUSED_BATCH_MAX_ROWS]
    );
    gates.open(1);
    gates.open(3);
    for handle in handles {
        let answer = tokio::time::timeout(OUTER_BOUND, handle)
            .await
            .expect("the answer came within the outer bound")
            .expect("the answer task ended without a panic");
        assert!(answer.is_ok(), "{answer:?}");
    }
}

// ---------------------------------------------------------------------------
// The slack of the short-span rule
// ---------------------------------------------------------------------------

/// A row with `I` less the slack of its span left is `Full`; a row with
/// less is `Short`.
#[tokio::test(start_paused = true)]
async fn a_row_within_the_slack_of_the_statement_bound_is_full() {
    let now = tokio::time::Instant::now();
    let at_slack = now + STATEMENT_BOUND - SHORT_SPAN_SLACK;
    assert_eq!(span_left_at(at_slack, now, STATEMENT_BOUND), SpanLeft::Full);
    assert_eq!(
        span_left_at(at_slack - Duration::from_millis(1), now, STATEMENT_BOUND),
        SpanLeft::Short
    );
}

/// On a real clock: two ends that are not held, each with a span of `I`
/// from its submit (as the writer sets the one send of such an end), wait
/// behind a busy statement. The take comes after their submits, so each
/// has less than `I` left; within the slack, they form one batch instead of
/// one statement each.
#[tokio::test]
async fn rows_with_a_span_of_the_statement_bound_from_their_submit_batch_together() {
    let harness = harness_with(Gate::shut(), Box::new(all_applied), QUEUE_BOUND, bound(1));
    let busy = submit_alone(&harness.batcher, "busy").await;
    let unheld: Vec<JoinHandle<RowAnswer>> = ["u1", "u2"]
        .into_iter()
        .map(|name| {
            let span_end = tokio::time::Instant::now() + STATEMENT_BOUND;
            tokio::spawn(
                harness
                    .batcher
                    .submit(row(name), span_end, RowBatching::Batchable)
                    .answer(),
            )
        })
        .collect();
    settle().await;
    harness.gate.open();

    assert!(answer_of(busy).await.is_ok());
    let answers = answers_of(unheld).await;
    assert!(answers.iter().all(Result::is_ok), "{answers:?}");
    assert_eq!(
        harness.record.batches(),
        vec![tasks(&["busy"]), tasks(&["u1", "u2"])]
    );
}

// ---------------------------------------------------------------------------
// The batching of the later sends after a cancel at the end-write deadline
// ---------------------------------------------------------------------------

/// The failure of a statement that the core cancelled at its end-write
/// deadline, as `BatchFailure::of_statement` reads it.
fn deadline_cancel() -> BatchFailure {
    BatchFailure::CancelledAtDeadline(DeadlineCancel {
        transience: Transience::Transient,
        detail: "statement `complete_plain_successes` was refused: cancelled after the bound of \
                 1s: ERROR: canceling statement due to user request"
            .to_owned(),
        server_error: crate::failure_cause::ServerErrorFacts::new(
            tokio_postgres::error::SqlState::QUERY_CANCELED,
            "canceling statement due to user request".to_owned(),
        ),
    })
}

/// A `query_canceled` that the core did not ask for (a role-level
/// `statement_timeout`): a refusal like any other.
fn server_query_canceled() -> BatchWriteError {
    BatchWriteError::Refused {
        transience: Transience::Transient,
        detail: "statement `complete_plain_successes` was refused: canceling statement due to \
                 statement timeout"
            .to_owned(),
        server_error: crate::failure_cause::ServerErrorFacts::new(
            tokio_postgres::error::SqlState::QUERY_CANCELED,
            "canceling statement due to statement timeout".to_owned(),
        ),
    }
}

/// A refusal that may clear: a deadlock.
fn deadlock() -> BatchWriteError {
    BatchWriteError::Refused {
        transience: Transience::Transient,
        detail: "statement `complete_plain_successes` was refused: deadlock detected".to_owned(),
        server_error: crate::failure_cause::ServerErrorFacts::new(
            tokio_postgres::error::SqlState::T_R_DEADLOCK_DETECTED,
            "deadlock detected".to_owned(),
        ),
    }
}

/// A script that answers `down(batch)` until `up` is set, then applies
/// every row.
fn until_up(
    up: &Arc<std::sync::atomic::AtomicBool>,
    down: impl Fn(&SuccessBatch) -> BatchFailure + Send + Sync + 'static,
) -> FailureScript {
    let up = Arc::clone(up);
    Box::new(move |batch| match up.load(Ordering::SeqCst) {
        false => Err(down(batch)),
        true => all_applied(batch).map_err(BatchFailure::Failed),
    })
}

/// Submit `name` with `batching` and wait for its answer in a task of its
/// own.
fn call_with(
    batcher: &FinalizeBatcher<ScriptedWrite>,
    name: &str,
    batching: RowBatching,
) -> JoinHandle<RowAnswer> {
    tokio::spawn(batcher.submit(row(name), far_span_end(), batching).answer())
}

/// The batching that each answer leaves for the next send of its row, from
/// `before`.
fn next_sends(answers: &[RowAnswer], before: RowBatching) -> Vec<RowBatching> {
    answers
        .iter()
        .map(|answer| before.after_answer(answer))
        .collect()
}

/// A statement of two rows cancelled at its end-write deadline: each row is
/// written alone at once, and each alone write is cancelled too (a loaded
/// server). The answer of each row names `AloneAfterDeadline`. The next
/// sends of both rows, submitted together, are two statements of one row
/// each, and they apply.
#[tokio::test]
async fn a_batch_cancelled_at_its_deadline_sends_each_row_alone_afterwards() {
    let up = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let script = until_up(&up, |_batch| deadline_cancel());
    let harness = harness_answering(Gate::opened(), script, QUEUE_BOUND, bound(1));
    let names = ["a".to_owned(), "b".to_owned()];

    let first = answers_of(calls(&harness.batcher, &names)).await;
    let next = next_sends(&first, RowBatching::Batchable);
    assert_eq!(next, vec![RowBatching::AloneAfterDeadline; 2], "{first:?}");
    up.store(true, Ordering::SeqCst);
    let again = answers_of(
        names
            .iter()
            .zip(&next)
            .map(|(name, batching)| call_with(&harness.batcher, name, *batching))
            .collect(),
    )
    .await;

    assert!(again.iter().all(Result::is_ok), "{again:?}");
    assert_eq!(
        harness.record.batches(),
        vec![
            tasks(&["a", "b"]),
            tasks(&["a"]),
            tasks(&["b"]),
            tasks(&["a"]),
            tasks(&["b"]),
        ]
    );
}

/// A statement of two rows that fails with another error keeps both rows
/// batchable: a refusal that may clear (each row is written alone once, as
/// before), a `query_canceled` that the core did not ask for, a statement
/// that was not sent, and an unknown outcome. The next sends of both rows
/// form one statement again.
#[tokio::test]
async fn a_batch_that_fails_with_another_error_keeps_its_rows_batchable() {
    for error in [
        deadlock(),
        server_query_canceled(),
        not_sent(),
        commit_unknown(),
    ] {
        let up = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let failed = error.clone();
        let script = until_up(&up, move |_batch| BatchFailure::Failed(failed.clone()));
        let harness = harness_answering(Gate::opened(), script, QUEUE_BOUND, bound(1));
        let names = ["a".to_owned(), "b".to_owned()];

        let first = answers_of(calls(&harness.batcher, &names)).await;
        let next = next_sends(&first, RowBatching::Batchable);
        assert_eq!(next, vec![RowBatching::Batchable; 2], "{error}: {first:?}");
        up.store(true, Ordering::SeqCst);
        let again = answers_of(
            names
                .iter()
                .zip(&next)
                .map(|(name, batching)| call_with(&harness.batcher, name, *batching))
                .collect(),
        )
        .await;

        assert!(again.iter().all(Result::is_ok), "{error}: {again:?}");
        let batches = harness.record.batches();
        assert_eq!(batches.first(), Some(&tasks(&["a", "b"])), "{error}");
        assert_eq!(batches.last(), Some(&tasks(&["a", "b"])), "{error}");
    }
}

/// A statement of one row cancelled at its end-write deadline keeps its row
/// batchable: its answer is the refusal of the cancel, and the next send of
/// the row joins a batch with another row.
#[tokio::test]
async fn a_single_row_cancelled_at_its_deadline_stays_batchable() {
    let up = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let script = until_up(&up, |_batch| deadline_cancel());
    let harness = harness_answering(Gate::opened(), script, QUEUE_BOUND, bound(1));

    let first = harness
        .batcher
        .complete(row("a"), far_span_end(), RowBatching::Batchable)
        .await;
    match &first {
        Err(RowNotWritten::WriteFailed {
            error: error @ BatchWriteError::Refused { server_error, .. },
            next_send: RowBatching::Batchable,
        }) => {
            assert_eq!(
                server_error.sqlstate(),
                &tokio_postgres::error::SqlState::QUERY_CANCELED
            );
            assert_eq!(error.transience(), Transience::Transient);
        }
        other => panic!("expected the refusal of the cancel, batchable, got {other:?}"),
    }
    up.store(true, Ordering::SeqCst);
    let next = RowBatching::Batchable.after_answer(&first);
    let again = answers_of(vec![
        call_with(&harness.batcher, "a", next),
        call_with(&harness.batcher, "c", RowBatching::Batchable),
    ])
    .await;

    assert!(again.iter().all(Result::is_ok), "{again:?}");
    assert_eq!(
        harness.record.batches(),
        vec![tasks(&["a"]), tasks(&["a", "c"])]
    );
}

/// A row sent alone after a deadline cancel never joins a batch again: on
/// each of three sends, with two batchable rows submitted after it, it is a
/// statement of its own. A failed answer of its own statement (a cancel of
/// a statement of one row) keeps it alone; the two batchable rows, whose
/// statement was not sent, stay batchable and form one statement each time.
#[tokio::test]
async fn an_alone_row_never_fuses_again_within_its_span() {
    let up = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let script = until_up(&up, |batch| match batch.rows().len() {
        1 => deadline_cancel(),
        _ => BatchFailure::Failed(not_sent()),
    });
    let harness = harness_answering(Gate::opened(), script, QUEUE_BOUND, bound(1));

    let mut alone = RowBatching::AloneAfterDeadline;
    for send in 0..3 {
        if send == 2 {
            up.store(true, Ordering::SeqCst);
        }
        let answers = answers_of(vec![
            call_with(&harness.batcher, "alone", alone),
            call_with(&harness.batcher, "b", RowBatching::Batchable),
            call_with(&harness.batcher, "c", RowBatching::Batchable),
        ])
        .await;
        alone = alone.after_answer(&answers[0]);
        assert_eq!(alone, RowBatching::AloneAfterDeadline, "send {send}");
        assert_eq!(
            next_sends(&answers[1..], RowBatching::Batchable),
            vec![RowBatching::Batchable; 2],
            "send {send}"
        );
    }

    let one_send = [tasks(&["alone"]), tasks(&["b", "c"])];
    let three_sends: Vec<Vec<Uuid>> = (0..3).flat_map(|_| one_send.iter().cloned()).collect();
    assert_eq!(harness.record.batches(), three_sends);
}

/// The take: a first row sent alone after a deadline cancel is taken alone,
/// and the batchable rows behind it form the next batch. A row sent alone
/// that is not first stays queued, first in line, and the batchable rows
/// around it form one batch.
#[tokio::test(start_paused = true)]
async fn batchable_rows_behind_an_alone_row_still_batch() {
    let alone = |key: u64, name: &str| QueuedRow {
        batching: RowBatching::AloneAfterDeadline,
        ..queued(key, row(name))
    };
    let now = tokio::time::Instant::now();

    let mut queue = VecDeque::from(vec![
        alone(0, "alone"),
        queued(1, row("b1")),
        queued(2, row("b2")),
    ]);
    let taken = take_rows(&mut queue, now, STATEMENT_BOUND, TEST_WORKER_ID_BYTES);
    assert_eq!(task_ids_of(&taken), tasks(&["alone"]));
    let taken = take_rows(&mut queue, now, STATEMENT_BOUND, TEST_WORKER_ID_BYTES);
    assert_eq!(task_ids_of(&taken), tasks(&["b1", "b2"]));
    assert!(queue.is_empty());

    let mut queue = VecDeque::from(vec![
        queued(0, row("b1")),
        alone(1, "alone"),
        queued(2, row("b2")),
    ]);
    let taken = take_rows(&mut queue, now, STATEMENT_BOUND, TEST_WORKER_ID_BYTES);
    assert_eq!(task_ids_of(&taken), tasks(&["b1", "b2"]));
    assert_eq!(queued_task_ids(&queue), tasks(&["alone"]));
}

/// The batching of the next send follows the batching that a failed write
/// names; every other answer keeps the batching of the send.
#[test]
fn the_batching_of_the_next_send_follows_a_failed_write_only() {
    let batchings = [RowBatching::Batchable, RowBatching::AloneAfterDeadline];
    for before in batchings {
        for named in batchings {
            let failed: RowAnswer = Err(RowNotWritten::WriteFailed {
                error: not_sent(),
                next_send: named,
            });
            assert_eq!(before.after_answer(&failed), named, "{before:?}");
        }
        let kept: [RowAnswer; 5] = [
            Ok(applied(task("a"), 1)),
            Err(RowNotWritten::SpanEndedInQueue),
            Err(RowNotWritten::QueueFull { bound: QUEUE_BOUND }),
            Err(RowNotWritten::StatementCancelledAtStop),
            Err(RowNotWritten::NotSentAtStop),
        ];
        for answer in &kept {
            assert_eq!(before.after_answer(answer), before, "{answer:?}");
        }
    }
}
