//! Unit and PostgreSQL 18.2 integration tests for the unified 64-item
//! [`FinalizeBatcher`].

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use tokio::sync::Notify;

use super::*;
use perennial_core_model::catalog::{BuiltInCode, RunEndKind, SeatEndCode};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::terminalization::{
    EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry,
};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::identity::uuid7::mint_task_id;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

struct MockWriter {
    batch_sizes: Arc<Mutex<Vec<usize>>>,
    fail_once_deadline: Arc<AtomicBool>,
    active_flushers: Arc<AtomicUsize>,
    max_concurrent_flushers: Arc<AtomicUsize>,
    gate: Option<Arc<Notify>>,
}

impl MockWriter {
    fn new() -> Self {
        Self {
            batch_sizes: Arc::new(Mutex::new(Vec::new())),
            fail_once_deadline: Arc::new(AtomicBool::new(false)),
            active_flushers: Arc::new(AtomicUsize::new(0)),
            max_concurrent_flushers: Arc::new(AtomicUsize::new(0)),
            gate: None,
        }
    }
}

impl EndBatchWriter for MockWriter {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        WorkDeadline::end_write(Duration::from_secs(5), span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        _deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        let now_active = self.active_flushers.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_concurrent_flushers
            .fetch_max(now_active, Ordering::SeqCst);

        if let Some(gate) = &self.gate {
            gate.notified().await;
        }

        self.batch_sizes.lock().unwrap().push(batch.len());

        let result = if self.fail_once_deadline.swap(false, Ordering::SeqCst) {
            Err(EndBatchWriteError::CancelledAtDeadline)
        } else {
            let now = Utc::now();
            let results = batch
                .items()
                .iter()
                .map(|item| {
                    (
                        item.task_run_id,
                        EndTaskRunItemOutcome::Applied {
                            ended_at: now,
                            next_attempt: None,
                            retry_due_at: None,
                            converted_to_result_too_large: false,
                        },
                    )
                })
                .collect();
            Ok(EndTaskRunBatchOutcome {
                results,
                held: Vec::new(),
                emitted_notices: true,
                waited_for_replication: false,
            })
        };

        self.active_flushers.fetch_sub(1, Ordering::SeqCst);
        result
    }
}

#[tokio::test]
async fn expired_span_returns_span_ended_in_queue_without_sending() {
    let writer = MockWriter::new();
    let sizes = Arc::clone(&writer.batch_sizes);
    let batcher = FinalizeBatcher::new(
        writer,
        NonZeroUsize::new(4).unwrap(),
        128,
        LockRegains::new(),
    );

    let fence = AttemptFence::new(mint_task_id().unwrap(), 1, 1, 1).unwrap();
    let item = EndTaskRunItem::worker_completed(fence, 1, None);
    let out = batcher
        .submit(
            item.clone(),
            Instant::now() - Duration::from_secs(1),
            RowBatching::Batchable,
        )
        .await;
    assert_eq!(
        out,
        SubmitOutcome::SpanEndedInQueue {
            item,
            last_answer: LastAnswer::NoneYet,
        }
    );
    assert!(sizes.lock().unwrap().is_empty());
    assert_eq!(
        batcher.close(Duration::from_secs(1)).await,
        CloseReport::FlushersDrained
    );
}

#[tokio::test]
async fn oversized_item_flushes_alone_and_deadline_demotes_multi_row_batch() {
    let gate = Arc::new(Notify::new());
    let mut writer = MockWriter::new();
    writer.gate = Some(Arc::clone(&gate));
    let sizes = Arc::clone(&writer.batch_sizes);
    let fail_flag = Arc::clone(&writer.fail_once_deadline);

    // 1 flusher so we control batching deterministically.
    let batcher = FinalizeBatcher::new(
        writer,
        NonZeroUsize::new(1).unwrap(),
        128,
        LockRegains::new(),
    );

    let span = Instant::now() + Duration::from_secs(30);

    // Submit 1 blocker item to occupy the steady flusher while 2 items queue up.
    let f0 = AttemptFence::new(mint_task_id().unwrap(), 1, 1, 1).unwrap();
    let b0 = batcher.clone();
    let h0 = tokio::spawn(async move {
        b0.submit(
            EndTaskRunItem::worker_completed(f0, 1, None),
            span,
            RowBatching::Batchable,
        )
        .await
    });
    tokio::task::yield_now().await;

    // Queue 2 normal items + 1 item > 8 MiB.
    let f1 = AttemptFence::new(mint_task_id().unwrap(), 2, 1, 1).unwrap();
    let f2 = AttemptFence::new(mint_task_id().unwrap(), 3, 1, 1).unwrap();
    let f_big = AttemptFence::new(mint_task_id().unwrap(), 4, 1, 1).unwrap();

    let b1 = batcher.clone();
    let h1 = tokio::spawn(async move {
        b1.submit(
            EndTaskRunItem::worker_completed(f1, 1, Some(vec![1; 16])),
            span,
            RowBatching::Batchable,
        )
        .await
    });
    let b2 = batcher.clone();
    let h2 = tokio::spawn(async move {
        b2.submit(
            EndTaskRunItem::worker_completed(f2, 1, Some(vec![2; 16])),
            span,
            RowBatching::Batchable,
        )
        .await
    });
    let b_big = batcher.clone();
    let h_big = tokio::spawn(async move {
        b_big
            .submit(
                EndTaskRunItem::worker_completed(
                    f_big,
                    1,
                    Some(vec![3; (END_BATCH_MAX_BYTES.size_bytes() as usize) + 128]),
                ),
                span,
                RowBatching::Batchable,
            )
            .await
    });
    tokio::task::yield_now().await;

    // Release h0 -> succeeds.
    gate.notify_one();
    assert!(matches!(h0.await.unwrap(), SubmitOutcome::Written(_)));

    // Fail the 2-item batch with CancelledAtDeadline -> both demote to Alone!
    fail_flag.store(true, Ordering::SeqCst);
    gate.notify_one();
    let r1 = h1.await.unwrap();
    let r2 = h2.await.unwrap();
    assert!(matches!(
        r1,
        SubmitOutcome::Failed {
            error: EndBatchWriteError::CancelledAtDeadline,
            next_batching: RowBatching::Alone,
            ..
        }
    ));
    assert!(matches!(
        r2,
        SubmitOutcome::Failed {
            error: EndBatchWriteError::CancelledAtDeadline,
            next_batching: RowBatching::Alone,
            ..
        }
    ));

    // Release the oversized >8 MiB item -> flushed alone cleanly!
    gate.notify_one();
    assert!(matches!(h_big.await.unwrap(), SubmitOutcome::Written(_)));
    assert_eq!(*sizes.lock().unwrap(), vec![1, 2, 1]);
    assert_eq!(
        batcher.close(Duration::from_secs(5)).await,
        CloseReport::FlushersDrained
    );
}

#[tokio::test]
async fn unified_64_item_finalize_batcher_commits_mixed_outcomes_on_postgres() {
    let fx = TaskSendFixture::new().await;
    for (id, code) in [
        (4101_i32, "TASK_CANCELLED"),
        (4102_i32, "CUSTOM_RETRYABLE"),
        (4103_i32, BuiltInCode::UnhandledException.as_str()),
    ] {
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

    let cfg = PrepareSendConfig::default();
    let mut fences = Vec::with_capacity(END_BATCH_MAX_ROWS);
    for i in 0..END_BATCH_MAX_ROWS {
        let mut item = TaskSendItem::new(
            "plain_task",
            fx.period_14d_class,
            format!("fb-{i}").into_bytes(),
        );
        item.max_attempts = 3;
        let prepared = prepare_task_send(&item, &cfg).unwrap();
        let task_run_id = match send_task(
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
        };
        let gen: i64 = sql::query_scalar(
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
        .unwrap();
        fences.push(AttemptFence::new(task_run_id, gen, fx.ids.worker_id, 1).unwrap());
    }

    // Put item 63 into state = 5 to verify cancel override inside unified batcher.
    let cancel_id = fences[63].task_run_id;
    sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 5, stop_cause = 3, \
             stop_requested_at = greatest(perennial.perennial_clock_timestamp(), begun_at) \
         WHERE task_run_id = $1",
    )
    .bind(cancel_id)
    .execute(&fx.pool)
    .await
    .unwrap();

    let writer_pool = Arc::new(
        perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 6),
    );
    let writer = CoreEndBatchWriter::new(
        writer_pool,
        StatementLog::Off,
        None,
        EndBatchOptions::default(),
        perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
    );
    let batcher = FinalizeBatcher::new(
        writer,
        NonZeroUsize::new(4).unwrap(),
        256,
        LockRegains::new(),
    );

    let span = Instant::now() + Duration::from_secs(30);
    let mut handles = Vec::with_capacity(END_BATCH_MAX_ROWS);
    for (i, fence) in fences.iter().copied().enumerate() {
        let item = if i < 32 {
            EndTaskRunItem::worker_completed(
                fence,
                fx.period_14d_class,
                Some(format!("val-{i}").into_bytes()),
            )
        } else if i < 48 {
            EndTaskRunItem::worker_failed(
                fence,
                fx.period_14d_class,
                SeatEndCode::BodyEnded,
                None,
                "CUSTOM_RETRYABLE",
                Some("retry via batcher".to_owned()),
                None,
                Some(EndTaskRunRetry {
                    delay: Duration::from_secs(1),
                    retry_route_id: None,
                    next_suspect_count: None,
                }),
            )
        } else if i < 63 {
            EndTaskRunItem::worker_failed(
                fence,
                fx.period_14d_class,
                SeatEndCode::BodyEnded,
                None,
                BuiltInCode::UnhandledException.as_str(),
                Some("terminal fail".to_owned()),
                None,
                None,
            )
        } else {
            EndTaskRunItem::worker_completed(
                fence,
                fx.period_14d_class,
                Some(b"dropped-by-state5".to_vec()),
            )
        };
        let b = batcher.clone();
        handles.push(tokio::spawn(async move {
            b.submit(item, span, RowBatching::Batchable).await
        }));
    }

    for (i, h) in handles.into_iter().enumerate() {
        let out = h.await.unwrap();
        if (32..48).contains(&i) {
            assert!(
                matches!(
                    out,
                    SubmitOutcome::Written(EndTaskRunItemOutcome::Applied {
                        next_attempt: Some(2),
                        ..
                    })
                ),
                "item {i} should retry: {out:?}"
            );
        } else {
            assert!(
                matches!(
                    out,
                    SubmitOutcome::Written(EndTaskRunItemOutcome::Applied {
                        next_attempt: None,
                        ..
                    })
                ),
                "item {i} should end terminally: {out:?}"
            );
        }
    }

    let cancel_outcome: i16 = sql::query_scalar(
        "SELECT outcome FROM perennial.perennial_task_run_ends \
         WHERE task_run_id = $1 AND retention_class_id = $2",
    )
    .bind(cancel_id)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(cancel_outcome, RunEndKind::Cancelled.to_db_code());

    assert_eq!(
        batcher.close(Duration::from_secs(5)).await,
        CloseReport::FlushersDrained
    );
}

// ---------------------------------------------------------------------------
// Scripted batching, flusher bounds, surge flushers, close and retryability
// ---------------------------------------------------------------------------

pub(super) struct ScriptGate {
    open: tokio::sync::watch::Sender<bool>,
}

impl ScriptGate {
    pub(super) fn shut() -> Arc<Self> {
        Arc::new(Self {
            open: tokio::sync::watch::Sender::new(false),
        })
    }

    pub(super) fn opened() -> Arc<Self> {
        Arc::new(Self {
            open: tokio::sync::watch::Sender::new(true),
        })
    }

    pub(super) fn open(&self) {
        let _was = self.open.send_replace(true);
    }

    fn close(&self) {
        let _was = self.open.send_replace(false);
    }

    pub(super) async fn pass(&self) {
        let mut rx = self.open.subscribe();
        let _ = rx.wait_for(|open| *open).await;
    }
}

#[derive(Default)]
pub(super) struct WriteRecord {
    batches: Mutex<Vec<Vec<Uuid>>>,
    connections_out: AtomicUsize,
    most_connections_out: AtomicUsize,
}

impl WriteRecord {
    pub(super) fn begin(&self, batch: &EndBatch) {
        self.batches
            .lock()
            .expect("record lock")
            .push(batch.items().iter().map(|item| item.task_run_id).collect());
        let out = self.connections_out.fetch_add(1, Ordering::SeqCst) + 1;
        let _prev = self.most_connections_out.fetch_max(out, Ordering::SeqCst);
    }

    pub(super) fn end(&self) {
        let _prev = self.connections_out.fetch_sub(1, Ordering::SeqCst);
    }

    pub(super) fn batches(&self) -> Vec<Vec<Uuid>> {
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

pub(super) fn applied_outcome(batch: &EndBatch) -> EndTaskRunBatchOutcome {
    let now = Utc::now();
    let results = batch
        .items()
        .iter()
        .map(|item| {
            (
                item.task_run_id,
                EndTaskRunItemOutcome::Applied {
                    ended_at: now,
                    next_attempt: None,
                    retry_due_at: None,
                    converted_to_result_too_large: false,
                },
            )
        })
        .collect();
    EndTaskRunBatchOutcome {
        results,
        held: Vec::new(),
        emitted_notices: true,
        waited_for_replication: false,
    }
}

pub(super) struct GatedWriter {
    record: Arc<WriteRecord>,
    gate: Arc<ScriptGate>,
}

impl EndBatchWriter for GatedWriter {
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
        Ok(applied_outcome(batch))
    }
}

#[derive(Default)]
struct PerWriteGates {
    gates: Mutex<Vec<Arc<ScriptGate>>>,
}

impl PerWriteGates {
    fn next(&self) -> Arc<ScriptGate> {
        let gate = ScriptGate::shut();
        self.gates
            .lock()
            .expect("gates lock")
            .push(Arc::clone(&gate));
        gate
    }

    fn open(&self, index: usize) {
        let gate = Arc::clone(&self.gates.lock().expect("gates lock")[index]);
        gate.open();
    }
}

struct PerWriteGatedWriter {
    record: Arc<WriteRecord>,
    gates: Arc<PerWriteGates>,
}

impl EndBatchWriter for PerWriteGatedWriter {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        WorkDeadline::end_write(Duration::from_secs(5), span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        _deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        self.record.begin(batch);
        let gate = self.gates.next();
        gate.pass().await;
        self.record.end();
        Ok(applied_outcome(batch))
    }
}

pub(super) fn named_task(name: &str) -> Uuid {
    Uuid::new_v5(&Uuid::NAMESPACE_OID, name.as_bytes())
}

pub(super) fn named_item(name: &str) -> EndTaskRunItem {
    let fence = AttemptFence::new(named_task(name), 1, 1, 1).expect("fence");
    EndTaskRunItem::worker_completed(fence, 1, None)
}

fn numbered_names(prefix: &str, count: usize) -> Vec<String> {
    (0..count).map(|i| format!("{prefix}{i}")).collect()
}

async fn yield_turns() {
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
}

pub(super) fn gated_batcher(
    flusher_bound: usize,
    gate: Arc<ScriptGate>,
) -> (FinalizeBatcher<GatedWriter>, Arc<WriteRecord>) {
    let record = Arc::new(WriteRecord::default());
    let writer = GatedWriter {
        record: Arc::clone(&record),
        gate,
    };
    let batcher = FinalizeBatcher::new(
        writer,
        NonZeroUsize::new(flusher_bound).expect("positive bound"),
        1_024,
        LockRegains::new(),
    );
    (batcher, record)
}

pub(super) fn spawn_submit<W: EndBatchWriter>(
    batcher: &FinalizeBatcher<W>,
    name: &str,
) -> tokio::task::JoinHandle<SubmitOutcome> {
    let b = batcher.clone();
    let item = named_item(name);
    let span = Instant::now() + Duration::from_secs(30);
    tokio::spawn(async move { b.submit(item, span, RowBatching::Batchable).await })
}

pub(super) async fn submit_alone<W: EndBatchWriter>(
    batcher: &FinalizeBatcher<W>,
    name: &str,
) -> tokio::task::JoinHandle<SubmitOutcome> {
    let h = spawn_submit(batcher, name);
    yield_turns().await;
    h
}

pub(super) async fn submit_together<W: EndBatchWriter>(
    batcher: &FinalizeBatcher<W>,
    names: &[String],
) -> Vec<tokio::task::JoinHandle<SubmitOutcome>> {
    let handles: Vec<_> = names.iter().map(|n| spawn_submit(batcher, n)).collect();
    yield_turns().await;
    handles
}

/// Submits `name`, whose span ends `span_left` from now, behind the rows that
/// wait.
async fn submit_with_span<W: EndBatchWriter>(
    batcher: &FinalizeBatcher<W>,
    name: &str,
    span_left: Duration,
) -> tokio::task::JoinHandle<SubmitOutcome> {
    let b = batcher.clone();
    let item = named_item(name);
    let span = Instant::now() + span_left;
    let row = tokio::spawn(async move { b.submit(item, span, RowBatching::Batchable).await });
    yield_turns().await;
    row
}

async fn join_all_written(handles: Vec<tokio::task::JoinHandle<SubmitOutcome>>) {
    for h in handles {
        let out = tokio::time::timeout(Duration::from_secs(5), h)
            .await
            .expect("submit finishes")
            .expect("no panic");
        assert!(matches!(out, SubmitOutcome::Written(_)), "{out:?}");
    }
}

#[tokio::test]
async fn a_batch_holds_at_most_the_max_rows_and_spills_the_rest() {
    let gate = ScriptGate::shut();
    let (batcher, record) = gated_batcher(1, Arc::clone(&gate));
    let first = submit_alone(&batcher, "lead").await;
    let names = numbered_names("t", END_BATCH_MAX_ROWS + 10);
    let rest = submit_together(&batcher, &names).await;

    gate.open();
    join_all_written(std::iter::once(first).chain(rest).collect()).await;

    assert_eq!(record.sizes(), vec![1, END_BATCH_MAX_ROWS, 10]);
    let written: Vec<Uuid> = record.batches().into_iter().skip(1).flatten().collect();
    let expected: Vec<Uuid> = names.iter().map(|n| named_task(n)).collect();
    assert_eq!(written, expected);
}

#[tokio::test]
async fn a_bound_of_one_writes_on_one_connection_at_a_time() {
    let gate = ScriptGate::shut();
    let (batcher, record) = gated_batcher(1, Arc::clone(&gate));
    let handles = vec![
        submit_alone(&batcher, "a").await,
        submit_alone(&batcher, "b").await,
        submit_alone(&batcher, "c").await,
    ];
    assert_eq!(record.out(), 1);
    assert_eq!(batcher.running_flushers(), (1, 0));

    gate.open();
    join_all_written(handles).await;
    assert_eq!(record.most_out(), 1);
    assert_eq!(
        record.batches(),
        vec![
            vec![named_task("a")],
            vec![named_task("b"), named_task("c")],
        ]
    );
}

#[tokio::test]
async fn a_pool_of_one_flusher_never_exceeds_one_concurrent_write() {
    let gate = ScriptGate::shut();
    let (batcher, record) = gated_batcher(1, Arc::clone(&gate));
    let mut handles = vec![
        submit_alone(&batcher, "a").await,
        submit_alone(&batcher, "b").await,
    ];
    handles.extend(submit_together(&batcher, &numbered_names("w", 2 * END_BATCH_MAX_ROWS)).await);

    assert_eq!(record.out(), 1);
    assert_eq!(batcher.running_flushers(), (1, 0));
    gate.open();
    join_all_written(handles).await;
    assert_eq!(record.most_out(), 1);
}

#[tokio::test]
async fn a_cancelled_caller_leaves_its_row_written() {
    let gate = ScriptGate::shut();
    let (batcher, record) = gated_batcher(STEADY_FLUSHERS, Arc::clone(&gate));
    let held = submit_alone(&batcher, "a").await;
    let kept = submit_alone(&batcher, "b").await;
    let queued = submit_alone(&batcher, "c").await;

    held.abort();
    queued.abort();
    gate.open();
    assert!(matches!(
        kept.await.expect("kept"),
        SubmitOutcome::Written(_)
    ));
    yield_turns().await;

    assert_eq!(
        record.batches(),
        vec![
            vec![named_task("a")],
            vec![named_task("b")],
            vec![named_task("c")],
        ]
    );
    assert!(held.await.expect_err("cancelled").is_cancelled());
    assert!(queued.await.expect_err("cancelled").is_cancelled());
}

#[tokio::test]
async fn a_flusher_holds_no_connection_after_its_batch() {
    let gate = ScriptGate::opened();
    let (batcher, record) = gated_batcher(STEADY_FLUSHERS, Arc::clone(&gate));
    let span = Instant::now() + Duration::from_secs(30);
    for name in ["a", "b", "c", "d", "e"] {
        let out = batcher
            .submit(named_item(name), span, RowBatching::Batchable)
            .await;
        assert!(matches!(out, SubmitOutcome::Written(_)));
        yield_turns().await;
        assert_eq!(record.out(), 0);
        assert_eq!(batcher.running_flushers(), (0, 0));
    }
    assert_eq!(record.batches().len(), 5);

    gate.close();
    let handles = vec![
        submit_alone(&batcher, "f").await,
        submit_alone(&batcher, "g").await,
    ];
    assert_eq!(record.out(), STEADY_FLUSHERS);
    gate.open();
    join_all_written(handles).await;
}

#[tokio::test]
async fn an_idle_batcher_holds_no_flusher_and_no_connection() {
    let (batcher, record) = gated_batcher(STEADY_FLUSHERS, ScriptGate::opened());
    assert_eq!(batcher.running_flushers(), (0, 0));
    assert_eq!(record.out(), 0);

    let span = Instant::now() + Duration::from_secs(30);
    let out = batcher
        .submit(named_item("a"), span, RowBatching::Batchable)
        .await;
    assert!(matches!(out, SubmitOutcome::Written(_)));
    yield_turns().await;

    assert_eq!(batcher.running_flushers(), (0, 0));
    assert_eq!(record.out(), 0);
}

#[tokio::test]
async fn a_repeated_task_run_id_waits_for_the_next_batch() {
    let gate = ScriptGate::shut();
    let (batcher, record) = gated_batcher(1, Arc::clone(&gate));
    let lead = submit_alone(&batcher, "lead").await;
    let names = ["a", "b", "a", "c"].map(str::to_owned);
    let rest = submit_together(&batcher, &names).await;

    gate.open();
    join_all_written(std::iter::once(lead).chain(rest).collect()).await;

    assert_eq!(
        record.batches(),
        vec![
            vec![named_task("lead")],
            vec![named_task("a"), named_task("b")],
            vec![named_task("a"), named_task("c")],
        ]
    );
}

/// A row near its span end shares no send with rows that have time: the send
/// of those keeps its whole time, and the near row has a send of its own.
#[tokio::test(start_paused = true)]
async fn a_row_near_its_span_end_does_not_cut_the_send_of_the_other_rows() {
    let gate = ScriptGate::shut();
    let (batcher, record) = gated_batcher(1, Arc::clone(&gate));
    let far = Duration::from_secs(120);
    let rows = vec![
        submit_alone(&batcher, "lead").await,
        submit_with_span(&batcher, "first", far).await,
        submit_with_span(&batcher, "near", Duration::from_millis(200)).await,
        submit_with_span(&batcher, "last", far).await,
    ];

    gate.open();
    join_all_written(rows).await;

    assert_eq!(
        record.batches(),
        vec![
            vec![named_task("lead")],
            vec![named_task("first"), named_task("last")],
            vec![named_task("near")],
        ]
    );
}

/// Rows share a send while each keeps half of the time for a send of its own
/// (5 s at most on this writer), however little time is left: the ends of a
/// long outage are not written one by one.
#[tokio::test(start_paused = true)]
async fn rows_that_keep_half_of_their_own_send_time_share_a_batch() {
    let gate = ScriptGate::shut();
    let (batcher, record) = gated_batcher(1, Arc::clone(&gate));
    let mut rows = vec![submit_alone(&batcher, "lead").await];
    for (name, span_left) in [
        ("a", 120_000),
        ("b", 4_000),
        ("c", 2_500),
        ("d", 2_400),
        ("e", 1_200),
    ] {
        rows.push(submit_with_span(&batcher, name, Duration::from_millis(span_left)).await);
    }

    gate.open();
    join_all_written(rows).await;

    assert_eq!(
        record.batches(),
        vec![
            vec![named_task("lead")],
            vec![named_task("a"), named_task("b"), named_task("c")],
            vec![named_task("d"), named_task("e")],
        ]
    );
}

#[tokio::test]
async fn each_running_steady_flusher_writes_on_a_connection_of_its_own() {
    let gate = ScriptGate::shut();
    let (batcher, record) = gated_batcher(STEADY_FLUSHERS, Arc::clone(&gate));
    let handles = vec![
        submit_alone(&batcher, "a").await,
        submit_alone(&batcher, "b").await,
    ];
    assert_eq!(batcher.running_flushers(), (STEADY_FLUSHERS, 0));
    assert_eq!(record.out(), STEADY_FLUSHERS);

    gate.open();
    join_all_written(handles).await;
    assert_eq!(record.out(), 0);
}

#[tokio::test]
async fn no_more_than_the_flusher_bound_write_at_once() {
    let gate = ScriptGate::shut();
    let (batcher, record) = gated_batcher(STEADY_FLUSHERS, Arc::clone(&gate));
    let mut handles = submit_together(&batcher, &numbered_names("t", 5)).await;
    for index in 5..40 {
        handles.push(submit_alone(&batcher, &format!("t{index}")).await);
    }
    assert_eq!(record.out(), STEADY_FLUSHERS);
    gate.open();
    join_all_written(handles).await;
    assert_eq!(record.most_out(), STEADY_FLUSHERS);
}

#[tokio::test]
async fn a_surge_flusher_starts_only_when_a_full_batch_waits() {
    let gate = ScriptGate::shut();
    let (batcher, record) = gated_batcher(4, Arc::clone(&gate));
    let mut handles = vec![
        submit_alone(&batcher, "a").await,
        submit_alone(&batcher, "b").await,
    ];
    handles.extend(submit_together(&batcher, &numbered_names("w", END_BATCH_MAX_ROWS - 1)).await);

    assert_eq!(batcher.running_flushers(), (STEADY_FLUSHERS, 0));
    assert_eq!(record.out(), STEADY_FLUSHERS);

    handles.push(submit_alone(&batcher, "last").await);
    assert_eq!(batcher.running_flushers(), (STEADY_FLUSHERS, 1));
    assert_eq!(record.out(), STEADY_FLUSHERS + 1);
    assert_eq!(record.sizes(), vec![1, 1, END_BATCH_MAX_ROWS]);

    gate.open();
    join_all_written(handles).await;
}

#[tokio::test]
async fn a_surge_flusher_writes_full_batches_only_and_on_its_own_connection() {
    let gate = ScriptGate::shut();
    let (batcher, record) = gated_batcher(3, Arc::clone(&gate));
    let mut handles = vec![
        submit_alone(&batcher, "a").await,
        submit_alone(&batcher, "b").await,
    ];
    handles.extend(submit_together(&batcher, &numbered_names("w", 70)).await);

    assert_eq!(batcher.running_flushers(), (STEADY_FLUSHERS, 1));
    assert_eq!(record.out(), 3);
    assert_eq!(record.sizes(), vec![1, 1, END_BATCH_MAX_ROWS]);

    gate.open();
    join_all_written(handles).await;
    let mut sizes = record.sizes();
    sizes.sort_unstable();
    assert_eq!(
        sizes,
        vec![1, 1, 70 - END_BATCH_MAX_ROWS, END_BATCH_MAX_ROWS]
    );
    assert_eq!(record.most_out(), 3);
}

#[tokio::test]
async fn a_surge_flusher_leaves_a_partial_batch_to_the_steady_flushers() {
    let gates = Arc::new(PerWriteGates::default());
    let record = Arc::new(WriteRecord::default());
    let writer = PerWriteGatedWriter {
        record: Arc::clone(&record),
        gates: Arc::clone(&gates),
    };
    let batcher = FinalizeBatcher::new(
        writer,
        NonZeroUsize::new(3).expect("3 flushers"),
        1_024,
        LockRegains::new(),
    );
    let mut handles = vec![
        submit_alone(&batcher, "a").await,
        submit_alone(&batcher, "b").await,
    ];
    handles.extend(submit_together(&batcher, &numbered_names("w", END_BATCH_MAX_ROWS + 10)).await);
    assert_eq!(record.sizes(), vec![1, 1, END_BATCH_MAX_ROWS]);

    gates.open(2);
    yield_turns().await;
    assert_eq!(record.sizes(), vec![1, 1, END_BATCH_MAX_ROWS]);

    gates.open(0);
    yield_turns().await;
    assert_eq!(record.sizes(), vec![1, 1, END_BATCH_MAX_ROWS, 10]);

    gates.open(1);
    gates.open(3);
    join_all_written(handles).await;
}

#[tokio::test]
async fn the_flusher_bound_holds_for_steady_and_surge_roles_together() {
    let gate = ScriptGate::shut();
    let (batcher, record) = gated_batcher(3, Arc::clone(&gate));
    let mut handles = vec![
        submit_alone(&batcher, "a").await,
        submit_alone(&batcher, "b").await,
    ];
    handles.extend(submit_together(&batcher, &numbered_names("w", 4 * END_BATCH_MAX_ROWS)).await);

    assert_eq!(record.out(), 3);
    gate.open();
    join_all_written(handles).await;
    assert_eq!(record.most_out(), 3);
}

#[tokio::test]
async fn close_drains_queued_rows_before_ending() {
    let gate = ScriptGate::shut();
    let (batcher, record) = gated_batcher(STEADY_FLUSHERS, Arc::clone(&gate));
    let mut handles = vec![
        submit_alone(&batcher, "a").await,
        submit_alone(&batcher, "b").await,
    ];
    handles.extend(submit_together(&batcher, &["c".to_owned(), "d".to_owned()]).await);

    let closer = batcher.clone();
    let closing = tokio::spawn(async move { closer.close(Duration::from_secs(5)).await });
    yield_turns().await;
    assert!(!closing.is_finished());

    gate.open();
    let report = tokio::time::timeout(Duration::from_secs(5), closing)
        .await
        .expect("close ends")
        .expect("no panic");
    assert_eq!(report, CloseReport::FlushersDrained);
    join_all_written(handles).await;
    assert_eq!(
        record.batches(),
        vec![
            vec![named_task("a")],
            vec![named_task("b")],
            vec![named_task("c"), named_task("d")],
        ]
    );
}

#[tokio::test]
async fn close_cancels_in_flight_flushers_and_marks_unsent_rows_closed_at_timeout() {
    let gate = ScriptGate::shut();
    let (batcher, _record) = gated_batcher(STEADY_FLUSHERS, Arc::clone(&gate));
    let mut handles = Vec::new();
    for name in ["a", "b", "c", "d"] {
        handles.push(submit_alone(&batcher, name).await);
    }

    let report = tokio::time::timeout(
        Duration::from_secs(5),
        batcher.close(Duration::from_millis(50)),
    )
    .await
    .expect("close ends at timeout");

    assert_eq!(
        report,
        CloseReport::FlushersCancelled {
            rows_in_flight: 2,
            rows_unsent: 2,
        }
    );
    for h in handles {
        let out = tokio::time::timeout(Duration::from_secs(5), h)
            .await
            .expect("answer arrives")
            .expect("no panic");
        assert_eq!(out, SubmitOutcome::Closed);
    }
}

#[test]
fn end_batch_write_error_retryability_follows_its_cause() {
    assert!(EndBatchWriteError::NotSent {
        transience: Transience::Transient,
        detail: "pool timeout".to_owned(),
        cause: FailureCause::Connection,
    }
    .is_retryable());
    assert!(!EndBatchWriteError::NotSent {
        transience: Transience::Permanent,
        detail: "pool closed".to_owned(),
        cause: FailureCause::Connection,
    }
    .is_retryable());
    assert!(EndBatchWriteError::Refused {
        transience: Transience::Transient,
        detail: "deadlock".to_owned(),
        sqlstate: Some("40P01".to_owned()),
        cause: FailureCause::Server(
            perennial_core_db::db::failure_cause::ServerErrorFacts::of_code(
                "40P01",
                "deadlock".to_owned(),
            )
        ),
    }
    .is_retryable());
    assert!(!EndBatchWriteError::Refused {
        transience: Transience::Permanent,
        detail: "check violation".to_owned(),
        sqlstate: Some("23514".to_owned()),
        cause: FailureCause::Server(
            perennial_core_db::db::failure_cause::ServerErrorFacts::of_code(
                "23514",
                "check violation".to_owned(),
            )
        ),
    }
    .is_retryable());
    assert!(EndBatchWriteError::OutcomeUnknown {
        detail: "lost reply".to_owned(),
        cause: FailureCause::Connection,
    }
    .is_retryable());
    assert!(EndBatchWriteError::CancelledAtDeadline.is_retryable());
    for (fault, retryable) in [
        (RowFault::ValueRefusedByCodec, true),
        (RowFault::ErrorCodeNotRegistered, false),
        (RowFault::ContentRefused, false),
    ] {
        let error = EndBatchWriteError::RowUnstorable {
            fault,
            detail: "refused".to_owned(),
        };
        assert_eq!(error.is_retryable(), retryable, "{fault:?}");
    }
    assert!(!EndBatchWriteError::Validation("duplicate id".to_owned()).is_retryable());
    assert!(!EndBatchWriteError::ContractBroken {
        subject: "task".to_owned(),
        cause: "wrong count".to_owned(),
    }
    .is_retryable());
}

/// The refusal of an end batch with the SQLSTATE `code`.
fn refused_with(code: &str, transience: Transience) -> EndBatchWriteError {
    EndBatchWriteError::Refused {
        transience,
        detail: "refused".to_owned(),
        sqlstate: Some(code.to_owned()),
        cause: FailureCause::Server(
            perennial_core_db::db::failure_cause::ServerErrorFacts::of_code(
                code,
                "refused".to_owned(),
            ),
        ),
    }
}

#[test]
fn the_same_send_of_a_batch_can_work_after_a_wait_in_the_server_or_a_conflict() {
    for (error, can_work) in [
        (EndBatchWriteError::CancelledAtDeadline, true),
        (refused_with("55P03", Transience::Transient), true),
        (refused_with("40P01", Transience::Transient), true),
        (refused_with("40001", Transience::Transient), true),
        (refused_with("40003", Transience::Transient), false),
        (refused_with("23505", Transience::Permanent), false),
        (
            EndBatchWriteError::NotSent {
                transience: Transience::Transient,
                detail: "pool timeout".to_owned(),
                cause: FailureCause::Connection,
            },
            false,
        ),
        (
            EndBatchWriteError::OutcomeUnknown {
                detail: "lost reply".to_owned(),
                cause: FailureCause::Connection,
            },
            false,
        ),
        (
            EndBatchWriteError::RowUnstorable {
                fault: RowFault::ContentRefused,
                detail: "refused".to_owned(),
            },
            false,
        ),
        (
            EndBatchWriteError::Validation("duplicate id".to_owned()),
            false,
        ),
        (
            EndBatchWriteError::ContractBroken {
                subject: "task".to_owned(),
                cause: "wrong count".to_owned(),
            },
            false,
        ),
    ] {
        assert_eq!(
            error.database_answered_and_same_send_can_work(),
            can_work,
            "{error:?}"
        );
    }
}

enum BadWriterMode {
    TooFew,
    TooMany,
    WrongTaskId,
}

struct BadAnswerWriter {
    mode: BadWriterMode,
}

impl EndBatchWriter for BadAnswerWriter {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        WorkDeadline::end_write(Duration::from_secs(5), span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        _deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        let now = Utc::now();
        let make_ok = || EndTaskRunItemOutcome::Applied {
            ended_at: now,
            next_attempt: None,
            retry_due_at: None,
            converted_to_result_too_large: false,
        };
        let results = match self.mode {
            BadWriterMode::TooFew => Vec::new(),
            BadWriterMode::TooMany => {
                let mut v: Vec<_> = batch
                    .items()
                    .iter()
                    .map(|item| (item.task_run_id, make_ok()))
                    .collect();
                v.push((mint_task_id().unwrap(), make_ok()));
                v
            }
            BadWriterMode::WrongTaskId => batch
                .items()
                .iter()
                .map(|_| (mint_task_id().unwrap(), make_ok()))
                .collect(),
        };
        Ok(EndTaskRunBatchOutcome {
            results,
            held: Vec::new(),
            emitted_notices: false,
            waited_for_replication: false,
        })
    }
}

#[tokio::test]
async fn a_result_batch_writer_returning_wrong_count_or_mismatched_task_id_is_refused_as_contract_broken(
) {
    for (mode, expected_fragment) in [
        (BadWriterMode::TooFew, "returned 0 answers, expected 1"),
        (BadWriterMode::TooMany, "returned 2 answers, expected 1"),
        (BadWriterMode::WrongTaskId, "instead of task"),
    ] {
        let batcher = FinalizeBatcher::new(
            BadAnswerWriter { mode },
            NonZeroUsize::new(1).expect("non-zero"),
            16,
            LockRegains::new(),
        );
        let task_id = mint_task_id().unwrap();
        let fence = AttemptFence::new(task_id, 1, 1, 1).unwrap();
        let item = EndTaskRunItem::worker_completed(fence, 1, None);
        let outcome = batcher
            .submit(
                item,
                Instant::now() + Duration::from_secs(5),
                RowBatching::Batchable,
            )
            .await;
        match outcome {
            SubmitOutcome::Failed {
                error: EndBatchWriteError::ContractBroken { subject, cause },
                item: returned,
                ..
            } => {
                assert_eq!(returned.task_run_id, task_id);
                assert!(subject.contains(&task_id.to_string()), "{subject}");
                assert!(cause.contains(expected_fragment), "{cause}");
            }
            other => panic!("expected ContractBroken failure, got {other:?}"),
        }
        let _ = batcher.close(Duration::from_secs(1)).await;
    }
}

#[derive(Clone)]
struct RecordingDeadlineWriter {
    beat_interval: Duration,
    bounds: Arc<Mutex<Vec<Duration>>>,
}

impl EndBatchWriter for RecordingDeadlineWriter {
    fn end_write_deadline(&self, span_left: Duration) -> WorkDeadline {
        WorkDeadline::end_write(self.beat_interval, span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        self.bounds.lock().unwrap().push(deadline.bound());
        let now = Utc::now();
        let results = batch
            .items()
            .iter()
            .map(|item| {
                (
                    item.task_run_id,
                    EndTaskRunItemOutcome::Applied {
                        ended_at: now,
                        next_attempt: None,
                        retry_due_at: None,
                        converted_to_result_too_large: false,
                    },
                )
            })
            .collect();
        Ok(EndTaskRunBatchOutcome {
            results,
            held: Vec::new(),
            emitted_notices: true,
            waited_for_replication: false,
        })
    }
}

#[tokio::test]
async fn send_deadline_is_bounded_by_beat_interval_and_span_left() {
    let beat_interval = Duration::from_secs(1);
    let bounds = Arc::new(Mutex::new(Vec::new()));
    let writer = RecordingDeadlineWriter {
        beat_interval,
        bounds: Arc::clone(&bounds),
    };
    let batcher = FinalizeBatcher::new(
        writer,
        NonZeroUsize::new(1).unwrap(),
        16,
        LockRegains::new(),
    );

    let f1 = AttemptFence::new(mint_task_id().unwrap(), 1, 1, 1).unwrap();
    let out1 = batcher
        .submit(
            EndTaskRunItem::worker_completed(f1, 1, None),
            Instant::now() + Duration::from_secs(25),
            RowBatching::Batchable,
        )
        .await;
    assert!(matches!(out1, SubmitOutcome::Written(_)), "{out1:?}");

    let f2 = AttemptFence::new(mint_task_id().unwrap(), 2, 1, 1).unwrap();
    let short_span = Duration::from_millis(200);
    let out2 = batcher
        .submit(
            EndTaskRunItem::worker_completed(f2, 1, None),
            Instant::now() + short_span,
            RowBatching::Batchable,
        )
        .await;
    assert!(matches!(out2, SubmitOutcome::Written(_)), "{out2:?}");

    let recorded = bounds.lock().unwrap().clone();
    assert_eq!(
        recorded.len(),
        2,
        "expected 2 recorded bounds, got {recorded:?}"
    );
    assert_eq!(
        recorded[0], beat_interval,
        "end send deadline must be bounded by beat_interval ({beat_interval:?}), got {:?}",
        recorded[0]
    );
    assert!(
        recorded[1] <= short_span,
        "end send deadline must shrink to span_left (<= {short_span:?}), got {:?}",
        recorded[1]
    );

    assert_eq!(
        batcher.close(Duration::from_secs(1)).await,
        CloseReport::FlushersDrained
    );
}
