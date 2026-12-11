//! Unit and PostgreSQL 18.2 integration tests for the unified 64-item
//! [`FinalizeBatcher`].

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use tokio::sync::Notify;

use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::terminalization::{
    EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry,
};
use crate::catalog::{BuiltInCode, RunEndKind, SeatEndCode};
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::history::identity::uuid7::mint_task_id;
use crate::core::lifecycle::AttemptFence;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;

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
                            dropped_oversized_error_data: false,
                        },
                    )
                })
                .collect();
            Ok(EndTaskRunBatchOutcome {
                results,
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
            item,
            Instant::now() - Duration::from_secs(1),
            RowBatching::Batchable,
        )
        .await;
    assert_eq!(
        out,
        SubmitOutcome::NotWritten(RowNotWritten::SpanEndedInQueue)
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

    // Fail the 2-item batch with CancelledAtDeadline -> both demote to AloneAfterDeadline!
    fail_flag.store(true, Ordering::SeqCst);
    gate.notify_one();
    let r1 = h1.await.unwrap();
    let r2 = h2.await.unwrap();
    assert!(matches!(
        r1,
        SubmitOutcome::Failed {
            error: EndBatchWriteError::CancelledAtDeadline,
            next_batching: RowBatching::AloneAfterDeadline,
            ..
        }
    ));
    assert!(matches!(
        r2,
        SubmitOutcome::Failed {
            error: EndBatchWriteError::CancelledAtDeadline,
            next_batching: RowBatching::AloneAfterDeadline,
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
            "INSERT INTO horsies.horsies_error_codes (error_code_id, code) \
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
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 3, worker_id = $2, \
                 claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now(), begun_at = horsies.horsies_now(), \
                 lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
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
        "UPDATE horsies.horsies_attempt_queue \
         SET state = 5, stop_cause = 3, \
             stop_requested_at = greatest(horsies.horsies_clock_timestamp(), begun_at) \
         WHERE task_run_id = $1",
    )
    .bind(cancel_id)
    .execute(&fx.pool)
    .await
    .unwrap();

    let writer_pool = Arc::new(crate::broker::pools::session_core_pool_for_test_url(
        fx.pool.url(),
        6,
    ));
    let writer = CoreEndBatchWriter::new(
        writer_pool,
        StatementLog::Off,
        None,
        EndBatchOptions::default(),
        crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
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
        "SELECT outcome FROM horsies.horsies_task_run_ends \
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
