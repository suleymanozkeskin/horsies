//! Per-attempt write facade for running and finishing task attempts.
//!
//! All terminal ends and retries delegate exclusively to
//! [`crate::broker::terminalization::end_task_run`] (`horsies_end_task_run`,
//! the sole SQL writer to `horsies_task_run_ends` and
//! `horsies_task_run_superseded_attempts`). Claim releases delegate to
//! [`crate::broker::claims::release_attempt`]. Running-attempt side-writes
//! delegate to [`crate::broker::output_chunks`] and
//! [`crate::broker::published_values`].

use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use crate::broker::claims::{release_attempt, ReleaseAttemptOutcome};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::error::BrokerError;
use crate::broker::output_chunks::{
    append_output_chunk, append_output_end_marker, AppendOutputChunkRequest,
    AppendOutputEndRequest, AppendOutputOutcome, OutputChunkError,
};
use crate::broker::pools::OpenPools;
use crate::broker::published_values::{
    publish_task_value, PublishTaskValueOutcome, PublishTaskValueRequest, PublishedValueError,
};
use crate::broker::terminalization::{
    end_task_run, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry,
    TerminalizationError,
};
use crate::catalog::SeatEndCode;
use crate::core::lifecycle::{AttemptFence, ExitFacts};
use crate::core::value_codec::ValueCodec;
use crate::db::CorePool;

/// Where a retried task attempt executes next.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RetryPlacement {
    /// Keep the task's current claim route.
    SameClass,
    /// Move the next attempt onto the queue's `ISOLATED` route (solo probation).
    Isolated,
}

impl RetryPlacement {
    /// Whether this placement requires the queue's `ISOLATED` execution route.
    pub const fn is_isolated(self) -> bool {
        matches!(self, Self::Isolated)
    }
}

/// Request to finish a running attempt as succeeded (`RunEndKind::Completed`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinishAttemptSuccess {
    pub fence: AttemptFence,
    pub retention_class_id: i16,
    pub result: Option<Vec<u8>>,
    pub key_digest: Option<Uuid>,
    pub codec_root: Option<Uuid>,
}

/// Request to finish a running attempt as failed or retryable (`RunEndKind::Failed`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinishAttemptFailure {
    pub fence: AttemptFence,
    pub retention_class_id: i16,
    pub seat_end: SeatEndCode,
    pub exit_facts: Option<ExitFacts>,
    pub error_code: String,
    pub error_message: Option<String>,
    pub error_data: Option<Vec<u8>>,
    pub retry: Option<EndTaskRunRetry>,
    pub key_digest: Option<Uuid>,
    pub codec_root: Option<Uuid>,
}

/// Finishes one running attempt as succeeded via `horsies_end_task_run`.
pub async fn finish_attempt_success(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    request: &FinishAttemptSuccess,
    options: EndBatchOptions,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<EndTaskRunItemOutcome, TerminalizationError> {
    let item = EndTaskRunItem::worker_completed(
        request.fence,
        request.retention_class_id,
        request.result.clone(),
    )
    .with_key_digest(request.key_digest)
    .with_codec_root(request.codec_root);

    end_task_run(pool, log, codec, &item, options, notice_pump).await
}

/// Finishes one running attempt as failed or schedules its next retry via
/// `horsies_end_task_run`.
pub async fn finish_attempt_failure(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    request: &FinishAttemptFailure,
    options: EndBatchOptions,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<EndTaskRunItemOutcome, TerminalizationError> {
    let item = EndTaskRunItem::worker_failed(
        request.fence,
        request.retention_class_id,
        request.seat_end,
        request.exit_facts,
        request.error_code.clone(),
        request.error_message.clone(),
        request.error_data.clone(),
        request.retry,
    )
    .with_key_digest(request.key_digest)
    .with_codec_root(request.codec_root);

    end_task_run(pool, log, codec, &item, options, notice_pump).await
}

/// Releases one claimed-not-begun (`state = 2`) attempt back to waiting
/// (`state = 1`) via `horsies_release_attempt`.
pub async fn release_claimed_attempt(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    worker_id: i32,
    claim_generation: i64,
    delay: Option<Duration>,
    drain: NoticeDrain<'_>,
) -> Result<ReleaseAttemptOutcome, BrokerError> {
    release_attempt(
        pool,
        log,
        task_run_id,
        worker_id,
        claim_generation,
        delay,
        drain,
    )
    .await
}

/// Appends one live output chunk for a running attempt (`horsies_task_run_output`).
pub async fn write_attempt_output_chunk(
    pool: &CorePool,
    log: StatementLog,
    request: &AppendOutputChunkRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<AppendOutputOutcome, OutputChunkError> {
    append_output_chunk(pool, log, request, codec).await
}

/// Appends the end-of-output marker for a running attempt (`horsies_task_run_output`).
pub async fn write_attempt_output_end(
    pool: &CorePool,
    log: StatementLog,
    request: &AppendOutputEndRequest,
) -> Result<AppendOutputOutcome, OutputChunkError> {
    append_output_end_marker(pool, log, request).await
}

/// Publishes one named value for a running attempt (`horsies_task_run_published_values`).
pub async fn write_attempt_published_value(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    request: &PublishTaskValueRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<PublishTaskValueOutcome, PublishedValueError> {
    publish_task_value(pool, log, drain, request, codec).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
    use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;

    #[tokio::test]
    async fn attempt_writes_facade_completes_retries_and_releases() {
        let fx = TaskSendFixture::new().await;
        sql::query(
            "INSERT INTO horsies.horsies_error_codes (error_code_id, code) \
             VALUES (2501, 'CUSTOM_RETRYABLE') ON CONFLICT (code) DO NOTHING",
        )
        .execute(&fx.pool)
        .await
        .unwrap();

        let cfg = PrepareSendConfig::default();

        // 1. Claimed-not-begun release -> state = 1.
        let mut item_rel = TaskSendItem::new("plain_task", fx.period_14d_class, b"rel".to_vec());
        item_rel.max_attempts = 2;
        let rel_id = match send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_task_send(&item_rel, &cfg).unwrap(),
            SendMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("unexpected {other:?}"),
        };

        let rel_gen: i64 = sql::query_scalar(
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 2, worker_id = $2, \
                 claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now(), \
                 lease_until = horsies.horsies_now() + interval '30 seconds', \
                 claims = 1 \
             WHERE task_run_id = $1 RETURNING claim_generation",
        )
        .bind(rel_id)
        .bind(fx.ids.worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        let rel_out = release_claimed_attempt(
            &fx.core,
            StatementLog::Off,
            rel_id,
            fx.ids.worker_id,
            rel_gen,
            None,
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .unwrap();
        assert_eq!(rel_out, ReleaseAttemptOutcome::Released);

        // 2. Begun failure with retry -> attempt 2 waiting, then attempt 2 completes.
        let mut item_ok = TaskSendItem::new("plain_task", fx.period_14d_class, b"run".to_vec());
        item_ok.max_attempts = 3;
        let run_id = match send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_task_send(&item_ok, &cfg).unwrap(),
            SendMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("unexpected {other:?}"),
        };

        let gen1: i64 = sql::query_scalar(
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 3, worker_id = $2, \
                 claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now(), begun_at = horsies.horsies_now(), \
                 lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1 RETURNING claim_generation",
        )
        .bind(run_id)
        .bind(fx.ids.worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        let fence1 = AttemptFence::new(run_id, gen1, fx.ids.worker_id, 1).unwrap();

        let fail_out = finish_attempt_failure(
            &fx.core,
            StatementLog::Off,
            None,
            &FinishAttemptFailure {
                fence: fence1,
                retention_class_id: fx.period_14d_class,
                seat_end: SeatEndCode::BodyEnded,
                exit_facts: None,
                error_code: "CUSTOM_RETRYABLE".to_owned(),
                error_message: Some("try again".to_owned()),
                error_data: None,
                retry: Some(EndTaskRunRetry {
                    delay: Duration::from_secs(1),
                    retry_route_id: None,
                    next_suspect_count: None,
                }),
                key_digest: None,
                codec_root: None,
            },
            EndBatchOptions::default(),
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            fail_out,
            EndTaskRunItemOutcome::Applied {
                next_attempt: Some(2),
                ..
            }
        ));

        let gen2: i64 = sql::query_scalar(
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 3, worker_id = $2, \
                 claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now(), begun_at = horsies.horsies_now(), \
                 lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1 AND attempt = 2 RETURNING claim_generation",
        )
        .bind(run_id)
        .bind(fx.ids.worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        let fence2 = AttemptFence::new(run_id, gen2, fx.ids.worker_id, 2).unwrap();

        let ok_out = finish_attempt_success(
            &fx.core,
            StatementLog::Off,
            None,
            &FinishAttemptSuccess {
                fence: fence2,
                retention_class_id: fx.period_14d_class,
                result: Some(b"done".to_vec()),
                key_digest: None,
                codec_root: None,
            },
            EndBatchOptions::default(),
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            ok_out,
            EndTaskRunItemOutcome::Applied {
                next_attempt: None,
                ..
            }
        ));
    }
}
