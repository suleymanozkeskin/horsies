//! Exact encode counts for `end_task_run_batch` and `end_task_run`: each item
//! value is encoded once, and invalid batches are refused before a database
//! connection is checked out.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};

use super::tests::{seed_error_codes, send_and_begin};
use super::*;
use crate::core::history::identity::uuid7::mint_task_id;
use crate::test_support::task_send_fixture::TaskSendFixture;

/// A payload size large enough to distinguish value bytes from empty items.
const PAYLOAD_BYTES: usize = 64 * 1024;

/// A value codec that counts every encode call and every input byte encoded.
#[derive(Default)]
struct CountingCodec {
    encode_calls: AtomicUsize,
    encoded_bytes: AtomicUsize,
}

impl CountingCodec {
    fn encode_calls(&self) -> usize {
        self.encode_calls.load(Ordering::SeqCst)
    }

    fn encoded_bytes(&self) -> usize {
        self.encoded_bytes.load(Ordering::SeqCst)
    }
}

impl ValueCodec for CountingCodec {
    fn encode(&self, data: &[u8], _ctx: &CodecContext) -> Vec<u8> {
        self.encode_calls.fetch_add(1, Ordering::SeqCst);
        self.encoded_bytes.fetch_add(data.len(), Ordering::SeqCst);
        data.to_vec()
    }

    fn decode(&self, data: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
        Some(data.to_vec())
    }
}

/// Ending a mixed batch encodes each item value once, not twice.
#[tokio::test]
async fn end_task_run_batch_encodes_each_item_value_once() {
    let fx = TaskSendFixture::new().await;
    seed_error_codes(&fx).await;

    let fence_ok = send_and_begin(&fx, "ok", 1, None, None).await;
    let fence_empty = send_and_begin(&fx, "empty", 1, None, None).await;
    let fence_failed = send_and_begin(&fx, "failed", 1, None, None).await;

    let payload = vec![b'x'; PAYLOAD_BYTES];
    let items = [
        EndTaskRunItem::worker_completed(fence_ok, fx.period_14d_class, Some(payload.clone())),
        EndTaskRunItem::worker_completed(fence_empty, fx.period_14d_class, None),
        EndTaskRunItem::worker_failed(
            fence_failed,
            fx.period_14d_class,
            SeatEndCode::BodyEnded,
            None,
            "CUSTOM_TRANSIENT",
            Some("failed".to_owned()),
            Some(payload),
            None,
        ),
    ];

    let codec = CountingCodec::default();
    let ended = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        Some(&codec),
        &items,
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("the end batch commits");

    assert_eq!(ended.results.len(), 3);
    for (id, outcome) in &ended.results {
        assert!(
            matches!(outcome, EndTaskRunItemOutcome::Applied { .. }),
            "item {id} did not apply: {outcome:?}"
        );
    }
    assert_eq!(
        codec.encode_calls(),
        2,
        "a batch with two item values must call ValueCodec::encode twice"
    );
    assert_eq!(
        codec.encoded_bytes(),
        2 * PAYLOAD_BYTES,
        "each item value must be encoded once"
    );
}

/// Ending a single task run through `end_task_run` encodes its result once.
#[tokio::test]
async fn end_task_run_encodes_its_value_once() {
    let fx = TaskSendFixture::new().await;
    seed_error_codes(&fx).await;

    let fence = send_and_begin(&fx, "one", 1, None, None).await;
    let item = EndTaskRunItem::worker_completed(
        fence,
        fx.period_14d_class,
        Some(vec![b'y'; PAYLOAD_BYTES]),
    );

    let codec = CountingCodec::default();
    let outcome = end_task_run(
        &fx.core,
        StatementLog::Off,
        Some(&codec),
        &item,
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("the single end commits");

    assert!(
        matches!(outcome, EndTaskRunItemOutcome::Applied { .. }),
        "the item did not apply: {outcome:?}"
    );
    assert_eq!(codec.encode_calls(), 1, "one result must encode once");
    assert_eq!(
        codec.encoded_bytes(),
        PAYLOAD_BYTES,
        "one result must encode its bytes once"
    );
}

/// An oversized batch is refused before encoding any item or touching the
/// database.
#[tokio::test]
async fn oversized_end_batch_refuses_before_touching_the_database() {
    let fx = TaskSendFixture::new().await;
    let codec = CountingCodec::default();

    let mut over_limit = Vec::with_capacity(END_BATCH_MAXIMUM + 1);
    for _ in 0..=END_BATCH_MAXIMUM {
        let fence = AttemptFence::new(mint_task_id().unwrap(), 1, 1, 1).unwrap();
        over_limit.push(EndTaskRunItem::worker_completed(
            fence,
            fx.period_14d_class,
            Some(vec![b'z'; 64]),
        ));
    }
    let before = fx.core.statements_sent();
    let refused = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        Some(&codec),
        &over_limit,
        EndBatchOptions::default(),
        None,
    )
    .await;
    assert!(matches!(
        refused,
        Err(TerminalizationError::BatchTooLarge {
            actual: 65,
            maximum: 64
        })
    ));
    assert_eq!(
        fx.core.statements_sent() - before,
        0,
        "an oversized batch must not touch the database"
    );
    assert_eq!(
        codec.encode_calls(),
        0,
        "an oversized batch must fail before encoding any item"
    );
}

/// A batch with duplicate task run ids is refused before touching the
/// database.
#[tokio::test]
async fn duplicate_end_batch_refuses_before_touching_the_database() {
    let fx = TaskSendFixture::new().await;
    let codec = CountingCodec::default();
    let dup_id = mint_task_id().unwrap();
    let fence = AttemptFence::new(dup_id, 1, 1, 1).unwrap();
    let duplicates = [
        EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(vec![b'a'; 64])),
        EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(vec![b'b'; 64])),
    ];
    let before = fx.core.statements_sent();
    let refused = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        Some(&codec),
        &duplicates,
        EndBatchOptions::default(),
        None,
    )
    .await;
    assert!(matches!(
        refused,
        Err(TerminalizationError::DuplicateTaskRunId { task_run_id }) if task_run_id == dup_id
    ));
    assert_eq!(
        fx.core.statements_sent() - before,
        0,
        "a batch with duplicate task run ids must not touch the database"
    );
}
