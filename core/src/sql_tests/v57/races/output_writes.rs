//! Races of a live output write of a running attempt against the end of the
//! attempt and against a stop request. The write locks the attempt's entry
//! `FOR KEY SHARE` in the statement that inserts its chunk:
//!
//! - an end deletes the entry, so it waits for a write in flight, and a write
//!   that waits for an end in flight finds no entry and writes nothing: a
//!   reader that sees the end sees every chunk. So does the end of an attempt
//!   that a retry follows: the entry of the next attempt is a new row;
//! - a stop request changes no key column of the entry, so it does not wait
//!   for a write in flight, and the body may still write after it.
//!
//! A session's uncommitted chunk row of the same key stands in as the gate
//! that holds the write after its entry lock.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{finishes_without_waiting, wait_until_blocked_by, Holder, LockWait};
use super::support::{checkout_statement, pid_in};
use super::task_support::{entry_state, plain_item, sent, take_entry};
use perennial_core_db::db::IsolationLevel;
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::output_chunks::{
    append_output_chunk, read_output_chunks, AppendOutputChunkRequest, AppendOutputOutcome,
    ReadOutputChunksRequest, ReadOutputOutcome,
};
use perennial_core_store::broker::task_run_cancel::test_cancels::cancel_of;
use perennial_core_store::broker::task_run_cancel::{
    cancel_task_run, CancelScope, CancelTaskRunCause, CancelTaskRunOutcome,
};
use perennial_core_store::broker::terminalization::{
    end_task_run, end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome,
    EndTaskRunRetry,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// A begun first attempt of a new plain task run.
async fn begun_attempt(fx: &TaskSendFixture, observer: &Client) -> AttemptFence {
    let (task_run, _limit) = sent(fx, &plain_item(fx, "output")).await;
    take_entry(fx, observer, task_run, 3).await
}

/// Writes the text of `seq` as the next chunk of the attempt of `fence`.
async fn write(fx: &TaskSendFixture, fence: AttemptFence, seq: i32) -> AppendOutputOutcome {
    let request = AppendOutputChunkRequest {
        fence,
        retention_class_id: fx.period_14d_class,
        data: seq.to_string().into_bytes(),
        codec_root: perennial_core_model::core::value_codec::CodecRoot::task_run(fence.task_run_id),
        limit: perennial_core_model::core::task::OutputLimit::Unlimited,
    };
    append_output_chunk(&fx.core, StatementLog::Off, &request, None)
        .await
        .expect("the write")
}

/// The chunk numbers after `after` of the first attempt of `task_run`, and
/// whether the attempt has ended, in one snapshot.
async fn read_after(fx: &TaskSendFixture, task_run: Uuid, after: i32) -> (Vec<i32>, bool) {
    let request = ReadOutputChunksRequest::new(task_run, fx.period_14d_class, 1, after);
    match read_output_chunks(&fx.core, StatementLog::Off, &request, None)
        .await
        .expect("the read")
    {
        ReadOutputOutcome::Chunks {
            chunks,
            attempt_ended,
            ..
        } => (
            chunks.iter().map(|chunk| chunk.seq).collect(),
            attempt_ended,
        ),
        other @ ReadOutputOutcome::MissingLeaf { .. } => panic!("got {other:?}"),
    }
}

/// A session that holds an uncommitted chunk row of key `seq` of the first
/// attempt of `task_run`: a write of that chunk waits for it after it locked
/// the entry.
async fn gate_on_chunk(fx: &TaskSendFixture, task_run: Uuid, seq: i32) -> Holder {
    let gate = Holder::connect(fx.pool.url()).await;
    gate.begin().await;
    let bytes_through = i64::from(seq);
    let written = gate
        .execute(
            "INSERT INTO perennial.perennial_task_run_output \
             (task_run_id, written_at, bytes_through, seq, attempt, retention_class_id, kind, data) \
             VALUES ($1, perennial.perennial_now(), $2, $3, 1, $4, 1, '\\x0030')",
            &[&task_run, &bytes_through, &seq, &fx.period_14d_class],
        )
        .await;
    assert_eq!(written, 1);
    gate
}

fn appended(outcome: &AppendOutputOutcome, seq: i32) -> bool {
    matches!(outcome, AppendOutputOutcome::Appended { seq: written, .. } if *written == seq)
}

/// Ends the attempt of `fence` with `end` while a write of its chunk 2 is in
/// flight: the end waits for the write and commits after it, and a reader of
/// the end sees both chunks.
async fn assert_the_end_waits_for_a_write(
    fx: &TaskSendFixture,
    fence: AttemptFence,
    end: &EndTaskRunItem,
) {
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let task_run = fence.task_run_id;
    assert!(appended(&write(fx, fence, 1).await, 1));
    let gate = gate_on_chunk(fx, task_run, 2).await;
    let (second, (during, ended)) = tokio::join!(write(fx, fence, 2), async {
        let writer = wait_until_blocked_by(&observer, gate.pid(), LockWait::Row).await;
        let during = read_after(fx, task_run, 0).await;
        let (ended, ()) = tokio::join!(
            end_task_run(
                &fx.core,
                StatementLog::Off,
                None,
                end,
                EndBatchOptions::default(),
                None
            ),
            async {
                let _end_waits = wait_until_blocked_by(&observer, writer, LockWait::Row).await;
                gate.rollback().await;
            }
        );
        (during, ended)
    });
    assert_eq!(
        during,
        (vec![1], false),
        "no part of the open write is seen"
    );
    assert!(appended(&second, 2), "got {second:?}");
    assert!(
        matches!(ended, Ok(EndTaskRunItemOutcome::Applied { .. })),
        "got {ended:?}"
    );
    assert_eq!(read_after(fx, task_run, 2).await, (vec![], true));
    assert_eq!(read_after(fx, task_run, 0).await, (vec![1, 2], true));
}

#[tokio::test]
async fn an_end_that_waits_for_a_write_in_flight_ends_after_it_and_a_reader_of_the_end_sees_every_chunk(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let fence = begun_attempt(&fx, &observer).await;
    let end = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(b"{}".to_vec()));
    assert_the_end_waits_for_a_write(&fx, fence, &end).await;
}

#[tokio::test]
async fn the_end_of_an_attempt_that_a_retry_follows_waits_for_a_write_in_flight() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let mut item = plain_item(&fx, "output");
    item.max_attempts = 2;
    let (task_run, _limit) = sent(&fx, &item).await;
    let fence = take_entry(&fx, &observer, task_run, 3).await;
    let end = EndTaskRunItem::worker_failed(
        fence,
        fx.period_14d_class,
        SeatEndCode::BodyEnded,
        None,
        "DECLARED_FAILURE",
        None,
        None,
        Some(EndTaskRunRetry {
            delay: std::time::Duration::ZERO,
            retry_route_id: None,
            next_suspect_count: None,
        }),
    );
    assert_the_end_waits_for_a_write(&fx, fence, &end).await;
    assert_eq!(
        entry_state(&observer, task_run).await,
        Some(1),
        "the next attempt waits"
    );
}

#[tokio::test]
async fn a_write_that_waits_for_an_end_in_flight_finds_no_running_attempt_and_writes_nothing() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let fence = begun_attempt(&fx, &observer).await;
    let end = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(b"{}".to_vec()));
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let ender = pid_in(&mut tx, deadline).await;
    let _written = end_task_run_batch_in_tx(
        &mut tx,
        StatementLog::Off,
        None,
        std::slice::from_ref(&end),
        EndBatchOptions::default(),
        deadline,
    )
    .await
    .expect("the end");
    let (late, ()) = tokio::join!(write(&fx, fence, 1), async {
        let _write_waits = wait_until_blocked_by(&observer, ender, LockWait::Row).await;
        tx.commit(deadline).await.expect("commit the end");
    });
    assert_eq!(late, AppendOutputOutcome::AttemptNotRunning);
    assert_eq!(read_after(&fx, fence.task_run_id, 0).await, (vec![], true));
}

#[tokio::test]
async fn a_stop_request_does_not_wait_for_a_write_in_flight_and_the_body_writes_after_it() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let fence = begun_attempt(&fx, &observer).await;
    let task_run = fence.task_run_id;
    let gate = gate_on_chunk(&fx, task_run, 1).await;
    let stop = cancel_of(
        task_run,
        Some(fx.period_14d_class),
        CancelTaskRunCause::Operator,
        CancelScope::StopIfRunning,
    );
    let (first, stopped) = tokio::join!(write(&fx, fence, 1), async {
        let _writer = wait_until_blocked_by(&observer, gate.pid(), LockWait::Row).await;
        let stopped = finishes_without_waiting(
            "the stop request",
            cancel_task_run(&fx.core, StatementLog::Off, &stop, None),
        )
        .await;
        gate.rollback().await;
        stopped
    });
    assert!(
        matches!(stopped, Ok(CancelTaskRunOutcome::CancelRequested { .. })),
        "got {stopped:?}"
    );
    assert!(appended(&first, 1), "got {first:?}");
    assert_eq!(entry_state(&observer, task_run).await, Some(5));
    assert!(
        appended(&write(&fx, fence, 2).await, 2),
        "a body that a stop request reached may still write"
    );
}

/// Two writes at once both take the number after the last chunk. The later one
/// waits for the other's commit and takes the number after it: both are kept.
#[tokio::test]
async fn a_write_that_meets_another_write_of_its_number_takes_the_next_number() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let fence = begun_attempt(&fx, &observer).await;
    let task_run = fence.task_run_id;
    let gate = gate_on_chunk(&fx, task_run, 1).await;
    let (later, ()) = tokio::join!(write(&fx, fence, 2), async {
        let _writer = wait_until_blocked_by(&observer, gate.pid(), LockWait::Row).await;
        gate.commit().await;
    });
    assert!(appended(&later, 2), "got {later:?}");
    assert_eq!(read_after(&fx, task_run, 0).await, (vec![1, 2], false));
}
