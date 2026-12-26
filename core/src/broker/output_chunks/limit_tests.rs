//! The output limit of a task: which chunk is the last one, and where the end marker stands.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroU64;

use super::tests::send_and_begin;
use super::*;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;

/// Appends `data` to the output of the attempt of `fence` under `limit`.
async fn append(
    fx: &TaskSendFixture,
    fence: AttemptFence,
    data: &[u8],
    limit: OutputLimit,
) -> AppendOutputOutcome {
    let request = AppendOutputChunkRequest {
        fence,
        retention_class_id: fx.period_14d_class,
        data: data.to_vec(),
        codec_root: CodecRoot::task_run(fence.task_run_id),
        limit,
    };
    append_output_chunk(&fx.core, StatementLog::Off, &request, None)
        .await
        .expect("the append answers")
}

/// The rows of the output of a run: number, kind, stored bytes of the chunk and the total.
async fn rows(fx: &TaskSendFixture, run: Uuid) -> Vec<(i32, i16, Option<i32>, i64)> {
    sql::query_as(
        "SELECT seq, kind, octet_length(data), bytes_through \
         FROM horsies.horsies_task_run_output WHERE task_run_id = $1 ORDER BY seq",
    )
    .bind(run)
    .fetch_all(&fx.pool)
    .await
    .expect("read the output rows")
}

/// A limit in stored bytes.
fn bytes(limit: u64) -> OutputLimit {
    OutputLimit::AtMost(NonZeroU64::new(limit).expect("a limit above zero"))
}

/// Two chunks of 6 bytes, each with its codec header byte and its row, fill the limit exactly. The
/// third one is not stored: the end marker has its number, and nothing follows the marker.
#[tokio::test]
async fn the_chunk_that_would_pass_the_limit_is_replaced_by_the_end_marker() {
    let fx = TaskSendFixture::new().await;
    let (run, fence) = send_and_begin(&fx, "out-limit").await;
    let limit = bytes(2 * (7 + OUTPUT_CHUNK_ROW_BYTES));

    for seq in 1..=2 {
        let stored = append(&fx, fence, b"chunk!", limit).await;
        assert!(
            matches!(stored, AppendOutputOutcome::Appended { seq: got, .. } if got == seq),
            "{stored:?}"
        );
    }
    let cut = append(&fx, fence, b"!", limit).await;
    assert_eq!(cut, AppendOutputOutcome::CutHere { seq: 3 });
    let after = append(&fx, fence, b"!", OutputLimit::Unlimited).await;
    assert_eq!(after, AppendOutputOutcome::OutputEnded);

    assert_eq!(
        rows(&fx, run).await,
        [(1, 1, Some(7), 7), (2, 1, Some(7), 14), (3, 2, None, 14)]
    );
}

/// Each chunk counts its row, so many small chunks reach the limit as a large one does.
#[tokio::test]
async fn small_chunks_reach_the_limit_by_their_rows() {
    let fx = TaskSendFixture::new().await;
    let (_run, fence) = send_and_begin(&fx, "out-small").await;
    let limit = bytes(1_000);
    let mut stored = 0;
    while matches!(
        append(&fx, fence, b"a", limit).await,
        AppendOutputOutcome::Appended { .. }
    ) {
        stored += 1;
    }
    // each chunk: 1 byte, 1 codec header byte and its row
    assert_eq!(stored, 1_000 / (2 + OUTPUT_CHUNK_ROW_BYTES));
}

/// With no limit the end marker takes the last number of the column, so no write fails there.
#[tokio::test]
async fn an_output_with_no_limit_is_cut_before_the_chunk_number_runs_out() {
    let fx = TaskSendFixture::new().await;
    let (run, fence) = send_and_begin(&fx, "out-last").await;
    let first = append(&fx, fence, b"a", OutputLimit::Unlimited).await;
    assert!(matches!(
        first,
        AppendOutputOutcome::Appended { seq: 1, .. }
    ));
    let _moved =
        sql::query("UPDATE horsies.horsies_task_run_output SET seq = $2 WHERE task_run_id = $1")
            .bind(run)
            .bind(i32::MAX - 2)
            .execute(&fx.pool)
            .await
            .expect("move the first chunk near the last number");

    let last = append(&fx, fence, b"b", OutputLimit::Unlimited).await;
    assert!(
        matches!(last, AppendOutputOutcome::Appended { seq, .. } if seq == i32::MAX - 1),
        "{last:?}"
    );
    let cut = append(&fx, fence, b"c", OutputLimit::Unlimited).await;
    assert_eq!(cut, AppendOutputOutcome::CutHere { seq: i32::MAX });
    let after = append(&fx, fence, b"d", OutputLimit::Unlimited).await;
    assert_eq!(after, AppendOutputOutcome::OutputEnded);
}

/// Writes at the same time cannot pass the limit: one of them writes the marker, and it is the last row.
#[tokio::test]
async fn writes_at_once_leave_one_end_marker_as_the_last_row() {
    let fx = TaskSendFixture::new().await;
    let (run, fence) = send_and_begin(&fx, "out-at-once").await;
    let limit = bytes(3 * (2 + OUTPUT_CHUNK_ROW_BYTES));
    let writes = (0..8).map(|_| append(&fx, fence, b"a", limit));
    let outcomes = futures::future::join_all(writes).await;
    let cuts = outcomes
        .iter()
        .filter(|outcome| matches!(outcome, AppendOutputOutcome::CutHere { .. }))
        .count();
    assert_eq!(cuts, 1, "{outcomes:?}");
    let kinds: Vec<i16> = rows(&fx, run).await.into_iter().map(|row| row.1).collect();
    assert_eq!(kinds, [1, 1, 1, 2]);
}

/// The list names each attempt whose output was cut, with the number of its last stored chunk. An output that goes on
/// is not in it, and neither is an attempt with no output.
#[tokio::test]
async fn the_cut_outputs_of_a_run_are_listed_with_their_last_chunk() {
    use super::cut_outputs::{list_cut_outputs, CutOutput, CutOutputList};

    let fx = TaskSendFixture::new().await;
    let (run, fence) = send_and_begin(&fx, "out-cut-list").await;
    let class = fx.period_14d_class;
    let listed = || list_cut_outputs(&fx.core, StatementLog::Off, run, class, 3);

    let none = listed().await.expect("no output yet");
    assert_eq!(none, CutOutputList::Listed(Vec::new()));
    let limit = bytes(7 + OUTPUT_CHUNK_ROW_BYTES);
    let _ = append(&fx, fence, b"chunk!", limit).await;
    let open = listed().await.expect("an output that goes on");
    assert_eq!(open, CutOutputList::Listed(Vec::new()));

    let _ = append(&fx, fence, b"!", limit).await;
    let cut = listed().await.expect("a cut output");
    let expected = CutOutput {
        attempt: 1,
        last_chunk: 1,
    };
    assert_eq!(cut, CutOutputList::Listed(vec![expected]));
}
