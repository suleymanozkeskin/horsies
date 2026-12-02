//! The byte cap of a fused batch against the payload limit of its pooled
//! connection, on the test database: the statement of a batch encodes the
//! bytes that `statement::encoded_statement_bytes` counts, as the payload
//! meter of the connection counts them, so a batch within the cap keeps its
//! connection; a row above the cap, written alone, closes it.
//!
//! The rows name tasks that do not exist: the statement answers each with
//! `TaskAbsent`, and its parameters are encoded and sent all the same.

use uuid::Uuid;

use super::statement::{complete_plain_successes, encoded_row_bytes, encoded_statement_bytes};
use super::{PlainSuccess, SuccessBatch, FUSED_BATCH_MAX_BYTES};
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::core_pool_for_test_url;
use crate::core::config::ByteSize;
use crate::core::lifecycle::{AttemptPlacement, SlotWait, TerminalizationOutcome};
use crate::db::CorePool;

/// 128 KiB: the envelope of 64 rows that sum to the cap.
const KIB_128: usize = 131_072;

/// 1 MiB: the envelope of 8 rows that sum to the cap.
const MIB: usize = 1_048_576;

/// The claim generation of every test row.
fn claimed_at() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp(1_790_000_000, 0).expect("a valid instant")
}

/// A row of an absent task whose envelope is `envelope` bytes long, with a
/// placement (`PLACED` with a slot wait) or none (`NOT_OBSERVED`).
fn row_of(envelope: usize, placement: AttemptPlacement) -> PlainSuccess {
    PlainSuccess {
        task_id: Uuid::new_v4(),
        claimed_at: claimed_at(),
        result_json: "x".repeat(envelope).into(),
        placement,
    }
}

fn placed() -> AttemptPlacement {
    let read_at = tokio::time::Instant::now();
    AttemptPlacement::Placed {
        slot_wait: SlotWait::between(read_at, read_at + std::time::Duration::from_micros(250)),
    }
}

/// What the statement of `rows` encodes, by the count of the batcher.
fn encoded(rows: &[PlainSuccess]) -> u64 {
    let rows_bytes = rows
        .iter()
        .map(|row| encoded_row_bytes(row).size_bytes())
        .sum::<u64>();
    encoded_statement_bytes(ByteSize::from_bytes(rows_bytes)).size_bytes()
}

/// Writes `rows` in one statement on `core` for a worker whose id is the
/// text of a UUID, as the id of a worker, and checks that every row is
/// answered `TaskAbsent`.
async fn write(core: &CorePool, rows: Vec<PlainSuccess>) {
    let count = rows.len();
    let batch = SuccessBatch::new(rows).expect("a test batch inside its row bound");
    let worker_id = Uuid::new_v4().to_string();
    let outcomes = complete_plain_successes(
        core,
        StatementLog::Off,
        &worker_id,
        &batch,
        core.end_write_deadline(),
    )
    .await
    .expect("the batch statement answers every row")
    .into_outcomes();
    assert_eq!(outcomes.len(), count);
    assert!(
        outcomes
            .iter()
            .all(|outcome| matches!(outcome, TerminalizationOutcome::TaskAbsent { .. })),
        "{outcomes:?}",
    );
}

/// The rows of `placements` whose statement encodes exactly the cap plus
/// `extra` bytes: each row gets an equal share of what the cap leaves beside
/// the framing of the statement, less the framing of its own row; the first
/// row takes the remainder and `extra`.
fn rows_at_the_cap(placements: &[AttemptPlacement], extra: u64) -> Vec<PlainSuccess> {
    let count = u64::try_from(placements.len()).expect("fits u64");
    let left = FUSED_BATCH_MAX_BYTES.size_bytes() - encoded(&[]);
    let each = left / count;
    placements
        .iter()
        .enumerate()
        .map(|(index, placement)| {
            let share = match index {
                0 => each + left % count + extra,
                _ => each,
            };
            let framing = encoded_row_bytes(&row_of(0, *placement)).size_bytes();
            row_of(
                usize::try_from(share - framing).expect("an envelope fits usize"),
                *placement,
            )
        })
        .collect()
}

/// A batch whose statement encodes exactly the cap, by the count of the
/// batcher, keeps its connection; the same batch with one byte more closes
/// it. So the payload meter of the connection counts the bytes that the
/// batcher counts, for both placements.
#[tokio::test]
async fn a_batch_that_encodes_the_cap_keeps_its_connection_and_one_byte_more_closes_it() {
    let pool = crate::test_support::migrated_pool().await;
    let core = core_pool_for_test_url(pool.url());
    let placements = [
        placed(),
        AttemptPlacement::NotObserved,
        placed(),
        AttemptPlacement::NotObserved,
    ];

    let at_cap = rows_at_the_cap(&placements, 0);
    assert_eq!(encoded(&at_cap), FUSED_BATCH_MAX_BYTES.size_bytes());
    write(&core, at_cap).await;
    assert_eq!(core.oversized_evictions(), 0, "a batch of exactly the cap");

    let above = rows_at_the_cap(&placements, 1);
    assert_eq!(encoded(&above), FUSED_BATCH_MAX_BYTES.size_bytes() + 1);
    write(&core, above).await;
    assert_eq!(core.oversized_evictions(), 1, "one byte above the cap");
    core.close();
}

/// 64 rows of 128 KiB and 8 rows of 1 MiB: the take writes 63 and 7 of them
/// in one statement and the last row in the next
/// (`the_take_writes_full_batches_within_the_cap`), and those statements
/// keep their connection. In one statement, the 64 and the 8 rows encode
/// above the cap with their ids and framing.
#[tokio::test]
async fn the_batches_of_128_kib_and_1_mib_results_keep_their_connection() {
    let pool = crate::test_support::migrated_pool().await;
    let core = core_pool_for_test_url(pool.url());
    for (envelope, batched, all) in [(KIB_128, 63, 64), (MIB, 7, 8)] {
        let rows: Vec<PlainSuccess> = (0..batched).map(|_| row_of(envelope, placed())).collect();
        assert!(encoded(&rows) <= FUSED_BATCH_MAX_BYTES.size_bytes());
        write(&core, rows).await;
        write(&core, vec![row_of(envelope, placed())]).await;
        assert_eq!(
            core.oversized_evictions(),
            0,
            "{batched} rows of {envelope} bytes"
        );

        let together: Vec<PlainSuccess> = (0..all).map(|_| row_of(envelope, placed())).collect();
        assert!(encoded(&together) > FUSED_BATCH_MAX_BYTES.size_bytes());
    }
    core.close();
}

/// A result above the cap is written alone
/// (`a_first_row_above_the_byte_cap_is_taken_alone`), and its statement
/// closes its connection.
#[tokio::test]
async fn a_result_above_the_cap_written_alone_closes_its_connection() {
    let pool = crate::test_support::migrated_pool().await;
    let core = core_pool_for_test_url(pool.url());
    let envelope = usize::try_from(FUSED_BATCH_MAX_BYTES.size_bytes()).expect("fits usize") + 1;
    write(&core, vec![row_of(envelope, placed())]).await;
    assert_eq!(core.oversized_evictions(), 1);
    core.close();
}
