//! An attempt end that cannot be stored as it was reported ends its run all
//! the same: the end that takes its place for each fault, and on PostgreSQL
//! the ends that the server refuses for an error code that no definition
//! registers and for a constraint of the end table.

use std::num::NonZeroUsize;
use std::time::Duration;

use uuid::Uuid;

use super::storable_end::storable_end;
use super::{write_held_end, HeldEndWrite};
use crate::worker::finalize_batch::row_fault_tests::{begun_attempt, core_writer, stored_end};
use crate::worker::finalize_batch::{CoreEndBatchWriter, FinalizeBatcher, RowFault};
use crate::worker::held_ends::{test_held_ends_with, HeldEnds};
use crate::worker::reconnect_flush::LockRegains;
use perennial_core_model::catalog::{AttemptEndedBy, BuiltInCode, RunEndKind, SeatEndCode};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::terminalization::{
    EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunKind, EndTaskRunRetry,
};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// A retry of an end.
const RETRY: EndTaskRunRetry = EndTaskRunRetry {
    delay: Duration::from_secs(3),
    retry_route_id: None,
    next_suspect_count: None,
};

/// The text of a refusal, as the batch write gives it.
const DETAIL: &str = "the row is refused";

fn fence() -> AttemptFence {
    AttemptFence::new(Uuid::from_u128(7), 1, 1, 1).expect("a valid fence")
}

fn completed(result: Option<&[u8]>) -> EndTaskRunItem {
    EndTaskRunItem::worker_completed(fence(), 1, result.map(<[u8]>::to_vec))
}

fn failed(code: &str, message: Option<&str>, data: Option<&[u8]>) -> EndTaskRunItem {
    EndTaskRunItem::worker_failed(
        fence(),
        1,
        SeatEndCode::BodyEnded,
        None,
        code,
        message.map(str::to_owned),
        data.map(<[u8]>::to_vec),
        Some(RETRY),
    )
}

/// `item` failed with `code` and `message`, no error data and no retry.
fn with_failure(item: &EndTaskRunItem, code: BuiltInCode, message: &str) -> EndTaskRunItem {
    EndTaskRunItem {
        kind: EndTaskRunKind::Failed {
            error_code: code.as_str().to_owned(),
            error_message: Some(message.to_owned()),
            error_data: None,
            retry: None,
        },
        ..item.clone()
    }
}

/// A result that the codec refuses ends its run as failed; error data that it
/// refuses is left out, and the failure keeps its code, its message and its
/// retry. An end with no value has nothing for the codec to refuse.
#[test]
fn a_value_that_the_codec_refuses_is_left_out() {
    let fault = RowFault::ValueRefusedByCodec;

    assert_eq!(
        storable_end(completed(Some(b"13")), fault, DETAIL, None),
        Some(with_failure(
            &completed(None),
            BuiltInCode::ResultRefusedByValueCodec,
            "the result is not stored: the value codec refused it: the row is refused",
        ))
    );
    assert_eq!(
        storable_end(
            failed("DECLINED", Some("no"), Some(b"{}")),
            fault,
            DETAIL,
            None
        ),
        Some(failed("DECLINED", Some("no"), None))
    );
    assert_eq!(storable_end(completed(None), fault, DETAIL, None), None);
    assert_eq!(
        storable_end(failed("DECLINED", None, None), fault, DETAIL, None),
        None
    );
}

/// A failure under a code that no definition registers keeps its retry, and
/// its message names the code and holds the reported message. A failure
/// under a code of a replacement is not replaced for its code.
#[test]
fn a_failure_with_an_unregistered_code_names_it_in_its_message() {
    let fault = RowFault::ErrorCodeNotRegistered;
    let mismatch = BuiltInCode::ReturnTypeMismatch.as_str();

    assert_eq!(
        storable_end(
            failed("DECLINED", Some("no"), Some(b"{}")),
            fault,
            DETAIL,
            None
        ),
        Some(failed(
            mismatch,
            Some(
                "the attempt failed with the error code DECLINED, which no registered definition \
                 declares; its message: no"
            ),
            None,
        ))
    );
    assert_eq!(
        storable_end(failed("DECLINED", None, None), fault, DETAIL, None),
        Some(failed(
            mismatch,
            Some(
                "the attempt failed with the error code DECLINED, which no registered definition \
                 declares"
            ),
            None,
        ))
    );
    let codec_code = BuiltInCode::ResultRefusedByValueCodec.as_str();
    let db_code = BuiltInCode::ResultRefusedByDatabase.as_str();
    for code in [mismatch, codec_code, db_code] {
        assert_eq!(
            storable_end(failed(code, None, None), fault, DETAIL, None),
            None,
            "{code}"
        );
    }
    assert_eq!(
        storable_end(completed(Some(b"13")), fault, DETAIL, None),
        None
    );
}

/// Any other refused content leaves only that the attempt ended and why its
/// end is not stored; that end has no further replacement. An end that is not
/// of a worker's attempt has none.
#[test]
fn an_end_with_other_refused_content_keeps_only_the_cause() {
    let fault = RowFault::ContentRefused;
    let mut stopped = failed("TASK_CANCELLED", None, Some(b"{}"));
    stopped.seat_end = Some(SeatEndCode::StoppedAtStopRequest);
    let least = with_failure(
        &completed(None),
        BuiltInCode::ResultRefusedByDatabase,
        "the end of the attempt is not stored: the database refused it: the row is refused",
    );

    assert_eq!(
        storable_end(stopped, fault, DETAIL, None),
        Some(least.clone()),
        "the seat end, the error data and the retry are left out"
    );
    assert_eq!(storable_end(least, fault, DETAIL, None), None);

    let mut recovered = failed("ATTEMPT_LOST_WITH_WORKER", None, None);
    recovered.ended_by = AttemptEndedBy::Recovery;
    assert_eq!(storable_end(recovered, fault, DETAIL, None), None);
}

/// The end that takes the place of a refused result or of a refused end has the
/// retry that the policy admits. When that end is refused too, its retry is
/// left out, and after that nothing is left out.
#[test]
fn an_end_that_takes_the_place_has_the_retry_of_the_policy_until_it_is_refused_too() {
    let retry_of = |end: &EndTaskRunItem, expected_code: BuiltInCode| match &end.kind {
        EndTaskRunKind::Failed {
            error_code, retry, ..
        } if error_code == expected_code.as_str() => *retry,
        EndTaskRunKind::Failed { .. }
        | EndTaskRunKind::Completed { .. }
        | EndTaskRunKind::Cancelled { .. }
        | EndTaskRunKind::DeadlinePassed { .. } => {
            panic!("a failure that names {expected_code:?}: {end:?}")
        }
    };
    for (reported, fault, expected_code) in [
        (
            completed(Some(b"13")),
            RowFault::ValueRefusedByCodec,
            BuiltInCode::ResultRefusedByValueCodec,
        ),
        (
            completed(Some(b"13")),
            RowFault::ContentRefused,
            BuiltInCode::ResultRefusedByDatabase,
        ),
        (
            failed("DECLINED", None, Some(b"{}")),
            RowFault::ContentRefused,
            BuiltInCode::ResultRefusedByDatabase,
        ),
    ] {
        let first = storable_end(reported, fault, DETAIL, Some(RETRY)).expect("an end");
        assert_eq!(retry_of(&first, expected_code), Some(RETRY), "{fault:?}");

        let again = RowFault::ContentRefused;
        let second = storable_end(first, again, DETAIL, Some(RETRY)).expect("an end");
        assert_eq!(
            retry_of(&second, BuiltInCode::ResultRefusedByDatabase),
            None,
            "{fault:?}"
        );
        assert_eq!(storable_end(second, again, DETAIL, Some(RETRY)), None);
    }
}

// ---------------------------------------------------------------------------
// On PostgreSQL
// ---------------------------------------------------------------------------

/// A batcher with one flusher on the database of `fx`, and the held ends of
/// its worker.
fn end_path(fx: &TaskSendFixture) -> (FinalizeBatcher<CoreEndBatchWriter>, HeldEnds) {
    let regains = LockRegains::new();
    let batcher = FinalizeBatcher::new(
        core_writer(fx, None),
        NonZeroUsize::MIN,
        1_024,
        regains.clone(),
    );
    (
        batcher,
        test_held_ends_with(regains, Duration::from_secs(120)),
    )
}

fn failed_end(
    fx: &TaskSendFixture,
    fence: AttemptFence,
    seat_end: SeatEndCode,
    code: &str,
) -> EndTaskRunItem {
    EndTaskRunItem::worker_failed(
        fence,
        fx.period_14d_class,
        seat_end,
        None,
        code,
        Some("no money".to_owned()),
        None,
        None,
    )
}

/// The entries of `task_run_id` in the attempt queue.
async fn entries_of(fx: &TaskSendFixture, task_run_id: Uuid) -> i64 {
    sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .expect("the count of the entries")
}

/// Asserts that `written` ended the run of `fence` as failed with `code`, a
/// message that holds each text of `texts`, and no entry left.
async fn assert_replaced(
    fx: &TaskSendFixture,
    written: &HeldEndWrite,
    fence: AttemptFence,
    code: BuiltInCode,
    texts: [&str; 2],
) {
    assert!(
        matches!(
            written,
            HeldEndWrite::ReplacementWritten(EndTaskRunItemOutcome::Applied { .. })
        ),
        "{written:?}"
    );
    let (outcome, stored_code, message, _) = stored_end(fx, fence.task_run_id)
        .await
        .expect("the run ended");
    assert_eq!(outcome, RunEndKind::Failed.to_db_code());
    assert_eq!(stored_code.as_deref(), Some(code.as_str()));
    let message = message.expect("the message names the cause");
    for text in texts {
        assert!(message.contains(text), "{text} is not in {message}");
    }
    assert_eq!(entries_of(fx, fence.task_run_id).await, 0);
}

/// A body can fail with an error code that no registered definition
/// declares. Its run ends as failed with a message that names the code, and
/// the end that shared its batch is written as it was reported.
#[tokio::test]
async fn an_unregistered_error_code_ends_its_run_and_leaves_the_other_ends_of_its_batch() {
    let fx = TaskSendFixture::new().await;
    let (batcher, ends) = end_path(&fx);
    let kept = begun_attempt(&fx).await;
    let undeclared = begun_attempt(&fx).await;
    let result = EndTaskRunItem::worker_completed(kept, fx.period_14d_class, Some(b"7".to_vec()));
    let failure = failed_end(&fx, undeclared, SeatEndCode::BodyEnded, "NOT_DECLARED");

    // Both ends wait in the queue before the flusher task starts, so they
    // are one batch.
    let (kept_write, undeclared_write) = tokio::join!(
        write_held_end(&batcher, &ends, result),
        write_held_end(&batcher, &ends, failure),
    );

    assert!(
        matches!(
            kept_write,
            HeldEndWrite::Written(EndTaskRunItemOutcome::Applied { .. })
        ),
        "the unregistered code fails the other end: {kept_write:?}"
    );
    let kept_end = stored_end(&fx, kept.task_run_id).await;
    assert_eq!(
        kept_end.map(|(outcome, ..)| outcome),
        Some(RunEndKind::Completed.to_db_code())
    );
    let texts = ["NOT_DECLARED", "no money"];
    let code = BuiltInCode::ReturnTypeMismatch;
    assert_replaced(&fx, &undeclared_write, undeclared, code, texts).await;
}

/// The end table refuses the end of a body that stopped at a stop request
/// while its entry holds none. The run ends as failed, and its message holds
/// the refusal of the server.
#[tokio::test]
async fn an_end_that_breaks_a_constraint_of_the_end_table_ends_its_run_with_the_refusal() {
    let fx = TaskSendFixture::new().await;
    let (batcher, ends) = end_path(&fx);
    let stopped = begun_attempt(&fx).await;
    let end = failed_end(
        &fx,
        stopped,
        SeatEndCode::StoppedAtStopRequest,
        "TASK_CANCELLED",
    );

    let written = write_held_end(&batcher, &ends, end).await;

    let texts = [
        "is not stored",
        "perennial_task_run_ends_stop_ends_cancelled",
    ];
    let code = BuiltInCode::ResultRefusedByDatabase;
    assert_replaced(&fx, &written, stopped, code, texts).await;
}
