//! What the worker decides from the end that a slot reports for an attempt,
//! and what the end statement stores for it.
//!
//! The pure decision is [`read_attempt_end`]: it gives the code, the
//! message, the data, the seat end and the retry delay of each end that
//! writes a failure. The ends of a child exit are never read here: the one
//! exit path (`settle_child_exit`) settles them for every occupant of the
//! child. The stored rows are written by [`OutcomeWriter::settle`] through
//! `horsies_end_task_run`, on a migrated database.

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

use super::outcome::{read_attempt_end, ReadEnd};
use super::outcome_tests::{make_claimed_task, seed_codes};
use super::scripted::task;
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::registries::ExecutionMode;
use crate::catalog::{BuiltInCode, RunEndKind, SeatEndCode};
use crate::core::codec::user_value::MAX_VALUE_JSON_DEPTH;
use crate::core::config::payload::PayloadPolicy;
use crate::core::value_codec::PlainStoredValue;
use crate::events::{AttemptStart, LostClaimEnd};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::worker::executor::protocol::{
    ProcessId, ReportedResult, ReportedValue, TaskTimeoutMicros,
};
use crate::worker::executor::supervisor::{ChildExit, ChildLost, LossCause, PartialFrame};
use crate::worker::retry::read_stored_options;

pub(super) const TIMEOUT_RETRY_OPTIONS: &str = r#"{"retry_policy":{"max_retries":2,"intervals_micros":[1000000,2000000],"backoff_strategy":"fixed","jitter_percent":0,"retry_for":["TASK_TIMEOUT"]}}"#;

const OK_ENVELOPE: &str = r#"{"__h_task_result__":true,"ok":{"n":7},"err":null}"#;

const ERROR_ENVELOPE: &str = r#"{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":"CUSTOM_ERR","data":{"after":7},"message":"slow down"}}"#;

fn claimed_plain() -> ClaimedTask {
    task(0xc1, ExecutionMode::Isolated)
}

fn read(claimed: &ClaimedTask, end: AttemptEnd) -> ReadEnd {
    read_attempt_end(claimed, end, &PayloadPolicy::default())
}

fn reported_envelope(claimed: &ClaimedTask, text: &str) -> AttemptEnd {
    AttemptEnd::Result {
        result: ReportedResult::of_envelope_text(text.to_owned()),
        start: AttemptStart::Reported {
            started_at: claimed.begun_at,
        },
    }
}

pub(super) fn timed_out(retry: RetryPlacement, cancel: TimeoutCancel) -> AttemptEnd {
    AttemptEnd::TimedOut {
        timeout: TaskTimeoutMicros::new(1_000_000).expect("1 s is a valid task timeout"),
        retry,
        cancel,
        seen: TimeoutSeen::AtKill,
    }
}

/// The fields of a failure that a read decided.
struct Failure {
    seat_end: SeatEndCode,
    code: String,
    message: Option<String>,
    retry_delay: Option<Duration>,
}

/// The failure that `end` reads as; any other read ends the test.
fn failure_of(claimed: &ClaimedTask, end: AttemptEnd, policy: &PayloadPolicy) -> Failure {
    match read_attempt_end(claimed, end, policy) {
        ReadEnd::Failed {
            seat_end,
            error_code,
            error_message,
            retry_delay,
            ..
        } => Failure {
            seat_end,
            code: error_code,
            message: error_message,
            retry_delay,
        },
        other @ (ReadEnd::NotDispatched(_)
        | ReadEnd::Completed { .. }
        | ReadEnd::EndUnknown
        | ReadEnd::ReleasedAtDrain
        | ReadEnd::Cancelled
        | ReadEnd::ClaimLost) => panic!("expected a failure, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Pure: the decision of each end
// ---------------------------------------------------------------------------

/// A returned value is stored as the bytes of the value.
#[test]
fn a_returned_value_reads_as_completed_with_its_value_bytes() {
    let claimed = claimed_plain();

    let read = read(&claimed, reported_envelope(&claimed, OK_ENVELOPE));

    assert_eq!(
        read,
        ReadEnd::Completed {
            value: PlainStoredValue::of_plain(br#"{"n":7}"#)
        }
    );
}

/// A task error keeps its own code, its message and its data; the attempt
/// ended with the body (`BODY_ENDED`), and no retry is admitted without a
/// stored policy.
#[test]
fn a_task_error_keeps_its_own_code_message_and_data() {
    let claimed = claimed_plain();

    let read = read(&claimed, reported_envelope(&claimed, ERROR_ENVELOPE));

    assert_eq!(
        read,
        ReadEnd::Failed {
            seat_end: SeatEndCode::BodyEnded,
            exit_facts: None,
            error_code: "CUSTOM_ERR".to_owned(),
            error_message: Some("slow down".to_owned()),
            error_data: Some(br#"{"after":7}"#.to_vec()),
            retry_delay: None,
            retry_placement: RetryPlacement::SameClass,
        }
    );
}

/// A timeout is a `TASK_TIMEOUT` failure with its text and its retry
/// placement, whatever the cancel that its slot saw.
#[test]
fn a_timeout_reads_as_task_timeout_with_its_text_for_every_cancel() {
    let claimed = claimed_plain();
    for cancel in [
        TimeoutCancel::NoSignal,
        TimeoutCancel::Ended(CancelEnd::ReturnedAfterSignal),
        TimeoutCancel::Ended(CancelEnd::DroppedAfterGrace),
    ] {
        let read = read(&claimed, timed_out(RetryPlacement::Isolated, cancel));

        assert_eq!(
            read,
            ReadEnd::Failed {
                seat_end: SeatEndCode::TimeLimitAloneInOwnCode,
                exit_facts: None,
                error_code: "TASK_TIMEOUT".to_owned(),
                error_message: Some("Task timed out after 1000000 microseconds".to_owned()),
                error_data: None,
                retry_delay: None,
                retry_placement: RetryPlacement::Isolated,
            },
            "{cancel:?}"
        );
    }
}

/// A timeout retries after the delay of the stored policy when the policy
/// names `TASK_TIMEOUT`, and not when it names another code.
#[test]
fn a_timeout_retries_only_when_the_stored_policy_names_its_code() {
    let named = ClaimedTask {
        options: read_stored_options(Some(TIMEOUT_RETRY_OPTIONS)),
        retry: RetryFacts {
            retry_count: 0,
            max_retries: 2,
        },
        ..claimed_plain()
    };
    let other_code = TIMEOUT_RETRY_OPTIONS.replace("TASK_TIMEOUT", "CUSTOM_ERR");
    let not_named = ClaimedTask {
        options: read_stored_options(Some(&other_code)),
        ..named.clone()
    };
    let delay_of = |claimed: &ClaimedTask| {
        let end = timed_out(RetryPlacement::SameClass, TimeoutCancel::NoSignal);
        failure_of(claimed, end, &PayloadPolicy::default()).retry_delay
    };

    assert_eq!(delay_of(&named), Some(Duration::from_secs(1)));
    assert_eq!(delay_of(&not_named), None);
}

/// A result over the reject limit of the payload policy fails the task as
/// `RESULT_TOO_LARGE`, and is never retried.
#[test]
fn a_result_over_the_reject_limit_reads_as_result_too_large() {
    let claimed = claimed_plain();
    let policy = PayloadPolicy {
        warn_bytes: None,
        reject_bytes: Some(3),
    };

    let failure = failure_of(&claimed, reported_envelope(&claimed, OK_ENVELOPE), &policy);

    assert_eq!(failure.seat_end, SeatEndCode::BodyEnded);
    assert_eq!(failure.code, "RESULT_TOO_LARGE");
    assert_eq!(failure.retry_delay, None);
}

/// The worker judges the bytes of a value itself, by the rules of a user value:
/// a child that sends other bytes than its host judged ends its attempt
/// `RETURN_NOT_A_TASK_RESULT`, and nothing of them is stored.
#[test]
fn a_reported_value_that_is_no_user_value_is_refused_by_the_worker() {
    let claimed = claimed_plain();
    let nested = |levels: usize| format!("{}{}", "[".repeat(levels), "]".repeat(levels));
    let too_deep = nested(MAX_VALUE_JSON_DEPTH + 1);
    let refused: [&[u8]; 6] = [
        b"",
        b"not json",
        b"1 2",
        b"\"\xff\"",
        br#"{"__h_x":1}"#,
        too_deep.as_bytes(),
    ];
    for plain in refused {
        let failure = failure_of(&claimed, reported_value(plain), &PayloadPolicy::default());

        assert_eq!(failure.code, "RETURN_NOT_A_TASK_RESULT", "{plain:?}");
        assert_eq!(failure.retry_delay, None, "{plain:?}");
    }
    let deepest = nested(MAX_VALUE_JSON_DEPTH);
    assert!(matches!(
        read_attempt_end(
            &claimed,
            reported_value(deepest.as_bytes()),
            &PayloadPolicy::default()
        ),
        ReadEnd::Completed { .. }
    ));
}

/// The end of an attempt whose child reports the value `plain`, unchecked.
fn reported_value(plain: &[u8]) -> AttemptEnd {
    AttemptEnd::Result {
        result: ReportedResult::Value(ReportedValue::Owned(PlainStoredValue::of_plain(plain))),
        start: AttemptStart::NotReported,
    }
}

/// A text that is not a task result envelope fails the task as
/// `RETURN_NOT_A_TASK_RESULT`, and is never retried.
#[test]
fn a_text_that_is_no_task_result_reads_as_return_not_a_task_result() {
    let claimed = claimed_plain();
    for text in ["not json", "[1]", r#"{"ok":1}"#] {
        let end = reported_envelope(&claimed, text);

        let failure = failure_of(&claimed, end, &PayloadPolicy::default());

        assert_eq!(failure.code, "RETURN_NOT_A_TASK_RESULT", "{text}");
        assert!(
            failure
                .message
                .as_deref()
                .is_some_and(|message| message.starts_with("Undecodable task result envelope")),
            "{:?}",
            failure.message
        );
        assert_eq!(failure.retry_delay, None, "{text}");
    }
}

/// A child that reports an error whose code is not an error code text (empty,
/// over 64 bytes, a character outside `A-Z`, `0-9`, `_`) fails the task as
/// `RETURN_NOT_A_TASK_RESULT`: no registered code has that text. A code of 64
/// bytes reads as the code of the task.
#[test]
fn an_error_code_outside_the_error_code_text_reads_as_return_not_a_task_result() {
    let claimed = claimed_plain();
    let envelope_of = |code: &str| {
        format!(
            r#"{{"__h_task_result__":true,"ok":null,"err":{{"exception":null,"error_code":"{code}","data":null,"message":"m"}}}}"#
        )
    };
    for code in [
        "".to_owned(),
        "C".repeat(65),
        "rate_limited".to_owned(),
        "RATE-LIMITED".to_owned(),
    ] {
        let end = reported_envelope(&claimed, &envelope_of(&code));
        let failure = failure_of(&claimed, end, &PayloadPolicy::default());
        assert_eq!(failure.code, "RETURN_NOT_A_TASK_RESULT", "{code:?}");
    }
    let longest = "C".repeat(64);
    let end = reported_envelope(&claimed, &envelope_of(&longest));
    let failure = failure_of(&claimed, end, &PayloadPolicy::default());
    assert_eq!(failure.code, longest);
}

/// Each end that owes no failure write reads as its own variant.
#[test]
fn each_end_that_writes_no_failure_reads_as_its_own_variant() {
    let claimed = claimed_plain();
    let pid = ProcessId::new(4242).expect("a process id");
    let cases = [
        (
            AttemptEnd::NotDispatched(NotRunCause::PoolStopping),
            ReadEnd::NotDispatched(NotRunCause::PoolStopping),
        ),
        (AttemptEnd::EndUnknown { pid }, ReadEnd::EndUnknown),
        (
            AttemptEnd::Cancelled(CancelledEnd::ChildKilled),
            ReadEnd::Cancelled,
        ),
        (
            AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled),
            ReadEnd::ClaimLost,
        ),
    ];
    for (end, expected) in cases {
        let label = format!("{end:?}");

        assert_eq!(read(&claimed, end), expected, "{label}");
    }
}

/// The read of an end gives the same decision for the same end: it reads
/// no clock and no counter, apart from the jitter of a policy that has
/// none here.
#[test]
fn the_read_of_an_end_is_the_same_for_the_same_end() {
    let claimed = ClaimedTask {
        options: read_stored_options(Some(TIMEOUT_RETRY_OPTIONS)),
        retry: RetryFacts {
            retry_count: 0,
            max_retries: 2,
        },
        ..claimed_plain()
    };
    let ends = || {
        [
            timed_out(RetryPlacement::SameClass, TimeoutCancel::NoSignal),
            reported_envelope(&claimed, ERROR_ENVELOPE),
            reported_envelope(&claimed, OK_ENVELOPE),
            reported_envelope(&claimed, "not json"),
        ]
    };

    for (first, second) in ends().into_iter().zip(ends()) {
        let label = format!("{first:?}");

        assert_eq!(read(&claimed, first), read(&claimed, second), "{label}");
    }
}

/// The occupant of an exited child is settled once for the whole exit, never
/// by the outcome writer: reading it is a defect that stops the worker.
#[test]
#[should_panic(expected = "settled once for every occupant of the child")]
fn the_end_of_an_occupant_of_an_exited_child_is_never_read_by_the_outcome_writer() {
    let claimed = claimed_plain();
    let lost = ChildLost {
        cause: LossCause::KilledByParent,
        exit: ChildExit::ExitUnknown,
        partial: PartialFrame::NoneAtHand,
        pid: ProcessId::new(4242).expect("a process id"),
    };
    let report = ChildExitReport::new(
        ExecutionMode::Isolated,
        0,
        super::child_exit::trigger_of_loss(&lost),
        Vec::new(),
        Vec::new(),
        &lost,
    );
    let share = ChildExitReport::share_of(&report, claimed.task_id);

    let _read = read(&claimed, AttemptEnd::LostWithChild(share));
}

/// A begun attempt never ends as not begun: only a fresh-process
/// confirmation does, and its begin wrote what it owes.
#[test]
#[should_panic(expected = "ended not begun")]
fn a_begun_attempt_that_ended_not_begun_is_never_read_by_the_outcome_writer() {
    let claimed = claimed_plain();

    let _read = read(&claimed, AttemptEnd::NotBegun);
}

// ---------------------------------------------------------------------------
// Database: what the end statement stores
// ---------------------------------------------------------------------------

/// The columns of the end row of `task_id` that these tests read.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct StoredEnd {
    pub(super) outcome: i16,
    pub(super) code: Option<String>,
    pub(super) message: Option<String>,
    pub(super) ended_how: Option<i16>,
}

type EndRow = (i16, Option<String>, Option<String>, Option<i16>);

pub(super) async fn stored_end(fx: &TaskSendFixture, claimed: &ClaimedTask) -> Option<StoredEnd> {
    let row: Option<EndRow> = sql::query_as(
        "SELECT e.outcome, c.code, e.error_message, e.ended_how \
             FROM horsies.horsies_task_run_ends e \
             LEFT JOIN horsies.horsies_error_codes c ON c.error_code_id = e.error_code_id \
             WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
    )
    .bind(claimed.task_id)
    .bind(fx.period_14d_class)
    .fetch_optional(&fx.pool)
    .await
    .expect("read the end row");
    row.map(|(outcome, code, message, ended_how)| StoredEnd {
        outcome,
        code,
        message,
        ended_how,
    })
}

pub(super) async fn attempt_entry_count(fx: &TaskSendFixture, claimed: &ClaimedTask) -> i64 {
    sql::query_scalar("SELECT count(*) FROM horsies.horsies_attempt_queue WHERE task_run_id = $1")
        .bind(claimed.task_id)
        .fetch_one(&fx.pool)
        .await
        .expect("count the attempt entry")
}

pub(super) fn writer_of(fx: &TaskSendFixture) -> OutcomeWriter {
    OutcomeWriter::new(
        Arc::new(crate::broker::pools::session_core_pool_for_test_url(
            fx.pool.url(),
            2,
        )),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        crate::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    )
}

pub(super) async fn close(writer: &OutcomeWriter) {
    let _closed = writer.batcher().close(Duration::from_secs(5)).await;
}

/// A task error is stored with its own code, its message and its data; the
/// run ends failed, with the body-ended seat end.
#[tokio::test]
async fn a_task_error_is_stored_with_its_code_message_and_data() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = writer_of(&fx);
    let claimed = make_claimed_task(&fx, 3, 1, None).await;

    let settled = writer
        .settle(&claimed, reported_envelope(&claimed, ERROR_ENVELOPE))
        .await;

    assert_eq!(
        settled,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed))
    );
    assert_eq!(
        stored_end(&fx, &claimed).await,
        Some(StoredEnd {
            outcome: RunEndKind::Failed.to_db_code(),
            code: Some("CUSTOM_ERR".to_owned()),
            message: Some("slow down".to_owned()),
            ended_how: Some(SeatEndCode::BodyEnded.to_db_code()),
        })
    );
    let data: Option<Vec<u8>> = sql::query_scalar(
        "SELECT error_data FROM horsies.horsies_task_run_ends WHERE task_run_id = $1",
    )
    .bind(claimed.task_id)
    .fetch_one(&fx.pool)
    .await
    .expect("read the error data");
    assert!(data.is_some(), "the data of the error is stored");
    close(&writer).await;
}

/// A text that is no task result envelope fails the task as
/// `RETURN_NOT_A_TASK_RESULT`; the live entry is gone.
#[tokio::test]
async fn an_undecodable_result_fails_the_task_as_return_not_a_task_result() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = writer_of(&fx);
    let claimed = make_claimed_task(&fx, 3, 1, None).await;

    let settled = writer
        .settle(&claimed, reported_envelope(&claimed, "not json"))
        .await;

    assert_eq!(
        settled,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed))
    );
    let stored = stored_end(&fx, &claimed).await.expect("an end row");
    assert_eq!(stored.outcome, RunEndKind::Failed.to_db_code());
    assert_eq!(
        stored.code.as_deref(),
        Some(BuiltInCode::ReturnNotATaskResult.as_str())
    );
    assert_eq!(attempt_entry_count(&fx, &claimed).await, 0);
    close(&writer).await;
}

/// An end that a later claim of the row does not hold writes nothing,
/// whichever end the old claim reports.
#[tokio::test]
async fn an_end_on_a_later_claim_of_the_row_writes_nothing() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = writer_of(&fx);
    let base = make_claimed_task(&fx, 3, 1, None).await;
    let stale = ClaimedTask {
        claim_generation: base.claim_generation.saturating_add(999),
        ..base.clone()
    };
    let ends = [
        reported_envelope(&stale, OK_ENVELOPE),
        reported_envelope(&stale, ERROR_ENVELOPE),
        reported_envelope(&stale, "not json"),
    ];
    for end in ends {
        let label = format!("{end:?}");

        let settled = writer.settle(&stale, end).await;

        assert_eq!(settled, Settlement::NotHeld, "{label}");
        assert_eq!(stored_end(&fx, &base).await, None, "{label}");
        assert_eq!(attempt_entry_count(&fx, &base).await, 1, "{label}");
    }
    close(&writer).await;
}
