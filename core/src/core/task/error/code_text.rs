//! The text rule of an error code that retry matching names (Python
//! `validate_error_code_string`, `core/exception_mapper.py:64-84`).
//!
//! Python applies the rule to the codes of `RetryPolicy.retry_for`
//! (`validate_error_code_fields`, `core/models/tasks.py:593-600`), to the
//! codes of an exception mapper and to `default_unhandled_error_code`. It
//! does not apply the exception-class and reserved-name checks to the code of
//! a `TaskError`. A `TaskError` code is held to the shape of an
//! [`ErrorCodeText`] only (`A-Z` first, then up to 63 bytes of `A-Z`, `0-9`
//! and `_`), which [`super::CustomCode::parse`] checks: the stored catalog of
//! error codes refuses any other text.
//!
//! Callers: the stored retry policy reader of the worker
//! (`worker/retry/stored_policy.rs`) and the check of a task's
//! `retry_for` in the Rust client (`clients/rust/perennial/src/check.rs`).

use super::RESERVED_NON_TASK_CODES;
use crate::core::defaults::DECLARED_ERROR_CODE_MAX_BYTES;

/// The names of outcomes and reasons that a declared error code may not take.
/// One list, read by the declared-code rule of
/// [`super::DeclaredErrorCodes::parse`] and [`super::CustomCode::parse`]: the
/// outcome kinds and the names and codes of the reasons of the model, sorted.
pub const RESERVED_DECLARED_ERROR_CODES: &[&str] = &[
    "ALREADY_FIRED",
    "ALREADY_IN_TARGET_STATE",
    "ALREADY_RERUN",
    "ALREADY_SENT",
    "ALREADY_STARTED",
    "APPLIED",
    "APPLY_REFUSED",
    "ATTEMPT_LOST_CLAIM",
    "BATCH_ITEM_KEY_CONFLICT",
    "BATCH_ITEM_REFUSED",
    "BATCH_ITEM_RUN_LIMIT_FULL",
    "BATCH_SENT",
    "BATCH_SENT_ON_COMMIT",
    "BATCH_STARTED",
    "BATCH_STARTED_ON_COMMIT",
    "BUILT_IN_FAILURE",
    "CALLER_TRANSACTION_FAILED",
    "CALL_NOT_COMMITTED",
    "CALL_NOT_COMMITTED_YET",
    "CALL_NOT_YET_APPLIED",
    "CANCELLED",
    "CANCEL_REFUSED_TASK_RUNNING",
    "CHILD_STEP_KEPT_RUNNING",
    "COMMAND_ID_REUSED",
    "COMMAND_NOT_ALLOWED_IN_STATE",
    "COMMAND_ON_OWN_RUN",
    "COMMITTED",
    "COMPLETED",
    "DEADLINE_PASSED",
    "DEPLOY_ERROR",
    "EARLIER_END_REQUEST_KEPT",
    "EIGHTH",
    "END_JOIN_NOT_MET",
    "END_REQUESTED",
    "END_REQUEST_RECORDED",
    "ERR",
    "FAILED_OUTCOME_RETURNED",
    "FEED_EMPTY",
    "FEED_GAP",
    "FEED_POSITION_AHEAD_OF_READER",
    "FEED_READER_NOT_REGISTERED",
    "FEED_WINDOW",
    "FIFTH",
    "FIRED",
    "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
    "FIRST",
    "FOUND",
    "FOURTH",
    "GRAPH_NOT_BUILT_YET",
    "ID_RANGE_CLOSED",
    "INVALID_CALL",
    "INVALID_CONFIG",
    "ITEM_LIMIT_REACHED",
    "KEYED_BATCH_SENT",
    "KEYED_BATCH_STARTED",
    "KEY_CONFLICT",
    "KEY_RUN_ENDED_INSIDE_WINDOW",
    "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
    "KEY_RUN_ENDING",
    "LIVE_CHECK_PASSED",
    "LIVE_CHECK_REPORT",
    "LOST_REPLY",
    "MAX_OPEN_CHANGED",
    "MAYBE_ACKNOWLEDGED",
    "MAYBE_APPLIED",
    "MAYBE_BATCH_SENT",
    "MAYBE_BATCH_STARTED",
    "MAYBE_COMMITTED",
    "MAYBE_FIRED",
    "MAYBE_KEYED_BATCH_SENT",
    "MAYBE_KEYED_BATCH_STARTED",
    "MAYBE_KEYED_RERUN",
    "MAYBE_KEYED_SENT",
    "MAYBE_KEYED_SIGNALED",
    "MAYBE_KEYED_STARTED",
    "MAYBE_READER_REGISTERED",
    "MAYBE_READER_REMOVED",
    "MAYBE_RERUN",
    "MAYBE_SCHEDULE_CREATED",
    "MAYBE_SENT",
    "MAYBE_SIGNALED",
    "MAYBE_SIGNALED_OR_STARTED",
    "MAYBE_STARTED",
    "NEW_SEGMENT_WITH_OPEN_STEPS",
    "NODE_NOT_ENDED",
    "NODE_SKIPPED",
    "NOT_APPLIED",
    "NOT_CHECKED",
    "NOT_COMMITTED",
    "NOT_COMPLETED",
    "NOT_FIRED",
    "NOT_PUBLISHED_YET",
    "NOT_QUARANTINED",
    "NOT_READ",
    "NOT_RERUN",
    "NOT_SENT",
    "NOT_SIGNALED",
    "NOT_SIGNALED_OR_STARTED",
    "NOT_STARTED",
    "NOT_TESTED",
    "NO_CHANGE_YET",
    "NO_MORE_VALUES",
    "NO_NEW_VALUE_YET",
    "NO_OUTPUT_YET",
    "NO_RUN_FOR_KEY",
    "NO_STOP_REQUEST",
    "OK",
    "OUTBOX_ALREADY_CURRENT",
    "OUTBOX_INSTALLED",
    "OUTBOX_NOT_INSTALLED",
    "OUTCOME_UNKNOWABLE",
    "OUTPUT_CUT",
    "OUTPUT_DONE",
    "OUTPUT_READ",
    "PUBLISHED",
    "QUARANTINE_NOT_CURRENT",
    "READER_ALREADY_ABSENT",
    "READER_ALREADY_REGISTERED",
    "READER_NOT_REGISTERED",
    "READER_NOT_REMOVED",
    "READER_REGISTERED",
    "READER_REMOVED",
    "REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED",
    "REPLAY_CLEAN",
    "REPLAY_FOUND_PROBLEMS",
    "REPLAY_INCOMPLETE",
    "REPLIED",
    "REPLY_NOT_COMING",
    "RERUN",
    "RERUN_HELD",
    "RERUN_ON_COMMIT",
    "RERUN_REFUSED_SOURCE_COMPLETED",
    "RERUN_REFUSED_SOURCE_NOT_ENDED",
    "RERUN_SOURCE_IS_CHILD",
    "ROLLED_BACK",
    "RUN_ALREADY_ENDED",
    "RUN_DROPPED_BY_RETENTION",
    "RUN_DROPPED_OUTSIDE_RETENTION",
    "RUN_ENDED_VALUE_TOO_LARGE",
    "RUN_LIMIT_FULL",
    "RUN_NOT_FOUND",
    "RUN_NOT_FOUND_MAY_STILL_COMMIT",
    "RUN_OF_ANOTHER_DEFINITION",
    "SCHEDULE_ALREADY_CREATED",
    "SCHEDULE_CREATED",
    "SCHEDULE_NAME_TAKEN",
    "SCHEDULE_NOT_CREATED",
    "SCHEDULE_OWNED_BY_CODE",
    "SCHEDULE_WAS_REMOVED",
    "SECOND",
    "SEEN",
    "SEND_BATCH_HELD",
    "SEND_HELD",
    "SENT",
    "SENT_ON_COMMIT",
    "SEVENTH",
    "SIGNALED",
    "SIGNALED_OPEN_RUN",
    "SIGNAL_BUFFER_FULL",
    "SIGNAL_DEDUP_KEY_CONFLICT",
    "SIGNAL_HELD",
    "SIGNAL_OR_START_HELD",
    "SIGNAL_RECEIVED",
    "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
    "SIXTH",
    "STARTED",
    "STARTED_ON_COMMIT",
    "STARTED_WITH_SIGNAL",
    "START_BATCH_HELD",
    "START_HELD",
    "STEP_NOT_IN_GRAPH",
    "STEP_NOT_RECORDED_YET",
    "STILL_OPEN",
    "STOP_REQUESTED",
    "SUBJECT_NOT_ENDED",
    "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
    "THIRD",
    "TIME_REACHED",
    "TOKEN_OF_ANOTHER_RUN",
    "TRANSIENT_ERROR",
    "VALUE_ERASED",
    "VERSION_MOVE_CHANGES_RUN_LIMIT",
    "VERSION_MOVE_DROPS_BUFFERED_SIGNAL",
    "VERSION_MOVE_RECORDED",
    "WAIT_TARGET_RUNS_INSIDE_WAKE_UP",
    "WORKER_ALREADY_DECLARED_DEAD",
    "WORKER_NOT_FOUND",
];

/// Maximum UTF-8 byte length of an error code text: `A-Z` first, then 0 to 63
/// bytes of `A-Z`, `0-9` and `_`. The stored catalog of error codes
/// (`perennial_error_codes_code_shape`) and the wire form of a feed event hold
/// the same bound.
pub const ERROR_CODE_TEXT_MAX_BYTES: usize = DECLARED_ERROR_CODE_MAX_BYTES;

/// An error code text that the stored catalog of error codes accepts: `A-Z`
/// first, then up to [`ERROR_CODE_TEXT_MAX_BYTES`] bytes of `A-Z`, `0-9` and
/// `_`. Only
/// [`ErrorCodeText::parse`] and [`ErrorCodeText::engine_written`] build one,
/// so a code that is registered in `perennial_error_codes` always has a wire
/// form in a feed event.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ErrorCodeText(String);

/// Why a text is not an [`ErrorCodeText`]. The checks run in this order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ErrorCodeTextRefusal {
    /// The text is empty.
    #[error("an error code must not be empty")]
    Empty,
    /// The text is longer than [`ERROR_CODE_TEXT_MAX_BYTES`].
    #[error("an error code is at most {ERROR_CODE_TEXT_MAX_BYTES} bytes; the text has {bytes}")]
    OverBound { bytes: usize },
    /// The first byte is not `A-Z`.
    #[error("an error code starts with A-Z; the first byte is not one")]
    FirstCharacterNotLetter,
    /// The byte at `offset` is not `A-Z`, `0-9` or `_`.
    #[error("an error code holds only A-Z, 0-9 and _; the byte at offset {offset} is not one")]
    OutsideCharacterSet { offset: usize },
}

impl ErrorCodeText {
    /// The error code text of `text`. Pure.
    ///
    /// Errors: [`ErrorCodeTextRefusal`], the first check that refuses.
    pub fn parse(text: &str) -> Result<Self, ErrorCodeTextRefusal> {
        match text.len() {
            0 => return Err(ErrorCodeTextRefusal::Empty),
            bytes if bytes > ERROR_CODE_TEXT_MAX_BYTES => {
                return Err(ErrorCodeTextRefusal::OverBound { bytes })
            }
            _ => {}
        }
        let mut bytes = text.bytes();
        if !matches!(bytes.next(), Some(b'A'..=b'Z')) {
            return Err(ErrorCodeTextRefusal::FirstCharacterNotLetter);
        }
        match bytes.position(|byte| !matches!(byte, b'A'..=b'Z' | b'0'..=b'9' | b'_')) {
            Some(offset) => Err(ErrorCodeTextRefusal::OutsideCharacterSet { offset: offset + 1 }),
            None => Ok(Self(text.to_owned())),
        }
    }

    /// The text of a code that the engine itself writes (the catalogs of
    /// [`crate::catalog::engine_written_error_codes`]). Pure.
    ///
    /// # Panics
    ///
    /// When `text` is not an error code text: an engine code that does not fit
    /// is a defect of its catalog, which a test of the catalog finds.
    pub fn engine_written(text: &'static str) -> Self {
        match Self::parse(text) {
            Ok(code) => code,
            Err(refusal) => panic!("the engine-written error code {text:?} is refused: {refusal}"),
        }
    }

    /// The code text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ErrorCodeText {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Why a text is not an error code that retry matching can name. The checks
/// run in Python's order, and the first one that refuses gives the refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodeTextRefusal {
    /// The text is empty.
    Empty,
    /// The text matches `^[A-Z][A-Za-z0-9_]*(Error|Exception)$`
    /// (`EXCEPTION_NAME_RE`).
    ExceptionClassName,
    /// The text does not match `^[A-Z][A-Z0-9_]*$` (`ERROR_CODE_RE`).
    NotUpperSnakeCase,
    /// The text is longer than [`ERROR_CODE_TEXT_MAX_BYTES`]: no stored code
    /// has that length, so no retry rule or declared set can name it.
    OverBound,
    /// The text is in [`RESERVED_NON_TASK_CODES`].
    ReservedName,
}

impl CodeTextRefusal {
    /// Python's text of the refusal of `code` in the field `field_name`.
    pub fn message(self, field_name: &str, code: &str) -> String {
        match self {
            Self::Empty => format!("{field_name} must be a non-empty string, got ''"),
            Self::ExceptionClassName => format!(
                "{field_name} '{code}' looks like an exception class name; retry matching is \
                 error-code-only, use UPPER_SNAKE_CASE code names"
            ),
            Self::NotUpperSnakeCase => format!(
                "{field_name} '{code}' is invalid; expected UPPER_SNAKE_CASE (e.g. RATE_LIMITED)"
            ),
            Self::OverBound => {
                format!("{field_name} '{code}' is longer than {ERROR_CODE_TEXT_MAX_BYTES} bytes")
            }
            Self::ReservedName => format!(
                "{field_name} '{code}' is a reserved error code name and is not a task code; use \
                 another UPPER_SNAKE_CASE code"
            ),
        }
    }
}

/// Check `code` against the text rule of an error code that retry matching
/// names. `Ok` when the text is such a code. Pure.
pub fn check_error_code_text(code: &str) -> Result<(), CodeTextRefusal> {
    match code {
        "" => Err(CodeTextRefusal::Empty),
        _ if code.len() > ERROR_CODE_TEXT_MAX_BYTES => Err(CodeTextRefusal::OverBound),
        _ if looks_like_exception_class_name(code) => Err(CodeTextRefusal::ExceptionClassName),
        _ if !is_upper_snake_case(code) => Err(CodeTextRefusal::NotUpperSnakeCase),
        _ if RESERVED_NON_TASK_CODES.contains(&code) => Err(CodeTextRefusal::ReservedName),
        _ => Ok(()),
    }
}

/// Whether `code` matches `^[A-Z][A-Za-z0-9_]*(Error|Exception)$`: an
/// upper-case ASCII letter, then ASCII letters, digits and `_` that end in
/// `Error` or `Exception` after that first letter.
fn looks_like_exception_class_name(code: &str) -> bool {
    matches!(code.chars().next(), Some('A'..='Z'))
        && code
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || character == '_')
        && ["Error", "Exception"]
            .into_iter()
            .any(|suffix| code.len() > suffix.len() && code.ends_with(suffix))
}

/// Whether `code` matches `^[A-Z][A-Z0-9_]*$` (ASCII).
fn is_upper_snake_case(code: &str) -> bool {
    let mut characters = code.chars();
    matches!(characters.next(), Some('A'..='Z'))
        && characters.all(|character| matches!(character, 'A'..='Z' | '0'..='9' | '_'))
}

#[cfg(test)]
mod tests {
    use super::super::{ContractCode, CustomCode, OperationalCode, OutcomeCode, TaskErrorCode};
    use super::*;
    use crate::catalog::CodeEnum;

    /// Each refusal with Python's text, as `validate_error_code_string(code,
    /// field_name='retry_for')` returns it.
    #[test]
    fn each_refusal_has_python_s_text() {
        let cases = [
            (
                "",
                CodeTextRefusal::Empty,
                "retry_for must be a non-empty string, got ''",
            ),
            (
                "RateLimitError",
                CodeTextRefusal::ExceptionClassName,
                "retry_for 'RateLimitError' looks like an exception class name; retry \
                 matching is error-code-only, use UPPER_SNAKE_CASE code names",
            ),
            (
                "my_error",
                CodeTextRefusal::NotUpperSnakeCase,
                "retry_for 'my_error' is invalid; expected UPPER_SNAKE_CASE (e.g. \
                 RATE_LIMITED)",
            ),
            (
                "WORKFLOW_STOPPED",
                CodeTextRefusal::ReservedName,
                "retry_for 'WORKFLOW_STOPPED' is a reserved error code name and is not a \
                 task code; use another UPPER_SNAKE_CASE code",
            ),
        ];
        for (code, refusal, text) in cases {
            assert_eq!(check_error_code_text(code), Err(refusal), "{code:?}");
            assert_eq!(refusal.message("retry_for", code), text);
        }
    }

    /// The refusal of each text, as Python's checks give it in their order:
    /// a name that ends in `Error` or `Exception` is an exception class name
    /// before it is a text that is not UPPER_SNAKE_CASE.
    #[test]
    fn the_first_check_that_refuses_gives_the_refusal() {
        let cases = [
            ("TimeoutException", CodeTextRefusal::ExceptionClassName),
            ("XError", CodeTextRefusal::ExceptionClassName),
            ("Rate_Error", CodeTextRefusal::ExceptionClassName),
            ("Error", CodeTextRefusal::NotUpperSnakeCase),
            ("Exception", CodeTextRefusal::NotUpperSnakeCase),
            ("RateError_", CodeTextRefusal::NotUpperSnakeCase),
            ("my_user_code", CodeTextRefusal::NotUpperSnakeCase),
            ("RATE-LIMITED", CodeTextRefusal::NotUpperSnakeCase),
            ("_RATE", CodeTextRefusal::NotUpperSnakeCase),
            ("9LIVES", CodeTextRefusal::NotUpperSnakeCase),
            ("RATE_LIMITED\n", CodeTextRefusal::NotUpperSnakeCase),
            ("\u{c4}RGER", CodeTextRefusal::NotUpperSnakeCase),
        ];
        for (code, refusal) in cases {
            assert_eq!(check_error_code_text(code), Err(refusal), "{code:?}");
        }
    }

    #[test]
    fn upper_snake_case_codes_pass() {
        for code in [
            "RATE_LIMITED",
            "A",
            "Z9_",
            "ERROR",
            "HTTP_ERROR",
            "RATE_LIMITED_ERROR",
        ] {
            assert_eq!(check_error_code_text(code), Ok(()), "{code:?}");
        }
    }

    #[test]
    fn an_outcome_or_reason_name_is_refused_as_a_declared_error_code() {
        for code in [
            "COMPLETED",
            "MAYBE_APPLIED",
            "LOST_REPLY",
            "TRANSIENT_ERROR",
            "ID_RANGE_CLOSED",
            "OUTCOME_UNKNOWABLE",
            "ALREADY_SENT",
            "ALREADY_STARTED",
            "ALREADY_RERUN",
            "KEYED_BATCH_SENT",
            "KEYED_BATCH_STARTED",
            "MAYBE_KEYED_SENT",
            "ATTEMPT_LOST_CLAIM",
        ] {
            assert_eq!(
                CustomCode::parse(code),
                Err(super::super::CustomCodeRefused::ReservedName(code)),
                "{code}"
            );
        }
    }

    /// A run can end with each of these codes, so a declared error with one of them would read as that end. The
    /// list comes from the code enums: a new end code is reserved with no change here.
    #[test]
    fn every_end_code_that_the_engine_writes_is_refused_as_a_declared_error_code() {
        let codes = crate::catalog::engine_written_error_codes();
        for expected in [
            "FAILED_BY_OPERATOR",
            "CANCELLED_BY_RUN",
            "DEADLINE_PASSED_BEFORE_ATTEMPT",
        ] {
            assert!(codes.contains(&expected), "{expected}");
        }
        for code in codes {
            assert!(CustomCode::parse(code).is_err(), "{code}");
            assert!(
                super::super::DeclaredErrorCodes::parse([code]).is_err(),
                "{code}"
            );
        }
    }

    /// Python checks the value of a built-in code in `retry_for` too;
    /// each one passes.
    #[test]
    fn every_built_in_code_passes() {
        let values = [
            OperationalCode::CATALOG.members,
            ContractCode::CATALOG.members,
            OutcomeCode::CATALOG.members,
        ]
        .into_iter()
        .flatten()
        .map(|member| member.value);
        for value in values {
            assert_eq!(check_error_code_text(value), Ok(()), "{value}");
        }
    }

    /// A task error code is held to the shape of an error code text, which is
    /// stricter than Python's free text and looser than the retry rule: it has
    /// no exception-class check.
    #[test]
    fn a_task_error_code_is_an_error_code_text_and_not_held_to_the_retry_code_rule() {
        assert!(CustomCode::parse("RATE_LIMITED_ERROR").is_ok());
        assert!(matches!(
            CustomCode::parse("my_user_code"),
            Err(super::super::CustomCodeRefused::Shape(
                ErrorCodeTextRefusal::FirstCharacterNotLetter
            ))
        ));
        assert_eq!(
            check_error_code_text("RateLimitError"),
            Err(CodeTextRefusal::ExceptionClassName)
        );
    }

    #[test]
    fn an_error_code_text_is_one_to_sixty_four_bytes_of_upper_case_digits_and_underscore() {
        let longest = "A".repeat(ERROR_CODE_TEXT_MAX_BYTES);
        let over = "A".repeat(ERROR_CODE_TEXT_MAX_BYTES + 1);
        let cases = [
            ("", ErrorCodeTextRefusal::Empty),
            (
                over.as_str(),
                ErrorCodeTextRefusal::OverBound {
                    bytes: ERROR_CODE_TEXT_MAX_BYTES + 1,
                },
            ),
            ("ab", ErrorCodeTextRefusal::FirstCharacterNotLetter),
            ("9X", ErrorCodeTextRefusal::FirstCharacterNotLetter),
            ("_RATE", ErrorCodeTextRefusal::FirstCharacterNotLetter),
            (
                "A-B",
                ErrorCodeTextRefusal::OutsideCharacterSet { offset: 1 },
            ),
            (
                "A1\u{c4}",
                ErrorCodeTextRefusal::OutsideCharacterSet { offset: 2 },
            ),
            (
                "A\u{c4}",
                ErrorCodeTextRefusal::OutsideCharacterSet { offset: 1 },
            ),
            (
                "A\n",
                ErrorCodeTextRefusal::OutsideCharacterSet { offset: 1 },
            ),
        ];
        for (text, expected) in cases {
            assert_eq!(ErrorCodeText::parse(text).err(), Some(expected), "{text:?}");
        }
        for fits in [longest.as_str(), "A", "Z9_", "RATE_LIMITED_2"] {
            assert_eq!(
                ErrorCodeText::parse(fits).map(|code| code.to_string()),
                Ok(fits.to_owned())
            );
        }
    }

    /// Every code that the engine writes passes the check of the stored
    /// catalog of error codes, so no engine write is refused.
    #[test]
    fn every_code_that_the_engine_writes_is_an_error_code_text() {
        let workflow_codes = [
            crate::workflow_engine::durable::ERROR_CODE_STOPPED_BY_WORKFLOW_CODE,
            crate::workflow_engine::durable::ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING,
            crate::workflow_engine::durable::ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD,
            crate::workflow_engine::durable::ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH,
        ];
        let engine = crate::catalog::engine_written_error_codes();
        assert!(!engine.is_empty());
        for code in engine.into_iter().chain(workflow_codes) {
            assert_eq!(
                ErrorCodeText::parse(code).map(|text| text.to_string()),
                Ok(code.to_owned()),
                "{code}"
            );
        }
    }

    #[test]
    fn a_retry_code_over_sixty_four_bytes_is_refused_by_the_text_rule() {
        let over = "A".repeat(ERROR_CODE_TEXT_MAX_BYTES + 1);
        assert_eq!(
            check_error_code_text(&over),
            Err(CodeTextRefusal::OverBound)
        );
        assert_eq!(
            check_error_code_text(&"A".repeat(ERROR_CODE_TEXT_MAX_BYTES)),
            Ok(())
        );
    }
}
