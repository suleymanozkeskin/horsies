//! The end of a task body that names a built-in code.
//!
//! Five built-in codes describe a fault that the client judges: the value that
//! the body returned does not fit the declared type, or it fits and breaks a
//! rule of a stored value, the body returned no task result, the stored input does not read as the input
//! type, or the text of the returned value passed the limit of a stored value
//! while the client encoded it. The core judges the size of every value too: the
//! client only stops early. Every other built-in code is the core's to give. One
//! rule for every client, so the Python and the TypeScript bridges give the
//! same end.

#![deny(
    clippy::too_many_lines,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason
)]

use perennial_core_model::catalog::BuiltInCode;
use perennial_core_model::core::task::fn_trait::RawTaskResult;
use perennial_core_model::core::task::{ClientEnd, TaskError};

/// The end of a task body whose answer names the built-in code `code`.
///
/// `RETURN_TYPE_MISMATCH`, `RETURN_NOT_A_TASK_RESULT`,
/// `RESULT_DOES_NOT_READ_BACK`, `RETURN_VALUE_NOT_STORABLE` and
/// `STORED_INPUT_UNREADABLE` end the attempt with that code and `message`.
/// `RESULT_TOO_LARGE` does too: a client gives it for a result or error data
/// over the stored value bound, which it does not send.
/// Any other built-in code ends it `ATTEMPT_LOST_CLIENT_DEFECT`, with a
/// message that names the refused code: a body cannot claim an end that the
/// core gives, and only the code of a client can send it. Pure.
pub fn task_body_built_in_end(code: BuiltInCode, message: String) -> RawTaskResult {
    match code {
        BuiltInCode::ReturnTypeMismatch
        | BuiltInCode::ReturnNotATaskResult
        | BuiltInCode::ResultDoesNotReadBack
        | BuiltInCode::ReturnValueNotStorable
        | BuiltInCode::StoredInputUnreadable
        | BuiltInCode::ResultTooLarge => {
            RawTaskResult::Err(TaskError::from_built_in_code(code, message))
        }
        BuiltInCode::UnhandledException
        | BuiltInCode::TaskRunRecordUnreadable
        | BuiltInCode::TaskRunBeginRefused
        | BuiltInCode::TaskTimeout
        | BuiltInCode::TaskStuck
        | BuiltInCode::TaskStuckAfterReturn
        | BuiltInCode::InlineStepStoppedByWakeUpTimeLimit
        | BuiltInCode::InlineStepStoppedByDatabaseFailure
        | BuiltInCode::StepTransactionAborted
        | BuiltInCode::AttemptCrashedItsChildProcess
        | BuiltInCode::AttemptPassedChildMemoryLimit
        | BuiltInCode::AttemptLostWithSharedChildProcess
        | BuiltInCode::AttemptLostWhenReusedChildProcessDied
        | BuiltInCode::AttemptLostWithWorker
        | BuiltInCode::AttemptLostNotHeldByWorker
        | BuiltInCode::AttemptLostAtWorkerShutdown
        | BuiltInCode::AttemptLostSeatLeaseExpired
        | BuiltInCode::AttemptLostSeatDefect
        | BuiltInCode::AttemptLostSeatStartTimedOut
        | BuiltInCode::AttemptLostSeatStartFailed
        | BuiltInCode::AttemptLostBeforeBodyStart
        | BuiltInCode::AttemptLostAsChildProcessEnded
        | BuiltInCode::AttemptLostAfterBodyReturned
        | BuiltInCode::AttemptLostClientDefect
        | BuiltInCode::NeighbourBlockedLoop
        | BuiltInCode::NeighbourStuck
        | BuiltInCode::TaskBlockedEventLoop
        | BuiltInCode::StepInputRefused
        | BuiltInCode::RunLimitFull
        | BuiltInCode::ChildDepthLimitReached
        | BuiltInCode::SignalWaitTimedOut
        | BuiltInCode::UnhandledFailedOutcome
        | BuiltInCode::FailedOutcomeReturned
        | BuiltInCode::UnhandledMaybeOutcome
        | BuiltInCode::WorkerResolutionError
        | BuiltInCode::ReturnTextNotJson
        | BuiltInCode::ResultRefusedByValueCodec
        | BuiltInCode::ResultRefusedByDatabase
        | BuiltInCode::ResultEncodeRaised
        | BuiltInCode::TaskCancelled
        | BuiltInCode::ValueTooLargeToRecord
        | BuiltInCode::ValueTooLargeToPublish => end_of_a_refused_code(code),
    }
}

/// The end of a body that claims `code`, an end that only the core gives: a
/// defect of the client that sent it. Pure.
fn end_of_a_refused_code(code: BuiltInCode) -> RawTaskResult {
    RawTaskResult::Err(TaskError::of_client_end(
        ClientEnd::ClientDefect,
        format!("a body cannot end with the built-in code {}", code.as_str()),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn code_of(end: &RawTaskResult) -> Option<BuiltInCode> {
        match end {
            RawTaskResult::Err(error) => error.built_in_code(),
            other @ (RawTaskResult::Ok(_)
            | RawTaskResult::OverBound(_)
            | RawTaskResult::StopRequested) => {
                panic!("expected a failed end, got {other:?}")
            }
        }
    }

    #[test]
    fn the_codes_that_a_client_judges_end_the_attempt_with_that_code() {
        for code in [
            BuiltInCode::ReturnTypeMismatch,
            BuiltInCode::ReturnNotATaskResult,
            BuiltInCode::ResultDoesNotReadBack,
            BuiltInCode::ReturnValueNotStorable,
            BuiltInCode::StoredInputUnreadable,
            BuiltInCode::ResultTooLarge,
        ] {
            let end = task_body_built_in_end(code, "why".to_owned());
            assert_eq!(code_of(&end), Some(code));
        }
    }

    #[test]
    fn every_other_built_in_code_ends_as_a_client_defect_and_names_the_refused_code() {
        let end = task_body_built_in_end(BuiltInCode::TaskTimeout, "late".to_owned());
        assert_eq!(code_of(&end), Some(BuiltInCode::AttemptLostClientDefect));
        let RawTaskResult::Err(error) = end else {
            panic!("a failed end");
        };
        assert!(
            error
                .message
                .as_deref()
                .is_some_and(|text| text.contains("TASK_TIMEOUT")),
            "{error:?}"
        );
    }
}
