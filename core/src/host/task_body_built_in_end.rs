//! The end of a task body that names a built-in code.
//!
//! Three built-in codes describe a fault that only the client can judge: the
//! value that the body returned does not fit the declared type (or cannot be
//! encoded), the body returned no task result, or the stored input does not
//! read as the input type. Every other built-in code is the core's to give. One
//! rule for every client, so the Python and the TypeScript bridges give the
//! same end.

#![deny(
    clippy::too_many_lines,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason
)]

use crate::catalog::BuiltInCode;
use crate::core::task::fn_trait::RawTaskResult;
use crate::core::task::{OperationalCode, TaskError};

/// The end of a task body whose answer names the built-in code `code`.
///
/// `RETURN_TYPE_MISMATCH`, `RETURN_NOT_A_TASK_RESULT` and
/// `STORED_INPUT_UNREADABLE` end the attempt with that code and `message`.
/// Any other built-in code ends it `UNHANDLED_EXCEPTION`, with a message that
/// names the refused code: a body cannot claim an end that the core gives.
/// Pure.
pub fn task_body_built_in_end(code: BuiltInCode, message: String) -> RawTaskResult {
    match code {
        BuiltInCode::ReturnTypeMismatch
        | BuiltInCode::ReturnNotATaskResult
        | BuiltInCode::StoredInputUnreadable => {
            RawTaskResult::Err(TaskError::from_built_in_code(code, message))
        }
        BuiltInCode::UnhandledException
        | BuiltInCode::TaskRunRecordUnreadable
        | BuiltInCode::ResultTooLarge
        | BuiltInCode::TaskTimeout
        | BuiltInCode::TaskStuck
        | BuiltInCode::InlineStepStoppedByWakeUpTimeLimit
        | BuiltInCode::InlineStepStoppedByDatabaseFailure
        | BuiltInCode::StepTransactionAborted
        | BuiltInCode::AttemptCrashedItsChildProcess
        | BuiltInCode::AttemptLostWithSharedChildProcess
        | BuiltInCode::AttemptLostWhenReusedChildProcessDied
        | BuiltInCode::AttemptLostWithWorker
        | BuiltInCode::AttemptLostAtWorkerShutdown
        | BuiltInCode::AttemptLostSeatLeaseExpired
        | BuiltInCode::AttemptLostSeatDefect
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
        | BuiltInCode::TaskException
        | BuiltInCode::WorkerCrashed
        | BuiltInCode::DatabaseError
        | BuiltInCode::WorkerResolutionError
        | BuiltInCode::WorkerSerializationError
        | BuiltInCode::ResultDeserializationError
        | BuiltInCode::RunEnqueueFailed
        | BuiltInCode::ChildGraphLoadFailed
        | BuiltInCode::RunRecoveryLimitReached
        | BuiltInCode::ChildGraphDepthLimitReached
        | BuiltInCode::TaskBlockedLoop
        | BuiltInCode::RunStartIncomplete
        | BuiltInCode::StartRefused
        | BuiltInCode::GraphContextMissingId
        | BuiltInCode::NodeNotInContext
        | BuiltInCode::NoTypeAvailable
        | BuiltInCode::WaitTimeout
        | BuiltInCode::TaskNotFound
        | BuiltInCode::RunNotFound
        | BuiltInCode::NodeNotFound
        | BuiltInCode::ResultNotAvailable
        | BuiltInCode::ResultNotReady
        | BuiltInCode::AsyncContext
        | BuiltInCode::InvalidInput
        | BuiltInCode::WaitInsideTask
        | BuiltInCode::UnknownCustomCode
        | BuiltInCode::TaskCancelled
        | BuiltInCode::TaskExpired
        | BuiltInCode::RunExpired
        | BuiltInCode::RunFailed
        | BuiltInCode::RunCancelled
        | BuiltInCode::ChildRunFailed
        | BuiltInCode::RunSuccessCaseNotMet
        | BuiltInCode::RunOutputSkipped
        | BuiltInCode::ValueTooLargeToRecord
        | BuiltInCode::ValueTooLargeToPublish => end_of_a_refused_code(code),
    }
}

/// The end of a body that claims `code`, an end that only the core gives. Pure.
fn end_of_a_refused_code(code: BuiltInCode) -> RawTaskResult {
    RawTaskResult::Err(TaskError::built_in(
        OperationalCode::UnhandledException,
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
    fn the_three_codes_that_a_client_judges_end_the_attempt_with_that_code() {
        for code in [
            BuiltInCode::ReturnTypeMismatch,
            BuiltInCode::ReturnNotATaskResult,
            BuiltInCode::StoredInputUnreadable,
        ] {
            let end = task_body_built_in_end(code, "why".to_owned());
            assert_eq!(code_of(&end), Some(code));
        }
    }

    #[test]
    fn every_other_built_in_code_ends_unhandled_and_names_the_refused_code() {
        let end = task_body_built_in_end(BuiltInCode::TaskTimeout, "late".to_owned());
        assert_eq!(code_of(&end), Some(BuiltInCode::UnhandledException));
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
