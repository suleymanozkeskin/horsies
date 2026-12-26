pub mod crash_rule;
pub mod declared_options;
pub mod error;
pub mod exception_text;
pub mod execution;
pub mod fencing;
pub mod fn_trait;
pub mod info;
pub mod lineage;
pub mod options;
pub mod output_limit;
pub mod result;
pub(crate) mod result_blocks;
pub mod seat_relay;
pub mod send_types;
pub(crate) mod unstorable_result;

pub use crash_rule::ProcessLossRetryCoverage;
pub use declared_options::check_max_attempts;
pub use error::{
    error_code_label, BuiltInTaskCode, CatalogOnlyCode, ContractCode, CustomCode,
    CustomCodeRefused, DeclaredCodeRefusal, DeclaredCodesRefused, DeclaredErrorCode,
    DeclaredErrorCodes, ErrorCodeLabel, ExceptionRecord, OperationalCode, OutcomeCode,
    StoredErrorRefused, SubWorkflowFailure, TaskError, TaskErrorCode, TaskErrorKind,
    UNDECLARED_LABEL,
};
pub use exception_text::{EXCEPTION_CUT_MARK, MAX_EXCEPTION_TEXT_BYTES, MAX_TRACEBACK_BYTES};
pub use execution::{
    ExecutionMode, GraceUse, InvalidExecution, OnStopRequest, ReportedExecution, TimeoutUse,
};
pub use fencing::{
    AttemptPlace, ClaimedPlace, FencingToken, FencingTokenRefused, TaskAttempt, TaskAttemptRefused,
    TestRunPlace,
};
pub use fn_trait::{
    AsyncTaskFn, BlockingTaskFn, HostSeat, HostSeatRefused, HostSeatStart, RawTaskResult,
    RegisteredTask,
};
pub use info::{
    AttemptStopCause, InvocationKind, ResultSlot, SupersededAttemptFacts, TaskAttemptInfo,
    TaskEndFacts, TaskInfo, TaskRunOrigin,
};
pub use lineage::{AttemptLineage, AttemptOrigin, RerunEpoch, RerunEpochOutsideCheck, RootOrigin};
pub use options::{
    check_cancel_grace_micros, BackoffStrategy, CancelGraceOutOfRange, RetryPolicy,
    RetryPolicyError, TaskOptions, DEFAULT_CANCEL_GRACE_MICROS, DEFAULT_FIXED_JITTER_PERCENT,
    MAX_JITTER_PERCENT, MAX_MAX_ATTEMPTS, MAX_RETRY_DURATION_MICROS, MIN_MAX_ATTEMPTS,
    MIN_RETRY_INTERVAL_MICROS,
};
pub use output_limit::{
    OutputLimit, TaskOutputLimit, DEFAULT_OUTPUT_LIMIT_BYTES, OUTPUT_CHUNK_ROW_BYTES,
    OUTPUT_LIMIT_MAXIMUM_BYTES,
};
pub(crate) use output_limit::{StoredOutputLimit, UNLIMITED_OUTPUT_TEXT};
pub use result::TaskResult;
pub use result_blocks::{
    result_over_bound_envelope_text, result_over_bound_message, RefusedOutcome, ResultBlocks,
    ResultOverBound, MAX_RESULT_VALUE_BYTES, MIN_STORED_SIZE, REFUSED_ERROR_CODE_KEY,
    REFUSED_OUTCOME_ERROR, REFUSED_OUTCOME_KEY, REFUSED_OUTCOME_VALUE, RESULT_OVER_BOUND_BYTES_KEY,
    RESULT_OVER_BOUND_TASK_NAME_KEY,
};
pub use seat_relay::SeatRelayCode;
pub use send_types::{
    DeadlineScope, EnqueueFailureCause, SendOnce, SendOnceError, SentKey, TaskSendError,
    TaskSendErrorCode, TaskSendPayload, TaskSendResult,
};

#[cfg(test)]
mod model_tests {
    use super::*;
    use crate::catalog::{BuiltInCode, PROCESS_LOSS_CODES};

    /// The one execution mode type maps each stored code and each stored
    /// text to its mode and back, and refuses every other code and text.
    #[test]
    fn each_execution_mode_has_one_stored_code_and_one_stored_text() {
        for (code, text, mode) in [
            (1_i16, "ISOLATED", ExecutionMode::Isolated),
            (2_i16, "SHARED_ASYNC", ExecutionMode::SharedAsync),
            (3_i16, "SHARED_THREAD", ExecutionMode::SharedThread),
        ] {
            assert_eq!(mode.to_db_code(), code);
            assert_eq!(ExecutionMode::from_db_code(code), Some(mode));
            assert_eq!(mode.as_str(), text);
            assert_eq!(ExecutionMode::from_stored(text), Some(mode));
        }
        assert_eq!(ExecutionMode::ALL.len(), 3);
        assert_eq!(ExecutionMode::from_db_code(0), None);
        assert_eq!(ExecutionMode::from_db_code(4), None);
        assert_eq!(ExecutionMode::from_stored("isolated"), None);
    }

    #[test]
    fn retry_policy_bounds_fixed_jitter_default_and_subsecond_rules() {
        let fixed = RetryPolicy::fixed_intervals(
            vec![
                std::time::Duration::from_secs(5),
                std::time::Duration::from_secs(10),
                std::time::Duration::from_secs(30),
            ],
            DEFAULT_FIXED_JITTER_PERCENT,
        )
        .unwrap();
        assert_eq!(fixed.max_attempts(), 4);
        assert_eq!(fixed.jitter_percent, 0);

        let max_fixed =
            RetryPolicy::fixed_constant(std::time::Duration::from_secs(1), options::MAX_RETRIES, 0)
                .unwrap();
        assert_eq!(max_fixed.max_attempts(), MAX_MAX_ATTEMPTS);
        assert!(RetryPolicy::fixed_constant(
            std::time::Duration::from_secs(1),
            options::MAX_RETRIES + 1,
            0,
        )
        .is_err());

        assert!(RetryPolicy::exponential(std::time::Duration::from_secs(2), 0, 0).is_err());
        let exp = RetryPolicy::exponential(
            std::time::Duration::from_millis(1_500),
            options::MAX_RETRIES,
            25,
        )
        .unwrap()
        .with_max_delay(std::time::Duration::from_secs(2 * 86_400))
        .unwrap();
        assert_eq!(exp.max_attempts(), MAX_MAX_ATTEMPTS);
        assert_eq!(exp.intervals_micros, vec![1_500_000]);
        assert_eq!(exp.max_delay_micros, Some(172_800_000_000));
        assert!(check_max_attempts(1).is_ok());
        assert!(check_max_attempts(21).is_ok());
        assert!(check_max_attempts(MAX_MAX_ATTEMPTS).is_ok());
        assert!(check_max_attempts(0).is_err());
        assert!(check_max_attempts(-1).is_err());
    }

    #[test]
    fn deadline_scope_origin_invocation_and_send_once_validate_bounds() {
        assert_eq!(DeadlineScope::BeforeFirstAttempt.to_db_code(), 1);
        assert_eq!(DeadlineScope::BeforeEveryAttempt.to_db_code(), 2);
        assert_eq!(
            DeadlineScope::from_db_code(1),
            Some(DeadlineScope::BeforeFirstAttempt)
        );
        assert_eq!(
            DeadlineScope::from_db_code(2),
            Some(DeadlineScope::BeforeEveryAttempt)
        );
        assert_eq!(DeadlineScope::from_db_code(3), None);

        for code in 1..=8_i16 {
            let origin = TaskRunOrigin::from_db_code(code).unwrap();
            assert_eq!(origin.to_db_code(), code);
        }
        assert!(TaskRunOrigin::WorkflowStep.has_workflow_owner());
        assert!(!TaskRunOrigin::SentByDurableFunction.has_workflow_owner());
        assert!(!TaskRunOrigin::SentByTaskRun.has_workflow_owner());
        assert!(TaskRunOrigin::SentByDurableFunction.allows_idempotency_key());
        assert!(TaskRunOrigin::SentByTaskRun.allows_idempotency_key());
        assert!(!TaskRunOrigin::WorkflowStep.allows_idempotency_key());

        for code in 1..=3_i16 {
            let inv = InvocationKind::from_db_code(code).unwrap();
            assert_eq!(inv.to_db_code(), code);
        }
        assert!(InvocationKind::Queued.uses_attempt_queue());
        assert!(!InvocationKind::Inline.uses_attempt_queue());
        assert!(!InvocationKind::DatabaseStep.uses_attempt_queue());

        let zero = SendOnce::new("order-123", 0).unwrap();
        assert_eq!(zero.keep_micros, Some(0));
        assert!(!zero.is_forever());

        let subsecond = SendOnce::from_micros("order-subsec", 1_500_000).unwrap();
        assert_eq!(subsecond.keep_micros, Some(1_500_000));
        assert!(!subsecond.is_forever());

        let ninety_days = 90 * 86_400;
        let long = SendOnce::new("k".repeat(255), ninety_days).unwrap();
        assert_eq!(long.keep_micros, Some(ninety_days * 1_000_000));
        assert!(!long.is_forever());

        let forever = SendOnce::forever("order-forever").unwrap();
        assert_eq!(forever.keep_micros, None);
        assert!(forever.is_forever());

        assert!(SendOnce::new("", 0).is_err());
        assert!(SendOnce::new("k".repeat(256), 0).is_err());
        assert!(SendOnce::forever("").is_err());
        assert!(SendOnce::forever("k".repeat(256)).is_err());
        assert_eq!(
            SendOnce::new("ok", u64::MAX),
            Err(SendOnceError::KeepOverflow { actual: u64::MAX })
        );
    }

    #[test]
    fn task_error_interoperates_with_built_in_and_custom_codes() {
        let built = TaskError::from_built_in_code(BuiltInCode::AttemptLostWithWorker, "lost");
        assert_eq!(
            built.built_in_code(),
            Some(BuiltInCode::AttemptLostWithWorker)
        );
        assert_eq!(built.custom_code(), None);

        let custom =
            TaskError::from_custom_code(CustomCode::parse("PAYMENT_DECLINED").unwrap(), "no funds");
        assert_eq!(custom.built_in_code(), None);
        assert_eq!(
            custom.custom_code().map(CustomCode::as_str),
            Some("PAYMENT_DECLINED")
        );

        let all_loss: Vec<String> = PROCESS_LOSS_CODES
            .iter()
            .map(|c| c.as_str().to_owned())
            .collect();
        let cov = ProcessLossRetryCoverage::of_codes(&all_loss);
        assert!(!cov.own_crash_retried);
        assert!(cov.all_process_losses_retried);
        assert_eq!(cov.retried_process_loss_count, 10);
    }
}
