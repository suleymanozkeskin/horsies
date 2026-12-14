pub mod crash_rule;
pub mod declared_options;
pub mod error;
pub mod exception_text;
pub mod execution;
pub mod fencing;
pub mod fn_trait;
pub mod info;
pub mod options;
pub mod result;
pub(crate) mod result_blocks;
pub mod seat_relay;
pub mod send_types;

pub use crash_rule::ProcessLossRetryCoverage;
pub use declared_options::{
    check_explicit_execution_mode, check_max_attempts, MissingExecutionMode,
};
pub use error::{
    error_code_label, BuiltInTaskCode, ContractCode, CustomCode, CustomCodeRefused,
    DeclaredCodeRefusal, DeclaredCodesRefused, DeclaredErrorCode, DeclaredErrorCodes,
    ErrorCodeLabel, ExceptionRecord, OperationalCode, OutcomeCode, RetrievalCode,
    StoredErrorRefused, SubWorkflowFailure, TaskError, TaskErrorCode, TaskErrorKind,
    UNDECLARED_LABEL,
};
pub use exception_text::{EXCEPTION_CUT_MARK, MAX_EXCEPTION_TEXT_BYTES, MAX_TRACEBACK_BYTES};
pub use execution::{
    Execution, ExecutionClass, ExplicitExecutionMode, GraceUse, InvalidExecution, TimeoutUse,
};
pub use fencing::{
    AttemptPlace, ClaimedPlace, FencingToken, FencingTokenRefused, TaskAttempt, TaskAttemptRefused,
};
pub use fn_trait::{AsyncTaskFn, BlockingTaskFn, RawTaskResult, RegisteredTask};
pub use info::{
    AttemptStopCause, InvocationKind, ResultSlot, SupersededAttemptFacts, TaskAttemptInfo,
    TaskEndFacts, TaskInfo, TaskRunOrigin,
};
pub use options::{
    check_cancel_grace_ms, BackoffStrategy, CancelGraceOutOfRange, RetryConfig, RetryConfigError,
    RetryPolicy, RetryPolicyError, TaskOptions, DEFAULT_CANCEL_GRACE_MS,
    DEFAULT_FIXED_JITTER_PERCENT, MAX_MAX_ATTEMPTS, MIN_MAX_ATTEMPTS,
};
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

    #[test]
    fn explicit_execution_mode_maps_bijectively_to_db_and_registry() {
        assert_eq!(ExplicitExecutionMode::ALL.len(), 3);
        for (code, mode) in [
            (1_i16, ExplicitExecutionMode::Isolated),
            (2_i16, ExplicitExecutionMode::SharedAsync),
            (3_i16, ExplicitExecutionMode::SharedThread),
        ] {
            assert_eq!(mode.to_db_code(), code);
            assert_eq!(ExplicitExecutionMode::from_db_code(code), Some(mode));
            assert_eq!(
                ExplicitExecutionMode::from_registry_mode(mode.to_registry_mode()),
                mode
            );
            assert_eq!(
                ExplicitExecutionMode::from_execution(mode.into_execution()),
                mode
            );
        }
        assert_eq!(ExplicitExecutionMode::from_db_code(0), None);
        assert_eq!(ExplicitExecutionMode::from_db_code(4), None);
        assert!(check_explicit_execution_mode(None).is_err());
        assert_eq!(
            check_explicit_execution_mode(Some(ExplicitExecutionMode::SharedAsync)),
            Ok(ExplicitExecutionMode::SharedAsync)
        );
    }

    #[test]
    fn retry_config_bounds_fixed_jitter_default_and_codes_only_rules() {
        assert_eq!(RetryConfig::none().max_attempts(), 1);
        assert!(RetryConfig::none().validate().is_ok());

        let fixed = RetryConfig::fixed(
            vec![5, 10, 30],
            vec![BuiltInCode::TaskTimeout.as_str().to_owned()],
        )
        .unwrap();
        assert_eq!(fixed.max_attempts(), 4);
        assert!(matches!(
            fixed,
            RetryConfig::Fixed {
                jitter_percent: 0,
                ..
            }
        ));

        let max_fixed = RetryConfig::fixed(
            vec![1; options::MAX_RETRIES as usize],
            vec!["CUSTOM_ERR".to_owned()],
        )
        .unwrap();
        assert_eq!(max_fixed.max_attempts(), MAX_MAX_ATTEMPTS);
        assert!(RetryConfig::fixed(
            vec![1; options::MAX_RETRIES as usize + 1],
            vec!["CUSTOM_ERR".to_owned()]
        )
        .is_err());

        assert_eq!(
            RetryConfig::fixed(vec![1], vec![]),
            Err(RetryConfigError::EmptyRetryCodes)
        );
        assert!(RetryConfig::fixed(
            vec![1],
            vec![BuiltInCode::DeadlinePassedBeforeAttempt.as_str().to_owned()]
        )
        .is_err());
        assert!(RetryConfig::fixed(
            vec![1],
            vec![BuiltInCode::StoredInputUnreadable.as_str().to_owned()]
        )
        .is_err());

        assert!(RetryConfig::exponential(2, 1, 0, None, vec!["E".to_owned()]).is_err());
        assert!(RetryConfig::exponential(2, 0, 0, None, vec!["E".to_owned()]).is_err());
        let exp = RetryConfig::exponential(2, MAX_MAX_ATTEMPTS, 25, Some(60), vec!["E".to_owned()])
            .unwrap();
        assert_eq!(exp.max_attempts(), MAX_MAX_ATTEMPTS);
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

        for code in 1..=7_i16 {
            let origin = TaskRunOrigin::from_db_code(code).unwrap();
            assert_eq!(origin.to_db_code(), code);
        }
        assert!(TaskRunOrigin::WorkflowStep.has_workflow_owner());
        assert!(!TaskRunOrigin::SentByDurableFunction.has_workflow_owner());
        assert!(TaskRunOrigin::SentByDurableFunction.allows_idempotency_key());
        assert!(!TaskRunOrigin::WorkflowStep.allows_idempotency_key());

        for code in 1..=3_i16 {
            let inv = InvocationKind::from_db_code(code).unwrap();
            assert_eq!(inv.to_db_code(), code);
        }
        assert!(InvocationKind::Queued.uses_attempt_queue());
        assert!(!InvocationKind::Inline.uses_attempt_queue());
        assert!(!InvocationKind::DatabaseStep.uses_attempt_queue());

        let zero = SendOnce::new("order-123", 0).unwrap();
        assert_eq!(zero.keep_secs, Some(0));
        assert!(!zero.is_forever());

        let ninety_days = 90 * 86_400;
        let long = SendOnce::new("k".repeat(255), ninety_days).unwrap();
        assert_eq!(long.keep_secs, Some(ninety_days));
        assert!(!long.is_forever());

        let forever = SendOnce::forever("order-forever").unwrap();
        assert_eq!(forever.keep_secs, None);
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
        assert_eq!(cov.retried_process_loss_count, 8);
    }
}
