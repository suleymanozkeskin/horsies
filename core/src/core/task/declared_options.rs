//! The check of the options that a client declares for one task, before any
//! send: the retry policy and the codes that retry the task, the timeout,
//! the execution class and the cancel grace.
//!
//! - One copy of these rules for each client that checks a declaration at
//!   run time. Each refusal has one catalog code
//!   ([`DeclaredOptionRefusal::error_code`]). The client writes the text of
//!   a refusal with the names and the syntax of its own declaration.
//! - The class rules are the facts [`ExecutionMode::timeout_use`] and
//!   [`ExecutionMode::grace_use`], which the checks of stored options at a send
//!   (`check_shared_timeout`, `stored_execution`) read too. The bounds are
//!   [`MIN_TASK_TIMEOUT_MICROS`], [`check_cancel_grace_micros`] and the constructors of
//!   [`RetryPolicy`]. Every length is whole microseconds in a `u64`; a timeout
//!   is at most [`MAX_TASK_TIMEOUT_MICROS`](crate::MAX_TASK_TIMEOUT_MICROS).
//! - Python reference: the `TaskOptions` and `RetryPolicy` models and
//!   `check_execution_rules` (`clients/python/perennial/core/task_decorator.py`).
//! - Pure: does no I/O and logs nothing.

use std::time::Duration;

use crate::catalog::BuiltInCode;

use super::error::{
    check_error_code_text, BuiltInTaskCode, CodeTextRefusal, CustomCode, CustomCodeRefused,
    TaskErrorCode,
};
use super::execution::{ExecutionMode, GraceUse, TimeoutUse};
use super::options::{
    check_cancel_grace_micros, retries_of_attempts, DatabaseStepOptions, RetryPolicy,
    RetryPolicyError, TaskOptions, DEFAULT_CANCEL_GRACE_MICROS, MAX_MAX_ATTEMPTS, MIN_MAX_ATTEMPTS,
};
use super::output_limit::TaskOutputLimit;

/// Validate `max_attempts` against `perennial_task_runs_max_attempts_range` (`1..=32,767`).
///
/// `MAX_MAX_ATTEMPTS` equals `i16::MAX`, so every `i16` satisfies the upper ceiling.
pub const fn check_max_attempts(max_attempts: i16) -> Result<i16, RetryPolicyError> {
    const _: () = assert!(MAX_MAX_ATTEMPTS == i16::MAX);
    match max_attempts >= MIN_MAX_ATTEMPTS {
        true => Ok(max_attempts),
        false => Err(RetryPolicyError::MaxRetriesOutOfRange(
            max_attempts.unsigned_abs() as u32,
        )),
    }
}
use crate::core::error::EngineErrorCode;
use crate::worker::retry::{MAX_TASK_TIMEOUT_MICROS, MIN_TASK_TIMEOUT_MICROS};

/// A length in whole microseconds that a task declares, or none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeclaredMicroseconds {
    /// The task declares none.
    NotSet,
    /// The task declares this many microseconds.
    Set(u64),
}

/// The longest wait between two retries of an exponential policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeclaredMaxDelay {
    /// No cap: the wait doubles with each retry.
    NoCap,
    /// At most this duration (whole microseconds, positive).
    Duration(Duration),
}

/// The retry policy that a task declares, with the codes that retry the
/// task, each as its text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredRetry {
    /// The task does not retry.
    NoRetry,
    /// One wait per retry (or one constant wait repeated for each retry),
    /// each at least 1 second (whole microseconds).
    Fixed {
        intervals: Vec<Duration>,
        /// The attempts as the client declares them (the first attempt and
        /// its retries); the check refuses a count outside
        /// [`super::options::RETRY_POLICY_ATTEMPTS_MINIMUM`] to
        /// [`super::options::RETRY_POLICY_ATTEMPTS_MAXIMUM`].
        max_attempts: i64,
        jitter_percent: u8,
        retry_for: Vec<String>,
    },
    /// A base wait (at least 1 second, whole microseconds) that doubles with each retry.
    Exponential {
        base: Duration,
        /// The attempts as the client declares them, as for `Fixed`.
        max_attempts: i64,
        jitter_percent: u8,
        max_delay: DeclaredMaxDelay,
        retry_for: Vec<String>,
    },
}

/// The custom codes that may retry a task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryCodeScope {
    /// Any custom code: the task declares no list of its codes.
    AnyCustomCode,
    /// Only a code of the task's declared list.
    Declared(Vec<String>),
}

/// The options of one task, as a client declares them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredTaskOptions {
    pub task_name: String,
    pub queue: String,
    pub execution: ExecutionMode,
    pub timeout_micros: DeclaredMicroseconds,
    pub cancel_grace_micros: DeclaredMicroseconds,
    pub output_limit: TaskOutputLimit,
    pub retry: DeclaredRetry,
    pub retry_codes: RetryCodeScope,
}

/// Why a declared option is refused: the rule, and the part of the
/// declaration that breaks it. Each refusal has one catalog code.
#[derive(Debug, Clone)]
pub enum DeclaredOptionRefusal {
    /// The retry policy breaks a rule of [`RetryPolicy`] (`TASK_INVALID_OPTIONS`).
    RetryPolicy(RetryPolicyError),
    /// A retry policy names no code that retries the task (`TASK_RETRY_WITHOUT_CODE`).
    NoRetryCode,
    /// A retry code breaks the text rule of retry matching (`TASK_RETRY_CODE_TEXT_INVALID`).
    RetryCodeText {
        code: String,
        refusal: CodeTextRefusal,
    },
    /// A retry code is neither a built-in code nor a custom code (`TASK_RETRY_CODE_NOT_CUSTOM_CODE`).
    RetryCodeNotCustomCode { refused: CustomCodeRefused },
    /// A custom retry code that the task's declared list does not hold
    /// (`TASK_RETRY_CODE_NOT_DECLARED`).
    RetryCodeNotDeclared { retry_code: String },
    /// A timeout below [`MIN_TASK_TIMEOUT_MICROS`] (`TASK_TIMEOUT_BELOW_MINIMUM`).
    TimeoutBelowMinimum,
    /// A timeout above [`MAX_TASK_TIMEOUT_MICROS`] (`TASK_TIMEOUT_ABOVE_MAXIMUM`).
    TimeoutAboveMaximum,
    /// A class that needs a timeout, with none (`TASK_SHARED_EXECUTION_REQUIRES_TIMEOUT`).
    SharedClassWithoutTimeout { execution: ExecutionMode },
    /// A grace on a class that takes none, `SHARED_THREAD` (`TASK_CANCEL_GRACE_REQUIRES_SHARED_ASYNC`).
    GraceNotTaken { execution: ExecutionMode },
    /// A grace outside the bounds of [`check_cancel_grace_micros`] (`TASK_CANCEL_GRACE_OUT_OF_RANGE`).
    GraceOutOfRange { execution: ExecutionMode },
}

impl DeclaredOptionRefusal {
    /// The catalog code of the refusal.
    pub(crate) fn error_code(&self) -> EngineErrorCode {
        match self {
            Self::RetryPolicy(_) => EngineErrorCode::TaskInvalidOptions,
            Self::NoRetryCode => EngineErrorCode::TaskRetryWithoutCode,
            Self::RetryCodeText { .. } => EngineErrorCode::TaskRetryCodeTextInvalid,
            Self::RetryCodeNotCustomCode { .. } => EngineErrorCode::TaskRetryCodeNotCustomCode,
            Self::RetryCodeNotDeclared { .. } => EngineErrorCode::TaskRetryCodeNotDeclared,
            Self::TimeoutBelowMinimum => EngineErrorCode::TaskTimeoutBelowMinimum,
            Self::TimeoutAboveMaximum => EngineErrorCode::TaskTimeoutAboveMaximum,
            Self::SharedClassWithoutTimeout { .. } => {
                EngineErrorCode::TaskSharedExecutionRequiresTimeout
            }
            Self::GraceNotTaken { .. } => EngineErrorCode::TaskCancelGraceRequiresSharedAsync,
            Self::GraceOutOfRange { .. } => EngineErrorCode::TaskCancelGraceOutOfRange,
        }
    }
}

/// The options of one database step task, as a client declares them: a
/// database step has no queue, no execution class and no cancel grace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredDatabaseStepOptions {
    pub task_name: String,
    /// The timeout, in microseconds: at least [`MIN_TASK_TIMEOUT_MICROS`].
    pub timeout_micros: u64,
    pub retry: DeclaredRetry,
    pub retry_codes: RetryCodeScope,
}

/// The core's options of a database step task, or every refusal of its
/// declaration: the retry policy, the codes that retry the task (in their
/// order), the timeout. Pure.
pub fn check_declared_database_step_options(
    declared: DeclaredDatabaseStepOptions,
) -> Result<DatabaseStepOptions, Vec<DeclaredOptionRefusal>> {
    let retry = checked_retry(&declared.retry, &declared.retry_codes);
    let timeout = match declared.timeout_micros < MIN_TASK_TIMEOUT_MICROS {
        true => Err(DeclaredOptionRefusal::TimeoutBelowMinimum),
        false => Ok(declared.timeout_micros),
    };
    match (retry, timeout) {
        (Ok(retry), Ok(timeout_micros)) => {
            let (retry_policy, retry_for) = match retry {
                CheckedRetry::NoRetry => (None, None),
                CheckedRetry::Policy { policy, codes } => (Some(policy), Some(codes)),
            };
            Ok(DatabaseStepOptions {
                task_name: declared.task_name,
                retry_for,
                retry_policy,
                timeout_micros,
            })
        }
        (retry, timeout) => Err(retry
            .err()
            .into_iter()
            .flatten()
            .chain(timeout.err())
            .collect()),
    }
}

/// The retry part of a declaration that passed its rules.
#[derive(Debug, Clone)]
enum CheckedRetry {
    NoRetry,
    Policy {
        policy: RetryPolicy,
        codes: Vec<TaskErrorCode>,
    },
}

/// The core's options of a declaration, or every refusal of it.
///
/// Order of the refusals: the retry policy, the codes that retry the task
/// (in their order), the timeout (below the minimum, or none for a class
/// that needs one), the cancel grace. A `SHARED_ASYNC` task that declares no
/// grace takes [`DEFAULT_CANCEL_GRACE_MICROS`]. The options have no deadline
/// (`good_until`): a send adds its own. Pure.
pub fn check_declared_options(
    declared: DeclaredTaskOptions,
) -> Result<TaskOptions, Vec<DeclaredOptionRefusal>> {
    let retry = checked_retry(&declared.retry, &declared.retry_codes);
    let timeout = checked_timeout(declared.execution, declared.timeout_micros);
    let grace = checked_grace(declared.execution, declared.cancel_grace_micros);
    match (retry, timeout, grace) {
        (Ok(retry), Ok(timeout_micros), Ok(cancel_grace_micros)) => {
            let (retry_policy, retry_for) = match retry {
                CheckedRetry::NoRetry => (None, None),
                CheckedRetry::Policy { policy, codes } => (Some(policy), Some(codes)),
            };
            Ok(TaskOptions {
                task_name: declared.task_name,
                queue: Some(declared.queue),
                good_until: None,
                retry_for,
                retry_policy,
                timeout_micros,
                execution: declared.execution,
                cancel_grace_micros,
                output_limit: declared.output_limit,
            })
        }
        (retry, timeout, grace) => Err(retry
            .err()
            .into_iter()
            .flatten()
            .chain(timeout.err())
            .chain(grace.err())
            .collect()),
    }
}

/// The retry policy and its codes, or every refusal of them. Pure.
fn checked_retry(
    retry: &DeclaredRetry,
    scope: &RetryCodeScope,
) -> Result<CheckedRetry, Vec<DeclaredOptionRefusal>> {
    let (policy, codes) = match retry {
        DeclaredRetry::NoRetry => return Ok(CheckedRetry::NoRetry),
        DeclaredRetry::Fixed {
            intervals,
            max_attempts,
            jitter_percent,
            retry_for,
        } => (
            retries_of_attempts(*max_attempts).and_then(|max_retries| {
                RetryPolicy::fixed(intervals.clone(), max_retries, *jitter_percent)
            }),
            retry_for,
        ),
        DeclaredRetry::Exponential {
            base,
            max_attempts,
            jitter_percent,
            max_delay,
            retry_for,
        } => (
            retries_of_attempts(*max_attempts).and_then(|max_retries| {
                exponential_policy(*base, max_retries, *jitter_percent, *max_delay)
            }),
            retry_for,
        ),
    };
    let codes = retry_codes(codes, scope);
    match (policy, codes) {
        (Ok(policy), Ok(codes)) => Ok(CheckedRetry::Policy { policy, codes }),
        (policy, codes) => Err(policy
            .err()
            .map(DeclaredOptionRefusal::RetryPolicy)
            .into_iter()
            .chain(codes.err().into_iter().flatten())
            .collect()),
    }
}

/// An exponential policy with its cap, or the rule that it breaks. Pure.
fn exponential_policy(
    base: Duration,
    max_retries: u32,
    jitter_percent: u8,
    max_delay: DeclaredMaxDelay,
) -> Result<RetryPolicy, RetryPolicyError> {
    let policy = RetryPolicy::exponential(base, max_retries, jitter_percent)?;
    let policy = match max_delay {
        DeclaredMaxDelay::NoCap => policy,
        DeclaredMaxDelay::Duration(cap) => policy.with_max_delay(cap)?,
    };
    policy.validate()?;
    Ok(policy)
}

/// The codes that retry a task, or the refusal of each code that breaks a
/// rule: at least one code; the text rule of retry matching; a code that is
/// not built in is a custom code; with a declared list, a custom code is one of
/// the list. Pure.
fn retry_codes(
    codes: &[String],
    scope: &RetryCodeScope,
) -> Result<Vec<TaskErrorCode>, Vec<DeclaredOptionRefusal>> {
    if codes.is_empty() {
        return Err(vec![DeclaredOptionRefusal::NoRetryCode]);
    }
    let (accepted, refused): (Vec<_>, Vec<_>) = codes
        .iter()
        .map(|code| retry_code(code, scope))
        .partition(Result::is_ok);
    match refused.is_empty() {
        true => Ok(accepted.into_iter().filter_map(Result::ok).collect()),
        false => Err(refused.into_iter().filter_map(Result::err).collect()),
    }
}

/// One code that retries a task, or its refusal. Pure.
fn retry_code(code: &str, scope: &RetryCodeScope) -> Result<TaskErrorCode, DeclaredOptionRefusal> {
    check_error_code_text(code).map_err(|refusal| DeclaredOptionRefusal::RetryCodeText {
        code: code.to_owned(),
        refusal,
    })?;
    if let Some(built_in) = BuiltInTaskCode::parse(code) {
        return Ok(TaskErrorCode::BuiltIn(built_in));
    }
    if let Some(catalog_code) = BuiltInCode::from_str_code(code) {
        return Ok(TaskErrorCode::from_built_in_code(catalog_code));
    }
    let user = CustomCode::parse(code)
        .map_err(|refused| DeclaredOptionRefusal::RetryCodeNotCustomCode { refused })?;
    match scope {
        RetryCodeScope::AnyCustomCode => Ok(TaskErrorCode::Custom(user)),
        RetryCodeScope::Declared(declared) => match declared.iter().any(|known| known == code) {
            true => Ok(TaskErrorCode::Custom(user)),
            false => Err(DeclaredOptionRefusal::RetryCodeNotDeclared {
                retry_code: code.to_owned(),
            }),
        },
    }
}

/// The timeout of a task, or its refusal: a value below the minimum, or
/// none for a class that needs one. Pure.
fn checked_timeout(
    execution: ExecutionMode,
    timeout: DeclaredMicroseconds,
) -> Result<Option<u64>, DeclaredOptionRefusal> {
    match (execution.timeout_use(), timeout) {
        (TimeoutUse::Required, DeclaredMicroseconds::NotSet) => {
            Err(DeclaredOptionRefusal::SharedClassWithoutTimeout { execution })
        }
        (TimeoutUse::Optional, DeclaredMicroseconds::NotSet) => Ok(None),
        (TimeoutUse::Required | TimeoutUse::Optional, DeclaredMicroseconds::Set(micros)) => {
            if micros < MIN_TASK_TIMEOUT_MICROS {
                Err(DeclaredOptionRefusal::TimeoutBelowMinimum)
            } else if micros > MAX_TASK_TIMEOUT_MICROS {
                Err(DeclaredOptionRefusal::TimeoutAboveMaximum)
            } else {
                Ok(Some(micros))
            }
        }
    }
}

/// The cancel grace of a task, or its refusal: a grace on a class that takes
/// none, or a grace outside its bounds. A class that needs a grace and
/// declares none takes the default. Pure.
fn checked_grace(
    execution: ExecutionMode,
    grace: DeclaredMicroseconds,
) -> Result<Option<u64>, DeclaredOptionRefusal> {
    match (execution.grace_use(), grace) {
        (GraceUse::Needed, DeclaredMicroseconds::NotSet) => Ok(Some(DEFAULT_CANCEL_GRACE_MICROS)),
        (GraceUse::Optional | GraceUse::NotTaken, DeclaredMicroseconds::NotSet) => Ok(None),
        (GraceUse::NotTaken, DeclaredMicroseconds::Set(_)) => {
            Err(DeclaredOptionRefusal::GraceNotTaken { execution })
        }
        (GraceUse::Needed | GraceUse::Optional, DeclaredMicroseconds::Set(micros)) => {
            check_cancel_grace_micros(micros)
                .map(Some)
                .map_err(|_out_of_range| DeclaredOptionRefusal::GraceOutOfRange { execution })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::retry::MAX_TASK_TIMEOUT_MICROS;

    /// The declaration of an `ISOLATED` task with no options.
    fn declared() -> DeclaredTaskOptions {
        DeclaredTaskOptions {
            task_name: "charge_payment".to_owned(),
            queue: "default".to_owned(),
            execution: ExecutionMode::Isolated,
            timeout_micros: DeclaredMicroseconds::NotSet,
            cancel_grace_micros: DeclaredMicroseconds::NotSet,
            retry: DeclaredRetry::NoRetry,
            retry_codes: RetryCodeScope::AnyCustomCode,
            output_limit: crate::core::task::TaskOutputLimit::NotDeclared,
        }
    }

    fn accepted(declared: DeclaredTaskOptions) -> TaskOptions {
        check_declared_options(declared).expect("the declaration is accepted")
    }

    fn refusals_of(declared: DeclaredTaskOptions) -> Vec<DeclaredOptionRefusal> {
        match check_declared_options(declared) {
            Ok(options) => panic!("the declaration is refused, got {options:?}"),
            Err(refusals) => refusals,
        }
    }

    /// The catalog code of each refusal, as its text.
    fn codes_of(declared: DeclaredTaskOptions) -> Vec<&'static str> {
        refusals_of(declared)
            .iter()
            .map(|refusal| refusal.error_code().as_code_str())
            .collect()
    }

    fn fixed_retry(codes: &[&str]) -> DeclaredRetry {
        DeclaredRetry::Fixed {
            intervals: vec![Duration::from_secs(60)],
            max_attempts: 2,
            jitter_percent: 25,
            retry_for: codes.iter().map(|code| (*code).to_owned()).collect(),
        }
    }

    #[test]
    fn an_isolated_task_with_no_options_stores_the_text_with_nulls() {
        let options = accepted(declared());
        assert_eq!(options.queue.as_deref(), Some("default"));
        assert_eq!(
            options.stored_options_text(),
            r#"{"retry_policy":null,"good_until":null,"timeout_micros":null,"execution":"ISOLATED","cancel_grace_micros":null}"#
        );
    }

    #[test]
    fn a_fixed_policy_keeps_its_codes_in_their_order() {
        let options = accepted(DeclaredTaskOptions {
            retry: DeclaredRetry::Fixed {
                intervals: vec![
                    Duration::from_secs(60),
                    Duration::from_secs(300),
                    Duration::from_secs(900),
                ],
                max_attempts: 4,
                jitter_percent: 25,
                retry_for: vec!["TASK_TIMEOUT".to_owned(), "CARD_DECLINED".to_owned()],
            },
            ..declared()
        });
        assert!(
            options.stored_options_text().starts_with(
                r#"{"retry_policy":{"max_retries":3,"intervals_micros":[60000000,300000000,900000000],"backoff_strategy":"fixed","jitter_percent":25,"retry_for":["TASK_TIMEOUT","CARD_DECLINED"]}"#
            ),
            "{}",
            options.stored_options_text()
        );
    }

    #[test]
    fn an_exponential_policy_keeps_its_max_delay_and_subsecond_and_over_one_day() {
        let options = accepted(DeclaredTaskOptions {
            retry: DeclaredRetry::Exponential {
                base: Duration::from_millis(1_500),
                max_attempts: 6,
                jitter_percent: 15,
                max_delay: DeclaredMaxDelay::Duration(Duration::from_secs(2 * 86_400)),
                retry_for: vec!["ATTEMPT_CRASHED_ITS_CHILD_PROCESS".to_owned()],
            },
            ..declared()
        });
        let policy = options.retry_policy.expect("policy stored");
        assert_eq!(policy.intervals_micros, vec![1_500_000]);
        assert_eq!(policy.jitter_percent, 15);
        assert_eq!(policy.max_delay_micros, Some(172_800_000_000));
    }

    #[test]
    fn a_shared_async_task_with_no_grace_takes_the_default_grace() {
        let options = accepted(DeclaredTaskOptions {
            execution: ExecutionMode::SharedAsync,
            timeout_micros: DeclaredMicroseconds::Set(10_000_000),
            ..declared()
        });
        assert_eq!(
            options.cancel_grace_micros,
            Some(DEFAULT_CANCEL_GRACE_MICROS)
        );
        assert_eq!(options.timeout_micros, Some(10_000_000));
    }

    #[test]
    fn an_isolated_task_keeps_a_grace_inside_the_bounds() {
        let options = accepted(DeclaredTaskOptions {
            cancel_grace_micros: DeclaredMicroseconds::Set(500),
            ..declared()
        });
        assert_eq!(options.cancel_grace_micros, Some(500));
    }

    #[test]
    fn a_retry_policy_that_breaks_a_rule_is_hrs_102() {
        let over_max = crate::core::task::options::RETRY_POLICY_ATTEMPTS_MAXIMUM + 1;
        let refusals = refusals_of(DeclaredTaskOptions {
            retry: DeclaredRetry::Exponential {
                base: Duration::from_secs(30),
                max_attempts: over_max,
                jitter_percent: 25,
                max_delay: DeclaredMaxDelay::NoCap,
                retry_for: vec!["ATTEMPT_CRASHED_ITS_CHILD_PROCESS".to_owned()],
            },
            ..declared()
        });
        assert!(matches!(
            refusals.as_slice(),
            [DeclaredOptionRefusal::RetryPolicy(
                RetryPolicyError::MaxAttemptsOutOfRange(n)
            )] if *n == over_max
        ));
        assert_eq!(
            refusals[0].error_code(),
            EngineErrorCode::TaskInvalidOptions
        );

        let accepted_max = accepted(DeclaredTaskOptions {
            retry: DeclaredRetry::Exponential {
                base: Duration::from_secs(30),
                max_attempts: crate::core::task::options::RETRY_POLICY_ATTEMPTS_MAXIMUM,
                jitter_percent: 25,
                max_delay: DeclaredMaxDelay::Duration(Duration::from_secs(600)),
                retry_for: vec!["ATTEMPT_CRASHED_ITS_CHILD_PROCESS".to_owned()],
            },
            ..declared()
        });
        assert_eq!(
            accepted_max.retry_policy.map(|p| p.max_retries),
            Some(crate::core::task::options::MAX_RETRIES)
        );
    }

    #[test]
    fn the_declared_attempts_are_two_to_32767_and_the_retries_are_one_fewer() {
        use crate::core::task::options::{MAX_RETRIES, RETRY_POLICY_ATTEMPTS_MAXIMUM};
        let with_attempts = |max_attempts: i64| DeclaredTaskOptions {
            retry: DeclaredRetry::Fixed {
                intervals: vec![Duration::from_secs(60)],
                max_attempts,
                jitter_percent: 0,
                retry_for: vec!["ATTEMPT_CRASHED_ITS_CHILD_PROCESS".to_owned()],
            },
            ..declared()
        };
        for refused in [
            i64::MIN,
            -5,
            0,
            1,
            RETRY_POLICY_ATTEMPTS_MAXIMUM + 1,
            40_000,
            i64::MAX,
        ] {
            let refusals = refusals_of(with_attempts(refused));
            assert!(
                matches!(
                    refusals.as_slice(),
                    [DeclaredOptionRefusal::RetryPolicy(
                        RetryPolicyError::MaxAttemptsOutOfRange(n)
                    )] if *n == refused
                ),
                "{refused}: {refusals:?}"
            );
        }
        for (attempts, retries) in [(2, 1), (RETRY_POLICY_ATTEMPTS_MAXIMUM, MAX_RETRIES)] {
            let options = accepted(with_attempts(attempts));
            assert_eq!(
                options.retry_policy.map(|policy| policy.max_retries),
                Some(retries)
            );
        }
    }

    #[test]
    fn a_max_delay_of_zero_is_hrs_102() {
        let refusals = refusals_of(DeclaredTaskOptions {
            retry: DeclaredRetry::Exponential {
                base: Duration::from_secs(30),
                max_attempts: 4,
                jitter_percent: 25,
                max_delay: DeclaredMaxDelay::Duration(Duration::ZERO),
                retry_for: vec!["ATTEMPT_CRASHED_ITS_CHILD_PROCESS".to_owned()],
            },
            ..declared()
        });
        assert!(matches!(
            refusals.as_slice(),
            [DeclaredOptionRefusal::RetryPolicy(
                RetryPolicyError::NonPositiveMaxDelay
            )]
        ));
    }

    #[test]
    fn a_policy_with_no_retry_code_is_hrs_114() {
        let refusals = refusals_of(DeclaredTaskOptions {
            retry: fixed_retry(&[]),
            ..declared()
        });
        assert!(matches!(
            refusals.as_slice(),
            [DeclaredOptionRefusal::NoRetryCode]
        ));
    }

    #[test]
    fn a_retry_code_that_breaks_the_text_rule_is_hrs_115_with_the_code() {
        let refusals = refusals_of(DeclaredTaskOptions {
            retry: fixed_retry(&["CardDeclinedError", "WORKFLOW_STOPPED"]),
            ..declared()
        });
        assert!(matches!(
            refusals.as_slice(),
            [
                DeclaredOptionRefusal::RetryCodeText {
                    refusal: CodeTextRefusal::ExceptionClassName,
                    ..
                },
                DeclaredOptionRefusal::RetryCodeText {
                    refusal: CodeTextRefusal::ReservedName,
                    ..
                },
            ]
        ));
    }

    #[test]
    fn a_user_retry_code_outside_the_declared_list_is_hrs_117() {
        let retry = fixed_retry(&["PROVIDER_DOWN", "TASK_TIMEOUT"]);
        let refusals = refusals_of(DeclaredTaskOptions {
            retry: retry.clone(),
            retry_codes: RetryCodeScope::Declared(vec!["CARD_DECLINED".to_owned()]),
            ..declared()
        });
        assert!(matches!(
            refusals.as_slice(),
            [DeclaredOptionRefusal::RetryCodeNotDeclared { retry_code }] if retry_code == "PROVIDER_DOWN"
        ));
        let options = accepted(DeclaredTaskOptions {
            retry,
            retry_codes: RetryCodeScope::Declared(vec!["PROVIDER_DOWN".to_owned()]),
            ..declared()
        });
        assert_eq!(options.retry_for.map(|codes| codes.len()), Some(2));
    }

    /// Every process loss code of the catalog is a built-in retry code: it is
    /// accepted with any scope of custom codes, and it is the code that the
    /// engine writes for the loss.
    #[test]
    fn each_process_loss_code_is_accepted_as_a_built_in_retry_code() {
        for loss in crate::catalog::PROCESS_LOSS_CODES {
            for scope in [
                RetryCodeScope::AnyCustomCode,
                RetryCodeScope::Declared(vec!["CARD_DECLINED".to_owned()]),
            ] {
                let options = accepted(DeclaredTaskOptions {
                    retry: fixed_retry(&[loss.as_str()]),
                    retry_codes: scope,
                    ..declared()
                });
                assert_eq!(
                    options.retry_for,
                    Some(vec![TaskErrorCode::from_built_in_code(loss)]),
                    "{} is a built-in retry code",
                    loss.as_str()
                );
            }
        }
    }

    #[test]
    fn a_timeout_outside_its_bounds_is_hrs_118_below_and_hrs_119_above() {
        let below = MIN_TASK_TIMEOUT_MICROS - 1;
        assert_eq!(
            codes_of(DeclaredTaskOptions {
                timeout_micros: DeclaredMicroseconds::Set(below),
                ..declared()
            }),
            vec!["TASK_TIMEOUT_BELOW_MINIMUM"]
        );
        assert_eq!(
            codes_of(DeclaredTaskOptions {
                timeout_micros: DeclaredMicroseconds::Set(MAX_TASK_TIMEOUT_MICROS + 1),
                ..declared()
            }),
            vec!["TASK_TIMEOUT_ABOVE_MAXIMUM"]
        );
        assert_eq!(
            accepted(DeclaredTaskOptions {
                timeout_micros: DeclaredMicroseconds::Set(MIN_TASK_TIMEOUT_MICROS),
                ..declared()
            })
            .timeout_micros,
            Some(MIN_TASK_TIMEOUT_MICROS)
        );
    }

    /// A timeout with a part below one millisecond is a valid length.
    #[test]
    fn a_timeout_with_a_part_below_one_millisecond_is_accepted() {
        let micros = MIN_TASK_TIMEOUT_MICROS + 500;
        assert_eq!(
            accepted(DeclaredTaskOptions {
                timeout_micros: DeclaredMicroseconds::Set(micros),
                ..declared()
            })
            .timeout_micros,
            Some(micros)
        );
    }

    /// The largest task timeout is the former 4,294,967,295 ms bound, in
    /// microseconds.
    #[test]
    fn the_largest_task_timeout_is_the_former_millisecond_bound() {
        assert_eq!(u64::from(u32::MAX) * 1_000, MAX_TASK_TIMEOUT_MICROS);
    }

    #[test]
    fn a_shared_class_with_no_timeout_is_hrs_109() {
        for execution in [ExecutionMode::SharedAsync, ExecutionMode::SharedThread] {
            assert_eq!(
                codes_of(DeclaredTaskOptions {
                    execution,
                    ..declared()
                }),
                vec!["TASK_SHARED_EXECUTION_REQUIRES_TIMEOUT"],
                "{execution}"
            );
        }
    }

    #[test]
    fn a_grace_with_shared_thread_is_hrs_110() {
        assert_eq!(
            codes_of(DeclaredTaskOptions {
                execution: ExecutionMode::SharedThread,
                timeout_micros: DeclaredMicroseconds::Set(10_000_000),
                cancel_grace_micros: DeclaredMicroseconds::Set(1_000_000),
                ..declared()
            }),
            vec!["TASK_CANCEL_GRACE_REQUIRES_SHARED_ASYNC"]
        );
    }

    #[test]
    fn a_database_step_declares_no_execution_and_no_grace() {
        let options = check_declared_database_step_options(DeclaredDatabaseStepOptions {
            task_name: "reconcile".to_owned(),
            timeout_micros: 10_000_000,
            retry: DeclaredRetry::NoRetry,
            retry_codes: RetryCodeScope::AnyCustomCode,
        })
        .expect("a declaration inside its rules");
        let text = options.stored_options_text();
        assert_eq!(
            text,
            r#"{"retry_policy":null,"good_until":null,"timeout_micros":10000000}"#
        );
        assert!(!text.contains("execution"));
        assert!(!text.contains("cancel_grace_micros"));
    }

    #[test]
    fn a_database_step_refuses_a_timeout_below_the_minimum_and_a_policy_with_no_code() {
        let refused = check_declared_database_step_options(DeclaredDatabaseStepOptions {
            task_name: "reconcile".to_owned(),
            timeout_micros: 1,
            retry: DeclaredRetry::Fixed {
                intervals: vec![Duration::from_secs(60)],
                max_attempts: 2,
                jitter_percent: 0,
                retry_for: Vec::new(),
            },
            retry_codes: RetryCodeScope::AnyCustomCode,
        })
        .expect_err("two refusals");
        assert!(matches!(
            refused.as_slice(),
            [
                DeclaredOptionRefusal::NoRetryCode,
                DeclaredOptionRefusal::TimeoutBelowMinimum
            ]
        ));
    }

    #[test]
    fn a_grace_outside_its_bounds_is_hrs_111() {
        for (execution, micros) in [
            (ExecutionMode::Isolated, 0_u64),
            (ExecutionMode::SharedAsync, 0_u64),
            (ExecutionMode::Isolated, (i64::MAX as u64) + 1),
            (ExecutionMode::SharedAsync, (i64::MAX as u64) + 1),
        ] {
            assert_eq!(
                codes_of(DeclaredTaskOptions {
                    execution,
                    timeout_micros: DeclaredMicroseconds::Set(10_000_000),
                    cancel_grace_micros: DeclaredMicroseconds::Set(micros),
                    ..declared()
                }),
                vec!["TASK_CANCEL_GRACE_OUT_OF_RANGE"],
                "{execution} {micros}"
            );
        }
        let sixty_days_micros: u64 = 60 * 86_400 * 1_000_000;
        let accepted_long = accepted(DeclaredTaskOptions {
            execution: ExecutionMode::SharedAsync,
            timeout_micros: DeclaredMicroseconds::Set(10_000_000),
            cancel_grace_micros: DeclaredMicroseconds::Set(sixty_days_micros),
            ..declared()
        });
        assert_eq!(accepted_long.cancel_grace_micros, Some(sixty_days_micros));
    }

    #[test]
    fn every_refusal_comes_in_one_list_in_the_stated_order() {
        assert_eq!(
            codes_of(DeclaredTaskOptions {
                execution: ExecutionMode::SharedThread,
                cancel_grace_micros: DeclaredMicroseconds::Set(1_000_000),
                retry: DeclaredRetry::Fixed {
                    intervals: vec![Duration::ZERO],
                    max_attempts: 2,
                    jitter_percent: 25,
                    retry_for: vec!["lower_case".to_owned()],
                },
                ..declared()
            }),
            vec![
                "TASK_INVALID_OPTIONS",
                "TASK_RETRY_CODE_TEXT_INVALID",
                "TASK_SHARED_EXECUTION_REQUIRES_TIMEOUT",
                "TASK_CANCEL_GRACE_REQUIRES_SHARED_ASYNC"
            ]
        );
    }

    /// Each cause of a refused retry or timeout has its own code: no two of
    /// the seven causes share one.
    #[test]
    fn each_retry_and_timeout_refusal_has_its_own_catalog_code() {
        let not_custom =
            CustomCode::parse("lower_case").expect_err("a code that is no custom code");
        let refusals = [
            DeclaredOptionRefusal::RetryPolicy(RetryPolicyError::NonPositiveMaxDelay),
            DeclaredOptionRefusal::NoRetryCode,
            DeclaredOptionRefusal::RetryCodeText {
                code: "x".to_owned(),
                refusal: CodeTextRefusal::ReservedName,
            },
            DeclaredOptionRefusal::RetryCodeNotCustomCode {
                refused: not_custom,
            },
            DeclaredOptionRefusal::RetryCodeNotDeclared {
                retry_code: "X_CODE".to_owned(),
            },
            DeclaredOptionRefusal::TimeoutBelowMinimum,
            DeclaredOptionRefusal::TimeoutAboveMaximum,
        ];
        let codes: Vec<&str> = refusals
            .iter()
            .map(|refusal| refusal.error_code().as_code_str())
            .collect();
        assert_eq!(
            codes,
            vec![
                "TASK_INVALID_OPTIONS",
                "TASK_RETRY_WITHOUT_CODE",
                "TASK_RETRY_CODE_TEXT_INVALID",
                "TASK_RETRY_CODE_NOT_CUSTOM_CODE",
                "TASK_RETRY_CODE_NOT_DECLARED",
                "TASK_TIMEOUT_BELOW_MINIMUM",
                "TASK_TIMEOUT_ABOVE_MAXIMUM"
            ]
        );
    }
}
