//! The parse of one declared task: each option number against its bound,
//! then the stored options that the worker reads.
//!
//! The check owns every refusal of the declared options. This parse reports
//! the numbers outside their bounds and the shape of a retry policy; the
//! retry codes have their own rules (`RETRY_POLICY_HAS_NO_CODES`,
//! `RETRY_CODE_NOT_DECLARED_BY_TASK`, `ERROR_CODE_TEXT_INVALID`), and a
//! cancel grace on a blocking shared task is the client's
//! `CANCEL_GRACE_ON_BLOCKING_SHARED_TASK` (only the client sees the body).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::found::Found;
use super::parse::bounded;
use crate::broker::registries::{TaskDeclaration, TaskOptionsSpec, TaskPlacement};
use crate::check::declared::{
    DeclaredBackoff, DeclaredCancelGrace, DeclaredMaxDelayMicros, DeclaredTask,
    DeclaredTaskPlacement, DeclaredTaskRetry,
};
use crate::check::{CheckProblemCode, RetryCodeDeclaration};
use crate::core::task::declared_options::{
    DeclaredDatabaseStepOptions, DeclaredMaxDelay, DeclaredMicroseconds, DeclaredOptionRefusal,
    DeclaredRetry, DeclaredTaskOptions, RetryCodeScope,
};
use crate::core::task::execution::{MAX_CANCEL_GRACE_MICROS, MIN_CANCEL_GRACE_MICROS};
use crate::core::task::options::{
    MAX_JITTER_PERCENT, MAX_RETRY_DURATION_MICROS, MIN_RETRY_INTERVAL_MICROS,
    RETRY_POLICY_ATTEMPTS_MAXIMUM, RETRY_POLICY_ATTEMPTS_MINIMUM,
};
use crate::core::task::RetryPolicyError;
use crate::worker::retry::{MAX_TASK_TIMEOUT_MICROS, MIN_TASK_TIMEOUT_MICROS};

/// The bound of a timeout in microseconds: 1 second to the most milliseconds
/// of a `u32` (about 49.7 days).
const TIMEOUT_BOUND: (i64, i64) = (
    MIN_TASK_TIMEOUT_MICROS as i64,
    MAX_TASK_TIMEOUT_MICROS as i64,
);

/// The bound of the timeout of a database step task in microseconds: 1
/// second, and no maximum but the 64-bit range of a declared number (the
/// step runs inside the time limit of its wake-up, which bounds it).
const DATABASE_STEP_TIMEOUT_BOUND: (i64, i64) = (MIN_TASK_TIMEOUT_MICROS as i64, i64::MAX);

/// The bound of one wait of a retry policy in microseconds: 1 second to the
/// most microseconds of a stored length.
const RETRY_WAIT_BOUND: (i64, i64) = (
    MIN_RETRY_INTERVAL_MICROS as i64,
    MAX_RETRY_DURATION_MICROS as i64,
);

/// Who reports one refusal of the stored-options constructor.
enum RefusalOwner {
    /// This parse: the shape of a retry policy, with this text.
    ThisParse(String),
    /// The bound of a number that this parse read before the constructor.
    NumberBound,
    /// The rules of the retry codes of a task.
    RetryCodeRules,
    /// The client's check of a cancel grace on a blocking shared task.
    ClientGraceCheck,
}

/// The task that registration reads, or none when an option is refused.
/// Each refusal that this parse owns is a problem in `found`.
pub(super) fn checked_task(task: &DeclaredTask, found: &mut Found) -> Option<TaskDeclaration> {
    let owner = format!("task {}", task.name);
    let timeout_bound = match task.placement {
        DeclaredTaskPlacement::Queued { .. } => TIMEOUT_BOUND,
        DeclaredTaskPlacement::DatabaseStep => DATABASE_STEP_TIMEOUT_BOUND,
    };
    let timeout: Option<u64> = bounded(
        found,
        (&owner, "timeout_micros"),
        &task.timeout_micros,
        timeout_bound,
    );
    let retry = checked_retry(found, &owner, &task.retry);
    let (placement, options) = match &task.placement {
        DeclaredTaskPlacement::Queued {
            queue_name,
            execution_mode,
            run_limit,
            cancel_grace,
        } => {
            let grace = checked_grace(found, &owner, cancel_grace);
            let declared = DeclaredTaskOptions {
                task_name: task.name.clone(),
                queue: queue_name.clone(),
                execution: *execution_mode,
                timeout_micros: DeclaredMicroseconds::Set(timeout?),
                cancel_grace_micros: grace?,
                retry: retry?,
                retry_codes: RetryCodeScope::Declared(task.declared_error_codes.clone()),
            };
            let placement = TaskPlacement::Queued {
                queue_name: queue_name.clone(),
                execution_mode: *execution_mode,
                run_limit: run_limit.clone(),
            };
            (placement, TaskOptionsSpec::of_declared(declared))
        }
        DeclaredTaskPlacement::DatabaseStep => {
            let declared = DeclaredDatabaseStepOptions {
                task_name: task.name.clone(),
                timeout_micros: timeout?,
                retry: retry?,
                retry_codes: RetryCodeScope::Declared(task.declared_error_codes.clone()),
            };
            let options = TaskOptionsSpec::of_declared_database_step(declared);
            (TaskPlacement::DatabaseStep, options)
        }
    };
    let options = match options {
        Ok(options) => options,
        Err(refusals) => {
            constructor_problems(found, &owner, refusals);
            return None;
        }
    };
    Some(TaskDeclaration {
        name: task.name.clone(),
        placement,
        options,
        published_value_names: task.published_value_names.clone(),
    })
}

/// The problems of the refusals of the stored-options constructor that this
/// parse owns; the other refusals have their own rules.
fn constructor_problems(found: &mut Found, owner: &str, refusals: Vec<DeclaredOptionRefusal>) {
    for refusal in refusals {
        match owner_of(refusal) {
            RefusalOwner::ThisParse(detail) => {
                found.add(CheckProblemCode::ValueOutOfBound, owner, &detail);
            }
            RefusalOwner::NumberBound
            | RefusalOwner::RetryCodeRules
            | RefusalOwner::ClientGraceCheck => {}
        }
    }
}

/// Who reports `refusal`. Pure.
fn owner_of(refusal: DeclaredOptionRefusal) -> RefusalOwner {
    match refusal {
        DeclaredOptionRefusal::RetryPolicy(cause) => match cause {
            RetryPolicyError::EmptyIntervals
            | RetryPolicyError::FixedIntervalsMismatch { .. }
            | RetryPolicyError::ExponentialMultipleIntervals(_) => {
                RefusalOwner::ThisParse(cause.to_string())
            }
            RetryPolicyError::MaxRetriesOutOfRange(_)
            | RetryPolicyError::MaxAttemptsOutOfRange(_)
            | RetryPolicyError::IntervalBelowMinimum(_)
            | RetryPolicyError::SubMicrosecondDuration
            | RetryPolicyError::DurationTooLarge
            | RetryPolicyError::JitterOutOfRange(_)
            | RetryPolicyError::NonPositiveMaxDelay => RefusalOwner::NumberBound,
        },
        DeclaredOptionRefusal::NoRetryCode
        | DeclaredOptionRefusal::RetryCodeText { .. }
        | DeclaredOptionRefusal::RetryCodeNotCustomCode { .. }
        | DeclaredOptionRefusal::RetryCodeNotDeclared { .. } => RefusalOwner::RetryCodeRules,
        DeclaredOptionRefusal::TimeoutBelowMinimum
        | DeclaredOptionRefusal::TimeoutAboveMaximum
        | DeclaredOptionRefusal::SharedClassWithoutTimeout { .. }
        | DeclaredOptionRefusal::GraceOutOfRange { .. } => RefusalOwner::NumberBound,
        DeclaredOptionRefusal::GraceNotTaken { .. } => RefusalOwner::ClientGraceCheck,
    }
}

fn checked_grace(
    found: &mut Found,
    owner: &str,
    grace: &DeclaredCancelGrace,
) -> Option<DeclaredMicroseconds> {
    match grace {
        DeclaredCancelGrace::NotSet => Some(DeclaredMicroseconds::NotSet),
        DeclaredCancelGrace::Microseconds(micros) => {
            let bound = (MIN_CANCEL_GRACE_MICROS, MAX_CANCEL_GRACE_MICROS);
            bounded(found, (owner, "cancel_grace_micros"), micros, bound)
                .map(DeclaredMicroseconds::Set)
        }
    }
}

/// The retry policy with its numbers inside their bounds, or none when one
/// is refused (each refusal is a problem in `found`).
fn checked_retry(
    found: &mut Found,
    owner: &str,
    retry: &DeclaredTaskRetry,
) -> Option<DeclaredRetry> {
    let (codes, max_attempts, jitter_percent, backoff) = match retry {
        DeclaredTaskRetry::NoRetry => return Some(DeclaredRetry::NoRetry),
        DeclaredTaskRetry::RetryOn {
            codes,
            max_attempts,
            jitter_percent,
            backoff,
        } => (codes, max_attempts, jitter_percent, backoff),
    };
    let attempts_bound = (RETRY_POLICY_ATTEMPTS_MINIMUM, RETRY_POLICY_ATTEMPTS_MAXIMUM);
    let max_attempts: Option<i64> =
        bounded(found, (owner, "max_attempts"), max_attempts, attempts_bound);
    let jitter_bound = (0, i64::from(MAX_JITTER_PERCENT));
    let jitter_percent: Option<u8> = bounded(
        found,
        (owner, "jitter_percent"),
        jitter_percent,
        jitter_bound,
    );
    let retry_for: Vec<String> = codes.iter().map(retry_code_text).collect();
    match backoff {
        DeclaredBackoff::Fixed { intervals_micros } => {
            let intervals: Vec<Option<Duration>> = intervals_micros
                .iter()
                .map(|interval| retry_wait(found, owner, "interval_micros", interval))
                .collect();
            let intervals: Option<Vec<Duration>> = intervals.into_iter().collect();
            Some(DeclaredRetry::Fixed {
                intervals: intervals?,
                max_attempts: max_attempts?,
                jitter_percent: jitter_percent?,
                retry_for,
            })
        }
        DeclaredBackoff::Exponential {
            base_micros,
            max_delay,
        } => {
            let base = retry_wait(found, owner, "base_micros", base_micros);
            let max_delay = checked_max_delay(found, owner, max_delay);
            Some(DeclaredRetry::Exponential {
                base: base?,
                max_attempts: max_attempts?,
                jitter_percent: jitter_percent?,
                max_delay: max_delay?,
                retry_for,
            })
        }
    }
}

fn retry_wait(
    found: &mut Found,
    owner: &str,
    field: &str,
    micros: &crate::check::declared::DeclaredNumber,
) -> Option<Duration> {
    bounded(found, (owner, field), micros, RETRY_WAIT_BOUND).map(Duration::from_micros)
}

fn checked_max_delay(
    found: &mut Found,
    owner: &str,
    max_delay: &DeclaredMaxDelayMicros,
) -> Option<DeclaredMaxDelay> {
    match max_delay {
        DeclaredMaxDelayMicros::NoCap => Some(DeclaredMaxDelay::NoCap),
        DeclaredMaxDelayMicros::AtMost(micros) => {
            let bound = (1, MAX_RETRY_DURATION_MICROS as i64);
            bounded(found, (owner, "max_delay_micros"), micros, bound)
                .map(|micros: u64| DeclaredMaxDelay::Duration(Duration::from_micros(micros)))
        }
    }
}

/// The text of a retry code in the stored options. Pure.
fn retry_code_text(code: &RetryCodeDeclaration) -> String {
    match code {
        RetryCodeDeclaration::BuiltIn(built_in) => built_in.as_str().to_owned(),
        RetryCodeDeclaration::Declared(text) => text.clone(),
    }
}
