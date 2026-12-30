//! The parse of one declared task: each option number against its bound,
//! then the stored options that the worker reads.
//!
//! The check owns every refusal of the declared options. This parse reports
//! the numbers and durations outside their bounds, the count of the waits of
//! a fixed retry policy (`RETRY_WAIT_COUNT_MISMATCH`) and a cancel grace on a
//! blocking shared task (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`), each before
//! the stored-options constructor runs and each whatever the other fields
//! are; the retry codes have their own rules (`RETRY_POLICY_HAS_NO_CODES`,
//! `RETRY_CODE_NOT_DECLARED_BY_TASK`, `ERROR_CODE_TEXT_INVALID`). So every
//! refusal of the constructor has a rule that reported it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroU64;
use std::time::Duration;

use super::found::Found;
use super::parse::{bounded, bounded_duration, DurationUnit};
use crate::check::{CheckProblemCode, DefinitionSite, RetryCodeDeclaration};
use perennial_core_model::check_words::declared::{
    DeclaredBackoff, DeclaredCancelGrace, DeclaredMaxDelayMicros, DeclaredOnStopRequest,
    DeclaredOutputLimit, DeclaredTask, DeclaredTaskPlacement, DeclaredTaskRetry,
};
use perennial_core_model::check_words::defaults::effective_cancel_grace;
use perennial_core_model::core::config::queue::DEFAULT_QUEUE_NAME;
use perennial_core_model::core::declarations::{TaskDeclaration, TaskOptionsSpec, TaskPlacement};
use perennial_core_model::core::task::declared_options::{
    DeclaredDatabaseStepOptions, DeclaredMaxDelay, DeclaredMicroseconds, DeclaredRetry,
    DeclaredTaskOptions, RetryCodeScope,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::execution::{
    MAX_CANCEL_GRACE_MICROS, MIN_CANCEL_GRACE_MICROS,
};
use perennial_core_model::core::task::options::{
    MAX_JITTER_PERCENT, MAX_RETRY_DURATION_MICROS, MIN_RETRY_INTERVAL_MICROS,
    RETRY_POLICY_ATTEMPTS_MAXIMUM, RETRY_POLICY_ATTEMPTS_MINIMUM,
};
use perennial_core_model::core::task::retry::{MAX_TASK_TIMEOUT_MICROS, MIN_TASK_TIMEOUT_MICROS};
use perennial_core_model::core::task::{OutputLimit, TaskOutputLimit};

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

/// The timeout bound of `task` by its placement. Pure.
const fn timeout_bound(task: &DeclaredTask) -> (i64, i64) {
    match task.placement {
        DeclaredTaskPlacement::Queued { .. } => TIMEOUT_BOUND,
        DeclaredTaskPlacement::DatabaseStep => DATABASE_STEP_TIMEOUT_BOUND,
    }
}

/// The timeout of `task` when it is inside its bound, with no problem: the
/// parse of the task reports a timeout outside it. Pure.
pub(super) fn timeout_inside_bound(task: &DeclaredTask) -> Option<Duration> {
    let (minimum, maximum) = timeout_bound(task);
    task.timeout_micros
        .whole()
        .filter(|micros| (minimum..=maximum).contains(micros))
        .and_then(|micros| u64::try_from(micros).ok())
        .map(Duration::from_micros)
}

/// The task that registration reads, or none when an option is refused.
/// Each refusal that this parse owns is a problem in `found`.
pub(super) fn checked_task(task: &DeclaredTask, found: &mut Found) -> Option<TaskDeclaration> {
    let owner = format!("task {}", task.name);
    let timeout: Option<u64> = bounded_duration(
        found,
        (&owner, "timeout_micros"),
        &task.site,
        &task.timeout_micros,
        DurationUnit::Microseconds,
        timeout_bound(task),
    );
    let retry = checked_retry(found, &owner, &task.site, &task.retry);
    let (placement, options) = match &task.placement {
        DeclaredTaskPlacement::Queued {
            queue_name,
            execution_mode,
            run_limit,
            cancel_grace,
            on_stop_request,
            output_limit,
            // Bounds and retention-class membership are checked in `parse.rs`.
            retention: _,
        } => {
            stop_request_choice_problem(
                found,
                &owner,
                &task.site,
                *execution_mode,
                *on_stop_request,
            );
            let resolved_queue = queue_name
                .clone()
                .unwrap_or_else(|| DEFAULT_QUEUE_NAME.to_owned());
            let effective_grace =
                effective_cancel_grace(*execution_mode, *on_stop_request, cancel_grace);
            let grace = checked_grace(found, &owner, &task.site, *execution_mode, &effective_grace)
                .map(|checked| stored_cancel_grace(*execution_mode, *on_stop_request, checked));
            let output_limit = checked_output_limit(found, &owner, &task.site, output_limit);
            let declared = DeclaredTaskOptions {
                task_name: task.name.clone(),
                queue: resolved_queue.clone(),
                execution: *execution_mode,
                timeout_micros: DeclaredMicroseconds::Set(timeout?),
                cancel_grace_micros: grace?,
                output_limit: output_limit?,
                retry: retry?,
                retry_codes: RetryCodeScope::Declared(task.declared_error_code_texts()),
            };
            let placement = TaskPlacement::Queued {
                queue_name: resolved_queue,
                execution_mode: *execution_mode,
                run_limit: run_limit.clone(),
                retention: None,
            };
            (placement, TaskOptionsSpec::of_declared(declared))
        }
        DeclaredTaskPlacement::DatabaseStep => {
            let declared = database_step_options(task, timeout?, retry?);
            let options = TaskOptionsSpec::of_declared_database_step(&declared);
            (TaskPlacement::DatabaseStep, options)
        }
    };
    // Each refusal of the constructor was reported before by a rule of the
    // check (see the module text); a refusal that no rule reported leaves the
    // check with no problem and no definitions, which `definition_problems`
    // refuses as a defect.
    let Ok(options) = options else {
        return None;
    };
    Some(TaskDeclaration {
        name: task.name.clone(),
        placement,
        options,
        published_value_names: published_value_names_of(task),
    })
}

/// The options of the database step task `task`, with its checked timeout and retry. Pure.
fn database_step_options(
    task: &DeclaredTask,
    timeout_micros: u64,
    retry: DeclaredRetry,
) -> DeclaredDatabaseStepOptions {
    DeclaredDatabaseStepOptions {
        timeout_micros,
        retry,
        retry_codes: RetryCodeScope::Declared(task.declared_error_code_texts()),
    }
}

/// The names of the values that an attempt of `task` can publish. Pure.
fn published_value_names_of(task: &DeclaredTask) -> Vec<String> {
    let values = task.published_values.iter();
    values.map(|value| value.name.clone()).collect()
}

/// `ON_STOP_REQUEST_ON_SHARED_TASK` for a shared task that names a choice for
/// its stop request. The choice says whether the child process of the task is
/// killed after the cancel grace, and a shared child process holds other runs.
fn stop_request_choice_problem(
    found: &mut Found,
    owner: &str,
    site: &DefinitionSite,
    mode: ExecutionMode,
    on_stop_request: DeclaredOnStopRequest,
) {
    match (mode, on_stop_request) {
        (ExecutionMode::Isolated, _) | (_, DeclaredOnStopRequest::NotSet) => {}
        (
            ExecutionMode::SharedAsync | ExecutionMode::SharedThread,
            DeclaredOnStopRequest::KillAfterGrace | DeclaredOnStopRequest::LeaveToBody,
        ) => found.add(
            CheckProblemCode::OnStopRequestOnSharedTask,
            owner,
            "`on_stop_request` is set on a shared task; only an isolated task has the choice, \
             because a shared child process holds other runs",
            site.location(),
        ),
    }
}

/// The cancel grace of a queued task of `mode`: `CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`
/// for a grace on a blocking shared task (a thread seat cannot be
/// cancelled), and the bound of the grace otherwise.
fn checked_grace(
    found: &mut Found,
    owner: &str,
    site: &DefinitionSite,
    mode: ExecutionMode,
    grace: &DeclaredCancelGrace,
) -> Option<DeclaredMicroseconds> {
    match (grace, mode) {
        (DeclaredCancelGrace::NotSet, _) => Some(DeclaredMicroseconds::NotSet),
        (DeclaredCancelGrace::Microseconds(micros), ExecutionMode::SharedThread) => {
            found.add(
                CheckProblemCode::CancelGraceOnBlockingSharedTask,
                owner,
                &format!(
                    "`cancel_grace_micros` is {micros}; a blocking task of the shared mode runs on a \
                     thread seat, which cannot be cancelled, and takes no cancel grace"
                ),
                site.location(),
            );
            None
        }
        (
            DeclaredCancelGrace::Microseconds(micros),
            ExecutionMode::Isolated | ExecutionMode::SharedAsync,
        ) => {
            let bound = (MIN_CANCEL_GRACE_MICROS, MAX_CANCEL_GRACE_MICROS);
            bounded_duration(
                found,
                (owner, "cancel_grace_micros"),
                site,
                micros,
                DurationUnit::Microseconds,
                bound,
            )
            .map(DeclaredMicroseconds::Set)
        }
    }
}

/// The output limit of a queued task: `VALUE_OUT_OF_BOUND` for a number that is not a whole number
/// from 1 to the width of the stored byte count.
fn checked_output_limit(
    found: &mut Found,
    owner: &str,
    site: &DefinitionSite,
    limit: &DeclaredOutputLimit,
) -> Option<TaskOutputLimit> {
    let declared = match limit {
        DeclaredOutputLimit::NotSet => return Some(TaskOutputLimit::NotDeclared),
        DeclaredOutputLimit::Unlimited => OutputLimit::Unlimited,
        DeclaredOutputLimit::AtMost(bytes) => {
            let checked: i64 = bounded(found, (owner, "output_limit"), site, bytes, (1, i64::MAX))?;
            OutputLimit::AtMost(NonZeroU64::new(checked.unsigned_abs())?)
        }
    };
    Some(TaskOutputLimit::Declared(declared))
}

/// The cancel grace that is stored for a task: the stored grace is also the
/// choice to kill the child after it, so an isolated task left to its body
/// stores none, whatever grace it declared. Pure.
const fn stored_cancel_grace(
    mode: ExecutionMode,
    on_stop_request: DeclaredOnStopRequest,
    checked: DeclaredMicroseconds,
) -> DeclaredMicroseconds {
    match (mode, on_stop_request) {
        (ExecutionMode::Isolated, DeclaredOnStopRequest::LeaveToBody) => {
            DeclaredMicroseconds::NotSet
        }
        (
            ExecutionMode::Isolated,
            DeclaredOnStopRequest::NotSet | DeclaredOnStopRequest::KillAfterGrace,
        )
        | (ExecutionMode::SharedAsync | ExecutionMode::SharedThread, _) => checked,
    }
}

/// The retry policy with its numbers inside their bounds, or none when one
/// is refused (each refusal is a problem in `found`).
fn checked_retry(
    found: &mut Found,
    owner: &str,
    site: &DefinitionSite,
    retry: &DeclaredTaskRetry,
) -> Option<DeclaredRetry> {
    let (codes, max_attempts, jitter_percent, backoff) = match retry {
        DeclaredTaskRetry::NotSet | DeclaredTaskRetry::NoRetry => {
            return Some(DeclaredRetry::NoRetry)
        }
        DeclaredTaskRetry::RetryOn {
            codes,
            max_attempts,
            jitter_percent,
            backoff,
        } => (codes, max_attempts, jitter_percent, backoff),
    };
    let attempts_bound = (RETRY_POLICY_ATTEMPTS_MINIMUM, RETRY_POLICY_ATTEMPTS_MAXIMUM);
    let max_attempts: Option<i64> = bounded(
        found,
        (owner, "max_attempts"),
        site,
        max_attempts,
        attempts_bound,
    );
    let jitter_bound = (0, i64::from(MAX_JITTER_PERCENT));
    let jitter_percent: Option<u8> = bounded(
        found,
        (owner, "jitter_percent"),
        site,
        jitter_percent,
        jitter_bound,
    );
    let retry_for: Vec<String> = codes.iter().map(retry_code_text).collect();
    match backoff {
        DeclaredBackoff::Fixed { intervals_micros } => {
            let intervals: Vec<Option<Duration>> = intervals_micros
                .iter()
                .map(|interval| retry_wait(found, owner, site, "interval_micros", interval))
                .collect();
            let intervals: Option<Vec<Duration>> = intervals.into_iter().collect();
            let counted =
                checked_wait_count(found, owner, site, intervals_micros.len(), max_attempts);
            counted?;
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
            let base = retry_wait(found, owner, site, "base_micros", base_micros);
            let max_delay = checked_max_delay(found, owner, site, max_delay);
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

/// `RETRY_WAIT_COUNT_MISMATCH` for a fixed policy of `waits` waits that is
/// neither 1 wait nor one wait for each retry, and none then. With a count
/// of attempts outside its bound only no wait at all is refused here (the
/// bound of the attempts names that cause). Pure of everything but `found`.
fn checked_wait_count(
    found: &mut Found,
    owner: &str,
    site: &DefinitionSite,
    waits: usize,
    max_attempts: Option<i64>,
) -> Option<()> {
    let retries = max_attempts.map(|attempts| attempts - 1);
    let fits = match (waits, retries) {
        (0, _) => false,
        (1, _) | (_, None) => true,
        (waits, Some(retries)) => i64::try_from(waits).is_ok_and(|waits| waits == retries),
    };
    if fits {
        return Some(());
    }
    let retries_text =
        retries.map_or_else(String::new, |retries| format!(" for {retries} retries"));
    found.add(
        CheckProblemCode::RetryWaitCountMismatch,
        owner,
        &format!(
            "the fixed retry policy lists {waits} waits{retries_text}; it lists 1 wait, or one wait for each retry"
        ),
        site.location(),
    );
    None
}

fn retry_wait(
    found: &mut Found,
    owner: &str,
    site: &DefinitionSite,
    field: &str,
    micros: &perennial_core_model::check_words::declared::DeclaredNumber,
) -> Option<Duration> {
    bounded_duration(
        found,
        (owner, field),
        site,
        micros,
        DurationUnit::Microseconds,
        RETRY_WAIT_BOUND,
    )
    .map(Duration::from_micros)
}

fn checked_max_delay(
    found: &mut Found,
    owner: &str,
    site: &DefinitionSite,
    max_delay: &DeclaredMaxDelayMicros,
) -> Option<DeclaredMaxDelay> {
    match max_delay {
        DeclaredMaxDelayMicros::NoCap => Some(DeclaredMaxDelay::NoCap),
        DeclaredMaxDelayMicros::AtMost(micros) => {
            let bound = (1, MAX_RETRY_DURATION_MICROS as i64);
            bounded_duration(
                found,
                (owner, "max_delay_micros"),
                site,
                micros,
                DurationUnit::Microseconds,
                bound,
            )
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
