use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::error::TaskErrorCode;
use super::execution::{ExecutionMode, MAX_CANCEL_GRACE_MICROS, MIN_CANCEL_GRACE_MICROS};
use super::output_limit::{StoredOutputLimit, TaskOutputLimit};
use crate::core::python_text::python_isoformat_utc;

/// The cancel grace of a task that names none, in microseconds: five
/// seconds (the default of API v10). A `SHARED_ASYNC` task that declares
/// none takes it, and `check` lists it as a used default.
pub const DEFAULT_CANCEL_GRACE_MICROS: u64 = 5_000_000;

/// A cancel grace outside its bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "cancel_grace_micros must be from {MIN_CANCEL_GRACE_MICROS} to {MAX_CANCEL_GRACE_MICROS} microseconds, got {value}"
)]
pub struct CancelGraceOutOfRange {
    pub value: u64,
}

/// The cancel grace `micros` when it is from [`MIN_CANCEL_GRACE_MICROS`]
/// to [`MAX_CANCEL_GRACE_MICROS`]. A client checks the grace of a task once,
/// when it registers or declares the task. Pure.
///
/// Errors: [`CancelGraceOutOfRange`] outside the bounds.
pub fn check_cancel_grace_micros(micros: u64) -> Result<u64, CancelGraceOutOfRange> {
    let within = i64::try_from(micros)
        .is_ok_and(|value| (MIN_CANCEL_GRACE_MICROS..=MAX_CANCEL_GRACE_MICROS).contains(&value));
    match within {
        true => Ok(micros),
        false => Err(CancelGraceOutOfRange { value: micros }),
    }
}

/// The largest `max_retries` of a retry policy (`smallint` storage ceiling minus 1 initial attempt).
pub const MAX_RETRIES: u32 = 32_766;

/// The fewest `max_retries` of a retry policy: a policy retries at least
/// once (`Retry.none()` is the form of no retry).
pub const MIN_RETRIES: u32 = 1;

/// The fewest attempts that a retry policy declares: the first attempt and
/// [`MIN_RETRIES`] retries.
pub const RETRY_POLICY_ATTEMPTS_MINIMUM: i64 = MIN_RETRIES as i64 + 1;

/// The most attempts that a retry policy declares: the first attempt and
/// [`MAX_RETRIES`] retries (the `smallint` ceiling of a stored attempt count).
pub const RETRY_POLICY_ATTEMPTS_MAXIMUM: i64 = MAX_RETRIES as i64 + 1;

/// The retries of a retry policy that declares `max_attempts` attempts (the
/// first attempt and its retries), as a client declares the count. Pure.
///
/// Errors: [`RetryPolicyError::MaxAttemptsOutOfRange`] outside
/// [`RETRY_POLICY_ATTEMPTS_MINIMUM`] to [`RETRY_POLICY_ATTEMPTS_MAXIMUM`].
pub fn retries_of_attempts(max_attempts: i64) -> Result<u32, RetryPolicyError> {
    match (RETRY_POLICY_ATTEMPTS_MINIMUM..=RETRY_POLICY_ATTEMPTS_MAXIMUM).contains(&max_attempts) {
        true => u32::try_from(max_attempts - 1)
            .map_err(|_| RetryPolicyError::MaxAttemptsOutOfRange(max_attempts)),
        false => Err(RetryPolicyError::MaxAttemptsOutOfRange(max_attempts)),
    }
}

/// Minimum `max_attempts` stored on `perennial_task_runs.max_attempts` (`Retry.none()` = 1).
pub const MIN_MAX_ATTEMPTS: i16 = 1;

/// Maximum `max_attempts` stored on `perennial_task_runs.max_attempts` (`smallint` storage ceiling = 32,767).
pub const MAX_MAX_ATTEMPTS: i16 = 32_767;

/// Default jitter percentage for fixed-delay retry policies (`0` = deterministic delays).
pub const DEFAULT_FIXED_JITTER_PERCENT: u8 = 0;

/// Minimum retry interval in microseconds (1 second = `RECLAIM_FLOOR`).
pub const MIN_RETRY_INTERVAL_MICROS: u64 = 1_000_000;

/// Maximum retry duration in microseconds (`i64::MAX`, matching PostgreSQL `interval`).
pub const MAX_RETRY_DURATION_MICROS: u64 = i64::MAX as u64;

/// Maximum symmetric jitter percentage (`±100%`).
pub const MAX_JITTER_PERCENT: u8 = 100;

/// Nanoseconds per microsecond.
const NANOS_PER_MICRO: u32 = 1_000;

/// Convert a [`Duration`] to whole microseconds within [`MAX_RETRY_DURATION_MICROS`]. Pure.
pub(crate) fn duration_to_whole_micros(duration: Duration) -> Result<u64, RetryPolicyError> {
    if !duration.subsec_nanos().is_multiple_of(NANOS_PER_MICRO) {
        return Err(RetryPolicyError::SubMicrosecondDuration);
    }
    let micros = duration.as_micros();
    match micros > u128::from(MAX_RETRY_DURATION_MICROS) {
        true => Err(RetryPolicyError::DurationTooLarge),
        false => Ok(micros as u64),
    }
}

/// The class of a task whose options name none.
fn isolated() -> ExecutionMode {
    ExecutionMode::Isolated
}

/// Backoff strategy for retry intervals.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackoffStrategy {
    /// Uses `intervals_micros` as specified (a single delay repeated, or one per retry).
    Fixed,
    /// Uses `intervals_micros[0]` as base, exponentially increases: `base * 2^(attempt-1)`.
    Exponential,
}

/// Retry policy configuration for tasks.
///
/// Two strategies supported:
/// 1. Fixed: uses `intervals_micros` (one constant delay repeated, or one per retry).
/// 2. Exponential: uses a single base interval, doubling on each retry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetryPolicy {
    /// Maximum number of retry attempts (1 to [`MAX_RETRIES`]). Initial send not counted.
    pub max_retries: u32,
    /// Delay intervals in microseconds between retry attempts (each at least 1 second).
    pub intervals_micros: Vec<u64>,
    /// Backoff strategy.
    pub backoff_strategy: BackoffStrategy,
    /// Symmetric jitter percentage (`0..=100`): each delay varies by `±jitter_percent%`.
    pub jitter_percent: u8,
    /// Optional maximum retry delay in microseconds: no delay is above it, with
    /// its jitter too. Omitted from serialized task options when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_delay_micros: Option<u64>,
}

/// Validation error for [`RetryPolicy`] construction.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RetryPolicyError {
    #[error("max_retries must be between {MIN_RETRIES} and {MAX_RETRIES}, got {0}")]
    MaxRetriesOutOfRange(u32),

    #[error(
        "max_attempts is {0}; it is {RETRY_POLICY_ATTEMPTS_MINIMUM} to {RETRY_POLICY_ATTEMPTS_MAXIMUM} (the first attempt and its retries)"
    )]
    MaxAttemptsOutOfRange(i64),

    #[error("intervals_micros must not be empty")]
    EmptyIntervals,

    #[error("interval must be at least {MIN_RETRY_INTERVAL_MICROS} microseconds (1 s), got {0}")]
    IntervalBelowMinimum(u64),

    #[error("retry duration must be a whole number of microseconds")]
    SubMicrosecondDuration,

    #[error("retry duration exceeds maximum of {MAX_RETRY_DURATION_MICROS} microseconds")]
    DurationTooLarge,

    #[error("jitter_percent must be between 0 and {MAX_JITTER_PERCENT}, got {0}")]
    JitterOutOfRange(u8),

    #[error(
        "fixed backoff requires 1 interval or intervals_micros length ({intervals_len}) to match max_retries ({max_retries})"
    )]
    FixedIntervalsMismatch {
        intervals_len: usize,
        max_retries: u32,
    },

    #[error("exponential backoff requires exactly one base interval, got {0}")]
    ExponentialMultipleIntervals(usize),

    #[error("max_delay_micros must be greater than 0 when set")]
    NonPositiveMaxDelay,
}

impl RetryPolicy {
    /// Create a fixed backoff policy with `intervals` (either one constant delay
    /// repeated for `max_retries` or one delay per retry) and symmetric `jitter_percent`.
    pub fn fixed(
        intervals: Vec<Duration>,
        max_retries: u32,
        jitter_percent: u8,
    ) -> Result<Self, RetryPolicyError> {
        if !(MIN_RETRIES..=MAX_RETRIES).contains(&max_retries) {
            return Err(RetryPolicyError::MaxRetriesOutOfRange(max_retries));
        }
        if intervals.is_empty() {
            return Err(RetryPolicyError::EmptyIntervals);
        }
        if intervals.len() != 1 && intervals.len() != max_retries as usize {
            return Err(RetryPolicyError::FixedIntervalsMismatch {
                intervals_len: intervals.len(),
                max_retries,
            });
        }
        if jitter_percent > MAX_JITTER_PERCENT {
            return Err(RetryPolicyError::JitterOutOfRange(jitter_percent));
        }
        let mut intervals_micros = Vec::with_capacity(intervals.len());
        for duration in intervals {
            let micros = duration_to_whole_micros(duration)?;
            if micros < MIN_RETRY_INTERVAL_MICROS {
                return Err(RetryPolicyError::IntervalBelowMinimum(micros));
            }
            intervals_micros.push(micros);
        }
        Ok(Self {
            max_retries,
            intervals_micros,
            backoff_strategy: BackoffStrategy::Fixed,
            jitter_percent,
            max_delay_micros: None,
        })
    }

    /// Create a fixed backoff policy repeating one constant `delay` for `max_retries`.
    pub fn fixed_constant(
        delay: Duration,
        max_retries: u32,
        jitter_percent: u8,
    ) -> Result<Self, RetryPolicyError> {
        Self::fixed(vec![delay], max_retries, jitter_percent)
    }

    /// Create a fixed backoff policy where `intervals.len()` defines `max_retries`.
    pub fn fixed_intervals(
        intervals: Vec<Duration>,
        jitter_percent: u8,
    ) -> Result<Self, RetryPolicyError> {
        let max_retries = u32::try_from(intervals.len()).unwrap_or(u32::MAX);
        Self::fixed(intervals, max_retries, jitter_percent)
    }

    /// Create an exponential backoff policy using a single base interval.
    ///
    /// Delay before attempt `n` (`n >= 2`): `min(base * 2^(n-2), max_delay)`,
    /// moved by up to `jitter_percent` percent and never above `max_delay`, with a
    /// 1-second floor.
    pub fn exponential(
        base: Duration,
        max_retries: u32,
        jitter_percent: u8,
    ) -> Result<Self, RetryPolicyError> {
        let base_micros = duration_to_whole_micros(base)?;
        if base_micros < MIN_RETRY_INTERVAL_MICROS {
            return Err(RetryPolicyError::IntervalBelowMinimum(base_micros));
        }
        if !(MIN_RETRIES..=MAX_RETRIES).contains(&max_retries) {
            return Err(RetryPolicyError::MaxRetriesOutOfRange(max_retries));
        }
        if jitter_percent > MAX_JITTER_PERCENT {
            return Err(RetryPolicyError::JitterOutOfRange(jitter_percent));
        }
        Ok(Self {
            max_retries,
            intervals_micros: vec![base_micros],
            backoff_strategy: BackoffStrategy::Exponential,
            jitter_percent,
            max_delay_micros: None,
        })
    }

    /// Set an opt-in maximum retry delay: no delay is above it, with its jitter
    /// too.
    pub fn with_max_delay(mut self, max_delay: Duration) -> Result<Self, RetryPolicyError> {
        let micros = duration_to_whole_micros(max_delay)?;
        if micros == 0 {
            return Err(RetryPolicyError::NonPositiveMaxDelay);
        }
        self.max_delay_micros = Some(micros);
        Ok(self)
    }

    /// Total attempts (`2..=32,767`) allowed by this policy (`max_retries + 1`).
    pub fn max_attempts(&self) -> i16 {
        i16::try_from(self.max_retries.saturating_add(1)).unwrap_or(MAX_MAX_ATTEMPTS)
    }

    /// Validate internal consistency (used after deserialization).
    pub fn validate(&self) -> Result<(), RetryPolicyError> {
        if !(MIN_RETRIES..=MAX_RETRIES).contains(&self.max_retries) {
            return Err(RetryPolicyError::MaxRetriesOutOfRange(self.max_retries));
        }
        if self.intervals_micros.is_empty() {
            return Err(RetryPolicyError::EmptyIntervals);
        }
        for &interval in &self.intervals_micros {
            if interval < MIN_RETRY_INTERVAL_MICROS {
                return Err(RetryPolicyError::IntervalBelowMinimum(interval));
            }
            if interval > MAX_RETRY_DURATION_MICROS {
                return Err(RetryPolicyError::DurationTooLarge);
            }
        }
        if self.jitter_percent > MAX_JITTER_PERCENT {
            return Err(RetryPolicyError::JitterOutOfRange(self.jitter_percent));
        }
        match self.backoff_strategy {
            BackoffStrategy::Fixed => {
                if self.intervals_micros.len() != 1
                    && self.intervals_micros.len() != self.max_retries as usize
                {
                    return Err(RetryPolicyError::FixedIntervalsMismatch {
                        intervals_len: self.intervals_micros.len(),
                        max_retries: self.max_retries,
                    });
                }
            }
            BackoffStrategy::Exponential => {
                if self.intervals_micros.len() != 1 {
                    return Err(RetryPolicyError::ExponentialMultipleIntervals(
                        self.intervals_micros.len(),
                    ));
                }
            }
        }
        if let Some(cap) = self.max_delay_micros {
            if cap == 0 {
                return Err(RetryPolicyError::NonPositiveMaxDelay);
            }
            if cap > MAX_RETRY_DURATION_MICROS {
                return Err(RetryPolicyError::DurationTooLarge);
            }
        }
        Ok(())
    }
}

/// Options for a task definition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskOptions {
    /// Unique task identifier (decoupled from function names).
    pub task_name: String,

    /// Target queue name (None = default queue).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,

    /// Task expiry deadline (task skipped if execution has not started by this time).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub good_until: Option<chrono::DateTime<chrono::Utc>>,

    /// Error codes that trigger automatic retries.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_for: Option<Vec<TaskErrorCode>>,

    /// Retry timing and backoff configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<RetryPolicy>,

    /// Per-task execution time limit in whole microseconds (minimum 1,000,000), measured
    /// around user-code execution. On expiry the task fails with
    /// `OutcomeCode::TaskTimeout`; retry is opt-in by listing `"TASK_TIMEOUT"`
    /// in `retry_for`.
    ///
    /// Cancellation semantics differ by task kind:
    /// - **Async tasks** are aborted at their next `.await` point (cleanly
    ///   cancelled).
    /// - **Blocking tasks** (`spawn_blocking`) CANNOT be aborted in-process: the
    ///   worker stops awaiting the thread and finalizes as `TASK_TIMEOUT`, but
    ///   the thread runs to completion and its result is discarded. There is no
    ///   way to forcibly stop synchronous, CPU-bound user code mid-execution
    ///   inside the process. Use `timeout_micros` on blocking tasks as a
    ///   finalize-deadline, not a guaranteed-stop.
    ///
    /// A `SHARED_ASYNC` or `SHARED_THREAD` task must carry one: a new send
    /// refuses a shared class without it (`check_shared_timeout`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_micros: Option<u64>,

    /// How a worker runs the task: in an isolated child (the default), on a
    /// seat of a shared async child, or on a seat of a shared thread child.
    #[serde(default = "isolated")]
    pub execution: ExecutionMode,

    /// The cancel grace of the task in whole microseconds, from
    /// [`MIN_CANCEL_GRACE_MICROS`] to [`MAX_CANCEL_GRACE_MICROS`] (Python
    /// `cancel_grace_micros`):
    ///
    /// - `SHARED_ASYNC`: the time from the cancel (at the deadline, or at an
    ///   operator cancel) to the second cancel (Rust: the drop of its
    ///   future). The task carries one, and it must.
    /// - `ISOLATED`: the time from the timeout or an operator cancel to the
    ///   kill of the child when the run has not ended. The task may carry one
    ///   (none: an operator cancel kills nothing, and the kill comes
    ///   [`DEFAULT_CANCEL_GRACE_MICROS`](super::DEFAULT_CANCEL_GRACE_MICROS)
    ///   after the timeout).
    /// - `SHARED_THREAD`: the task carries none.
    ///
    /// The client checks the bounds once, when it registers the task
    /// ([`check_cancel_grace_micros`]). Enqueue refuses a grace on
    /// `SHARED_THREAD`, a `SHARED_ASYNC` task without one, and a grace
    /// outside the bounds (`stored_execution`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_grace_micros: Option<u64>,

    /// How much live output one attempt of the task may store.
    #[serde(default)]
    pub output_limit: TaskOutputLimit,
}

impl TaskOptions {
    /// What an isolated task does at a stop request, from its stored
    /// `cancel_grace_micros`: `KillAfterGrace` when a grace is stored,
    /// `LeaveToBody` when none is stored. `None` for shared execution modes.
    pub const fn isolated_on_stop_request(&self) -> Option<super::execution::OnStopRequest> {
        match self.execution {
            ExecutionMode::Isolated => match self.cancel_grace_micros {
                Some(_) => Some(super::execution::OnStopRequest::KillAfterGrace),
                None => Some(super::execution::OnStopRequest::LeaveToBody),
            },
            ExecutionMode::SharedAsync | ExecutionMode::SharedThread => None,
        }
    }

    /// The stored `task_options` text of this task, in Python's layout
    /// (`clients/python/perennial/core/codec/task_options.py`, `serialize_task_options`), the
    /// one layout the core reads at enqueue and at dispatch:
    ///
    /// ```json
    /// {"retry_policy": {"max_retries": 3, "intervals_micros": [60000000, 300000000, 900000000],
    ///                   "backoff_strategy": "fixed", "jitter_percent": 25,
    ///                   "retry_for": ["STORAGE_ERROR"]},
    ///  "good_until": null, "timeout_micros": 2000000, "execution": "ISOLATED",
    ///  "cancel_grace_micros": null}
    /// ```
    ///
    /// - `retry_policy` holds the policy with `retry_for` inside it, and
    ///   `max_delay_micros` only when set; it is `null` with no policy. Codes
    ///   without a policy are not stored: with no policy a task has no retry.
    /// - `good_until` is `null`: a task has no deadline of its own. A send
    ///   with a deadline stores [`Self::stored_send_options_text`]; a workflow
    ///   node merges its deadline into this text.
    /// - `execution` is the class of the task, and `cancel_grace_micros` its
    ///   grace, `null` when it has none. The text holds what the options say:
    ///   a grace on `SHARED_THREAD`, or a `SHARED_ASYNC` task without one, is
    ///   refused at enqueue (`stored_execution`), and a shared class without
    ///   `timeout_micros` is refused at a new send (`check_shared_timeout`).
    /// - `output_limit` is there only when the task declares one: a number of
    ///   bytes, or `"UNLIMITED"`.
    ///
    /// Every task gets the text, as every Python task does: an `ISOLATED`
    /// task with no grace, no retry policy and no timeout stores the text
    /// with nulls (`tests/fixtures/stored_forms/task_options.json`).
    pub fn stored_options_text(&self) -> String {
        self.stored_text(None)
    }

    /// The stored `task_options` text of a send of this task with the
    /// deadline `good_until` (Python `serialize_task_options` of the send's
    /// options, `clients/python/perennial/core/task_decorator.py`): the text of
    /// [`Self::stored_options_text`] with `good_until` as Python's
    /// `isoformat()` writes an aware UTC time (`+00:00`, 6 fraction digits
    /// when the microsecond is not 0). The send also stores the deadline in
    /// the row's `good_until` column. Pure.
    pub fn stored_send_options_text(&self, good_until: chrono::DateTime<chrono::Utc>) -> String {
        self.stored_text(Some(python_isoformat_utc(good_until)))
    }

    /// The stored text with `good_until` as given (`None` is `null`).
    fn stored_text(&self, good_until: Option<String>) -> String {
        let stored = StoredTaskOptions {
            retry_policy: self.retry_policy.as_ref().map(|policy| StoredRetryPolicy {
                max_retries: policy.max_retries,
                intervals_micros: &policy.intervals_micros,
                backoff_strategy: policy.backoff_strategy,
                jitter_percent: policy.jitter_percent,
                max_delay_micros: policy.max_delay_micros,
                // Store each code as its plain name; the tagged serde
                // form of a built-in code is refused by the reader.
                retry_for: self
                    .retry_for
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .map(ToString::to_string)
                    .collect(),
            }),
            good_until,
            timeout_micros: self.timeout_micros,
            execution: self.execution.as_str(),
            cancel_grace_micros: self.cancel_grace_micros,
            output_limit: self.output_limit.stored(),
        };
        // Every field is a plain number, string, bool or list of them, so the
        // encode cannot fail.
        serde_json::to_string(&stored).expect("stored task options encode to JSON")
    }
}

/// The options of a database step task: its retry policy and its timeout.
/// The task has no queue, no execution class and no cancel grace, so its
/// stored text holds none of them.
#[derive(Debug, Clone)]
pub struct DatabaseStepOptions {
    pub task_name: String,
    pub retry_for: Option<Vec<TaskErrorCode>>,
    pub retry_policy: Option<RetryPolicy>,
    pub timeout_micros: u64,
}

impl DatabaseStepOptions {
    /// The stored `task_options` text of the task: the keys of
    /// [`TaskOptions::stored_options_text`] that a database step has
    /// (`retry_policy`, `good_until`, `timeout_micros`), with no `execution` and
    /// no `cancel_grace_micros`. Pure.
    pub fn stored_options_text(&self) -> String {
        let stored = StoredDatabaseStepOptions {
            retry_policy: self.retry_policy.as_ref().map(|policy| StoredRetryPolicy {
                max_retries: policy.max_retries,
                intervals_micros: &policy.intervals_micros,
                backoff_strategy: policy.backoff_strategy,
                jitter_percent: policy.jitter_percent,
                max_delay_micros: policy.max_delay_micros,
                retry_for: self
                    .retry_for
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .map(ToString::to_string)
                    .collect(),
            }),
            good_until: None,
            timeout_micros: self.timeout_micros,
        };
        // Every field is a plain number, string, bool or list of them, so the
        // encode cannot fail.
        serde_json::to_string(&stored).expect("stored database step options encode to JSON")
    }
}

/// The stored `task_options` text that the core reads for the retry of an
/// inline step: `retry_policy`, `good_until` and `timeout_micros` (the keys
/// that the step reader reads, with the timeout as given, or null). Pure.
pub fn stored_step_options_text(
    retry_policy: Option<&RetryPolicy>,
    retry_for: Option<&[TaskErrorCode]>,
    timeout_micros: Option<u64>,
) -> String {
    let stored = StoredStepOptionsText {
        retry_policy: retry_policy.map(|policy| StoredRetryPolicy {
            max_retries: policy.max_retries,
            intervals_micros: &policy.intervals_micros,
            backoff_strategy: policy.backoff_strategy,
            jitter_percent: policy.jitter_percent,
            max_delay_micros: policy.max_delay_micros,
            retry_for: retry_for
                .unwrap_or_default()
                .iter()
                .map(ToString::to_string)
                .collect(),
        }),
        good_until: None,
        timeout_micros,
    };
    serde_json::to_string(&stored).expect("stored step options encode to JSON")
}

/// The stored text of an inline step task, in the key order of
/// [`StoredTaskOptions`].
#[derive(Serialize)]
struct StoredStepOptionsText<'a> {
    retry_policy: Option<StoredRetryPolicy<'a>>,
    good_until: Option<String>,
    timeout_micros: Option<u64>,
}

/// The stored text of a database step task, in the key order of
/// [`StoredTaskOptions`].
#[derive(Serialize)]
struct StoredDatabaseStepOptions<'a> {
    retry_policy: Option<StoredRetryPolicy<'a>>,
    good_until: Option<String>,
    timeout_micros: u64,
}

/// Python's stored task options, in its key order.
#[derive(Serialize)]
struct StoredTaskOptions<'a> {
    retry_policy: Option<StoredRetryPolicy<'a>>,
    good_until: Option<String>,
    timeout_micros: Option<u64>,
    execution: &'static str,
    cancel_grace_micros: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_limit: Option<StoredOutputLimit>,
}

/// Stored retry policy object inside `task_options`.
#[derive(Serialize)]
struct StoredRetryPolicy<'a> {
    max_retries: u32,
    intervals_micros: &'a [u64],
    backoff_strategy: BackoffStrategy,
    jitter_percent: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_delay_micros: Option<u64>,
    retry_for: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_retry_policy() {
        let policy = RetryPolicy::fixed_intervals(
            vec![
                Duration::from_secs(60),
                Duration::from_secs(300),
                Duration::from_secs(900),
            ],
            25,
        )
        .unwrap();
        assert_eq!(policy.max_retries, 3);
        assert_eq!(
            policy.intervals_micros,
            vec![60_000_000, 300_000_000, 900_000_000]
        );
        assert_eq!(policy.backoff_strategy, BackoffStrategy::Fixed);
        assert_eq!(policy.jitter_percent, 25);
        assert!(policy.validate().is_ok());

        // Single constant delay with arbitrary max_retries, sub-second fraction, and > 1 day.
        let constant = RetryPolicy::fixed_constant(Duration::from_millis(1_500), 10, 0).unwrap();
        assert_eq!(constant.max_retries, 10);
        assert_eq!(constant.intervals_micros, vec![1_500_000]);
        assert!(constant.validate().is_ok());

        let two_days = RetryPolicy::fixed_constant(Duration::from_secs(2 * 86_400), 2, 10).unwrap();
        assert_eq!(two_days.intervals_micros, vec![172_800_000_000]);
        assert!(two_days.validate().is_ok());
    }

    #[test]
    fn exponential_retry_policy() {
        let policy = RetryPolicy::exponential(Duration::from_secs(30), 5, 0).unwrap();
        assert_eq!(policy.max_retries, 5);
        assert_eq!(policy.intervals_micros, vec![30_000_000]);
        assert_eq!(policy.backoff_strategy, BackoffStrategy::Exponential);
        assert_eq!(policy.jitter_percent, 0);
        assert!(policy.validate().is_ok());

        // Sub-second resolution and > 1 day base accepted.
        let sub = RetryPolicy::exponential(Duration::from_micros(1_250_000), 3, 50).unwrap();
        assert_eq!(sub.intervals_micros, vec![1_250_000]);
        assert!(sub.validate().is_ok());

        let long = RetryPolicy::exponential(Duration::from_secs(100_000), 2, 100).unwrap();
        assert_eq!(long.intervals_micros, vec![100_000_000_000]);
        assert!(long.validate().is_ok());
    }

    #[test]
    fn fixed_mismatch_and_invalid_bounds_rejected() {
        let policy = RetryPolicy {
            max_retries: 3,
            intervals_micros: vec![60_000_000, 300_000_000],
            backoff_strategy: BackoffStrategy::Fixed,
            jitter_percent: 25,
            max_delay_micros: None,
        };
        assert!(matches!(
            policy.validate(),
            Err(RetryPolicyError::FixedIntervalsMismatch {
                intervals_len: 2,
                max_retries: 3
            })
        ));
        assert_eq!(
            RetryPolicy::fixed_constant(Duration::from_millis(999), 1, 0),
            Err(RetryPolicyError::IntervalBelowMinimum(999_000))
        );
        assert_eq!(
            RetryPolicy::fixed_constant(Duration::from_nanos(1_000_000_500), 1, 0),
            Err(RetryPolicyError::SubMicrosecondDuration)
        );
        assert_eq!(
            RetryPolicy::fixed_constant(Duration::from_secs(2), 1, 101),
            Err(RetryPolicyError::JitterOutOfRange(101))
        );
    }

    #[test]
    fn exponential_multiple_intervals_rejected() {
        let policy = RetryPolicy {
            max_retries: 3,
            intervals_micros: vec![30_000_000, 60_000_000],
            backoff_strategy: BackoffStrategy::Exponential,
            jitter_percent: 25,
            max_delay_micros: None,
        };
        assert!(policy.validate().is_err());
    }

    #[test]
    fn zero_max_retries_rejected() {
        let result = RetryPolicy::exponential(Duration::from_secs(30), 0, 25);
        assert!(result.is_err());
    }

    #[test]
    fn serde_round_trip() {
        let policy = RetryPolicy::fixed_intervals(
            vec![
                Duration::from_secs(60),
                Duration::from_secs(300),
                Duration::from_secs(900),
            ],
            25,
        )
        .unwrap();
        let json = serde_json::to_string(&policy).unwrap();
        let back: RetryPolicy = serde_json::from_str(&json).unwrap();
        assert_eq!(back, policy);
        assert!(back.validate().is_ok());
    }

    #[test]
    fn stored_options_text_with_both_fields() {
        use super::super::error::{CustomCode, TaskErrorCode};

        let opts = TaskOptions {
            task_name: "my_task".to_owned(),
            queue: Some("high".to_owned()),
            good_until: None,
            retry_for: Some(vec![TaskErrorCode::Custom(
                CustomCode::parse("STORAGE_ERROR").unwrap(),
            )]),
            retry_policy: Some(
                RetryPolicy::fixed_intervals(
                    vec![
                        Duration::from_secs(60),
                        Duration::from_secs(300),
                        Duration::from_secs(900),
                    ],
                    25,
                )
                .unwrap(),
            ),
            timeout_micros: None,
            execution: ExecutionMode::Isolated,
            cancel_grace_micros: None,
            output_limit: crate::core::task::TaskOutputLimit::NotDeclared,
        };

        let json = opts.stored_options_text();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();

        assert_eq!(
            parsed,
            serde_json::json!({
                "retry_policy": {
                    "max_retries": 3,
                    "intervals_micros": [60_000_000, 300_000_000, 900_000_000],
                    "backoff_strategy": "fixed",
                    "jitter_percent": 25,
                    "retry_for": ["STORAGE_ERROR"],
                },
                "good_until": null,
                "timeout_micros": null,
                "execution": "ISOLATED",
                "cancel_grace_micros": null,
            })
        );
    }

    /// A built-in code is stored as its plain name.
    #[test]
    fn a_builtin_retry_code_is_stored_as_its_name() {
        use super::super::error::{BuiltInTaskCode, OutcomeCode, TaskErrorCode};

        let opts = TaskOptions {
            task_name: "my_task".to_owned(),
            queue: None,
            good_until: None,
            retry_for: Some(vec![TaskErrorCode::BuiltIn(BuiltInTaskCode::Outcome(
                OutcomeCode::TaskTimeout,
            ))]),
            retry_policy: Some(RetryPolicy::exponential(Duration::from_secs(30), 2, 0).unwrap()),
            timeout_micros: Some(5_000_000),
            execution: ExecutionMode::Isolated,
            cancel_grace_micros: None,
            output_limit: crate::core::task::TaskOutputLimit::NotDeclared,
        };
        let json = opts.stored_options_text();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();

        assert_eq!(
            parsed["retry_policy"]["retry_for"],
            serde_json::json!(["TASK_TIMEOUT"])
        );
    }

    /// The core writes the layout its worker reads: the dispatch reader takes
    /// the stored text as a policy and a timeout, not as a refusal. An
    /// `ISOLATED` task with no grace stores none.
    #[test]
    fn the_stored_text_is_what_the_dispatch_reader_accepts() {
        use super::super::error::{CustomCode, TaskErrorCode};
        use crate::worker::retry::{
            read_stored_options, StoredCancelGrace, StoredOptions, StoredRetry, StoredTimeout,
        };

        let opts = TaskOptions {
            task_name: "my_task".to_owned(),
            queue: None,
            good_until: None,
            retry_for: Some(vec![TaskErrorCode::Custom(
                CustomCode::parse("STORAGE_ERROR").unwrap(),
            )]),
            retry_policy: Some(
                RetryPolicy::fixed_intervals(
                    vec![Duration::from_secs(60), Duration::from_secs(300)],
                    25,
                )
                .unwrap()
                .with_max_delay(Duration::from_secs(600))
                .unwrap(),
            ),
            timeout_micros: Some(2_000_000),
            execution: ExecutionMode::Isolated,
            cancel_grace_micros: None,
            output_limit: crate::core::task::TaskOutputLimit::NotDeclared,
        };
        let json = opts.stored_options_text();

        match read_stored_options(Some(&json)) {
            StoredOptions::Readable {
                timeout: StoredTimeout::Limit(limit),
                cancel_grace: StoredCancelGrace::NotStored,
                retry: StoredRetry::Policy(_),
                output_limit: _,
            } => assert_eq!(limit, std::time::Duration::from_millis(2_000)),
            other => panic!("the dispatch reader refused the stored options: {other:?}"),
        }
    }

    fn options_of(
        execution: ExecutionMode,
        cancel_grace_micros: Option<u64>,
        timeout_micros: Option<u64>,
    ) -> TaskOptions {
        TaskOptions {
            task_name: "my_task".to_owned(),
            queue: None,
            good_until: None,
            retry_for: None,
            retry_policy: None,
            timeout_micros,
            execution,
            cancel_grace_micros,
            output_limit: crate::core::task::TaskOutputLimit::NotDeclared,
        }
    }

    fn stored_object(options: &TaskOptions) -> serde_json::Map<String, serde_json::Value> {
        let text = options.stored_options_text();
        match serde_json::from_str(&text).expect("the stored options are JSON") {
            serde_json::Value::Object(object) => object,
            other => panic!("the stored options are an object, got {other}"),
        }
    }

    /// #826: the class and the grace of a task reach its stored options,
    /// and enqueue and dispatch read them back: one fact for the stored text
    /// and the worker manifest.
    #[test]
    fn a_shared_async_task_stores_its_class_and_its_grace() {
        use crate::core::task::execution::stored_execution;
        use crate::worker::retry::{read_stored_options, StoredCancelGrace, StoredOptions};

        let options = options_of(ExecutionMode::SharedAsync, Some(500_000), Some(3_000_000));
        let stored = stored_object(&options);
        assert_eq!(stored["execution"], "SHARED_ASYNC");
        assert_eq!(stored["cancel_grace_micros"], 500_000);
        assert_eq!(stored["timeout_micros"], 3_000_000);
        assert_eq!(
            stored_execution(Some(&stored)),
            Ok(ExecutionMode::SharedAsync)
        );

        let text = options.stored_options_text();
        match read_stored_options(Some(&text)) {
            StoredOptions::Readable {
                cancel_grace: StoredCancelGrace::Grace(grace),
                ..
            } => assert_eq!(grace, std::time::Duration::from_millis(500)),
            other => panic!("the dispatch reader refused the stored options: {other:?}"),
        }
    }

    /// A shared thread task stores its class with no grace; a class with no
    /// policy and no timeout still stores its options.
    #[test]
    fn a_shared_class_stores_its_options_with_no_policy() {
        use crate::core::task::execution::stored_execution;

        let thread = stored_object(&options_of(ExecutionMode::SharedThread, None, None));
        assert_eq!(thread["execution"], "SHARED_THREAD");
        assert_eq!(thread["cancel_grace_micros"], serde_json::Value::Null);
        assert_eq!(
            stored_execution(Some(&thread)),
            Ok(ExecutionMode::SharedThread)
        );
    }

    /// The text holds what the options say; enqueue refuses a grace on
    /// `SHARED_THREAD` and a `SHARED_ASYNC` task with no grace.
    #[test]
    fn enqueue_refuses_a_grace_that_does_not_fit_the_class() {
        use crate::core::task::execution::stored_execution;

        let grace = DEFAULT_CANCEL_GRACE_MICROS;
        let on_thread = stored_object(&options_of(ExecutionMode::SharedThread, Some(grace), None));
        assert!(stored_execution(Some(&on_thread)).is_err());
        let without = stored_object(&options_of(ExecutionMode::SharedAsync, None, Some(1_000)));
        assert!(stored_execution(Some(&without)).is_err());
    }

    /// An `ISOLATED` task stores its grace, and enqueue and dispatch read it
    /// back: the worker kills the child that long after an operator cancel.
    #[test]
    fn an_isolated_task_stores_its_grace() {
        use crate::core::task::execution::stored_execution;
        use crate::worker::retry::{read_stored_options, StoredCancelGrace, StoredOptions};

        let options = options_of(ExecutionMode::Isolated, Some(2_000_000), Some(30_000_000));
        let stored = stored_object(&options);
        assert_eq!(stored["execution"], "ISOLATED");
        assert_eq!(stored["cancel_grace_micros"], 2_000_000);
        assert_eq!(stored_execution(Some(&stored)), Ok(ExecutionMode::Isolated));

        let text = options.stored_options_text();
        match read_stored_options(Some(&text)) {
            StoredOptions::Readable {
                cancel_grace: StoredCancelGrace::Grace(grace),
                ..
            } => assert_eq!(grace, std::time::Duration::from_millis(2_000)),
            other => panic!("the dispatch reader refused the stored options: {other:?}"),
        }
    }

    #[test]
    fn a_cancel_grace_is_above_zero_with_no_maximum_below_the_stored_width() {
        assert_eq!(check_cancel_grace_micros(1), Ok(1));
        assert_eq!(check_cancel_grace_micros(10_001), Ok(10_001));
        assert_eq!(check_cancel_grace_micros(5_184_000_000), Ok(5_184_000_000));
        assert_eq!(
            check_cancel_grace_micros(i64::MAX as u64),
            Ok(i64::MAX as u64)
        );
        assert_eq!(
            check_cancel_grace_micros(0),
            Err(CancelGraceOutOfRange { value: 0 })
        );
        assert_eq!(
            check_cancel_grace_micros((i64::MAX as u64) + 1),
            Err(CancelGraceOutOfRange {
                value: (i64::MAX as u64) + 1
            })
        );
        assert_eq!(
            check_cancel_grace_micros(DEFAULT_CANCEL_GRACE_MICROS),
            Ok(5_000_000)
        );
    }

    /// serde reads the grace as a plain number, and options with no class
    /// read as `ISOLATED`. The bounds are the check of the registration
    /// ([`check_cancel_grace_micros`]), not of serde.
    #[test]
    fn serde_reads_the_class_and_the_grace_as_plain_values() {
        let isolated: TaskOptions =
            serde_json::from_str(r#"{"task_name": "t"}"#).expect("the class is optional");
        assert_eq!(isolated.execution, ExecutionMode::Isolated);
        assert_eq!(isolated.cancel_grace_micros, None);

        let shared: TaskOptions = serde_json::from_str(
            r#"{"task_name": "t", "execution": "SHARED_ASYNC", "cancel_grace_micros": 250}"#,
        )
        .expect("a grace inside its bounds");
        assert_eq!(shared.execution, ExecutionMode::SharedAsync);
        assert_eq!(shared.cancel_grace_micros, Some(250));

        let below: TaskOptions = serde_json::from_str(
            r#"{"task_name": "t", "execution": "SHARED_ASYNC", "cancel_grace_micros": 50}"#,
        )
        .expect("serde does not check the bounds");
        assert_eq!(below.cancel_grace_micros, Some(50));
    }

    /// Python stores the text for every task: an isolated task with no
    /// options stores the nulls (`serialize_task_options`).
    #[test]
    fn an_isolated_task_with_no_options_stores_the_text_with_nulls() {
        let opts = TaskOptions {
            task_name: "my_task".to_owned(),
            queue: Some("high".to_owned()),
            good_until: None,
            retry_for: None,
            retry_policy: None,
            timeout_micros: None,
            execution: ExecutionMode::Isolated,
            cancel_grace_micros: None,
            output_limit: crate::core::task::TaskOutputLimit::NotDeclared,
        };
        assert_eq!(
            opts.stored_options_text(),
            r#"{"retry_policy":null,"good_until":null,"timeout_micros":null,"execution":"ISOLATED","cancel_grace_micros":null}"#
        );
    }

    #[test]
    fn stored_options_text_emits_timeout_micros_alone() {
        // timeout_micros must reach the wire even with no retry options set — the
        // bug Perennial PR #102 fixed (serializer dropped non-retry fields).
        let opts = TaskOptions {
            task_name: "my_task".to_owned(),
            queue: None,
            good_until: None,
            retry_for: None,
            retry_policy: None,
            timeout_micros: Some(2_000_000),
            execution: ExecutionMode::Isolated,
            cancel_grace_micros: None,
            output_limit: crate::core::task::TaskOutputLimit::NotDeclared,
        };
        let json = opts.stored_options_text();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["timeout_micros"], 2_000_000);
    }

    /// A timeout and a grace with a part below one millisecond are valid
    /// lengths: the stored text keeps every microsecond, and the dispatch
    /// reader gives the same length back.
    #[test]
    fn a_length_with_a_part_below_one_millisecond_is_stored_and_read_back() {
        use crate::worker::retry::{read_stored_options, StoredCancelGrace, StoredOptions};

        let options = options_of(ExecutionMode::SharedAsync, Some(1_500), Some(2_000_500));
        let stored = stored_object(&options);
        assert_eq!(stored["timeout_micros"], 2_000_500);
        assert_eq!(stored["cancel_grace_micros"], 1_500);
        match read_stored_options(Some(&options.stored_options_text())) {
            StoredOptions::Readable {
                timeout: crate::worker::retry::StoredTimeout::Limit(limit),
                cancel_grace: StoredCancelGrace::Grace(grace),
                ..
            } => {
                assert_eq!(limit, std::time::Duration::from_micros(2_000_500));
                assert_eq!(grace, std::time::Duration::from_micros(1_500));
            }
            other => panic!("the dispatch reader refused the stored options: {other:?}"),
        }
    }

    #[test]
    fn with_max_delay_sets_cap() {
        let policy = RetryPolicy::exponential(Duration::from_secs(60), 5, 0)
            .unwrap()
            .with_max_delay(Duration::from_secs(600))
            .unwrap();
        assert_eq!(policy.max_delay_micros, Some(600_000_000));
        assert!(policy.validate().is_ok());
    }

    #[test]
    fn zero_max_delay_rejected() {
        let err = RetryPolicy::exponential(Duration::from_secs(60), 5, 0)
            .unwrap()
            .with_max_delay(Duration::ZERO);
        assert_eq!(err, Err(RetryPolicyError::NonPositiveMaxDelay));
    }

    #[test]
    fn max_delay_micros_omitted_when_unset() {
        let policy = RetryPolicy::exponential(Duration::from_secs(60), 5, 0).unwrap();
        let value = serde_json::to_value(&policy).unwrap();
        assert!(value.get("max_delay_micros").is_none());
    }

    #[test]
    fn max_delay_micros_serialized_when_set() {
        let policy = RetryPolicy::exponential(Duration::from_secs(60), 5, 0)
            .unwrap()
            .with_max_delay(Duration::from_millis(600_500))
            .unwrap();
        let value = serde_json::to_value(&policy).unwrap();
        assert_eq!(value["max_delay_micros"], 600_500_000);

        let opts = TaskOptions {
            task_name: "capped".to_owned(),
            queue: None,
            good_until: None,
            retry_for: None,
            retry_policy: Some(policy),
            timeout_micros: None,
            execution: ExecutionMode::Isolated,
            cancel_grace_micros: None,
            output_limit: crate::core::task::TaskOutputLimit::NotDeclared,
        };
        let json = opts.stored_options_text();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["retry_policy"]["max_delay_micros"], 600_500_000);
    }
}
