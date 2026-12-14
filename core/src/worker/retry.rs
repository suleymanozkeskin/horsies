//! The retry rule and the stored run limits of a claimed task.
//!
//! One rule serves the worker and the reaper. Python reference for the
//! stored timeout: `clients/python/horsies/core/worker/stored_timeout.py`.
//!
//! The stored `task_options` text is read once, when the task is dispatched,
//! into [`StoredOptions`]. A value that does not fit the rule that wrote it is
//! not replaced by a default: the task fails before user code runs, with
//! `WORKER_SERIALIZATION_ERROR` (see `StoredOptions::run_permit`). The text
//! is read by Python's `loads_json` rule (`core::codec::python_loads`): an
//! int of up to 4300 digits reads, and an object that repeats a key does not.
//! The `retry_policy` is read by Python's `RetryPolicy` rule
//! (`stored_policy`). Each refusal has Python's text.
//!
//! Layout of the stored options (Python's): a JSON object whose
//! `retry_policy` key holds the policy, with `retry_for` inside it, and
//! whose `timeout_ms` key holds the timeout. Other keys of the object are not
//! read here.
//!
//! Does no I/O and logs nothing.

use std::time::Duration;

use rand::RngExt;
use serde_json::value::RawValue;

mod stored_policy;

use crate::core::codec::python_loads::{check_python_loads, PythonType};
use stored_policy::{python_value, JsonInt, PolicyRead, PythonValue, RawMembers};

/// The smallest stored `timeout_ms` (Python `MIN_TASK_TIMEOUT_MS`).
pub const MIN_TASK_TIMEOUT_MS: u64 = 1_000;
/// The largest stored `timeout_ms`, about 49.7 days (Python `MAX_TASK_TIMEOUT_MS`).
pub const MAX_TASK_TIMEOUT_MS: u64 = 4_294_967_295;
/// The smallest stored `cancel_grace_ms` (Python `MIN_CANCEL_GRACE_MS`).
pub const MIN_CANCEL_GRACE_MS: u64 = 1;
/// The largest stored `cancel_grace_ms` (Python `MAX_CANCEL_GRACE_MS`).
///
/// v9 states no maximum. The bound is the width of the stored value: a
/// `u32` of milliseconds, as for the task timeout.
pub const MAX_CANCEL_GRACE_MS: u64 = u32::MAX as u64;
/// The most retries one task can have (Python `MAX_RETRY_ATTEMPTS`).
pub const MAX_RETRY_ATTEMPTS: u32 = crate::core::task::options::MAX_RETRIES;
/// The largest retry interval in seconds (Python `RetryPolicy.intervals_seconds`).
pub const MAX_RETRY_INTERVAL_SECONDS: u32 = 86_400;
/// The least wait before a row that went back to its queue is claimed
/// again. It is the floor of a charged retry's delay (jitter is added
/// above it), the wait after the release of an unstarted attempt
/// (`crate::worker::unstarted_reclaim`), and the floor of the wait after
/// the return of an unregistered claim (`crate::broker::claims`): a turn
/// that charges no attempt never comes back sooner than a charged retry.
pub(crate) const RECLAIM_FLOOR: Duration = Duration::from_secs(1);
/// The jitter adds up to this fraction of the base delay.
pub(crate) const JITTER_FRACTION: f64 = 0.25;
/// The start of every refusal text of a stored retry policy (Python
/// `read_claimed_options`).
const RETRY_POLICY_REFUSAL_PREFIX: &str = "stored retry_policy does not validate: ";

// ---------------------------------------------------------------------------
// Stored options
// ---------------------------------------------------------------------------

/// The `task_options` of a claimed row, read once at dispatch.
#[derive(Debug, Clone, PartialEq)]
pub enum StoredOptions {
    /// The row has no options, or the text is a JSON object.
    Readable {
        timeout: StoredTimeout,
        cancel_grace: StoredCancelGrace,
        retry: StoredRetry,
    },
    /// The text does not parse, or is not a JSON object. The retry policy is
    /// in the options, so such a task cannot retry.
    Unreadable { reason: String },
}

/// The timeout a readable row stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoredTimeout {
    /// No `timeout_ms` key, or `null`.
    NoTimeout,
    /// A `timeout_ms` from [`MIN_TASK_TIMEOUT_MS`] to [`MAX_TASK_TIMEOUT_MS`].
    Limit(Duration),
    /// A `timeout_ms` that is not an int inside the bounds.
    Invalid(TimeoutRefusal),
}

/// Why a stored `timeout_ms` cannot be used (Python `_timeout_value`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeoutRefusal {
    /// The value is of this Python type, not an int.
    NotAnInteger {
        found: NotAnInt,
    },
    BelowMinimum,
    AboveMaximum,
}

/// The cancel grace a readable row stores. A `SHARED_ASYNC` row needs one;
/// the dispatch route refuses such a row without a usable grace. An
/// `ISOLATED` row may store one: the kill of its child that long after an
/// operator cancel; the route refuses a grace outside the bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoredCancelGrace {
    /// No `cancel_grace_ms` key, or `null`.
    NotStored,
    /// A `cancel_grace_ms` from [`MIN_CANCEL_GRACE_MS`] to
    /// [`MAX_CANCEL_GRACE_MS`].
    Grace(Duration),
    /// A `cancel_grace_ms` that is not an int inside the bounds.
    Invalid(GraceRefusal),
}

/// Why a stored `cancel_grace_ms` cannot be used (Python
/// `shared_async_grace_error`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraceRefusal {
    /// The value is of this Python type, not an int.
    NotAnInteger {
        found: NotAnInt,
    },
    BelowMinimum,
    AboveMaximum,
}

/// The Python type of a stored value that is neither `None` nor an int, as
/// `type(value).__name__` writes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotAnInt {
    Bool,
    Float,
    Str,
    List,
    Dict,
}

impl NotAnInt {
    /// The name that `type(value).__name__` gives.
    pub fn python_name(self) -> &'static str {
        match self {
            Self::Bool => "bool",
            Self::Float => "float",
            Self::Str => "str",
            Self::List => "list",
            Self::Dict => "dict",
        }
    }
}

/// The retry policy a readable row stores.
#[derive(Debug, Clone, PartialEq)]
pub enum StoredRetry {
    /// No `retry_policy` key, or `null`.
    NoPolicy,
    /// A policy that fits the rule that wrote it.
    Policy(RetryRule),
    /// A `retry_policy` value that does not fit that rule.
    Invalid { reason: String },
}

/// The backoff of a retry rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backoff {
    /// Attempt `n` waits `intervals_seconds[min(n, len) - 1]`.
    Fixed,
    /// Attempt `n` waits `intervals_seconds[0] * 2^(n - 1)`.
    Exponential,
}

/// The upper bound of a retry delay. Python's `max_delay_seconds` is a
/// `PositiveInt` with no upper bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelayCap {
    Uncapped,
    /// At most this many seconds, after backoff and jitter.
    AtMost(u64),
    /// More than `u64::MAX` seconds; treated as uncapped because any finite
    /// retry delay below `u64::MAX` seconds stays below this threshold.
    AboveU64Seconds,
}

/// A stored retry policy that fits the rule that wrote it.
///
/// Constructed only by [`read_stored_options`]: `max_retries` from 1 to
/// [`MAX_RETRY_ATTEMPTS`], 1 to [`MAX_RETRY_ATTEMPTS`] intervals of 1 to
/// [`MAX_RETRY_INTERVAL_SECONDS`] seconds (exactly one for exponential
/// backoff, one per retry for fixed backoff) and at least one code in
/// `retry_for`, each an `UPPER_SNAKE_CASE` code text that is not a
/// reserved name and does not look like an exception class name.
#[derive(Debug, Clone, PartialEq)]
pub struct RetryRule {
    max_retries: u32,
    intervals_seconds: Vec<u32>,
    backoff: Backoff,
    jitter: bool,
    delay_cap: DelayCap,
    retry_for: Vec<String>,
}

/// Whether the dispatch may run user code, from the stored options.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunPermit {
    /// Run with no time limit.
    RunWithoutTimeout,
    /// Run, and end the attempt as `TASK_TIMEOUT` after this time.
    RunWithTimeout(Duration),
    /// Fail the task before user code runs, with `WORKER_SERIALIZATION_ERROR`
    /// and this message.
    Refuse(String),
}

/// Read the stored `task_options` of a claimed row.
///
/// `None` (NULL) means the row has no options. An empty text is
/// [`StoredOptions::Unreadable`]: no writer stores it (the send and the
/// workflow node promotion refuse it), so it is corrupt data, and its
/// reason is Python's (`stored task_options do not parse: JSON parse
/// failed: the text is empty`). The Python worker read
/// (`read_stored_timeout`, `read_stored_retry_policy`) reads both the same.
pub fn read_stored_options(task_options: Option<&str>) -> StoredOptions {
    let Some(text) = task_options else {
        return StoredOptions::Readable {
            timeout: StoredTimeout::NoTimeout,
            cancel_grace: StoredCancelGrace::NotStored,
            retry: StoredRetry::NoPolicy,
        };
    };
    match options_members(text) {
        Err(reason) => StoredOptions::Unreadable { reason },
        Ok(options) => StoredOptions::Readable {
            timeout: read_timeout(options.get("timeout_ms")),
            cancel_grace: read_cancel_grace(options.get("cancel_grace_ms")),
            // The text reads as a JSON object: the precondition of the read.
            retry: stored_retry(stored_policy::read_retry_policy(text)),
        },
    }
}

/// The members of a stored options text, each value kept raw, or the reason
/// that the text is unreadable, with Python's text (`read_stored_timeout`):
/// the text does not read by Python's `loads_json` rule (an empty text
/// included), or it holds another JSON value than an object.
fn options_members(text: &str) -> Result<RawMembers<'_>, String> {
    match check_python_loads(text) {
        Err(refusal) => Err(format!(
            "stored task_options do not parse: JSON parse failed: {refusal}"
        )),
        Ok(PythonType::Dict) => Ok(serde_json::from_str(text)
            .expect("a text that reads as a JSON object parses with its members kept raw")),
        Ok(
            other @ (PythonType::NoneType
            | PythonType::Bool
            | PythonType::Int
            | PythonType::Float
            | PythonType::Str
            | PythonType::List),
        ) => Err(format!(
            "stored task_options are a JSON {}, not an object",
            other.python_name()
        )),
    }
}

/// A stored member that the rule wants as an int, as Python's `json.loads`
/// gives it.
enum StoredInt {
    /// No key, or `null`.
    Absent,
    /// An int of any size.
    Int(JsonInt),
    /// A value of another Python type.
    NotAnInt(NotAnInt),
}

fn stored_int(raw: Option<&RawValue>) -> StoredInt {
    let Some(raw) = raw else {
        return StoredInt::Absent;
    };
    match python_value(raw) {
        PythonValue::None => StoredInt::Absent,
        PythonValue::Int(int) => StoredInt::Int(int),
        PythonValue::Bool(_) => StoredInt::NotAnInt(NotAnInt::Bool),
        PythonValue::Float => StoredInt::NotAnInt(NotAnInt::Float),
        PythonValue::Str(_) => StoredInt::NotAnInt(NotAnInt::Str),
        PythonValue::List(_) => StoredInt::NotAnInt(NotAnInt::List),
        PythonValue::Dict => StoredInt::NotAnInt(NotAnInt::Dict),
    }
}

/// Check the stored `timeout_ms` against the rule that wrote it (Python
/// `_timeout_value`). An int of any size is compared with the bounds.
fn read_timeout(raw: Option<&RawValue>) -> StoredTimeout {
    match stored_int(raw) {
        StoredInt::Absent => StoredTimeout::NoTimeout,
        StoredInt::NotAnInt(found) => {
            StoredTimeout::Invalid(TimeoutRefusal::NotAnInteger { found })
        }
        StoredInt::Int(JsonInt::Negative) => StoredTimeout::Invalid(TimeoutRefusal::BelowMinimum),
        StoredInt::Int(JsonInt::Natural(ms)) if ms < MIN_TASK_TIMEOUT_MS => {
            StoredTimeout::Invalid(TimeoutRefusal::BelowMinimum)
        }
        StoredInt::Int(JsonInt::Natural(ms)) if ms > MAX_TASK_TIMEOUT_MS => {
            StoredTimeout::Invalid(TimeoutRefusal::AboveMaximum)
        }
        StoredInt::Int(JsonInt::Natural(ms)) => StoredTimeout::Limit(Duration::from_millis(ms)),
        StoredInt::Int(JsonInt::AboveU64) => StoredTimeout::Invalid(TimeoutRefusal::AboveMaximum),
    }
}

/// Check the stored `cancel_grace_ms` against the enqueue rule of a
/// `SHARED_ASYNC` or an `ISOLATED` row (Python `shared_async_grace_error`).
/// An int of any size is compared with the bounds.
fn read_cancel_grace(raw: Option<&RawValue>) -> StoredCancelGrace {
    match stored_int(raw) {
        StoredInt::Absent => StoredCancelGrace::NotStored,
        StoredInt::NotAnInt(found) => {
            StoredCancelGrace::Invalid(GraceRefusal::NotAnInteger { found })
        }
        StoredInt::Int(JsonInt::Negative) => StoredCancelGrace::Invalid(GraceRefusal::BelowMinimum),
        StoredInt::Int(JsonInt::Natural(ms)) if ms < MIN_CANCEL_GRACE_MS => {
            StoredCancelGrace::Invalid(GraceRefusal::BelowMinimum)
        }
        StoredInt::Int(JsonInt::Natural(ms)) if ms > MAX_CANCEL_GRACE_MS => {
            StoredCancelGrace::Invalid(GraceRefusal::AboveMaximum)
        }
        StoredInt::Int(JsonInt::Natural(ms)) => StoredCancelGrace::Grace(Duration::from_millis(ms)),
        StoredInt::Int(JsonInt::AboveU64) => StoredCancelGrace::Invalid(GraceRefusal::AboveMaximum),
    }
}

/// The text of a cancel grace refusal, as Python words it.
pub fn grace_refusal_message(refusal: GraceRefusal) -> String {
    match refusal {
        GraceRefusal::NotAnInteger {
            found: NotAnInt::Bool,
        } => "stored cancel_grace_ms is a bool, not an int".to_owned(),
        GraceRefusal::NotAnInteger {
            found: found @ (NotAnInt::Float | NotAnInt::Str | NotAnInt::List | NotAnInt::Dict),
        } => format!(
            "stored cancel_grace_ms is a JSON {}, not an int",
            found.python_name()
        ),
        GraceRefusal::BelowMinimum => {
            format!("stored cancel_grace_ms is below {MIN_CANCEL_GRACE_MS} ms")
        }
        GraceRefusal::AboveMaximum => {
            format!("stored cancel_grace_ms is above {MAX_CANCEL_GRACE_MS} ms")
        }
    }
}

/// The retry policy of a read. A refusal is [`RETRY_POLICY_REFUSAL_PREFIX`],
/// then Python's detail (Python `read_claimed_options`).
fn stored_retry(read: PolicyRead) -> StoredRetry {
    match read {
        PolicyRead::Absent => StoredRetry::NoPolicy,
        PolicyRead::Valid(rule) => StoredRetry::Policy(rule),
        PolicyRead::Refused { detail } => StoredRetry::Invalid {
            reason: format!("{RETRY_POLICY_REFUSAL_PREFIX}{detail}"),
        },
    }
}

/// Why task options give no `max_retries` for a row. The options are
/// refused, not read as a guessed limit.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RetryLimitRefused {
    /// The text does not parse, or is not a JSON object.
    #[error("{reason}")]
    UnreadableOptions { reason: String },
    /// `retry_policy` does not fit the policy rule. `detail` is Python's
    /// text (`InvalidRetryPolicy.detail`), with no prefix.
    #[error("{detail}")]
    InvalidPolicy { detail: String },
}

/// The `max_retries` column of a row whose `task_options` are this text
/// (Python `stored_max_retries`, `clients/python/horsies/core/codec/task_options.py`).
///
/// - No options (`None`), no `retry_policy` key or a `null` policy: 0.
/// - A policy that fits the rule of [`read_stored_options`]: its
///   `max_retries`, 1 to [`MAX_RETRY_ATTEMPTS`].
/// - Otherwise [`RetryLimitRefused`]: the text does not parse (an empty
///   text included), is not an object, or holds a policy that does not fit
///   the rule (a null, non-integer or out-of-range `max_retries` included).
///   A key that the policy leaves out takes its `RetryPolicy` field default.
///
/// A text that [`read_stored_options`] reads as
/// [`StoredOptions::Unreadable`] is `UnreadableOptions` here, with the same
/// reason. One reader serves the task row of a send and the node and task
/// rows of a workflow, so the worker never meets a stored policy that its
/// dispatch refuses. Other keys of the options are not judged here. Pure.
pub fn stored_max_retries(task_options: Option<&str>) -> Result<i32, RetryLimitRefused> {
    let Some(text) = task_options else {
        return Ok(0);
    };
    let _members =
        options_members(text).map_err(|reason| RetryLimitRefused::UnreadableOptions { reason })?;
    // The text reads as a JSON object: the precondition of the read.
    match stored_policy::read_retry_policy(text) {
        PolicyRead::Absent => Ok(0),
        PolicyRead::Refused { detail } => Err(RetryLimitRefused::InvalidPolicy { detail }),
        PolicyRead::Valid(rule) => Ok(i32::try_from(rule.max_retries())
            .expect("a stored retry policy holds at most MAX_RETRY_ATTEMPTS retries")),
    }
}

/// Judge the `timeout_ms` of the options text of a new send with the rule
/// of the dispatch ([`read_stored_options`] reads it with the same
/// function): no options, no `timeout_ms` and `null` pass; an int from
/// [`MIN_TASK_TIMEOUT_MS`] to [`MAX_TASK_TIMEOUT_MS`] passes; any other
/// value is the refusal that the dispatch gives.
///
/// A text that is not a JSON object passes here: the send refuses it
/// first, with the reader of the whole options (`enqueue_max_retries`).
/// Pure.
///
/// Errors: [`TimeoutRefusal`], worded by [`timeout_refusal_message`].
pub fn check_stored_timeout(task_options: Option<&str>) -> Result<(), TimeoutRefusal> {
    let Some(text) = task_options else {
        return Ok(());
    };
    let Ok(members) = options_members(text) else {
        return Ok(());
    };
    match read_timeout(members.get("timeout_ms")) {
        StoredTimeout::Invalid(refusal) => Err(refusal),
        StoredTimeout::NoTimeout | StoredTimeout::Limit(_) => Ok(()),
    }
}

impl StoredOptions {
    /// Whether the dispatch may run user code (Python `read_stored_timeout`
    /// and the child's refusal path). Unreadable options, a timeout that does
    /// not fit its rule, and a retry policy that does not fit its rule each
    /// refuse the run.
    #[cfg(test)]
    pub fn run_permit(&self) -> RunPermit {
        match self {
            Self::Unreadable { reason } => RunPermit::Refuse(reason.clone()),
            Self::Readable {
                retry: StoredRetry::Invalid { reason },
                ..
            } => RunPermit::Refuse(reason.clone()),
            Self::Readable {
                timeout: StoredTimeout::Invalid(refusal),
                ..
            } => RunPermit::Refuse(timeout_refusal_message(*refusal)),
            Self::Readable {
                timeout: StoredTimeout::NoTimeout,
                ..
            } => RunPermit::RunWithoutTimeout,
            Self::Readable {
                timeout: StoredTimeout::Limit(limit),
                ..
            } => RunPermit::RunWithTimeout(*limit),
        }
    }

    /// The cancel grace the options hold. Unreadable options hold none; the
    /// route refuses them through `Self::run_permit` first.
    pub fn cancel_grace(&self) -> StoredCancelGrace {
        match self {
            Self::Readable { cancel_grace, .. } => *cancel_grace,
            Self::Unreadable { .. } => StoredCancelGrace::NotStored,
        }
    }

    /// The retry policy the options hold, when one fits its rule.
    pub fn retry(&self) -> &StoredRetry {
        match self {
            Self::Readable { retry, .. } => retry,
            Self::Unreadable { .. } => &StoredRetry::NoPolicy,
        }
    }
}

/// The text of a timeout refusal, as Python words it (`_timeout_value`).
pub fn timeout_refusal_message(refusal: TimeoutRefusal) -> String {
    match refusal {
        TimeoutRefusal::NotAnInteger { found } => {
            format!("stored timeout_ms is a {}, not an int", found.python_name())
        }
        TimeoutRefusal::BelowMinimum => {
            format!("stored timeout_ms is below {MIN_TASK_TIMEOUT_MS} ms")
        }
        TimeoutRefusal::AboveMaximum => format!(
            "stored timeout_ms is above the limit of {MAX_TASK_TIMEOUT_MS} ms (about 49.7 days)"
        ),
    }
}

// ---------------------------------------------------------------------------
// Admission and delay
// ---------------------------------------------------------------------------

/// The retry policy of the stored task options `stored_options`: none when
/// the options are not UTF-8 text, are unreadable, or hold no policy. Pure.
pub fn stored_retry_of(stored_options: &[u8]) -> StoredRetry {
    match std::str::from_utf8(stored_options).map(|text| read_stored_options(Some(text))) {
        Ok(StoredOptions::Readable { retry, .. }) => retry,
        Ok(StoredOptions::Unreadable { .. }) | Err(_) => StoredRetry::NoPolicy,
    }
}

/// The answer of [`admit_retry`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum RetryAdmission<'a> {
    /// The policy names the code and retries remain.
    Admitted(&'a RetryRule),
    /// `max_retries` is 0, or `retry_count` reached it.
    RetriesSpent,
    /// The options hold no policy that fits its rule.
    NoPolicy,
    /// The failure has no code, or the policy does not name it.
    CodeNotListed,
}

/// The retry policy of a task when it retries `error_code` now (Python
/// `admitted_retry_policy`). Pure. The deadline (`good_until`) is not judged
/// here: the worker's failed-attempt write and the reaper judge it on the
/// database clock.
///
/// `error_code` is the code text: a built-in code is compared by its value
/// (`"WORKER_CRASHED"`), as Python compares `BuiltInTaskCode.value`.
pub fn admit_retry<'a>(
    retry_count: i32,
    max_retries: i32,
    retry: &'a StoredRetry,
    error_code: Option<&str>,
) -> RetryAdmission<'a> {
    if max_retries <= 0 || retry_count >= max_retries {
        return RetryAdmission::RetriesSpent;
    }
    let rule = match retry {
        StoredRetry::Policy(rule) => rule,
        StoredRetry::NoPolicy | StoredRetry::Invalid { .. } => return RetryAdmission::NoPolicy,
    };
    match error_code {
        Some(code) if !code.is_empty() && rule.retry_for.iter().any(|entry| entry == code) => {
            RetryAdmission::Admitted(rule)
        }
        Some(_) | None => RetryAdmission::CodeNotListed,
    }
}

impl RetryRule {
    /// The retries the policy allows: 1 to [`MAX_RETRY_ATTEMPTS`].
    pub fn max_retries(&self) -> u32 {
        self.max_retries
    }

    /// The delay before retry attempt `retry_attempt` (1-based) as a
    /// duration: [`RetryRule::delay_seconds`] with a floor of
    /// [`RECLAIM_FLOOR`] and a ceiling of [`UNBOUNDED_RETRY_DELAY_CEILING`].
    /// The one delay form of every retry (a queued task, and an inline or
    /// database step of a durable function). Pure but for the jitter.
    pub fn retry_delay(&self, retry_attempt: u32) -> Duration {
        let seconds = self.delay_seconds(retry_attempt);
        match seconds.is_finite() && seconds > 0.0 {
            true => Duration::try_from_secs_f64(seconds)
                .unwrap_or(UNBOUNDED_RETRY_DELAY_CEILING)
                .clamp(RECLAIM_FLOOR, UNBOUNDED_RETRY_DELAY_CEILING),
            false => RECLAIM_FLOOR,
        }
    }

    /// Whether the policy names the error code `error_code`.
    pub fn names_code(&self, error_code: &str) -> bool {
        !error_code.is_empty() && self.retry_for.iter().any(|entry| entry == error_code)
    }

    /// The delay in seconds before retry attempt `retry_attempt` (1-based:
    /// `retry_count + 1`), as Python `calculate_retry_delay` computes it for a
    /// valid policy: the backoff, a floor of 1 s, jitter upward by up to 25 %,
    /// then the cap.
    pub fn delay_seconds(&self, retry_attempt: u32) -> f64 {
        let base = match self.backoff {
            Backoff::Exponential => {
                let exponent = i32::try_from(retry_attempt.saturating_sub(1)).unwrap_or(i32::MAX);
                f64::from(self.intervals_seconds[0]) * 2.0_f64.powi(exponent)
            }
            Backoff::Fixed => {
                let index = (retry_attempt.saturating_sub(1) as usize)
                    .min(self.intervals_seconds.len() - 1);
                f64::from(self.intervals_seconds[index])
            }
        };
        let floored = base.max(RECLAIM_FLOOR.as_secs_f64());
        let jittered = if self.jitter {
            let spread = floored * JITTER_FRACTION;
            if spread.is_finite() {
                floored + rand::rng().random_range(0.0..=spread)
            } else {
                floored
            }
        } else {
            floored
        };
        match self.delay_cap {
            DelayCap::Uncapped | DelayCap::AboveU64Seconds => jittered,
            // A cap above 2^53 s rounds to a nearby f64, far above any delay.
            DelayCap::AtMost(seconds) => jittered.min(seconds as f64),
        }
    }
}

// ---------------------------------------------------------------------------
// 0.9.0 RetryConfig evaluation (1..=32,767 attempts, 1 s floor, overflow-safe)
// ---------------------------------------------------------------------------

use chrono::{DateTime, Utc};

use crate::catalog::{RetryCondition, SeatEndCode};
use crate::core::lifecycle::MAX_TASK_ATTEMPTS;
use crate::core::task::options::RetryConfig;

/// Upper safety ceiling on any computed retry delay when `max_delay_seconds` is
/// omitted (365 days), guaranteeing microsecond conversion to PostgreSQL
/// `interval` never overflows even at `attempt = 32,766`.
pub const UNBOUNDED_RETRY_DELAY_CEILING: Duration = Duration::from_secs(365 * 86_400);

/// Why a failed attempt is not admitted for retry under a [`RetryConfig`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryConfigRejection {
    /// Task has `RetryConfig::None` or `max_attempts <= 1`.
    NoPolicy,
    /// `attempt >= min(max_attempts, 32_767)`: retry budget exhausted.
    AttemptsExhausted,
    /// The seat end code is unconditionally non-retryable (`StoppedAtStopRequest`
    /// or `StoredInputUnreadable`).
    NonRetryableSeatEnd(SeatEndCode),
    /// The error code is empty or not listed in the policy's `codes`.
    CodeNotListed,
    /// The next attempt would become due at or after the task's `deadline`.
    WouldMissDeadline,
}

/// Decision produced by [`evaluate_retry_config`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryConfigDecision {
    /// Admit a retry to `next_attempt` after `delay` (`>= 1 s`).
    Retry { next_attempt: i16, delay: Duration },
    /// Do not retry; end the task run terminally.
    Terminal(RetryConfigRejection),
}

/// Evaluates whether a failed attempt under a 0.9.0 [`RetryConfig`] should
/// retry or end terminally, drawing uniform jitter in `[0.0, 1.0]`.
pub fn evaluate_retry_config(
    config: &RetryConfig,
    attempt: i16,
    max_attempts: i16,
    seat_end: SeatEndCode,
    error_code: &str,
    retry_after: Option<Duration>,
    ended_at: DateTime<Utc>,
    deadline: Option<DateTime<Utc>>,
) -> RetryConfigDecision {
    let jitter_fraction: f64 = rand::rng().random_range(0.0..=1.0);
    evaluate_retry_config_with_jitter(
        config,
        attempt,
        max_attempts,
        seat_end,
        error_code,
        retry_after,
        ended_at,
        deadline,
        jitter_fraction,
    )
}

/// Deterministic variant of [`evaluate_retry_config`] accepting an explicit
/// `jitter_fraction` clamped to `[0.0, 1.0]`.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_retry_config_with_jitter(
    config: &RetryConfig,
    attempt: i16,
    max_attempts: i16,
    seat_end: SeatEndCode,
    error_code: &str,
    retry_after: Option<Duration>,
    ended_at: DateTime<Utc>,
    deadline: Option<DateTime<Utc>>,
    jitter_fraction: f64,
) -> RetryConfigDecision {
    if matches!(
        seat_end,
        SeatEndCode::StoppedAtStopRequest | SeatEndCode::StoredInputUnreadable
    ) {
        return RetryConfigDecision::Terminal(RetryConfigRejection::NonRetryableSeatEnd(seat_end));
    }

    if matches!(config, RetryConfig::None) {
        return RetryConfigDecision::Terminal(RetryConfigRejection::NoPolicy);
    }

    let ceiling = max_attempts.min(config.max_attempts());
    if attempt < 1 || ceiling <= 1 || attempt >= ceiling {
        return RetryConfigDecision::Terminal(RetryConfigRejection::AttemptsExhausted);
    }

    let codes = match config {
        RetryConfig::None => return RetryConfigDecision::Terminal(RetryConfigRejection::NoPolicy),
        RetryConfig::Fixed { codes, .. } | RetryConfig::Exponential { codes, .. } => codes,
    };

    if error_code.is_empty() || !codes.iter().any(|c| c == error_code) {
        return RetryConfigDecision::Terminal(RetryConfigRejection::CodeNotListed);
    }

    let delay = compute_retry_config_delay(config, attempt, retry_after, jitter_fraction);

    if let Some(dl) = deadline {
        let delay_chrono = chrono::Duration::from_std(delay).unwrap_or(chrono::Duration::MAX);
        if ended_at
            .checked_add_signed(delay_chrono)
            .is_none_or(|due| due >= dl)
        {
            return RetryConfigDecision::Terminal(RetryConfigRejection::WouldMissDeadline);
        }
    }

    RetryConfigDecision::Retry {
        next_attempt: attempt.saturating_add(1),
        delay,
    }
}

/// Computes the overflow-safe retry delay for a failed `attempt` (`1..=32,766`):
/// 1. Base backoff (fixed interval or overflow-safe `base * 2^(attempt - 1)`),
///    clamped to [`UNBOUNDED_RETRY_DELAY_CEILING`] so huge exponents never
///    overflow or produce NaN/Inf.
/// 2. Enforces the 1-second floor ([`RECLAIM_FLOOR`]).
/// 3. Applies upward jitter `0..=(base * jitter_percent / 100)` using
///    `jitter_fraction` clamped to `[0.0, 1.0]`.
/// 4. Applies `max_delay_seconds` cap last (preserving the 1-second floor).
/// 5. Applies `max(computed, retry_after)` when the error supplied `retry_after`.
pub fn compute_retry_config_delay(
    config: &RetryConfig,
    attempt: i16,
    retry_after: Option<Duration>,
    jitter_fraction: f64,
) -> Duration {
    let frac = if jitter_fraction.is_finite() {
        jitter_fraction.clamp(0.0, 1.0)
    } else {
        0.0
    };

    let k = u32::try_from(attempt.max(1)).unwrap_or(1);
    let (base_secs, jitter_percent, max_delay_secs): (u64, u8, Option<u64>) = match config {
        RetryConfig::None => (RECLAIM_FLOOR.as_secs(), 0, None),
        RetryConfig::Fixed {
            intervals_seconds,
            jitter_percent,
            ..
        } => {
            let secs = if intervals_seconds.is_empty() {
                RECLAIM_FLOOR.as_secs()
            } else {
                let idx = (k.saturating_sub(1) as usize).min(intervals_seconds.len() - 1);
                u64::from(intervals_seconds[idx])
            };
            (secs, (*jitter_percent).min(100), None)
        }
        RetryConfig::Exponential {
            base_seconds,
            jitter_percent,
            max_delay_seconds,
            ..
        } => {
            let exponent = k.saturating_sub(1);
            let ceiling_secs = max_delay_seconds
                .map(u64::from)
                .unwrap_or(UNBOUNDED_RETRY_DELAY_CEILING.as_secs())
                .max(RECLAIM_FLOOR.as_secs());
            let base = u64::from(*base_seconds).max(RECLAIM_FLOOR.as_secs());
            let scaled = if exponent >= 63 {
                ceiling_secs
            } else {
                let factor = 1_u128 << exponent;
                let prod = u128::from(base).saturating_mul(factor);
                let capped = prod.min(u128::from(UNBOUNDED_RETRY_DELAY_CEILING.as_secs()));
                u64::try_from(capped).unwrap_or(UNBOUNDED_RETRY_DELAY_CEILING.as_secs())
            };
            (
                scaled,
                (*jitter_percent).min(100),
                max_delay_seconds.map(u64::from),
            )
        }
    };

    let floored = Duration::from_secs(base_secs)
        .max(RECLAIM_FLOOR)
        .min(UNBOUNDED_RETRY_DELAY_CEILING);

    let jittered = if jitter_percent == 0 {
        floored
    } else {
        let base_us = floored.as_micros();
        let max_spread_us = base_us.saturating_mul(u128::from(jitter_percent)) / 100;
        let add_us = ((max_spread_us as f64) * frac).round().max(0.0) as u128;
        let total_us = base_us
            .saturating_add(add_us)
            .min(UNBOUNDED_RETRY_DELAY_CEILING.as_micros());
        Duration::from_micros(u64::try_from(total_us).unwrap_or(u64::MAX))
    };

    let capped = match max_delay_secs {
        Some(cap) => jittered.min(Duration::from_secs(cap).max(RECLAIM_FLOOR)),
        None => jittered,
    };

    let with_retry_after = match retry_after {
        Some(hint) => capped.max(hint).min(UNBOUNDED_RETRY_DELAY_CEILING),
        None => capped,
    };

    with_retry_after.max(RECLAIM_FLOOR)
}

/// Whether a [`RetryCondition`] permits repeating the same call without
/// modifying arguments or waiting for a deployment change.
pub const fn retry_condition_is_transient(condition: RetryCondition) -> bool {
    matches!(
        condition,
        RetryCondition::Later
            | RetryCondition::SameCallAgain
            | RetryCondition::AfterCallerTransactionRestart
    )
}

#[cfg(test)]
mod retry_config_tests {
    use chrono::Duration as ChronoDuration;

    use super::*;
    use crate::core::task::options::DEFAULT_FIXED_JITTER_PERCENT;

    #[test]
    fn retry_config_supports_up_to_32767_attempts_and_overflow_safe_exponential() {
        let cfg = RetryConfig::exponential(
            2,
            MAX_TASK_ATTEMPTS,
            25,
            Some(300),
            vec!["TEMP_ERR".to_owned()],
        )
        .unwrap();
        let now = Utc::now();

        // Attempt 32,766 -> retries to 32,767 with delay capped at 300s (no overflow/NaN).
        let decision = evaluate_retry_config_with_jitter(
            &cfg,
            MAX_TASK_ATTEMPTS - 1,
            MAX_TASK_ATTEMPTS,
            SeatEndCode::BodyEnded,
            "TEMP_ERR",
            None,
            now,
            None,
            1.0,
        );
        assert_eq!(
            decision,
            RetryConfigDecision::Retry {
                next_attempt: MAX_TASK_ATTEMPTS,
                delay: Duration::from_secs(300),
            }
        );

        // Attempt 32,767 -> exhausted.
        let exhausted = evaluate_retry_config_with_jitter(
            &cfg,
            MAX_TASK_ATTEMPTS,
            MAX_TASK_ATTEMPTS,
            SeatEndCode::BodyEnded,
            "TEMP_ERR",
            None,
            now,
            None,
            0.5,
        );
        assert_eq!(
            exhausted,
            RetryConfigDecision::Terminal(RetryConfigRejection::AttemptsExhausted)
        );

        // Uncapped huge exponent clamps safely to UNBOUNDED_RETRY_DELAY_CEILING.
        let uncapped =
            RetryConfig::exponential(2, MAX_TASK_ATTEMPTS, 25, None, vec!["TEMP_ERR".to_owned()])
                .unwrap();
        let huge = compute_retry_config_delay(&uncapped, 30_000, None, 1.0);
        assert_eq!(huge, UNBOUNDED_RETRY_DELAY_CEILING);
    }

    #[test]
    fn fixed_policy_defaults_to_zero_jitter_and_respects_floor_and_retry_after() {
        let cfg = RetryConfig::fixed(vec![1, 5, 10], vec!["RATE_LIMITED".to_owned()]).unwrap();
        if let RetryConfig::Fixed { jitter_percent, .. } = &cfg {
            assert_eq!(*jitter_percent, DEFAULT_FIXED_JITTER_PERCENT);
            assert_eq!(*jitter_percent, 0);
        } else {
            panic!("expected Fixed");
        }

        // Deterministic even with jitter_fraction = 1.0.
        assert_eq!(
            compute_retry_config_delay(&cfg, 1, None, 1.0),
            Duration::from_secs(1)
        );
        assert_eq!(
            compute_retry_config_delay(&cfg, 2, None, 1.0),
            Duration::from_secs(5)
        );
        // retry_after overrides when larger, never drops below 1 s floor.
        assert_eq!(
            compute_retry_config_delay(&cfg, 1, Some(Duration::from_secs(12)), 0.0),
            Duration::from_secs(12)
        );
        assert_eq!(
            compute_retry_config_delay(&cfg, 1, Some(Duration::from_millis(50)), 0.0),
            Duration::from_secs(1)
        );
    }

    #[test]
    fn non_retryable_seat_ends_codes_and_deadline_reject_retry() {
        let cfg =
            RetryConfig::exponential(5, 5, 20, Some(60), vec!["TEMP_ERR".to_owned()]).unwrap();
        let now = Utc::now();

        for seat_end in [
            SeatEndCode::StoppedAtStopRequest,
            SeatEndCode::StoredInputUnreadable,
        ] {
            assert_eq!(
                evaluate_retry_config_with_jitter(
                    &cfg, 1, 5, seat_end, "TEMP_ERR", None, now, None, 0.0,
                ),
                RetryConfigDecision::Terminal(RetryConfigRejection::NonRetryableSeatEnd(seat_end))
            );
        }

        assert_eq!(
            evaluate_retry_config_with_jitter(
                &cfg,
                1,
                5,
                SeatEndCode::BodyEnded,
                "UNLISTED_ERR",
                None,
                now,
                None,
                0.0,
            ),
            RetryConfigDecision::Terminal(RetryConfigRejection::CodeNotListed)
        );

        // Delay is 5s; deadline 5s away -> would miss deadline (due >= deadline).
        assert_eq!(
            evaluate_retry_config_with_jitter(
                &cfg,
                1,
                5,
                SeatEndCode::BodyEnded,
                "TEMP_ERR",
                None,
                now,
                Some(now + ChronoDuration::seconds(5)),
                0.0,
            ),
            RetryConfigDecision::Terminal(RetryConfigRejection::WouldMissDeadline)
        );

        // Deadline 6s away -> admitted with 5s delay.
        assert_eq!(
            evaluate_retry_config_with_jitter(
                &cfg,
                1,
                5,
                SeatEndCode::BodyEnded,
                "TEMP_ERR",
                None,
                now,
                Some(now + ChronoDuration::seconds(6)),
                0.0,
            ),
            RetryConfigDecision::Retry {
                next_attempt: 2,
                delay: Duration::from_secs(5),
            }
        );

        assert!(retry_condition_is_transient(RetryCondition::Later));
        assert!(retry_condition_is_transient(RetryCondition::SameCallAgain));
        assert!(!retry_condition_is_transient(RetryCondition::Never));
    }
}

#[cfg(test)]
mod tests;
