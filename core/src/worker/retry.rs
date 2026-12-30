//! The retry rule and the stored run limits of a claimed task.
//!
//! One rule serves the worker and the reaper. Python reference for the
//! stored timeout: `clients/python/perennial/core/worker/stored_timeout.py`.
//!
//! The stored `task_options` text is read once, when the task is dispatched,
//! into [`StoredOptions`]. A value that does not fit the rule that wrote it is
//! not replaced by a default: the task fails before user code runs, with
//! `TASK_RUN_RECORD_UNREADABLE` (see `StoredOptions::run_permit`). The text
//! is read by Python's `loads_json` rule (`core::codec::python_loads`): an
//! int of up to 4300 digits reads, and an object that repeats a key does not.
//! The `retry_policy` is read by Python's `RetryPolicy` rule
//! (`stored_policy`). Each refusal has Python's text.
//!
//! Layout of the stored options (Python's): a JSON object whose
//! `retry_policy` key holds the policy, with `retry_for` inside it, and
//! whose `timeout_micros` key holds the timeout. Other keys of the object are not
//! read here.
//!
//! Does no I/O and logs nothing.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rand::RngExt;

mod stored_policy;

use crate::catalog::BuiltInCode;
use crate::core::codec::python_loads::{read_python_object_members, PythonObjectRead, PythonType};
use crate::core::task::execution::MILLISECOND_OPTION_KEYS;
use crate::core::task::{OutputLimit, OUTPUT_LIMIT_MAXIMUM_BYTES, UNLIMITED_OUTPUT_TEXT};
use stored_policy::{python_value, JsonInt, PolicyRead, PythonValue, RawMembers};

/// The smallest stored `timeout_micros`: one second.
pub const MIN_TASK_TIMEOUT_MICROS: u64 = 1_000_000;
/// The largest stored `timeout_micros`: 4,294,967,295 ms, about 49.7 days.
pub const MAX_TASK_TIMEOUT_MICROS: u64 = 4_294_967_295_000;
/// The smallest stored `cancel_grace_micros`: one microsecond (the bound of
/// the task options, in this unsigned form).
pub const MIN_CANCEL_GRACE_MICROS: u64 =
    crate::core::task::execution::MIN_CANCEL_GRACE_MICROS.unsigned_abs();
/// The largest stored `cancel_grace_micros` (64-bit signed microsecond width;
/// the bound of the task options, in this unsigned form).
pub const MAX_CANCEL_GRACE_MICROS: u64 =
    crate::core::task::execution::MAX_CANCEL_GRACE_MICROS.unsigned_abs();
/// The most retries one task can have (Python `MAX_RETRY_ATTEMPTS`).
pub const MAX_RETRY_ATTEMPTS: u32 = crate::core::task::options::MAX_RETRIES;
/// The smallest retry interval in microseconds (1 second).
pub const MIN_RETRY_INTERVAL_MICROS: u64 = crate::core::task::options::MIN_RETRY_INTERVAL_MICROS;
/// The largest retry duration in microseconds (`i64::MAX`).
pub const MAX_RETRY_DURATION_MICROS: u64 = crate::core::task::options::MAX_RETRY_DURATION_MICROS;
/// The largest symmetric jitter percentage (`100`).
pub const MAX_JITTER_PERCENT: u8 = crate::core::task::options::MAX_JITTER_PERCENT;
/// The least wait before a row that went back to its queue is claimed
/// again. It is the floor of a charged retry's delay (applied after cap and
/// jitter), the wait after the release of an unstarted attempt
/// (`crate::worker::unstarted_reclaim`), and the floor of the wait after
/// the return of an unregistered claim (`crate::broker::claims`): a turn
/// that charges no attempt never comes back sooner than a charged retry.
pub(crate) const RECLAIM_FLOOR: Duration = Duration::from_secs(1);
/// The start of every refusal text of a stored retry policy.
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
        output_limit: OutputLimit,
    },
    /// The text does not parse, is not a JSON object, or holds an output limit that no
    /// declaration can have. The retry policy is
    /// in the options, so such a task cannot retry.
    Unreadable { reason: String },
}

/// The timeout a readable row stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoredTimeout {
    /// No `timeout_micros` key, or `null`.
    NoTimeout,
    /// A `timeout_micros` from [`MIN_TASK_TIMEOUT_MICROS`] to [`MAX_TASK_TIMEOUT_MICROS`].
    Limit(Duration),
    /// A `timeout_micros` that is not an int inside the bounds.
    Invalid(TimeoutRefusal),
}

/// Why a stored `timeout_micros` cannot be used (Python `_timeout_value`).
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
    /// No `cancel_grace_micros` key, or `null`.
    NotStored,
    /// A `cancel_grace_micros` from [`MIN_CANCEL_GRACE_MICROS`] to
    /// [`MAX_CANCEL_GRACE_MICROS`].
    Grace(Duration),
    /// A `cancel_grace_micros` that is not an int inside the bounds.
    Invalid(GraceRefusal),
}

/// Why a stored `cancel_grace_micros` cannot be used (Python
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
    /// Attempt `n` waits `intervals_micros[min(n, len) - 1]`.
    Fixed,
    /// Attempt `n` waits `intervals_micros[0] * 2^(n - 1)`.
    Exponential,
}

/// The upper bound of a retry delay. The delay with its jitter is never above it;
/// only the 1-second floor is stronger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelayCap {
    Uncapped,
    /// At most this many microseconds, with the jitter.
    AtMost(u64),
    /// More than `u64::MAX` microseconds; treated as uncapped because any finite
    /// retry delay below `u64::MAX` microseconds stays below this threshold.
    AboveU64Micros,
}

/// A stored retry policy that fits the rule that wrote it.
///
/// Constructed only by [`read_stored_options`]: `max_retries` from 1 to
/// [`MAX_RETRY_ATTEMPTS`], 1 to [`MAX_RETRY_ATTEMPTS`] intervals of at least
/// [`MIN_RETRY_INTERVAL_MICROS`] microseconds (one base interval for
/// exponential backoff; one constant interval or one per retry for fixed
/// backoff), `jitter_percent` from `0` to `100`, optional `max_delay_micros`,
/// and at least one code in `retry_for`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryRule {
    max_retries: u32,
    intervals_micros: Arc<[u64]>,
    backoff: Backoff,
    jitter_percent: u8,
    delay_cap: DelayCap,
    retry_for: Arc<[String]>,
}

/// Bounded per-worker cache of parsed [`StoredOptions`] keyed by immutable
/// `options_id`.
///
/// `perennial_task_options` rows are content-addressed and immutable per
/// `options_id`, so a worker parses each distinct `options_id` once across
/// all attempts that share it. Synthetic test rows with `options_id <= 0`
/// bypass the cache.
#[derive(Debug, Default)]
pub(crate) struct StoredOptionsCache {
    entries: Mutex<HashMap<i32, Arc<StoredOptions>>>,
    #[cfg(test)]
    parse_count: std::sync::atomic::AtomicUsize,
}

impl StoredOptionsCache {
    /// Number of distinct `options_id` entries kept in one worker's cache.
    const CAPACITY: usize = 4096;

    /// Return the parsed [`StoredOptions`] for `options_id`, parsing
    /// `encoded` at most once per `options_id` while the entry stays cached.
    pub(crate) fn get_or_read(&self, options_id: i32, encoded: &[u8]) -> Arc<StoredOptions> {
        if options_id > 0 {
            let guard = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(cached) = guard.get(&options_id) {
                return Arc::clone(cached);
            }
        }
        #[cfg(test)]
        self.parse_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let parsed = Arc::new(read_stored_options_bytes(encoded));
        if options_id > 0 {
            let mut guard = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.len() >= Self::CAPACITY && !guard.contains_key(&options_id) {
                guard.clear();
            }
            guard.insert(options_id, Arc::clone(&parsed));
        }
        parsed
    }

    #[cfg(test)]
    pub(crate) fn parse_count(&self) -> usize {
        self.parse_count.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Parse stored `task_options` bytes; non-UTF-8 bytes yield
/// [`StoredOptions::Unreadable`]. Pure.
pub(crate) fn read_stored_options_bytes(encoded: &[u8]) -> StoredOptions {
    match std::str::from_utf8(encoded) {
        Ok(text) => read_stored_options(Some(text)),
        Err(refused) => StoredOptions::Unreadable {
            reason: format!("stored task_options are not UTF-8 text: {refused}"),
        },
    }
}

/// Whether the dispatch may run user code, from the stored options.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunPermit {
    /// Run with no time limit.
    RunWithoutTimeout,
    /// Run, and end the attempt as `TASK_TIMEOUT` after this time.
    RunWithTimeout(Duration),
    /// Fail the task before user code runs, with `TASK_RUN_RECORD_UNREADABLE`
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
            output_limit: OutputLimit::OF_NO_DECLARATION,
        };
    };
    let options = match options_members(text) {
        Err(reason) => return StoredOptions::Unreadable { reason },
        Ok(options) => options,
    };
    match read_output_limit(options.get("output_limit")) {
        Err(reason) => StoredOptions::Unreadable { reason },
        Ok(output_limit) => StoredOptions::Readable {
            timeout: read_timeout(options.get("timeout_micros")),
            cancel_grace: read_cancel_grace(options.get("cancel_grace_micros")),
            // The text reads as a JSON object: the precondition of the read.
            retry: stored_retry(stored_policy::read_retry_policy(
                options.get("retry_policy"),
            )),
            output_limit,
        },
    }
}

/// The members of a stored options text, each value kept raw, or the reason
/// that the text is unreadable, with Python's text (`read_stored_timeout`):
/// the text does not read by Python's `loads_json` rule (an empty text
/// included), or it holds another JSON value than an object.
fn options_members(text: &str) -> Result<RawMembers<'_>, String> {
    #[cfg(test)]
    TOP_LEVEL_PARSE_COUNT.with(|count| count.set(count.get() + 1));
    match read_python_object_members(text) {
        Err(refusal) => Err(format!(
            "stored task_options do not parse: JSON parse failed: {refusal}"
        )),
        Ok(PythonObjectRead::Object(pairs)) => {
            let members = RawMembers::from_pairs(pairs);
            refuse_millisecond_keys(&members)?;
            Ok(members)
        }
        Ok(PythonObjectRead::Other(
            other @ (PythonType::NoneType
            | PythonType::Bool
            | PythonType::Int
            | PythonType::Float
            | PythonType::Str
            | PythonType::List
            | PythonType::Dict),
        )) => Err(format!(
            "stored task_options are a JSON {}, not an object",
            other.python_name()
        )),
    }
}

/// Refuse a stored options text that holds a key of a length in whole
/// milliseconds ([`MILLISECOND_OPTION_KEYS`]): options store lengths in whole
/// microseconds, and a text of the old key is not read as microseconds.
fn refuse_millisecond_keys(members: &RawMembers<'_>) -> Result<(), String> {
    for (old_key, new_key) in MILLISECOND_OPTION_KEYS {
        if members.get(old_key).is_some() {
            return Err(format!(
                "stored task_options hold {old_key}: lengths are whole microseconds, use {new_key}"
            ));
        }
    }
    Ok(())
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

fn stored_int(raw: Option<&str>) -> StoredInt {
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

/// Check the stored `timeout_micros` against the rule that wrote it (Python
/// `_timeout_value`). An int of any size is compared with the bounds.
fn read_timeout(raw: Option<&str>) -> StoredTimeout {
    match stored_int(raw) {
        StoredInt::Absent => StoredTimeout::NoTimeout,
        StoredInt::NotAnInt(found) => {
            StoredTimeout::Invalid(TimeoutRefusal::NotAnInteger { found })
        }
        StoredInt::Int(JsonInt::Negative) => StoredTimeout::Invalid(TimeoutRefusal::BelowMinimum),
        StoredInt::Int(JsonInt::Natural(micros)) if micros < MIN_TASK_TIMEOUT_MICROS => {
            StoredTimeout::Invalid(TimeoutRefusal::BelowMinimum)
        }
        StoredInt::Int(JsonInt::Natural(micros)) if micros > MAX_TASK_TIMEOUT_MICROS => {
            StoredTimeout::Invalid(TimeoutRefusal::AboveMaximum)
        }
        StoredInt::Int(JsonInt::Natural(micros)) => {
            StoredTimeout::Limit(Duration::from_micros(micros))
        }
        StoredInt::Int(JsonInt::AboveU64) => StoredTimeout::Invalid(TimeoutRefusal::AboveMaximum),
    }
}

/// Check the stored `cancel_grace_micros` against the enqueue rule of a
/// `SHARED_ASYNC` or an `ISOLATED` row (Python `shared_async_grace_error`).
/// An int of any size is compared with the bounds.
fn read_cancel_grace(raw: Option<&str>) -> StoredCancelGrace {
    match stored_int(raw) {
        StoredInt::Absent => StoredCancelGrace::NotStored,
        StoredInt::NotAnInt(found) => {
            StoredCancelGrace::Invalid(GraceRefusal::NotAnInteger { found })
        }
        StoredInt::Int(JsonInt::Negative) => StoredCancelGrace::Invalid(GraceRefusal::BelowMinimum),
        StoredInt::Int(JsonInt::Natural(micros)) if micros < MIN_CANCEL_GRACE_MICROS => {
            StoredCancelGrace::Invalid(GraceRefusal::BelowMinimum)
        }
        StoredInt::Int(JsonInt::Natural(micros)) if micros > MAX_CANCEL_GRACE_MICROS => {
            StoredCancelGrace::Invalid(GraceRefusal::AboveMaximum)
        }
        StoredInt::Int(JsonInt::Natural(micros)) => {
            StoredCancelGrace::Grace(Duration::from_micros(micros))
        }
        StoredInt::Int(JsonInt::AboveU64) => StoredCancelGrace::Invalid(GraceRefusal::AboveMaximum),
    }
}

/// The stored `output_limit`: none is the limit of a task that declares none, a number is a limit
/// in bytes, and [`UNLIMITED_OUTPUT_TEXT`] is a declared "no limit". Pure.
///
/// Errors: the reason, for a value that no declaration stores.
fn read_output_limit(raw: Option<&str>) -> Result<OutputLimit, String> {
    let Some(raw) = raw else {
        return Ok(OutputLimit::OF_NO_DECLARATION);
    };
    let bytes = match python_value(raw) {
        PythonValue::None => return Ok(OutputLimit::OF_NO_DECLARATION),
        PythonValue::Str(text) if text == UNLIMITED_OUTPUT_TEXT => {
            return Ok(OutputLimit::Unlimited)
        }
        PythonValue::Int(JsonInt::Natural(bytes)) if bytes <= OUTPUT_LIMIT_MAXIMUM_BYTES => {
            NonZeroU64::new(bytes)
        }
        PythonValue::Str(_)
        | PythonValue::Int(_)
        | PythonValue::Bool(_)
        | PythonValue::Float
        | PythonValue::List(_)
        | PythonValue::Dict => None,
    };
    bytes.map(OutputLimit::AtMost).ok_or_else(|| {
        format!(
            "stored output_limit is neither {UNLIMITED_OUTPUT_TEXT} nor a number of bytes from 1 to \
             {OUTPUT_LIMIT_MAXIMUM_BYTES}"
        )
    })
}

/// The text of a cancel grace refusal, as Python words it.
pub fn grace_refusal_message(refusal: GraceRefusal) -> String {
    match refusal {
        GraceRefusal::NotAnInteger {
            found: NotAnInt::Bool,
        } => "stored cancel_grace_micros is a bool, not an int".to_owned(),
        GraceRefusal::NotAnInteger {
            found: found @ (NotAnInt::Float | NotAnInt::Str | NotAnInt::List | NotAnInt::Dict),
        } => format!(
            "stored cancel_grace_micros is a JSON {}, not an int",
            found.python_name()
        ),
        GraceRefusal::BelowMinimum => {
            format!("stored cancel_grace_micros is below {MIN_CANCEL_GRACE_MICROS} microseconds")
        }
        GraceRefusal::AboveMaximum => {
            format!("stored cancel_grace_micros is above {MAX_CANCEL_GRACE_MICROS} microseconds")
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
/// (Python `stored_max_retries`, `clients/python/perennial/core/codec/task_options.py`).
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
    let members =
        options_members(text).map_err(|reason| RetryLimitRefused::UnreadableOptions { reason })?;
    // The text reads as a JSON object: the precondition of the read.
    match stored_policy::read_retry_policy(members.get("retry_policy")) {
        PolicyRead::Absent => Ok(0),
        PolicyRead::Refused { detail } => Err(RetryLimitRefused::InvalidPolicy { detail }),
        PolicyRead::Valid(rule) => Ok(i32::try_from(rule.max_retries())
            .expect("a stored retry policy holds at most MAX_RETRY_ATTEMPTS retries")),
    }
}

/// Judge the `timeout_micros` of the options text of a new send with the rule
/// of the dispatch ([`read_stored_options`] reads it with the same
/// function): no options, no `timeout_micros` and `null` pass; an int from
/// [`MIN_TASK_TIMEOUT_MICROS`] to [`MAX_TASK_TIMEOUT_MICROS`] passes; any other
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
    match read_timeout(members.get("timeout_micros")) {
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

    /// The output limit the options hold. The route refuses unreadable options, so their run
    /// writes no output.
    pub fn output_limit(&self) -> OutputLimit {
        match self {
            Self::Readable { output_limit, .. } => *output_limit,
            Self::Unreadable { .. } => OutputLimit::OF_NO_DECLARATION,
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
            format!("stored timeout_micros is a {}, not an int", found.python_name())
        }
        TimeoutRefusal::BelowMinimum => {
            format!("stored timeout_micros is below {MIN_TASK_TIMEOUT_MICROS} microseconds")
        }
        TimeoutRefusal::AboveMaximum => format!(
            "stored timeout_micros is above the limit of {MAX_TASK_TIMEOUT_MICROS} microseconds (about 49.7 days)"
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
/// (`"TASK_TIMEOUT"`), as Python compares `BuiltInTaskCode.value`.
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
        Some(code) if rule.names_code(code) => RetryAdmission::Admitted(rule),
        Some(_) | None => RetryAdmission::CodeNotListed,
    }
}

impl RetryRule {
    /// The retries the policy allows: 1 to [`MAX_RETRY_ATTEMPTS`].
    pub fn max_retries(&self) -> u32 {
        self.max_retries
    }

    /// Total attempts allowed by the policy (`max_retries + 1`, at most 32,767).
    pub fn max_attempts(&self) -> i16 {
        i16::try_from(self.max_retries.saturating_add(1)).unwrap_or(MAX_TASK_ATTEMPTS)
    }

    /// The delay before retry attempt `retry_attempt` (1-based: `retry_count + 1`,
    /// i.e. `n - 1` before attempt `n`): `min(base, max_delay)`, moved by up to
    /// `jitter_percent` percent and never above `max_delay`, then the 1-second
    /// floor ([`RECLAIM_FLOOR`]).
    /// The one delay form of every retry (a queued task, recovery, and an inline
    /// or database step of a durable function). Pure but for the jitter.
    pub fn retry_delay(&self, retry_attempt: u32) -> Duration {
        let jitter_fraction: f64 = rand::rng().random_range(0.0..=1.0);
        self.retry_delay_with_jitter(retry_attempt, jitter_fraction)
    }

    /// Deterministic variant of [`RetryRule::retry_delay`] accepting an explicit
    /// `jitter_fraction` in `[0.0, 1.0]`: the place in the range of the delay, from
    /// `-jitter_percent%` to the smaller of `+jitter_percent%` and `max_delay`
    /// ([`jittered_within`]).
    pub fn retry_delay_with_jitter(&self, retry_attempt: u32, jitter_fraction: f64) -> Duration {
        let k = retry_attempt.max(1);
        let ceiling_us = UNBOUNDED_RETRY_DELAY_CEILING.as_micros();
        let (base_us, overflowed) = match self.backoff {
            Backoff::Fixed => {
                let index = (k.saturating_sub(1) as usize).min(self.intervals_micros.len() - 1);
                (u128::from(self.intervals_micros[index]), false)
            }
            Backoff::Exponential => {
                let exponent = k.saturating_sub(1);
                let base0 = u128::from(self.intervals_micros[0]);
                if exponent >= 64 {
                    (u128::MAX, true)
                } else {
                    let prod = base0.saturating_mul(1_u128 << exponent);
                    (prod, prod > ceiling_us)
                }
            }
        };

        // The most that the delay may be. The jitter stays below it too.
        let limit_us = match self.delay_cap {
            DelayCap::AtMost(cap) => u128::from(cap.min(MAX_RETRY_DURATION_MICROS)),
            DelayCap::Uncapped | DelayCap::AboveU64Micros if overflowed => ceiling_us,
            DelayCap::Uncapped | DelayCap::AboveU64Micros => u128::from(MAX_RETRY_DURATION_MICROS),
        };
        let jittered_us = jittered_within(
            base_us.min(limit_us),
            self.jitter_percent,
            limit_us,
            jitter_fraction,
        );
        let final_us = jittered_us.max(RECLAIM_FLOOR.as_micros());
        Duration::from_micros(u64::try_from(final_us).unwrap_or(MAX_RETRY_DURATION_MICROS))
    }

    /// Whether the policy retries an end with the error code `error_code`: it
    /// names the code, and the code is not a built-in code that no policy
    /// retries ([`BuiltInCode::is_retryable_by_policy`]). `create` refuses such a
    /// code, and a stored policy can still name it.
    pub fn names_code(&self, error_code: &str) -> bool {
        !error_code.is_empty()
            && self.retry_for.iter().any(|entry| entry == error_code)
            && BuiltInCode::from_str_code(error_code)
                .is_none_or(BuiltInCode::is_retryable_by_policy)
    }
}

// ---------------------------------------------------------------------------
// Unified retry evaluation (1..=32,767 attempts, 1 s floor, overflow-safe)
// ---------------------------------------------------------------------------

use chrono::{DateTime, Utc};

use crate::catalog::{RetryCondition, SeatEndCode};
use crate::core::lifecycle::MAX_TASK_ATTEMPTS;

/// The delay `base_us` with its jitter: the value at `fraction` (0.0 to 1.0) of
/// the range from `base_us - percent%` to `base_us + percent%`, where the range
/// ends at `limit_us`. So the delay is never above the limit, and the delays at
/// the limit still spread over the range below it. A fraction that is not finite
/// acts as 0.5. Pure.
fn jittered_within(base_us: u128, percent: u8, limit_us: u128, fraction: f64) -> u128 {
    let delta_us = base_us.saturating_mul(u128::from(percent)) / 100;
    let lowest_us = base_us.saturating_sub(delta_us);
    let highest_us = base_us.saturating_add(delta_us).min(limit_us);
    let fraction = if fraction.is_finite() {
        fraction.clamp(0.0, 1.0)
    } else {
        0.5
    };
    let above_lowest_us = ((highest_us.saturating_sub(lowest_us)) as f64 * fraction).round();
    // The product rounds to a double: the last `min` keeps the end of the range.
    lowest_us
        .saturating_add(above_lowest_us as u128)
        .min(highest_us)
}

/// Upper safety ceiling on an uncapped exponential retry delay when the
/// exponent overflows (365 days), guaranteeing microsecond conversion to
/// PostgreSQL `interval` never overflows even at `attempt = 32,766`.
pub const UNBOUNDED_RETRY_DELAY_CEILING: Duration = Duration::from_secs(365 * 86_400);

/// Why a failed attempt is not admitted for retry under a [`StoredRetry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryRejection {
    /// Task has no valid retry policy or `max_attempts <= 1`.
    NoPolicy,
    /// `attempt >= min(max_attempts, policy.max_attempts())`: retry budget exhausted.
    AttemptsExhausted,
    /// The seat end code is unconditionally non-retryable (`StoppedAtStopRequest`
    /// or `StoredInputUnreadable`).
    NonRetryableSeatEnd(SeatEndCode),
    /// The error code is empty or not listed in the policy's `retry_for`.
    CodeNotListed,
    /// The next attempt would become due at or after the task's `deadline`.
    WouldMissDeadline,
}

/// Decision produced by [`evaluate_retry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryDecision {
    /// Admit a retry to `next_attempt` after `delay` (`>= 1 s`).
    Retry { next_attempt: i16, delay: Duration },
    /// Do not retry; end the task run terminally.
    Terminal(RetryRejection),
}

/// Evaluates whether a failed attempt under a [`StoredRetry`] should retry or
/// end terminally, drawing uniform jitter in `[0.0, 1.0]`.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_retry(
    retry: &StoredRetry,
    attempt: i16,
    max_attempts: i16,
    seat_end: SeatEndCode,
    error_code: &str,
    retry_after: Option<Duration>,
    ended_at: DateTime<Utc>,
    deadline: Option<DateTime<Utc>>,
) -> RetryDecision {
    let jitter_fraction: f64 = rand::rng().random_range(0.0..=1.0);
    evaluate_retry_with_jitter(
        retry,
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

/// Deterministic variant of [`evaluate_retry`] accepting an explicit
/// `jitter_fraction` ([`RetryRule::retry_delay_with_jitter`]).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_retry_with_jitter(
    retry: &StoredRetry,
    attempt: i16,
    max_attempts: i16,
    seat_end: SeatEndCode,
    error_code: &str,
    retry_after: Option<Duration>,
    ended_at: DateTime<Utc>,
    deadline: Option<DateTime<Utc>>,
    jitter_fraction: f64,
) -> RetryDecision {
    // A seat end that a retry cannot change ends the run; every other seat
    // end leaves the decision to the stored retry policy. A new seat end
    // names its class here.
    match seat_end {
        SeatEndCode::StoppedAtStopRequest | SeatEndCode::StoredInputUnreadable => {
            return RetryDecision::Terminal(RetryRejection::NonRetryableSeatEnd(seat_end));
        }
        SeatEndCode::Suspended
        | SeatEndCode::ReArmed
        | SeatEndCode::Yielded
        | SeatEndCode::WorkflowRunEnded
        | SeatEndCode::QuarantinedWorkflowRun
        | SeatEndCode::NewSegment
        | SeatEndCode::WorkerShutdownDrainBound
        | SeatEndCode::CrashedAloneInFreshChildProcess
        | SeatEndCode::TimeLimitAloneInOwnCode
        | SeatEndCode::WorkerLost
        | SeatEndCode::NotHeldByWorker
        | SeatEndCode::LostWithSharedChildProcess
        | SeatEndCode::KilledAsNeighbourOfBlockedLoop
        | SeatEndCode::BlockedSharedEventLoop
        | SeatEndCode::StuckChildKilled
        | SeatEndCode::EndNotRecorded
        | SeatEndCode::LostInReusedChildProcess
        | SeatEndCode::TimeLimitOnSharedSeat
        | SeatEndCode::TimeLimitInDatabaseCall
        | SeatEndCode::BodyEnded
        | SeatEndCode::KilledAsNeighbourOfStuckOccupant
        | SeatEndCode::InlineStepStoppedByWakeUpTimeLimit
        | SeatEndCode::SeatOccupantLeaseExpired
        | SeatEndCode::SeatDefect
        | SeatEndCode::DatabaseCallFailed
        | SeatEndCode::DatabaseStatementRefused
        | SeatEndCode::RecordUnreadable
        | SeatEndCode::ResultRefusedByValueCodec
        | SeatEndCode::InlineStepStoppedByDatabaseFailure => {}
    }

    let rule = match retry {
        StoredRetry::Policy(rule) => rule,
        StoredRetry::NoPolicy | StoredRetry::Invalid { .. } => {
            return RetryDecision::Terminal(RetryRejection::NoPolicy);
        }
    };

    let ceiling = max_attempts.min(rule.max_attempts());
    if attempt < 1 || ceiling <= 1 || attempt >= ceiling {
        return RetryDecision::Terminal(RetryRejection::AttemptsExhausted);
    }

    if !rule.names_code(error_code) {
        return RetryDecision::Terminal(RetryRejection::CodeNotListed);
    }

    // `attempt >= 1` here: its absolute value is the attempt.
    let retry_attempt = u32::from(attempt.unsigned_abs());
    let computed = rule.retry_delay_with_jitter(retry_attempt, jitter_fraction);
    let delay = match retry_after {
        Some(hint) => computed
            .max(hint)
            .min(Duration::from_micros(MAX_RETRY_DURATION_MICROS)),
        None => computed,
    }
    .max(RECLAIM_FLOOR);

    if let Some(dl) = deadline {
        let delay_chrono = chrono::Duration::from_std(delay).unwrap_or(chrono::Duration::MAX);
        if ended_at
            .checked_add_signed(delay_chrono)
            .is_none_or(|due| due >= dl)
        {
            return RetryDecision::Terminal(RetryRejection::WouldMissDeadline);
        }
    }

    RetryDecision::Retry {
        next_attempt: attempt.saturating_add(1),
        delay,
    }
}

/// Whether a [`RetryCondition`] permits repeating the same call without
/// modifying arguments or waiting for a deployment change.
pub const fn retry_condition_is_transient(condition: RetryCondition) -> bool {
    matches!(
        condition,
        RetryCondition::Later
            | RetryCondition::SameCallAgain
            | RetryCondition::SameCallReadsTheState
            | RetryCondition::AfterCallerTransactionRestart
    )
}

#[cfg(test)]
mod retry_rule_eval_tests {
    use chrono::Duration as ChronoDuration;

    use super::*;

    fn stored_policy(policy_json: &str) -> StoredRetry {
        let text = format!(r#"{{"retry_policy": {policy_json}}}"#);
        read_stored_options(Some(&text)).retry().clone()
    }

    #[test]
    fn retry_rule_supports_up_to_32767_attempts_and_overflow_safe_exponential() {
        let retry = stored_policy(
            r#"{"max_retries": 32766, "intervals_micros": [2000000], "backoff_strategy": "exponential", "jitter_percent": 25, "max_delay_micros": 300000000, "retry_for": ["TEMP_ERR"]}"#,
        );
        let now = Utc::now();

        // Attempt 32,766 -> retries to 32,767: the cap of 300 s ends the range of ±25% jitter.
        let at_mid = evaluate_retry_with_jitter(
            &retry,
            MAX_TASK_ATTEMPTS - 1,
            MAX_TASK_ATTEMPTS,
            SeatEndCode::BodyEnded,
            "TEMP_ERR",
            None,
            now,
            None,
            0.5,
        );
        assert_eq!(
            at_mid,
            RetryDecision::Retry {
                next_attempt: MAX_TASK_ATTEMPTS,
                delay: Duration::from_micros(262_500_000),
            }
        );
        let at_low = evaluate_retry_with_jitter(
            &retry,
            MAX_TASK_ATTEMPTS - 1,
            MAX_TASK_ATTEMPTS,
            SeatEndCode::BodyEnded,
            "TEMP_ERR",
            None,
            now,
            None,
            0.0,
        );
        assert_eq!(
            at_low,
            RetryDecision::Retry {
                next_attempt: MAX_TASK_ATTEMPTS,
                delay: Duration::from_secs(225),
            }
        );
        let at_high = evaluate_retry_with_jitter(
            &retry,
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
            at_high,
            RetryDecision::Retry {
                next_attempt: MAX_TASK_ATTEMPTS,
                delay: Duration::from_secs(300),
            }
        );

        // Attempt 32,767 -> exhausted.
        let exhausted = evaluate_retry_with_jitter(
            &retry,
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
            RetryDecision::Terminal(RetryRejection::AttemptsExhausted)
        );

        // Uncapped huge exponent clamps safely to UNBOUNDED_RETRY_DELAY_CEILING.
        let uncapped = match stored_policy(
            r#"{"max_retries": 32766, "intervals_micros": [2000000], "backoff_strategy": "exponential", "jitter_percent": 25, "retry_for": ["TEMP_ERR"]}"#,
        ) {
            StoredRetry::Policy(rule) => rule,
            other => panic!("expected Policy, got {other:?}"),
        };
        let huge = uncapped.retry_delay_with_jitter(30_000, 1.0);
        assert_eq!(huge, UNBOUNDED_RETRY_DELAY_CEILING);
    }

    #[test]
    fn fixed_policy_defaults_to_zero_jitter_and_respects_floor_and_retry_after() {
        let retry = stored_policy(
            r#"{"max_retries": 3, "intervals_micros": [1000000, 5000000, 10000000], "backoff_strategy": "fixed", "retry_for": ["RATE_LIMITED"]}"#,
        );
        let rule = match &retry {
            StoredRetry::Policy(rule) => rule,
            other => panic!("expected Policy, got {other:?}"),
        };
        assert_eq!(rule.jitter_percent, 0);

        // Deterministic even with jitter_fraction = 1.0 or 0.0.
        assert_eq!(rule.retry_delay_with_jitter(1, 1.0), Duration::from_secs(1));
        assert_eq!(rule.retry_delay_with_jitter(2, 0.0), Duration::from_secs(5));

        let now = Utc::now();
        assert_eq!(
            evaluate_retry_with_jitter(
                &retry,
                1,
                4,
                SeatEndCode::BodyEnded,
                "RATE_LIMITED",
                Some(Duration::from_secs(12)),
                now,
                None,
                0.0,
            ),
            RetryDecision::Retry {
                next_attempt: 2,
                delay: Duration::from_secs(12),
            }
        );
        assert_eq!(
            evaluate_retry_with_jitter(
                &retry,
                1,
                4,
                SeatEndCode::BodyEnded,
                "RATE_LIMITED",
                Some(Duration::from_millis(50)),
                now,
                None,
                0.0,
            ),
            RetryDecision::Retry {
                next_attempt: 2,
                delay: Duration::from_secs(1),
            }
        );
    }

    #[test]
    fn non_retryable_seat_ends_codes_and_deadline_reject_retry() {
        let retry = stored_policy(
            r#"{"max_retries": 4, "intervals_micros": [5000000], "backoff_strategy": "exponential", "jitter_percent": 20, "max_delay_micros": 60000000, "retry_for": ["TEMP_ERR"]}"#,
        );
        let now = Utc::now();

        for seat_end in [
            SeatEndCode::StoppedAtStopRequest,
            SeatEndCode::StoredInputUnreadable,
        ] {
            assert_eq!(
                evaluate_retry_with_jitter(
                    &retry, 1, 5, seat_end, "TEMP_ERR", None, now, None, 0.5,
                ),
                RetryDecision::Terminal(RetryRejection::NonRetryableSeatEnd(seat_end))
            );
        }

        assert_eq!(
            evaluate_retry_with_jitter(
                &retry,
                1,
                5,
                SeatEndCode::BodyEnded,
                "UNLISTED_ERR",
                None,
                now,
                None,
                0.5,
            ),
            RetryDecision::Terminal(RetryRejection::CodeNotListed)
        );

        // Delay is 5s (at frac=0.5); deadline 5s away -> would miss deadline (due >= deadline).
        assert_eq!(
            evaluate_retry_with_jitter(
                &retry,
                1,
                5,
                SeatEndCode::BodyEnded,
                "TEMP_ERR",
                None,
                now,
                Some(now + ChronoDuration::seconds(5)),
                0.5,
            ),
            RetryDecision::Terminal(RetryRejection::WouldMissDeadline)
        );

        // Deadline 6s away -> admitted with 5s delay.
        assert_eq!(
            evaluate_retry_with_jitter(
                &retry,
                1,
                5,
                SeatEndCode::BodyEnded,
                "TEMP_ERR",
                None,
                now,
                Some(now + ChronoDuration::seconds(6)),
                0.5,
            ),
            RetryDecision::Retry {
                next_attempt: 2,
                delay: Duration::from_secs(5),
            }
        );

        assert!(retry_condition_is_transient(RetryCondition::Later));
        assert!(retry_condition_is_transient(RetryCondition::SameCallAgain));
        assert!(retry_condition_is_transient(
            RetryCondition::SameCallReadsTheState
        ));
        assert!(!retry_condition_is_transient(RetryCondition::OnlyAsRepeat));
        assert!(!retry_condition_is_transient(RetryCondition::Never));
    }
}

#[cfg(test)]
std::thread_local! {
    static TOP_LEVEL_PARSE_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn top_level_parse_count() -> usize {
    TOP_LEVEL_PARSE_COUNT.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(crate) fn reset_top_level_parse_count() {
    TOP_LEVEL_PARSE_COUNT.with(|count| count.set(0));
}

#[cfg(test)]
mod tests;
