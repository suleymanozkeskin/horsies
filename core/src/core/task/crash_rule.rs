//! The crash rule of a task: what horsies does with a task whose attempt
//! ends in a worker crash (`WORKER_CRASHED`), derived from its retry policy.
//!
//! - `WORKER_CRASHED` is not in `retry_for` (or the task has no retry
//!   policy): the task ends `FAILED`. The body started at most once.
//! - `WORKER_CRASHED` is in `retry_for`: a crash starts a new attempt, up to
//!   `max_retries + 1` attempts. The body can run more than once.
//!
//! `horsies check` prints one line per task from [`CrashRule`]'s `Display`.

use std::fmt;

use super::error::{BuiltInTaskCode, OperationalCode, TaskErrorCode};
use super::options::{TaskOptions, MAX_RETRIES};

/// The most attempts of a task: the first run and [`MAX_RETRIES`] retries
/// (the `attempt BETWEEN 1 AND 21` check of the attempt table).
pub const MAX_ATTEMPTS: u32 = MAX_RETRIES + 1;

/// The number of attempts of a task that retries a crash, from 2 (the first
/// run and one retry) to [`MAX_ATTEMPTS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct AttemptCount(u32);

/// A `max_retries` outside `1..=MAX_RETRIES`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("max_retries must be from 1 to {MAX_RETRIES}, got {max_retries}")]
pub struct MaxRetriesOutOfRange {
    pub max_retries: u32,
}

impl AttemptCount {
    /// The attempts of a policy with `max_retries` retries: `max_retries +
    /// 1`. Pure.
    ///
    /// Errors: [`MaxRetriesOutOfRange`] when `max_retries` is not from 1 to
    /// [`MAX_RETRIES`].
    pub fn of_max_retries(max_retries: u32) -> Result<Self, MaxRetriesOutOfRange> {
        match (1..=MAX_RETRIES).contains(&max_retries) {
            true => Ok(Self(max_retries + 1)),
            false => Err(MaxRetriesOutOfRange { max_retries }),
        }
    }

    /// The number of attempts.
    pub fn get(self) -> u32 {
        self.0
    }
}

/// What a worker crash does to a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashRule {
    /// The task ends `FAILED` with `WORKER_CRASHED`. Its body started at
    /// most once.
    EndsFailed,
    /// A crash starts a new attempt, up to this many attempts in all. The
    /// body can run more than once.
    RetriedUpTo(AttemptCount),
}

impl CrashRule {
    /// The crash rule of a task with `options`. Pure.
    ///
    /// Errors: [`MaxRetriesOutOfRange`] when the retry policy lists
    /// `WORKER_CRASHED` and its `max_retries` is out of range. The check of
    /// a task's options refuses such a policy first.
    pub fn of_options(options: &TaskOptions) -> Result<Self, MaxRetriesOutOfRange> {
        let retries_crash = options
            .retry_for
            .as_deref()
            .unwrap_or_default()
            .iter()
            .any(is_worker_crashed);
        match (&options.retry_policy, retries_crash) {
            (Some(policy), true) => {
                AttemptCount::of_max_retries(policy.max_retries).map(Self::RetriedUpTo)
            }
            (Some(_), false) | (None, _) => Ok(Self::EndsFailed),
        }
    }
}

/// Whether `code` is the built-in `WORKER_CRASHED`.
fn is_worker_crashed(code: &TaskErrorCode) -> bool {
    matches!(
        code,
        TaskErrorCode::BuiltIn(BuiltInTaskCode::Operational(OperationalCode::WorkerCrashed))
    )
}

impl fmt::Display for CrashRule {
    /// The line of `horsies check`, after the task name.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EndsFailed => write!(formatter, "ends FAILED; the body ran at most once"),
            Self::RetriedUpTo(attempts) => write!(
                formatter,
                "retried, at most {} attempts; the body can run more than once",
                attempts.get()
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::task::options::RetryPolicy;
    use crate::core::task::Execution;

    fn options(
        retry_policy: Option<RetryPolicy>,
        retry_for: Option<Vec<TaskErrorCode>>,
    ) -> TaskOptions {
        TaskOptions {
            task_name: "charge_card".to_owned(),
            queue: None,
            good_until: None,
            retry_for,
            retry_policy,
            timeout_ms: None,
            execution: Execution::Isolated,
            cancel_grace_ms: None,
        }
    }

    fn crashed() -> TaskErrorCode {
        TaskErrorCode::BuiltIn(BuiltInTaskCode::Operational(OperationalCode::WorkerCrashed))
    }

    fn timeout() -> TaskErrorCode {
        TaskErrorCode::BuiltIn(BuiltInTaskCode::Outcome(
            super::super::error::OutcomeCode::TaskTimeout,
        ))
    }

    #[test]
    fn no_retry_policy_ends_failed() {
        let rule = CrashRule::of_options(&options(None, None)).unwrap();
        assert_eq!(rule, CrashRule::EndsFailed);
        assert_eq!(rule.to_string(), "ends FAILED; the body ran at most once");
    }

    #[test]
    fn codes_without_a_policy_end_failed() {
        let rule = CrashRule::of_options(&options(None, Some(vec![crashed()]))).unwrap();
        assert_eq!(rule, CrashRule::EndsFailed);
    }

    #[test]
    fn a_policy_without_worker_crashed_ends_failed() {
        let policy = RetryPolicy::fixed(vec![1, 2, 3], false).unwrap();
        let rule = CrashRule::of_options(&options(Some(policy), Some(vec![timeout()]))).unwrap();
        assert_eq!(rule, CrashRule::EndsFailed);
    }

    #[test]
    fn a_policy_with_worker_crashed_retries_up_to_max_retries_plus_one() {
        let policy = RetryPolicy::fixed(vec![1, 2, 3], false).unwrap();
        let rule = CrashRule::of_options(&options(Some(policy), Some(vec![timeout(), crashed()])))
            .unwrap();
        assert_eq!(
            rule.to_string(),
            "retried, at most 4 attempts; the body can run more than once"
        );
    }

    #[test]
    fn the_bounds_of_the_attempt_count() {
        let fewest = AttemptCount::of_max_retries(1).unwrap();
        let most = AttemptCount::of_max_retries(MAX_RETRIES).unwrap();
        assert_eq!(fewest.get(), 2);
        assert_eq!(most.get(), MAX_ATTEMPTS);
    }

    #[test]
    fn a_max_retries_out_of_range_is_refused() {
        assert_eq!(
            AttemptCount::of_max_retries(0),
            Err(MaxRetriesOutOfRange { max_retries: 0 })
        );
        assert_eq!(
            AttemptCount::of_max_retries(MAX_RETRIES + 1),
            Err(MaxRetriesOutOfRange {
                max_retries: MAX_RETRIES + 1
            })
        );
    }

    #[test]
    fn an_out_of_range_policy_with_worker_crashed_is_refused() {
        let policy = RetryPolicy {
            max_retries: 0,
            intervals_seconds: vec![1],
            backoff_strategy: super::super::options::BackoffStrategy::Exponential,
            jitter: false,
            max_delay_seconds: None,
        };
        let refused = CrashRule::of_options(&options(Some(policy), Some(vec![crashed()])));
        assert_eq!(refused, Err(MaxRetriesOutOfRange { max_retries: 0 }));
    }
}
