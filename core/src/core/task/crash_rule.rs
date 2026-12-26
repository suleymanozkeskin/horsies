//! The crash rule of a task: what horsies does with an attempt that
//! crashed its child process (`ATTEMPT_CRASHED_ITS_CHILD_PROCESS`), derived from
//! the stored retry policy by the worker's own reader and admission rule.
//!
//! - The crash is not retried (no retry policy, or `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` not in
//!   `retry_for`): the task ends `FAILED` on the crash.
//! - The crash is retried (`ATTEMPT_CRASHED_ITS_CHILD_PROCESS` in `retry_for`): a crash starts a
//!   new attempt, up to `max_retries + 1` attempts.
//!
//! The rule says nothing about other codes: a task that retries another code
//! can have run its body more than once before the crash.
//!
//! `horsies check` prints one line per task from [`CrashRule`]'s `Display`.

use std::fmt;

use super::options::{TaskOptions, MAX_RETRIES};
use crate::catalog::BuiltInCode;
use crate::worker::retry::{admit_retry, read_stored_options, RetryAdmission, StoredRetry};

/// The code text of an attempt that crashed its child process.
const CRASH_CODE: &str = BuiltInCode::AttemptCrashedItsChildProcess.as_str();

/// The most attempts of a task: the first run and [`MAX_RETRIES`] retries
/// (the `attempt BETWEEN 1 AND 32767` check of the attempt table).
pub const MAX_ATTEMPTS: u32 = MAX_RETRIES + 1;

/// The number of attempts of a task that retries a crash, from 2 (the first
/// run and one retry) to [`MAX_ATTEMPTS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct AttemptCount(u32);

impl AttemptCount {
    /// The attempts of a stored policy that fits the worker's reader:
    /// `max_retries` is from 1 to [`MAX_RETRIES`], so the count is from 2 to
    /// [`MAX_ATTEMPTS`]. Pure.
    fn of_valid_max_retries(max_retries: u32) -> Self {
        assert!(
            (1..=MAX_RETRIES).contains(&max_retries),
            "a stored retry rule has max_retries from 1 to {MAX_RETRIES}, got {max_retries}"
        );
        Self(max_retries + 1)
    }

    /// The number of attempts.
    pub fn get(self) -> u32 {
        self.0
    }
}

/// Summary of whether a codes-only retry list retries own child-process crashes
/// (`ATTEMPT_CRASHED_ITS_CHILD_PROCESS`) and/or external process losses
/// (`PROCESS_LOSS_CODES`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessLossRetryCoverage {
    pub own_crash_retried: bool,
    pub all_process_losses_retried: bool,
    pub retried_process_loss_count: usize,
}

impl ProcessLossRetryCoverage {
    /// Compute coverage from a task's declared codes-only retry list.
    pub fn of_codes(codes: &[String]) -> Self {
        let own_crash = crate::catalog::BuiltInCode::AttemptCrashedItsChildProcess.as_str();
        let own_crash_retried = codes.iter().any(|c| c == own_crash);
        let retried_process_loss_count = crate::catalog::PROCESS_LOSS_CODES
            .iter()
            .filter(|loss| codes.iter().any(|c| c == loss.as_str()))
            .count();
        Self {
            own_crash_retried,
            all_process_losses_retried: retried_process_loss_count
                == crate::catalog::PROCESS_LOSS_CODES.len(),
            retried_process_loss_count,
        }
    }
}

/// What a crash of its child process does to a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashRule {
    /// The crash is not retried: the task ends `FAILED` with
    /// `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`.
    EndsFailed,
    /// The crash is retried: a crash starts a new attempt, up to this many
    /// attempts in all.
    RetriedUpTo(AttemptCount),
}

impl CrashRule {
    /// The crash rule of a task from its stored `task_options` text (`None`:
    /// a row with no options), read as the worker reads it. A text that
    /// does not hold a policy that fits the worker's rule (unreadable
    /// options, an invalid policy) retries nothing, as the worker does, so
    /// the rule is [`CrashRule::EndsFailed`]. Pure.
    pub fn of_stored_options(task_options: Option<&str>) -> Self {
        let options = read_stored_options(task_options);
        let retry = options.retry();
        let StoredRetry::Policy(rule) = retry else {
            return Self::EndsFailed;
        };
        // A retry count of 0 against the rule's own limit: the admission asks
        // only whether the policy names the code.
        let retries = i32::try_from(rule.max_retries())
            .expect("a stored retry rule has max_retries from 1 to the retry bound");
        match admit_retry(0, retries, retry, Some(CRASH_CODE)) {
            RetryAdmission::Admitted(admitted) => {
                Self::RetriedUpTo(AttemptCount::of_valid_max_retries(admitted.max_retries()))
            }
            RetryAdmission::RetriesSpent
            | RetryAdmission::NoPolicy
            | RetryAdmission::CodeNotListed => Self::EndsFailed,
        }
    }

    /// The crash rule of a task with typed `options`: the rule of the text
    /// that a send of the task stores
    /// ([`TaskOptions::stored_options_text`]). Pure.
    pub fn of_options(options: &TaskOptions) -> Self {
        Self::of_stored_options(Some(&options.stored_options_text()))
    }
}

impl fmt::Display for CrashRule {
    /// The line of `horsies check`, after the task name.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EndsFailed => write!(
                formatter,
                "ends FAILED on a crash; a crash is never retried"
            ),
            Self::RetriedUpTo(attempts) => {
                write!(
                    formatter,
                    "retried after a crash, at most {} attempts",
                    attempts.get()
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::task::error::{BuiltInTaskCode, OutcomeCode, TaskErrorCode};
    use crate::core::task::options::RetryPolicy;
    use crate::core::task::ExecutionMode;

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
            timeout_micros: None,
            execution: ExecutionMode::Isolated,
            cancel_grace_micros: None,
            output_limit: crate::core::task::TaskOutputLimit::NotDeclared,
        }
    }

    fn crashed() -> TaskErrorCode {
        TaskErrorCode::from_built_in_code(BuiltInCode::AttemptCrashedItsChildProcess)
    }

    fn timeout() -> TaskErrorCode {
        TaskErrorCode::BuiltIn(BuiltInTaskCode::Outcome(OutcomeCode::TaskTimeout))
    }

    fn policy_text(retry_for: &str, max_retries: u32) -> String {
        format!(
            r#"{{"retry_policy": {{"max_retries": {max_retries}, "intervals_micros": [1000000],
            "backoff_strategy": "exponential", "jitter_percent": 0, "retry_for": [{retry_for}]}}}}"#
        )
    }

    #[test]
    fn no_options_ends_failed() {
        let rule = CrashRule::of_stored_options(None);
        assert_eq!(rule, CrashRule::EndsFailed);
        assert_eq!(
            rule.to_string(),
            "ends FAILED on a crash; a crash is never retried"
        );
    }

    #[test]
    fn options_without_a_policy_end_failed() {
        assert_eq!(
            CrashRule::of_stored_options(Some(r#"{"retry_policy": null}"#)),
            CrashRule::EndsFailed
        );
    }

    #[test]
    fn a_policy_without_the_crash_code_ends_failed_on_a_crash() {
        let text = policy_text(r#""TASK_TIMEOUT""#, 3);
        assert_eq!(
            CrashRule::of_stored_options(Some(&text)),
            CrashRule::EndsFailed
        );
    }

    #[test]
    fn a_policy_with_the_crash_code_retries_up_to_max_retries_plus_one() {
        let text = policy_text(r#""TASK_TIMEOUT", "ATTEMPT_CRASHED_ITS_CHILD_PROCESS""#, 3);
        let rule = CrashRule::of_stored_options(Some(&text));
        assert_eq!(
            rule.to_string(),
            "retried after a crash, at most 4 attempts"
        );
    }

    #[test]
    fn the_bounds_of_the_attempt_count() {
        let fewest = CrashRule::of_stored_options(Some(&policy_text(
            r#""ATTEMPT_CRASHED_ITS_CHILD_PROCESS""#,
            1,
        )));
        let most = CrashRule::of_stored_options(Some(&policy_text(
            r#""ATTEMPT_CRASHED_ITS_CHILD_PROCESS""#,
            MAX_RETRIES,
        )));
        assert_eq!(fewest, CrashRule::RetriedUpTo(AttemptCount(2)));
        assert_eq!(most, CrashRule::RetriedUpTo(AttemptCount(MAX_ATTEMPTS)));
    }

    #[test]
    fn a_policy_the_worker_refuses_ends_failed() {
        for max_retries in [0, MAX_RETRIES + 1] {
            let text = policy_text(r#""ATTEMPT_CRASHED_ITS_CHILD_PROCESS""#, max_retries);
            assert_eq!(
                CrashRule::of_stored_options(Some(&text)),
                CrashRule::EndsFailed
            );
        }
    }

    #[test]
    fn options_that_do_not_parse_end_failed() {
        for text in ["", "[1]", "{"] {
            assert_eq!(
                CrashRule::of_stored_options(Some(text)),
                CrashRule::EndsFailed
            );
        }
    }

    #[test]
    fn typed_options_give_the_rule_of_their_stored_text() {
        use std::time::Duration;

        let policy = RetryPolicy::fixed_intervals(
            vec![
                Duration::from_secs(1),
                Duration::from_secs(2),
                Duration::from_secs(3),
            ],
            0,
        )
        .unwrap();
        let listed = options(Some(policy.clone()), Some(vec![timeout(), crashed()]));
        assert_eq!(
            CrashRule::of_options(&listed),
            CrashRule::RetriedUpTo(AttemptCount(4))
        );
        let unlisted = options(Some(policy), Some(vec![timeout()]));
        assert_eq!(CrashRule::of_options(&unlisted), CrashRule::EndsFailed);
        assert_eq!(
            CrashRule::of_options(&options(None, Some(vec![crashed()]))),
            CrashRule::EndsFailed
        );
        let no_codes = RetryPolicy::exponential(Duration::from_secs(1), 2, 0).unwrap();
        assert_eq!(
            CrashRule::of_options(&options(Some(no_codes), None)),
            CrashRule::EndsFailed
        );
    }
}
