//! The retry of an inline step and of a database step.
//!
//! A step retries by the retry policy of its task, the one form of every
//! retry: the stored options of the task (`retry_policy`: exponential or
//! fixed backoff, jitter, a floor of one second, the codes that retry). The
//! delay of a retry is [`RetryRule::retry_delay`]; there is no other delay
//! form.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::worker::retry::{stored_retry_of, RetryRule, StoredRetry};

/// A retry policy of a step: up to [`StepRetryPolicy::max_attempts`]
/// attempts, the next attempt due [`RetryRule::retry_delay`] after a failed
/// one, for the error codes that the rule names only.
#[derive(Debug, Clone, PartialEq)]
pub struct StepRetryPolicy {
    rule: RetryRule,
}

impl StepRetryPolicy {
    /// The policy of `rule`. Pure.
    pub const fn new(rule: RetryRule) -> Self {
        Self { rule }
    }

    /// The attempts that the step may use in all: its retries and the first
    /// attempt (at most 32,767, the `smallint` ceiling of the attempt
    /// number). Pure.
    pub fn max_attempts(&self) -> i16 {
        i16::try_from(self.rule.max_retries().saturating_add(1)).unwrap_or(i16::MAX)
    }
}

/// Whether a failed attempt of a step starts another attempt.
#[derive(Debug, Clone, PartialEq)]
pub enum StepRetry {
    /// The first failed attempt ends the step.
    NoRetry,
    /// A failed attempt whose code the policy names starts the next attempt
    /// while attempts are left.
    Retry(StepRetryPolicy),
}

/// What follows a failed attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AfterFailure {
    /// The next attempt is due `delay` after this one ends.
    RetryAfter(Duration),
    /// The failure ends the step.
    EndStep,
}

impl StepRetry {
    /// The retry of the task whose stored options are `stored_options`:
    /// [`StepRetry::Retry`] when they hold a retry policy that reads,
    /// [`StepRetry::NoRetry`] otherwise (the rule of a queued attempt). Pure.
    pub fn from_stored_options(stored_options: &[u8]) -> Self {
        match stored_retry_of(stored_options) {
            StoredRetry::Policy(rule) => Self::Retry(StepRetryPolicy::new(rule)),
            StoredRetry::NoPolicy | StoredRetry::Invalid { .. } => Self::NoRetry,
        }
    }

    /// The attempts that the step may use in all. Pure.
    pub fn max_attempts(&self) -> i16 {
        match self {
            Self::NoRetry => 1,
            Self::Retry(policy) => policy.max_attempts(),
        }
    }

    /// What follows attempt `attempt` that failed with `error_code`: a retry
    /// when the policy names the code and attempts are left. Pure but for
    /// the jitter of the delay.
    pub(super) fn after_failure(&self, attempt: i16, error_code: &str) -> AfterFailure {
        match self {
            Self::Retry(policy)
                if attempt < policy.max_attempts() && policy.rule.names_code(error_code) =>
            {
                AfterFailure::RetryAfter(Self::delay_of(policy, attempt))
            }
            Self::Retry(_) | Self::NoRetry => AfterFailure::EndStep,
        }
    }

    /// What follows attempt `attempt` that the worker stopped (the wake-up
    /// reached its time limit): another attempt while attempts are left,
    /// whatever the code. Pure but for the jitter of the delay.
    pub(super) fn after_stop(&self, attempt: i16) -> AfterFailure {
        match self {
            Self::Retry(policy) if attempt < policy.max_attempts() => {
                AfterFailure::RetryAfter(Self::delay_of(policy, attempt))
            }
            Self::Retry(_) | Self::NoRetry => AfterFailure::EndStep,
        }
    }

    /// The delay before the retry that follows attempt `attempt`.
    fn delay_of(policy: &StepRetryPolicy, attempt: i16) -> Duration {
        policy
            .rule
            .retry_delay(u32::try_from(attempt.max(1)).unwrap_or(1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::retry::RECLAIM_FLOOR;

    /// Stored options that retry `FLAKY` three times, doubling from 2 s,
    /// with no jitter.
    const THREE_RETRIES: &[u8] = br#"{"retry_policy":{"max_retries":3,"intervals_micros":[2000000],"backoff_strategy":"exponential","jitter_percent":0,"max_delay_micros":null,"retry_for":["FLAKY"]}}"#;

    /// Stored options that retry `FLAKY` once after 5 s, with symmetric ±25% jitter.
    const JITTERED_RETRY: &[u8] = br#"{"retry_policy":{"max_retries":1,"intervals_micros":[5000000],"backoff_strategy":"fixed","jitter_percent":25,"max_delay_micros":null,"retry_for":["FLAKY"]}}"#;

    #[test]
    fn options_with_no_retry_policy_give_no_retry() {
        for options in [&b"{}"[..], b"not json", &[0xff, 0xfe]] {
            assert_eq!(StepRetry::from_stored_options(options), StepRetry::NoRetry);
        }
        assert_eq!(StepRetry::NoRetry.max_attempts(), 1);
    }

    #[test]
    fn a_policy_of_the_stored_options_counts_its_retries_and_the_first_attempt() {
        let retry = StepRetry::from_stored_options(THREE_RETRIES);
        assert_eq!(retry.max_attempts(), 4);
    }

    #[test]
    fn a_failed_attempt_retries_after_the_doubled_delay_for_a_named_code_while_attempts_are_left() {
        let retry = StepRetry::from_stored_options(THREE_RETRIES);
        for (attempt, seconds) in [(1, 2), (2, 4), (3, 8)] {
            assert_eq!(
                retry.after_failure(attempt, "FLAKY"),
                AfterFailure::RetryAfter(Duration::from_secs(seconds)),
                "after attempt {attempt}"
            );
        }
        assert_eq!(retry.after_failure(4, "FLAKY"), AfterFailure::EndStep);
        assert_eq!(retry.after_failure(1, "OTHER"), AfterFailure::EndStep);
        assert_eq!(
            StepRetry::NoRetry.after_failure(1, "FLAKY"),
            AfterFailure::EndStep
        );
    }

    #[test]
    fn a_stop_retries_whatever_the_code_while_attempts_are_left() {
        let retry = StepRetry::from_stored_options(THREE_RETRIES);
        assert_eq!(
            retry.after_stop(1),
            AfterFailure::RetryAfter(Duration::from_secs(2))
        );
        assert_eq!(retry.after_stop(4), AfterFailure::EndStep);
        assert_eq!(StepRetry::NoRetry.after_stop(1), AfterFailure::EndStep);
    }

    #[test]
    fn the_jitter_varies_symmetrically_and_the_delay_never_falls_below_the_floor() {
        let retry = StepRetry::from_stored_options(JITTERED_RETRY);
        for _ in 0..50 {
            match retry.after_failure(1, "FLAKY") {
                AfterFailure::RetryAfter(delay) => {
                    assert!(delay >= Duration::from_millis(3_750), "{delay:?}");
                    assert!(delay <= Duration::from_millis(6_250), "{delay:?}");
                    assert!(delay >= RECLAIM_FLOOR);
                }
                AfterFailure::EndStep => panic!("the retry is due"),
            }
        }
    }
}
