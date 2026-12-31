//! The end of a task attempt or a durable run whose code never looked at a
//! Maybe outcome.
//!
//! A client that finds a Maybe outcome that its code dropped ends the attempt
//! or the body with [`BuiltInCode::UnhandledMaybeOutcome`] and a message that
//! names the call and the outcome. The core builds both ends, so the three
//! clients give one code and one message form. The write of the call may have
//! happened. A retry policy that names the code is refused by the check
//! `RETRY_ON_UNHANDLED_MAYBE_OUTCOME`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::durable::DurableBodyResult;
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_model::core::defaults::DEFINITION_NAME_MAX_BYTES;
use perennial_core_model::core::task::TaskError;

/// Which name of an [`UnhandledMaybeOutcome`] a client gave wrongly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnhandledMaybeOutcomeName {
    Call,
    Outcome,
}

/// Why the names of an unhandled Maybe outcome are refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum UnhandledMaybeOutcomeRefused {
    /// A name is empty.
    #[error("the {name:?} name of an unhandled Maybe outcome is empty")]
    Empty { name: UnhandledMaybeOutcomeName },
    /// A name has more bytes than a definition name.
    #[error(
        "the {name:?} name of an unhandled Maybe outcome has {bytes} bytes; the most is {maximum}"
    )]
    TooLong {
        name: UnhandledMaybeOutcomeName,
        bytes: usize,
        maximum: usize,
    },
}

/// A Maybe outcome that the code of an attempt or a durable body never looked
/// at: the call that gave it and the class of the outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnhandledMaybeOutcome {
    call: String,
    outcome: String,
}

fn checked_name(
    text: &str,
    name: UnhandledMaybeOutcomeName,
) -> Result<String, UnhandledMaybeOutcomeRefused> {
    match (text.is_empty(), text.len() > DEFINITION_NAME_MAX_BYTES) {
        (true, _) => Err(UnhandledMaybeOutcomeRefused::Empty { name }),
        (false, true) => Err(UnhandledMaybeOutcomeRefused::TooLong {
            name,
            bytes: text.len(),
            maximum: DEFINITION_NAME_MAX_BYTES,
        }),
        (false, false) => Ok(text.to_owned()),
    }
}

impl UnhandledMaybeOutcome {
    /// The unhandled Maybe outcome of class `outcome` that `call` gave. Pure.
    ///
    /// Errors: [`UnhandledMaybeOutcomeRefused`] for an empty name or a name
    /// over the byte bound of a definition name.
    pub fn new(call: &str, outcome: &str) -> Result<Self, UnhandledMaybeOutcomeRefused> {
        Ok(Self {
            call: checked_name(call, UnhandledMaybeOutcomeName::Call)?,
            outcome: checked_name(outcome, UnhandledMaybeOutcomeName::Outcome)?,
        })
    }

    /// The message of the failure: it names the call and the outcome, and it
    /// says that the write may have happened. Pure.
    pub fn message(&self) -> String {
        format!(
            "the code did not look at the Maybe outcome {} of the call {}; the write \
             may have happened",
            self.outcome, self.call
        )
    }

    /// The error that ends a task attempt with this outcome. Pure.
    pub fn into_task_error(self) -> TaskError {
        TaskError::from_built_in_code(BuiltInCode::UnhandledMaybeOutcome, self.message())
    }

    /// The end of a durable body with this outcome: the run ends failed with
    /// the built-in code. Pure.
    pub fn into_body_result(self) -> DurableBodyResult {
        DurableBodyResult::Failed {
            error_code: BuiltInCode::UnhandledMaybeOutcome.as_str().to_owned(),
            error_message: Some(self.message()),
            error_data: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use perennial_core_model::catalog::SeatEndCode;
    use perennial_core_model::core::task::retry::{
        evaluate_retry_with_jitter, stored_retry_of, RetryDecision, RetryRejection,
    };

    fn outcome() -> UnhandledMaybeOutcome {
        UnhandledMaybeOutcome::new("run_step", "MaybeSent").expect("names")
    }

    #[test]
    fn the_message_names_the_call_and_the_outcome_and_the_write() {
        let message = outcome().message();
        assert!(message.contains("run_step"), "{message}");
        assert!(message.contains("MaybeSent"), "{message}");
        assert!(message.contains("the write may have happened"), "{message}");
    }

    #[test]
    fn an_attempt_ends_with_the_built_in_code_and_the_message() {
        let error = outcome().into_task_error();
        assert_eq!(
            error.built_in_code(),
            Some(BuiltInCode::UnhandledMaybeOutcome)
        );
        assert_eq!(error.message, Some(outcome().message()));
    }

    #[test]
    fn a_durable_body_ends_failed_with_the_built_in_code_and_the_message() {
        assert_eq!(
            outcome().into_body_result(),
            DurableBodyResult::Failed {
                error_code: "UNHANDLED_MAYBE_OUTCOME".to_owned(),
                error_message: Some(outcome().message()),
                error_data: None,
            }
        );
    }

    #[test]
    fn an_empty_or_a_long_name_is_refused() {
        assert_eq!(
            UnhandledMaybeOutcome::new("", "MaybeSent"),
            Err(UnhandledMaybeOutcomeRefused::Empty {
                name: UnhandledMaybeOutcomeName::Call
            })
        );
        let long = "x".repeat(DEFINITION_NAME_MAX_BYTES + 1);
        assert!(matches!(
            UnhandledMaybeOutcome::new("run_step", &long),
            Err(UnhandledMaybeOutcomeRefused::TooLong {
                name: UnhandledMaybeOutcomeName::Outcome,
                ..
            })
        ));
    }

    /// The check refuses a policy that lists the code. This is the retry rule
    /// of a policy that already lists it: the rule retries the code only then.
    #[test]
    fn the_code_is_retried_only_when_the_retry_policy_lists_it() {
        let error_code = outcome()
            .into_task_error()
            .built_in_code()
            .expect("the error carries a built-in code");
        let decide = |retry_for: &str| {
            let options = format!(
                r#"{{"retry_policy": {{"max_retries": 3, "intervals_micros": [1000000], "backoff_strategy": "fixed", "retry_for": [{retry_for}]}}}}"#
            );
            let retry = stored_retry_of(options.as_bytes());
            evaluate_retry_with_jitter(
                &retry,
                1,
                4,
                SeatEndCode::BodyEnded,
                error_code.as_str(),
                None,
                Utc::now(),
                None,
                0.5,
            )
        };
        assert_eq!(
            decide(r#""UNHANDLED_FAILED_OUTCOME""#),
            RetryDecision::Terminal(RetryRejection::CodeNotListed)
        );
        assert!(matches!(
            decide(r#""UNHANDLED_MAYBE_OUTCOME""#),
            RetryDecision::Retry { .. }
        ));
    }
}
