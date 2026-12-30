//! The end of a task attempt or a durable run whose code never looked at a
//! failed outcome.
//!
//! A client that finds a failed outcome that its code dropped ends the attempt
//! or the body with [`BuiltInCode::UnhandledFailedOutcome`] and a message that
//! names the call and the outcome. The core builds both ends, so the three
//! clients give one code and one message form. The code is reserved like every
//! built-in code, and a retry policy retries it only when its `retry_for` lists
//! it.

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
use perennial_core_model::core::codec::JsonText;
use perennial_core_model::core::defaults::{DEFINITION_NAME_MAX_BYTES, STORED_VALUE_MAXIMUM};
use perennial_core_model::core::task::TaskError;

/// Which name of an [`UnhandledFailedOutcome`] a client gave wrongly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnhandledFailedOutcomeName {
    Call,
    Outcome,
}

/// Why the names of an unhandled failed outcome are refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UnhandledFailedOutcomeRefused {
    /// A name is empty.
    #[error("the {name:?} name of an unhandled failed outcome is empty")]
    Empty { name: UnhandledFailedOutcomeName },
    /// A name has more bytes than a definition name.
    #[error(
        "the {name:?} name of an unhandled failed outcome has {bytes} bytes; the most is {maximum}"
    )]
    TooLong {
        name: UnhandledFailedOutcomeName,
        bytes: usize,
        maximum: usize,
    },
    /// The returned outcome's error data is not UTF-8 text.
    #[error("the error data of a returned failed outcome has {bytes} bytes that are not UTF-8")]
    ErrorDataNotUtf8 { bytes: usize },
    /// The returned outcome's error data is not strict JSON.
    #[error("the error data of a returned failed outcome is not strict JSON ({reason}); it has {bytes} bytes")]
    ErrorDataNotJson { bytes: usize, reason: String },
}

/// A failed outcome that the code of an attempt or a durable body never looked
/// at: the call that gave it and the class of the outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnhandledFailedOutcome {
    call: String,
    outcome: String,
}

fn checked_name(
    text: &str,
    name: UnhandledFailedOutcomeName,
) -> Result<String, UnhandledFailedOutcomeRefused> {
    match (text.is_empty(), text.len() > DEFINITION_NAME_MAX_BYTES) {
        (true, _) => Err(UnhandledFailedOutcomeRefused::Empty { name }),
        (false, true) => Err(UnhandledFailedOutcomeRefused::TooLong {
            name,
            bytes: text.len(),
            maximum: DEFINITION_NAME_MAX_BYTES,
        }),
        (false, false) => Ok(text.to_owned()),
    }
}

impl UnhandledFailedOutcome {
    /// The unhandled outcome of class `outcome` that `call` gave. Pure.
    ///
    /// Errors: [`UnhandledFailedOutcomeRefused`] for an empty name or a name
    /// over the byte bound of a definition name.
    pub fn new(call: &str, outcome: &str) -> Result<Self, UnhandledFailedOutcomeRefused> {
        Ok(Self {
            call: checked_name(call, UnhandledFailedOutcomeName::Call)?,
            outcome: checked_name(outcome, UnhandledFailedOutcomeName::Outcome)?,
        })
    }

    /// The message of the failure: it names the call and the outcome. Pure.
    pub fn message(&self) -> String {
        format!(
            "the code did not look at the failed outcome {} of the call {}",
            self.outcome, self.call
        )
    }

    /// The error that ends a task attempt with this outcome. Pure.
    pub fn into_task_error(self) -> TaskError {
        TaskError::from_built_in_code(BuiltInCode::UnhandledFailedOutcome, self.message())
    }

    /// The end of a durable body with this outcome: the run ends failed with
    /// the built-in code. Pure.
    pub fn into_body_result(self) -> DurableBodyResult {
        DurableBodyResult::Failed {
            error_code: BuiltInCode::UnhandledFailedOutcome.as_str().to_owned(),
            error_message: Some(self.message()),
            error_data: None,
        }
    }
}

/// The encoded cause of a returned failed outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ReturnedCause {
    /// The client gave none.
    NotGiven,
    /// Validated strict JSON text, at most [`STORED_VALUE_MAXIMUM`] bytes.
    Given(JsonText),
    /// Above [`STORED_VALUE_MAXIMUM`] bytes: Perennial does not store it.
    AboveStoredMaximum,
}

/// A failed outcome that the code of an attempt or a durable body returned:
/// the call that gave it, the kind of the outcome and its reason code. It ends
/// the attempt or the run with [`BuiltInCode::FailedOutcomeReturned`], or with
/// [`BuiltInCode::ResultTooLarge`] when its encoded cause is too large.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReturnedFailedOutcome {
    call: String,
    kind: String,
    reason_code: String,
    cause: ReturnedCause,
}

impl ReturnedFailedOutcome {
    /// The returned outcome of kind `kind` with the reason code
    /// `reason_code` that `call` gave. Pure.
    ///
    /// Errors: [`UnhandledFailedOutcomeRefused`] for an empty name or a name
    /// over the byte bound of a definition name.
    pub fn new(
        call: &str,
        kind: &str,
        reason_code: &str,
    ) -> Result<Self, UnhandledFailedOutcomeRefused> {
        Ok(Self {
            call: checked_name(call, UnhandledFailedOutcomeName::Call)?,
            kind: checked_name(kind, UnhandledFailedOutcomeName::Outcome)?,
            reason_code: checked_name(reason_code, UnhandledFailedOutcomeName::Outcome)?,
            cause: ReturnedCause::NotGiven,
        })
    }

    /// This outcome with its encoded error data, as the client encoded the
    /// returned failed outcome. Data over [`STORED_VALUE_MAXIMUM`] bytes is
    /// dropped, as [`Self::with_cause_above_stored_maximum`]. Pure.
    ///
    /// Errors: [`UnhandledFailedOutcomeRefused`] when the data is not UTF-8 or
    /// is not strict JSON.
    pub fn with_error_data(
        self,
        error_data: Vec<u8>,
    ) -> Result<Self, UnhandledFailedOutcomeRefused> {
        if error_data.len() > STORED_VALUE_MAXIMUM {
            return Ok(self.with_cause_above_stored_maximum());
        }
        let bytes = error_data.len();
        let text = String::from_utf8(error_data)
            .map_err(|_| UnhandledFailedOutcomeRefused::ErrorDataNotUtf8 { bytes })?;
        let json = JsonText::parse_owned(text).map_err(|error| {
            UnhandledFailedOutcomeRefused::ErrorDataNotJson {
                bytes,
                reason: error.to_string(),
            }
        })?;
        Ok(Self {
            cause: ReturnedCause::Given(json),
            ..self
        })
    }

    /// This outcome with a cause above [`STORED_VALUE_MAXIMUM`] bytes, which
    /// the client did not send. Pure.
    pub fn with_cause_above_stored_maximum(self) -> Self {
        Self {
            cause: ReturnedCause::AboveStoredMaximum,
            ..self
        }
    }

    /// The code of the end. Pure.
    pub fn code(&self) -> BuiltInCode {
        match &self.cause {
            ReturnedCause::NotGiven | ReturnedCause::Given(_) => BuiltInCode::FailedOutcomeReturned,
            ReturnedCause::AboveStoredMaximum => BuiltInCode::ResultTooLarge,
        }
    }

    /// The encoded error data of the returned outcome: `None` when the client
    /// gave none, or when it is not stored.
    pub fn error_data(&self) -> Option<&[u8]> {
        match &self.cause {
            ReturnedCause::Given(json) => Some(json.get().as_bytes()),
            ReturnedCause::NotGiven | ReturnedCause::AboveStoredMaximum => None,
        }
    }

    /// The message of the failure: it names the call, the kind and the reason
    /// code, and it says when the cause was too large. Pure.
    pub fn message(&self) -> String {
        let returned = format!(
            "the code returned the failed outcome {} ({}) of the call {}",
            self.kind, self.reason_code, self.call
        );
        match &self.cause {
            ReturnedCause::NotGiven | ReturnedCause::Given(_) => returned,
            ReturnedCause::AboveStoredMaximum => {
                format!("{returned}; its data is above the stored value limit")
            }
        }
    }

    /// The error that ends a task attempt with this outcome. Pure.
    pub fn into_task_error(self) -> TaskError {
        let code = self.code();
        let message = self.message();
        let data = match self.cause {
            ReturnedCause::Given(json) => Some(json),
            ReturnedCause::NotGiven | ReturnedCause::AboveStoredMaximum => None,
        };
        let mut error = TaskError::from_built_in_code(code, message);
        error.data = data;
        error
    }

    /// The end of a durable body with this outcome. Pure.
    pub fn into_body_result(self) -> DurableBodyResult {
        let code = self.code();
        let message = self.message();
        DurableBodyResult::Failed {
            error_code: code.as_str().to_owned(),
            error_message: Some(message),
            error_data: match self.cause {
                ReturnedCause::Given(json) => Some(json.into_bytes()),
                ReturnedCause::NotGiven | ReturnedCause::AboveStoredMaximum => None,
            },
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

    fn outcome() -> UnhandledFailedOutcome {
        UnhandledFailedOutcome::new("run_step", "TransientError").expect("names")
    }

    #[test]
    fn the_message_names_the_call_and_the_outcome() {
        let message = outcome().message();
        assert!(message.contains("run_step"), "{message}");
        assert!(message.contains("TransientError"), "{message}");
    }

    #[test]
    fn an_attempt_ends_with_the_built_in_code_and_the_message() {
        let error = outcome().into_task_error();
        assert_eq!(
            error.built_in_code(),
            Some(BuiltInCode::UnhandledFailedOutcome)
        );
        assert_eq!(error.message, Some(outcome().message()));
    }

    #[test]
    fn a_durable_body_ends_failed_with_the_built_in_code_and_the_message() {
        assert_eq!(
            outcome().into_body_result(),
            DurableBodyResult::Failed {
                error_code: "UNHANDLED_FAILED_OUTCOME".to_owned(),
                error_message: Some(outcome().message()),
                error_data: None,
            }
        );
    }

    #[test]
    fn an_empty_or_a_long_name_is_refused() {
        assert_eq!(
            UnhandledFailedOutcome::new("", "X"),
            Err(UnhandledFailedOutcomeRefused::Empty {
                name: UnhandledFailedOutcomeName::Call
            })
        );
        let long = "x".repeat(DEFINITION_NAME_MAX_BYTES + 1);
        assert!(matches!(
            UnhandledFailedOutcome::new("run_step", &long),
            Err(UnhandledFailedOutcomeRefused::TooLong {
                name: UnhandledFailedOutcomeName::Outcome,
                ..
            })
        ));
    }

    /// The retry rule retries the code only when `retry_for` lists it.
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
            decide(r#""TEMP_ERR""#),
            RetryDecision::Terminal(RetryRejection::CodeNotListed)
        );
        assert!(matches!(
            decide(r#""UNHANDLED_FAILED_OUTCOME""#),
            RetryDecision::Retry { .. }
        ));
    }

    fn returned() -> ReturnedFailedOutcome {
        ReturnedFailedOutcome::new("run_step", "StepFailed", "CARD_DECLINED").expect("names")
    }

    #[test]
    fn a_returned_outcome_names_the_call_the_kind_and_the_reason_code() {
        let message = returned().message();
        for part in ["run_step", "StepFailed", "CARD_DECLINED"] {
            assert!(message.contains(part), "{message}");
        }
    }

    #[test]
    fn a_returned_outcome_ends_an_attempt_and_a_body_with_its_own_built_in_code() {
        assert_eq!(
            returned().into_task_error().built_in_code(),
            Some(BuiltInCode::FailedOutcomeReturned)
        );
        assert_eq!(
            returned().into_body_result(),
            DurableBodyResult::Failed {
                error_code: "FAILED_OUTCOME_RETURNED".to_owned(),
                error_message: Some(returned().message()),
                error_data: None,
            }
        );
        assert_eq!(
            BuiltInCode::from_str_code("FAILED_OUTCOME_RETURNED"),
            Some(BuiltInCode::FailedOutcomeReturned)
        );
    }

    #[test]
    fn a_returned_outcome_carries_its_encoded_error_data_into_a_task_error_and_a_body_result() {
        let data = br#"{"error_code":"ERR_A"}"#.to_vec();
        let returned = returned()
            .with_error_data(data.clone())
            .expect("valid strict JSON error data");
        let task_error = returned.clone().into_task_error();
        assert_eq!(
            task_error.data.as_ref().map(|text| text.get()),
            Some(r#"{"error_code":"ERR_A"}"#)
        );
        assert_eq!(
            returned.into_body_result(),
            DurableBodyResult::Failed {
                error_code: "FAILED_OUTCOME_RETURNED".to_owned(),
                error_message: Some(
                    ReturnedFailedOutcome::new("run_step", "StepFailed", "CARD_DECLINED")
                        .expect("names")
                        .message()
                ),
                error_data: Some(data),
            }
        );
    }

    #[test]
    fn invalid_error_data_is_refused_at_the_boundary() {
        assert!(matches!(
            returned().with_error_data(b"not json".to_vec()),
            Err(UnhandledFailedOutcomeRefused::ErrorDataNotJson { .. })
        ));
        assert!(matches!(
            returned().with_error_data(vec![0xff, 0xfe]),
            Err(UnhandledFailedOutcomeRefused::ErrorDataNotUtf8 { .. })
        ));
    }

    #[test]
    fn a_returned_outcome_whose_cause_is_above_the_maximum_ends_result_too_large_with_no_data() {
        let sent = returned()
            .with_error_data(vec![b'1'; STORED_VALUE_MAXIMUM + 1])
            .expect("a size is no refusal");
        for outcome in [sent, returned().with_cause_above_stored_maximum()] {
            let message = outcome.message();
            assert!(message.starts_with(&returned().message()), "{message}");
            assert!(
                message.contains("above the stored value limit"),
                "{message}"
            );
            let error = outcome.clone().into_task_error();
            assert_eq!(error.built_in_code(), Some(BuiltInCode::ResultTooLarge));
            assert_eq!(error.data, None);
            assert_eq!(
                outcome.into_body_result(),
                DurableBodyResult::Failed {
                    error_code: "RESULT_TOO_LARGE".to_owned(),
                    error_message: Some(message),
                    error_data: None,
                }
            );
        }
    }

    #[test]
    fn a_returned_outcome_with_an_empty_name_is_refused() {
        assert_eq!(
            ReturnedFailedOutcome::new("run_step", "StepFailed", ""),
            Err(UnhandledFailedOutcomeRefused::Empty {
                name: UnhandledFailedOutcomeName::Outcome
            })
        );
    }

    #[test]
    fn the_returned_code_is_retried_only_when_the_retry_policy_lists_it() {
        let error_code = returned()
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
            decide(r#""FAILED_OUTCOME_RETURNED""#),
            RetryDecision::Retry { .. }
        ));
    }

    /// Exact-count test: `with_error_data` keeps the parsed `JsonText`
    /// without copying the payload buffer, and `into_task_error` /
    /// `into_body_result` move it without re-parsing or re-copying.
    #[test]
    fn returned_failed_outcome_parses_once_and_moves_json_text_without_copy() {
        use perennial_core_model::model_test_support::allocator::{
            held_bytes_of_this_thread, peak_bytes_of_this_thread, start_peak_of_this_thread,
        };

        let payload = format!(r#"{{"detail":"{}"}}"#, "x".repeat(64 * 1024)).into_bytes();
        let expected_len = payload.len();
        let base_held = held_bytes_of_this_thread();
        start_peak_of_this_thread();
        let outcome = returned()
            .with_error_data(payload)
            .expect("valid strict JSON error data");
        let with_peak = peak_bytes_of_this_thread() - base_held;
        assert!(
            with_peak < 4096,
            "with_error_data must reuse the owned 64 KiB buffer via parse_owned, peak delta was {with_peak} bytes"
        );

        let base_held = held_bytes_of_this_thread();
        start_peak_of_this_thread();
        let task_error = outcome.into_task_error();
        let task_peak = peak_bytes_of_this_thread() - base_held;
        assert!(
            task_peak < 4096,
            "into_task_error must move the kept JsonText without copying 64 KiB, peak delta was {task_peak} bytes"
        );
        assert_eq!(
            task_error.data.as_ref().map(|t| t.get().len()),
            Some(expected_len)
        );

        let payload2 = format!(r#"{{"detail":"{}"}}"#, "y".repeat(64 * 1024)).into_bytes();
        let outcome2 = returned()
            .with_error_data(payload2)
            .expect("valid strict JSON error data");
        let base_held = held_bytes_of_this_thread();
        start_peak_of_this_thread();
        let body_result = outcome2.into_body_result();
        let body_peak = peak_bytes_of_this_thread() - base_held;
        assert!(
            body_peak < 4096,
            "into_body_result must unwrap unique JsonText without copying 64 KiB, peak delta was {body_peak} bytes"
        );
        assert!(matches!(
            body_result,
            DurableBodyResult::Failed {
                error_data: Some(ref bytes),
                ..
            } if bytes.len() == expected_len
        ));
    }
}
