//! The end of a durable body whose value is above the most that Perennial
//! stores, so that its client does not send it.
//!
//! A client that writes the value stops at
//! [`STORED_VALUE_MAXIMUM`](crate::core::defaults::STORED_VALUE_MAXIMUM) bytes
//! and names which value it was. The core builds the end: the run ends failed
//! with [`BuiltInCode::ResultTooLarge`], as it does for a value that the client
//! sent and that is above the stored value limit of the run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::catalog::BuiltInCode;
use crate::workflow_engine::durable::frontier::RESULT_TOO_LARGE_MESSAGE;
use crate::workflow_engine::durable::DurableBodyResult;

/// Which value of the end of a durable body is above the stored maximum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndAboveStoredMaximum {
    /// The output that the body returned.
    Output,
    /// The data of the declared error `error_code` that the body returned.
    ErrorData { error_code: String },
}

impl EndAboveStoredMaximum {
    /// The message of the failure. For error data it names the error, whose
    /// data is not stored. Pure.
    pub fn message(&self) -> String {
        match self {
            Self::Output => RESULT_TOO_LARGE_MESSAGE.to_owned(),
            Self::ErrorData { error_code } => {
                format!("the data of the error {error_code} is above the stored value limit")
            }
        }
    }

    /// The end of a durable body with this value: the run ends failed with the
    /// built-in code, and nothing of the value is stored. Pure.
    pub fn into_body_result(self) -> DurableBodyResult {
        DurableBodyResult::Failed {
            error_code: BuiltInCode::ResultTooLarge.as_str().to_owned(),
            error_message: Some(self.message()),
            error_data: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failed_with(message: &str) -> DurableBodyResult {
        DurableBodyResult::Failed {
            error_code: "RESULT_TOO_LARGE".to_owned(),
            error_message: Some(message.to_owned()),
            error_data: None,
        }
    }

    #[test]
    fn an_output_above_the_maximum_ends_the_run_as_an_output_above_the_limit_does() {
        assert_eq!(
            EndAboveStoredMaximum::Output.into_body_result(),
            failed_with(RESULT_TOO_LARGE_MESSAGE)
        );
    }

    #[test]
    fn error_data_above_the_maximum_ends_the_run_with_the_name_of_the_error() {
        let end = EndAboveStoredMaximum::ErrorData {
            error_code: "OUT_OF_STOCK".to_owned(),
        };
        assert_eq!(
            end.into_body_result(),
            failed_with("the data of the error OUT_OF_STOCK is above the stored value limit")
        );
    }
}
