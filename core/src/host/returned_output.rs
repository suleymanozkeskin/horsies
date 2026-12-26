//! The output that a body of another language returned, judged where its bytes enter the core.
//!
//! An output is a user value ([`TextRule::UserValue`]): strict JSON of at most
//! [`MAX_VALUE_JSON_DEPTH`](crate::values::MAX_VALUE_JSON_DEPTH) levels, with no key that only the engine writes. Every
//! client's output has the same judge: here for a workflow and for a database step, and in
//! [`ResultBlocks::check_output`](crate::core::task::ResultBlocks::check_output) for a task and for an inline step. The
//! Rust client writes its outputs with the writer of the core, which keeps the rule.

use crate::catalog::{BuiltInCode, QuarantineReason};
use crate::core::codec::{check_json_bytes_with, TextRule};
use crate::host::body_end::HostBodyEnd;
use crate::refusal::BoundedText;
use crate::workflow_engine::durable::{DatabaseStepBodyError, DurableBodyResult};
use crate::workflow_engine::quarantine::ReturnFault;

/// The text of the refusal of an output.
pub(crate) fn output_refused_message(refused: &impl std::fmt::Display) -> String {
    format!("the returned output is refused: {refused}")
}

/// The end of a durable body that returned the output `output`. An output that is no user value is a fault of the
/// workflow code: the run is quarantined with `RETURN_VALUE_NOT_STORABLE` and keeps its recorded steps, so a corrected
/// build completes it after an unblock. Reads the output once. Pure.
pub fn returned_workflow_output(output: Vec<u8>) -> HostBodyEnd {
    match check_json_bytes_with(&output, TextRule::UserValue) {
        Ok(()) => HostBodyEnd::Returned(DurableBodyResult::Completed(output)),
        Err(refused) => HostBodyEnd::ReturnRefused {
            fault: ReturnFault::ValueNotStorable,
            message: BoundedText::new(&output_refused_message(&refused)),
        },
    }
}

/// The end of a durable body whose return its client refused with the text `code` of the reason. A client names one of
/// the three reasons of a bad return; another text is a defect of the client, and ends the body as an error of its code.
/// Pure.
pub fn refused_return(code: &str, message: &str) -> HostBodyEnd {
    let fault = [
        (
            QuarantineReason::ReturnTypeMismatch,
            ReturnFault::TypeMismatch,
        ),
        (
            QuarantineReason::ReturnNotATaskResult,
            ReturnFault::NotAResult,
        ),
        (
            QuarantineReason::ReturnValueNotStorable,
            ReturnFault::ValueNotStorable,
        ),
    ]
    .into_iter()
    .find(|(reason, _)| reason.as_str() == code);
    match fault {
        Some((_, fault)) => HostBodyEnd::ReturnRefused {
            fault,
            message: BoundedText::new(message),
        },
        None => HostBodyEnd::Raised {
            error_type: BoundedText::new("ValueError"),
            message: BoundedText::new(&format!("{code} is no reason of a bad return: {message}")),
        },
    }
}

/// The output `output` that the body of a database step returned.
///
/// Errors: the failure of the step with `RETURN_VALUE_NOT_STORABLE` for an output that is no user value. Reads the
/// output once. Pure.
pub fn returned_step_output(output: Vec<u8>) -> Result<Vec<u8>, DatabaseStepBodyError> {
    match check_json_bytes_with(&output, TextRule::UserValue) {
        Ok(()) => Ok(output),
        Err(refused) => Err(DatabaseStepBodyError::Declared {
            error_code: BuiltInCode::ReturnValueNotStorable.as_str().to_owned(),
            error_message: Some(output_refused_message(&refused)),
            error_data: None,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::values::MAX_VALUE_JSON_DEPTH;

    fn nested(levels: usize) -> Vec<u8> {
        format!("{}{}", "[".repeat(levels), "]".repeat(levels)).into_bytes()
    }

    #[test]
    fn a_client_names_one_of_the_three_reasons_of_a_bad_return() {
        for (code, expected) in [
            ("RETURN_TYPE_MISMATCH", ReturnFault::TypeMismatch),
            ("RETURN_NOT_A_TASK_RESULT", ReturnFault::NotAResult),
            ("RETURN_VALUE_NOT_STORABLE", ReturnFault::ValueNotStorable),
        ] {
            assert!(matches!(
                refused_return(code, "why"),
                HostBodyEnd::ReturnRefused { fault, .. } if fault == expected
            ));
        }
        assert!(matches!(
            refused_return("JOURNAL_MISMATCH", "why"),
            HostBodyEnd::Raised { .. }
        ));
    }

    #[test]
    fn an_output_within_the_rules_of_a_user_value_is_the_output() {
        let output = nested(MAX_VALUE_JSON_DEPTH);
        assert_eq!(
            returned_workflow_output(output.clone()),
            HostBodyEnd::Returned(DurableBodyResult::Completed(output.clone()))
        );
        assert_eq!(returned_step_output(output.clone()).ok(), Some(output));
    }

    #[test]
    fn an_output_that_is_no_user_value_quarantines_the_run_or_fails_the_step() {
        let refused_outputs = [
            nested(MAX_VALUE_JSON_DEPTH + 1),
            br#"{"__h_task_result__":true}"#.to_vec(),
            b"NaN".to_vec(),
            Vec::new(),
        ];
        for output in refused_outputs {
            let end = returned_workflow_output(output.clone());
            assert!(matches!(end, HostBodyEnd::ReturnRefused { .. }), "{end:?}");
            let Err(DatabaseStepBodyError::Declared { error_code, .. }) =
                returned_step_output(output)
            else {
                panic!("the step did not fail");
            };
            assert_eq!(error_code, "RETURN_VALUE_NOT_STORABLE");
        }
    }
}
