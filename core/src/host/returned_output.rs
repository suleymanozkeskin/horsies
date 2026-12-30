//! The output that a body of another language returned, judged where its bytes enter the core.
//!
//! An output is a user value ([`TextRule::UserValue`]): strict JSON of at most
//! [`MAX_VALUE_JSON_DEPTH`](crate::values::MAX_VALUE_JSON_DEPTH) levels, with no key that only the engine writes. Every
//! client's output has the same judge: here for a workflow and for a database step, and in
//! [`ResultBlocks::check_output`](perennial_core_model::core::task::ResultBlocks::check_output) for a task and for an inline step. The
//! Rust client writes its outputs with the writer of the core, which keeps the rule.

use crate::durable::{DatabaseStepBodyError, DurableBodyResult};
use crate::host::body_end::HostBodyEnd;
use perennial_core_model::catalog::{BuiltInCode, QuarantineReason};
use perennial_core_model::core::codec::{check_json_bytes_with, TextRule};
use perennial_core_model::core::task::result_blocks::OutputFault;
use perennial_core_model::core::task::unstorable_result::StorageRefusedBy;
use perennial_core_model::refusal::BoundedText;
use perennial_core_store::workflow_engine::quarantine::ReturnFault;

/// The code of the end of a task run or a step whose output has the fault `fault`. Pure.
pub(crate) const fn code_of_fault(fault: OutputFault) -> BuiltInCode {
    match fault {
        OutputFault::NotJson => BuiltInCode::ReturnTextNotJson,
        OutputFault::BreaksAValueRule => BuiltInCode::ReturnValueNotStorable,
    }
}

/// The text of the refusal `refused` of an output with the fault `fault`. Pure.
pub(crate) fn output_refused_message(
    fault: OutputFault,
    refused: &impl std::fmt::Display,
) -> String {
    match fault {
        OutputFault::NotJson => StorageRefusedBy::JsonCheck.message(refused),
        OutputFault::BreaksAValueRule => format!("the returned output is refused: {refused}"),
    }
}

/// The end of a durable body that returned the output `output`. An output that is no user value quarantines the run, which
/// keeps its recorded steps, so a corrected build completes it after an unblock. The reason is
/// `RETURN_VALUE_NOT_STORABLE` for JSON that breaks a rule of a stored value, and `RETURN_TEXT_NOT_JSON` for a text
/// that is no JSON. Reads the output once. Pure.
pub fn returned_workflow_output(output: Vec<u8>) -> HostBodyEnd {
    match check_json_bytes_with(&output, TextRule::UserValue) {
        Ok(()) => HostBodyEnd::Returned(DurableBodyResult::Completed(output)),
        Err(refused) => {
            let fault = OutputFault::of_text(&refused);
            HostBodyEnd::ReturnRefused {
                fault: match fault {
                    OutputFault::NotJson => ReturnFault::TextNotJson,
                    OutputFault::BreaksAValueRule => ReturnFault::ValueNotStorable,
                },
                message: BoundedText::new(&output_refused_message(fault, &refused)),
            }
        }
    }
}

/// The end of a durable body whose return its client refused with the text `code` of the reason. A client names one of
/// the four reasons that a client can find in a bad return; another text is a defect of the client, and ends the body as an error of its code.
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
        (
            QuarantineReason::ResultDoesNotReadBack,
            ReturnFault::ReadsBackAsAnother,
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
/// Errors: the failure of the step with the code of [`code_of_fault`] for an output that is no user value. Reads the
/// output once. Pure.
pub fn returned_step_output(output: Vec<u8>) -> Result<Vec<u8>, DatabaseStepBodyError> {
    match check_json_bytes_with(&output, TextRule::UserValue) {
        Ok(()) => Ok(output),
        Err(refused) => {
            let fault = OutputFault::of_text(&refused);
            Err(DatabaseStepBodyError::Declared {
                error_code: code_of_fault(fault).as_str().to_owned(),
                error_message: Some(output_refused_message(fault, &refused)),
                error_data: None,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::core::codec::user_value::MAX_VALUE_JSON_DEPTH;

    fn nested(levels: usize) -> Vec<u8> {
        format!("{}{}", "[".repeat(levels), "]".repeat(levels)).into_bytes()
    }

    #[test]
    fn a_client_names_one_of_the_four_reasons_of_a_bad_return() {
        for (code, expected) in [
            ("RETURN_TYPE_MISMATCH", ReturnFault::TypeMismatch),
            ("RETURN_NOT_A_TASK_RESULT", ReturnFault::NotAResult),
            ("RETURN_VALUE_NOT_STORABLE", ReturnFault::ValueNotStorable),
            ("RESULT_DOES_NOT_READ_BACK", ReturnFault::ReadsBackAsAnother),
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

    /// The fault of the text decides the code, and it is the same for a step and for a workflow.
    #[test]
    fn an_output_that_is_refused_names_where_its_fault_is() {
        let not_json = ("RETURN_TEXT_NOT_JSON", ReturnFault::TextNotJson);
        let value = ("RETURN_VALUE_NOT_STORABLE", ReturnFault::ValueNotStorable);
        for (output, (code, expected)) in [
            (Vec::new(), not_json),
            (b"{not json".to_vec(), not_json),
            (b"\"\xff\"".to_vec(), not_json),
            (b"NaN".to_vec(), value),
            (b"1e999".to_vec(), value),
            (b"9".repeat(4_301), value),
            (br#""\ud800""#.to_vec(), value),
            (br#"{"a":1,"a":2}"#.to_vec(), value),
            (br#"{"__h_task_result__":true}"#.to_vec(), value),
            (nested(MAX_VALUE_JSON_DEPTH + 1), value),
        ] {
            let text = String::from_utf8_lossy(&output).into_owned();
            match returned_workflow_output(output.clone()) {
                HostBodyEnd::ReturnRefused { fault, .. } => assert_eq!(fault, expected, "{text}"),
                other @ (HostBodyEnd::Returned(_)
                | HostBodyEnd::Suspended
                | HostBodyEnd::Raised { .. }
                | HostBodyEnd::RecordUnreadable { .. }) => panic!("{text}: {other:?}"),
            }
            match returned_step_output(output) {
                Err(DatabaseStepBodyError::Declared { error_code, .. }) => {
                    assert_eq!(error_code, code, "{text}");
                }
                other => panic!("{text}: {other:?}"),
            }
        }
    }
}
