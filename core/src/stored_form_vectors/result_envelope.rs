//! The result envelope vectors (`result_envelope.json`) through the core.
//!
//! Verifies every golden envelope text through `read_task_result_text` and
//! `task_result_from_json_str`, every error encoding through
//! `task_result_to_json_string`, and every refused text.

use serde::Deserialize;
use serde_json::Value;

use super::{task_error_of, vector_file};
use perennial_core_model::core::codec::{task_result_from_json_str, task_result_to_json_string};
use perennial_core_model::core::task::result::{read_task_result_text, TaskResultText};
use perennial_core_model::core::TaskResult;

#[derive(Deserialize)]
pub(crate) struct ResultEnvelopeForm {
    pub(crate) vectors: Vec<ResultVector>,
    returned_outputs: Vec<ReturnedOutput>,
    refused_texts: Vec<RefusedText>,
}

#[derive(Deserialize)]
pub(crate) struct ResultVector {
    pub(crate) name: String,
    pub(crate) err: Option<Value>,
    pub(crate) stored_data: Option<Value>,
    pub(crate) text: String,
}

#[derive(Deserialize)]
struct RefusedText {
    name: String,
    text: String,
    refusal: String,
}

/// The text of an output that a body returned, and what the core does with it.
#[derive(Deserialize)]
struct ReturnedOutput {
    name: String,
    text: String,
    judged: Judged,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Judged {
    Stored,
    Refused,
}

impl Judged {
    fn of<T, E>(verdict: &Result<T, E>) -> Self {
        match verdict {
            Ok(_) => Self::Stored,
            Err(_) => Self::Refused,
        }
    }
}

pub(crate) fn form() -> ResultEnvelopeForm {
    serde_json::from_str(&vector_file("result_envelope.json")).expect("result_envelope.json parses")
}

#[test]
fn each_error_encodes_to_its_text() {
    for vector in form().vectors {
        let Some(notation) = &vector.err else {
            continue;
        };
        let error = task_error_of(&vector.name, notation, None);
        let written = task_result_to_json_string(&TaskResult::<Value>::Err(error))
            .unwrap_or_else(|error| panic!("{}: {error}", vector.name));
        assert_eq!(written, vector.text, "{}", vector.name);
    }
}

#[test]
fn each_text_reads_back_to_its_slot() {
    for vector in form().vectors {
        let name = vector.name.as_str();
        let read = read_task_result_text(&vector.text)
            .unwrap_or_else(|refused| panic!("{name}: the core refused Python's text: {refused}"));
        match (read, &vector.err) {
            (TaskResultText::Ok(raw), None) => {
                let expected = vector
                    .text
                    .strip_prefix(r#"{"__h_task_result__":true,"ok":"#)
                    .and_then(|rest| rest.strip_suffix(r#","err":null}"#))
                    .unwrap_or_else(|| panic!("{name}: Python's ok envelope has another layout"));
                assert_eq!(raw, expected, "{name}");
            }
            (TaskResultText::Err(error), Some(notation)) => assert_eq!(
                error,
                task_error_of(name, notation, vector.stored_data.as_ref()),
                "{name}"
            ),
            (TaskResultText::Ok(_), Some(_)) => panic!("{name}: read a value for an error"),
            (TaskResultText::Err(error), None) => panic!("{name}: read an error: {error}"),
        }
    }
}

#[test]
fn each_error_text_reads_back_through_the_typed_read() {
    for vector in form().vectors {
        let Some(notation) = &vector.err else {
            continue;
        };
        match task_result_from_json_str::<Value>(&vector.text) {
            Ok(TaskResult::Err(error)) => assert_eq!(
                error,
                task_error_of(&vector.name, notation, vector.stored_data.as_ref()),
                "{}",
                vector.name
            ),
            Ok(TaskResult::Ok(_)) => panic!("{}: read a value for an error", vector.name),
            Err(error) => panic!("{}: refused: {error}", vector.name),
        }
    }
}

#[test]
fn each_refused_text_is_refused_by_the_reads() {
    for refused in form().refused_texts {
        let name = refused.name.as_str();
        assert!(
            task_result_from_json_str::<i64>(&refused.text).is_err(),
            "{name}: the typed read took it"
        );
        let shape_read = read_task_result_text(&refused.text);
        match refused.refusal.as_str() {
            "envelope" => assert!(shape_read.is_err(), "{name}: the envelope read took it"),
            "ok value" => assert!(
                matches!(shape_read, Ok(TaskResultText::Ok(_))),
                "{name}: the envelope read keeps the ok slot as text"
            ),
            other => panic!("{name}: unknown refusal {other}"),
        }
    }
}

/// A task, an inline step, a database step and a workflow have one judge of their outputs, whatever client wrote them.
#[test]
fn each_returned_output_is_judged_the_same_for_every_kind_of_body() {
    use perennial_core_durable::host::{
        returned_step_output, returned_workflow_output, HostBodyEnd,
    };
    use perennial_core_model::core::task::ResultBlocks;

    for output in form().returned_outputs {
        let name = output.name.as_str();
        let bytes = || output.text.clone().into_bytes();
        let task = ResultBlocks::from_vec(bytes()).check_output();
        assert_eq!(Judged::of(&task), output.judged, "{name}: {task:?}");
        let mut in_blocks = ResultBlocks::new();
        for part in output.text.as_bytes().chunks(7) {
            in_blocks.append(part).expect("under the bound");
        }
        assert_eq!(
            Judged::of(&in_blocks.check_output()),
            output.judged,
            "{name}"
        );
        assert_eq!(
            Judged::of(&returned_step_output(bytes())),
            output.judged,
            "{name}"
        );
        let workflow = match returned_workflow_output(bytes()) {
            HostBodyEnd::Returned(_) => Judged::Stored,
            HostBodyEnd::ReturnRefused { .. } => Judged::Refused,
            other => panic!("{name}: {other:?}"),
        };
        assert_eq!(workflow, output.judged, "{name}");
    }
}
