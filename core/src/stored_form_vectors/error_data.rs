//! The error data vectors (`error_data.json`) through the core: each library
//! error encoded as an envelope (`task_result_to_json_string`) or as an error
//! object (`to_json_string`), and decoded back through strict JSON reads.

use serde::Deserialize;
use serde_json::Value;

use super::{task_error_of, vector_file};
use perennial_core_model::core::codec::{
    from_json_str, task_result_from_json_str, task_result_to_json_string, to_json_string,
};
use perennial_core_model::core::{TaskError, TaskResult};

#[derive(Deserialize)]
pub(crate) struct ErrorDataForm {
    pub(crate) vectors: Vec<ErrorVector>,
}

#[derive(Deserialize)]
pub(crate) struct ErrorVector {
    pub(crate) name: String,
    pub(crate) stored_as: String,
    pub(crate) error: Value,
    pub(crate) text: String,
    #[serde(default)]
    pub(crate) inputs: Value,
}

pub(crate) fn form() -> ErrorDataForm {
    serde_json::from_str(&vector_file("error_data.json")).expect("error_data.json parses")
}

pub(crate) fn vector(name: &str) -> ErrorVector {
    form()
        .vectors
        .into_iter()
        .find(|vector| vector.name == name)
        .unwrap_or_else(|| panic!("error_data.json has no vector {name}"))
}

fn stored_text(vector: &ErrorVector, error: TaskError) -> String {
    let written = match vector.stored_as.as_str() {
        "envelope" => task_result_to_json_string(&TaskResult::<Value>::Err(error)),
        "error" => to_json_string(&error),
        other => panic!("{}: unknown stored form {other}", vector.name),
    };
    written.unwrap_or_else(|error| panic!("{}: {error}", vector.name))
}

#[test]
fn each_error_encodes_to_its_text() {
    for vector in form().vectors {
        let error = task_error_of(&vector.name, &vector.error, None);
        assert_eq!(stored_text(&vector, error), vector.text, "{}", vector.name);
    }
}

#[test]
fn each_text_reads_back_to_its_error() {
    for vector in form().vectors {
        let name = vector.name.as_str();
        let expected = task_error_of(name, &vector.error, None);
        let read = match vector.stored_as.as_str() {
            "envelope" => match task_result_from_json_str::<Value>(&vector.text) {
                Ok(TaskResult::Err(error)) => error,
                Ok(TaskResult::Ok(_)) => panic!("{name}: read a value"),
                Err(error) => panic!("{name}: refused: {error}"),
            },
            "error" => from_json_str::<TaskError>(&vector.text)
                .unwrap_or_else(|error| panic!("{name}: refused: {error}")),
            other => panic!("{name}: unknown stored form {other}"),
        };
        assert_eq!(read, expected, "{name}");
    }
}
