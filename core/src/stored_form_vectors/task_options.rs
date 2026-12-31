//! The task options vectors (`task_options.json`) through the 0.9.0 core.
//!
//! Verifies `TaskOptions::stored_options_text`, `TaskOptions::stored_send_options_text`,
//! `prepare_enqueue_facts`, `stored_max_retries`, and `read_stored_options`.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::Value;

use super::vector_file;
use perennial_core_model::core::task::retry::{read_stored_options, stored_max_retries, RunPermit};
use perennial_core_model::core::task::{
    BackoffStrategy, BuiltInTaskCode, CustomCode, ExecutionMode, RetryPolicy, TaskErrorCode,
    TaskOptions,
};
use perennial_core_store::history::enqueue::prepare_enqueue_facts;

#[derive(Deserialize)]
struct TaskOptionsForm {
    vectors: Vec<OptionsVector>,
}

#[derive(Deserialize)]
struct OptionsVector {
    name: String,
    kind: String,
    options: Value,
    deadline: Option<String>,
    text: String,
}

fn form() -> TaskOptionsForm {
    serde_json::from_str(&vector_file("task_options.json")).expect("task_options.json parses")
}

fn whole_number(name: &str, value: &Value) -> Option<u32> {
    match value {
        Value::Null => None,
        given => Some(
            given
                .as_u64()
                .and_then(|number| u32::try_from(number).ok())
                .unwrap_or_else(|| panic!("{name}: {given} is not a u32")),
        ),
    }
}

fn execution(name: &str, options: &Value) -> ExecutionMode {
    match options["execution"].as_str() {
        Some("ISOLATED") => ExecutionMode::Isolated,
        Some("SHARED_ASYNC") => ExecutionMode::SharedAsync,
        Some("SHARED_THREAD") => ExecutionMode::SharedThread,
        other => panic!("{name}: execution {other:?}"),
    }
}

fn code(name: &str, text: &str) -> TaskErrorCode {
    match BuiltInTaskCode::parse(text) {
        Some(built_in) => TaskErrorCode::BuiltIn(built_in),
        None => TaskErrorCode::Custom(
            CustomCode::parse(text).unwrap_or_else(|refused| panic!("{name}: {refused}")),
        ),
    }
}

fn whole_u64(name: &str, value: &Value) -> Option<u64> {
    match value {
        Value::Null => None,
        given => Some(
            given
                .as_u64()
                .unwrap_or_else(|| panic!("{name}: {given} is not a u64")),
        ),
    }
}

fn whole_u8(name: &str, value: &Value) -> u8 {
    value
        .as_u64()
        .and_then(|number| u8::try_from(number).ok())
        .unwrap_or_else(|| panic!("{name}: {value} is not a u8"))
}

/// The core's `TaskOptions` of a vector's options.
fn core_options(vector: &OptionsVector) -> TaskOptions {
    let name = vector.name.as_str();
    let options = &vector.options;
    let policy = &options["retry_policy"];
    let (retry_policy, retry_for) = match policy {
        Value::Null => (None, None),
        given => {
            let backoff_strategy = match given["backoff_strategy"].as_str() {
                Some("fixed") => BackoffStrategy::Fixed,
                Some("exponential") => BackoffStrategy::Exponential,
                other => panic!("{name}: backoff_strategy {other:?}"),
            };
            let intervals_micros = given["intervals_micros"]
                .as_array()
                .unwrap_or_else(|| panic!("{name}: intervals_micros is a list"))
                .iter()
                .map(|interval| whole_u64(name, interval).expect("an interval"))
                .collect();
            let codes = given["retry_for"]
                .as_array()
                .unwrap_or_else(|| panic!("{name}: retry_for is a list"))
                .iter()
                .map(|entry| code(name, entry.as_str().expect("a code text")))
                .collect();
            (
                Some(RetryPolicy {
                    max_retries: whole_number(name, &given["max_retries"]).expect("max_retries"),
                    intervals_micros,
                    backoff_strategy,
                    jitter_percent: whole_u8(name, &given["jitter_percent"]),
                    max_delay_micros: whole_u64(name, &given["max_delay_micros"]),
                }),
                Some(codes),
            )
        }
    };
    TaskOptions {
        task_name: "stored_form_vector".to_owned(),
        queue: None,
        good_until: None,
        retry_for,
        retry_policy,
        timeout_micros: whole_u64(name, &options["timeout_micros"]),
        execution: execution(name, options),
        cancel_grace_micros: whole_u64(name, &options["cancel_grace_micros"]),
        output_limit: perennial_core_model::core::task::TaskOutputLimit::NotDeclared,
    }
}

fn deadline(vector: &OptionsVector) -> DateTime<Utc> {
    let text = vector
        .deadline
        .as_deref()
        .unwrap_or_else(|| panic!("{}: a deadline", vector.name));
    DateTime::parse_from_rfc3339(text)
        .unwrap_or_else(|error| panic!("{}: {error}", vector.name))
        .with_timezone(&Utc)
}

#[test]
fn each_task_and_send_options_set_encodes_to_its_text() {
    for vector in form().vectors {
        let name = vector.name.as_str();
        let options = core_options(&vector);
        let task_text = options.stored_options_text();
        match vector.kind.as_str() {
            "task" => assert_eq!(task_text, vector.text, "{name}"),
            "send" | "node" => assert_eq!(
                options.stored_send_options_text(deadline(&vector)),
                vector.text,
                "{name}"
            ),
            other => panic!("{name}: unknown kind {other}"),
        }
    }
}

#[test]
fn each_text_reads_back_at_enqueue_and_dispatch() {
    for vector in form().vectors {
        let name = vector.name.as_str();
        let expected = core_options(&vector);
        let facts = prepare_enqueue_facts(
            "stored_form_vector",
            "default",
            100,
            "{}",
            None,
            None,
            Some(vector.text.as_str()),
            None,
            false,
            None,
        )
        .unwrap_or_else(|refused| panic!("{name}: the send refused the options: {refused}"));
        assert_eq!(facts.execution, expected.execution, "{name}");
        let max_retries = expected.retry_policy.as_ref().map_or(0, |policy| {
            i32::try_from(policy.max_retries).expect("at most 20")
        });
        assert_eq!(
            stored_max_retries(Some(vector.text.as_str())).expect("readable options"),
            max_retries,
            "{name}"
        );
        let permit = read_stored_options(Some(vector.text.as_str())).run_permit();
        match expected.timeout_micros {
            None => assert!(
                matches!(permit, RunPermit::RunWithoutTimeout),
                "{name}: {permit:?}"
            ),
            Some(timeout) => assert!(
                matches!(permit, RunPermit::RunWithTimeout(limit) if limit == Duration::from_micros(timeout)),
                "{name}: {permit:?}"
            ),
        }
    }
}
