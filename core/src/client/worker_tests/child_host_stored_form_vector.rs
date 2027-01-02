//! The result envelope vectors (`tests/fixtures/stored_forms/result_envelope.json`)
//! through the child host's envelope writer (`run::result_end`): the text of
//! a task body's ok value goes in the `ok` slot as it is, and a task error
//! is written through the codec (`error_envelope`). The error data vectors
//! of the refusals of stored options (`error_data.json`) through
//! `run::refusal_end`.

use crate::stored_form_vectors::error_data::{vector, ErrorVector};
use crate::stored_form_vectors::result_envelope::form;
use crate::stored_form_vectors::task_error_of;
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::codec::user_value::{
    MAX_STORED_INPUT_VALUE_DEPTH, MAX_VALUE_JSON_DEPTH,
};
use perennial_core_model::core::reported_work::RssReading;
use perennial_core_model::core::task::error::{OperationalCode, TaskError};
use perennial_core_model::core::task::fn_trait::RawTaskResult;
use perennial_core_model::core::task::result::{read_task_result_text, TaskResultText};
use perennial_core_model::core::task::{
    result_over_bound_envelope_text, RefusedOutcome, ResultBlocks,
};
use perennial_core_model::events::AttemptStart;
use perennial_core_worker::worker::executor::child_host::run::{
    build_task_input, error_end_under, refusal_end, result_end,
};
use perennial_core_worker::worker::executor::protocol::{
    encode_child_frame, ChildFrame, NoLeftWork, RefusalReason, ReportedResult, ResultFrame, RunEnd,
    StoredOptionsRefusal,
};
use uuid::Uuid;

#[test]
fn the_child_host_writes_each_envelope_text() {
    for vector in form().vectors {
        let name = vector.name.as_str();
        let body_result = match &vector.err {
            Some(notation) => RawTaskResult::Err(task_error_of(name, notation, None)),
            None => match read_task_result_text(&vector.text) {
                Ok(TaskResultText::Ok(raw)) => {
                    RawTaskResult::Ok(ResultBlocks::from_vec(raw.as_bytes().to_vec()))
                }
                other => panic!("{name}: Python's ok envelope does not read: {other:?}"),
            },
        };
        match result_end("app.tasks.work", body_result) {
            RunEnd::Result(envelope) => {
                assert_eq!(envelope.to_envelope_text(), vector.text, "{name}");
            }
            other => panic!("{name}: the child host ended with {other:?}"),
        }
    }
}

/// The result frame of an isolated run that ends with `end`.
fn result_frame(end: RunEnd) -> ChildFrame {
    ChildFrame::Result(ResultFrame {
        task_id: Uuid::nil(),
        end,
        started_at: AttemptStart::NotReported,
        rss: RssReading::Unreadable,
        task_loop: NoLeftWork::NoTaskLoop,
        child: ChildAfterFrame::ServesOn,
    })
}

/// The bytes of the frame of `end`: as `to_bytes` joins them, and as the
/// vectored write of the frame writer gives them to a socket.
fn frame_bytes_of(end: RunEnd) -> (Vec<u8>, Vec<u8>) {
    let frame = result_frame(end);
    let encoded = encode_child_frame(&frame).expect("the frame of a vector is below the bound");
    let mut written = Vec::new();
    encoded
        .write_to(&mut written)
        .expect("a vector takes every byte");
    (encoded.to_bytes(), written)
}

/// The frame that carries the blocks of `result_end` has the bytes of the
/// frame that carries the stored text of the vector as one string, and its
/// vectored write gives the same bytes.
#[test]
fn the_frame_bytes_from_blocks_equal_the_bytes_from_the_stored_text() {
    for vector in form().vectors {
        let name = vector.name.as_str();
        let body_result = match &vector.err {
            Some(notation) => RawTaskResult::Err(task_error_of(name, notation, None)),
            None => match read_task_result_text(&vector.text) {
                Ok(TaskResultText::Ok(raw)) => {
                    RawTaskResult::Ok(ResultBlocks::from_vec(raw.as_bytes().to_vec()))
                }
                other => panic!("{name}: Python's ok envelope does not read: {other:?}"),
            },
        };
        let (from_blocks, written_from_blocks) =
            frame_bytes_of(result_end("app.tasks.work", body_result));
        let (from_text, written_from_text) = frame_bytes_of(RunEnd::Result(
            ReportedResult::of_envelope_text(&vector.text),
        ));

        assert_eq!(from_blocks, from_text, "{name}");
        assert_eq!(written_from_blocks, from_text, "{name}");
        assert_eq!(written_from_text, from_text, "{name}");
    }
}

/// The text input `key` of `vector`.
fn input_text<'a>(vector: &'a ErrorVector, key: &str) -> &'a str {
    vector.inputs[key]
        .as_str()
        .unwrap_or_else(|| panic!("{}: no text input {key}", vector.name))
}

/// The refusal of the inputs of `vector`: its variant name and its reason.
fn refusal_of(vector: &ErrorVector) -> StoredOptionsRefusal {
    let reason = RefusalReason::cut(input_text(vector, "reason"));
    match input_text(vector, "refusal") {
        "OptionsUnreadable" => StoredOptionsRefusal::OptionsUnreadable(reason),
        "TimeoutValueInvalid" => StoredOptionsRefusal::TimeoutValueInvalid(reason),
        "CancelGraceInvalid" => StoredOptionsRefusal::CancelGraceInvalid(reason),
        other => panic!("{}: unknown refusal {other}", vector.name),
    }
}

/// Each refusal of stored options fails the task with Python's text: the
/// reason as the message, and `data` with the task name, the stored field
/// and, for a timeout or a grace, its bounds.
#[test]
fn the_child_host_writes_python_s_text_for_each_stored_options_refusal() {
    for name in [
        "task_run_record_unreadable_stored_options_unreadable",
        "task_run_record_unreadable_stored_timeout_invalid",
        "task_run_record_unreadable_stored_cancel_grace_invalid",
    ] {
        let vector = vector(name);
        let end = refusal_end(input_text(&vector, "task_name"), &refusal_of(&vector));
        match end {
            RunEnd::Result(envelope) => {
                assert_eq!(envelope.to_envelope_text(), vector.text, "{name}");
            }
            other => panic!("{name}: the child host ended with {other:?}"),
        }
    }
}

/// The text of a result above the bound of a result is the vector's text
/// from the writers that this test reaches: `result_over_bound_envelope_text`,
/// which a client that frames its own result calls, `result_end` for the
/// over-bound outcome of a body (a value), and `error_end_under` for an error
/// envelope above its bound. Every path to the error calls
/// `result_over_bound_error`.
#[test]
fn every_writer_of_the_over_bound_error_writes_the_vector_text() {
    let value_vector = vector("result_too_large_result_over_bound");
    let task_name = input_text(&value_vector, "task_name");
    assert_eq!(
        input_text(&value_vector, "refused_outcome"),
        "value",
        "the vector names a refused value"
    );
    assert_eq!(
        result_over_bound_envelope_text(task_name, &RefusedOutcome::Value),
        value_vector.text
    );
    let over = ResultBlocks::with_bound(4).append(b"12345").unwrap_err();
    match result_end(task_name, RawTaskResult::OverBound(over)) {
        RunEnd::Result(envelope) => assert_eq!(envelope.to_envelope_text(), value_vector.text),
        other => panic!("the child host ended with {other:?}"),
    }

    let error_vector = vector("result_too_large_error_over_bound");
    let code = input_text(&error_vector, "refused_error_code");
    assert_eq!(
        input_text(&error_vector, "refused_outcome"),
        "error",
        "the vector names a refused error"
    );
    let refused = RefusedOutcome::Error {
        code: code.to_owned(),
    };
    assert_eq!(
        result_over_bound_envelope_text(task_name, &refused),
        error_vector.text
    );
    let refused_error = TaskError::built_in(OperationalCode::UnhandledException, "x".repeat(64));
    match error_end_under(task_name, refused_error, 16) {
        RunEnd::Result(envelope) => assert_eq!(envelope.to_envelope_text(), error_vector.text),
        other => panic!("the child host ended with {other:?}"),
    }
}

/// The texts of `task_input.json`: the ones the child host passes to a task
/// body, and the ones it refuses.
#[derive(serde::Deserialize)]
struct TaskInputTexts {
    vectors: Vec<NamedText>,
    refused_texts: Vec<NamedText>,
}

#[derive(serde::Deserialize)]
struct NamedText {
    name: String,
    text: String,
}

fn task_input_texts() -> TaskInputTexts {
    serde_json::from_str(&crate::stored_form_vectors::vector_file("task_input.json"))
        .expect("task_input.json parses")
}

/// A stored input text that the read rule accepts reaches the task body as
/// the bytes it was stored with.
#[test]
fn the_child_host_passes_each_stored_input_text_byte_for_byte() {
    for vector in task_input_texts().vectors {
        let passed = build_task_input(vector.text.clone()).unwrap_or_else(|refused| {
            panic!("{}: the child host refused: {refused:?}", vector.name)
        });
        assert_eq!(passed, vector.text.as_bytes(), "{}", vector.name);
    }
}

/// The outcome of a graph node holds a user value of the most levels inside an
/// object of the engine. An input value past the levels of both is refused, and
/// so is a key of the engine inside the outcome.
#[test]
fn an_input_value_has_room_for_the_object_of_a_node_outcome() {
    let outcome_of = |value: &str| format!(r#"{{"outcome":{{"kind":"ok","value":{value}}}}}"#);
    let lists = |levels: usize| format!("{}{}", "[".repeat(levels), "]".repeat(levels));

    let of_the_most_levels = outcome_of(&lists(MAX_VALUE_JSON_DEPTH));
    assert_eq!(
        build_task_input(of_the_most_levels.clone()).expect("the outcome of a user value passes"),
        of_the_most_levels.as_bytes()
    );

    // The outcome object is one of the levels of the input value.
    let at_the_bound = outcome_of(&lists(MAX_STORED_INPUT_VALUE_DEPTH - 1));
    assert!(build_task_input(at_the_bound).is_ok());
    let refused = [
        outcome_of(&lists(MAX_STORED_INPUT_VALUE_DEPTH)),
        outcome_of(r#"{"__h_x":1}"#),
    ];
    for text in refused {
        let error = build_task_input(text).expect_err("the input value is refused");
        assert_eq!(error.error_code.to_string(), "STORED_INPUT_UNREADABLE");
    }
}

/// The input that the body gets is the buffer of the frame: the check copies no
/// byte of it.
#[test]
fn a_checked_input_keeps_its_buffer() {
    let text = r#"{"order":{"lines":[1,2,3]},"note":"é"}"#.to_owned();
    let place = text.as_ptr();

    let passed = build_task_input(text).expect("a user value passes");

    assert_eq!(passed.as_ptr(), place);
}

/// A stored input text that the read rule refuses ends the attempt with
/// `STORED_INPUT_UNREADABLE` before the body runs.
#[test]
fn the_child_host_refuses_each_refused_input_text_as_an_unreadable_input() {
    let refused_texts = task_input_texts().refused_texts;
    assert!(!refused_texts.is_empty());
    for refused in refused_texts {
        let error = build_task_input(refused.text)
            .expect_err(&format!("{}: the child host passed the text", refused.name));
        assert_eq!(
            error.error_code.to_string(),
            "STORED_INPUT_UNREADABLE",
            "{}",
            refused.name
        );
    }
}
