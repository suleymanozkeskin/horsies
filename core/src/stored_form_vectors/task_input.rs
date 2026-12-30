//! The task input vectors (`task_input.json`) through the 0.9.0 core.
//!
//! Validates every golden input text against the strict JSON read rule
//! (`prepare_enqueue_facts` and `check_json_text`) and verifies that 0.9.0
//! `prepare_task_send` preserves plain canonical bytes byte-for-byte inside
//! the `0x00` plain codec frame with deterministic pre-codec digests.

use serde::Deserialize;

use super::{refusal_name, vector_file};
use perennial_core_model::core::codec::check_json_text;
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CODEC_HEADER_PLAIN,
};
use perennial_core_store::history::enqueue::{
    prepare_enqueue_facts, prepare_task_send, EnqueuePreparationError, PrepareSendConfig, SendPart,
    TaskSendItem,
};

#[derive(Deserialize)]
struct TaskInputForm {
    vectors: Vec<Vector>,
    refused_texts: Vec<RefusedText>,
}

/// A vector: the core reads only its name and Python's text.
#[derive(Deserialize)]
struct Vector {
    name: String,
    text: String,
}

#[derive(Deserialize)]
struct RefusedText {
    name: String,
    text: String,
    core_refusal: String,
    /// Python's text of the refusal, for a refusal that Python's reader
    /// words itself.
    refusal_text: Option<String>,
}

fn form() -> TaskInputForm {
    serde_json::from_str(&vector_file("task_input.json")).expect("task_input.json parses")
}

/// The legacy send's preparation of `input_json` for a plain send with no options.
fn send(input_json: &str) -> Result<(), EnqueuePreparationError> {
    prepare_enqueue_facts(
        "stored_form_vector",
        "default",
        100,
        input_json,
        None,
        None,
        None,
        None,
        false,
        None,
    )
    .map(|_facts| ())
}

#[test]
fn the_send_accepts_each_python_text() {
    for vector in form().vectors {
        if let Err(refused) = send(&vector.text) {
            panic!("{}: the send refused Python's text: {refused}", vector.name);
        }
        check_json_text(&vector.text)
            .unwrap_or_else(|err| panic!("{}: strict JSON check failed: {err}", vector.name));
    }
}

#[test]
fn prepare_task_send_preserves_each_python_text_byte_for_byte() {
    let cfg = PrepareSendConfig::default();
    for vector in form().vectors {
        let item_a = TaskSendItem::new("stored_form_vector", 1, vector.text.as_bytes().to_vec());
        let item_b = TaskSendItem::new("stored_form_vector", 1, vector.text.as_bytes().to_vec());
        let prep_a = prepare_task_send(&item_a, &cfg)
            .unwrap_or_else(|err| panic!("{}: prepare_task_send failed: {err}", vector.name));
        let prep_b = prepare_task_send(&item_b, &cfg)
            .unwrap_or_else(|err| panic!("{}: prepare_task_send failed: {err}", vector.name));

        assert_eq!(
            prep_a.request_digest, prep_b.request_digest,
            "{}",
            vector.name
        );
        assert_eq!(
            prep_a.encoded_input[0], CODEC_HEADER_PLAIN,
            "{}",
            vector.name
        );
        assert_eq!(
            &prep_a.encoded_input[1..],
            vector.text.as_bytes(),
            "{}",
            vector.name
        );
        let decoded = decode_stored_bytes(
            None,
            &prep_a.encoded_input,
            &CodecContext::new(
                CodecRole::Input,
                perennial_core_model::core::value_codec::CodecRoot::task_run(prep_a.task_run_id),
            ),
        )
        .expect("decode plain input");
        assert_eq!(decoded, vector.text.as_bytes(), "{}", vector.name);
    }
}

#[test]
fn the_send_refuses_each_refused_text_with_its_refusal() {
    let any_plan = perennial_core_model::core::codec::type_plan::CompiledTypePlan::from_json(
        r#"{"root":0,"nodes":[{"kind":"any"}]}"#,
    )
    .expect("any plan");
    for refused in form().refused_texts {
        match send(&refused.text) {
            Err(EnqueuePreparationError::StrictJson {
                field: SendPart::Input,
                source,
            }) => {
                assert_eq!(
                    refusal_name(&source),
                    refused.core_refusal,
                    "{}",
                    refused.name
                );
                if let Some(python_text) = &refused.refusal_text {
                    assert_eq!(&source.to_string(), python_text, "{}", refused.name);
                }
                let plan_err = any_plan
                    .check_bytes(
                        refused.text.as_bytes(),
                        perennial_core_model::core::codec::type_plan::CheckMode::Stored,
                    )
                    .expect_err(&refused.name);
                assert_eq!(plan_err.reason, source.to_string(), "{}", refused.name);
            }
            other => panic!(
                "{}: expected the strict read refusal {}, got {other:?}",
                refused.name, refused.core_refusal
            ),
        }
        assert!(
            check_json_text(&refused.text).is_err(),
            "{}: check_json_text accepted refused text",
            refused.name
        );
    }
}
