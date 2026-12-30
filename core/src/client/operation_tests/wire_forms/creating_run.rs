//! The creating run of a run limit comes from the origin of the call, never
//! from the request.

use serde_json::json;
use uuid::Uuid;

use perennial_core_model::refusal::RegisteredName;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ValueArea};
use perennial_core_operations::operations::wire::families::sends::values::RunLimitWire;
use perennial_core_operations::operations::CallOrigin;
use perennial_core_store::history::enqueue::DeclaredRunLimitBinding;

fn limit() -> RegisteredName {
    RegisteredName::new("per_run".to_owned()).expect("a name")
}

#[test]
fn a_creating_run_limit_counts_the_run_that_makes_the_call() {
    let wire = RunLimitWire::CreatingRun { limit: limit() };
    let run = Uuid::from_u128(0x77);
    assert_eq!(
        wire.declared(Some(run)),
        DeclaredRunLimitBinding::creating_run("per_run", Some(run))
    );
    assert_eq!(
        wire.declared(None),
        DeclaredRunLimitBinding::creating_run("per_run", None)
    );
    assert_ne!(wire.declared(Some(run)), wire.declared(None));
}

#[test]
fn the_app_is_no_creating_run() {
    assert_eq!(CallOrigin::App.creating_run(), None);
}

#[test]
fn a_request_that_names_a_creating_run_is_refused_as_a_shape_failure() {
    let value = json!({"kind": "creating_run", "limit": "per_run", "creating_run": null});
    let read = RunLimitWire::read(&Reader::root(&value, ValueArea::new(&[])));
    assert!(matches!(read, Err(ReadFailure::Shape(_))), "{read:?}");
}

#[test]
fn every_golden_key_text_vector_is_accepted_with_its_canonical_bytes_and_other_kinds_are_refused() {
    use perennial_core_model::catalog::InvalidCallCode;
    use perennial_core_store::history::enqueue::DeclaredRunLimitBinding;

    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/key_text/vectors.json"
    ))
    .expect("the key text fixture is JSON");
    let vectors = fixture["vectors"].as_array().expect("vectors");
    let mut accepted = 0usize;
    let mut refused = 0usize;
    for vector in vectors {
        let name = vector["name"].as_str().expect("a vector name");
        if vector["refused"].as_bool() == Some(true) {
            let bytes = serde_json::to_vec(&vector["value"]).expect("JSON bytes");
            let length = u64::try_from(bytes.len()).expect("a small vector");
            let value = json!({
                "kind": "input_field",
                "limit": "lim",
                "field": "tenant",
                "value": {"offset": 0, "length": length},
            });
            let area = ValueArea::new(&bytes);
            let read = RunLimitWire::read(&Reader::root(&value, area));
            assert!(
                matches!(
                    read,
                    Err(ReadFailure::Value(ref refused)) if refused.code == InvalidCallCode::InputRefused
                ),
                "{name}: expected INPUT_REFUSED, got {read:?}"
            );
            refused += 1;
        } else {
            let key_text = vector["key_text"].as_str().expect("key text");
            let bytes = key_text.as_bytes();
            let length = u64::try_from(bytes.len()).expect("a small vector");
            let value = json!({
                "kind": "input_field",
                "limit": "lim",
                "field": "tenant",
                "value": {"offset": 0, "length": length},
            });
            let area = ValueArea::new(bytes);
            let read = RunLimitWire::read(&Reader::root(&value, area))
                .unwrap_or_else(|error| panic!("{name}: {error:?}"));
            assert_eq!(
                read.declared(None),
                DeclaredRunLimitBinding::input_field("lim", "tenant", bytes),
                "{name}"
            );
            match read {
                RunLimitWire::InputField { value, .. } => {
                    assert_eq!(value.as_bytes(), bytes, "{name}");
                }
                other @ (RunLimitWire::Whole { .. } | RunLimitWire::CreatingRun { .. }) => {
                    panic!("{name}: expected an input-field limit, got {other:?}");
                }
            }
            accepted += 1;
        }
    }
    assert_eq!(accepted, 6, "six accepted vectors");
    assert_eq!(refused, 5, "five refused vectors");
}
