//! The creating run of a run limit comes from the origin of the call, never
//! from the request.

use serde_json::json;
use uuid::Uuid;

use crate::core::history::enqueue::DeclaredRunLimitBinding;
use crate::operations::wire::families::sends::values::RunLimitWire;
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ValueArea};
use crate::operations::CallOrigin;
use crate::refusal::RegisteredName;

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
