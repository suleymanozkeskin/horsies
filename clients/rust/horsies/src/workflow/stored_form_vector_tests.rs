//! The workflow spec data vectors
//! (`core/tests/fixtures/stored_forms/workflow_spec_data.json`)
//! through the client's DSL and `spec_data_text`: a spec built with the DSL
//! gives Python's text, or the vector's recorded `rust_drift`. The vector
//! `members_of_every_kind` (args_from, graph context, encoded options, a
//! child graph node) is read by the core's test; the DSL writes those
//! members with the same keys in the same order (`spec_data.rs`).
//!
//! The vectors hold Python's definition keys. The client writes the
//! builder name in that slot, so each test compares with the vector text
//! whose key is the builder name; every other byte is the vector's.

use serde::{Deserialize, Serialize};

use super::node::tests::{add, task_node, test_builder, ChargeInput};
use super::spec::BuiltSpec;
use super::spec_data::spec_data_text;
use super::{AllowFailed, SuccessCase, SuccessPolicy};
use crate::stored_form_vectors::{vector_file, RustCase, RustDrift};
use crate::{AppConfig, CustomQueueConfig, OnError, QueueMode};

#[derive(Deserialize)]
struct SpecDataForm {
    vectors: Vec<SpecVector>,
}

#[derive(Deserialize)]
struct SpecVector {
    name: String,
    text: String,
    rust_drift: Option<RustDrift>,
}

fn vector(name: &str) -> SpecVector {
    let form: SpecDataForm = serde_json::from_str(&vector_file("workflow_spec_data.json"))
        .expect("workflow_spec_data.json parses");
    form.vectors
        .into_iter()
        .find(|vector| vector.name == name)
        .unwrap_or_else(|| panic!("workflow_spec_data.json has no vector {name}"))
}

fn config() -> AppConfig {
    AppConfig::from_database_url(
        "postgresql://localhost/horsies",
        crate::OutageTolerance::none(),
        crate::TEST_KEY_HORIZON,
    )
}

/// The node of `app.charge` with the input `{"order_id":7,"amount":9.5}`.
fn charge() -> crate::TaskNode<f64, ChargeInput> {
    task_node::<f64, ChargeInput>("app.charge")
        .set_input(ChargeInput {
            order_id: 7,
            amount: 9.5,
        })
        .unwrap()
}

/// The input of a task that takes one text.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NoteInput {
    note: String,
}

/// The text `text` with the stored definition key `{"kind":"KEYED","key":
/// <python_key>}` written with the key `builder_name`. The slot occurs once.
fn with_builder_name_key(text: &str, python_key: &str, builder_name: &str) -> String {
    let slot = |key: &str| format!(r#""definition_key":{{"kind":"KEYED","key":"{key}"}}"#);
    assert_eq!(
        text.matches(&slot(python_key)).count(),
        1,
        "the vector stores the key {python_key} once"
    );
    text.replace(&slot(python_key), &slot(builder_name))
}

/// The client's text of `spec` against the vector `name`, whose Python
/// definition key is `python_key`.
fn assert_vector(name: &str, python_key: &str, spec: &BuiltSpec, config: &AppConfig) {
    let vector = vector(name);
    let case = RustCase::of(name, None, vector.rust_drift.clone());
    let expected = case
        .expected_text(&vector.text)
        .expect("the vector is expressible");
    let expected = with_builder_name_key(expected, python_key, &spec.name);
    let written = spec_data_text(spec, config).unwrap_or_else(|error| panic!("{name}: {error}"));
    assert_eq!(written, expected, "{name}");
}

#[test]
fn one_task_node() {
    let mut builder = test_builder("checkout");
    let node = add(&mut builder, charge().node_id("charge"));
    let spec = builder.finish(node).unwrap();
    assert_vector(
        "one_task_node",
        "tests.checkout.v1",
        spec.built(),
        &config(),
    );
}

#[test]
fn two_nodes_with_a_policy_and_a_quorum() {
    let mut builder = test_builder("checkout");
    builder.on_error(OnError::Pause);
    let first = add(&mut builder, charge().node_id("first"));
    let second = add(
        &mut builder,
        charge()
            .node_id("second")
            .waits_for(first)
            .join_quorum(1)
            .priority(3),
    );
    builder.success_policy(SuccessPolicy::new(vec![SuccessCase::new([second])]).optional([first]));
    let spec = builder.finish(second).unwrap();
    assert_vector(
        "two_nodes_with_a_policy_and_a_quorum",
        "tests.checkout.v1",
        spec.built(),
        &config(),
    );
}

#[test]
fn queues_in_first_seen_order() {
    let custom = AppConfig {
        queue_mode: QueueMode::Custom,
        custom_queues: Some(vec![
            CustomQueueConfig {
                name: "zeta".to_owned(),
                priority: 10,
                max_concurrency: Some(5),
            },
            CustomQueueConfig {
                name: "alpha".to_owned(),
                priority: 20,
                max_concurrency: Some(5),
            },
        ]),
        ..config()
    };
    let mut builder = test_builder("queues");
    let _first_seen = add(&mut builder, charge().node_id("a").queue("zeta"));
    let _second_seen = add(&mut builder, charge().node_id("b").queue("alpha"));
    let spec = builder.finish_without_output().unwrap();
    assert_vector(
        "queues_in_first_seen_order",
        "tests.queues.v1",
        spec.built(),
        &custom,
    );
}

/// Text outside ASCII in the name (also the stored definition key), the
/// task name and the node input is written as the characters, as Python's
/// `dumps_json` writes them.
#[test]
fn non_ascii_text() {
    let mut builder = test_builder("Ünïcode ✓ 🐎");
    let node = add(
        &mut builder,
        task_node::<f64, NoteInput>("app.Ünïcode")
            .set_input(NoteInput {
                note: "Ünïcode ✓ 🐎".to_owned(),
            })
            .unwrap()
            .node_id("note"),
    );
    let spec = builder.finish(node).unwrap();
    assert_vector(
        "non_ascii_text",
        "tests.ünïcode.v1",
        spec.built(),
        &config(),
    );
}

/// A node that runs after its dependency ended, failed or skipped
/// (`AllowFailed::All`): Python's text.
#[test]
fn allow_failed_all() {
    let mut builder = test_builder("tolerant");
    let charged = add(&mut builder, charge().node_id("charge"));
    let notify = add(
        &mut builder,
        charge()
            .node_id("notify")
            .waits_for(charged)
            .allow_failed_dependencies(AllowFailed::All),
    );
    let spec = builder.finish(notify).unwrap();
    assert_vector(
        "allow_failed_all",
        "tests.tolerant.v1",
        spec.built(),
        &config(),
    );
}

/// A node that tolerates the failure of one of its two dependencies
/// (`AllowFailed::Only`): Python's text, with the list of node indexes.
#[test]
fn allow_failed_only() {
    let mut builder = test_builder("tolerant");
    let charged = add(&mut builder, charge().node_id("charge"));
    let reserved = add(&mut builder, charge().node_id("reserve"));
    let notify = add(
        &mut builder,
        charge()
            .node_id("notify")
            .waits_for(charged)
            .waits_for(reserved)
            .allow_failed_dependencies(AllowFailed::Only(vec![charged.into()])),
    );
    let spec = builder.finish(notify).unwrap();
    assert_vector(
        "allow_failed_only",
        "tests.tolerant.v1",
        spec.built(),
        &config(),
    );
}
