//! The run limit key of a graph step: the build makes it from the key value
//! of the node, with the key field that the limit stores, in the form of a
//! send; a slice takes the stored key; a node whose limit facts do not fit
//! the registry refuses the build.

use std::collections::HashMap;

use uuid::Uuid;

use super::*;
use crate::durable::graph_steps::{ChildVersionDispatchMeta, TaskDispatchMeta};
use perennial_core_model::core::declarations::{RunLimitScope, WorkflowRunDeadline};
use perennial_core_store::history::enqueue::DeclaredRunLimitBinding;
use perennial_core_store::history::identity::keys::{
    creating_run_limit_key_digest, whole_limit_key_digest,
};
use perennial_core_store::workflow_engine::args_merge::NodeInputBinding;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphChildNodeSpec, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};

const LIMIT_ID: i32 = 7;
const LIMIT_NAME: &str = "per_tenant";
const KEY_FIELD: &str = "tenant";
const KEYED_TASK: &str = "t.keyed";
const WHOLE_TASK: &str = "t.whole";
const KEYED_CHILD: &str = "w.keyed";
const KEY_JSON: &[u8] = br#""acme""#;

fn owner() -> Uuid {
    Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0099)
}

fn task_meta(scope: RunLimitScope, key_field: Option<&str>) -> TaskDispatchMeta {
    TaskDispatchMeta {
        task_name_id: 1,
        kind: 1,
        default_queue: None,
        execution_mode: Some(1),
        options_id: 1,
        max_attempts: 1,
        run_limit_id: Some(LIMIT_ID),
        run_limit_scope: Some(scope.as_i16()),
        run_limit_name: Some(LIMIT_NAME.to_owned()),
        run_limit_key_field: key_field.map(str::to_owned),
    }
}

fn registry() -> RegistryLookup {
    let mut reg = RegistryLookup::default();
    let _ = reg.tasks.insert(
        KEYED_TASK.to_owned(),
        task_meta(RunLimitScope::InputField, Some(KEY_FIELD)),
    );
    let _ = reg.tasks.insert(
        WHOLE_TASK.to_owned(),
        task_meta(RunLimitScope::WholeLimit, None),
    );
    let _ = reg.child_versions.insert(
        KEYED_CHILD.to_owned(),
        vec![ChildVersionDispatchMeta {
            workflow_version_id: 1,
            version: 1,
            form: 1,
            wake_up_priority: 50,
            run_limit_id: Some(LIMIT_ID),
            run_limit_scope: Some(RunLimitScope::InputField.as_i16()),
            run_limit_name: Some(LIMIT_NAME.to_owned()),
            run_limit_key_field: Some(KEY_FIELD.to_owned()),
            route_id: 1,
            run_deadline: WorkflowRunDeadline::NoDeadline,
        }],
    );
    reg
}

fn task_node(task: &str, field: Option<&str>, key_json: Option<&[u8]>) -> GraphNodeSpec {
    let mut spec = GraphTaskNodeSpec::new(task);
    spec.run_limit_key_field = field.map(str::to_owned);
    spec.limit_key_json = key_json.map(<[u8]>::to_vec);
    GraphNodeSpec::task(1, "n1", spec, vec![])
}

fn blueprint(nodes: Vec<GraphNodeSpec>) -> GraphBlueprint {
    GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(None, Vec::new()),
    }
}

fn keys_of(nodes: Vec<GraphNodeSpec>) -> Result<HashMap<i32, Uuid>, QuarantineDetail> {
    input_field_keys_of(&blueprint(nodes), &registry()).expect("the registry reads")
}

/// The codes of the problems of a refused build.
fn problem_codes(detail: &QuarantineDetail) -> Vec<String> {
    let QuarantineDetail::GraphBuildRefused { problems, .. } = detail else {
        panic!("expected a refused build, got {detail:?}");
    };
    problems
        .iter()
        .map(|problem| problem.code.as_str().to_owned())
        .collect()
}

/// The key of a node is the key of a send of the same key value: the limit
/// name, the key field that the limit stores and the plain canonical JSON of
/// the key value. The build once hashed `str(key)` under the node's field,
/// and kept it only for the nodes that started at the build.
#[test]
fn a_keyed_task_node_and_a_keyed_child_node_take_the_key_of_a_send_of_the_same_value() {
    let send_key =
        DeclaredRunLimitBinding::input_field(LIMIT_NAME, KEY_FIELD, KEY_JSON).limit_key_digest;
    let mut child_spec = GraphChildNodeSpec::new(KEYED_CHILD);
    child_spec.version = Some(1);
    child_spec.run_limit_key_field = Some(KEY_FIELD.to_owned());
    child_spec.limit_key_json = Some(KEY_JSON.to_vec());
    let keys = keys_of(vec![
        task_node(KEYED_TASK, Some(KEY_FIELD), Some(KEY_JSON)),
        GraphNodeSpec::child(2, "n2", child_spec, vec![]),
    ])
    .expect("the keys");
    assert_eq!(keys, HashMap::from([(1, send_key), (2, send_key)]));
    assert_ne!(
        send_key,
        input_field_limit_key_digest(LIMIT_NAME, KEY_FIELD, b"acme"),
        "the key reads the JSON of the value, not its text"
    );
}

#[test]
fn a_whole_value_keyed_node_stores_no_key_at_the_build() {
    let mut spec = GraphTaskNodeSpec::new(KEYED_TASK);
    spec.run_limit_key_field = Some(KEY_FIELD.to_owned());
    spec.input_bindings.push(NodeInputBinding::NodeValue {
        field: String::new(),
        source_step_seq: 1,
    });
    let keys = keys_of(vec![GraphNodeSpec::task(1, "whole", spec, vec![])]).expect("the keys");
    assert_eq!(keys, HashMap::new());
}

#[test]
fn a_key_value_that_is_not_a_canonical_key_text_refuses_the_build() {
    for key in [b"1.5".as_slice(), b"null".as_slice(), b"[1]".as_slice()] {
        let refused =
            keys_of(vec![task_node(KEYED_TASK, Some(KEY_FIELD), Some(key))]).expect_err("refused");
        assert_eq!(problem_codes(&refused), ["INPUT_REFUSED"], "{key:?}");
    }
    let mut spec = GraphTaskNodeSpec::new(KEYED_TASK);
    spec.run_limit_key_field = Some(KEY_FIELD.to_owned());
    spec.limit_key_json = Some(KEY_JSON.to_vec());
    spec.input_bindings.push(NodeInputBinding::NodeValue {
        field: String::new(),
        source_step_seq: 1,
    });
    let refused =
        keys_of(vec![GraphNodeSpec::task(1, "whole", spec, vec![])]).expect_err("refused");
    assert_eq!(problem_codes(&refused), ["INPUT_REFUSED"]);
}

#[test]
fn a_canonical_key_text_hashes_its_canonical_bytes() {
    let send_key =
        DeclaredRunLimitBinding::input_field(LIMIT_NAME, KEY_FIELD, br#""ab""#).limit_key_digest;
    let keys = keys_of(vec![task_node(
        KEYED_TASK,
        Some(KEY_FIELD),
        Some(br#""a\u0062""#),
    )])
    .expect("the keys");
    assert_eq!(keys, HashMap::from([(1, send_key)]));
}

#[test]
fn a_whole_limit_node_stores_no_key() {
    assert_eq!(
        keys_of(vec![task_node(WHOLE_TASK, None, None)]),
        Ok(HashMap::new())
    );
}

#[test]
fn a_keyed_node_without_its_key_value_refuses_the_build() {
    let refused = keys_of(vec![task_node(KEYED_TASK, Some(KEY_FIELD), None)]).expect_err("refused");
    assert_eq!(problem_codes(&refused), ["RUN_LIMIT_KEY_MISSING"]);
}

/// The one key field of a limit is the one that the limit stores: a node that
/// names another field, or a key for a limit that is not keyed by an input
/// field, does not fit its registry, as a send of such a definition does not.
#[test]
fn a_node_whose_limit_facts_differ_from_the_registry_refuses_the_build() {
    for node in [
        task_node(KEYED_TASK, Some("org"), Some(KEY_JSON)),
        task_node(KEYED_TASK, None, Some(KEY_JSON)),
        task_node(WHOLE_TASK, Some(KEY_FIELD), Some(KEY_JSON)),
        task_node(WHOLE_TASK, None, Some(KEY_JSON)),
    ] {
        let refused = keys_of(vec![node]).expect_err("refused");
        assert_eq!(problem_codes(&refused), ["RUN_LIMIT_OF_DEFINITION_DIFFERS"]);
    }
}

/// A slice takes the key that the build stored for a limit keyed by an input
/// field; a whole limit and a creating-run limit make their own key.
#[test]
fn a_slice_takes_the_stored_key_and_names_a_missing_one() {
    let keyed = TargetRunLimit {
        run_limit_id: LIMIT_ID,
        limit_name: LIMIT_NAME,
        keying: LimitKeying::InputField {
            key_field: KEY_FIELD,
        },
    };
    let stored = Uuid::from_u128(42);
    assert_eq!(
        step_limit_key(keyed, Some(stored), owner()),
        StepLimitKey::Known(stored)
    );
    assert_eq!(
        step_limit_key(keyed, None, owner()),
        StepLimitKey::InputFieldKeyNotStored {
            limit_name: LIMIT_NAME,
            key_field: KEY_FIELD
        }
    );
    let whole = TargetRunLimit {
        run_limit_id: LIMIT_ID,
        limit_name: LIMIT_NAME,
        keying: LimitKeying::WholeLimit,
    };
    assert_eq!(
        step_limit_key(whole, Some(stored), owner()),
        StepLimitKey::Known(whole_limit_key_digest(LIMIT_NAME))
    );
    let creating = TargetRunLimit {
        run_limit_id: LIMIT_ID,
        limit_name: LIMIT_NAME,
        keying: LimitKeying::CreatingRun,
    };
    assert_eq!(
        step_limit_key(creating, None, owner()),
        StepLimitKey::Known(creating_run_limit_key_digest(owner()))
    );
}
