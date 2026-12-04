//! Tests of the parse of workflow spec data.

use serde_json::{json, Value};

use super::*;

/// A spec of a task node, a sub-workflow node that takes the task's result
/// as `report`, and a quorum task node after both.
fn sample() -> Value {
    json!({
        "data_version": 2,
        "name": "nightly",
        "definition_key": {"kind": "KEYED", "key": "tests.nightly.v1"},
        "on_error": "PAUSE",
        "output": {"kind": "NODE", "index": 2},
        "success_policy": {
            "kind": "CASES",
            "cases": [{"required": [0, 2]}],
            "optional": [1],
        },
        "queue_classes": {"default": "standard_30d", "bulk": "forever"},
        "nodes": [
            {
                "index": 0,
                "node_id": "fetch",
                "task_name": "fetch_rows",
                "input_json": "{\"day\":\"2026-11-17\"}",
                "dependencies": [],
                "args_from": {},
                "graph_context_from": [],
                "allow_failed_dependencies": {"kind": "NONE"},
                "join": {"kind": "ALL"},
                "body": {
                    "kind": "TASK",
                    "queue": "default",
                    "priority": 10,
                    "task_options": {"kind": "ENCODED", "json": "{\"good_until\":\"2026-11-18T00:00:00+00:00\"}"},
                },
            },
            {
                "index": 1,
                "node_id": "report",
                "task_name": "report_workflow",
                "input_json": "{}",
                "dependencies": [0],
                "args_from": {"rows": 0},
                "graph_context_from": [],
                "allow_failed_dependencies": {"kind": "NONE"},
                "join": {"kind": "ALL"},
                "body": {
                    "kind": "CHILD_GRAPH",
                    "definition_key": "tests.report.v1",
                    "params": "NOT_GIVEN",
                },
            },
            {
                "index": 2,
                "node_id": "publish",
                "task_name": "publish",
                "input_json": "{}",
                "dependencies": [0, 1],
                "args_from": {},
                "graph_context_from": ["fetch"],
                "allow_failed_dependencies": {"kind": "ALL"},
                "join": {"kind": "QUORUM", "min_success": 1},
                "body": {
                    "kind": "TASK",
                    "queue": "bulk",
                    "priority": 100,
                    "task_options": {"kind": "NO_OPTIONS"},
                },
            },
        ],
    })
}

fn parsed(document: &Value) -> Result<ClientSpec, SpecDataRefused> {
    parse_workflow_spec_data(&document.to_string())
}

fn refusal(document: &Value) -> SpecDataRefused {
    match parsed(document) {
        Ok(spec) => panic!("the spec data was accepted: {:?}", spec.spec().name),
        Err(refused) => refused,
    }
}

#[test]
fn a_spec_reads_into_the_core_spec_and_its_queue_classes() {
    let client = parsed(&sample()).expect("the sample parses");
    let spec = client.spec();
    assert_eq!(spec.name, "nightly");
    assert_eq!(spec.definition_key.as_deref(), Some("tests.nightly.v1"));
    assert_eq!(spec.on_error, OnError::Pause);
    assert_eq!(spec.output_index, Some(2));
    assert_eq!(
        spec.success_policy,
        Some(SuccessPolicy {
            cases: vec![SuccessCase {
                required_indices: vec![0, 2],
            }],
            optional_indices: Some(vec![1]),
        })
    );
    assert_eq!(
        client.queue_classes,
        BTreeMap::from([
            ("bulk".to_owned(), "forever".to_owned()),
            ("default".to_owned(), "standard_30d".to_owned()),
        ])
    );

    let fetch = &spec.tasks[0];
    assert_eq!(fetch.queue.as_deref(), Some("default"));
    assert_eq!(fetch.priority, Some(10));
    assert_eq!(
        fetch.task_options_json.as_deref(),
        Some("{\"good_until\":\"2026-11-18T00:00:00+00:00\"}")
    );
    assert_eq!(fetch.good_until, None);
    assert_eq!(fetch.workflow_context_from, None);
    assert!(!fetch.is_subworkflow);

    let report = &spec.tasks[1];
    assert!(report.is_subworkflow);
    assert_eq!(report.queue, None);
    assert_eq!(report.priority, None);
    assert_eq!(
        report.sub_definition_key.as_deref(),
        Some("tests.report.v1")
    );
    assert_eq!(report.sub_workflow_params, SubWorkflowParameters::NotGiven);
    assert_eq!(report.dependencies, vec![0]);
    assert_eq!(report.args_from, HashMap::from([("rows".to_owned(), 0)]));

    let publish = &spec.tasks[2];
    assert_eq!(publish.join, JoinType::Quorum);
    assert_eq!(publish.min_success, Some(1));
    assert_eq!(
        publish.allow_failed_dependencies,
        FailedDependencyTolerance::All
    );
    assert_eq!(
        fetch.allow_failed_dependencies,
        FailedDependencyTolerance::None
    );
    assert_eq!(
        publish.workflow_context_from,
        Some(vec!["fetch".to_owned()])
    );
    assert_eq!(publish.task_options_json, None);
    assert_eq!(publish.node_id.as_deref(), Some("publish"));
}

#[test]
fn an_unkeyed_spec_with_no_output_and_no_policy_reads_as_none() {
    let mut document = sample();
    document["definition_key"] = json!({"kind": "UNKEYED"});
    document["output"] = json!({"kind": "NO_OUTPUT"});
    document["success_policy"] =
        json!({"kind": "CASES", "cases": [{"required": [2]}], "optional": []});
    let client = parsed(&document).expect("the spec parses");
    assert_eq!(client.spec().definition_key, None);
    assert_eq!(client.spec().output_index, None);
    assert_eq!(
        client
            .spec()
            .success_policy
            .as_ref()
            .and_then(|policy| policy.optional_indices.clone()),
        None
    );
    document["success_policy"] = json!({"kind": "NO_POLICY"});
    assert_eq!(
        parsed(&document).expect("parses").spec().success_policy,
        None
    );
}

#[test]
fn an_unknown_field_is_refused_with_its_path() {
    let mut document = sample();
    document["nodes"][1]["queue"] = json!("default");
    let refused = refusal(&document);
    assert_eq!(refused.field_path, "nodes[1].queue");
}

#[test]
fn another_data_version_is_refused() {
    // Version 1 held the tolerance as a boolean.
    for version in [1, 3] {
        let mut document = sample();
        document["data_version"] = json!(version);
        assert_eq!(refusal(&document).field_path, "data_version", "{version}");
    }
}

/// The sample with node 2 on join ALL and the tolerance `allow_failed`.
fn tolerating(allow_failed: Value) -> Value {
    let mut document = sample();
    document["nodes"][2]["join"] = json!({"kind": "ALL"});
    document["nodes"][2]["allow_failed_dependencies"] = allow_failed;
    document
}

#[test]
fn each_tolerance_reads_into_its_core_value() {
    for (allow_failed, expected) in [
        (json!({"kind": "NONE"}), FailedDependencyTolerance::None),
        (json!({"kind": "ALL"}), FailedDependencyTolerance::All),
        (
            json!({"kind": "ONLY", "dependencies": [0, 1]}),
            FailedDependencyTolerance::Only(
                ToleratedDependencies::from_stored(vec![0, 1]).expect("a list"),
            ),
        ),
        (
            json!({"kind": "ONLY", "dependencies": [1]}),
            FailedDependencyTolerance::Only(
                ToleratedDependencies::from_stored(vec![1]).expect("a list"),
            ),
        ),
    ] {
        let client = parsed(&tolerating(allow_failed.clone())).expect("the tolerance parses");
        assert_eq!(
            client.spec().tasks[2].allow_failed_dependencies,
            expected,
            "{allow_failed}"
        );
    }
}

#[test]
fn an_unknown_tolerance_kind_and_only_without_its_list_are_refused() {
    for allow_failed in [
        json!({"kind": "SOME"}),
        json!({"kind": "only", "dependencies": [0]}),
        json!({"kind": "ONLY"}),
        json!({"kind": "ONLY", "dependencies": [0], "join": "ALL"}),
        json!(true),
    ] {
        let refused = refusal(&tolerating(allow_failed.clone()));
        assert!(
            refused
                .field_path
                .starts_with("nodes[2].allow_failed_dependencies"),
            "{allow_failed}: {}",
            refused.field_path
        );
    }
}

#[test]
fn an_empty_only_list_is_refused() {
    let refused = refusal(&tolerating(json!({"kind": "ONLY", "dependencies": []})));
    assert_eq!(
        refused.field_path,
        "nodes[2].allow_failed_dependencies.dependencies"
    );
    assert_eq!(
        refused.cause,
        "is empty: ONLY lists at least one dependency"
    );
}

#[test]
fn an_only_list_that_is_not_strictly_ascending_is_refused() {
    for listed in [json!([0, 0]), json!([1, 0])] {
        let refused = refusal(&tolerating(json!({"kind": "ONLY", "dependencies": listed})));
        assert_eq!(
            refused.field_path, "nodes[2].allow_failed_dependencies.dependencies[1]",
            "{listed}"
        );
        assert_eq!(
            refused.cause, "is not above the index before it",
            "{listed}"
        );
    }
}

#[test]
fn an_only_list_item_that_names_no_node_is_refused() {
    let refused = refusal(&tolerating(json!({"kind": "ONLY", "dependencies": [0, 3]})));
    assert_eq!(
        refused.field_path,
        "nodes[2].allow_failed_dependencies.dependencies[1]"
    );
    assert_eq!(
        refused.cause,
        "names no node of the spec, which has 3 nodes"
    );
}

#[test]
fn an_only_list_that_names_no_dependency_of_the_node_is_refused() {
    let mut document = tolerating(json!({"kind": "ONLY", "dependencies": [0, 1]}));
    document["nodes"][2]["dependencies"] = json!([1]);
    let refused = refusal(&document);
    assert_eq!(
        refused.field_path,
        "nodes[2].allow_failed_dependencies.dependencies[0]"
    );
    assert_eq!(refused.cause, "is not a dependency of the node");
}

#[test]
fn an_only_tolerance_on_join_any_is_refused() {
    let mut document = tolerating(json!({"kind": "ONLY", "dependencies": [0]}));
    document["nodes"][2]["join"] = json!({"kind": "ANY"});
    let refused = refusal(&document);
    assert_eq!(refused.field_path, "nodes[2].allow_failed_dependencies");
    assert_eq!(refused.cause, "ONLY is valid only with join ALL, not ANY");
}

#[test]
fn an_only_tolerance_on_join_quorum_is_refused() {
    let mut document = tolerating(json!({"kind": "ONLY", "dependencies": [0]}));
    document["nodes"][2]["join"] = json!({"kind": "QUORUM", "min_success": 1});
    let refused = refusal(&document);
    assert_eq!(refused.field_path, "nodes[2].allow_failed_dependencies");
    assert_eq!(
        refused.cause,
        "ONLY is valid only with join ALL, not QUORUM"
    );
}

#[test]
fn a_node_away_from_its_index_is_refused() {
    let mut document = sample();
    document["nodes"][1]["index"] = json!(2);
    let refused = refusal(&document);
    assert_eq!(refused.field_path, "nodes[1].index");
    assert_eq!(refused.cause, "a node is not at its index");
}

#[test]
fn an_index_that_names_no_node_is_refused_with_its_path() {
    for (path, field, value) in [
        ("nodes[2].dependencies[1]", "dependencies", json!([0, 3])),
        ("nodes[2].args_from.late", "args_from", json!({"late": 7})),
    ] {
        let mut document = sample();
        document["nodes"][2][field] = value;
        assert_eq!(refusal(&document).field_path, path);
    }
    let mut document = sample();
    document["output"] = json!({"kind": "NODE", "index": 3});
    assert_eq!(refusal(&document).field_path, "output.index");
    let mut document = sample();
    document["success_policy"]["optional"] = json!([9]);
    assert_eq!(refusal(&document).field_path, "success_policy.optional[0]");
}

#[test]
fn a_repeated_dependency_is_refused_at_its_item() {
    let mut document = sample();
    document["nodes"][2]["dependencies"] = json!([1, 0, 1]);
    let refused = refusal(&document);
    assert_eq!(refused.field_path, "nodes[2].dependencies[2]");
    assert_eq!(refused.cause, "names the node of an earlier dependency");

    // The rule is no repeat, not ascending order: a descending list reads in
    // its given order.
    document["nodes"][2]["dependencies"] = json!([1, 0]);
    let client = parsed(&document).expect("a descending list parses");
    assert_eq!(client.spec().tasks[2].dependencies, vec![1, 0]);
}

#[test]
fn a_task_queue_without_a_class_and_a_class_of_no_task_queue_are_refused() {
    let mut missing = sample();
    missing["queue_classes"] = json!({"default": "standard_30d"});
    let refused = refusal(&missing);
    assert_eq!(refused.field_path, "queue_classes");
    assert!(refused.cause.contains("\"bulk\""), "{}", refused.cause);

    let mut extra = sample();
    extra["queue_classes"]["idle"] = json!("forever");
    assert_eq!(refusal(&extra).field_path, "queue_classes.idle");
}

#[test]
fn a_value_outside_its_bounds_is_refused() {
    // A field of a tagged variant is read from a buffered copy, so its path
    // ends at the variant.
    let mut priority = sample();
    priority["nodes"][0]["body"]["priority"] = json!(0);
    let refused = refusal(&priority);
    assert!(
        refused.field_path.starts_with("nodes[0].body"),
        "{}",
        refused.field_path
    );

    let mut quorum = sample();
    quorum["nodes"][2]["join"]["min_success"] = json!(0);
    let refused = refusal(&quorum);
    assert!(
        refused.field_path.starts_with("nodes[2].join"),
        "{}",
        refused.field_path
    );

    let mut class = sample();
    class["queue_classes"]["default"] = json!("standard_0d");
    assert_eq!(refusal(&class).field_path, "queue_classes.default");
}
