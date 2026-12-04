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
                    "if_run_does_not_complete": {"kind": "NONE"},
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
                    "if_run_does_not_complete": {"kind": "NONE"},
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
    for task in &spec.tasks {
        assert_eq!(task.action, NodeAction::None, "node {}", task.index);
    }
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

/// The field path of the action of node 0 of [`sample`].
const ACTION_PATH: &str = "nodes[0].body.if_run_does_not_complete";

/// An `ACTION` member: the action `refund_rows` on the queue `default`,
/// whose task options hold no deadline.
fn action() -> Value {
    json!({
        "kind": "ACTION",
        "task_name": "refund_rows",
        "output_parameter": "rows",
        "bound_arguments_json": "{\"reason\":\"run did not complete\"}",
        "queue": "default",
        "priority": 5,
        "task_options": {"kind": "ENCODED", "json": "{\"max_retries\":3,\"good_until\":null}"},
    })
}

/// The sample with node 0 declaring `action`.
fn declaring(action: Value) -> Value {
    let mut document = sample();
    document["nodes"][0]["body"]["if_run_does_not_complete"] = action;
    document
}

/// An `ACTION` member reads into a declared action with its facts as
/// written; a `good_until` of `null` in its task options is no deadline.
#[test]
fn an_action_member_reads_into_a_declared_action() {
    let client = parsed(&declaring(action())).expect("a declaring spec parses");
    let NodeAction::Declared(declaration) = &client.spec().tasks[0].action else {
        panic!("node 0 declares an action");
    };
    assert_eq!(declaration.task_name(), "refund_rows");
    assert_eq!(declaration.output_parameter().as_str(), "rows");
    assert_eq!(
        declaration.bound_arguments_json(),
        "{\"reason\":\"run did not complete\"}"
    );
    assert_eq!(declaration.queue(), "default");
    assert_eq!(declaration.priority(), 5);
    assert_eq!(
        declaration.task_options_json(),
        Some("{\"max_retries\":3,\"good_until\":null}")
    );
    assert_eq!(client.spec().tasks[2].action, NodeAction::None);
}

/// A sub-workflow body has no action member: serde refuses it as an unknown
/// field of the body.
#[test]
fn a_child_graph_body_with_an_action_member_is_refused() {
    let mut document = sample();
    document["nodes"][1]["body"]["if_run_does_not_complete"] = json!({"kind": "NONE"});
    let refused = refusal(&document);
    assert!(
        refused.field_path.starts_with("nodes[1].body"),
        "{}",
        refused.field_path
    );
}

/// A task body without the member is refused: the member has no default.
#[test]
fn a_task_body_without_the_action_member_is_refused() {
    let mut document = sample();
    let body = document["nodes"][0]["body"]
        .as_object_mut()
        .expect("a body object");
    let _removed = body.remove("if_run_does_not_complete");
    let refused = refusal(&document);
    assert!(
        refused.field_path.starts_with("nodes[0].body"),
        "{}",
        refused.field_path
    );
}

/// Each refused fact of an action is refused at its own field path.
#[test]
fn each_refused_action_fact_is_refused_at_its_path() {
    let task_options = |json: &str| json!({"kind": "ENCODED", "json": json});
    let cases: [(&str, &str, Value, String); 15] = [
        (
            "an empty task name",
            "task_name",
            json!(""),
            "task_name".to_owned(),
        ),
        (
            "a task name of 256 characters",
            "task_name",
            json!("é".repeat(256)),
            "task_name".to_owned(),
        ),
        (
            "an empty output parameter",
            "output_parameter",
            json!(""),
            "output_parameter".to_owned(),
        ),
        (
            "an output parameter of 256 bytes",
            "output_parameter",
            json!("é".repeat(128)),
            "output_parameter".to_owned(),
        ),
        (
            "the meta key as the output parameter",
            "output_parameter",
            json!(ACTION_META_KWARG),
            "output_parameter".to_owned(),
        ),
        (
            "an engine key other than the meta key as the output parameter",
            "output_parameter",
            json!("__h_graph_meta__"),
            "output_parameter".to_owned(),
        ),
        (
            "bound arguments that break the strict read rule",
            "bound_arguments_json",
            json!("{\"reason\":1.0e999}"),
            "bound_arguments_json".to_owned(),
        ),
        (
            "bound arguments that are not an object",
            "bound_arguments_json",
            json!("[\"run did not complete\"]"),
            "bound_arguments_json".to_owned(),
        ),
        (
            "a bound member named as the output parameter",
            "bound_arguments_json",
            json!("{\"rows\":[]}"),
            "bound_arguments_json.rows".to_owned(),
        ),
        (
            "a bound member named as the meta key",
            "bound_arguments_json",
            json!(format!("{{\"{ACTION_META_KWARG}\":{{}}}}")),
            format!("bound_arguments_json.{ACTION_META_KWARG}"),
        ),
        (
            "a bound argument with an engine key one level deep",
            "bound_arguments_json",
            json!("{\"a\":{\"__h_x\":1}}"),
            "bound_arguments_json.a".to_owned(),
        ),
        (
            "a queue of 53 bytes",
            "queue",
            json!("q".repeat(53)),
            "queue".to_owned(),
        ),
        (
            "task options that are not an object",
            "task_options",
            task_options("[3]"),
            "task_options".to_owned(),
        ),
        (
            "task options of a shared class with no timeout",
            "task_options",
            task_options("{\"execution\":\"SHARED_THREAD\"}"),
            "task_options".to_owned(),
        ),
        (
            "task options with a deadline",
            "task_options",
            task_options("{\"good_until\":\"2026-11-18T00:00:00+00:00\"}"),
            "task_options.good_until".to_owned(),
        ),
    ];
    for (case, member, value, path) in cases {
        let mut declared = action();
        declared[member] = value;
        let refused = refusal(&declaring(declared));
        assert_eq!(
            refused.field_path,
            format!("{ACTION_PATH}.{path}"),
            "{case}"
        );
    }
}

/// A value exactly at its bound is accepted: a task name of 255
/// characters, an output parameter of 255 bytes and a queue of 52 bytes.
#[test]
fn an_action_with_each_value_at_its_bound_is_accepted() {
    let queue = "q".repeat(52);
    let mut declared = action();
    declared["task_name"] = json!("é".repeat(255));
    declared["output_parameter"] = json!("p".repeat(255));
    declared["queue"] = json!(queue);
    let mut document = declaring(declared);
    document["queue_classes"][queue.as_str()] = json!("standard_7d");
    let client = parsed(&document).expect("values at their bounds are accepted");
    let NodeAction::Declared(declaration) = &client.spec().tasks[0].action else {
        panic!("node 0 declares an action");
    };
    assert_eq!(declaration.task_name().chars().count(), 255);
    assert_eq!(declaration.output_parameter().as_str().len(), 255);
    assert_eq!(declaration.queue().len(), 52);
}

/// The priority of an action is refused by its type, at the body of the
/// node.
#[test]
fn an_action_priority_outside_its_bounds_is_refused() {
    for priority in [0, 101] {
        let mut declared = action();
        declared["priority"] = json!(priority);
        let refused = refusal(&declaring(declared));
        assert!(
            refused.field_path.starts_with("nodes[0].body"),
            "{priority}: {}",
            refused.field_path
        );
    }
}

/// The queue of an action is a task queue: a queue with no class is
/// refused, and a class whose only queue is an action queue is accepted.
#[test]
fn an_action_queue_is_a_task_queue_of_the_class_check() {
    let mut declared = action();
    declared["queue"] = json!("refunds");
    let missing = refusal(&declaring(declared.clone()));
    assert_eq!(missing.field_path, "queue_classes");
    assert!(missing.cause.contains("\"refunds\""), "{}", missing.cause);

    let mut document = declaring(declared);
    document["queue_classes"]["refunds"] = json!("standard_7d");
    let client = parsed(&document).expect("a class of an action queue is accepted");
    assert_eq!(
        client.queue_classes.get("refunds").map(String::as_str),
        Some("standard_7d")
    );
}

/// A `good_until` of JSON `null` in the task options of an action is no
/// deadline and is accepted; a text is refused at its path.
#[test]
fn a_null_deadline_is_accepted_and_a_text_deadline_is_refused() {
    let mut accepted = action();
    accepted["task_options"] = json!({"kind": "ENCODED", "json": "{\"good_until\":null}"});
    let _client = parsed(&declaring(accepted)).expect("a null deadline is accepted");

    let mut refused = action();
    refused["task_options"] = json!({"kind": "ENCODED", "json": "{\"good_until\":\"tomorrow\"}"});
    assert_eq!(
        refusal(&declaring(refused)).field_path,
        format!("{ACTION_PATH}.task_options.good_until")
    );
}
