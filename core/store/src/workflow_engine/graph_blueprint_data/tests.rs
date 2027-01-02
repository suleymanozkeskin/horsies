//! Tests of the parse of graph blueprint data.

#![expect(
    clippy::needless_pass_by_value,
    reason = "the builders of test documents take the parts that json! gives them, by value"
)]

use chrono::TimeZone;
use serde_json::{json, Value};

use super::*;
use crate::workflow_engine::graph_runtime::{validate_graph_blueprint, GraphValidationProblem};
use crate::workflow_engine::signals::WaitMatchKey;
use perennial_core_model::core::keys::MatchKeyRefused;

fn node(step_seq: i32, node_id: &str, waits_for: Value, body: Value) -> Value {
    json!({
        "step_seq": step_seq,
        "node_id": node_id,
        "waits_for": waits_for,
        "body": body,
    })
}

fn step_member(from_step_seq: i32, allow_failure: bool) -> Value {
    json!({"STEP": {"from_step_seq": from_step_seq, "allow_failure": allow_failure}})
}

fn join_tree(rule: Value, members: Vec<Value>) -> Value {
    json!({
        "rule": rule,
        "members": members,
    })
}

fn task_body() -> Value {
    json!({"TASK": {
        "task_name": "fetch",
        "queue_override": "bulk",
        "priority_override": 7,
        "static_input_json": "{\"day\":\"mon\"}",
        "input_bindings": [],
        "publish_as": "fetched",
        "end_hooks": [
            {"TASK": {"task_name": "after", "deadline": {"AFTER_END": {"micros": 5000000}}}},
            {"TASK": {"task_name": "after_forever", "deadline": "NO_DEADLINE"}},
            {"WORKFLOW_VERSION": {"workflow_name": "audit", "version": 2}},
        ],
        "run_limit_key_field": "tenant",
        "limit_key_json": "\"acme\"",
        "deadline": {"AFTER_DUE": {"micros": 12000000, "scope": "BEFORE_EVERY_ATTEMPT"}},
        "among": ["fetch", "fetch_all"],
    }})
}

fn child_body() -> Value {
    json!({"CHILD_WORKFLOW": {
        "workflow_name": "report",
        "version": null,
        "priority_override": null,
        "static_input_json": null,
        "input_bindings": [
            {"NODE_VALUE": {"field": "rows", "source_step_seq": 1}},
            {"VALUES_OF": {"field": "all", "source_step_seqs": [1]}},
        ],
        "publish_as": null,
        "end_hooks": [],
        "when_parent_ends": "KEEP_RUNNING",
        "run_limit_key_field": null,
        "limit_key_json": null,
        "deadline": {"AFTER_DUE": {"micros": 60000000}},
        "among": null,
    }})
}

fn signal_wait_body() -> Value {
    json!({"SIGNAL_WAIT": {
        "signal_name": "approved",
        "match_key": {"declared": "REQUIRED", "key": "order-7"},
        "until": {"UNTIL": {"instant": "2030-01-02T03:04:05Z"}},
        "publish_as": "approval",
    }})
}

fn every_kind() -> Value {
    json!({
        "data_version": GRAPH_BLUEPRINT_DATA_VERSION,
        "nodes": [
            node(1, "fetch", json!(null), task_body()),
            node(
                2,
                "nap",
                join_tree(json!("ALL_OF"), vec![step_member(1, false)]),
                json!({"SLEEP": {"target": {"AFTER_DURATION": {"duration_micros": 1500000}}}}),
            ),
            node(
                3,
                "wait",
                join_tree(json!("ANY_OF"), vec![step_member(2, true)]),
                signal_wait_body(),
            ),
            node(
                4,
                "report",
                join_tree(
                    json!("ALL_OF"),
                    vec![step_member(1, false), step_member(3, true)],
                ),
                child_body(),
            ),
            node(
                5,
                "done",
                join_tree(
                    json!({"QUORUM_OF": {"min_met": 1}}),
                    vec![step_member(4, false), step_member(3, false)],
                ),
                json!("JOIN"),
            ),
        ],
        "end": {
            "output_step_seq": 4,
            "completes_when": join_tree(
                json!("ALL_OF"),
                vec![step_member(4, false), step_member(5, false)],
            ),
        },
    })
}

fn parse(value: &Value) -> Result<GraphBlueprint, GraphBlueprintDataRefused> {
    parse_graph_blueprint_data(&value.to_string())
}

fn refused_at(value: &Value) -> (String, String) {
    match parse(value).expect_err("the text is refused") {
        GraphBlueprintDataRefused::FieldRefused { field_path, cause } => (field_path, cause),
        other @ GraphBlueprintDataRefused::TextTooLong { .. } => panic!("{other}"),
    }
}

/// The facts of the task node of `every_kind`.
fn assert_task_node(task: &GraphTaskNodeSpec) {
    assert_eq!(task.task_name, "fetch");
    assert_eq!(task.queue_override.as_deref(), Some("bulk"));
    assert_eq!(task.priority_override, Some(7));
    assert_eq!(
        task.static_input,
        Some(encode_plain_json_bytes("{\"day\":\"mon\"}"))
    );
    assert_eq!(task.publish_as.as_deref(), Some("fetched"));
    assert_eq!(task.run_limit_key_field.as_deref(), Some("tenant"));
    assert_eq!(task.limit_key_json.as_deref(), Some(&b"\"acme\""[..]));
    assert_eq!(
        task.end_hooks,
        vec![
            HookTargetSpec::Task {
                task_name: "after".to_owned(),
                deadline: EndHookDeadline::AfterEnd(Duration::from_secs(5)),
            },
            HookTargetSpec::Task {
                task_name: "after_forever".to_owned(),
                deadline: EndHookDeadline::NoDeadline,
            },
            HookTargetSpec::WorkflowVersion {
                workflow_name: "audit".to_owned(),
                version: 2,
            },
        ]
    );
}

/// A text that holds every node kind, join rule, binding, hook target and
/// timer target parses to the blueprint that its facts name, and the
/// blueprint passes the validation of the build.
#[test]
fn every_node_kind_parses_to_its_blueprint() {
    let blueprint = parse(&every_kind()).expect("the text parses");
    assert_eq!(blueprint.nodes.len(), 5);

    let GraphNodeKind::Task(task) = &blueprint.nodes[0].kind else {
        panic!("node 0 is a task");
    };
    assert_task_node(task);

    assert_eq!(
        blueprint.nodes[1].kind,
        GraphNodeKind::Sleep(GraphSleepNodeSpec {
            target: GraphTimerTarget::AfterDuration {
                duration_micros: 1_500_000
            }
        })
    );
    assert_eq!(
        blueprint.nodes[1].waits_for,
        Some(GraphJoinTree::all_of(vec![GraphEdge::succeeded(1)]))
    );

    let GraphNodeKind::SignalWait(wait) = &blueprint.nodes[2].kind else {
        panic!("node 2 is a signal wait");
    };
    assert_eq!(wait.signal_name, "approved");
    assert_eq!(
        wait.match_key,
        WaitMatchKey::Given {
            digest: crate::workflow_engine::signals::signal_match_key_digest("order-7"),
        }
    );
    assert_eq!(
        wait.until,
        GraphTimerTarget::Until(Utc.with_ymd_and_hms(2030, 1, 2, 3, 4, 5).unwrap())
    );
    assert_eq!(
        blueprint.nodes[2].waits_for,
        Some(GraphJoinTree::any_of(vec![GraphEdge::ended(2)]))
    );

    let GraphNodeKind::ChildWorkflow(child) = &blueprint.nodes[3].kind else {
        panic!("node 3 is a child workflow");
    };
    assert_eq!(child.workflow_name, "report");
    assert_eq!(child.version, None);
    assert_eq!(child.when_parent_ends, ChildAtParentEnd::KeepRunning);
    assert_eq!(
        child.input_bindings,
        vec![
            NodeInputBinding::NodeValue {
                field: "rows".to_owned(),
                source_step_seq: 1
            },
            NodeInputBinding::ValuesOf {
                field: "all".to_owned(),
                source_step_seqs: vec![1]
            },
        ]
    );
    let rule_of = |i: usize| blueprint.nodes[i].waits_for.as_ref().map(|t| t.rule);
    assert_eq!(rule_of(3), Some(GraphJoinRule::AllOf));
    assert_eq!(rule_of(4), Some(GraphJoinRule::QuorumOf { min_met: 1 }));
    assert_eq!(blueprint.nodes[4].kind, GraphNodeKind::Join);
    let expected_end = GraphEndRule::all_of(
        Some(4),
        vec![GraphEdge::succeeded(4), GraphEdge::succeeded(5)],
    );
    assert_eq!(blueprint.end, expected_end);
    assert_eq!(validate_graph_blueprint(&blueprint), Ok(()));
}

/// The three outcome bindings parse to their binding forms.
#[test]
fn the_outcome_bindings_parse() {
    let mut text = every_kind();
    text["nodes"][3]["body"]["CHILD_WORKFLOW"]["input_bindings"] = json!([
        {"NODE_OUTCOME": {"field": "a", "source_step_seq": 1}},
        {"OUTCOMES_OF": {"field": "b", "source_step_seqs": [1]}},
        {"JOIN_OUTCOMES_OF": {"field": "c", "source_step_seqs": [3]}},
    ]);
    let blueprint = parse(&text).expect("the text parses");
    let GraphNodeKind::ChildWorkflow(child) = &blueprint.nodes[3].kind else {
        panic!("node 3 is a child workflow");
    };
    assert_eq!(
        child.input_bindings,
        vec![
            NodeInputBinding::NodeOutcome {
                field: "a".to_owned(),
                source_step_seq: 1
            },
            NodeInputBinding::OutcomesOf {
                field: "b".to_owned(),
                source_step_seqs: vec![1]
            },
            NodeInputBinding::JoinOutcomesOf {
                field: "c".to_owned(),
                source_step_seqs: vec![3]
            },
        ]
    );
}

/// An unknown field is refused with its path.
#[test]
fn an_unknown_field_is_refused_with_its_path() {
    let mut text = every_kind();
    text["nodes"][0]["body"]["TASK"]["max_atempts"] = json!(3);
    assert_eq!(
        refused_at(&text),
        (
            "nodes[0].body.TASK.max_atempts".to_owned(),
            "the field is not part of the form".to_owned()
        )
    );
    let mut text = every_kind();
    text["extra"] = json!(1);
    assert_eq!(refused_at(&text).0, "extra");
}

/// A signal wait names its match key by its text: the core digests it, so no
/// host computes a digest. A wait of a signal that takes no key has the key
/// `null`, and the digest member of the earlier form is not part of the form.
#[test]
fn a_signal_wait_names_its_match_key_by_text_and_the_core_digests_it() {
    let signal_wait_of = |body: Value| {
        let mut text = every_kind();
        text["nodes"][2]["body"] = body;
        parse(&text)
    };
    let keyed = signal_wait_of(signal_wait_body()).expect("a keyed wait parses");
    let GraphNodeKind::SignalWait(wait) = &keyed.nodes[2].kind else {
        panic!("node 2 is a signal wait");
    };
    assert_eq!(
        wait.match_key,
        WaitMatchKey::Given {
            digest: crate::workflow_engine::signals::signal_match_key_digest("order-7"),
        }
    );

    let mut body = signal_wait_body();
    body["SIGNAL_WAIT"]["match_key"] = json!({"declared": "NOT_TAKEN", "key": null});
    let unkeyed = signal_wait_of(body).expect("a wait with no key parses");
    let GraphNodeKind::SignalWait(wait) = &unkeyed.nodes[2].kind else {
        panic!("node 2 is a signal wait");
    };
    assert_eq!(wait.match_key_rule, MatchKeyRule::NotTaken);
    assert_eq!(wait.match_key, WaitMatchKey::NotGiven);

    let mut body = signal_wait_body();
    body["SIGNAL_WAIT"]["match_key_digest"] = json!("00000000-0000-0000-0000-0000000000aa");
    let mut text = every_kind();
    text["nodes"][2]["body"] = body;
    assert_eq!(
        refused_at(&text).0,
        "nodes[2].body.SIGNAL_WAIT.match_key_digest"
    );
}

/// A signal wait whose match key does not have the form of its declaration is a
/// problem of the graph, with the code of its cause.
#[test]
fn a_signal_wait_of_the_wrong_match_key_form_is_a_problem_of_the_graph() {
    for (match_key, refused, code) in [
        (
            json!({"declared": "REQUIRED", "key": null}),
            MatchKeyRefused::Missing,
            "SIGNAL_MATCH_KEY_MISSING",
        ),
        (
            json!({"declared": "NOT_TAKEN", "key": "order-7"}),
            MatchKeyRefused::NotTaken,
            "SIGNAL_MATCH_KEY_NOT_TAKEN",
        ),
    ] {
        let mut text = every_kind();
        text["nodes"][2]["body"]["SIGNAL_WAIT"]["match_key"] = match_key;
        let graph = parse(&text).expect("the form is right");
        let problems = validate_graph_blueprint(&graph).expect_err("a refused graph");
        let expected = GraphValidationProblem::SignalWaitMatchKeyRefused {
            step_seq: 3,
            refused,
        };
        assert_eq!(expected.code(), code);
        assert_eq!(problems, vec![expected]);
    }
}

/// The size of a match key is 1 to 255 bytes, as for a send. A key of another
/// size matches no signal, so the graph is refused; the sizes at both ends pass.
#[test]
fn a_signal_wait_with_a_match_key_of_a_wrong_size_is_a_problem_of_the_graph() {
    let with_key = |key: String| {
        let mut text = every_kind();
        text["nodes"][2]["body"]["SIGNAL_WAIT"]["match_key"] =
            json!({"declared": "REQUIRED", "key": key});
        validate_graph_blueprint(&parse(&text).expect("the form is right"))
    };
    for bytes in [0, 256] {
        let expected =
            GraphValidationProblem::SignalWaitMatchKeySizeOutOfRange { step_seq: 3, bytes };
        assert_eq!(expected.code(), "SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE");
        assert_eq!(with_key("k".repeat(bytes)), Err(vec![expected]));
    }
    // 128 characters of two bytes each: the bound counts bytes.
    assert!(with_key("é".repeat(128)).is_err());
    assert_eq!(with_key("k".to_owned()), Ok(()));
    assert_eq!(with_key("k".repeat(255)), Ok(()));
}

/// A missing field is refused with its path, and a field that the form
/// allows to hold `null` is still required.
#[test]
fn a_missing_field_is_refused_with_its_path() {
    let mut text = every_kind();
    text["nodes"][2]
        .as_object_mut()
        .expect("an object")
        .remove("waits_for");
    assert_eq!(
        refused_at(&text),
        (
            "nodes[2].waits_for".to_owned(),
            "the field is missing".to_owned()
        )
    );
    let mut text = every_kind();
    text["nodes"][0]["body"]["TASK"]
        .as_object_mut()
        .expect("an object")
        .remove("publish_as");
    assert_eq!(
        refused_at(&text),
        (
            "nodes[0].body.TASK.publish_as".to_owned(),
            "the field is missing".to_owned()
        )
    );
    let mut text = every_kind();
    text["end"]
        .as_object_mut()
        .expect("an object")
        .remove("output_step_seq");
    assert_eq!(refused_at(&text).0, "end.output_step_seq");
}

/// A value that its field cannot hold is refused at the field, and the cause
/// never holds the value.
#[test]
fn a_value_out_of_its_field_is_refused_without_the_value() {
    let mut text = every_kind();
    text["nodes"][0]["body"]["TASK"]["priority_override"] = json!(40_000);
    let (path, cause) = refused_at(&text);
    assert_eq!(path, "nodes[0].body.TASK.priority_override");
    assert!(!cause.contains("40000"), "{cause}");
    let mut text = every_kind();
    text["nodes"][1]["body"]["SLEEP"]["target"]["AFTER_DURATION"]["duration_micros"] =
        json!("secret-text");
    let (path, cause) = refused_at(&text);
    assert_eq!(
        path,
        "nodes[1].body.SLEEP.target.AFTER_DURATION.duration_micros"
    );
    assert!(!cause.contains("secret-text"), "{cause}");
}

/// A run limit key that is not strict JSON of a user value is refused at its
/// field, and the cause never holds the key: the key digest reads only the
/// bytes that a send of the same key carries.
#[test]
fn a_limit_key_that_is_not_strict_json_is_refused_without_the_key() {
    for key in ["acme-secret", "{\"a\":1,\"a\":2}", "\"acme-secret"] {
        let mut text = every_kind();
        text["nodes"][0]["body"]["TASK"]["limit_key_json"] = json!(key);
        let (path, cause) = refused_at(&text);
        assert_eq!(path, "nodes[0].body.TASK.limit_key_json");
        assert!(!cause.contains("acme-secret"), "{cause}");
    }
}

/// A blueprint of the form before the task node lost `max_attempts` is
/// refused: the member is unknown to the form, and the version number is
/// not the one version this core reads.
#[test]
fn an_old_form_blueprint_with_max_attempts_is_refused() {
    let mut text = every_kind();
    text["nodes"][0]["body"]["TASK"]["max_attempts"] = json!(1);
    assert_eq!(
        refused_at(&text),
        (
            "nodes[0].body.TASK.max_attempts".to_owned(),
            "the field is not part of the form".to_owned()
        )
    );
    let mut old = every_kind();
    old["data_version"] = json!(GRAPH_BLUEPRINT_DATA_VERSION - 1);
    old["nodes"][0]["body"]["TASK"]["max_attempts"] = json!(1);
    assert_eq!(refused_at(&old).0, "data_version");
}

/// A kind that the form does not name, and a version that is not the one
/// version, are refused.
#[test]
fn an_unnamed_kind_and_another_version_are_refused() {
    let mut text = every_kind();
    text["nodes"][1]["body"] = json!({"NAP": {}});
    assert_eq!(
        refused_at(&text),
        (
            "nodes[1].body.NAP".to_owned(),
            "the kind is not part of the form".to_owned()
        )
    );
    for other in [
        1,
        GRAPH_BLUEPRINT_DATA_VERSION - 1,
        GRAPH_BLUEPRINT_DATA_VERSION + 1,
    ] {
        let mut text = every_kind();
        text["data_version"] = json!(other);
        assert_eq!(refused_at(&text).0, "data_version");
    }
}

/// A text that is not JSON, and a text with more after the document, are
/// refused at the document.
#[test]
fn a_text_that_is_not_one_document_is_refused() {
    let broken = parse_graph_blueprint_data(&format!(
        "{{\"data_version\": {GRAPH_BLUEPRINT_DATA_VERSION},"
    ))
    .expect_err("refused");
    assert_eq!(broken.field_path(), ".");
    let more = format!("{} {{}}", every_kind());
    let trailing = parse_graph_blueprint_data(&more).expect_err("refused");
    assert_eq!(trailing.field_path(), ".");
}

/// A text above the text bound is refused before it is read.
#[test]
fn a_text_above_the_bound_is_refused() {
    let text = " ".repeat(GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM + 1);
    assert_eq!(
        parse_graph_blueprint_data(&text),
        Err(GraphBlueprintDataRefused::TextTooLong {
            length: GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM + 1,
            maximum: GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM,
        })
    );
}

/// Task and child node deadlines parse cleanly from graph blueprint JSON, and
/// missing or zero-duration deadlines are refused.
#[test]
fn task_and_child_node_deadlines_parse_and_validate() {
    let blueprint = parse_graph_blueprint_data(&every_kind().to_string()).expect("valid blueprint");
    let GraphNodeKind::Task(task) = &blueprint.nodes[0].kind else {
        panic!("node 0 must be a task");
    };
    assert_eq!(
        task.deadline,
        Some(TaskSendDeadline::AfterDue {
            duration: Duration::from_secs(12),
            scope: DeadlineScope::BeforeEveryAttempt,
        })
    );
    let GraphNodeKind::ChildWorkflow(child) = &blueprint.nodes[3].kind else {
        panic!("node 3 must be a child workflow");
    };
    assert_eq!(
        child.deadline,
        ChildRunDeadline::AfterDue(Duration::from_secs(60))
    );
    assert!(validate_graph_blueprint(&blueprint).is_ok());

    let mut zero_child = every_kind();
    zero_child["nodes"][3]["body"]["CHILD_WORKFLOW"]["deadline"] =
        json!({"AFTER_DUE": {"micros": 0}});
    let parsed_zero = parse_graph_blueprint_data(&zero_child.to_string()).expect("parses");
    let problems = validate_graph_blueprint(&parsed_zero).expect_err("zero deadline refused");
    assert!(problems.contains(
        &crate::workflow_engine::graph_runtime::GraphValidationProblem::InvalidDeadline {
            step_seq: 4,
            duration: Duration::ZERO,
        }
    ));

    let mut version_child = every_kind();
    version_child["nodes"][0]["body"]["TASK"]["deadline"] = json!(null);
    version_child["nodes"][3]["body"]["CHILD_WORKFLOW"]["deadline"] = json!("OF_VERSION");
    let parsed_defaults =
        parse_graph_blueprint_data(&version_child.to_string()).expect("parses defaults");
    let GraphNodeKind::Task(task_none) = &parsed_defaults.nodes[0].kind else {
        panic!("node 0 must be a task");
    };
    assert_eq!(task_none.deadline, None);
    let GraphNodeKind::ChildWorkflow(child_ver) = &parsed_defaults.nodes[3].kind else {
        panic!("node 3 must be a child");
    };
    assert_eq!(child_ver.deadline, ChildRunDeadline::OfVersion);
}
