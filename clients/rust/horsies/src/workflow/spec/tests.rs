//! One test per refusal of `GraphWorkflowSpecBuilder::finish` and
//! `finish_without_output`, and the shape of a built spec.

use std::convert::Infallible;

use serde::{Deserialize, Serialize};

use super::*;
use crate::workflow::node::tests::{
    add, default_registration, task_node, test_builder, ChargeInput,
};
use crate::workflow::node::InputField;
use crate::{GraphContext, TaskOutcome};

/// The input of a task that takes the result of a dependency.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReportInput {
    title: String,
    total: TaskOutcome<f64, Infallible>,
}

/// The same input with the dependency's result optional.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OptionalReportInput {
    title: String,
    total: Option<TaskOutcome<f64, Infallible>>,
}

/// The input of a task that takes the workflow context.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ContextInput {
    workflow_context: GraphContext,
}

fn total<I>() -> InputField<I, TaskOutcome<f64, Infallible>> {
    InputField::raw("total")
}

fn title<I>() -> InputField<I, String> {
    InputField::raw("title")
}

fn charge() -> TaskNode<f64, ChargeInput> {
    task_node::<f64, ChargeInput>("charge")
        .set_input(ChargeInput {
            order_id: 7,
            amount: 9.5,
        })
        .unwrap()
}

fn report() -> TaskNode<String, ReportInput> {
    task_node::<String, ReportInput>("report")
        .set(title(), "daily".to_owned())
        .unwrap()
}

/// The registration of a task whose input takes the workflow context.
fn context_registration() -> NodeRegistration {
    NodeRegistration {
        accepts_workflow_context: true,
        ..default_registration()
    }
}

fn refusal(builder: GraphWorkflowSpecBuilder) -> HorsiesError {
    builder.finish_without_output().unwrap_err()
}

/// The spec of `builder`, with no output node, in its untyped form.
fn built(builder: GraphWorkflowSpecBuilder) -> BuiltSpec {
    builder.finish_without_output().unwrap().into_built()
}

fn code_of(builder: GraphWorkflowSpecBuilder) -> Option<HorsiesErrorCode> {
    refusal(builder).code
}

#[test]
fn a_chain_builds_with_auto_node_ids() {
    let mut builder = test_builder("daily report");
    let charged = add(&mut builder, charge());
    let reported = add(&mut builder, report().arg_from(total(), charged));
    let spec: GraphWorkflowSpec<String> = builder.finish(reported).unwrap();
    assert_eq!(spec.name(), "daily report");
    assert_eq!(
        spec.node_ids().collect::<Vec<_>>(),
        vec!["daily_report:0", "daily_report:1"]
    );
    assert_eq!(spec.key(reported).unwrap().node_id(), "daily_report:1");
    assert_eq!(spec.built().nodes[1].dependencies, vec![0]);
    assert_eq!(spec.built().nodes[1].args_from.get("total"), Some(&0));
    assert!(matches!(spec.built().output, SpecOutput::Node { index: 1 }));
    assert_eq!(spec.on_error(), OnError::Fail);
}

#[test]
fn an_empty_name_is_refused() {
    let mut builder = test_builder(" ");
    add(&mut builder, charge());
    assert_eq!(code_of(builder), Some(HorsiesErrorCode::GraphBuilderNoName));
}

#[test]
fn a_spec_without_a_node_is_refused() {
    assert_eq!(
        code_of(test_builder("empty")),
        Some(HorsiesErrorCode::GraphNoNodes)
    );
}

#[test]
fn more_nodes_than_the_limit_are_refused() {
    let mut builder = test_builder("wide");
    for _ in 0..=MAX_GRAPH_NODES {
        add(&mut builder, charge());
    }
    let refused = refusal(builder);
    assert_eq!(refused.code, Some(HorsiesErrorCode::GraphTooManyNodes));
    assert_eq!(HorsiesErrorCode::GraphTooManyNodes.as_code_str(), "HRS-038");
    assert!(refused.message.contains("10001 nodes"), "{refused}");
}

#[test]
fn an_invalid_node_id_is_refused() {
    let mut builder = test_builder("ids");
    add(&mut builder, charge().node_id("has space"));
    assert_eq!(code_of(builder), Some(HorsiesErrorCode::GraphInvalidNodeId));
    let mut builder = test_builder("ids");
    add(
        &mut builder,
        charge().node_id("x".repeat(MAX_NODE_ID_LENGTH + 1)),
    );
    assert_eq!(code_of(builder), Some(HorsiesErrorCode::GraphInvalidNodeId));
    let mut builder = test_builder("ids");
    add(&mut builder, charge().node_id("step-1:sub_task.v2"));
    let spec = builder.finish_without_output().unwrap();
    assert_eq!(
        spec.node_ids().collect::<Vec<_>>(),
        vec!["step-1:sub_task.v2"]
    );
}

/// A refusal of the first gate stops the build: the second gate does not
/// run, so its refusals are not reported.
#[test]
fn a_refusal_of_the_first_gate_stops_the_second_gate() {
    let mut builder = test_builder("gates");
    add(&mut builder, charge().node_id("has space").priority(0));
    let refused = refusal(builder);
    assert_eq!(refused.code, Some(HorsiesErrorCode::GraphInvalidNodeId));
    assert!(refused.notes.is_empty(), "{refused}");
}

#[test]
fn a_repeated_node_id_is_refused() {
    let mut builder = test_builder("ids");
    add(&mut builder, charge().node_id("same"));
    add(&mut builder, charge().node_id("same"));
    assert_eq!(
        code_of(builder),
        Some(HorsiesErrorCode::GraphDuplicateNodeId)
    );
}

#[test]
fn a_reference_of_another_builder_is_refused() {
    let mut other = test_builder("other");
    let foreign = add(&mut other, charge());
    let mut builder = test_builder("main");
    add(&mut builder, charge());
    add(&mut builder, report().arg_from(total(), foreign));
    assert_eq!(
        code_of(builder),
        Some(HorsiesErrorCode::GraphInvalidDependency)
    );

    let mut builder = test_builder("main");
    add(&mut builder, charge());
    assert_eq!(
        builder.finish(foreign).unwrap_err().code,
        Some(HorsiesErrorCode::GraphInvalidOutput)
    );

    let mut builder = test_builder("main");
    add(&mut builder, charge());
    builder.success_policy(SuccessPolicy::new(vec![SuccessCase::new([foreign])]));
    assert_eq!(
        code_of(builder),
        Some(HorsiesErrorCode::GraphInvalidSuccessPolicy)
    );
}

#[test]
fn a_context_source_outside_the_dependencies_is_refused() {
    let mut builder = test_builder("ctx");
    let charged = add(&mut builder, charge());
    let node = task_node::<u32, ContextInput>("summarize").graph_context_from([charged]);
    builder.add_task(node, context_registration());
    assert_eq!(
        code_of(builder),
        Some(HorsiesErrorCode::GraphInvalidContextFrom)
    );
}

#[test]
fn a_context_for_a_task_that_takes_none_is_refused() {
    let mut builder = test_builder("ctx");
    let charged = add(&mut builder, charge());
    add(
        &mut builder,
        task_node::<u32, ContextInput>("summarize")
            .waits_for(charged)
            .graph_context_from([charged]),
    );
    let refused = refusal(builder);
    assert!(
        refused.code == Some(HorsiesErrorCode::GraphContextParameterMissing)
            || refused
                .notes
                .iter()
                .any(|note| note
                    .contains(HorsiesErrorCode::GraphContextParameterMissing.as_code_str())),
        "{refused}"
    );
}

#[test]
fn a_task_that_takes_the_context_gets_it_in_the_check() {
    let mut builder = test_builder("ctx");
    let charged = add(&mut builder, charge());
    let node = task_node::<u32, ContextInput>("summarize")
        .waits_for(charged)
        .graph_context_from([charged]);
    builder.add_task(node, context_registration());
    let spec = built(builder);
    assert_eq!(
        spec.nodes[1].workflow_context_from,
        vec!["ctx:0".to_owned()]
    );
}

#[test]
fn a_quorum_outside_its_bounds_is_refused() {
    let mut builder = test_builder("join");
    let charged = add(&mut builder, charge());
    add(&mut builder, charge().waits_for(charged).join_quorum(0));
    assert_eq!(code_of(builder), Some(HorsiesErrorCode::GraphInvalidJoin));
    let mut builder = test_builder("join");
    let charged = add(&mut builder, charge());
    add(&mut builder, charge().waits_for(charged).join_quorum(2));
    assert_eq!(code_of(builder), Some(HorsiesErrorCode::GraphInvalidJoin));
    // A quorum node with no dependency can never meet its quorum.
    let mut builder = test_builder("join");
    add(&mut builder, charge());
    add(&mut builder, charge().join_quorum(1));
    assert_eq!(code_of(builder), Some(HorsiesErrorCode::GraphInvalidJoin));
}

/// `AllowFailed::Only` lists at least one node (`HRS-042`).
#[test]
fn allow_failed_only_with_no_node_is_refused() {
    let mut builder = test_builder("tolerance");
    let charged = add(&mut builder, charge());
    add(
        &mut builder,
        charge()
            .waits_for(charged)
            .allow_failed_dependencies(AllowFailed::Only(Vec::new())),
    );
    assert_eq!(
        code_of(builder),
        Some(HorsiesErrorCode::GraphAllowFailedOnlyEmpty)
    );
}

/// `AllowFailed::Only` needs join all (`HRS-040`); `All` on an `any` join
/// is accepted.
#[test]
fn allow_failed_only_on_a_join_that_is_not_all_is_refused() {
    let mut builder = test_builder("tolerance");
    let charged = add(&mut builder, charge());
    add(
        &mut builder,
        charge()
            .waits_for(charged)
            .join_any()
            .allow_failed_dependencies(AllowFailed::Only(vec![charged.into()])),
    );
    assert_eq!(
        code_of(builder),
        Some(HorsiesErrorCode::GraphAllowFailedOnlyRequiresJoinAll)
    );

    let mut builder = test_builder("tolerance");
    let charged = add(&mut builder, charge());
    add(
        &mut builder,
        charge()
            .waits_for(charged)
            .join_any()
            .allow_failed_dependencies(AllowFailed::All),
    );
    let _spec = builder.finish_without_output().unwrap();
}

/// Each node that `AllowFailed::Only` lists is a dependency of the node
/// (`HRS-041`).
#[test]
fn allow_failed_only_of_a_node_that_is_not_a_dependency_is_refused() {
    let mut builder = test_builder("tolerance");
    let charged = add(&mut builder, charge());
    let other = add(&mut builder, charge());
    add(
        &mut builder,
        charge()
            .waits_for(charged)
            .allow_failed_dependencies(AllowFailed::Only(vec![other.into()])),
    );
    let refused = refusal(builder);
    assert_eq!(
        refused.code,
        Some(HorsiesErrorCode::GraphAllowFailedOnlyNotADependency)
    );
    assert!(refused.to_string().contains("tolerance:1"), "{refused}");
}

/// A node of another spec builder in `AllowFailed::Only` is a reference of
/// another builder (`HRS-006`).
#[test]
fn allow_failed_only_of_another_builder_is_refused() {
    let mut other = test_builder("other");
    let foreign = add(&mut other, charge());
    let mut builder = test_builder("tolerance");
    let charged = add(&mut builder, charge());
    add(
        &mut builder,
        charge()
            .waits_for(charged)
            .allow_failed_dependencies(AllowFailed::Only(vec![foreign.into()])),
    );
    assert_eq!(
        code_of(builder),
        Some(HorsiesErrorCode::GraphInvalidDependency)
    );
}

/// The built tolerance of `AllowFailed::Only` holds the node indexes in
/// ascending order, each once; `None` and `All` map one to one.
#[test]
fn allow_failed_only_is_built_as_sorted_indexes_without_repeats() {
    let mut builder = test_builder("tolerance");
    let first = add(&mut builder, charge());
    let second = add(&mut builder, charge());
    add(
        &mut builder,
        charge()
            .waits_for(first)
            .waits_for(second)
            .allow_failed_dependencies(AllowFailed::Only(vec![
                second.into(),
                first.into(),
                second.into(),
            ])),
    );
    add(
        &mut builder,
        charge()
            .waits_for(first)
            .allow_failed_dependencies(AllowFailed::All),
    );
    let spec = built(builder);
    assert_eq!(spec.nodes[0].allow_failed_dependencies, NodeTolerance::None);
    assert_eq!(
        spec.nodes[2].allow_failed_dependencies,
        NodeTolerance::Only(vec![0, 1])
    );
    assert_eq!(spec.nodes[3].allow_failed_dependencies, NodeTolerance::All);
}

#[test]
fn an_any_join_needs_a_default_for_each_result_member() {
    let mut builder = test_builder("join");
    let charged = add(&mut builder, charge());
    add(&mut builder, report().arg_from(total(), charged).join_any());
    assert_eq!(code_of(builder), Some(HorsiesErrorCode::GraphInvalidJoin));

    let mut builder = test_builder("join");
    let charged = add(&mut builder, charge());
    add(
        &mut builder,
        task_node::<String, OptionalReportInput>("report")
            .set(title(), "daily".to_owned())
            .unwrap()
            .arg_from(total(), charged)
            .join_any(),
    );
    let _spec = builder.finish_without_output().unwrap();
}

#[test]
fn a_priority_outside_1_to_100_is_refused() {
    for priority in [0, 101] {
        let mut builder = test_builder("priority");
        add(&mut builder, charge().priority(priority));
        assert_eq!(
            code_of(builder),
            Some(HorsiesErrorCode::GraphInvalidPriority),
            "{priority}"
        );
    }
    let mut builder = test_builder("priority");
    add(&mut builder, charge().priority(1));
    let _spec = builder.finish_without_output().unwrap();
}

#[test]
fn a_success_policy_without_a_case_or_a_required_node_is_refused() {
    let mut builder = test_builder("policy");
    add(&mut builder, charge());
    builder.success_policy(SuccessPolicy::new(Vec::new()));
    assert_eq!(
        code_of(builder),
        Some(HorsiesErrorCode::GraphInvalidSuccessPolicy)
    );
    let mut builder = test_builder("policy");
    add(&mut builder, charge());
    builder.success_policy(SuccessPolicy::new(vec![SuccessCase::new(
        Vec::<NodeRef>::new(),
    )]));
    let refused = refusal(builder);
    assert_eq!(
        refused.code,
        Some(HorsiesErrorCode::GraphInvalidSuccessPolicy)
    );
    assert!(
        refused
            .message
            .contains("SuccessCase[0] has no required node"),
        "{refused}"
    );
}

#[test]
fn a_success_policy_lowers_to_indexes() {
    let mut builder = test_builder("policy");
    let first = add(&mut builder, charge());
    let second = add(&mut builder, charge());
    builder.success_policy(SuccessPolicy::new(vec![SuccessCase::new([first])]).optional([second]));
    let spec = built(builder);
    assert_eq!(
        spec.success_policy,
        Some(SpecSuccessPolicy {
            cases: vec![vec![0]],
            optional: vec![1],
        })
    );
}

#[test]
fn a_static_member_that_args_from_also_names_is_refused() {
    let mut builder = test_builder("overlap");
    let charged = add(&mut builder, charge());
    add(
        &mut builder,
        report()
            .input_json(r#"{"title": "daily", "total": 1}"#)
            .unwrap()
            .arg_from(total(), charged),
    );
    assert_eq!(
        code_of(builder),
        Some(HorsiesErrorCode::GraphInputArgsFromOverlap)
    );
}

/// #571: a member that binds to no field of the input type.
#[test]
fn a_member_that_binds_to_no_field_is_refused() {
    let mut builder = test_builder("keys");
    add(
        &mut builder,
        task_node::<f64, ChargeInput>("charge")
            .input_json(r#"{"order_id": 1, "amount": 2.0, "amonut": 3}"#)
            .unwrap(),
    );
    assert_eq!(code_of(builder), Some(HorsiesErrorCode::GraphUnknownInput));
}

/// The input of a task whose types do not refuse an unknown key on read
/// (no `deny_unknown_fields`), as a user's types may be.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct ShipInput {
    label: String,
    options: ShipOptions,
    parcels: Vec<Parcel>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct ShipOptions {
    #[serde(default)]
    retries: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Parcel {
    weight: u32,
}

/// The refusal of a spec with one node of [`ShipInput`] whose input text is
/// `input`.
fn ship_refusal(input: &str) -> HorsiesError {
    let mut builder = test_builder("ship");
    add(
        &mut builder,
        task_node::<u32, ShipInput>("ship")
            .input_json(input)
            .unwrap(),
    );
    refusal(builder)
}

/// #571: a member that binds to no field of an input type that reads an
/// unknown key without an error (Python `extra='forbid'`).
#[test]
fn a_member_that_a_lenient_input_type_does_not_read_is_refused() {
    let refused = ship_refusal(r#"{"label": "a", "options": {}, "parcels": [], "lable": "b"}"#);
    assert_eq!(refused.code, Some(HorsiesErrorCode::GraphUnknownInput));
    assert!(refused.message.contains("lable"), "{refused}");
}

/// #571: a key inside a nested object that binds to no field, named by its
/// key path. Python's strict encode of the member's value refuses it with
/// `HRS-031`.
#[test]
fn a_nested_member_that_binds_to_no_field_is_refused_with_its_key_path() {
    let refused = ship_refusal(r#"{"label": "a", "options": {"retriess": 3}, "parcels": []}"#);
    assert_eq!(
        refused.code,
        Some(HorsiesErrorCode::GraphInputNotSerializable)
    );
    assert!(refused.message.contains("options.retriess"), "{refused}");
}

/// #571: a key inside an element of a list that binds to no field, named by
/// its key path, with `HRS-031`.
#[test]
fn a_list_element_member_that_binds_to_no_field_is_refused_with_its_key_path() {
    let refused =
        ship_refusal(r#"{"label": "a", "options": {}, "parcels": [{"weight": 1, "wieght": 2}]}"#);
    assert_eq!(
        refused.code,
        Some(HorsiesErrorCode::GraphInputNotSerializable)
    );
    assert!(refused.message.contains("parcels[0].wieght"), "{refused}");
}

/// The input of a task whose nested type refuses an unknown key on read
/// (`deny_unknown_fields`), so serde refuses the key before the compare.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StrictShipInput {
    label: String,
    options: StrictShipOptions,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StrictShipOptions {
    retries: u32,
}

/// #571: a key that serde refuses inside a nested object is `HRS-031` with
/// its key path; at the top level it is `HRS-019`.
#[test]
fn a_key_that_a_strict_type_refuses_has_the_code_of_its_depth() {
    let strict_refusal = |input: &str| {
        let mut builder = test_builder("ship");
        add(
            &mut builder,
            task_node::<u32, StrictShipInput>("ship")
                .input_json(input)
                .unwrap(),
        );
        refusal(builder)
    };
    let nested = strict_refusal(r#"{"label": "a", "options": {"retries": 1, "retriess": 3}}"#);
    assert_eq!(
        nested.code,
        Some(HorsiesErrorCode::GraphInputNotSerializable)
    );
    assert!(nested.message.contains("options.retriess"), "{nested}");
    let top = strict_refusal(r#"{"label": "a", "options": {"retries": 1}, "lable": "b"}"#);
    assert_eq!(top.code, Some(HorsiesErrorCode::GraphUnknownInput));
    assert!(top.message.contains("lable"), "{top}");
}

/// A member of the input of a task with no parameters binds to no
/// parameter: `HRS-019`, as Python's check of the parameter names.
#[test]
fn a_member_of_the_input_of_a_task_with_no_parameters_is_refused() {
    let mut builder = test_builder("unit");
    add(
        &mut builder,
        task_node::<u32, ()>("tick")
            .input_json(r#"{"count": 1}"#)
            .unwrap(),
    );
    assert_eq!(code_of(builder), Some(HorsiesErrorCode::GraphUnknownInput));
}

/// #572: a node whose static input misses a field of its input type.
#[test]
fn a_missing_field_is_refused() {
    let mut builder = test_builder("missing");
    add(&mut builder, task_node::<f64, ChargeInput>("charge"));
    assert_eq!(
        code_of(builder),
        Some(HorsiesErrorCode::GraphMissingRequiredInput)
    );
    let mut builder = test_builder("missing");
    let charged = add(&mut builder, charge());
    add(
        &mut builder,
        task_node::<String, ReportInput>("report").arg_from(total(), charged),
    );
    assert_eq!(
        code_of(builder),
        Some(HorsiesErrorCode::GraphMissingRequiredInput)
    );
}

/// The refusal of a spec with one node of `I` whose input text is `input`.
fn input_refusal<I>(input: &str) -> HorsiesError
where
    I: Serialize + serde::de::DeserializeOwned + 'static,
{
    let mut builder = test_builder("ship");
    add(
        &mut builder,
        task_node::<u32, I>("ship").input_json(input).unwrap(),
    );
    refusal(builder)
}

/// #1734: a field of the input itself that has no value (depth 0) is
/// `HRS-020`, as Python's check of the parameters.
#[test]
fn a_missing_field_of_the_input_is_refused_with_hrs_020() {
    let refused = input_refusal::<StrictShipInput>(r#"{"options": {"retries": 1}}"#);
    assert_eq!(
        refused.code,
        Some(HorsiesErrorCode::GraphMissingRequiredInput)
    );
    assert!(
        refused.message.contains(".: missing field `label`"),
        "{refused}"
    );
}

/// #1734: a field missing inside a member's value (depth 1, the path of
/// the member) is `HRS-031`, as Python's strict encode of the value.
#[test]
fn a_missing_field_of_a_member_s_value_is_refused_with_hrs_031() {
    let refused = input_refusal::<StrictShipInput>(r#"{"label": "a", "options": {}}"#);
    assert_eq!(
        refused.code,
        Some(HorsiesErrorCode::GraphInputNotSerializable)
    );
    assert!(
        refused.message.contains("options: missing field `retries`"),
        "{refused}"
    );
}

/// #1734: a field missing inside an element of a member's list (depth 2,
/// the path of the element) is `HRS-031`.
#[test]
fn a_missing_field_of_a_list_element_is_refused_with_hrs_031() {
    let refused = input_refusal::<ShipInput>(r#"{"label": "a", "options": {}, "parcels": [{}]}"#);
    assert_eq!(
        refused.code,
        Some(HorsiesErrorCode::GraphInputNotSerializable)
    );
    assert!(
        refused
            .message
            .contains("parcels[0]: missing field `weight`"),
        "{refused}"
    );
}

#[test]
fn a_member_of_another_type_is_refused() {
    let mut builder = test_builder("types");
    add(
        &mut builder,
        task_node::<f64, ChargeInput>("charge")
            .input_json(r#"{"order_id": "seven", "amount": 2.0}"#)
            .unwrap(),
    );
    assert_eq!(
        code_of(builder),
        Some(HorsiesErrorCode::GraphInputNotSerializable)
    );
}

#[test]
fn a_task_with_no_parameters_takes_an_empty_input() {
    let mut builder = test_builder("unit");
    add(&mut builder, task_node::<u32, ()>("tick"));
    let spec = built(builder);
    let SpecBody::Task { input, .. } = &spec.nodes[0].body else {
        panic!("a task node");
    };
    assert_eq!(input.to_text(), "{}");
}

#[test]
fn every_refusal_of_the_second_gate_is_reported() {
    let mut builder = test_builder("many");
    let charged = add(&mut builder, charge().priority(0));
    add(&mut builder, charge().waits_for(charged).join_quorum(5));
    let refused = refusal(builder);
    assert_eq!(refused.code, None, "{refused}");
    assert_eq!(refused.notes.len(), 2, "{refused}");
}

/// #575: the output of a spec is the node that `finish` names, and a spec
/// of `finish_without_output` has none. The output type is the type
/// parameter of `GraphWorkflowSpec`: a mismatch is a compile error (the
/// compile-fail cases of the macros crate).
#[test]
fn the_output_is_the_node_that_finish_names() {
    let mut builder = test_builder("out");
    add(&mut builder, charge());
    let charged = add(&mut builder, charge());
    let spec: GraphWorkflowSpec<f64> = builder.finish(charged).unwrap();
    assert!(matches!(spec.built().output, SpecOutput::Node { index: 1 }));

    let mut builder = test_builder("no output");
    add(&mut builder, charge());
    let spec: GraphWorkflowSpec<NoGraphOutput> = builder.finish_without_output().unwrap();
    assert!(matches!(spec.built().output, SpecOutput::NoOutput));
    assert_eq!(spec.built().success_policy, None);
}

#[test]
fn a_key_of_another_builder_is_none() {
    let mut other = test_builder("other");
    let foreign = add(&mut other, charge());
    let mut builder = test_builder("main");
    add(&mut builder, charge());
    let spec = builder.finish_without_output().unwrap();
    assert!(spec.key(foreign).is_none());
}

/// Python `test_workflow_models.py::TestNodeIdFromText` (spaces, valid
/// characters, invalid characters, mixed input, empty result, the node id
/// pattern), and a letter outside ASCII, which Python's
/// `[^A-Za-z0-9_\-:.]` removes.
#[test]
fn slugify_keeps_the_node_id_characters() {
    let cases = [
        ("daily report", "daily_report"),
        ("a/b*c", "abc"),
        ("***", "_"),
        ("v1.2:x-y", "v1.2:x-y"),
        ("Hello World", "Hello_World"),
        ("My Workflow Name", "My_Workflow_Name"),
        ("task:v2.0", "task:v2.0"),
        ("my-task-name", "my-task-name"),
        ("prefix.suffix", "prefix.suffix"),
        ("Hello!World", "HelloWorld"),
        ("test@#$%chars", "testchars"),
        ("parentheses(removed)", "parenthesesremoved"),
        ("My App: v2.0!", "My_App:_v2.0"),
        ("Company Name (Inc.)", "Company_Name_Inc."),
        ("my flow/v2.0", "my_flowv2.0"),
        ("!@#$%", "_"),
        ("", "_"),
        ("caf\u{e9}", "caf"),
    ];
    for (name, slug) in cases {
        assert_eq!(node_id_from_text(name), slug, "{name:?}");
        assert!(is_valid_node_id(&node_id_from_text(name)), "{name:?}");
    }
}
