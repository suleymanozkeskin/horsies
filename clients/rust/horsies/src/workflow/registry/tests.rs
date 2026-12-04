//! The registry: registration refusals, the typed lookup, the check of a
//! spec against the registered builders, the child builds it answers, and
//! the nesting check.

use serde::{Deserialize, Serialize};

use super::*;
use crate::workflow::node::tests::{add, task_node};
use crate::workflow::{GraphWorkflowNode, GraphWorkflowSpec, NoGraphOutput};

/// The typed functions of an app with no task: the builders here add their
/// task nodes with `add`, which needs no registration.
fn tasks() -> Arc<TaskFunctions> {
    Arc::new(TaskFunctions::new())
}

fn registry() -> WorkflowRegistry {
    WorkflowRegistry::new(AppConfig::from_database_url(
        "postgresql://localhost/horsies",
        crate::OutageTolerance::none(),
        crate::TEST_KEY_HORIZON,
    ))
}

fn codes(findings: &[HorsiesError]) -> Vec<Option<HorsiesErrorCode>> {
    findings.iter().map(|finding| finding.code).collect()
}

/// The request of the root child graph node 0 of the builder
/// `builder_name`, with the node input `node_input`.
fn child_request(builder_name: &str, node_input: &str) -> ChildSpecRequest {
    ChildSpecRequest {
        parent_workflow_id: uuid::Uuid::nil(),
        parent_workflow_name: "parent".to_owned(),
        task_index: 0,
        child_depth: 1,
        definition_key: Some(builder_name.to_owned()),
        params: horsies_core::SubWorkflowParameters::Given,
        node_input: node_input.to_owned(),
        args_from: None,
        sources: Vec::new(),
    }
}

/// The error that an answer stores on its node.
fn node_error(answer: Result<ClientChildSpec, ChildSpecUnavailable>) -> TaskError {
    let failure_result = match answer {
        Ok(ClientChildSpec::NodeFails { failure_result, .. }) => failure_result,
        other => panic!("expected the node to fail, got {other:?}"),
    };
    match serde_json::from_str::<horsies_core::TaskResult<serde_json::Value>>(&failure_result) {
        Ok(horsies_core::TaskResult::Err(error)) => error,
        other => panic!("expected an error envelope, got {other:?}"),
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Level {
    n: u32,
}

/// The result of a build of the builders here.
type Built = Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError>;

/// A spec of one task node on `builder` and, when `child` is given, one
/// child graph node of the builder named in it, with its level, after the
/// task (`waits` true) or as a root.
fn spec_with(mut builder: GraphWorkflowSpecBuilder, child: Option<(&str, Level, bool)>) -> Built {
    let tick = add(&mut builder, task_node::<u32, ()>("tick"));
    if let Some((name, level, waits)) = child {
        let node = GraphWorkflowNode::<Level, NoGraphOutput>::of_builder(name).set_input(level)?;
        let node = match waits {
            true => node.waits_for(tick),
            false => node,
        };
        builder.graph_workflow(node);
    }
    builder.finish_without_output()
}

/// The builder `name` with the input `Level` and the build `build`.
fn level_builder(
    name: &str,
    build: impl Fn(GraphWorkflowSpecBuilder, Level) -> Built + Send + Sync + 'static,
) -> RegisteredBuilder {
    RegisteredBuilder::of::<Level, NoGraphOutput>(name, &tasks(), Arc::new(build))
        .expect("a builder with input builds nothing at its registration")
}

/// The builder `name` without input and the build `build`.
fn unit_builder(
    name: &str,
    build: impl Fn(GraphWorkflowSpecBuilder, ()) -> Built + Send + Sync + 'static,
) -> Result<RegisteredBuilder, HorsiesError> {
    RegisteredBuilder::of::<(), NoGraphOutput>(name, &tasks(), Arc::new(build))
}

/// A builder that includes itself with `n - 1` until 0.
fn countdown() -> RegisteredBuilder {
    level_builder("countdown", |g, level| {
        let child = match level.n {
            0 => None,
            n => Some(("countdown", Level { n: n - 1 }, false)),
        };
        spec_with(g, child)
    })
}

/// A builder that includes itself with `n + 1`, at once.
fn countup() -> RegisteredBuilder {
    level_builder("countup", |g, level| {
        spec_with(g, Some(("countup", Level { n: level.n + 1 }, false)))
    })
}

/// A builder that includes itself with the same input at once.
fn mirror() -> RegisteredBuilder {
    level_builder("mirror", |g, level| {
        spec_with(g, Some(("mirror", level, false)))
    })
}

/// A builder that includes itself with the same input after its task.
fn waiting() -> RegisteredBuilder {
    level_builder("waiting", |g, level| {
        spec_with(g, Some(("waiting", level, true)))
    })
}

/// A builder that includes itself twice, with `n + 1`, after its task: no
/// wait is skipped, so the depth limit gives no finding and the builds
/// double at each level.
fn fanout() -> RegisteredBuilder {
    level_builder("fanout", |mut g, level| {
        let tick = add(&mut g, task_node::<u32, ()>("tick"));
        for _ in 0..2 {
            let node = GraphWorkflowNode::<Level, NoGraphOutput>::of_builder("fanout")
                .set_input(Level { n: level.n + 1 })?
                .waits_for(tick);
            g.graph_workflow(node);
        }
        g.finish_without_output()
    })
}

/// A builder without input whose one node is the builder `child` with
/// `Level { n: 3 }`.
fn root(child: &'static str) -> RegisteredBuilder {
    unit_builder("root", move |mut g, ()| {
        g.graph_workflow(
            GraphWorkflowNode::<Level, NoGraphOutput>::of_builder(child)
                .set_input(Level { n: 3 })?,
        );
        g.finish_without_output()
    })
    .unwrap()
}

/// A builder without input of one task node.
fn plain(name: &str) -> RegisteredBuilder {
    unit_builder(name, |g, ()| spec_with(g, None)).unwrap()
}

/// The spec of [`root`] with the child `child`, built on its own.
fn root_spec(child: &'static str) -> BuiltSpec {
    match root(child).kind {
        BuilderKind::WithoutInput(spec) => (*spec).clone(),
        BuilderKind::WithInput(_) => unreachable!("root takes no input"),
    }
}

/// The codes of the check of the one root [`root`] with the child `child`,
/// with a walk of at most `build_bound` child builds (Python
/// `_check_one_builder(root)`). The findings of the other builders, as
/// `HRS-027` for a child builder with input and no check case, are not in
/// it.
fn root_codes(
    registry: &WorkflowRegistry,
    child: &'static str,
    build_bound: usize,
) -> Vec<Option<HorsiesErrorCode>> {
    let mut findings = Vec::new();
    registry.check_root(
        &registry.read(),
        &root_spec(child),
        build_bound,
        &mut findings,
    );
    codes(&findings)
}

/// A builder name registers once (`HRS-303`); the registry finds it by its
/// name.
#[test]
fn a_builder_registers_once_by_name() {
    let registry = registry();
    registry.register(plain("plain"), Vec::new()).unwrap();
    let again = registry.register(plain("plain"), Vec::new()).unwrap_err();
    assert_eq!(
        again.code,
        Some(HorsiesErrorCode::GraphBuilderDuplicateName)
    );
    assert!(registry.read().builders.contains_key("plain"));
}

#[test]
fn an_empty_name_is_refused() {
    let registry = registry();
    assert_eq!(
        registry
            .register(
                level_builder(" ", |g, _level| spec_with(g, None)),
                Vec::new()
            )
            .unwrap_err()
            .code,
        Some(HorsiesErrorCode::GraphBuilderNoName)
    );
}

/// The typed lookup finds a builder by its name with its input and output
/// types, and names both type pairs when they differ.
#[test]
fn the_typed_lookup_compares_the_input_and_output_types() {
    let registry = registry();
    registry.register(countdown(), Vec::new()).unwrap();
    let found = registry
        .typed_builder(
            "countdown",
            TypeTag::of::<Level>(),
            TypeTag::of::<NoGraphOutput>(),
        )
        .unwrap();
    assert_eq!(found.name, "countdown");
    assert_eq!(
        registry
            .typed_builder(
                "absent",
                TypeTag::of::<Level>(),
                TypeTag::of::<NoGraphOutput>()
            )
            .unwrap_err(),
        GraphWorkflowBuilderNotFound::NotRegistered {
            builder_name: "absent".to_owned(),
        }
    );
    match registry.typed_builder(
        "countdown",
        TypeTag::of::<()>(),
        TypeTag::of::<NoGraphOutput>(),
    ) {
        Err(GraphWorkflowBuilderNotFound::OtherTypes {
            builder_name,
            registered,
            asked,
        }) => {
            assert_eq!(builder_name, "countdown");
            assert!(registered.contains("Level"), "{registered}");
            assert!(asked.contains("()"), "{asked}");
        }
        other => panic!("expected other types, got {other:?}"),
    }
}

/// A builder without input builds its spec at its registration: a refusal
/// of the build is the refusal of the registration, and a panic is
/// `HRS-029`.
#[test]
fn a_builder_without_input_that_refuses_is_refused_at_registration() {
    let refused = unit_builder("refusing", |_g, ()| {
        Err(HorsiesError::new("no spec").with_code(HorsiesErrorCode::GraphUnregisteredTask))
    })
    .expect_err("the build refuses");
    assert_eq!(refused.code, Some(HorsiesErrorCode::GraphUnregisteredTask));
    let panicked =
        unit_builder("panicking", |_g, ()| panic!("no spec at all")).expect_err("the build panics");
    assert_eq!(panicked.code, Some(HorsiesErrorCode::GraphBuilderException));
    assert!(
        panicked.to_string().contains("no spec at all"),
        "{panicked}"
    );
}

#[test]
fn a_spec_with_an_unregistered_child_is_refused() {
    let registry = registry();
    let spec = root_spec("countdown");
    let refused = registry.prepare(&spec).unwrap_err();
    assert_eq!(
        refused.code,
        Some(HorsiesErrorCode::GraphBuilderNotRegistered)
    );
    assert!(
        refused.to_string().contains("is not registered"),
        "{refused}"
    );
    registry.register(countdown(), Vec::new()).unwrap();
    let client = registry.prepare(&spec).unwrap();
    assert_eq!(client.name(), "root");
}

/// The child builder of a node must have the node's input and output
/// types: a builder of that name with other types is refused as an
/// unregistered child, with both type pairs named.
#[test]
fn a_child_registered_with_other_types_is_refused() {
    let registry = registry();
    // The node gives `Level` to `countdown`, which is registered here
    // without input.
    registry.register(plain("countdown"), Vec::new()).unwrap();
    let refused = registry.prepare(&root_spec("countdown")).unwrap_err();
    assert_eq!(
        refused.code,
        Some(HorsiesErrorCode::GraphBuilderNotRegistered)
    );
    let text = refused.to_string();
    assert!(text.contains("is registered as"), "{text}");
    assert!(text.contains("Level"), "{text}");
}

/// The child build of each builder, found by the builder name that the
/// node stores: one with input builds from the node input; a member that
/// does not decode fails the node with `WORKER_SERIALIZATION_ERROR`, and an
/// input that does not decode as a whole with `RUN_ENQUEUE_FAILED`; one
/// without input gives its spec; an unregistered name fails the node with
/// `CHILD_GRAPH_LOAD_FAILED`.
#[test]
fn the_child_build_answers_each_builder_from_the_node_input() {
    let registry = registry();
    registry.register(countdown(), Vec::new()).unwrap();
    registry.register(plain("plain"), Vec::new()).unwrap();

    match registry.child_spec_answer(&child_request("countdown", r#"{"n": 0}"#)) {
        Ok(ClientChildSpec::Built(client)) => {
            assert_eq!(client.name(), "countdown");
            assert_eq!(client.spec().tasks.len(), 1);
        }
        other => panic!("expected the countdown child, got {other:?}"),
    }
    let member =
        node_error(registry.child_spec_answer(&child_request("countdown", r#"{"n": "zero"}"#)));
    assert_eq!(member.error_code.to_string(), "WORKER_SERIALIZATION_ERROR");
    assert!(
        member.message.as_deref().is_some_and(
            |text| text.starts_with("Typed decode of subworkflow kwargs failed for task 0: ")
        ),
        "{member}"
    );
    let whole = node_error(registry.child_spec_answer(&child_request("countdown", "{}")));
    assert_eq!(whole.error_code.to_string(), "RUN_ENQUEUE_FAILED");
    match registry.child_spec_answer(&child_request("plain", "{}")) {
        Ok(ClientChildSpec::Built(client)) => assert_eq!(client.spec().tasks.len(), 1),
        other => panic!("expected the plain child, got {other:?}"),
    }
    let absent = node_error(registry.child_spec_answer(&child_request("absent", "{}")));
    assert_eq!(absent.error_code.to_string(), "CHILD_GRAPH_LOAD_FAILED");
    assert_eq!(
        absent
            .data
            .as_ref()
            .map(|data| data.decode::<serde_json::Value>().unwrap()),
        Some(serde_json::json!({"definition_key": "absent"}))
    );
}

#[test]
fn unit_input_reads_an_empty_object() {
    assert!(decode_input::<()>("{}", &[]).is_ok());
    assert!(decode_input::<()>("null", &[]).is_ok());
    assert!(matches!(
        decode_input::<Level>("{}", &[]),
        Err(InputBuildRefused::Undecodable { .. })
    ));
}

/// The data that a node error of the request of [`child_request`] holds.
fn request_data() -> serde_json::Value {
    serde_json::json!({
        "run_id": uuid::Uuid::nil().to_string(),
        "node_index": 0,
    })
}

/// A member that no input field takes fails the node with
/// `WORKER_SERIALIZATION_ERROR` and Python's prefix (Python
/// `decode_subworkflow_kwargs`), although `Level` does not deny unknown
/// fields; the build does not run.
#[test]
fn a_member_that_no_input_field_takes_fails_the_node() {
    let registry = registry();
    registry.register(countdown(), Vec::new()).unwrap();
    let error = node_error(
        registry.child_spec_answer(&child_request("countdown", r#"{"n": 0, "colour": "red"}"#)),
    );
    assert_eq!(error.error_code.to_string(), "WORKER_SERIALIZATION_ERROR");
    assert_eq!(
        error.message.as_deref(),
        Some(
            "Typed decode of subworkflow kwargs failed for task 0: colour: unknown field `colour`"
        )
    );
    assert_eq!(
        error
            .data
            .as_ref()
            .map(|data| data.decode::<serde_json::Value>().unwrap()),
        Some(request_data())
    );
}

/// A builder without input takes no member: a member fails the node with
/// `WORKER_SERIALIZATION_ERROR`, Python's prefix, and the text of the
/// static check for a type with no fields.
#[test]
fn a_member_for_a_builder_without_input_fails_the_node() {
    let registry = registry();
    registry.register(plain("no_params"), Vec::new()).unwrap();
    let error =
        node_error(registry.child_spec_answer(&child_request("no_params", r#"{"colour": "red"}"#)));
    assert_eq!(error.error_code.to_string(), "WORKER_SERIALIZATION_ERROR");
    assert_eq!(
        error.message.as_deref(),
        Some(
            "Typed decode of subworkflow kwargs failed for task 0: colour: unknown field \
             `colour`, there are no fields"
        )
    );
    assert_eq!(
        error
            .data
            .as_ref()
            .map(|data| data.decode::<serde_json::Value>().unwrap()),
        Some(request_data())
    );
    match registry.child_spec_answer(&child_request("no_params", "{}")) {
        Ok(ClientChildSpec::Built(client)) => assert_eq!(client.name(), "no_params"),
        other => panic!("expected the no_params child, got {other:?}"),
    }
}

/// The `args_from` members hold results: the read-back compare skips them.
/// The same member as a static member is refused.
#[test]
fn the_compare_skips_the_args_from_members() {
    let text = r#"{"n": 1, "source": {"ok": 5}}"#;
    assert_eq!(
        decode_input::<Level>(text, &["source".to_owned()]).ok(),
        Some(Level { n: 1 })
    );
    assert!(matches!(
        decode_input::<Level>(text, &[]),
        Err(InputBuildRefused::Member { key, .. }) if key == "source"
    ));
}

/// The params of the decode tests: two members.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct CountAndLabel {
    count: i64,
    label: String,
}

/// A member whose value does not fit its field is refused by its key, with
/// its key path and the decode's text, never the value; the build does
/// not run.
#[test]
fn a_params_member_that_does_not_decode_is_refused_by_its_key() {
    match decode_input::<CountAndLabel>(r#"{"count":"seven","label":"a"}"#, &[]) {
        Err(InputBuildRefused::Member { key, cause }) => {
            assert_eq!(key, "count");
            assert_eq!(cause, "count: invalid type: <input>, expected i64");
        }
        other => panic!("expected a member refusal, got {other:?}"),
    }
}

/// The decode reads the members in the order of the text: of two refused
/// members, the first in the text is named, not the first in key order.
#[test]
fn the_first_refused_member_in_the_text_is_named() {
    match decode_input::<CountAndLabel>(r#"{"label":5,"count":"seven"}"#, &[]) {
        Err(InputBuildRefused::Member { key, .. }) => assert_eq!(key, "label"),
        other => panic!("expected a member refusal, got {other:?}"),
    }
}

/// The params of [`a_params_member_of_400_digits_passes_the_key_check`]: a
/// field that keeps the text of its value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct WideParams {
    amount: horsies_core::JsonText,
}

/// #1893: the static members and the read-back compare of params read
/// members as texts and parse no number, so an integer of 400 digits in a
/// `JsonText` field passes; `()` names the key of such a member.
#[test]
fn a_params_member_of_400_digits_passes_the_key_check() {
    let wide = "9".repeat(400);
    let text = format!(r#"{{"amount": {wide}}}"#);
    let params = decode_input::<WideParams>(&text, &[]).unwrap();
    assert_eq!(params.amount.get(), wide);
    assert_eq!(
        static_members(&text, &[]).unwrap(),
        vec!["amount".to_owned()]
    );
    match decode_input::<()>(&text, &[]) {
        Err(InputBuildRefused::Member { key, .. }) => assert_eq!(key, "amount"),
        other => panic!("expected a member refusal, got {other:?}"),
    }
}

#[test]
fn params_that_fit_decode() {
    assert_eq!(
        decode_input::<CountAndLabel>(r#"{"count":7,"label":"a"}"#, &[]).ok(),
        Some(CountAndLabel {
            count: 7,
            label: "a".to_owned(),
        })
    );
}

/// An input field with no member: the build does not run, and the node
/// stores `RUN_ENQUEUE_FAILED` with Python's prefix, the decode's text
/// (no exception class) and Python's suffix, and the workflow id and the
/// node in `data`.
#[test]
fn an_input_field_with_no_member_fails_the_build_with_the_decode_text() {
    let registry = registry();
    registry.register(countdown(), Vec::new()).unwrap();
    let error = node_error(registry.child_spec_answer(&child_request("countdown", "{}")));
    let expected = format!(
        "Subworkflow build failed: the params do not decode as {}: .: missing field `n` \
         (workflow parent:0)",
        std::any::type_name::<Level>()
    );
    assert_eq!(error.error_code.to_string(), "RUN_ENQUEUE_FAILED");
    assert_eq!(error.message.as_deref(), Some(expected.as_str()));
    assert_eq!(
        error
            .data
            .as_ref()
            .map(|data| data.decode::<serde_json::Value>().unwrap()),
        Some(serde_json::json!({
            "run_id": uuid::Uuid::nil().to_string(),
            "node_index": 0,
        }))
    );
}

/// A recursive builder whose nesting ends stays valid.
#[test]
fn a_nesting_that_ends_has_no_finding() {
    let registry = registry();
    registry.register(countdown(), Vec::new()).unwrap();
    assert_eq!(
        root_codes(&registry, "countdown", MAX_CHECK_CHILD_GRAPH_BUILDS),
        Vec::new()
    );
}

/// A recursive builder whose child waits for a node stays valid: results
/// at run time decide, and the depth limit stops it there.
#[test]
fn a_repeat_after_a_dependency_has_no_finding() {
    let registry = registry();
    registry.register(waiting(), Vec::new()).unwrap();
    assert_eq!(
        root_codes(&registry, "waiting", MAX_CHECK_CHILD_GRAPH_BUILDS),
        Vec::new()
    );
}

#[test]
fn a_repeat_with_the_same_input_at_once_is_reported() {
    let registry = registry();
    registry.register(mirror(), Vec::new()).unwrap();
    assert_eq!(
        root_codes(&registry, "mirror", MAX_CHECK_CHILD_GRAPH_BUILDS),
        vec![Some(HorsiesErrorCode::GraphChildGraphSelfNesting)]
    );
}

#[test]
fn a_nesting_past_the_depth_limit_at_once_is_reported() {
    let registry = registry();
    registry.register(countup(), Vec::new()).unwrap();
    assert_eq!(
        root_codes(&registry, "countup", MAX_CHECK_CHILD_GRAPH_BUILDS),
        vec![Some(HorsiesErrorCode::GraphChildGraphDepthLimit)]
    );
}

/// A walk bound that the fan-out of `Fanout` reaches at once.
const SMALL_BUILD_BOUND: usize = 5;

#[test]
fn a_walk_past_the_bound_of_builds_stops_with_one_finding() {
    let registry = registry();
    registry.register(fanout(), Vec::new()).unwrap();
    assert_eq!(
        root_codes(&registry, "fanout", SMALL_BUILD_BOUND),
        vec![Some(HorsiesErrorCode::GraphCheckBuildLimit)]
    );
}

#[test]
fn the_check_bound_is_the_nodes_of_a_spec_times_the_depth_limit() {
    assert_eq!(
        MAX_CHECK_CHILD_GRAPH_BUILDS,
        horsies_core::core::workflow::spec::MAX_GRAPH_NODES * MAX_CHILD_GRAPH_DEPTH as usize
    );
}

#[test]
fn the_budget_grants_the_bound_then_refuses_once_then_again() {
    let mut budget = ChildBuildBudget::new(SMALL_BUILD_BOUND);
    for _ in 0..SMALL_BUILD_BOUND {
        assert!(matches!(budget.take("node"), BuildDecision::Granted));
    }
    match budget.take("node") {
        BuildDecision::RefusedFirst(finding) => {
            assert_eq!(finding.code, Some(HorsiesErrorCode::GraphCheckBuildLimit));
        }
        other => panic!("expected the first refusal, got {other:?}"),
    }
    assert!(matches!(budget.take("node"), BuildDecision::RefusedAgain));
}

/// The builder `name` with the input `Level` whose build refuses with
/// `error`, with one check case.
fn refused_case(registry: &WorkflowRegistry, name: &str, error: HorsiesError) {
    let builder = level_builder(name, move |_g, _level| Err(error.clone()));
    let case = CheckCase {
        builder_name: name.to_owned(),
        input_text: r#"{"n":1}"#.to_owned(),
        result_members: Vec::new(),
    };
    registry.register(builder, vec![case]).unwrap();
}

#[test]
fn a_check_case_that_its_builder_refuses_is_reported() {
    let registry = registry();
    refused_case(
        &registry,
        "broken",
        HorsiesError::new("no spec for this case"),
    );
    assert_eq!(
        codes(&registry.check_findings()),
        vec![Some(HorsiesErrorCode::GraphCheckCaseInvalid)]
    );
}

/// The finding of a refused check case keeps the builder's error in a
/// note: its code and its text.
#[test]
fn a_refused_check_case_keeps_the_code_and_the_text_of_its_error() {
    let registry = registry();
    refused_case(
        &registry,
        "config_err",
        HorsiesError::new("bad config").with_code(HorsiesErrorCode::DatabaseInvalidUrl),
    );
    let findings = registry.check_findings();
    assert_eq!(
        codes(&findings),
        vec![Some(HorsiesErrorCode::GraphCheckCaseInvalid)]
    );
    let text = findings[0].to_string();
    assert!(text.contains("config_err"), "{text}");
    assert!(text.contains("HRS-203"), "{text}");
    assert!(text.contains("bad config"), "{text}");
}

/// The check builds each check case of a builder with input: a case whose
/// spec has an unregistered child is a finding; a case that does not decode
/// as the input type is `HRS-028`, and the build does not run.
#[test]
fn the_check_builds_each_check_case() {
    let registry = registry();
    let case = |input: &str| CheckCase {
        builder_name: "countdown".to_owned(),
        input_text: input.to_owned(),
        result_members: Vec::new(),
    };
    registry
        .register(
            level_builder("countdown", |g, level| {
                spec_with(g, Some(("absent", level, false)))
            }),
            vec![case(r#"{"n":2}"#), case(r#"{"n":"two"}"#)],
        )
        .unwrap();
    assert_eq!(
        codes(&registry.check_findings()),
        vec![
            Some(HorsiesErrorCode::GraphBuilderNotRegistered),
            Some(HorsiesErrorCode::GraphCheckCaseInvalid),
        ]
    );
}

#[test]
fn the_decision_stops_at_the_depth_limit() {
    let step = |name: &str, start: ChildStart| NestingStep {
        builder_name: name.to_owned(),
        input_text: "{}".to_owned(),
        start,
    };
    let path: Vec<NestingStep> = (0..MAX_CHILD_GRAPH_DEPTH as usize)
        .map(|level| step(&format!("level{level}"), ChildStart::AfterDependencies))
        .collect();
    assert!(matches!(
        decide_nesting(&path, "n", step("next", ChildStart::WithItsWorkflow)),
        NestingDecision::StopWithoutFinding
    ));
    assert!(matches!(
        decide_nesting(&path[..1], "n", step("next", ChildStart::WithItsWorkflow)),
        NestingDecision::WalkChild(walked) if walked.len() == 2
    ));
}

/// A builder with input whose build panics.
fn panicking() -> RegisteredBuilder {
    level_builder("panicking", |_g, level| {
        panic!("no spec for level {}", level.n)
    })
}

/// A panic of a build is a refusal of the build: the node stores
/// RUN_ENQUEUE_FAILED, as for a raised Python exception.
#[test]
fn a_builder_panic_is_a_failed_build() {
    let registry = registry();
    registry.register(panicking(), Vec::new()).unwrap();
    let error = node_error(registry.child_spec_answer(&child_request("panicking", r#"{"n": 4}"#)));
    assert_eq!(error.error_code.to_string(), "RUN_ENQUEUE_FAILED");
    assert!(
        error
            .message
            .as_deref()
            .is_some_and(|text| text.contains("no spec for level 4")),
        "{error}"
    );
}

#[test]
fn a_check_case_that_panics_is_reported() {
    let registry = registry();
    let case = CheckCase {
        builder_name: "panicking".to_owned(),
        input_text: r#"{"n": 4}"#.to_owned(),
        result_members: Vec::new(),
    };
    registry.register(panicking(), vec![case]).unwrap();
    assert_eq!(
        codes(&registry.check_findings()),
        vec![Some(HorsiesErrorCode::GraphBuilderException)]
    );
}
