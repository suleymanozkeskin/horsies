//! Registration, the typed lookup, the starts of a builder on one app, and
//! the start refusals before any I/O.

use serde::{Deserialize, Serialize};

use super::*;
use crate::workflow::node::tests::{add, task_node};
use crate::workflow::NoGraphOutput;
use crate::AppConfig;
use horsies_core::RunStartErrorCode;

fn app() -> Horsies {
    Horsies::new(AppConfig::from_database_url(
        "postgresql://localhost/horsies",
        crate::OutageTolerance::none(),
        crate::TEST_KEY_HORIZON,
    ))
    .unwrap()
}

/// An app whose address has no database: a start that a defect lets past
/// its checks fails to connect, and writes to no local database.
fn app_without_database() -> Horsies {
    Horsies::new(AppConfig::from_database_url(
        "postgresql://127.0.0.1:1/nothing",
        crate::OutageTolerance::none(),
        crate::TEST_KEY_HORIZON,
    ))
    .unwrap()
}

/// A spec of one task node, its output.
fn one_task(
    mut g: GraphWorkflowSpecBuilder,
    (): (),
) -> Result<GraphWorkflowSpec<u32>, HorsiesError> {
    let tick = add(&mut g, task_node::<u32, ()>("tick"));
    g.finish(tick)
}

/// Register the builder `daily`: no input, one task node.
fn register_daily(app: &mut Horsies) -> GraphWorkflowBuilder<(), u32> {
    app.register_graph_workflow_builder("daily", one_task)
        .unwrap()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Region {
    region: String,
}

fn region(name: &str) -> Region {
    Region {
        region: name.to_owned(),
    }
}

/// A spec of one task node whose node id is the region.
fn regional(
    mut g: GraphWorkflowSpecBuilder,
    input: Region,
) -> Result<GraphWorkflowSpec<u32>, HorsiesError> {
    let tick = add(&mut g, task_node::<u32, ()>("tick").node_id(input.region));
    g.finish(tick)
}

/// A build that refuses every region.
fn refusing_regional(
    _g: GraphWorkflowSpecBuilder,
    input: Region,
) -> Result<GraphWorkflowSpec<u32>, HorsiesError> {
    let Region { region } = input;
    Err(HorsiesError::new(format!("bad region: {region}")))
}

/// A spec whose one node is a child graph of the builder `unregistered`,
/// which no app registers: its start passes the lookup and is refused by
/// the check of the spec, before any I/O.
fn parent_of_unregistered(
    mut g: GraphWorkflowSpecBuilder,
    (): (),
) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    g.graph_workflow(GraphWorkflowNode::<(), NoGraphOutput>::of_builder(
        "unregistered",
    ));
    g.finish_without_output()
}

#[test]
fn a_builder_registers_and_gives_its_builder() {
    let mut app = app();
    let daily = register_daily(&mut app);
    assert_eq!(daily.name(), "daily");
    assert_eq!(daily.build(()).unwrap().node_count(), 1);
    assert!(app.graph_workflow_builder::<(), u32>("daily").is_ok());
}

/// A second builder of a name that the app registers is refused, and the
/// first stays registered.
#[test]
fn a_duplicate_builder_name_is_refused() {
    let mut app = app();
    let _daily = register_daily(&mut app);
    let again = app
        .register_graph_workflow_builder("daily", regional)
        .unwrap_err();
    assert_eq!(
        again.code,
        Some(HorsiesErrorCode::GraphBuilderDuplicateName)
    );
    assert!(app.graph_workflow_builder::<(), u32>("daily").is_ok());
}

#[test]
fn an_empty_builder_name_is_refused() {
    let mut app = app();
    let refused = app
        .register_graph_workflow_builder("", one_task)
        .unwrap_err();
    assert_eq!(refused.code, Some(HorsiesErrorCode::GraphBuilderNoName));
}

/// A builder without input builds its spec at its registration: a node of
/// a task that the app does not register refuses the registration.
#[test]
fn a_builder_without_input_with_an_unregistered_task_is_refused_at_registration() {
    let mut app = app();
    let refused = app
        .register_graph_workflow_builder(
            "unknown_task",
            |mut g: GraphWorkflowSpecBuilder, (): ()| {
                let tick = g.task(task_node::<u32, ()>("tick"))?;
                g.finish(tick)
            },
        )
        .unwrap_err();
    assert_eq!(refused.code, Some(HorsiesErrorCode::GraphUnregisteredTask));
    assert!(app
        .graph_workflow_builder::<(), u32>("unknown_task")
        .is_err());
}

/// A check case that does not encode as a JSON object refuses the
/// registration, and nothing registers.
#[test]
fn a_check_case_that_is_not_an_object_is_refused_at_registration() {
    let mut app = app();
    let refused = GraphWorkflowBuilderRegistration::new(
        "count",
        |g: GraphWorkflowSpecBuilder, _count: u64| g.finish_without_output(),
    )
    .add_check_case(3)
    .register(&mut app)
    .unwrap_err();
    assert_eq!(refused.code, Some(HorsiesErrorCode::GraphCheckCaseInvalid));
    assert!(app
        .graph_workflow_builder::<u64, NoGraphOutput>("count")
        .is_err());
}

/// The node of a builder names it, and the build reads its input.
#[test]
fn a_builder_with_input_builds_from_its_input_and_makes_its_node() {
    let mut app = app();
    let builder = app
        .register_graph_workflow_builder("regional", regional)
        .unwrap();
    let spec = builder.build(region("eu")).unwrap();
    assert_eq!(spec.name(), "regional");
    assert_eq!(spec.node_ids().collect::<Vec<_>>(), vec!["eu"]);
    assert_eq!(builder.node().builder_name(), "regional");
}

/// The typed lookup through the app and through a task runtime: found with
/// the registered types, `NotRegistered` for another name, `OtherTypes`
/// for another input or output type.
#[test]
fn the_lookup_finds_a_builder_by_its_name_and_types_only() {
    let mut app = app();
    let _daily = register_daily(&mut app);
    let runtime = app.task_runtime();
    assert_eq!(
        runtime
            .graph_workflow_builder::<(), u32>("daily")
            .unwrap()
            .name(),
        "daily"
    );
    assert_eq!(
        runtime
            .graph_workflow_builder::<(), u32>("weekly")
            .unwrap_err(),
        GraphWorkflowBuilderNotFound::NotRegistered {
            builder_name: "weekly".to_owned(),
        }
    );
    assert!(matches!(
        runtime.graph_workflow_builder::<Region, u32>("daily"),
        Err(GraphWorkflowBuilderNotFound::OtherTypes { .. })
    ));
    assert!(matches!(
        app.graph_workflow_builder::<(), String>("daily"),
        Err(GraphWorkflowBuilderNotFound::OtherTypes { .. })
    ));
}

/// The builders that a user's function registers with computed names, in
/// a loop: each registers, and the app's check accepts them.
fn register_regional_reports(
    app: &mut Horsies,
    regions: &[&str],
) -> Result<Vec<GraphWorkflowBuilder<(), u32>>, HorsiesError> {
    regions
        .iter()
        .map(|region| {
            let node_id = format!("report_{region}");
            app.register_graph_workflow_builder(
                format!("report_{region}"),
                move |mut g: GraphWorkflowSpecBuilder, (): ()| {
                    let tick = add(
                        &mut g,
                        task_node::<u32, ()>("tick").node_id(node_id.clone()),
                    );
                    g.finish(tick)
                },
            )
        })
        .collect()
}

#[test]
fn builders_of_a_user_factory_register_and_pass_the_check() {
    let mut app = app();
    let builders = register_regional_reports(&mut app, &["eu", "us"]).unwrap();
    assert_eq!(
        builders
            .iter()
            .map(GraphWorkflowBuilder::name)
            .collect::<Vec<_>>(),
        vec!["report_eu", "report_us"]
    );
    let findings = app.workflow_check_findings();
    assert!(findings.is_empty(), "{findings:?}");
    assert!(app.check().is_ok());
}

/// A builder with input and no check case registers, and the app's check
/// reports it (`HRS-027`, Python `_check_one_builder`): the check has no
/// input to build it with.
#[test]
fn a_builder_without_a_case_is_refused() {
    let mut app = app();
    let _builder = app
        .register_graph_workflow_builder("regional", regional)
        .unwrap();
    let findings = app.workflow_check_findings();
    assert_eq!(findings.len(), 1, "{findings:?}");
    assert_eq!(
        findings[0].code,
        Some(HorsiesErrorCode::GraphCheckCasesRequired)
    );
    let text = findings[0].to_string();
    assert!(text.contains("'regional'"), "{text}");
    assert!(app.check().is_err());
}

/// The input of a builder that reads the result of an upstream node.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Upstream {
    total: crate::TaskOutcome<u32, std::convert::Infallible>,
}

/// A check case whose input holds a dependency result builds: the build
/// reads the result as it reads an `args_from` member (Python passes the
/// outcome to the builder). Each outcome reaches the build.
#[test]
fn a_check_case_with_a_dependency_result_builds() {
    use std::sync::Mutex;

    let mut app = app();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_in_build = Arc::clone(&seen);
    let _builder = GraphWorkflowBuilderRegistration::new(
        "after_total",
        move |g: GraphWorkflowSpecBuilder, input: Upstream| {
            let outcome = match input.total {
                crate::TaskOutcome::Succeeded(total) => total.to_string(),
                crate::TaskOutcome::Failed(error) => error.code().as_str().to_owned(),
            };
            seen_in_build.lock().unwrap().push(outcome);
            regional(g, region("eu"))
        },
    )
    .add_check_case(Upstream {
        total: crate::TaskOutcome::Succeeded(3),
    })
    .add_check_case(Upstream {
        total: crate::TaskOutcome::Failed(crate::TaskError::built_in(
            horsies_core::OutcomeCode::UpstreamSkipped,
            "check case",
        )),
    })
    .register(&mut app)
    .unwrap();
    let findings = app.workflow_check_findings();
    assert!(findings.is_empty(), "{findings:?}");
    assert_eq!(
        *seen.lock().unwrap(),
        vec!["3".to_owned(), "UPSTREAM_SKIPPED".to_owned()]
    );
}

/// The app's check builds each check case of a registration: one finding
/// for the case whose build refuses.
#[test]
fn the_check_builds_each_check_case() {
    let mut app = app();
    let _builder = GraphWorkflowBuilderRegistration::new(
        "by_region",
        |g: GraphWorkflowSpecBuilder, input: Region| match input.region.as_str() {
            "eu" => regional(g, input),
            _ => Err(HorsiesError::new("no region")),
        },
    )
    .add_check_case(region("eu"))
    .add_check_case(region("nowhere"))
    .register(&mut app)
    .unwrap();
    let findings = app.workflow_check_findings();
    assert_eq!(findings.len(), 1, "{findings:?}");
    assert_eq!(
        findings[0].code,
        Some(HorsiesErrorCode::GraphCheckCaseInvalid)
    );
}

/// Python `_check_workflow_builders`: the check runs each case with the
/// sends of the process suppressed, and leaves the suppression as it was.
#[test]
fn the_check_runs_each_case_with_the_sends_suppressed() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let mut app = app();
    let suppression = app.send_suppression();
    let seen = Arc::new(AtomicBool::new(false));
    let seen_in_case = Arc::clone(&seen);
    let _builder = GraphWorkflowBuilderRegistration::new(
        "suppressed",
        move |g: GraphWorkflowSpecBuilder, input: Region| {
            seen_in_case.store(suppression.is_active(), Ordering::Relaxed);
            regional(g, input)
        },
    )
    .add_check_case(region("eu"))
    .register(&mut app)
    .unwrap();
    assert!(!app.are_sends_suppressed());
    let findings = app.workflow_check_findings();
    assert!(findings.is_empty(), "{findings:?}");
    assert!(seen.load(Ordering::Relaxed));
    assert!(!app.are_sends_suppressed());
}

/// A builder with input whose spec has a child that the app does not
/// register: its start is refused before any I/O.
#[tokio::test]
async fn a_spec_with_an_unregistered_child_is_refused_before_any_io() {
    let mut app = app_without_database();
    let parent = app
        .register_graph_workflow_builder(
            "parent",
            |mut g: GraphWorkflowSpecBuilder, _input: Region| {
                g.graph_workflow(GraphWorkflowNode::<(), u32>::of_builder("daily"));
                g.finish_without_output()
            },
        )
        .unwrap();
    let refused = parent.start(region("eu")).await.unwrap_err();
    assert_eq!(refused.code(), RunStartErrorCode::ValidationFailed);
}

#[tokio::test]
async fn a_retry_of_an_error_that_is_not_enqueue_failed_is_refused() {
    let mut app = app();
    let daily = register_daily(&mut app);
    let error = RunStartError::ValidationFailed {
        message: "earlier".to_owned(),
        workflow_name: "daily".to_owned(),
        workflow_id: Uuid::nil(),
        cause: StartRefusalCause::Check,
    };
    let refused = daily.resend_start((), &error).await.unwrap_err();
    assert_eq!(refused.code(), RunStartErrorCode::ValidationFailed);
}

/// The start of a builder that the app does not register, as the generated
/// `start` of a builder attribute makes it: `VALIDATION_FAILED` with the
/// cause `PreconditionFailed`, before any I/O, also when another app of the
/// process registers it.
#[test]
fn a_start_of_a_builder_that_the_app_does_not_register_is_refused() {
    let without = app_without_database();
    let mut registered = app_without_database();
    let _daily = register_daily(&mut registered);
    let refused =
        crate::__private::graph_builder_for_start::<(), u32>(&without, "daily").unwrap_err();
    assert_eq!(refused.code(), RunStartErrorCode::ValidationFailed);
    assert!(
        refused.message().contains("is not registered on this app"),
        "{refused}"
    );
    assert_eq!(refused.workflow_name(), "daily");
    assert_eq!(
        refused.failure_cause(),
        horsies_core::FailureCause::PreconditionFailed
    );
}

/// Python mints the id of a start before its checks: the refusal of a
/// build carries the id of its start.
#[tokio::test]
async fn a_refused_start_names_the_id_of_its_start() {
    let mut app = app_without_database();
    let builder = app
        .register_graph_workflow_builder("refusing_regional", refusing_regional)
        .unwrap();
    let run_id = Uuid::from_u128(21);
    let refused = builder
        .start_with_id(region("eu"), run_id)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), RunStartErrorCode::ValidationFailed);
    assert_eq!(refused.workflow_id(), run_id);
}

/// A start of a registered builder passes the lookup and runs the checks
/// of its spec: the refusal of an unregistered child, before any I/O, in
/// place of the lookup refusal.
#[tokio::test]
async fn a_start_of_a_registered_builder_runs_the_checks_of_its_spec() {
    let mut app = app_without_database();
    let _parent = app
        .register_graph_workflow_builder("parent_of_unregistered", parent_of_unregistered)
        .unwrap();
    let refused = app
        .graph_workflow_builder::<(), NoGraphOutput>("parent_of_unregistered")
        .unwrap()
        .start(())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), RunStartErrorCode::ValidationFailed);
    assert!(
        refused
            .message()
            .contains("references child graph workflow builder 'unregistered'"),
        "{refused}"
    );
    assert!(
        !refused.message().contains("is not registered on this app"),
        "{refused}"
    );
}

/// A start of a builder that the app's lookup gives runs the build of its
/// registration: the build's refusal, not the lookup refusal.
#[tokio::test]
async fn a_start_through_the_app_lookup_runs_its_build() {
    let mut app = app_without_database();
    let _builder = app
        .register_graph_workflow_builder("refusing_regional", refusing_regional)
        .unwrap();
    let refused = app
        .graph_workflow_builder::<Region, u32>("refusing_regional")
        .unwrap()
        .start(region("antarctica"))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), RunStartErrorCode::ValidationFailed);
    assert!(
        refused.message().contains("bad region: antarctica"),
        "{refused}"
    );
}

/// A start whose build refuses is `VALIDATION_FAILED`, not retryable, with
/// the builder name and the text of the build's error, before any I/O.
#[tokio::test]
async fn a_start_whose_build_refuses_is_validation_failed_before_any_io() {
    let mut app = app();
    let builder = app
        .register_graph_workflow_builder("refusing_regional", refusing_regional)
        .unwrap();
    let refused = builder.start(region("antarctica")).await.unwrap_err();
    assert_eq!(refused.code(), RunStartErrorCode::ValidationFailed);
    assert_eq!(refused.workflow_name(), "refusing_regional");
    assert!(!refused.retryable());
    assert!(
        refused.message().contains("bad region: antarctica"),
        "{}",
        refused.message()
    );
}

/// The handle of a builder names the run it was made for. No I/O.
#[test]
fn the_handle_of_a_builder_names_its_run() {
    let mut app = app();
    let daily = register_daily(&mut app);
    let run_id = Uuid::from_u128(7);
    assert_eq!(daily.handle(run_id).run_id(), run_id);
    assert_eq!(
        crate::__private::graph_workflow_handle::<u32>(&app, run_id).run_id(),
        run_id
    );
}
