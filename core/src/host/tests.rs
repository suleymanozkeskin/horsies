//! Tests of the host contract: the callback mark, the latch and the suspend
//! flag of a context, the registry of workflow code, the code of an app and
//! the async graph builder with its blanket implementation.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::task::Poll;

use super::*;
use crate::durable::DurableBodyResult;
use perennial_core_model::check_words::problem::CheckText;
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::workflow::WorkflowVersionNumber;
use perennial_core_model::core::TaskRegistry;
use perennial_core_model::refusal::{DefectCause, RegisteredName};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};

fn key(name: &str, version: i16) -> WorkflowCodeKey {
    WorkflowCodeKey {
        name: RegisteredName::new(name.to_owned()).expect("a short name"),
        version: WorkflowVersionNumber::new(version).expect("a valid version"),
    }
}

fn durable_body() -> Arc<dyn DurableBody> {
    Arc::new(|_context: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async {
            Ok(DurableBodyResult::Failed {
                error_code: "E".to_owned(),
                error_message: None,
                error_data: None,
            })
        })
    })
}

fn one_node_blueprint() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "only".to_owned(),
            GraphTaskNodeSpec::new("t.a"),
            vec![],
        )],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
    }
}

fn graph_builder() -> Arc<dyn GraphBuilder> {
    Arc::new(|_ctx: &GraphBuildContext| Ok(one_node_blueprint()))
}

#[test]
fn a_thread_is_marked_only_inside_a_host_callback() {
    assert!(!in_host_callback());
    let inside = with_host_callback_mark(in_host_callback);
    assert!(inside);
    assert!(!in_host_callback());
}

#[test]
fn a_nested_host_callback_keeps_the_mark_until_the_outer_one_ends() {
    with_host_callback_mark(|| {
        with_host_callback_mark(|| assert!(in_host_callback()));
        assert!(in_host_callback());
    });
    assert!(!in_host_callback());
}

#[test]
fn a_host_callback_that_panics_still_clears_the_mark() {
    let outcome = std::panic::catch_unwind(|| with_host_callback_mark(|| panic!("host failed")));
    assert!(outcome.is_err());
    assert!(!in_host_callback());
}

#[test]
fn the_mark_of_a_host_callback_belongs_to_its_own_thread() {
    with_host_callback_mark(|| {
        let other = std::thread::spawn(in_host_callback)
            .join()
            .expect("the thread ends");
        assert!(!other);
    });
}

#[test]
fn a_second_context_call_while_one_runs_is_refused_and_the_latch_releases_at_the_end() {
    let latch = CallLatch::new();
    let first = latch.begin_call().expect("no call holds the latch");
    assert!(latch.is_held());
    assert_eq!(latch.begin_call().err(), Some(CallWhileAnotherRuns));
    drop(first);
    assert!(!latch.is_held());
    assert!(latch.begin_call().is_ok());
}

#[tokio::test]
async fn a_wait_for_the_end_of_a_call_ends_when_the_call_releases_the_latch() {
    let latch = CallLatch::new();
    let call = latch.begin_call().expect("no call holds the latch");
    let mut released = Box::pin(latch.released());
    let first = std::future::poll_fn(|cx| Poll::Ready(released.as_mut().poll(cx))).await;
    assert!(first.is_pending(), "the call runs");
    drop(call);
    released.await;
    assert!(!latch.is_held());
}

#[tokio::test]
async fn a_wait_for_the_end_of_a_call_sees_an_end_before_its_first_poll() {
    let latch = CallLatch::new();
    let call = latch.begin_call().expect("no call holds the latch");
    let released = latch.released();
    drop(call);
    released.await;
    assert!(!latch.is_held());
}

#[test]
fn the_refusal_of_a_second_call_is_the_defect_that_the_body_meets() {
    let defect = CallWhileAnotherRuns.defect();
    assert_eq!(
        defect.cause,
        DefectCause::DurableContextCallWhileAnotherRuns
    );
}

#[test]
fn a_suspend_flag_is_armed_once_and_stays_armed() {
    let flag = SuspendFlag::new();
    assert!(!flag.is_armed());
    flag.arm();
    flag.arm();
    assert!(flag.is_armed());
}

#[test]
fn workflow_code_refuses_a_second_body_for_one_version() {
    let mut code = WorkflowCode::new();
    code.register_durable(key("wf.a", 1), durable_body())
        .expect("the first registration");
    let again = code.register_durable(key("wf.a", 1), durable_body());
    assert!(matches!(
        again,
        Err(CodeRegistrationRefused::WorkflowCodeRegistered { .. })
    ));
    code.register_durable(key("wf.a", 2), durable_body())
        .expect("another version");
    assert!(code.durable_body(&key("wf.a", 1)).is_some());
    assert!(code.durable_body(&key("wf.b", 1)).is_none());
}

#[test]
fn workflow_code_refuses_a_graph_builder_for_a_version_that_has_a_durable_body_and_the_reverse() {
    let mut code = WorkflowCode::new();
    code.register_durable(key("wf.a", 1), durable_body())
        .expect("a durable body");
    assert!(code
        .register_graph(&key("wf.a", 1), graph_builder())
        .is_err());
    code.register_graph(&key("wf.g", 1), graph_builder())
        .expect("a graph builder");
    assert!(code
        .register_durable(key("wf.g", 1), durable_body())
        .is_err());
    assert!(code
        .register_graph(&key("wf.g", 1), graph_builder())
        .is_err());
    assert!(code.graph_builder(&key("wf.g", 1)).is_some());
    assert!(code.graph_builder(&key("wf.a", 1)).is_none());
}

struct AcceptsEvery;

impl StoredValueTypeCheck for AcceptsEvery {
    fn check(&self, _stored: &[u8]) -> Result<(), TypeMismatch> {
        Ok(())
    }
}

#[test]
fn the_code_of_an_app_gives_back_what_its_parts_hold() {
    let owner =
        StoredValueOwner::TaskOutcome(RegisteredName::new("t.a".to_owned()).expect("a short name"));
    let mut value_types: BTreeMap<StoredValueOwner, Arc<dyn StoredValueTypeCheck>> =
        BTreeMap::new();
    value_types.insert(owner.clone(), Arc::new(AcceptsEvery));
    let mut workflows = WorkflowCode::new();
    workflows
        .register_graph(&key("wf.g", 1), graph_builder())
        .expect("a graph builder");
    let code = AppCode::new(AppCodeParts {
        tasks: TaskRegistry::new(),
        database_steps: BTreeMap::new(),
        workflows,
        value_types,
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    });
    assert!(code.value_type_check(&owner).is_some());
    assert!(code
        .value_type_check(&StoredValueOwner::TaskInput(
            RegisteredName::new("t.a".to_owned()).expect("a short name")
        ))
        .is_none());
    assert!(code
        .database_step(&RegisteredName::new("t.step".to_owned()).expect("a short name"))
        .is_none());
    assert!(code.workflows().graph_builder(&key("wf.g", 1)).is_some());
    assert!(matches!(code.codec(), AppCodec::PlainValues));
    assert!(matches!(code.child_start(), ChildStartHook::NoHook));
    assert!(!code.tasks().contains("t.a"));
}

#[test]
fn a_stored_value_that_does_not_fit_gives_its_detail() {
    struct RejectsEvery;
    impl StoredValueTypeCheck for RejectsEvery {
        fn check(&self, _stored: &[u8]) -> Result<(), TypeMismatch> {
            Err(TypeMismatch {
                detail: CheckText::new("field `a` is missing"),
            })
        }
    }
    let refused = RejectsEvery
        .check(b"{}")
        .expect_err("the value does not fit");
    assert_eq!(refused.detail.as_str(), "field `a` is missing");
    assert!(AcceptsEvery.check(b"{}").is_ok());
}

fn build_context() -> GraphBuildContext {
    GraphBuildContext {
        workflow_run_id: uuid::Uuid::nil(),
        root_workflow_run_id: uuid::Uuid::nil(),
        parent_workflow_run_id: None,
        workflow_name: "wf.g".to_owned(),
        version: 1,
        origin: WorkflowRunOrigin::SentByCaller,
        root_origin: WorkflowRunOrigin::SentByCaller,
        depth: 0,
        plain_input: Some(b"{}".to_vec()),
        stored_input: vec![0, b'{', b'}'],
    }
}

#[tokio::test]
async fn a_synchronous_closure_is_a_graph_builder_that_the_core_awaits() {
    let builder = graph_builder();
    let context = build_context();
    let blueprint = builder.build(&context).await.expect("the closure builds");
    assert_eq!(blueprint, one_node_blueprint());
}

#[tokio::test]
async fn an_async_graph_builder_runs_across_an_await_point() {
    struct Yields;
    impl GraphBuilder for Yields {
        fn build<'a>(&'a self, _ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a> {
            Box::pin(async {
                tokio::task::yield_now().await;
                Ok(one_node_blueprint())
            })
        }
    }
    let context = build_context();
    assert_eq!(
        Yields.build(&context).await.expect("the builder builds"),
        one_node_blueprint()
    );
}

#[tokio::test]
async fn a_failing_graph_builder_gives_its_user_error() {
    let builder = |_ctx: &GraphBuildContext| Err(GraphBuildUserError::new("no graph"));
    let context = build_context();
    let refused = builder
        .build(&context)
        .await
        .expect_err("the closure fails");
    assert_eq!(
        refused,
        GraphBuildFailure::Raised(GraphBuildUserError::new("no graph"))
    );
}
