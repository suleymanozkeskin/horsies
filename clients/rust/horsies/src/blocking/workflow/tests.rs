//! The blocking workflow views on a thread that runs a tokio runtime: each
//! answers `ASYNC_CONTEXT` and runs nothing. The app's address has no
//! database; no test connects.

use std::convert::Infallible;

use serde::{Deserialize, Serialize};

use super::*;
use crate::workflow::tests_support::{add, unit_task_node};
use crate::{AppConfig, GraphWorkflowSpec, GraphWorkflowSpecBuilder, Horsies, HorsiesError};
use horsies_core::WorkflowStartErrorCode;

fn app() -> Horsies {
    Horsies::new(AppConfig::from_database_url(
        "postgresql://127.0.0.1:1/nothing",
        crate::OutageTolerance::none(),
        crate::TEST_KEY_HORIZON,
    ))
    .unwrap()
}

/// One task node as the output.
fn one_task(
    mut g: GraphWorkflowSpecBuilder,
    (): (),
) -> Result<GraphWorkflowSpec<u32>, HorsiesError> {
    let tick = add(&mut g, unit_task_node("tick"));
    g.finish(tick)
}

/// Register the builder `name` without input: one task node.
fn register_one_task(app: &mut Horsies, name: &str) -> GraphWorkflowBuilder<(), u32> {
    app.register_graph_workflow_builder(name, one_task).unwrap()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Region {
    region: String,
}

/// A builder with input whose build always refuses: on a runtime thread
/// the build does not run, so the answer is `ASYNC_CONTEXT`.
fn register_regional(app: &mut Horsies) -> GraphWorkflowBuilder<Region, u32> {
    app.register_graph_workflow_builder(
        "blocking_regional",
        |_g: GraphWorkflowSpecBuilder,
         input: Region|
         -> Result<GraphWorkflowSpec<u32>, HorsiesError> {
            Err(HorsiesError::new(format!(
                "region {} has no build",
                input.region
            )))
        },
    )
    .unwrap()
}

fn region() -> Region {
    Region {
        region: "eu".to_owned(),
    }
}

/// Python `WorkflowStartAsyncContext`: nothing written, not retryable, with
/// the workflow name and the id of the start.
fn assert_async_context(refused: &WorkflowStartError, workflow_name: &str) {
    assert_eq!(
        refused.code(),
        WorkflowStartErrorCode::AsyncContext,
        "{refused}"
    );
    assert!(!refused.retryable(), "{refused}");
    assert_eq!(refused.workflow_name(), workflow_name);
}

#[tokio::test]
async fn a_blocking_start_on_a_runtime_thread_writes_nothing_and_keeps_its_id() {
    let mut app = app();
    let nightly = register_one_task(&mut app, "blocking_nightly");
    let refused = nightly.blocking().start(()).unwrap_err();
    assert_async_context(&refused, "blocking_nightly");
    assert!(
        refused.message().contains("`builder.start(input).await`"),
        "{}",
        refused.message()
    );
    let workflow_id = Uuid::from_u128(7);
    let with_id = nightly
        .blocking()
        .start_with_id((), workflow_id)
        .unwrap_err();
    assert_async_context(&with_id, "blocking_nightly");
    assert_eq!(with_id.workflow_id(), workflow_id);
}

/// Python's order: the error is checked first, on any thread; a valid retry
/// on a runtime thread answers `ASYNC_CONTEXT` with the id of the error.
#[tokio::test]
async fn a_blocking_retry_checks_its_error_before_the_thread() {
    let mut app = app();
    let nightly = register_one_task(&mut app, "blocking_nightly");
    let workflow_id = Uuid::from_u128(11);
    let failed = |workflow_name: &str| WorkflowStartError::EnqueueFailed {
        message: "the commit reply was lost".to_owned(),
        retryable: true,
        workflow_name: workflow_name.to_owned(),
        workflow_id,
        cause: Box::new(horsies_core::WorkflowError::Broker(
            horsies_core::BrokerError::ConnectionFailed("the commit reply was lost".to_owned()),
        )),
    };
    let other = nightly
        .blocking()
        .resend_start((), &failed("another"))
        .unwrap_err();
    assert_eq!(other.code(), WorkflowStartErrorCode::ValidationFailed);
    let retried = nightly
        .blocking()
        .resend_start((), &failed("blocking_nightly"))
        .unwrap_err();
    assert_async_context(&retried, "blocking_nightly");
    assert_eq!(retried.workflow_id(), workflow_id);
}

/// Python's `_validate_start_retry` takes an `ASYNC_CONTEXT` error: the
/// retry passes the error check and, on a runtime thread, answers
/// `ASYNC_CONTEXT` with the id of the error, not `VALIDATION_FAILED`.
#[tokio::test]
async fn a_blocking_retry_takes_an_async_context_error_of_its_workflow() {
    let mut app = app();
    let nightly = register_one_task(&mut app, "blocking_nightly");
    let workflow_id = Uuid::from_u128(12);
    let earlier = nightly
        .blocking()
        .start_with_id((), workflow_id)
        .unwrap_err();
    assert_async_context(&earlier, "blocking_nightly");
    let retried = nightly.blocking().resend_start((), &earlier).unwrap_err();
    assert_async_context(&retried, "blocking_nightly");
    assert_eq!(retried.workflow_id(), workflow_id);
}

#[tokio::test]
async fn a_blocking_start_with_input_on_a_runtime_thread_runs_no_build() {
    let mut app = app();
    let regional = register_regional(&mut app);
    assert_async_context(
        &regional.blocking().start(region()).unwrap_err(),
        "blocking_regional",
    );
    let workflow_id = Uuid::from_u128(13);
    let with_id = regional
        .blocking()
        .start_with_id(region(), workflow_id)
        .unwrap_err();
    assert_async_context(&with_id, "blocking_regional");
    assert_eq!(with_id.workflow_id(), workflow_id);
}

/// The blocking starts of the builders that the app's lookup gives answer
/// `ASYNC_CONTEXT` on a runtime thread, with and without input.
#[tokio::test]
async fn a_blocking_start_of_a_looked_up_builder_on_a_runtime_thread_writes_nothing() {
    let mut app = app();
    let _weekly = register_one_task(&mut app, "blocking_weekly");
    let _regional = register_regional(&mut app);
    let weekly = app
        .graph_workflow_builder::<(), u32>("blocking_weekly")
        .unwrap();
    assert_async_context(&weekly.blocking().start(()).unwrap_err(), "blocking_weekly");
    let regional = app
        .graph_workflow_builder::<Region, u32>("blocking_regional")
        .unwrap();
    assert_async_context(
        &regional.blocking().start(region()).unwrap_err(),
        "blocking_regional",
    );
}

/// Python `WorkflowHandleAsyncContext`: each handle method answers
/// `ASYNC_CONTEXT`, not retryable, with the workflow id, and names its
/// async form.
#[tokio::test]
async fn a_blocking_handle_method_on_a_runtime_thread_is_async_context() {
    let workflow_id = Uuid::from_u128(19);
    let handle = crate::__private::graph_workflow_handle::<u32>(&app(), workflow_id);
    let view = handle.blocking();
    let refusals = [
        view.status().map(|_status| ()).unwrap_err(),
        view.results().map(|_results| ()).unwrap_err(),
        view.nodes().map(|_tasks| ()).unwrap_err(),
        view.cancel().unwrap_err(),
        view.pause().map(|_paused| ()).unwrap_err(),
        view.resume().map(|_resumed| ()).unwrap_err(),
    ];
    for refused in &refusals {
        assert_eq!(
            refused.code(),
            WorkflowHandleErrorCode::AsyncContext,
            "{refused}"
        );
        assert!(!refused.retryable(), "{refused}");
        assert_eq!(refused.workflow_id(), workflow_id);
    }
    assert!(
        refusals[0].message().contains("`handle.status().await`"),
        "{}",
        refusals[0].message()
    );
}

/// The limit is the first check of a blocking `get`: on a runtime thread,
/// where the thread check answers `AsyncContext`, a limit above the bound
/// is `InvalidInput`.
#[tokio::test]
async fn a_blocking_outcome_read_above_the_bound_is_invalid_input_on_any_thread() {
    let workflow_id = Uuid::from_u128(29);
    let handle = crate::__private::graph_workflow_handle::<u32>(&app(), workflow_id);
    let above = WaitLimit::Within(std::time::Duration::from_millis(
        crate::MAX_WAIT_LIMIT_MS + 1,
    ));
    let read = handle.blocking().get(above).unwrap_err();
    assert_eq!(
        read,
        GraphWorkflowReadError::InvalidInput {
            run_id: workflow_id,
            cause: crate::WaitLimitRefused::above_the_bound(std::time::Duration::from_millis(
                crate::MAX_WAIT_LIMIT_MS + 1,
            )),
        },
    );
}

/// Python's sync `get` and `result_for` answer `RetrievalCode.ASYNC_CONTEXT`.
#[tokio::test]
async fn a_blocking_outcome_read_on_a_runtime_thread_is_async_context() {
    let handle = crate::__private::graph_workflow_handle::<u32>(&app(), Uuid::from_u128(23));
    let read = handle.blocking().get(WaitLimit::NoLimit).unwrap_err();
    assert!(
        matches!(read, GraphWorkflowReadError::AsyncContext { .. }),
        "{read}"
    );
    assert_eq!(read.code().as_str(), "ASYNC_CONTEXT");
    assert!(
        read.to_string().contains("`handle.get(wait).await`"),
        "{read}"
    );
    let node = handle
        .blocking()
        .result_for::<u32, Infallible>(&NodeKey::new("tick"))
        .unwrap_err();
    assert!(
        matches!(node, GraphWorkflowReadError::AsyncContext { .. }),
        "{node}"
    );
}
