//! The deadline of a workflow run that holds a place of its run limit and may
//! use it only later, on PostgreSQL. A limit with a reuse delay gives a place
//! that it frees early to the next run with a start time in the future; the
//! run's deadline can pass before that time.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::tests::{
    app_call, definitions, idle, runtime_with, start_args, workflow_state, TASK_FLOW,
};
use super::*;
use crate::check::{
    DeclaredNumber, DeclaredPlaceReuse, DeclaredRunDeadline, DeclaredRunLimit, DefinitionSite,
};
use crate::client::operation_tests::wire_sends_test_support::run_of;
use crate::client::operation_tests::wire_support::answered;
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::declarations::{
    PlaceReuseStart, RunLimitBinding, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_store::test_support::TestDatabase;

const HOURLY_LIMIT: &str = "limit.hourly";
const REUSE_DELAY: Duration = Duration::from_secs(3_600);
const RUN_DEADLINE: Duration = Duration::from_secs(600);
/// Past the deadline and before the reuse delay ends.
const PAST_THE_DEADLINE: Duration = Duration::from_secs(660);
/// The delay of a start that arrives at its limit later.
const ARRIVAL_DELAY: Duration = Duration::from_secs(60);

/// The fixture with [`TASK_FLOW`] under a limit of one open run whose place is
/// used again an hour after its take, and with a run deadline of ten minutes.
fn hourly_limited_flow() -> TestRuntimeInputs {
    let mut inputs = definitions();
    inputs.definitions.run_limits.push(DeclaredRunLimit {
        name: HOURLY_LIMIT.to_owned(),
        initial_max_open: 1.into(),
        place_reuse: Some(DeclaredPlaceReuse {
            delay_micros: DeclaredNumber::microseconds_of(REUSE_DELAY),
            counts_from: PlaceReuseStart::Take,
        }),
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
        site: DefinitionSite::NotCaptured,
    });
    let version = inputs
        .definitions
        .workflow_versions
        .iter_mut()
        .find(|version| version.workflow_name == TASK_FLOW)
        .expect("the task flow");
    version.run_limit = Some(RunLimitBinding {
        limit_name: HOURLY_LIMIT.to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    version.run_deadline =
        DeclaredRunDeadline::AfterDueMicros(DeclaredNumber::microseconds_of(RUN_DEADLINE));
    inputs
}

/// Starts one run of [`TASK_FLOW`] under [`HOURLY_LIMIT`].
async fn start_limited(runtime: &TestRuntime) -> Uuid {
    start_limited_after(runtime, Duration::ZERO).await
}

/// Starts one run of [`TASK_FLOW`] under [`HOURLY_LIMIT`], due after `delay`.
async fn start_limited_after(runtime: &TestRuntime, delay: Duration) -> Uuid {
    let mut args = start_args(TASK_FLOW, None);
    args["item"]["run_limit"] = json!({"kind": "whole", "limit": HOURLY_LIMIT});
    if delay > Duration::ZERO {
        let micros = i64::try_from(delay.as_micros()).expect("a short delay");
        args["item"]["due"] = json!({"kind": "after", "delay": micros});
    }
    let (answer, _) = answered(app_call(runtime, "start_workflow", args, b"{}").await);
    run_of(&answer["answer"]["item"])
}

/// A start takes a free place that may be used again only in an hour: the run
/// ends when its deadline passes, not at the end of the reuse delay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_on_a_place_in_its_reuse_delay_ends_at_its_deadline() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_with(hourly_limited_flow(), &database).await;
    let first = start_limited(&runtime).await;
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, first).await,
        WorkflowRunState::Completed
    );

    let second = start_limited(&runtime).await;
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, second).await,
        WorkflowRunState::Active,
        "its place may be used only in an hour"
    );

    runtime
        .clock()
        .advance(PAST_THE_DEADLINE)
        .await
        .expect("the clock advances");
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, second).await,
        WorkflowRunState::Expired
    );
    runtime.close().await.expect("close");
}

/// A run in the wait line gets the place that an ended run frees, and may use
/// it only in an hour: the run ends when its deadline passes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_run_that_gets_a_place_in_its_reuse_delay_ends_at_its_deadline() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_with(hourly_limited_flow(), &database).await;
    let first = start_limited(&runtime).await;
    let waiting = start_limited(&runtime).await;
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, first).await,
        WorkflowRunState::Completed
    );
    assert_eq!(
        workflow_state(&database, waiting).await,
        WorkflowRunState::Active,
        "it got the place of the first run and may use it only in an hour"
    );

    runtime
        .clock()
        .advance(PAST_THE_DEADLINE)
        .await
        .expect("the clock advances");
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, waiting).await,
        WorkflowRunState::Expired
    );
    runtime.close().await.expect("close");
}

/// A delayed run arrives at its limit when it is due. The free place may be
/// used again only in an hour: the run ends when its deadline passes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_run_that_arrives_at_a_place_in_its_reuse_delay_ends_at_its_deadline() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_with(hourly_limited_flow(), &database).await;
    let _first = start_limited(&runtime).await;
    idle(&runtime).await;
    let delayed = start_limited_after(&runtime, ARRIVAL_DELAY).await;
    for (passed, state) in [
        (ARRIVAL_DELAY, WorkflowRunState::Active),
        (PAST_THE_DEADLINE, WorkflowRunState::Expired),
    ] {
        runtime
            .clock()
            .advance(passed)
            .await
            .expect("the clock advances");
        idle(&runtime).await;
        assert_eq!(workflow_state(&database, delayed).await, state);
    }
    runtime.close().await.expect("close");
}
