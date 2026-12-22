//! The operation `ReplayTest` on real live runs: the body of the app code
//! runs over their journals, with no side effect.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use uuid::Uuid;

use super::invalid_call::InvalidDurableCall;
use super::segments::NewSegmentError;
use super::step_without_body::InProcessStep;
use super::step_without_body_tests::{
    body_of, call_step, code_with_bodies, listed_task_of, next_wake_up, FirstAttempt,
};
use super::tests::DurableFixture;
use super::{
    run_hosted_wake_up, DeferredCallCause, DurableBodyError, DurableBodyResult, DurableRunOptions,
    DurableTaskRequest, DurableTurnOutcome,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::registries::TEST_DURABLE_SEGMENT_STEPS;
use crate::client::{Connected, FaultSeam};
use crate::core::registry::task::TaskRegistry;
use crate::core::workflow::WorkflowVersionNumber;
use crate::host::{
    AppCode, AppCodeParts, DurableBody, DurableBodyFuture, DurableContextHandle, HostedCode,
    WorkflowCode, WorkflowCodeKey,
};
use crate::operations::ops::replay_test::{
    ReplayCouldNotTestReason, ReplayReachedStep, ReplayReport, ReplayTest, REPLAY_RUNS_MAXIMUM,
};
use crate::operations::{dispatch, CallMode};
use crate::refusal::{RefusalKind, RegisteredName};
use crate::worker::executor::child_host::ChildStartHook;
use crate::worker::from_manifest::AppCodec;

const PARENT: &str = "dur.parent";
const RECORDED_TASK: &str = "work.echo";
const CHANGED_TASK: &str = "work.inline";

/// A body that runs `task` as a queued step, then completes.
fn step_body(task: &'static str) -> Arc<dyn DurableBody> {
    Arc::new(move |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            ctx.run_step(DurableTaskRequest::new(task, b"\"x\"".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(b"{}".to_vec()))
        })
    })
}

fn code_with(body: Option<Arc<dyn DurableBody>>) -> Arc<AppCode> {
    let mut workflows = WorkflowCode::new();
    if let Some(body) = body {
        workflows
            .register_durable(
                WorkflowCodeKey {
                    name: RegisteredName::new(PARENT.to_owned()).expect("a name"),
                    version: WorkflowVersionNumber::new(1).expect("a version"),
                },
                body,
            )
            .expect("the body registers");
    }
    Arc::new(AppCode::new(AppCodeParts {
        tasks: TaskRegistry::new(),
        database_steps: BTreeMap::new(),
        workflows,
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    }))
}

/// Starts a parent run and runs its first wake-up with the recorded body, so
/// that it is live with one recorded step.
async fn live_run(fx: &DurableFixture) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    let recorded = code_with(None);
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let report = run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &options,
        HostedCode::of_test(recorded),
        step_body(RECORDED_TASK).as_ref(),
    )
    .await
    .expect("the first wake-up runs");
    assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
    run
}

fn definitions() -> Arc<crate::worker::from_manifest::AppDefinitions> {
    let mut definitions = crate::client::client_core::tests::empty_definitions();
    definitions.workflow_versions = vec![crate::broker::registries::WorkflowVersionDeclaration {
        workflow_name: PARENT.to_owned(),
        version: 1,
        wake_up_queue: "default".to_owned(),
        wake_up_priority: 50,
        execution_mode: crate::broker::registries::ExecutionMode::Isolated,
        run_limit: None,
        run_deadline: crate::broker::registries::WorkflowRunDeadline::NoDeadline,
        body: crate::broker::registries::WorkflowVersionBody::DurableFunction {
            segment_limit: TEST_DURABLE_SEGMENT_STEPS,
            observed_definitions: Vec::new(),
            sent_definitions: Vec::new(),
        },
        run_hooks: Vec::new(),
        step_definitions: Vec::new(),
        signals: Vec::new(),
        retention: None,
    }];
    Arc::new(definitions)
}

async fn replay(
    fx: &DurableFixture,
    code: Arc<AppCode>,
    max_runs: u32,
) -> Result<ReplayReport, crate::refusal::Refusal> {
    let connected = Connected::for_test_url(fx.db.url(), 8).await;
    dispatch(
        &connected,
        ReplayTest::new(code, definitions(), max_runs),
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
}

async fn journal_size(fx: &DurableFixture) -> (i64, i64) {
    let steps: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM horsies.horsies_workflow_run_steps",
            &[],
        )
        .await
        .expect("the steps")
        .get(0);
    let runs: i64 = fx
        .db
        .client()
        .query_one("SELECT count(*) FROM horsies.horsies_task_runs", &[])
        .await
        .expect("the task runs")
        .get(0);
    (steps, runs)
}

/// The body that recorded the journal replays clean, and the replay writes no
/// row.
#[tokio::test]
async fn an_unchanged_body_replays_clean_and_writes_nothing() {
    let fx = DurableFixture::new().await;
    let _run = live_run(&fx).await;
    let before = journal_size(&fx).await;
    let report = replay(&fx, code_with(Some(step_body(RECORDED_TASK))), 10)
        .await
        .expect("the replay runs");
    assert_eq!((report.tested, report.not_tested), (1, 0));
    assert!(report.clean(), "{report:?}");
    assert_eq!(journal_size(&fx).await, before, "the replay wrote a row");
}

/// A changed body quarantines its live run at the first difference: the
/// group names the workflow, the version and the difference.
#[tokio::test]
async fn a_changed_body_gives_a_group_with_the_first_difference() {
    let fx = DurableFixture::new().await;
    let run = live_run(&fx).await;
    let before = journal_size(&fx).await;
    let report = replay(&fx, code_with(Some(step_body(CHANGED_TASK))), 10)
        .await
        .expect("the replay runs");
    assert_eq!(report.tested, 1);
    assert!(!report.clean());
    let [group] = report.groups.as_slice() else {
        panic!("one group of one difference, got {:?}", report.groups);
    };
    assert_eq!(
        (group.workflow_name.as_str(), group.workflow_version),
        (PARENT, 1)
    );
    assert_eq!((group.total, group.runs.as_slice()), (1, [run].as_slice()));
    assert!(
        group.first_difference.contains(CHANGED_TASK) || group.first_difference.contains("step"),
        "{}",
        group.first_difference
    );
    assert!(report.could_not_test.is_empty());
    assert_eq!(journal_size(&fx).await, before, "the replay wrote a row");
}

/// A replay test runs no step, so it needs no body of a step. A run replays
/// clean over an ended inline or database step, and over one that waits for
/// its retry.
#[tokio::test]
async fn a_run_with_an_inline_or_a_database_step_replays_clean() {
    for form in [InProcessStep::Inline, InProcessStep::Database] {
        let fx = DurableFixture::new().await;
        for first in [FirstAttempt::Succeeds, FirstAttempt::FailsForARetry] {
            let _run = fx.start_parent(b"{}").await;
            let body = body_of(form, listed_task_of(form));
            let report = next_wake_up(&fx, &code_with_bodies(first), &body).await;
            assert!(
                matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
                "{form:?}, {first:?}: {:?}",
                report.outcome
            );
        }
        let before = journal_size(&fx).await;
        let replayed: Arc<dyn DurableBody> = Arc::new(body_of(form, listed_task_of(form)));
        let report = replay(&fx, code_with(Some(replayed)), 10)
            .await
            .expect("the replay runs");
        assert_eq!((report.tested, report.not_tested), (2, 0), "{form:?}");
        assert!(report.clean(), "{form:?}: {report:?}");
        assert_eq!(
            journal_size(&fx).await,
            before,
            "{form:?}: the replay wrote a row"
        );
    }
}

/// A run that no wake-up began yet replays clean when the first call of its
/// body is an inline or a database step: the replay stops at that call.
#[tokio::test]
async fn a_run_whose_first_call_is_an_inline_or_a_database_step_replays_clean_before_it_begins() {
    let fx = DurableFixture::new().await;
    let _not_begun = fx.start_parent(b"{}").await;
    let before = journal_size(&fx).await;
    for form in [InProcessStep::Inline, InProcessStep::Database] {
        let step_first: Arc<dyn DurableBody> =
            Arc::new(move |ctx: DurableContextHandle| -> DurableBodyFuture {
                Box::pin(async move {
                    let _outcome = call_step(&ctx, form, listed_task_of(form)).await?;
                    Ok(DurableBodyResult::Completed(b"{}".to_vec()))
                })
            });
        let report = replay(&fx, code_with(Some(step_first)), 10)
            .await
            .expect("the replay runs");
        assert_eq!((report.tested, report.not_tested), (1, 0), "{form:?}");
        assert!(report.clean(), "{form:?}: {report:?}");
        assert_eq!(
            journal_size(&fx).await,
            before,
            "{form:?}: the replay wrote a row"
        );
    }
}

/// A version with no body in the app code is listed as one that could not be
/// tested, and the report is not clean.
#[tokio::test]
async fn a_version_with_no_body_could_not_be_tested() {
    let fx = DurableFixture::new().await;
    let run = live_run(&fx).await;
    let report = replay(&fx, code_with(None), 10)
        .await
        .expect("the replay runs");
    assert_eq!(report.tested, 0);
    let [group] = report.could_not_test.as_slice() else {
        panic!("one group, got {:?}", report.could_not_test);
    };
    assert_eq!(group.reason, ReplayCouldNotTestReason::NoBodyInThisBuild);
    assert_eq!(
        (group.step, group.total, group.runs.as_slice()),
        (ReplayReachedStep::NoStepReached, 1, [run].as_slice())
    );
    assert!(!report.clean());
}

/// A body that ends at once with the body error that `refusal` makes, before
/// its first call.
fn refusing_body(refusal: fn() -> DurableBodyError) -> Arc<dyn DurableBody> {
    Arc::new(move |_ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move { Err(refusal()) })
    })
}

/// A body that ends with a refused new segment, a returned workflow failure,
/// an invalid call or a deferred call lists its run under the reason of that
/// cause, at the first step (no recorded step was met). The four causes are
/// four reasons.
#[tokio::test]
async fn a_body_that_ends_with_a_refused_call_lists_its_run_under_the_reason_of_the_cause() {
    let refusals: [(fn() -> DurableBodyError, ReplayCouldNotTestReason); 4] = [
        (
            || {
                DurableBodyError::NewSegment(NewSegmentError::NewSegmentWithOpenSteps {
                    open_steps: 1,
                })
            },
            ReplayCouldNotTestReason::BodyNewSegmentRefused,
        ),
        (
            || DurableBodyError::WorkflowFailed {
                error_code: "DECLINED".to_owned(),
                error_message: None,
                error_data: None,
            },
            ReplayCouldNotTestReason::BodyWorkflowFailed,
        ),
        (
            || DurableBodyError::InvalidCall(InvalidDurableCall::SleepNotAboveZero),
            ReplayCouldNotTestReason::BodyCallInvalid,
        ),
        (
            || DurableBodyError::CallDeferred {
                step_seq: 2,
                cause: DeferredCallCause::KeyMovedDuringCall { tries: 3 },
            },
            ReplayCouldNotTestReason::BodyCallDeferred,
        ),
    ];
    let fx = DurableFixture::new().await;
    let run = live_run(&fx).await;
    for (refusal, expected) in refusals {
        let report = replay(&fx, code_with(Some(refusing_body(refusal))), 10)
            .await
            .expect("the replay runs");
        let [group] = report.could_not_test.as_slice() else {
            panic!("one group, got {:?}", report.could_not_test);
        };
        assert_eq!(group.reason, expected);
        assert_eq!(
            (group.step, group.total, group.runs.as_slice()),
            (ReplayReachedStep::Step(1), 1, [run].as_slice())
        );
        assert!(!report.clean());
    }
}

/// Runs over `max_runs` are counted as not tested; a `max_runs` outside its
/// bounds is refused as an invalid call.
#[tokio::test]
async fn the_runs_over_max_runs_are_not_tested_and_a_max_outside_its_bounds_is_refused() {
    let fx = DurableFixture::new().await;
    let _first = live_run(&fx).await;
    let _second = fx.start_parent(b"{}").await;
    let report = replay(&fx, code_with(Some(step_body(RECORDED_TASK))), 1)
        .await
        .expect("the replay runs");
    assert_eq!((report.tested, report.not_tested), (1, 1));
    assert!(!report.clean(), "a run over max_runs is not tested");

    for refused in [0, REPLAY_RUNS_MAXIMUM + 1] {
        let refusal = replay(&fx, code_with(None), refused)
            .await
            .expect_err("a count outside the bounds is refused");
        assert_eq!(
            refusal.kind,
            RefusalKind::InvalidCall {
                code: crate::catalog::InvalidCallCode::CountOutOfRange,
                field: crate::refusal::CallField::MaxRuns,
            },
            "{refusal:?}"
        );
    }
}
