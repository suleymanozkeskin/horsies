//! Live PostgreSQL tests of the wake-ups that come while a wait for all still
//! misses members: how often they run the body of the function.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use serde_json::json;

use super::*;
use crate::broker::registries::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WorkflowForm,
};
use crate::workflow_engine::durable::{
    DurableBodyResult, DurableContext, DurableTaskRequest, DurableTurnOutcome,
};
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};

/// The durable function of these tests, its step task, and how many of them it
/// starts.
const WAITER: &str = "dur.wait_all";
const STEP_TASK: &str = "t.one_at_a_time";
const STEPS: usize = 4;

/// The step task has one run limit place, so its runs go one after the other
/// and each end comes alone.
async fn harness() -> GraphTestHarness {
    let limit = "one.place".to_owned();
    let binding = RunLimitBinding {
        limit_name: limit.clone(),
        scope: RunLimitScope::WholeLimit,
    };
    let cfg = HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: limit,
            initial_max_open: 1,
            place_reuse_after: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_task(STEP_TASK, Some(binding))
        .with_workflow(WorkflowSpecConfig {
            form: WorkflowForm::DurableFunction,
            ..WorkflowSpecConfig::graph(WAITER)
        });
    GraphTestHarness::new(cfg).await
}

async fn starts_steps_and_waits_for_all(
    ctx: &mut DurableContext,
    body_runs: Arc<AtomicUsize>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let _runs_before = body_runs.fetch_add(1, Ordering::SeqCst);
    let mut members = Vec::with_capacity(STEPS);
    for _ in 0..STEPS {
        let request = DurableTaskRequest::new(STEP_TASK, b"\"x\"".to_vec());
        members.push(WaitMember::Step(ctx.start_task(request).await?));
    }
    let _answers = ctx.wait_all(&members, &[], WaitUntil::NoTimeBound).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn body(
    body_runs: &Arc<AtomicUsize>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let body_runs = Arc::clone(body_runs);
    move |ctx| Box::pin(starts_steps_and_waits_for_all(ctx, body_runs))
}

/// Runs the step task that has the place, and ends it.
async fn end_one_step(h: &GraphTestHarness) {
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("the next step has the place");
    let result = TaskHandlerOutcome::ok_json(&json!(1));
    h.finish_running_attempt(&running, result, None).await;
}

#[tokio::test]
async fn the_body_does_not_run_again_while_a_wait_for_all_misses_members() {
    let h = harness().await;
    let _run = h.start_graph(WAITER, 1, b"{}").await;
    let body_runs = Arc::new(AtomicUsize::new(0));
    let opened = h.durable_turn_of(WAITER, body(&body_runs)).await;
    assert!(
        matches!(opened.outcome, DurableTurnOutcome::Suspend { .. }),
        "got {:?}",
        opened.outcome
    );
    for ended in 1..STEPS {
        end_one_step(&h).await;
        let woken = h.durable_turn_of(WAITER, body(&body_runs)).await;
        assert!(
            matches!(
                woken.outcome,
                DurableTurnOutcome::Suspend {
                    steps_recorded: 1,
                    next_due_at: None,
                }
            ),
            "{ended} of {STEPS} steps ended: got {:?}",
            woken.outcome
        );
    }
    assert_eq!(
        body_runs.load(Ordering::SeqCst),
        1,
        "only the wake-up that opened the wait ran the body"
    );
    end_one_step(&h).await;
    let answered = h.durable_turn_of(WAITER, body(&body_runs)).await;
    assert!(
        matches!(answered.outcome, DurableTurnOutcome::Completed { .. }),
        "got {:?}",
        answered.outcome
    );
    assert_eq!(body_runs.load(Ordering::SeqCst), 2, "the answer runs it");
}

/// An operator who resumes a run sees at once whether its record still replays,
/// also when the end of a step comes in the same wake-up.
#[tokio::test]
async fn a_resume_runs_the_body_although_the_wait_for_all_misses_members() {
    let h = harness().await;
    let run = h.start_graph(WAITER, 1, b"{}").await;
    let body_runs = Arc::new(AtomicUsize::new(0));
    let _opened = h.durable_turn_of(WAITER, body(&body_runs)).await;
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("the first step has the place");
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let paused = h.durable_turn_of(WAITER, body(&body_runs)).await;
    assert!(
        matches!(paused.outcome, DurableTurnOutcome::Suspend { .. }),
        "got {:?}",
        paused.outcome
    );
    assert_eq!(body_runs.load(Ordering::SeqCst), 1, "a paused run");

    let result = TaskHandlerOutcome::ok_json(&json!(1));
    h.finish_running_attempt(&running, result, None).await;
    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let resumed = h.durable_turn_of(WAITER, body(&body_runs)).await;
    assert!(
        matches!(resumed.outcome, DurableTurnOutcome::Suspend { .. }),
        "got {:?}",
        resumed.outcome
    );
    assert_eq!(body_runs.load(Ordering::SeqCst), 2, "a resumed run");
}
