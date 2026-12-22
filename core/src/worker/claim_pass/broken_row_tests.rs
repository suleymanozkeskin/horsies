//! Live PostgreSQL tests of the two claim passes of a worker that meet a stored
//! row that breaks its contract: it concerns its own run only, and the pass begins
//! each run that it claimed with it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    run_claim_and_begin_pass, run_wake_up_claim_and_begin_pass, BeginRoom, ClaimPassEnd,
    ClaimPassOutcome, ClaimPassScope, RegisteredTaskBodies, RegisteredWorkflowVersions,
    WakeUpClaimPassOutcome,
};
use crate::broker::claims::{
    break_the_wake_up_record, run_lost_in_a_reused_child, ClaimAttemptsRequest, ClaimLimit,
    ClaimWakeUpsRequest, SkippedTaskNameIds,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::registries::{EndHookDeadline, ExecutionMode, HookTargetSpec, WorkflowForm};
use crate::test_support::broken_rows::{change_one_row, lift_checks};
use crate::test_support::LogCapture;
use crate::worker::held_claims::HeldClaims;
use crate::workflow_engine::durable::DurableBodyResult;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::support::{
    retrying_task_options, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};

/// A durable function whose end starts one task run of `t.hook`.
const HOOKED: &str = "dur.hooked";

/// Claims the due attempts of the task `task` through the claim pass, which
/// reads and decodes each input and begins its attempt.
async fn attempt_pass(h: &GraphTestHarness, task: &str) -> ClaimPassOutcome {
    let request = ClaimAttemptsRequest {
        worker_id: h.ids.worker_id,
        routes: h.all_attempt_routes(),
        limit: ClaimLimit::from_constant(16),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let bodies =
        RegisteredTaskBodies::from_ids([(h.ids.task_names[task], ExecutionMode::SharedAsync)]);
    run_claim_and_begin_pass(
        &h.pool,
        StatementLog::Off,
        &request,
        ClaimPassScope {
            registered_bodies: &bodies,
            codec: None,
            begin_room: BeginRoom::unbounded(),
            held_claims: &HeldClaims::default(),
        },
        NoticeDrain::LeaveInOutbox,
        &CancellationToken::new(),
    )
    .await
    .expect("the claim pass")
}

/// Claims every due wake-up through the claim pass, which probes the replaced
/// wake-ups and begins each run.
async fn wake_up_pass(h: &GraphTestHarness) -> WakeUpClaimPassOutcome {
    let request = ClaimWakeUpsRequest {
        worker_id: h.ids.worker_id,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(16),
        runs_held_by_worker: Vec::new(),
    };
    run_wake_up_claim_and_begin_pass(
        &h.pool,
        StatementLog::Off,
        &request,
        &RegisteredWorkflowVersions::default(),
        None,
        &CancellationToken::new(),
    )
    .await
    .expect("the wake-up claim pass")
}

/// Asserts that `pass` begins only `good`, and gives the claim of `broken` back
/// for `breach`.
fn assert_only_the_broken_run_is_given_back(
    pass: &ClaimPassOutcome,
    good: Uuid,
    broken: Uuid,
    breach: &str,
) {
    let begun: Vec<Uuid> = pass
        .ready_to_dispatch
        .iter()
        .map(|attempt| attempt.task_run_id)
        .collect();
    let given_back: Vec<Uuid> = pass
        .unbegun
        .iter()
        .map(|claim| claim.claimed.task_run_id)
        .collect();
    assert_eq!(
        (begun, given_back),
        (vec![good], vec![broken]),
        "{:?}",
        pass.end
    );
    let ClaimPassEnd::Failed(failure) = &pass.end else {
        panic!("the pass met a broken row: {:?}", pass.end);
    };
    assert_eq!(failure.cause, breach);
    assert!(!failure.retryable, "a repeat reads the same row");
}

/// The hook task run that the end of a new run of [`HOOKED`] started.
async fn hook_run_of_an_ended_run(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph(HOOKED, 1, b"{}").await;
    let _ended = h
        .durable_turn_of(HOOKED, |_ctx| {
            Box::pin(async move { Ok(DurableBodyResult::Completed(b"1".to_vec())) })
        })
        .await;
    task_run_of(h, run).await
}

/// The one task run of the workflow run `run`.
async fn task_run_of(h: &GraphTestHarness, run: Uuid) -> Uuid {
    h.db.client()
        .query_one(
            "SELECT id FROM horsies.horsies_task_runs WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the run has one task run")
        .get(0)
}

/// The stored input of one hook run is no reference to an end, so its attempt
/// has no input. The hook run that was claimed with it begins in the same pass.
#[tokio::test]
async fn a_hook_run_with_a_broken_reference_is_given_back_and_the_run_claimed_with_it_begins() {
    let hook = HookTargetSpec::Task {
        task_name: "t.hook".to_owned(),
        deadline: EndHookDeadline::NoDeadline,
    };
    let config = HarnessConfig::default()
        .with_task("t.hook", None)
        .with_workflow(WorkflowSpecConfig {
            form: WorkflowForm::DurableFunction,
            ..WorkflowSpecConfig::graph(HOOKED).with_run_hook(hook)
        });
    let h = GraphTestHarness::new(config).await;
    let broken = hook_run_of_an_ended_run(&h).await;
    let good = hook_run_of_an_ended_run(&h).await;
    change_one_row(
        h.db.client(),
        "UPDATE horsies.horsies_task_runs SET input = '\\x7b7d' WHERE id = $1",
        &[&broken],
    )
    .await;

    let pass = attempt_pass(&h, "t.hook").await;

    let breach = format!(
        "the stored input of hook task run {broken} does not decode: hook reference format byte \
         123; expected 225"
    );
    assert_only_the_broken_run_is_given_back(&pass, good, broken, &breach);
    h.teardown().await;
}

/// The one task run of a new run of `wf.main`, which waits for its attempt.
async fn waiting_step_task(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    task_run_of(h, run).await
}

/// Registers the graph `wf.main` with one task step, which runs `t.a`.
fn register_one_step_graph(h: &mut GraphTestHarness) {
    h.register_builder("wf.main", 1, |_| {
        let node = GraphNodeSpec::task(1, "only", GraphTaskNodeSpec::new("t.a"), vec![]);
        Ok(GraphBlueprint {
            nodes: vec![node],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
}

/// The row of one step task run names the step 0, and the first step has the
/// number 1. The task run that was claimed with it begins in the same pass.
#[tokio::test]
async fn a_step_task_run_with_no_step_number_is_given_back_and_the_run_claimed_with_it_begins() {
    let mut h = GraphTestHarness::new(HarnessConfig::default()).await;
    register_one_step_graph(&mut h);
    let broken = waiting_step_task(&h).await;
    let good = waiting_step_task(&h).await;
    let owner: Uuid =
        h.db.client()
            .query_one(
                "SELECT workflow_run_id FROM horsies.horsies_task_runs WHERE id = $1",
                &[&broken],
            )
            .await
            .expect("the run of the step")
            .get(0);
    change_one_row(
        h.db.client(),
        "UPDATE horsies.horsies_task_runs SET step_seq = 0 WHERE id = $1",
        &[&broken],
    )
    .await;

    let pass = attempt_pass(&h, "t.a").await;

    let breach = format!(
        "task run {broken} of origin 4 breaks its contract: it names the workflow run \
         Some({owner}) and the step Some(0)"
    );
    assert_only_the_broken_run_is_given_back(&pass, good, broken, &breach);
    h.teardown().await;
}

/// The row of the attempt that a claimed attempt replaces has a seat end that no
/// build writes. The task run that was claimed with it begins in the same pass.
#[tokio::test]
async fn an_attempt_after_a_broken_superseded_row_is_given_back_and_the_run_claimed_with_it_begins()
{
    let retried = retrying_task_options(2, &["TEMP_ERR"]);
    let config = HarnessConfig::default().with_task_options("t.a", retried);
    let mut h = GraphTestHarness::new(config).await;
    register_one_step_graph(&mut h);
    let broken = waiting_step_task(&h).await;
    let first = h.claim_and_begin_one_task().await.expect("attempt 1");
    let retry = TaskHandlerOutcome::fail_retry("TEMP_ERR", "again", Duration::ZERO);
    h.finish_running_attempt(&first, retry, None).await;
    let good = waiting_step_task(&h).await;
    let client = h.db.client();
    lift_checks(
        client,
        "horsies_task_run_superseded_attempts",
        &["horsies_task_run_superseded_attempts_ended_how_known"],
    )
    .await;
    change_one_row(
        client,
        "UPDATE horsies.horsies_task_run_superseded_attempts SET ended_how = 99 \
         WHERE task_run_id = $1",
        &[&broken],
    )
    .await;

    let pass = attempt_pass(&h, "t.a").await;

    let breach =
        format!("superseded attempt 1 of task run {broken} has the seat end 99, outside its CHECK");
    assert_only_the_broken_run_is_given_back(&pass, good, broken, &breach);
    h.teardown().await;
}

/// The record of the last wake-up of one run is broken, so it does not say
/// whether the next one needs a fresh process: the run waits for a fresh child,
/// and the log names the record. The run that was claimed with it begins.
#[tokio::test]
async fn a_run_with_a_broken_wake_up_record_gets_a_fresh_child_and_the_run_claimed_with_it_begins()
{
    let h = GraphTestHarness::default_harness().await;
    let broken = run_lost_in_a_reused_child(&h).await;
    break_the_wake_up_record(&h, broken).await;
    let good = h.start_graph("wf.child", 1, b"{}").await;
    let capture = LogCapture::new();
    let _capturing = capture.set_default();

    let pass = wake_up_pass(&h).await;

    let begun: Vec<Uuid> = pass
        .ready_to_dispatch
        .iter()
        .map(|wake_up| wake_up.workflow_run_id)
        .collect();
    let for_a_fresh_child: Vec<Uuid> = pass
        .confirmations
        .iter()
        .map(|claimed| claimed.workflow_run_id)
        .collect();
    assert_eq!((begun, for_a_fresh_child), (vec![good], vec![broken]));
    let logged = capture.lines_starting(
        tracing::Level::ERROR,
        "a claimed run has a broken wake-up record (",
    );
    let causes: Vec<&str> = logged
        .iter()
        .filter_map(|event| event.field("cause"))
        .collect();
    let breach = format!(" of workflow run {broken} has the seat end 99, outside its CHECK");
    assert!(
        matches!(causes.as_slice(), [cause] if cause.ends_with(&breach)),
        "{causes:?}"
    );
    h.teardown().await;
}
