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
    ClaimPassOutcome, ClaimPassScope, PreparedBegunWakeUp, RegisteredTaskBodies,
    RegisteredWorkflowVersions, WakeUpClaimPassOutcome,
};
use crate::worker::held_claims::HeldClaims;
use perennial_core_durable::durable::DurableBodyResult;
use perennial_core_durable::durable_test_support::claims_replaced_wake_ups::{
    break_the_wake_up_record, run_lost_in_a_reused_child,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    retrying_task_options, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::declarations::{EndHookDeadline, HookTargetSpec, WorkflowForm};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::claims::{
    ClaimAttemptsRequest, ClaimWakeUpsRequest, SkippedTaskNameIds,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::test_support::broken_rows::{change_one_row, lift_checks};
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::LogCapture;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};

/// A durable function whose end starts one task run of `t.hook`.
const HOOKED: &str = "dur.hooked";

/// Claims the due attempts of the task `task` through the claim pass, which
/// reads and decodes each input and begins its attempt.
async fn attempt_pass(h: &GraphTestHarness, task: &str) -> ClaimPassOutcome {
    let request = ClaimAttemptsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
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
async fn wake_up_pass(h: &GraphTestHarness) -> (WakeUpClaimPassOutcome, Vec<PreparedBegunWakeUp>) {
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(16),
        runs_held_by_worker: Vec::new(),
    };
    let mut begun = Vec::new();
    let pass = run_wake_up_claim_and_begin_pass(
        &h.pool,
        StatementLog::Off,
        &request,
        &RegisteredWorkflowVersions::default(),
        None,
        &CancellationToken::new(),
        |wake_up| begun.push(wake_up),
    )
    .await
    .expect("the wake-up claim pass");
    (pass, begun)
}

/// Asserts that `pass` begins only `good`, and counts the failed begin of
/// `broken`.
fn assert_only_the_broken_run_is_counted(pass: &ClaimPassOutcome, good: Uuid, broken: Uuid) {
    let begun: Vec<Uuid> = pass
        .ready_to_dispatch
        .iter()
        .map(|begun| begun.attempt.task_run_id)
        .collect();
    assert_eq!(
        (begun, &pass.unreadable_task_run_ids),
        (vec![good], &vec![broken]),
        "{:?}",
        pass.end
    );
    assert!(pass.unbegun.is_empty());
    assert_eq!(pass.end, ClaimPassEnd::Complete);
}

/// The end row of `run`: its outcome, its ender, its code, and whether it names
/// an attempt.
async fn end_of(h: &GraphTestHarness, run: Uuid) -> (i16, i16, String, bool) {
    let row =
        h.db.client()
            .query_one(
                "SELECT e.outcome, e.ended_by, ec.code, e.final_attempt IS NOT NULL \
                 FROM perennial.perennial_task_run_ends e \
                 JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
                 WHERE e.task_run_id = $1",
                &[&run],
            )
            .await
            .expect("the run ended");
    (row.get(0), row.get(1), row.get(2), row.get(3))
}

/// The end of a run whose stored record cannot be read.
fn unreadable_end() -> (i16, i16, String, bool) {
    (2, 9, "TASK_RUN_RECORD_UNREADABLE".to_owned(), false)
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
            "SELECT id FROM perennial.perennial_task_runs WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the run has one task run")
        .get(0)
}

/// The stored input of one hook run is no reference to an end, so its attempt
/// has no input, and the run, of one attempt, ends. The hook run that was claimed
/// with it begins in the same pass.
#[tokio::test]
async fn a_hook_run_with_a_broken_reference_ends_and_the_run_claimed_with_it_begins() {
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
        "UPDATE perennial.perennial_task_runs SET input = '\\x7b7d' WHERE id = $1",
        &[&broken],
    )
    .await;

    let pass = attempt_pass(&h, "t.hook").await;

    assert_only_the_broken_run_is_counted(&pass, good, broken);
    assert_eq!(end_of(&h, broken).await, unreadable_end());
    let message: String = h
        .db
        .client()
        .query_one(
            "SELECT error_message FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
            &[&broken],
        )
        .await
        .expect("the end of the hook run")
        .get(0);
    assert_eq!(
        message,
        format!(
            "the stored record of the task run cannot be read: the stored input of hook task run \
             {broken} does not decode: hook reference format byte 123; expected 225"
        )
    );
    h.teardown().await;
}

/// The one task run of a new run of `wf.main`, which waits for its attempt.
async fn waiting_step_task(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    task_run_of(h, run).await
}

/// Registers the graph `wf.main` with one task step, which runs `t.a` and has
/// the end hooks `end_hooks`.
fn register_one_step_graph(h: &mut GraphTestHarness, end_hooks: Vec<HookTargetSpec>) {
    h.register_builder("wf.main", 1, move |_| {
        let mut step = GraphTaskNodeSpec::new("t.a");
        step.end_hooks = end_hooks.clone();
        let node = GraphNodeSpec::task(1, "only", step, vec![]);
        Ok(GraphBlueprint {
            nodes: vec![node],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
}

/// The row of one step task run names the step 0, and the first step has the
/// number 1. The task run ends, and its workflow run goes on by its own rules: the
/// step fails, its end hook starts and reads that end, and the run fails. The task
/// run that was claimed with it begins in the same pass.
#[tokio::test]
async fn a_step_task_run_with_no_step_number_ends_its_step_and_the_hook_of_the_step_reads_the_end()
{
    let config = HarnessConfig::default().with_task("t.hook", None);
    let mut h = GraphTestHarness::new(config).await;
    let hook = HookTargetSpec::Task {
        task_name: "t.hook".to_owned(),
        deadline: EndHookDeadline::NoDeadline,
    };
    register_one_step_graph(&mut h, vec![hook]);
    let broken = waiting_step_task(&h).await;
    let good = waiting_step_task(&h).await;
    let client = h.db.client();
    let owner: Uuid = client
        .query_one(
            "SELECT workflow_run_id FROM perennial.perennial_task_runs WHERE id = $1",
            &[&broken],
        )
        .await
        .expect("the run of the step")
        .get(0);
    change_one_row(
        client,
        "UPDATE perennial.perennial_task_runs SET step_seq = 0 WHERE id = $1",
        &[&broken],
    )
    .await;

    let pass = attempt_pass(&h, "t.a").await;

    assert_only_the_broken_run_is_counted(&pass, good, broken);
    assert_eq!(end_of(&h, broken).await, unreadable_end());
    let (woken, _outcome) = h
        .pump_one_wake_up(None)
        .await
        .expect("the end of the step wakes its run");
    assert_eq!(woken, owner);
    let ended = client
        .query_one(
            "SELECT s.state, ec.code, r.state \
             FROM perennial.perennial_workflow_run_steps s \
             JOIN perennial.perennial_workflow_runs r ON r.id = s.workflow_run_id \
             JOIN perennial.perennial_task_run_ends o ON o.task_run_id = s.task_run_id \
             JOIN perennial.perennial_error_codes ec ON ec.error_code_id = o.error_code_id \
             WHERE s.workflow_run_id = $1 AND s.step_seq = 1",
            &[&owner],
        )
        .await
        .expect("the step of the run");
    assert_eq!(ended.get::<_, i16>(0), 5, "the step failed");
    assert_eq!(ended.get::<_, String>(1), "TASK_RUN_RECORD_UNREADABLE");
    assert_eq!(
        ended.get::<_, i16>(2),
        WorkflowRunState::Failed.to_db_code(),
        "the run failed by its end rule"
    );

    let hook_pass = attempt_pass(&h, "t.hook").await;

    let [hook_run] = hook_pass.ready_to_dispatch.as_slice() else {
        panic!("the hook of the step begins: {:?}", hook_pass.end);
    };
    let text = String::from_utf8(hook_run.input.clone()).expect("the input is text");
    assert!(text.contains("TASK_RUN_RECORD_UNREADABLE"), "{text}");
    h.teardown().await;
}

/// The row of the attempt that a claimed attempt replaces has a seat end that no
/// build writes. The run, of two attempts, waits again after its first failed
/// begin and ends at the second one. The task run that was claimed with it begins
/// in the same pass.
#[tokio::test]
async fn a_run_with_a_broken_superseded_row_ends_at_its_second_failed_begin() {
    let retried = retrying_task_options(2, &["TEMP_ERR"]);
    let config = HarnessConfig::default().with_task_options("t.a", retried);
    let mut h = GraphTestHarness::new(config).await;
    register_one_step_graph(&mut h, Vec::new());
    let broken = waiting_step_task(&h).await;
    let first = h.claim_and_begin_one_task().await.expect("attempt 1");
    let retry = TaskHandlerOutcome::fail_retry("TEMP_ERR", "again", Duration::ZERO);
    h.finish_running_attempt(&first, retry, None).await;
    let good = waiting_step_task(&h).await;
    let client = h.db.client();
    lift_checks(
        client,
        "perennial_task_run_superseded_attempts",
        &["perennial_task_run_superseded_attempts_ended_how_known"],
    )
    .await;
    change_one_row(
        client,
        "UPDATE perennial.perennial_task_run_superseded_attempts SET ended_how = 99 \
         WHERE task_run_id = $1",
        &[&broken],
    )
    .await;

    let pass = attempt_pass(&h, "t.a").await;

    assert_only_the_broken_run_is_counted(&pass, good, broken);
    change_one_row(
        client,
        "UPDATE perennial.perennial_attempt_queue SET due_at = perennial.perennial_now() \
         WHERE task_run_id = $1 AND state = 1 AND attempt = 2 AND failed_begins = 1",
        &[&broken],
    )
    .await;

    let last = attempt_pass(&h, "t.a").await;

    assert_eq!(last.unreadable_task_run_ids, vec![broken]);
    assert_eq!(end_of(&h, broken).await, unreadable_end());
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

    let (pass, ready) = wake_up_pass(&h).await;

    let begun: Vec<Uuid> = ready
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
