//! Races of a graph run's wake-up against the end of one of its steps,
//! against the begin of one, and against a second copy of itself. A step's
//! end takes lock S of the run and writes its 'step ended' item; a wake-up
//! takes the run row and lock X of the run before any in-flight write and
//! reads its inbox after both locks, so it waits for an end that holds lock S
//! and then records that end. A begin that commits while the wake-up waits is
//! later than the start of the wake-up's transaction. A second copy of a
//! wake-up waits for the run row and records nothing more.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::harness::{count, in_flight_tables_written, wait_until_blocked_by, Holder, LockWait};
use super::support::{checkout_statement, pid_in};
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable::child_cascade::ChildCommand;
use perennial_core_durable::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, RunningTestAttempt, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_durable::durable_test_support::run_end::{begin_claimed, claim_without_begin};
use perennial_core_model::catalog::{
    AttemptEndedBy, EndingTaskPolicy, SeatEndCode, WorkflowRunState,
};
use perennial_core_model::core::declarations::{EndHookDeadline, HookTargetSpec};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::claims::BeginAttemptOutcome;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::terminalization::{
    end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem, EndTaskRunKind,
};
use perennial_core_store::broker::BrokerError;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};

/// A graph of two root task steps; it completes when both succeed.
const TWO_STEPS: &str = "wf.two_steps";
/// A graph of one task step with the run hook [`HOOK_TASK`].
const HOOKED: &str = "wf.hooked_end";
/// The task of the run hook of [`HOOKED`].
const HOOK_TASK: &str = "t.hook";

async fn step_ends_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_task(HOOK_TASK, None)
        .with_workflow(WorkflowSpecConfig::graph(TWO_STEPS))
        .with_workflow(
            WorkflowSpecConfig::graph(HOOKED).with_run_hook(HookTargetSpec::Task {
                task_name: HOOK_TASK.to_owned(),
                deadline: EndHookDeadline::NoDeadline,
            }),
        );
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(TWO_STEPS, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t.b"), vec![]),
            ],
            end: GraphEndRule::all_of(
                Some(2),
                vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
            ),
        })
    });
    h.register_builder(HOOKED, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h
}

/// The worker's end of a running step attempt, completed.
pub(super) fn step_end(h: &GraphTestHarness, running: &RunningTestAttempt) -> EndTaskRunItem {
    EndTaskRunItem {
        task_run_id: running.claimed.task_run_id,
        retention_class_id: running.claimed.retention_class_id,
        ended_by: AttemptEndedBy::Worker,
        fence: Some(AttemptFence {
            task_run_id: running.claimed.task_run_id,
            claim_generation: running.claimed.claim_generation,
            worker_id: h.ids.worker_id,
            attempt: running.claimed.attempt,
        }),
        seat_end: Some(SeatEndCode::BodyEnded),
        exit_facts: None,
        key: perennial_core_store::broker::terminalization::RunKey::NoKey,
        codec_root: Some(running.ctx.tree_root),
        kind: EndTaskRunKind::Completed {
            result: Some(perennial_core_model::core::value_codec::PlainStoredValue::of_plain(b"1")),
        },
    }
}

/// What a wake-up did beside the held end of a step.
struct BesideAHeldStepEnd {
    run: Uuid,
    wake_up: Result<GraphWakeUpOutcome, BrokerError>,
    /// The in-flight tables that the wake-up had written when it was seen
    /// waiting for the end's lock.
    written_while_waiting: Vec<String>,
}

/// Runs a run of [`TWO_STEPS`] to both steps running, ends the first, and
/// runs the wake-up of that end while the end of the second step holds its
/// locks with its item written and not committed; commits that end once the
/// wake-up waits for it.
async fn wake_up_beside_a_held_step_end(h: &GraphTestHarness) -> BesideAHeldStepEnd {
    let run = h.start_graph(TWO_STEPS, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let first = h.claim_and_begin_one_task().await.expect("a step runs");
    let second = h
        .claim_and_begin_one_task()
        .await
        .expect("the other step runs");
    h.finish_running_attempt(&first, TaskHandlerOutcome::Completed(b"1".to_vec()), None)
        .await;
    let begun = h.begin_next_wake_up_of(TWO_STEPS).await;
    let observer = h.db.connect().await;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let ender = pid_in(&mut tx, deadline).await;
    let ended = end_task_run_batch_in_tx(
        &mut tx,
        StatementLog::Off,
        None,
        &[step_end(h, &second)],
        EndBatchOptions::default(),
        deadline,
    )
    .await
    .expect("the end of the second step");
    assert!(ended
        .results
        .iter()
        .all(|(_, outcome)| outcome.is_applied_or_already()));
    let (wake_up, written_while_waiting) = tokio::join!(
        execute_graph_wake_up(
            &h.pool,
            StatementLog::Off,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        ),
        async {
            let woken = wait_until_blocked_by(&observer, ender, LockWait::Advisory).await;
            let written = in_flight_tables_written(&observer, woken).await;
            tx.commit(deadline).await.expect("commit the step's end");
            written
        }
    );
    BesideAHeldStepEnd {
        run,
        wake_up,
        written_while_waiting,
    }
}

#[tokio::test]
async fn a_wake_up_beside_a_held_step_end_waits_for_its_run_lock_before_any_in_flight_write_and_both_commit(
) {
    let h = step_ends_fixture().await;
    let race = wake_up_beside_a_held_step_end(&h).await;
    assert_eq!(
        race.written_while_waiting,
        Vec::<String>::new(),
        "the wake-up asks lock X of the run before its first in-flight write"
    );
    let outcome = race.wake_up.expect("the wake-up commits: no deadlock");
    assert!(
        matches!(outcome, GraphWakeUpOutcome::Completed { .. }),
        "got {outcome:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_step_end_item_that_commits_while_the_wake_up_waits_for_the_run_lock_is_recorded_by_that_wake_up(
) {
    let h = step_ends_fixture().await;
    let race = wake_up_beside_a_held_step_end(&h).await;
    let _outcome = race.wake_up.expect("the wake-up");
    let observer = h.db.connect().await;
    let left = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1",
        &[&race.run],
    )
    .await;
    assert_eq!(left, 0, "no item of an end is left behind");
    let end = h.read_run(race.run, None).await;
    assert_eq!(
        end.run.state,
        WorkflowRunState::Completed,
        "the one wake-up recorded both ends"
    );
    h.teardown().await;
}

/// A wake-up that applies the cancel of its parent stops the running steps of its
/// run. The attempt of a step begins here while the wake-up waits for the row of
/// its run, so after the start of its transaction: its stop request is not before
/// its begin.
#[tokio::test]
async fn a_stop_of_a_step_that_began_while_the_wake_up_waited_is_requested_after_the_begin() {
    let h = step_ends_fixture().await;
    let run = h.start_graph(TWO_STEPS, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let claimed = claim_without_begin(&h).await;
    let cancel = ChildCommand::Cancel(EndingTaskPolicy::IncludeRunning);
    h.deliver_from_a_parent(run, cancel).await;
    let begun = h.begin_next_wake_up_of(TWO_STEPS).await;
    let observer = h.db.connect().await;
    let row = Holder::connect(h.db.url()).await;
    row.begin().await;
    let _locked = row
        .query(
            "SELECT 1 FROM perennial.perennial_workflow_runs WHERE id = $1 FOR UPDATE",
            &[&run],
        )
        .await;
    let (wake_up, ()) = tokio::join!(
        execute_graph_wake_up(
            &h.pool,
            StatementLog::Off,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        ),
        async {
            let _waits = wait_until_blocked_by(&observer, row.pid(), LockWait::Row).await;
            let began = begin_claimed(&h, &claimed).await;
            assert!(
                matches!(began, BeginAttemptOutcome::Begun { .. }),
                "the attempt begins while the wake-up waits: {began:?}"
            );
            row.rollback().await;
        }
    );
    assert!(wake_up.is_ok(), "the stop request fails: {wake_up:?}");
    let requested_after_the_begin = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_attempt_queue \
         WHERE task_run_id = $1 AND state = 5 AND stop_requested_at >= begun_at",
        &[&claimed.task_run_id],
    )
    .await;
    assert_eq!(requested_after_the_begin, 1);
    h.teardown().await;
}

#[tokio::test]
async fn two_copies_of_one_wake_up_record_one_end_and_start_one_set_of_run_hooks() {
    let h = step_ends_fixture().await;
    let run = h.start_graph(HOOKED, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let step = h.claim_and_begin_one_task().await.expect("the step runs");
    h.finish_running_attempt(&step, TaskHandlerOutcome::Completed(b"1".to_vec()), None)
        .await;
    let begun = h.begin_next_wake_up_of(HOOKED).await;
    let observer = h.db.connect().await;
    let gate = Holder::connect(h.db.url()).await;
    gate.begin().await;
    gate.lock_run_exclusive(run).await;
    let copy = || {
        execute_graph_wake_up(
            &h.pool,
            StatementLog::Off,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        )
    };
    let (one, two, ()) = tokio::join!(copy(), copy(), async {
        let first = wait_until_blocked_by(&observer, gate.pid(), LockWait::Advisory).await;
        let _second_waits_for_the_run_row =
            wait_until_blocked_by(&observer, first, LockWait::Row).await;
        gate.rollback().await;
    });
    let _one = one.expect("the first copy");
    let _two = two.expect("the second copy");
    let end = h.read_run(run, None).await;
    assert_eq!(end.run.state, WorkflowRunState::Completed);
    let hook_runs = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id = $1 AND origin = 6",
        &[&run],
    )
    .await;
    assert_eq!(hook_runs, 1, "one set of run hooks");
    h.teardown().await;
}
