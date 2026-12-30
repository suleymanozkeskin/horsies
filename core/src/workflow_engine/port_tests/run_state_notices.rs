//! Live PostgreSQL tests of the writers that change the state of a workflow run
//! outside the lifecycle commands: each one raises `state_change_seq`, owes the
//! notice `run_change` and wakes the durable runs that wait for the state, in
//! its own transaction, and the begin of a wake-up ends an active run whose
//! deadline or end window is due.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::durable::wake_up::BeginWakeUpOutcome;
use crate::durable::{DurableBodyResult, DurableContext, DurableTurnOutcome};
use crate::workflow_engine::change_waiters::run_change_waiter_pass;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::run_end_support::pump_graph_of;
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::catalog::{WorkflowRunState, WorkflowStateChangeCause};
use perennial_core_model::core::declarations::WorkflowForm;

/// The parent commands that a pause and a resume of a parent write into the inbox of a child.
pub(super) const PARENT_PAUSE_COMMAND: i16 = 8;
pub(super) const PARENT_RESUME_COMMAND: i16 = 7;

/// A graph of one task step.
async fn graph_harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::LeaveRunning);
    h.register_builder("wf.main", 1, |_| {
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

/// A durable function.
async fn durable_harness() -> GraphTestHarness {
    let spec = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph("dur.w")
    };
    GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await
}

fn yields(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move { Ok(DurableBodyResult::Yield) })
}

/// What a writer must change: the counter and the owed notices of one run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ChangeFacts {
    state_change_seq: i32,
    owed_run_changes: i64,
}

async fn facts_of(h: &GraphTestHarness, run: Uuid) -> ChangeFacts {
    let client = crate::test_support::connect(h.db.url()).await;
    let seq: i32 = client
        .query_one(
            "SELECT state_change_seq FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the counter")
        .get(0);
    let owed: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox \
             WHERE channel = 'run_change' AND payload = $1",
            &[&run.to_string()],
        )
        .await
        .expect("count the owed notices")
        .get(0);
    ChangeFacts {
        state_change_seq: seq,
        owed_run_changes: owed,
    }
}

fn one_change_after(before: ChangeFacts) -> ChangeFacts {
    ChangeFacts {
        state_change_seq: before.state_change_seq + 1,
        owed_run_changes: before.owed_run_changes + 1,
    }
}

/// Writes the command of a parent into the inbox of `run` and arms its wake-up, as the
/// cascade of a parent does.
pub(super) async fn send_parent_command(h: &GraphTestHarness, run: Uuid, command: i16) {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_inbox ( \
                 workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
                 kind, outcome_kind, command, fact_kind, ending_task_policy \
             ) VALUES ($1, nextval('perennial.perennial_workflow_run_inbox_seq'), NULL, NULL, NULL, \
                 4::smallint, NULL, $2, NULL, NULL)",
            &[&run, &command],
        )
        .await
        .expect("write the parent command");
    client
        .execute(
            "SELECT perennial.perennial_arm_wake_up(w.id, w.retention_class_id, r.route_id, \
                 50::smallint, perennial.perennial_now()) \
             FROM perennial.perennial_workflow_runs w \
             JOIN perennial.perennial_workflow_versions v \
               ON v.workflow_version_id = w.workflow_version_id \
             JOIN perennial.perennial_claim_routes r \
               ON r.kind = 2 AND r.workflow_version_id = v.workflow_version_id \
              AND r.queue_id = v.wake_up_queue_id \
             WHERE w.id = $1 \
             LIMIT 1",
            &[&run],
        )
        .await
        .expect("arm the wake-up");
}

/// The doorbells of `run` that no drain sent yet.
async fn owed_doorbells(h: &GraphTestHarness, run: Uuid) -> i64 {
    crate::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox \
             WHERE channel LIKE 'perennial!_route!_%' ESCAPE '!' AND payload = $1::uuid::text",
            &[&run],
        )
        .await
        .expect("read the owed notices")
        .get(0)
}

/// The arm holds the entry locked up to its commit, and a claim passes over a
/// locked entry. So the entry rings again, also when the arm changes nothing.
#[tokio::test]
async fn an_arm_of_an_entry_that_is_due_already_owes_its_doorbell_again() {
    let h = graph_harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    send_parent_command(&h, run, PARENT_PAUSE_COMMAND).await;
    let first = owed_doorbells(&h, run).await;
    send_parent_command(&h, run, PARENT_RESUME_COMMAND).await;
    assert_eq!(owed_doorbells(&h, run).await, first + 1);
    h.teardown().await;
}

/// The notice for a wake-up that a worker holds has a payload of its own form:
/// the claim loops of the route pass over it, and the worker that holds the
/// wake-up routes it to its seat.
#[tokio::test]
async fn an_arm_of_a_held_wake_up_owes_the_notice_of_a_held_wake_up_and_no_doorbell() {
    let h = graph_harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _held = h.begin_next_wake_up_of("wf.main").await;
    let doorbells = owed_doorbells(&h, run).await;
    send_parent_command(&h, run, PARENT_PAUSE_COMMAND).await;
    assert_eq!(owed_doorbells(&h, run).await, doorbells);
    let held_notices: i64 = crate::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox \
             WHERE payload = 'held:' || $1::uuid::text",
            &[&run],
        )
        .await
        .expect("read the owed notices")
        .get(0);
    assert_eq!(held_notices, 1);
    h.teardown().await;
}

async fn state_of(h: &GraphTestHarness, run: Uuid) -> WorkflowRunState {
    h.read_run(run, None).await.run.state
}

#[tokio::test]
async fn a_parent_pause_and_resume_of_a_run_that_is_not_built_yet_raise_the_counter_and_owe_the_notice(
) {
    let h = graph_harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let started = facts_of(&h, run).await;

    send_parent_command(&h, run, PARENT_PAUSE_COMMAND).await;
    let _ = h.pump_one_wake_up(None).await.expect("the pause wake-up");
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Paused);
    let paused = facts_of(&h, run).await;
    assert_eq!(paused, one_change_after(started), "the pause");

    send_parent_command(&h, run, PARENT_RESUME_COMMAND).await;
    let _ = h.pump_one_wake_up(None).await.expect("the resume wake-up");
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Active);
    assert_eq!(
        facts_of(&h, run).await,
        one_change_after(paused),
        "the resume"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_parent_pause_and_resume_of_a_built_graph_run_raise_the_counter_and_owe_the_notice() {
    let h = graph_harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let built = facts_of(&h, run).await;

    send_parent_command(&h, run, PARENT_PAUSE_COMMAND).await;
    let _ = h.pump_one_wake_up(None).await.expect("the pause wake-up");
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Paused);
    let paused = facts_of(&h, run).await;
    assert_eq!(paused, one_change_after(built), "the pause");

    send_parent_command(&h, run, PARENT_RESUME_COMMAND).await;
    let _ = h.pump_one_wake_up(None).await.expect("the resume wake-up");
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Active);
    assert_eq!(
        facts_of(&h, run).await,
        one_change_after(paused),
        "the resume"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_parent_pause_and_resume_of_a_durable_run_raise_the_counter_and_owe_the_notice() {
    let h = durable_harness().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let first = h.durable_turn_of("dur.w", yields).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Yield { .. }));
    let started = facts_of(&h, run).await;

    send_parent_command(&h, run, PARENT_PAUSE_COMMAND).await;
    let _ = h.durable_turn_of("dur.w", yields).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Paused);
    let paused = facts_of(&h, run).await;
    assert_eq!(paused, one_change_after(started), "the pause");

    send_parent_command(&h, run, PARENT_RESUME_COMMAND).await;
    let _ = h.durable_turn_of("dur.w", yields).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Active);
    assert_eq!(
        facts_of(&h, run).await,
        one_change_after(paused),
        "the resume"
    );
    h.teardown().await;
}

/// Registers a wait of the run `waiter` for the state of `run`: it has seen the
/// state that the run has now.
async fn wait_for_the_state_of(h: &GraphTestHarness, run: Uuid, waiter: Uuid) {
    let registered =
        h.db.client()
            .execute(
                "INSERT INTO perennial.perennial_run_change_waiters ( \
                     target_id, waiter_run_id, waiter_step_seq, value_name_id, \
                     seen_state_change_seq, seen_publish_count, waiter_retention_class_id, \
                     target_kind, fact_kind \
                 ) \
                 SELECT t.id, w.id, 1, 0, t.state_change_seq, NULL, w.retention_class_id, \
                        2::smallint, 2::smallint \
                 FROM perennial.perennial_workflow_runs t, perennial.perennial_workflow_runs w \
                 WHERE t.id = $1 AND w.id = $2",
                &[&run, &waiter],
            )
            .await
            .expect("register the wait");
    assert_eq!(registered, 1);
}

/// Runs the next due wake-up of the run under test: a run of `wf.main` or of
/// `dur.w`.
async fn run_next_wake_up(h: &GraphTestHarness, form: WorkflowForm) {
    match form {
        WorkflowForm::Graph => {
            let _outcome = pump_graph_of(h, "wf.main").await.expect("a due wake-up");
        }
        WorkflowForm::DurableFunction => {
            let _report = h.durable_turn_of("dur.w", yields).await;
        }
    }
}

/// The pause and the resume of the parent of `run` each wake a durable run that
/// waits for the state of `run`.
async fn a_parent_command_wakes_a_waiter(h: &GraphTestHarness, form: WorkflowForm, run: Uuid) {
    let waiter = h.start_graph("wf.child", 1, b"{}").await;
    for (command, reached) in [
        (PARENT_PAUSE_COMMAND, WorkflowRunState::Paused),
        (PARENT_RESUME_COMMAND, WorkflowRunState::Active),
    ] {
        wait_for_the_state_of(h, run, waiter).await;
        send_parent_command(h, run, command).await;
        run_next_wake_up(h, form).await;
        assert_eq!(state_of(h, run).await, reached);
        let pass = run_change_waiter_pass(&h.pool, StatementLog::Off)
            .await
            .expect("the change waiter pass");
        assert_eq!(
            pass.waiters_woken, 1,
            "the change to {reached:?} wakes its waiter"
        );
    }
}

#[tokio::test]
async fn a_parent_pause_and_resume_of_a_run_that_is_not_built_yet_wake_the_waiters_of_its_state() {
    let h = graph_harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    a_parent_command_wakes_a_waiter(&h, WorkflowForm::Graph, run).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_parent_pause_and_resume_of_a_built_graph_run_wake_the_waiters_of_its_state() {
    let h = graph_harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    run_next_wake_up(&h, WorkflowForm::Graph).await;
    a_parent_command_wakes_a_waiter(&h, WorkflowForm::Graph, run).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_parent_pause_and_resume_of_a_durable_run_wake_the_waiters_of_its_state() {
    let h = durable_harness().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    run_next_wake_up(&h, WorkflowForm::DurableFunction).await;
    a_parent_command_wakes_a_waiter(&h, WorkflowForm::DurableFunction, run).await;
    h.teardown().await;
}

#[tokio::test]
async fn the_release_of_a_wake_up_at_the_crash_limit_quarantines_the_run_raises_the_counter_and_owes_the_notice(
) {
    let h = durable_harness().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let before = facts_of(&h, run).await;
    let begun = match h.claim_and_begin_wake_up(Some(1)).await {
        Some(BeginWakeUpOutcome::Begun(begun)) => begun,
        other => panic!("the wake-up begins, got {other:?}"),
    };
    let client = crate::test_support::connect(h.db.url()).await;
    let released: String = client
        .query_one(
            "SELECT perennial.perennial_release_wake_up($1, $2, $3, $4, 9::smallint, NULL, NULL, 0, \
                 NULL, NULL, 1::smallint)",
            &[
                &run,
                &begun.retention_class_id,
                &h.ids.worker_id,
                &begun.claim_generation,
            ],
        )
        .await
        .expect("release the wake-up")
        .get(0);
    assert_eq!(released, "QUARANTINED");
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Quarantined);
    assert_eq!(facts_of(&h, run).await, one_change_after(before));
    h.teardown().await;
}

/// One case of the begin of a wake-up on an active durable run (only a durable run has an end
/// window): the due times of the run deadline and
/// the end window (seconds after the start; `None`: not set), and what the run enters.
struct TimerCase {
    deadline_after: Option<i64>,
    end_window_after: Option<i64>,
    intended_end: WorkflowRunState,
    cause: WorkflowStateChangeCause,
}

const TIMER_CASES: [TimerCase; 5] = [
    TimerCase {
        deadline_after: Some(10),
        end_window_after: None,
        intended_end: WorkflowRunState::Expired,
        cause: WorkflowStateChangeCause::EndingByDeadline,
    },
    TimerCase {
        deadline_after: None,
        end_window_after: Some(10),
        intended_end: WorkflowRunState::Cancelled,
        cause: WorkflowStateChangeCause::EndingByEndWindow,
    },
    TimerCase {
        deadline_after: Some(20),
        end_window_after: Some(10),
        intended_end: WorkflowRunState::Cancelled,
        cause: WorkflowStateChangeCause::EndingByEndWindow,
    },
    TimerCase {
        deadline_after: Some(10),
        end_window_after: Some(20),
        intended_end: WorkflowRunState::Expired,
        cause: WorkflowStateChangeCause::EndingByDeadline,
    },
    TimerCase {
        deadline_after: Some(10),
        end_window_after: Some(10),
        intended_end: WorkflowRunState::Cancelled,
        cause: WorkflowStateChangeCause::EndingByEndWindow,
    },
];

#[tokio::test]
async fn the_begin_of_a_wake_up_ends_an_active_run_at_the_earlier_due_timer_and_the_end_window_wins_a_tie(
) {
    for case in TIMER_CASES {
        let h = durable_harness().await;
        h.install_test_clock().await;
        let run = h.start_graph("dur.w", 1, b"{}").await;
        let client = crate::test_support::connect(h.db.url()).await;
        client
            .execute(
                "UPDATE perennial.perennial_workflow_runs \
                 SET deadline = perennial.perennial_now() + $2::float8 * interval '1 second', \
                     end_window_ends_at = perennial.perennial_now() + $3::float8 * interval '1 second' \
                 WHERE id = $1",
                &[
                    &run,
                    &case.deadline_after.map(|seconds| seconds as f64),
                    &case.end_window_after.map(|seconds| seconds as f64),
                ],
            )
            .await
            .expect("set the run timers");
        let before = facts_of(&h, run).await;
        h.advance_clock(30).await;
        assert!(matches!(
            h.claim_and_begin_wake_up(None).await,
            Some(BeginWakeUpOutcome::Begun(_))
        ));
        let detail = h.read_run(run, None).await;
        assert_eq!(detail.run.state, WorkflowRunState::Ending);
        assert_eq!(detail.run.intended_end, Some(case.intended_end));
        let events = h.read_events(run).await;
        let last = events
            .iter()
            .max_by_key(|event| event.seq)
            .expect("an event");
        assert_eq!(last.code, Some(case.cause.to_db_code()));
        assert_eq!(facts_of(&h, run).await, one_change_after(before));
        h.teardown().await;
    }
}

#[tokio::test]
async fn an_insert_of_a_workflow_run_must_name_the_state_change_seq() {
    let h = graph_harness().await;
    let client = crate::test_support::connect(h.db.url()).await;
    let column = client
        .query_one(
            "SELECT column_default, is_nullable FROM information_schema.columns \
             WHERE table_schema = 'perennial' AND table_name = 'perennial_workflow_runs' \
               AND column_name = 'state_change_seq'",
            &[],
        )
        .await
        .expect("read the column");
    let default: Option<String> = column.get(0);
    let nullable: String = column.get(1);
    assert_eq!((default, nullable.as_str()), (None, "NO"));
    h.teardown().await;
}
