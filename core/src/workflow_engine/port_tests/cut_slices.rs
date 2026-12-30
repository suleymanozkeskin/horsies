//! A wake-up of a graph run with more work than one slice takes: the slice commits
//! a part, and the next wake-up, due at once, goes on. The end is the end that one
//! slice would give. The work that set statements do costs the same statements for
//! any number of steps.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::pools::session_core_pool_for_test_url_with_timeout;
use crate::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use crate::test_support::LogCapture;
use crate::workflow_engine::graph_runtime::{
    ChildAtParentEnd, GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphSignalWaitNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::run_end_support::send_test_signal;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::workflow_engine::slice_work::{PIECES_WITH_STATEMENTS_MAXIMUM, SET_ROWS_MAXIMUM};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};
use perennial_core_model::core::declarations::{EndHookDeadline, HookTargetSpec};

const GRAPH: &str = "wf.cut";
/// The same kind of graph as [`GRAPH`] with more steps.
const LARGER_GRAPH: &str = "wf.cut_larger";
const CHILD: &str = "wf.child";
const GO: &str = "go";
const HOOK_TASK: &str = "t.hook";
/// The due time of each wait of these graphs.
const WAIT_SECONDS: u64 = 60;

/// A harness with the graphs [`GRAPH`], built by `graph`, and [`LARGER_GRAPH`],
/// built by `larger`, each with the signal [`GO`].
async fn harness_of(
    graph: impl Fn() -> GraphBlueprint + Send + Sync + 'static,
    larger: impl Fn() -> GraphBlueprint + Send + Sync + 'static,
) -> GraphTestHarness {
    let config = HarnessConfig::default()
        .with_task(HOOK_TASK, None)
        .with_workflow(WorkflowSpecConfig::graph(GRAPH).with_signal(GO, 64))
        .with_workflow(WorkflowSpecConfig::graph(LARGER_GRAPH).with_signal(GO, 64));
    let mut h = GraphTestHarness::new(config).await;
    h.register_builder(GRAPH, 1, move |_| Ok(graph()));
    h.register_builder(LARGER_GRAPH, 1, move |_| Ok(larger()));
    h
}

fn wait_for_go(step_seq: i32, after: Vec<GraphEdge>) -> GraphNodeSpec {
    let spec = GraphSignalWaitNodeSpec {
        signal_name: GO.to_owned(),
        match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
        match_key: crate::workflow_engine::signals::WaitMatchKey::NotGiven,
        until: GraphTimerTarget::after_duration(Duration::from_secs(WAIT_SECONDS)),
        publish_as: None,
    };
    GraphNodeSpec::signal_wait(step_seq, format!("wait{step_seq}"), spec, after)
}

/// A task, and a signal wait after it that ends the run.
fn a_wait_after_a_task() -> GraphBlueprint {
    let task = GraphTaskNodeSpec::new("t.a");
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "task", task, vec![]),
            wait_for_go(2, vec![GraphEdge::succeeded(1)]),
        ],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(2)]),
    }
}

/// `count` roots of `node`; the run ends when each of them ended.
fn roots(count: usize, node: impl Fn(i32) -> GraphNodeSpec) -> GraphBlueprint {
    let steps = 1..=i32::try_from(count).expect("a step number");
    GraphBlueprint {
        nodes: steps.clone().map(node).collect(),
        end: GraphEndRule::all_of(None, steps.map(GraphEdge::ended).collect()),
    }
}

/// Starts a run of [`a_wait_after_a_task`] and runs it until its signal waits.
async fn run_until_the_signal_waits(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _driven = h.drive_until_quiescent(None, 10).await;
    run
}

/// Writes `count` items to the inbox of `run` that repeat the end of its step 1,
/// and then sends its signal, which makes the next wake-up due. A slice writes an
/// event for each repeated end.
async fn repeat_an_end_and_send_go(h: &GraphTestHarness, run: Uuid, count: usize) {
    let count = i32::try_from(count).expect("an item count");
    let _written =
        h.db.client()
            .execute(
                "INSERT INTO perennial.perennial_workflow_run_inbox \
                 (workflow_run_id, seq, step_seq, kind, outcome_kind) \
             SELECT $1, nextval('perennial.perennial_workflow_run_inbox_seq'), 1, 1::smallint, \
                    1::smallint \
             FROM generate_series(1, $2::integer)",
                &[&run, &count],
            )
            .await
            .expect("write the repeated ends");
    let _sent = send_test_signal(h, run, GRAPH, GO, b"1")
        .await
        .expect("the signal is accepted");
}

/// The outcomes of the due wake-ups, until none is due.
async fn outcomes_of_the_due_wake_ups(h: &GraphTestHarness) -> Vec<GraphWakeUpOutcome> {
    let mut outcomes = Vec::new();
    while let Some((_run, outcome)) = h.pump_one_wake_up(None).await {
        outcomes.push(outcome);
    }
    outcomes
}

/// The number of statements of the next wake-up of `workflow`.
async fn statements_of_the_next_wake_up(h: &GraphTestHarness, workflow: &str) -> usize {
    let begun = h.begin_next_wake_up_of(workflow).await;
    let capture = LogCapture::new();
    {
        let _capturing = capture.set_default();
        let _outcome = Box::pin(execute_graph_wake_up(
            &h.pool,
            StatementLog::Info,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        ))
        .await
        .expect("the graph wake-up");
    }
    let events = capture.events();
    let statements = events
        .iter()
        .filter(|event| event.field("statement").is_some());
    statements.count()
}

#[tokio::test]
async fn an_inbox_above_the_bound_of_a_slice_takes_more_than_one_wake_up() {
    let h = harness_of(a_wait_after_a_task, a_wait_after_a_task).await;
    let run = run_until_the_signal_waits(&h).await;
    repeat_an_end_and_send_go(&h, run, 2 * PIECES_WITH_STATEMENTS_MAXIMUM).await;
    let outcomes = outcomes_of_the_due_wake_ups(&h).await;
    assert!(
        matches!(
            outcomes.as_slice(),
            [
                GraphWakeUpOutcome::Yielded,
                GraphWakeUpOutcome::Yielded,
                GraphWakeUpOutcome::Completed { .. },
            ]
        ),
        "{outcomes:?}"
    );
    h.teardown().await;
}

/// The signal came before the due time of its wait. A slice that leaves its item in
/// the inbox does not end the wait by its due time.
#[tokio::test]
async fn a_signal_that_a_slice_left_in_the_inbox_ends_its_wait_after_the_due_time() {
    let h = harness_of(a_wait_after_a_task, a_wait_after_a_task).await;
    h.install_test_clock().await;
    let run = run_until_the_signal_waits(&h).await;
    repeat_an_end_and_send_go(&h, run, 2 * PIECES_WITH_STATEMENTS_MAXIMUM).await;
    let past_the_due_time = 2 * i64::try_from(WAIT_SECONDS).expect("seconds");
    h.advance_clock(past_the_due_time).await;
    let _outcomes = outcomes_of_the_due_wake_ups(&h).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

/// The bound of a slice, in seconds, and its slow items: together they take longer
/// than the bound.
const SLICE_SECONDS: u32 = 4;
const SLOW_ITEMS: usize = 20;
const MAKE_EVENTS_SLOW: &str = "\
    CREATE FUNCTION perennial.test_slow_event() RETURNS trigger LANGUAGE plpgsql AS $body$ \
    BEGIN \
        PERFORM pg_sleep(0.25); \
        RETURN NEW; \
    END $body$; \
    CREATE TRIGGER test_slow_event BEFORE INSERT ON perennial.perennial_workflow_run_events \
        FOR EACH ROW EXECUTE FUNCTION perennial.test_slow_event()";
const MAKE_EVENTS_FAST: &str =
    "DROP TRIGGER test_slow_event ON perennial.perennial_workflow_run_events";

/// A slice that would pass its deadline commits what it did, so the next one does
/// not meet the same work again.
#[tokio::test]
async fn a_slice_of_slow_statements_commits_a_part_before_its_deadline() {
    let h = harness_of(a_wait_after_a_task, a_wait_after_a_task).await;
    let run = run_until_the_signal_waits(&h).await;
    repeat_an_end_and_send_go(&h, run, SLOW_ITEMS).await;
    let client = h.db.client();
    client
        .batch_execute(MAKE_EVENTS_SLOW)
        .await
        .expect("make the events slow");
    let begun = h.begin_next_wake_up_of(GRAPH).await;
    let pool = session_core_pool_for_test_url_with_timeout(h.db.url(), 4, SLICE_SECONDS);
    let slice = Box::pin(execute_graph_wake_up(
        &pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    ))
    .await;
    assert!(
        matches!(slice, Ok(GraphWakeUpOutcome::Yielded)),
        "{slice:?}"
    );
    pool.close();

    client
        .batch_execute(MAKE_EVENTS_FAST)
        .await
        .expect("make the events fast");
    let _outcomes = outcomes_of_the_due_wake_ups(&h).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

/// The drain cancels the entries that fit into the rows of one slice, and the run
/// stays in its ending until the next one cancelled the rest.
#[tokio::test]
async fn a_cancel_of_more_steps_than_one_slice_takes_ends_the_run_in_the_next_wake_up() {
    let task = |step| {
        GraphNodeSpec::task(
            step,
            format!("n{step}"),
            GraphTaskNodeSpec::new("t.a"),
            vec![],
        )
    };
    let steps = SET_ROWS_MAXIMUM + 1;
    let mut h = harness_of(a_wait_after_a_task, move || roots(steps, task)).await;
    h.wake_up_options.max_starts_per_slice = steps;
    let run = h.start_graph(LARGER_GRAPH, 1, b"{}").await;
    let _started = outcomes_of_the_due_wake_ups(&h).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    h.command_applies(run, cancel).await;
    let outcomes = outcomes_of_the_due_wake_ups(&h).await;
    assert!(
        matches!(
            outcomes.as_slice(),
            [
                GraphWakeUpOutcome::Yielded,
                GraphWakeUpOutcome::Cancelled { .. },
            ]
        ),
        "{outcomes:?}"
    );
    h.teardown().await;
}

/// Half of the roots are sleeps and half are signal waits: each of them has its own
/// outcome at its due time.
fn waits(count: usize) -> GraphBlueprint {
    let target = GraphTimerTarget::after_duration(Duration::from_secs(WAIT_SECONDS));
    roots(count, move |step| match step % 2 == 0 {
        true => GraphNodeSpec::sleep(step, format!("sleep{step}"), target, vec![]),
        false => wait_for_go(step, vec![]),
    })
}

#[tokio::test]
async fn the_waits_that_are_due_end_with_the_same_statements_for_two_and_for_forty() {
    let h = harness_of(|| waits(2), || waits(40)).await;
    h.install_test_clock().await;
    let mut statements = Vec::new();
    for workflow in [GRAPH, LARGER_GRAPH] {
        let run = h.start_graph(workflow, 1, b"{}").await;
        let _started = outcomes_of_the_due_wake_ups(&h).await;
        let past_the_due_time = 2 * i64::try_from(WAIT_SECONDS).expect("seconds");
        h.advance_clock(past_the_due_time).await;
        statements.push(statements_of_the_next_wake_up(&h, workflow).await);
        assert_eq!(
            h.read_run(run, None).await.run.state,
            WorkflowRunState::Completed,
            "every wait of {workflow} ended"
        );
    }
    assert_eq!(statements[0], statements[1]);
    h.teardown().await;
}

/// `count` roots, each a task with one end hook.
fn hooked_tasks(count: usize) -> GraphBlueprint {
    roots(count, |step| {
        let mut spec = GraphTaskNodeSpec::new("t.a");
        spec.end_hooks.push(HookTargetSpec::Task {
            task_name: HOOK_TASK.to_owned(),
            deadline: EndHookDeadline::NoDeadline,
        });
        GraphNodeSpec::task(step, format!("n{step}"), spec, vec![])
    })
}

/// The runs of the end hooks of the steps of `run`.
async fn step_hook_runs(h: &GraphTestHarness, run: Uuid) -> i64 {
    h.db.client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_runs \
             WHERE workflow_run_id = $1 AND origin = 5",
            &[&run],
        )
        .await
        .expect("count the hook runs")
        .get(0)
}

#[tokio::test]
async fn a_cancel_of_hooked_steps_runs_the_same_statements_for_two_and_for_forty() {
    let h = harness_of(|| hooked_tasks(2), || hooked_tasks(40)).await;
    let mut statements = Vec::new();
    for (workflow, steps) in [(GRAPH, 2), (LARGER_GRAPH, 40)] {
        let run = h.start_graph(workflow, 1, b"{}").await;
        let _started = outcomes_of_the_due_wake_ups(&h).await;
        let cancel = WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
        };
        h.command_applies(run, cancel).await;
        statements.push(statements_of_the_next_wake_up(&h, workflow).await);
        assert_eq!(step_hook_runs(&h, run).await, steps, "{workflow}");
    }
    assert_eq!(statements[0], statements[1]);
    h.teardown().await;
}

/// `count` roots, each a child run that goes on after the end of the run.
fn kept_children(count: usize) -> GraphBlueprint {
    roots(count, |step| {
        let mut spec = GraphChildNodeSpec::new(CHILD);
        spec.when_parent_ends = ChildAtParentEnd::KeepRunning;
        GraphNodeSpec::child(step, format!("child{step}"), spec, vec![])
    })
}

#[tokio::test]
async fn the_release_of_children_runs_the_same_statements_for_two_and_for_forty() {
    let mut h = harness_of(|| kept_children(2), || kept_children(40)).await;
    h.register_builder(CHILD, 1, |_| {
        Ok(roots(1, |step| {
            GraphNodeSpec::task(step, "task", GraphTaskNodeSpec::new("t.a"), vec![])
        }))
    });
    let mut statements = Vec::new();
    // The first run registers what the runs after it find, and is not compared.
    for workflow in [GRAPH, GRAPH, LARGER_GRAPH] {
        let run = h.start_graph(workflow, 1, b"{}").await;
        let _started = outcomes_of_the_due_wake_ups(&h).await;
        let cancel = WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
        };
        h.command_applies(run, cancel).await;
        statements.push(statements_of_the_next_wake_up(&h, workflow).await);
        assert_eq!(
            h.read_run(run, None).await.run.state,
            WorkflowRunState::Cancelled,
            "{workflow} does not wait for the children that it released"
        );
    }
    assert_eq!(statements[1], statements[2]);
    h.teardown().await;
}
