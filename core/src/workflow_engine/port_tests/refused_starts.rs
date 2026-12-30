//! A node that cannot start quarantines its run. The wake-up of the refusal keeps
//! the node ready and counts the ends of its pass, so the run goes on from there
//! when the cause is repaired and an operator unblocks it. A graph that cannot be
//! built quarantines its run too, but not over a cancel.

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

use crate::broker::core_rows::StatementLog;
use crate::broker::workflow_reads::WorkflowStepState;
use crate::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use crate::workflow_engine::args_merge::NodeInputBinding;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildUserError, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphSignalWaitNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::gated_wake_ups::{overtaken_before, with_commits_counted};
use crate::workflow_engine::port_tests::run_end_support::{send_test_signal, step_of};
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_db::db::BEGIN_STATEMENT_NAME;
use perennial_core_model::catalog::{EndingTaskPolicy, QuarantineReason, WorkflowRunState};
use perennial_core_model::core::id_texts::QuarantineId;

const GRAPH: &str = "wf.refused_start";
const GO: &str = "go";

/// The queue that a node names. A node cannot start while the registry holds the
/// queue under [`ANOTHER_NAME`].
const NAMED_QUEUE: &str = "default";
const ANOTHER_NAME: &str = "renamed";

/// Gives the queue `from` the name `to`. Its id and its routes stay.
async fn rename_the_queue(h: &GraphTestHarness, from: &str, to: &str) {
    let renamed =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_queues SET name = $2 WHERE name = $1",
                &[&from, &to],
            )
            .await
            .expect("rename the queue");
    assert_eq!(renamed, 1);
}

/// A harness with the graph [`GRAPH`], built by `graph`, and its signal [`GO`].
async fn harness(graph: fn() -> GraphBlueprint) -> GraphTestHarness {
    let workflow = WorkflowSpecConfig::graph(GRAPH).with_signal(GO, 8);
    let mut h = GraphTestHarness::new(HarnessConfig::default().with_workflow(workflow)).await;
    h.register_builder(GRAPH, 1, move |_| Ok(graph()));
    h
}

/// The end of the gate makes two nodes ready: a signal wait, and a task that takes
/// the value of the gate. The last task waits for the signal wait.
fn two_nodes_after_a_gate() -> GraphBlueprint {
    let task = || GraphTaskNodeSpec::new("t.a");
    let wait = GraphSignalWaitNodeSpec {
        signal_name: GO.to_owned(),
        match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
        match_key: crate::workflow_engine::signals::WaitMatchKey::NotGiven,
        until: GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
        publish_as: None,
    };
    let mut takes_the_gate = GraphTaskNodeSpec::new("t.b");
    takes_the_gate.queue_override = Some(NAMED_QUEUE.to_owned());
    takes_the_gate
        .input_bindings
        .push(NodeInputBinding::NodeValue {
            field: "gate".to_owned(),
            source_step_seq: 1,
        });
    let after_gate = || vec![GraphEdge::succeeded(1)];
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "gate", task(), vec![]),
            GraphNodeSpec::signal_wait(2, "wait", wait, after_gate()),
            GraphNodeSpec::task(3, "takes_the_gate", takes_the_gate, after_gate()),
            GraphNodeSpec::task(4, "after_wait", task(), vec![GraphEdge::succeeded(2)]),
        ],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(3), GraphEdge::succeeded(4)]),
    }
}

fn one_task() -> GraphBlueprint {
    let mut only = GraphTaskNodeSpec::new("t.a");
    only.queue_override = Some(NAMED_QUEUE.to_owned());
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(1, "only", only, vec![])],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
    }
}

/// The quarantine of a wake-up that ended with `outcome`: a node could not start,
/// because the registry does not hold its queue.
fn quarantine_of(outcome: &GraphWakeUpOutcome) -> QuarantineId {
    let GraphWakeUpOutcome::Quarantined {
        reason: QuarantineReason::StepStartDeploymentProblem,
        quarantine_event_seq,
        ..
    } = outcome
    else {
        panic!("expected the quarantine STEP_START_DEPLOYMENT_PROBLEM, got {outcome:?}");
    };
    QuarantineId::from_event_seq(*quarantine_event_seq)
}

/// Runs the due wake-up while the registry does not hold the queue of its node;
/// answers the quarantine that it made.
async fn refused_wake_up(h: &GraphTestHarness) -> QuarantineId {
    rename_the_queue(h, NAMED_QUEUE, ANOTHER_NAME).await;
    let (_run, outcome) = h.pump_one_wake_up(None).await.expect("a wake-up is due");
    quarantine_of(&outcome)
}

/// Starts a run of [`two_nodes_after_a_gate`] with a buffered signal, and ends its
/// gate. The next wake-up starts the two nodes after the gate, and the signal wait
/// ends at its start.
async fn run_until_the_gate_ended(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _sent = send_test_signal(h, run, GRAPH, GO, b"1")
        .await
        .expect("the signal is accepted");
    while h.pump_one_wake_up(None).await.is_some() {}
    let gate = h.claim_and_begin_one_task().await.expect("the gate");
    h.finish_running_attempt(&gate, TaskHandlerOutcome::ok_json(&json!(1)), None)
        .await;
    run
}

/// Repairs the cause, unblocks `run` and runs it: the state that it reaches.
async fn state_after_the_unblock(
    h: &GraphTestHarness,
    run: Uuid,
    quarantine: QuarantineId,
) -> WorkflowRunState {
    rename_the_queue(h, ANOTHER_NAME, NAMED_QUEUE).await;
    h.command_applies(run, WorkflowRunCommandAction::Unblock { quarantine })
        .await;
    let _driven = h.drive_until_quiescent(None, 20).await;
    h.read_run(run, None).await.run.state
}

#[tokio::test]
async fn a_refused_node_and_the_nodes_after_the_ends_of_its_pass_start_after_the_unblock() {
    let h = harness(two_nodes_after_a_gate).await;
    let run = run_until_the_gate_ended(&h).await;
    let quarantine = refused_wake_up(&h).await;
    let refused = step_of(&h, run, "takes_the_gate").await.state;
    let after_the_wait = step_of(&h, run, "after_wait").await.state;
    assert_eq!(
        (refused, after_the_wait),
        (WorkflowStepState::Ready, WorkflowStepState::Ready),
        "the refused node, and the node after the wait that ended in the same pass"
    );
    assert_eq!(
        state_after_the_unblock(&h, run, quarantine).await,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_root_that_the_build_refuses_starts_after_the_unblock() {
    let h = harness(one_task).await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let quarantine = refused_wake_up(&h).await;
    assert_eq!(
        state_after_the_unblock(&h, run, quarantine).await,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}

/// No command changes the run between the refusal and the quarantine, and a worker
/// that dies leaves no active run behind whose node was refused.
#[tokio::test]
async fn a_refused_start_and_its_quarantine_are_one_commit() {
    let h = harness(two_nodes_after_a_gate).await;
    let _run = run_until_the_gate_ended(&h).await;
    rename_the_queue(&h, NAMED_QUEUE, ANOTHER_NAME).await;
    let begun = h.begin_next_wake_up_of(GRAPH).await;
    let refused = execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    );
    let (outcome, commits) = Box::pin(with_commits_counted(refused)).await;
    let _quarantine = quarantine_of(&outcome.expect("the wake-up"));
    assert_eq!(commits, 1);
    h.teardown().await;
}

/// The code of the app refuses the build. The wake-up read the run active; the
/// cancel commits before the first transaction of the wake-up, its quarantine.
#[tokio::test]
async fn a_cancel_before_the_quarantine_of_a_build_ends_the_run() {
    let mut h = harness(one_task).await;
    h.register_builder(GRAPH, 1, |_| Err(GraphBuildUserError::new("no graph")));
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(GRAPH).await;
    let build = execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    );
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    let cancelled = h.command_applies(run, cancel);
    let outcome = Box::pin(overtaken_before(BEGIN_STATEMENT_NAME, build, cancelled)).await;
    assert!(
        matches!(outcome, Ok(GraphWakeUpOutcome::Yielded)),
        "{outcome:?}"
    );
    let _driven = h.drive_until_quiescent(None, 5).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Cancelled
    );
    h.teardown().await;
}
