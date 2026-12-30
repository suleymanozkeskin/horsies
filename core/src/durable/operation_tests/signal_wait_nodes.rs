//! `step` of a signal wait node: it is read with the signal that it waits for.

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

use super::workflow_world::{name_of, run_id};
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::durable_test_support::run_end::send_test_signal;
use perennial_core_model::catalog::{BuiltInCode, CancelCause, EndingTaskPolicy, InvalidCallCode};
use perennial_core_model::refusal::{CallField, RefusalKind};
use perennial_core_operations::operations::reads::steps::ReadStep;
use perennial_core_operations::operations::reads::target::ExpectedDefinition;
use perennial_core_operations::operations::reads::tests::support::{
    connect_plain, refusal_of, run,
};
use perennial_core_operations::operations::wire::families::reads::{StepAddress, StepDefinition};
use perennial_core_store::broker::public_state::PublicStepOutcome;
use perennial_core_store::broker::workflow_reads::{
    StepFailureCode, StepSelector, WorkflowStepState,
};
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::workflow_engine::expected_run::ExpectedForm;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTimerTarget,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;

/// One hour: the time limit of each wait.
const WAIT_LIMIT: Duration = Duration::from_secs(3_600);

/// A node that waits for the signal of its own name.
fn wait_for(step_seq: i32, signal: &str) -> GraphNodeSpec {
    let spec = GraphSignalWaitNodeSpec {
        signal_name: signal.to_owned(),
        match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
        match_key: perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
        until: GraphTimerTarget::after_duration(WAIT_LIMIT),
        publish_as: None,
    };
    GraphNodeSpec::signal_wait(step_seq, signal, spec, vec![])
}

/// A harness with a test clock and the graph `wf.sig` of the two signal wait
/// nodes `approval` and `refund`.
async fn signal_world() -> GraphTestHarness {
    let graph = WorkflowSpecConfig::graph("wf.sig")
        .with_signal("approval", 4)
        .with_signal("refund", 4);
    let mut h = GraphTestHarness::new(HarnessConfig::default().with_workflow(graph)).await;
    h.install_test_clock().await;
    h.register_builder("wf.sig", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![wait_for(1, "approval"), wait_for(2, "refund")],
            end: GraphEndRule::all_of(
                Some(1),
                vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
            ),
        })
    });
    h
}

/// The read of the node `node` of `id` as a step of `definition`.
fn read_of(id: Uuid, node: &str, definition: StepDefinition) -> ReadStep {
    ReadStep {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        step: StepAddress(StepSelector::ByNodeId(node.to_owned())),
        definition,
    }
}

#[tokio::test]
async fn a_signal_wait_node_gives_its_payload_and_its_time_out_to_a_read_with_its_signal() {
    let h = signal_world().await;
    let id = h.start_graph("wf.sig", 1, b"{}").await;
    h.drive_until_quiescent(None, 20).await;
    let on = connect_plain(h.db.url()).await;
    let read = |signal: &str| read_of(id, signal, StepDefinition::Signal(name_of(signal)));

    let open = run(&on, read("approval")).await.expect("the open wait");
    assert_eq!(
        (open.state, open.outcome),
        (WorkflowStepState::Started, None)
    );

    send_test_signal(&h, id, "wf.sig", "approval", br#"{"by":"ops"}"#)
        .await
        .expect("the run takes the signal");
    h.drive_until_quiescent(None, 20).await;
    let taken = run(&on, read("approval")).await.expect("the ended wait");
    let Some(PublicStepOutcome::SignalConsumed { payload, .. }) = taken.outcome else {
        panic!("the wait took the signal: {:?}", taken.outcome);
    };
    assert_eq!(
        payload,
        Some(DecodedValue::Decoded(br#"{"by":"ops"}"#.to_vec()))
    );

    h.advance_clock(3_601).await;
    h.drive_until_quiescent(None, 30).await;
    let timed_out = run(&on, read("refund")).await.expect("the ended wait");
    let Some(PublicStepOutcome::SystemFailure { code, .. }) = timed_out.outcome else {
        panic!("the wait timed out: {:?}", timed_out.outcome);
    };
    assert_eq!(
        code,
        StepFailureCode::BuiltIn(BuiltInCode::SignalWaitTimedOut)
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_wait_node_that_the_end_of_its_run_stopped_reads_as_cancelled() {
    let h = signal_world().await;
    let id = h.start_graph("wf.sig", 1, b"{}").await;
    h.drive_until_quiescent(None, 20).await;
    h.command_applies(
        id,
        WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::IncludeRunning,
        },
    )
    .await;
    h.drive_until_quiescent(None, 20).await;
    let on = connect_plain(h.db.url()).await;
    let stopped = run(
        &on,
        read_of(id, "approval", StepDefinition::Signal(name_of("approval"))),
    )
    .await
    .expect("the ended wait");
    assert_eq!(
        stopped.outcome,
        Some(PublicStepOutcome::Cancelled {
            cause: CancelCause::CancelledByWorkflowEnding
        })
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_wait_node_is_no_step_of_another_signal_nor_of_a_task_nor_of_a_workflow() {
    let h = signal_world().await;
    let id = h.start_graph("wf.sig", 1, b"{}").await;
    h.drive_until_quiescent(None, 20).await;
    let on = connect_plain(h.db.url()).await;
    for other in [
        StepDefinition::Signal(name_of("refund")),
        StepDefinition::Task(name_of("approval")),
        StepDefinition::Workflow(name_of("wf.sig")),
    ] {
        assert_eq!(
            refusal_of(&on, read_of(id, "approval", other.clone())).await,
            RefusalKind::InvalidCall {
                code: InvalidCallCode::StepOfAnotherDefinition,
                field: CallField::Step
            },
            "{other:?}"
        );
    }
    h.teardown().await;
}
