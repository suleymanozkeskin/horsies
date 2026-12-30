//! The turn of a graph run of the walk, and the graphs that it builds.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::run_body::STEP_TASK;
use super::run_table::RunAnswer;
use super::run_world::{
    RunSubject, RunWorld, AWAITED_SIGNAL, A_WHILE, GONE_GENERATION, SIGNAL_LIMIT, WORKFLOW_VERSION,
};
use perennial_core_durable::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTaskNodeSpec, GraphTimerTarget,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The number of the one node.
const NODE: i32 = 1;

/// The graphs of the walk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GraphOfTheWalk {
    SignalWait,
    Sleep,
    Task,
}

impl GraphOfTheWalk {
    /// The graph completes when its node has ended, however it ended.
    fn blueprint(self) -> GraphBlueprint {
        let node = match self {
            Self::SignalWait => {
                let wait = GraphSignalWaitNodeSpec {
                    signal_name: AWAITED_SIGNAL.to_owned(),
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    match_key:
                        perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                    until: GraphTimerTarget::after_duration(SIGNAL_LIMIT),
                    publish_as: None,
                };
                GraphNodeSpec::signal_wait(NODE, "node", wait, vec![])
            }
            Self::Sleep => {
                let target = GraphTimerTarget::after_duration(A_WHILE);
                GraphNodeSpec::sleep(NODE, "node", target, vec![])
            }
            Self::Task => {
                GraphNodeSpec::task(NODE, "node", GraphTaskNodeSpec::new(STEP_TASK), vec![])
            }
        };
        GraphBlueprint {
            nodes: vec![node],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(NODE)]),
        }
    }
}

/// Gives the worker of `h` the code of `graph`, which is registered as `name`.
pub(super) fn register_graph(h: &mut GraphTestHarness, name: &str, graph: GraphOfTheWalk) {
    h.register_builder(name, WORKFLOW_VERSION, move |_| Ok(graph.blueprint()));
}

impl RunWorld {
    /// Runs the begun wake-up of a graph run.
    pub(super) async fn graph_turn(
        &self,
        subject: &mut RunSubject,
        begun: &BegunWakeUp,
    ) -> RunAnswer {
        let outcome = Box::pin(execute_graph_wake_up(
            &self.h.pool,
            StatementLog::Off,
            None,
            begun,
            &self.h.builders,
            self.h.wake_up_options.clone(),
            None,
        ))
        .await
        .expect("the wake-up of the graph");
        if begun.claim_generation != GONE_GENERATION {
            subject.gave_its_wake_up_back();
        }
        answer_of_wake_up(&outcome)
    }
}

fn answer_of_wake_up(outcome: &GraphWakeUpOutcome) -> RunAnswer {
    match outcome {
        GraphWakeUpOutcome::Completed { .. } => RunAnswer::ReturnedCompleted,
        GraphWakeUpOutcome::Failed { .. } | GraphWakeUpOutcome::Expired { .. } => {
            RunAnswer::ReturnedFailed
        }
        GraphWakeUpOutcome::Cancelled { .. } => RunAnswer::ReturnedCancelled,
        GraphWakeUpOutcome::Suspended | GraphWakeUpOutcome::ReArmed { .. } => RunAnswer::Suspended,
        GraphWakeUpOutcome::Yielded => RunAnswer::Yielded,
        GraphWakeUpOutcome::Quarantined { .. } => RunAnswer::TurnQuarantined,
        GraphWakeUpOutcome::LostClaim => RunAnswer::LostClaim,
        GraphWakeUpOutcome::AlreadyEnded { .. } => RunAnswer::FoundItEnded,
        other @ (GraphWakeUpOutcome::WakeUpAbsent
        | GraphWakeUpOutcome::RunEndedAtRelease
        | GraphWakeUpOutcome::RunAbsent) => panic!("the wake-up of the graph gives {other:?}"),
    }
}
