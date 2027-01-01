//! The steps of a graph run in memory: the counters follow the states, an end
//! counts once in each node after it, and the ends of a wide graph cost their
//! edges.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::*;
use crate::durable::graph_steps::test_graphs::{built_run_of, run_step, shape_of, task, test_time};

use perennial_core_store::broker::contract_breach::BreachKind;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphEdge, GraphJoinRule, GraphNodeSpec,
};
use perennial_core_store::workflow_engine::join_tree::GraphJoinTree;

/// The states of the steps of `steps`, in their order.
fn states(steps: &RunSteps) -> Vec<Option<WorkflowStepState>> {
    steps
        .rows
        .values()
        .map(|step| WorkflowStepState::from_db_code(step.state))
        .collect()
}

#[test]
fn the_counters_follow_the_states_of_the_steps() {
    let nodes = vec![task(1, vec![]), task(2, vec![]), task(3, vec![])];
    let shape = shape_of(nodes, GraphJoinTree::all_of(vec![GraphEdge::succeeded(1)]));
    let mut steps = built_run_of(&shape);
    assert_eq!(steps.ready, BTreeSet::from([1, 2, 3]));
    steps.start(1, test_time(), |_step| {});
    steps.start(2, test_time(), |_step| {});
    assert_eq!((steps.run.open_steps, steps.recorded), (2, 2));
    steps.end(1, StepEnd::Failed, test_time());
    steps.end_unpropagated(2, StepEnd::Cancelled, test_time());
    steps.skip_unstarted(test_time());
    assert_eq!(steps.run.open_steps, 0);
    assert_eq!(steps.run.failed_steps, 1);
    assert_eq!(steps.recorded, 5);
    assert!(steps.ready.is_empty());
    let ranks: Vec<Option<i32>> = steps.rows.values().map(|step| step.ended_rank).collect();
    assert_eq!(ranks, vec![Some(1), Some(2), Some(3)]);
}

#[test]
fn an_end_makes_nodes_ready_and_skips_the_nodes_that_can_not_start_any_more() {
    use WorkflowStepState::{Failed, Ready, Skipped, Succeeded};
    let nodes = vec![
        task(1, vec![]),
        task(2, vec![]),
        GraphNodeSpec::join(
            3,
            "both",
            GraphJoinRule::AllOf,
            vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
        ),
        task(4, vec![GraphEdge::succeeded(3)]),
        task(5, vec![GraphEdge::succeeded(1)]),
        GraphNodeSpec::join(6, "after4", GraphJoinRule::AllOf, vec![GraphEdge::ended(4)]),
        task(7, vec![GraphEdge::succeeded(6)]),
    ];
    let shape = shape_of(nodes, GraphJoinTree::all_of(vec![GraphEdge::succeeded(7)]));
    let mut steps = built_run_of(&shape);
    run_step(&mut steps, 1, StepEnd::Succeeded);
    run_step(&mut steps, 2, StepEnd::Failed);
    steps
        .propagate(&shape, test_time())
        .expect("every node has a row");
    assert!(steps.every_end_is_propagated());
    assert_eq!(
        states(&steps),
        [Succeeded, Failed, Skipped, Skipped, Ready, Succeeded, Ready].map(Some)
    );
    assert_eq!(steps.ready, BTreeSet::from([5, 7]));
    let counters: Vec<(i16, i16, i16)> = steps
        .rows
        .values()
        .map(|step| {
            (
                step.remaining_dependencies,
                step.succeeded_dependencies,
                step.failed_dependencies,
            )
        })
        .collect();
    assert_eq!(counters[2], (0, 1, 1), "the Join node counts both ends");
    assert_eq!(
        counters[5],
        (0, 1, 0),
        "a skipped member that may fail holds"
    );
}

#[test]
fn a_missing_step_row_after_an_end_is_a_contract_breach() {
    let nodes = vec![task(1, vec![]), task(2, vec![GraphEdge::succeeded(1)])];
    let shape = shape_of(nodes, GraphJoinTree::all_of(vec![GraphEdge::succeeded(2)]));
    let mut steps = built_run_of(&shape);
    run_step(&mut steps, 1, StepEnd::Succeeded);
    let _removed = steps.rows.remove(&2);
    let run_id = steps.run.id;
    let breach = steps
        .propagate(&shape, test_time())
        .expect_err("a missing downstream step row must fail");
    let expected_subject =
        format!("step 2 of graph run {run_id}, which the end of step 1 reaches,");
    assert_eq!(breach.subject(), expected_subject.as_str());
    assert_eq!(
        breach.kind(),
        &BreachKind::RowMissing {
            place: "the steps of the run".to_owned(),
        }
    );
}

#[test]
fn an_end_that_counts_twice_in_a_node_is_a_contract_breach() {
    let nodes = vec![task(1, vec![]), task(2, vec![GraphEdge::succeeded(1)])];
    let shape = shape_of(nodes, GraphJoinTree::all_of(vec![GraphEdge::succeeded(2)]));
    let mut steps = built_run_of(&shape);
    run_step(&mut steps, 1, StepEnd::Succeeded);
    steps.propagate_later(1);
    let breach = steps
        .propagate(&shape, test_time())
        .expect_err("the second count of the end of step 1");
    let run_id = steps.run.id;
    assert_eq!(breach.subject(), format!("step 2 of graph run {run_id}"));
    let text = breach.to_string();
    assert!(text.contains("the end of step 1 reaches it"), "{text}");
}
