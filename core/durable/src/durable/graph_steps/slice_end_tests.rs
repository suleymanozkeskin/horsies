//! The reason of a graph run that fails by its end rule: the members that did
//! not complete, and the failed step that kept the rule from holding.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::*;
use crate::durable::graph_steps::run_steps::{RunSteps, StepEnd};
use crate::durable::graph_steps::test_graphs::{built_run_of, run_step, shape_of, task, test_time};
use perennial_core_store::workflow_engine::graph_runtime::GraphEdge;

fn failed_step_of(shape: &DecodedGraphShape, steps: &RunSteps) -> Option<i32> {
    step_that_failed_the_end_rule(shape, &steps.rows)
}

/// Step 1 may fail: the rule only waits for its end. Step 2 must succeed.
#[test]
fn the_failure_of_a_step_that_may_fail_is_not_the_one_that_failed_the_run() {
    let rule = GraphJoinTree::all_of(vec![GraphEdge::succeeded(2), GraphEdge::ended(1)]);
    let shape = shape_of(vec![task(1, vec![]), task(2, vec![])], rule);
    let mut steps = built_run_of(&shape);
    run_step(&mut steps, 1, StepEnd::Failed);
    run_step(&mut steps, 2, StepEnd::Failed);
    assert_eq!(failed_step_of(&shape, &steps), Some(2));
    assert_eq!(end_join_not_completed(&shape, &steps.rows), ["n2"]);
}

/// Step 5 is needed. It waits for step 4, which waits for steps 1 and 2 and lets
/// step 3 fail.
#[test]
fn a_skipped_member_names_the_failure_that_skipped_it_and_the_first_one_wins() {
    let waits_of_four = vec![
        GraphEdge::succeeded(1),
        GraphEdge::succeeded(2),
        GraphEdge::ended(3),
    ];
    let nodes = vec![
        task(1, vec![]),
        task(2, vec![]),
        task(3, vec![]),
        task(4, waits_of_four),
        task(5, vec![GraphEdge::succeeded(4)]),
    ];
    let rule = GraphJoinTree::all_of(vec![GraphEdge::succeeded(5)]);
    let shape = shape_of(nodes, rule);
    let mut steps = built_run_of(&shape);
    run_step(&mut steps, 3, StepEnd::Failed);
    run_step(&mut steps, 2, StepEnd::Failed);
    steps
        .propagate(&shape, test_time())
        .expect("every node has a row");
    assert_eq!(failed_step_of(&shape, &steps), Some(2));
    run_step(&mut steps, 1, StepEnd::Failed);
    assert_eq!(failed_step_of(&shape, &steps), Some(1));
    assert_eq!(end_join_not_completed(&shape, &steps.rows), ["n5"]);
}

#[test]
fn a_cancelled_member_gives_the_run_no_failed_step() {
    let rule = GraphJoinTree::all_of(vec![GraphEdge::succeeded(2)]);
    let shape = shape_of(vec![task(1, vec![]), task(2, vec![])], rule);
    let mut steps = built_run_of(&shape);
    run_step(&mut steps, 1, StepEnd::Failed);
    run_step(&mut steps, 2, StepEnd::Cancelled);
    assert_eq!(failed_step_of(&shape, &steps), None);
    assert_eq!(end_join_not_completed(&shape, &steps.rows), ["n2"]);
}

/// The members that ended come in the order of their ends, then the open ones in
/// the order of the nodes.
#[test]
fn a_member_that_succeeds_after_the_rule_failed_is_not_in_the_reason() {
    let members = (1..=4).map(GraphEdge::succeeded).collect();
    let nodes = (1..=4).map(|step| task(step, vec![])).collect();
    let shape = shape_of(nodes, GraphJoinTree::all_of(members));
    let mut steps = built_run_of(&shape);
    run_step(&mut steps, 3, StepEnd::Failed);
    steps.start(1, test_time(), |_step| {});
    assert_eq!(
        end_join_not_completed(&shape, &steps.rows),
        ["n3", "n1", "n2", "n4"]
    );
    steps.end(1, StepEnd::Succeeded, test_time());
    steps.skip_unstarted(test_time());
    assert_eq!(
        end_join_not_completed(&shape, &steps.rows),
        ["n3", "n2", "n4"]
    );
}
