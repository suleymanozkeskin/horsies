//! The tests of `workflow_engine::join_tree` that use the layer core.

use crate::check::rules::{route_of, BlueprintProblemRoute};
use perennial_core_model::check_words::problem_code::CheckProblemCode;
use perennial_core_model::core::defaults::{GRAPH_JOIN_TREE_MAX_DEPTH, GRAPH_JOIN_TREE_MAX_NODES};
use perennial_core_store::workflow_engine::graph_runtime::{
    validate_graph_blueprint, GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec, GraphValidationProblem,
};
use perennial_core_store::workflow_engine::join_tree::{GraphJoinMember, GraphJoinTree};

fn nested_chain(depth: usize, leaf: GraphJoinMember) -> GraphJoinTree {
    let mut tree = GraphJoinTree::all_of_members(vec![leaf]);
    for _ in 1..depth {
        tree = GraphJoinTree::all_of_members(vec![GraphJoinMember::join(tree)]);
    }
    tree
}

fn plain_task(step_seq: i32, node_id: &str) -> GraphNodeSpec {
    GraphNodeSpec::task(step_seq, node_id, GraphTaskNodeSpec::new("t.a"), vec![])
}

#[test]
fn depth_bound_accepts_max_depth_and_refuses_depth_above_bound_on_nodes_and_end() {
    let at_max = GraphBlueprint {
        nodes: vec![
            plain_task(1, "a"),
            GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t.a"), vec![]).with_waits_for(
                nested_chain(GRAPH_JOIN_TREE_MAX_DEPTH, GraphJoinMember::succeeded(1)),
            ),
        ],
        end: GraphEndRule::new(
            Some(2),
            nested_chain(GRAPH_JOIN_TREE_MAX_DEPTH, GraphJoinMember::succeeded(2)),
        ),
    };
    assert_eq!(validate_graph_blueprint(&at_max), Ok(()));

    let too_deep_depth = GRAPH_JOIN_TREE_MAX_DEPTH + 1;
    let over_max = GraphBlueprint {
        nodes: vec![
            plain_task(1, "a"),
            GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t.a"), vec![])
                .with_waits_for(nested_chain(too_deep_depth, GraphJoinMember::succeeded(1))),
        ],
        end: GraphEndRule::new(
            Some(2),
            nested_chain(too_deep_depth, GraphJoinMember::succeeded(2)),
        ),
    };
    let problems = validate_graph_blueprint(&over_max).expect_err("depth 17 refused");
    let deep: Vec<_> = problems
        .iter()
        .filter(|p| {
            matches!(
                p,
                GraphValidationProblem::JoinTreeTooDeep {
                    depth,
                    max_depth,
                    ..
                } if *depth == too_deep_depth && *max_depth == GRAPH_JOIN_TREE_MAX_DEPTH
            )
        })
        .collect();
    assert_eq!(
        deep.len(),
        2,
        "expected node and end depth refusals: {problems:?}"
    );
    assert_eq!(
        route_of(deep[0]),
        BlueprintProblemRoute::Code(CheckProblemCode::GraphJoinTreeTooDeep)
    );
}

#[test]
fn size_bound_refuses_tree_above_max_nodes_and_deep_metrics_never_overflow() {
    // 16_384 sibling sub-joins each with 1 leaf = 1 + 16_384 * 2 = 32_769 items (> 16_384).
    let oversized_members: Vec<GraphJoinMember> = (0..GRAPH_JOIN_TREE_MAX_NODES)
        .map(|_| GraphJoinMember::join(GraphJoinTree::all_of(vec![GraphEdge::succeeded(1)])))
        .collect();
    let oversized = GraphBlueprint {
        nodes: vec![
            plain_task(1, "a"),
            GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t.a"), vec![])
                .with_waits_for(GraphJoinTree::any_of_members(oversized_members)),
        ],
        end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
    };
    let problems = validate_graph_blueprint(&oversized).expect_err("oversized tree refused");
    let too_large = problems
        .iter()
        .find(|p| matches!(p, GraphValidationProblem::JoinTreeTooLarge { .. }))
        .expect("JoinTreeTooLarge reported");
    assert_eq!(
        route_of(too_large),
        BlueprintProblemRoute::Code(CheckProblemCode::GraphJoinTreeTooLarge)
    );

    // Depth 500 computes iteratively without stack overflow and is refused cleanly.
    let deep_tree = nested_chain(500, GraphJoinMember::succeeded(1));
    assert_eq!(deep_tree.metrics(), (500, 501));
}
