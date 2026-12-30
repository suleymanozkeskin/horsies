//! Unit tests for nested [`GraphJoinTree`] bounds, validation, pigeonhole
//! guaranteed-succeeded deduction, 3-valued evaluation, the progress of a join
//! while its steps end, unsatisfied-member collection, JSON blueprint v2 parsing,
//! and shape encode/decode round-trips.

use std::collections::{BTreeMap, BTreeSet};

use chrono::Utc;
use serde_json::json;
use uuid::Uuid;

use super::*;
use crate::check::rules::{route_of, BlueprintProblemRoute};
use crate::worker::executor::protocol::LOOP_BLOCK_LIMIT;
use crate::workflow_engine::args_merge::NodeInputBinding;
use crate::workflow_engine::graph_blueprint_data::parse_graph_blueprint_data;
use crate::workflow_engine::graph_runtime::{
    decode_graph_shape, encode_graph_shape, validate_graph_blueprint, GraphBlueprint, GraphEdge,
    GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec, GraphValidationProblem,
};
use perennial_core_model::check_words::problem_code::CheckProblemCode;

fn state_fn(states: &[(i32, i16)]) -> impl Fn(i32) -> Option<i16> + '_ {
    move |seq| states.iter().find(|&&(s, _)| s == seq).map(|&(_, st)| st)
}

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
fn each_join_kind_nested_in_each_other_evaluates_met_pending_and_impossible() {
    let all_in_any = GraphJoinTree::any_of_members(vec![
        GraphJoinMember::join(GraphJoinTree::all_of(vec![
            GraphEdge::succeeded(1),
            GraphEdge::succeeded(2),
        ])),
        GraphJoinMember::join(GraphJoinTree::all_of(vec![
            GraphEdge::succeeded(3),
            GraphEdge::succeeded(4),
        ])),
    ]);
    assert_eq!(
        evaluate_join_tree(&all_in_any, &state_fn(&[(1, 5), (2, 3), (3, 4), (4, 3)])),
        JoinEval::Pending
    );
    assert_eq!(
        evaluate_join_tree(&all_in_any, &state_fn(&[(1, 5), (2, 3), (3, 4), (4, 4)])),
        JoinEval::Met
    );
    assert_eq!(
        evaluate_join_tree(&all_in_any, &state_fn(&[(1, 5), (2, 3), (3, 6), (4, 3)])),
        JoinEval::Impossible
    );

    let any_and_quorum_in_all = GraphJoinTree::all_of_members(vec![
        GraphJoinMember::join(GraphJoinTree::any_of(vec![
            GraphEdge::succeeded(1),
            GraphEdge::succeeded(2),
        ])),
        GraphJoinMember::join(GraphJoinTree::quorum_of(
            2,
            vec![
                GraphEdge::succeeded(3),
                GraphEdge::succeeded(4),
                GraphEdge::succeeded(5),
            ],
        )),
    ]);
    assert_eq!(
        evaluate_join_tree(
            &any_and_quorum_in_all,
            &state_fn(&[(1, 4), (2, 5), (3, 4), (4, 5), (5, 3)]),
        ),
        JoinEval::Pending
    );
    assert_eq!(
        evaluate_join_tree(
            &any_and_quorum_in_all,
            &state_fn(&[(1, 4), (2, 5), (3, 4), (4, 5), (5, 4)]),
        ),
        JoinEval::Met
    );
    assert_eq!(
        evaluate_join_tree(
            &any_and_quorum_in_all,
            &state_fn(&[(1, 4), (2, 5), (3, 4), (4, 5), (5, 5)]),
        ),
        JoinEval::Impossible
    );
}

#[test]
fn three_level_nested_quorum_all_and_any_evaluates_met_and_impossible() {
    let three_level = GraphJoinTree::quorum_of_members(
        2,
        vec![
            GraphJoinMember::join(GraphJoinTree::all_of_members(vec![
                GraphJoinMember::succeeded(1),
                GraphJoinMember::join(GraphJoinTree::any_of(vec![
                    GraphEdge::succeeded(2),
                    GraphEdge::ended(3),
                ])),
            ])),
            GraphJoinMember::join(GraphJoinTree::any_of_members(vec![
                GraphJoinMember::succeeded(4),
                GraphJoinMember::join(GraphJoinTree::quorum_of(
                    2,
                    vec![
                        GraphEdge::succeeded(5),
                        GraphEdge::succeeded(6),
                        GraphEdge::succeeded(7),
                    ],
                )),
            ])),
            GraphJoinMember::succeeded(8),
        ],
    );
    assert_eq!(three_level.depth(), 3);
    assert_eq!(
        evaluate_join_tree(
            &three_level,
            &state_fn(&[
                (1, 4),
                (2, 5),
                (3, 6),
                (4, 5),
                (5, 4),
                (6, 5),
                (7, 4),
                (8, 5),
            ]),
        ),
        JoinEval::Met
    );
    assert_eq!(
        evaluate_join_tree(
            &three_level,
            &state_fn(&[
                (1, 5),
                (2, 4),
                (3, 4),
                (4, 5),
                (5, 5),
                (6, 5),
                (7, 4),
                (8, 4),
            ]),
        ),
        JoinEval::Impossible
    );
}

#[test]
fn quorum_edge_cases_validate_at_every_level() {
    let bad_nested = GraphBlueprint {
        nodes: vec![
            plain_task(1, "a"),
            plain_task(2, "b"),
            GraphNodeSpec::task(3, "c", GraphTaskNodeSpec::new("t.a"), vec![]).with_waits_for(
                GraphJoinTree::all_of_members(vec![
                    GraphJoinMember::join(GraphJoinTree::quorum_of(
                        0,
                        vec![GraphEdge::succeeded(1)],
                    )),
                    GraphJoinMember::join(GraphJoinTree::quorum_of(
                        2,
                        vec![GraphEdge::succeeded(2)],
                    )),
                ]),
            ),
        ],
        end: GraphEndRule::all_of(Some(3), vec![GraphEdge::succeeded(3)]),
    };
    let problems = validate_graph_blueprint(&bad_nested).expect_err("bad nested quorums refused");
    assert!(problems
        .iter()
        .any(|p| matches!(p, GraphValidationProblem::QuorumNotAboveZero { .. })));
    assert!(problems.iter().any(|p| matches!(
        p,
        GraphValidationProblem::QuorumAboveMemberCount {
            min_met: 2,
            member_count: 1,
            ..
        }
    )));

    let dup_in_same = GraphBlueprint {
        nodes: vec![
            plain_task(1, "a"),
            GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t.a"), vec![]).with_waits_for(
                GraphJoinTree::any_of_members(vec![GraphJoinMember::join(
                    GraphJoinTree::quorum_of(
                        2,
                        vec![GraphEdge::succeeded(1), GraphEdge::succeeded(1)],
                    ),
                )]),
            ),
        ],
        end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
    };
    let dup_problems = validate_graph_blueprint(&dup_in_same).expect_err("duplicate leaf refused");
    assert!(dup_problems.iter().any(|p| matches!(
        p,
        GraphValidationProblem::DuplicateDependency {
            step_seq: 2,
            dep_step_seq: 1
        }
    )));
}

#[test]
fn nested_quorum_pigeonhole_guarantees_required_succeeded_nodes() {
    let mut consumer = GraphTaskNodeSpec::new("t.a");
    consumer.input_bindings.push(NodeInputBinding::NodeValue {
        field: "from_a".to_owned(),
        source_step_seq: 1,
    });
    let quorum_tree = GraphJoinTree::quorum_of_members(
        2,
        vec![
            GraphJoinMember::join(GraphJoinTree::all_of(vec![
                GraphEdge::succeeded(1),
                GraphEdge::succeeded(2),
            ])),
            GraphJoinMember::join(GraphJoinTree::all_of(vec![
                GraphEdge::succeeded(1),
                GraphEdge::succeeded(3),
            ])),
            GraphJoinMember::succeeded(4),
        ],
    );
    let pigeonhole_ok = GraphBlueprint {
        nodes: vec![
            plain_task(1, "a"),
            plain_task(2, "b"),
            plain_task(3, "c"),
            plain_task(4, "d"),
            GraphNodeSpec::task(5, "out", consumer, vec![]).with_waits_for(quorum_tree.clone()),
        ],
        end: GraphEndRule::new(
            Some(1),
            GraphJoinTree::all_of_members(vec![
                GraphJoinMember::join(quorum_tree.clone()),
                GraphJoinMember::succeeded(5),
            ]),
        ),
    };
    assert_eq!(validate_graph_blueprint(&pigeonhole_ok), Ok(()));

    let mut bad_consumer = GraphTaskNodeSpec::new("t.a");
    bad_consumer
        .input_bindings
        .push(NodeInputBinding::NodeValue {
            field: "from_b".to_owned(),
            source_step_seq: 2,
        });
    let pigeonhole_bad = GraphBlueprint {
        nodes: vec![
            plain_task(1, "a"),
            plain_task(2, "b"),
            plain_task(3, "c"),
            plain_task(4, "d"),
            GraphNodeSpec::task(5, "out", bad_consumer, vec![]).with_waits_for(quorum_tree),
        ],
        end: GraphEndRule::all_of(Some(5), vec![GraphEdge::succeeded(5)]),
    };
    let bad_probs = validate_graph_blueprint(&pigeonhole_bad).expect_err("b not guaranteed");
    assert!(bad_probs.iter().any(|p| matches!(
        p,
        GraphValidationProblem::ValueBindingNotGuaranteedSucceeded {
            step_seq: 5,
            source_step_seq: 2,
            ..
        }
    )));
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

/// The length of the Join-node chain of the stack test: the longest chain that a
/// graph of [`GRAPH_NODE_COUNT_MAXIMUM`] nodes can hold is longer, so this is a
/// chain that a real graph may have.
const JOIN_NODE_CHAIN_LENGTH: usize = 5_000;
/// The stack of the thread that runs the chain test: 2 MiB, the stack that
/// tokio gives a thread when no size is set.
const CHAIN_TEST_STACK_BYTES: usize = 2 * 1024 * 1024;
/// The layers of the layered Join-node graph. Each layer holds two Join nodes
/// that each wait for both nodes of the layer below, so a walk that does not
/// remember its answers makes 2 to the power of this many visits.
const JOIN_NODE_LAYERS: usize = 24;
/// The time that the layered graph may take: a walk with a memo ends in
/// milliseconds; the walk without one takes minutes.
const LAYERED_GRAPH_TIME_BOUND: std::time::Duration = std::time::Duration::from_secs(1);

fn step_seq_of(position: usize) -> i32 {
    i32::try_from(position).expect("the test graph is smaller than i32")
}

/// A consumer task that reads the value of step 1 and waits for `last`.
fn consumer_of_step_one(step_seq: i32, last: i32) -> GraphNodeSpec {
    let mut consumer = GraphTaskNodeSpec::new("t.a");
    consumer.input_bindings.push(NodeInputBinding::NodeValue {
        field: "from_a".to_owned(),
        source_step_seq: 1,
    });
    GraphNodeSpec::task(
        step_seq,
        "consumer",
        consumer,
        vec![GraphEdge::succeeded(last)],
    )
}

/// Step 1 is a task; steps 2 to `length + 1` are Join nodes, each waiting for the one below;
/// the last step is a consumer that reads step 1.
fn join_node_chain(length: usize) -> GraphBlueprint {
    let mut nodes = vec![plain_task(1, "a")];
    for position in 2..=length + 1 {
        nodes.push(GraphNodeSpec::join(
            step_seq_of(position),
            format!("j{position}"),
            GraphJoinRule::AllOf,
            vec![GraphEdge::succeeded(step_seq_of(position - 1))],
        ));
    }
    let consumer_seq = step_seq_of(length + 2);
    nodes.push(consumer_of_step_one(consumer_seq, consumer_seq - 1));
    GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(Some(consumer_seq), vec![GraphEdge::succeeded(consumer_seq)]),
    }
}

/// Steps 1 and 2 are tasks; each layer adds two Join nodes that wait (by `rule`) for both nodes
/// of the layer below; the last step is a consumer that reads step 1.
fn layered_join_node_graph(layers: usize, rule: GraphJoinRule) -> GraphBlueprint {
    let mut nodes = vec![plain_task(1, "a"), plain_task(2, "b")];
    let mut below = [1, 2];
    let mut next = 3;
    for _ in 0..layers {
        let edges = vec![
            GraphEdge::succeeded(below[0]),
            GraphEdge::succeeded(below[1]),
        ];
        for offset in 0..2 {
            nodes.push(GraphNodeSpec::join(
                next + offset,
                format!("j{}", next + offset),
                rule,
                edges.clone(),
            ));
        }
        below = [next, next + 1];
        next += 2;
    }
    nodes.push(consumer_of_step_one(next, below[0]));
    nodes.push(GraphNodeSpec::task(
        next + 1,
        "sink",
        GraphTaskNodeSpec::new("t.a"),
        vec![GraphEdge::succeeded(below[1])],
    ));
    GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(
            Some(next),
            vec![GraphEdge::succeeded(next), GraphEdge::succeeded(next + 1)],
        ),
    }
}

#[test]
fn a_chain_of_join_nodes_validates_on_a_two_mebibyte_stack() {
    let blueprint = join_node_chain(JOIN_NODE_CHAIN_LENGTH);
    let validated = std::thread::Builder::new()
        .stack_size(CHAIN_TEST_STACK_BYTES)
        .spawn(move || validate_graph_blueprint(&blueprint))
        .expect("the test thread starts")
        .join()
        .expect("the validation ends without a panic");
    assert_eq!(validated, Ok(()));
}

#[test]
fn a_layered_graph_of_join_nodes_validates_inside_the_time_bound() {
    let blueprint = layered_join_node_graph(JOIN_NODE_LAYERS, GraphJoinRule::AllOf);
    let started = std::time::Instant::now();
    let validated = validate_graph_blueprint(&blueprint);
    let elapsed = started.elapsed();
    assert_eq!(validated, Ok(()));
    assert!(
        elapsed < LAYERED_GRAPH_TIME_BOUND,
        "the validation of {JOIN_NODE_LAYERS} layers took {elapsed:?}"
    );
}

#[test]
fn a_layered_graph_of_any_of_join_nodes_does_not_guarantee_the_step_that_a_binding_reads() {
    let blueprint = layered_join_node_graph(3, GraphJoinRule::AnyOf);
    let problems = validate_graph_blueprint(&blueprint).expect_err("step 1 is not guaranteed");
    assert!(problems.iter().any(|problem| matches!(
        problem,
        GraphValidationProblem::ValueBindingNotGuaranteedSucceeded {
            source_step_seq: 1,
            ..
        }
    )));
}

/// The consumer waits for one of two Join nodes. The second one waits for the first
/// one, so step 1 has succeeded whichever of them holds.
#[test]
fn a_step_that_each_member_needs_through_the_join_node_of_the_other_is_guaranteed() {
    let either = GraphJoinTree::any_of(vec![GraphEdge::succeeded(2), GraphEdge::succeeded(3)]);
    let after = |step| vec![GraphEdge::succeeded(step)];
    let blueprint = GraphBlueprint {
        nodes: vec![
            plain_task(1, "a"),
            GraphNodeSpec::join(2, "first", GraphJoinRule::AllOf, after(1)),
            GraphNodeSpec::join(3, "second", GraphJoinRule::AllOf, after(2)),
            consumer_of_step_one(4, 3).with_waits_for(either),
        ],
        end: GraphEndRule::all_of(Some(4), after(4)),
    };
    assert_eq!(validate_graph_blueprint(&blueprint), Ok(()));
}

/// The nodes of each side of the wide graph. A validation that walks the join of a
/// node for each value that the node takes visits this many members to the power of
/// three.
const WIDE_GRAPH_SIDE: i32 = 500;

/// Each task of the second side waits for every task of the first side and takes the
/// value of each.
fn wide_graph() -> GraphBlueprint {
    let first: Vec<i32> = (1..=WIDE_GRAPH_SIDE).collect();
    let second: Vec<i32> = (WIDE_GRAPH_SIDE + 1..=2 * WIDE_GRAPH_SIDE).collect();
    let succeeded = |steps: &[i32]| steps.iter().copied().map(GraphEdge::succeeded).collect();
    let mut nodes: Vec<GraphNodeSpec> = first
        .iter()
        .map(|step| plain_task(*step, &format!("a{step}")))
        .collect();
    for step in &second {
        let mut spec = GraphTaskNodeSpec::new("t.a");
        spec.input_bindings.push(NodeInputBinding::ValuesOf {
            field: "values".to_owned(),
            source_step_seqs: first.clone(),
        });
        let node_id = format!("b{step}");
        nodes.push(GraphNodeSpec::task(*step, node_id, spec, succeeded(&first)));
    }
    GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(None, succeeded(&second)),
    }
}

/// The validation of a build is one poll of the wake-up, and a poll that is longer
/// than [`LOOP_BLOCK_LIMIT`] ends the process of a shared child.
#[test]
fn a_wide_graph_validates_inside_the_time_of_one_poll() {
    let blueprint = wide_graph();
    let started = std::time::Instant::now();
    let validated = validate_graph_blueprint(&blueprint);
    let elapsed = started.elapsed();
    assert_eq!(validated, Ok(()));
    assert!(
        elapsed < LOOP_BLOCK_LIMIT,
        "{WIDE_GRAPH_SIDE} nodes that take {WIDE_GRAPH_SIDE} values took {elapsed:?}"
    );
}

/// The ends of the steps 1 to 4, each succeeded (4) or failed (5), in every order.
fn every_order_of_four_ends() -> Vec<Vec<(i32, i16)>> {
    let mut orders: Vec<Vec<(i32, i16)>> = vec![Vec::new()];
    for _ended in 0..4 {
        let mut longer = Vec::new();
        for order in &orders {
            for step in (1..=4).filter(|step| order.iter().all(|(ended, _)| ended != step)) {
                for state in [4, 5] {
                    let mut next = order.clone();
                    next.push((step, state));
                    longer.push(next);
                }
            }
        }
        orders = longer;
    }
    orders
}

/// Trees over the steps 1 to 4: every rule, joins in joins, and steps that two
/// members name with another edge each.
fn trees_over_four_steps() -> Vec<GraphJoinTree> {
    let step = GraphEdge::succeeded;
    let join = GraphJoinMember::join;
    let either = GraphJoinTree::any_of(vec![step(1), GraphEdge::ended(2)]);
    let both = GraphJoinTree::all_of(vec![step(4), step(1)]);
    vec![
        GraphJoinTree::all_of(vec![step(1), GraphEdge::ended(2), step(3), step(4)]),
        GraphJoinTree::any_of(vec![step(1), step(2), step(3), step(4)]),
        GraphJoinTree::quorum_of(2, vec![step(1), step(2), GraphEdge::ended(3), step(4)]),
        GraphJoinTree::any_of_members(vec![join(both.clone()), GraphJoinMember::succeeded(3)]),
        GraphJoinTree::quorum_of_members(
            2,
            vec![
                join(either.clone()),
                GraphJoinMember::succeeded(3),
                join(GraphJoinTree::all_of_members(vec![
                    join(both),
                    join(either),
                    GraphJoinMember::succeeded(2),
                ])),
            ],
        ),
    ]
}

#[test]
fn the_progress_of_a_join_gives_the_evaluation_of_its_tree_after_each_end() {
    for tree in trees_over_four_steps() {
        for order in every_order_of_four_ends() {
            let mut progress = JoinProgress::of(&tree, &|_step| None);
            for (index, (step, state)) in order.iter().enumerate() {
                let ends = &order[..=index];
                let expected = evaluate_join_tree(&tree, &state_fn(ends));
                let after_the_end = progress.record_end(*step, *state);
                let after_its_repeat = progress.record_end(*step, *state);
                let from_the_states = JoinProgress::of(&tree, &state_fn(ends)).eval();
                assert_eq!(
                    [after_the_end, after_its_repeat, from_the_states],
                    [expected; 3],
                    "{tree:?} after {ends:?}"
                );
            }
        }
    }
}

#[test]
fn unsatisfied_leaf_collection_skips_satisfied_sibling_sub_joins() {
    // AllOf(AnyOf(1, 2), 3): 1 succeeded, 2 failed, 3 failed -> AnyOf(1, 2) is Met,
    // so only step 3 is blamed.
    let tree = GraphJoinTree::all_of_members(vec![
        GraphJoinMember::join(GraphJoinTree::any_of(vec![
            GraphEdge::succeeded(1),
            GraphEdge::succeeded(2),
        ])),
        GraphJoinMember::succeeded(3),
    ]);
    let mut out = BTreeSet::new();
    collect_unsatisfied_leaf_steps(&tree, &state_fn(&[(1, 4), (2, 5), (3, 5)]), &mut out);
    assert_eq!(out, BTreeSet::from([3]));

    // AnyOf(AllOf(1, 2), AllOf(3, 4)): both branches fail (2 failed, 4 failed) -> blames 2 and 4.
    let dnf = GraphJoinTree::any_of_members(vec![
        GraphJoinMember::join(GraphJoinTree::all_of(vec![
            GraphEdge::succeeded(1),
            GraphEdge::succeeded(2),
        ])),
        GraphJoinMember::join(GraphJoinTree::all_of(vec![
            GraphEdge::succeeded(3),
            GraphEdge::succeeded(4),
        ])),
    ]);
    let mut dnf_out = BTreeSet::new();
    collect_unsatisfied_leaf_steps(
        &dnf,
        &state_fn(&[(1, 4), (2, 5), (3, 4), (4, 5)]),
        &mut dnf_out,
    );
    assert_eq!(dnf_out, BTreeSet::from([2, 4]));
}

fn v2_nested_doc() -> serde_json::Value {
    let task_body = json!({"TASK": {
        "task_name": "t.a",
        "queue_override": null,
        "priority_override": null,
        "static_input_json": null,
        "input_bindings": [],
        "publish_as": null,
        "end_hooks": [],
        "run_limit_key_field": null,
        "limit_key_json": null,
        "deadline": null,
        "among": null,
    }});
    json!({
        "data_version": crate::workflow_engine::graph_blueprint_data::GRAPH_BLUEPRINT_DATA_VERSION,
        "nodes": [
            {"step_seq": 1, "node_id": "a", "waits_for": null, "body": task_body},
            {"step_seq": 2, "node_id": "b", "waits_for": null, "body": task_body},
            {"step_seq": 3, "node_id": "c", "waits_for": null, "body": task_body},
            {
                "step_seq": 4,
                "node_id": "m",
                "waits_for": {
                    "rule": "ANY_OF",
                    "members": [
                        {"JOIN": {
                            "rule": "ALL_OF",
                            "members": [
                                {"STEP": {"from_step_seq": 1, "allow_failure": false}},
                                {"STEP": {"from_step_seq": 2, "allow_failure": false}},
                            ],
                        }},
                        {"JOIN": {
                            "rule": "ALL_OF",
                            "members": [
                                {"STEP": {"from_step_seq": 1, "allow_failure": true}},
                                {"STEP": {"from_step_seq": 3, "allow_failure": false}},
                            ],
                        }},
                    ],
                },
                "body": task_body,
            },
        ],
        "end": {
            "output_step_seq": 4,
            "completes_when": {
                "rule": "ALL_OF",
                "members": [
                    {"STEP": {"from_step_seq": 4, "allow_failure": false}},
                    {"JOIN": {
                        "rule": {"QUORUM_OF": {"min_met": 1}},
                        "members": [
                            {"STEP": {"from_step_seq": 2, "allow_failure": true}},
                            {"STEP": {"from_step_seq": 3, "allow_failure": true}},
                        ],
                    }},
                ],
            },
        },
    })
}

#[test]
fn blueprint_data_v2_parses_nested_join_trees_and_round_trips_shape_encoding() {
    let doc = v2_nested_doc();
    let bp = parse_graph_blueprint_data(&doc.to_string()).expect("v2 nested blueprint parses");
    assert_eq!(validate_graph_blueprint(&bp), Ok(()));
    let encoded = encode_graph_shape(&bp, &BTreeMap::new()).expect("encode shape");
    let decoded = decode_graph_shape(
        1,
        encoded.shape_digest,
        Utc::now(),
        &encoded.nodes,
        &encoded.edges,
        &encoded.policy,
    )
    .expect("decode shape");
    assert_eq!(
        decoded.node(4).expect("node 4").waits_for,
        bp.nodes[3].waits_for
    );
    assert_eq!(decoded.policy, bp.end);
    // Step 1 appears in both branches (allow_failure=false and allow_failure=true):
    // deduplicated outgoing edge keeps conservative allow_failure=false.
    assert_eq!(decoded.outgoing_edges.get(&1), Some(&vec![(4, false)]));
    assert_ne!(encoded.shape_digest, Uuid::nil());
}
