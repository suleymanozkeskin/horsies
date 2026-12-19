//! Unit tests for nested [`GraphJoinTree`] bounds, validation, pigeonhole
//! guaranteed-succeeded deduction, 3-valued evaluation, unsatisfied-member
//! collection, JSON blueprint v2 parsing, and shape encode/decode round-trips.

use std::collections::{BTreeMap, BTreeSet};

use chrono::Utc;
use serde_json::json;
use uuid::Uuid;

use super::*;
use crate::check::rules::{route_of, BlueprintProblemRoute};
use crate::check::CheckProblemCode;
use crate::workflow_engine::args_merge::NodeInputBinding;
use crate::workflow_engine::graph_blueprint_data::parse_graph_blueprint_data;
use crate::workflow_engine::graph_runtime::{
    decode_graph_shape, encode_graph_shape, validate_graph_blueprint, GraphBlueprint, GraphEdge,
    GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec, GraphValidationProblem,
};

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
        "max_attempts": 1,
        "static_input_json": null,
        "input_bindings": [],
        "publish_as": null,
        "end_hooks": [],
        "run_limit_key_field": null,
        "limit_key_json": null,
        "deadline": null,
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
