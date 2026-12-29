//! The members `ended()` of a graph that tolerate no failure: a node waits for
//! the end of another node, and the end join needs that other node to succeed.
//!
//! When the other node ends in another way, the end join can hold no more. The
//! slice that counts the end skips every node behind it first, then fails the
//! run, and starts no node after that. So the waiting node runs only after a
//! success, which is what the plain member says.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;

use crate::workflow_engine::graph_runtime::{GraphBlueprint, GraphNodeKind, GraphNodeSpec};
use crate::workflow_engine::join_tree::{
    GraphJoinMember, GraphJoinTree, StepGuarantee, StepGuarantees,
};

/// A member `ended()` that tolerates no failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EndedMemberWithoutEffect {
    /// The node that waits.
    pub(crate) waiting_step_seq: i32,
    /// The node whose end it waits for, and which the end join needs.
    pub(crate) needed_step_seq: i32,
}

/// Each member `ended()` of a `waits_for` of `graph` that tolerates no failure,
/// in the order of the nodes. Pure.
///
/// A member is listed when all of these hold:
/// - every way in which `completes_when` holds needs the member's node to
///   succeed, directly or through the nodes before it;
/// - the waiting node cannot start before the member's node ended: a member of
///   an `AnyOf` is not listed, because another member can start the node;
/// - the waiting node does not need that success itself through another member:
///   then the `ended()` only makes the outcome a dependency;
/// - the member's node can end without a success: a sleep that waits for no node
///   cannot.
///
/// `graph` is a graph that the validation accepted: it has no cycle.
pub(crate) fn ended_members_without_effect(
    graph: &GraphBlueprint,
) -> Vec<EndedMemberWithoutEffect> {
    let waiting: Vec<(&GraphNodeSpec, &GraphJoinTree, Vec<i32>)> = graph
        .nodes
        .iter()
        .filter_map(|node| {
            let tree = node.waits_for.as_ref()?;
            let ended = ended_only_members(tree);
            (!ended.is_empty()).then_some((node, tree, ended))
        })
        .collect();
    if waiting.is_empty() {
        return Vec::new();
    }
    let node_by_seq: HashMap<i32, &GraphNodeSpec> = graph
        .nodes
        .iter()
        .map(|node| (node.step_seq, node))
        .collect();
    let mut needs = StepGuarantees::through_every_node(&node_by_seq);
    let mut leaves = StepGuarantees::of_leaves(&node_by_seq);
    let needed_at_the_end = needs.facts_of(&graph.end.completes_when);
    let mut without_effect = Vec::new();
    for (node, tree, ended) in waiting {
        let needed_by_the_node = needs.facts_of(tree);
        let ended_before_the_node = leaves.facts_of(&with_plain_members(tree));
        for member in ended {
            let is_needed_at_the_end =
                needs.guarantee(&needed_at_the_end, member) == StepGuarantee::Guaranteed;
            let is_needed_by_the_node =
                needs.guarantee(&needed_by_the_node, member) == StepGuarantee::Guaranteed;
            let ends_before_the_node =
                leaves.guarantee(&ended_before_the_node, member) == StepGuarantee::Guaranteed;
            if is_needed_at_the_end
                && !is_needed_by_the_node
                && ends_before_the_node
                && node_by_seq
                    .get(&member)
                    .is_some_and(|node| can_end_without_success(node))
            {
                without_effect.push(EndedMemberWithoutEffect {
                    waiting_step_seq: node.step_seq,
                    needed_step_seq: member,
                });
            }
        }
    }
    without_effect
}

/// The nodes that `tree` names as `ended()` in every place where it names them,
/// in the order of their numbers. Pure.
fn ended_only_members(tree: &GraphJoinTree) -> Vec<i32> {
    tree.distinct_edges()
        .into_iter()
        .filter_map(|(step_seq, only_ended)| only_ended.then_some(step_seq))
        .collect()
}

/// `tree` with each member `ended()` as the plain member of its node: a node
/// that this tree needs to succeed is a node that `tree` needs to end. The
/// recursion follows the levels of the tree, which the validation bounded. Pure.
fn with_plain_members(tree: &GraphJoinTree) -> GraphJoinTree {
    GraphJoinTree {
        rule: tree.rule,
        members: tree
            .members
            .iter()
            .map(|member| match member {
                GraphJoinMember::Step(edge) => GraphJoinMember::succeeded(edge.from_step_seq),
                GraphJoinMember::Join(sub) => GraphJoinMember::join(with_plain_members(sub)),
            })
            .collect(),
    }
}

/// Whether `node` can end in another way than a success while its run goes on.
/// Pure.
fn can_end_without_success(node: &GraphNodeSpec) -> bool {
    match &node.kind {
        GraphNodeKind::Sleep(_) => node.waits_for.is_some(),
        GraphNodeKind::Task(_)
        | GraphNodeKind::ChildWorkflow(_)
        | GraphNodeKind::SignalWait(_)
        | GraphNodeKind::Join => true,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::workflow_engine::graph_runtime::{
        validate_graph_blueprint, GraphEdge, GraphEndRule, GraphJoinRule, GraphTaskNodeSpec,
        GraphTimerTarget,
    };

    fn task(step_seq: i32, node_id: &str, waits_for: Vec<GraphEdge>) -> GraphNodeSpec {
        GraphNodeSpec::task(step_seq, node_id, GraphTaskNodeSpec::new("t"), waits_for)
    }

    /// The pairs (waiting node, needed node) of a graph that the validation accepts.
    fn found(nodes: Vec<GraphNodeSpec>, end: GraphEndRule) -> Vec<(i32, i32)> {
        let graph = GraphBlueprint { nodes, end };
        assert_eq!(validate_graph_blueprint(&graph), Ok(()));
        ended_members_without_effect(&graph)
            .into_iter()
            .map(|member| (member.waiting_step_seq, member.needed_step_seq))
            .collect()
    }

    fn ended(step_seq: i32) -> GraphEdge {
        GraphEdge::ended(step_seq)
    }

    fn completed(step_seq: i32) -> GraphEdge {
        GraphEdge::succeeded(step_seq)
    }

    #[test]
    fn a_node_after_the_end_of_a_node_that_the_end_join_names_is_found() {
        let nodes = vec![task(1, "work", vec![]), task(2, "cleanup", vec![ended(1)])];
        let end = GraphEndRule::all_of(Some(1), vec![completed(1), completed(2)]);
        assert_eq!(found(nodes, end), vec![(2, 1)]);
    }

    #[test]
    fn a_node_that_the_end_join_needs_through_the_node_after_it_is_found() {
        let nodes = vec![
            task(1, "work", vec![]),
            task(2, "report", vec![completed(1)]),
            task(3, "cleanup", vec![ended(1)]),
        ];
        let end = GraphEndRule::all_of(Some(2), vec![completed(2), completed(3)]);
        assert_eq!(found(nodes, end), vec![(3, 1)]);
    }

    #[test]
    fn a_node_that_the_end_join_needs_through_a_join_node_is_found() {
        let both = GraphNodeSpec::join(
            3,
            "both",
            GraphJoinRule::AllOf,
            vec![completed(1), completed(2)],
        );
        let nodes = vec![
            task(1, "left", vec![]),
            task(2, "right", vec![]),
            both,
            task(4, "cleanup", vec![ended(1)]),
        ];
        let end = GraphEndRule::all_of(Some(4), vec![completed(3), completed(4)]);
        assert_eq!(found(nodes, end), vec![(4, 1)]);
    }

    #[test]
    fn a_node_after_the_end_of_a_node_that_may_fail_is_not_found() {
        let nodes = vec![task(1, "work", vec![]), task(2, "cleanup", vec![ended(1)])];
        let cleanup_only = GraphEndRule::all_of(Some(2), vec![completed(2)]);
        assert_eq!(found(nodes.clone(), cleanup_only), vec![]);
        let tolerates_the_failure = GraphEndRule::all_of(Some(2), vec![completed(2), ended(1)]);
        assert_eq!(found(nodes, tolerates_the_failure), vec![]);
    }

    #[test]
    fn a_node_that_the_end_join_needs_only_beside_another_one_is_not_found() {
        let nodes = vec![
            task(1, "left", vec![]),
            task(2, "right", vec![]),
            task(3, "cleanup", vec![ended(1), ended(2)]),
        ];
        let end = GraphEndRule::new(
            Some(3),
            GraphJoinTree::all_of_members(vec![
                GraphJoinMember::succeeded(3),
                GraphJoinMember::join(GraphJoinTree::any_of(vec![completed(1), completed(2)])),
            ]),
        );
        assert_eq!(found(nodes, end), vec![]);
    }

    #[test]
    fn a_node_that_another_member_can_start_is_not_found() {
        let first_of =
            task(3, "first", vec![ended(1), completed(2)]).with_join_rule(GraphJoinRule::AnyOf);
        let nodes = vec![task(1, "work", vec![]), task(2, "other", vec![]), first_of];
        let end = GraphEndRule::all_of(Some(1), vec![completed(1), completed(3)]);
        assert_eq!(found(nodes, end), vec![]);
    }

    #[test]
    fn a_node_that_needs_the_success_through_another_member_is_not_found() {
        let nodes = vec![
            task(1, "authorize", vec![]),
            task(2, "ship", vec![completed(1)]),
            task(3, "capture", vec![ended(1), completed(2)]),
        ];
        let end = GraphEndRule::all_of(Some(3), vec![completed(3)]);
        assert_eq!(found(nodes, end), vec![]);
    }

    #[test]
    fn the_end_of_a_sleep_that_waits_for_no_node_is_not_found() {
        let sleep = |step_seq: i32, waits_for: Vec<GraphEdge>| {
            let target = GraphTimerTarget::after_duration(Duration::from_secs(1));
            GraphNodeSpec::sleep(step_seq, "pause", target, waits_for)
        };
        let end = || GraphEndRule::all_of(Some(2), vec![completed(1), completed(2)]);
        let at_once = vec![sleep(1, vec![]), task(2, "after", vec![ended(1)])];
        assert_eq!(found(at_once, end()), vec![]);
        let behind_a_task = vec![
            task(1, "work", vec![]),
            sleep(2, vec![completed(1)]),
            task(3, "after", vec![ended(2)]),
        ];
        let needs_the_sleep = GraphEndRule::all_of(Some(3), vec![completed(2), completed(3)]);
        assert_eq!(found(behind_a_task, needs_the_sleep), vec![(3, 2)]);
    }
}
