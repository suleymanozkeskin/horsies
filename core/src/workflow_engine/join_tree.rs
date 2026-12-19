//! Recursive join trees (`AllOf`, `AnyOf`, and `QuorumOf` nesting `.join()`
//! members) for graph workflow node `waits_for` and `g.end(completes_when)`.
//!
//! Pure module: bounded tree metrics, static validation, guaranteed-succeeded
//! deduction, 3-valued evaluation, and unsatisfied-member reporting.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::core::defaults::{GRAPH_JOIN_TREE_MAX_DEPTH, GRAPH_JOIN_TREE_MAX_NODES};
use crate::workflow_engine::graph_runtime::{
    GraphEdge, GraphJoinRule, GraphNodeKind, GraphNodeSpec, GraphValidationProblem,
};

/// A single member inside a [`GraphJoinTree`]: either a leaf dependency on a
/// graph step or a nested sub-join.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum GraphJoinMember {
    /// Leaf dependency on step `from_step_seq` (`allow_failure = false` requires
    /// `Succeeded`; `allow_failure = true` is `.ended()`, satisfied by any
    /// terminal state).
    Step(GraphEdge),
    /// Nested sub-join (`AllOf`, `AnyOf`, or `QuorumOf`).
    Join(Box<GraphJoinTree>),
}

impl GraphJoinMember {
    /// Plain leaf member requiring step `from_step_seq` to succeed.
    pub const fn succeeded(from_step_seq: i32) -> Self {
        Self::Step(GraphEdge::succeeded(from_step_seq))
    }

    /// Failure-tolerating `.ended()` leaf member on step `from_step_seq`.
    pub const fn ended(from_step_seq: i32) -> Self {
        Self::Step(GraphEdge::ended(from_step_seq))
    }

    /// Nested join member.
    pub fn join(tree: GraphJoinTree) -> Self {
        Self::Join(Box::new(tree))
    }
}

/// Recursive join tree evaluated for a node's `waits_for` or a graph's
/// `completes_when`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphJoinTree {
    pub rule: GraphJoinRule,
    pub members: Vec<GraphJoinMember>,
}

impl GraphJoinTree {
    /// Builds a flat join tree from `rule` and leaf `edges`.
    pub fn from_edges(rule: GraphJoinRule, edges: Vec<GraphEdge>) -> Self {
        Self {
            rule,
            members: edges.into_iter().map(GraphJoinMember::Step).collect(),
        }
    }

    /// Builds `AllOf(edges)`.
    pub fn all_of(edges: Vec<GraphEdge>) -> Self {
        Self::from_edges(GraphJoinRule::AllOf, edges)
    }

    /// Builds `AnyOf(edges)`.
    pub fn any_of(edges: Vec<GraphEdge>) -> Self {
        Self::from_edges(GraphJoinRule::AnyOf, edges)
    }

    /// Builds `QuorumOf(min_met, edges)`.
    pub fn quorum_of(min_met: u16, edges: Vec<GraphEdge>) -> Self {
        Self::from_edges(GraphJoinRule::QuorumOf { min_met }, edges)
    }

    /// Builds `AllOf(members)` where each member may be a leaf step or nested join.
    pub fn all_of_members(members: Vec<GraphJoinMember>) -> Self {
        Self {
            rule: GraphJoinRule::AllOf,
            members,
        }
    }

    /// Builds `AnyOf(members)` where each member may be a leaf step or nested join.
    pub fn any_of_members(members: Vec<GraphJoinMember>) -> Self {
        Self {
            rule: GraphJoinRule::AnyOf,
            members,
        }
    }

    /// Builds `QuorumOf(min_met, members)` where each member may be a leaf step or nested join.
    pub fn quorum_of_members(min_met: u16, members: Vec<GraphJoinMember>) -> Self {
        Self {
            rule: GraphJoinRule::QuorumOf { min_met },
            members,
        }
    }

    /// Computes `(max_combinator_depth, total_items)` iteratively (never overflows
    /// the call stack regardless of tree depth). Root combinator has depth 1;
    /// each combinator and each leaf step counts as 1 item. Pure.
    pub fn metrics(&self) -> (usize, usize) {
        let mut max_depth = 0usize;
        let mut items = 0usize;
        let mut stack: Vec<(&Self, usize)> = vec![(self, 1)];
        while let Some((tree, depth)) = stack.pop() {
            max_depth = max_depth.max(depth);
            items += 1;
            for member in &tree.members {
                match member {
                    GraphJoinMember::Step(_) => items += 1,
                    GraphJoinMember::Join(sub) => stack.push((sub, depth + 1)),
                }
            }
        }
        (max_depth, items)
    }

    /// Combinator nesting depth (root combinator = 1). Pure.
    pub fn depth(&self) -> usize {
        self.metrics().0
    }

    /// Total combinator and leaf items in this join tree. Pure.
    pub fn item_count(&self) -> usize {
        self.metrics().1
    }

    /// Distinct upstream steps referenced by any leaf in this tree, mapped to
    /// `true` iff every leaf referencing that step allows failure. Pure.
    pub fn distinct_edges(&self) -> BTreeMap<i32, bool> {
        let mut edges: BTreeMap<i32, bool> = BTreeMap::new();
        let mut stack: Vec<&Self> = vec![self];
        while let Some(tree) = stack.pop() {
            for member in &tree.members {
                match member {
                    GraphJoinMember::Step(edge) => {
                        edges
                            .entry(edge.from_step_seq)
                            .and_modify(|allow| *allow &= edge.allow_failure)
                            .or_insert(edge.allow_failure);
                    }
                    GraphJoinMember::Join(sub) => stack.push(sub),
                }
            }
        }
        edges
    }

    /// Distinct upstream step numbers referenced by any leaf in this tree. Pure.
    pub fn leaf_step_seqs(&self) -> HashSet<i32> {
        self.distinct_edges().into_keys().collect()
    }
}

/// Three-valued evaluation state of a join tree or leaf edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinEval {
    /// Join condition holds; cannot revert.
    Met,
    /// Join condition can never hold; cannot revert.
    Impossible,
    /// Neither met nor impossible yet.
    Pending,
}

/// Checks depth and total item bounds on `tree`, recording validation problems.
/// Returns `true` iff both bounds hold (safe for recursive traversal). Pure.
pub(crate) fn check_join_tree_bounds(
    tree: &GraphJoinTree,
    context: &str,
    problems: &mut Vec<GraphValidationProblem>,
) -> bool {
    let (depth, items) = tree.metrics();
    let mut ok = true;
    if depth > GRAPH_JOIN_TREE_MAX_DEPTH {
        problems.push(GraphValidationProblem::JoinTreeTooDeep {
            context: context.to_owned(),
            depth,
            max_depth: GRAPH_JOIN_TREE_MAX_DEPTH,
        });
        ok = false;
    }
    if items > GRAPH_JOIN_TREE_MAX_NODES {
        problems.push(GraphValidationProblem::JoinTreeTooLarge {
            context: context.to_owned(),
            items,
            max_items: GRAPH_JOIN_TREE_MAX_NODES,
        });
        ok = false;
    }
    ok
}

/// Validates a quorum threshold at one combinator level. Pure.
fn check_quorum(
    context: &str,
    rule: GraphJoinRule,
    member_count: usize,
    problems: &mut Vec<GraphValidationProblem>,
) {
    let GraphJoinRule::QuorumOf { min_met } = rule else {
        return;
    };
    if min_met == 0 {
        problems.push(GraphValidationProblem::QuorumNotAboveZero {
            context: context.to_owned(),
            member_count,
        });
    } else if usize::from(min_met) > member_count {
        problems.push(GraphValidationProblem::QuorumAboveMemberCount {
            context: context.to_owned(),
            min_met,
            member_count,
        });
    }
}

/// Validates a node's `waits_for` join tree at every combinator level and
/// returns its deduplicated valid upstream step dependencies. Pure.
pub(crate) fn validate_node_join_tree(
    node: &GraphNodeSpec,
    tree: &GraphJoinTree,
    node_by_seq: &HashMap<i32, &GraphNodeSpec>,
    problems: &mut Vec<GraphValidationProblem>,
) -> BTreeSet<i32> {
    let context = format!("node {}", node.node_id);
    if !check_join_tree_bounds(tree, &context, problems) {
        return BTreeSet::new();
    }
    let mut valid_deps = BTreeSet::new();
    validate_node_level(
        node.step_seq,
        &context,
        tree,
        node_by_seq,
        &mut valid_deps,
        problems,
    );
    valid_deps
}

fn validate_node_level(
    owner_step_seq: i32,
    context: &str,
    tree: &GraphJoinTree,
    node_by_seq: &HashMap<i32, &GraphNodeSpec>,
    valid_deps: &mut BTreeSet<i32>,
    problems: &mut Vec<GraphValidationProblem>,
) {
    if tree.members.is_empty() {
        problems.push(GraphValidationProblem::EmptyJoin {
            context: context.to_owned(),
        });
        return;
    }
    check_quorum(context, tree.rule, tree.members.len(), problems);
    let mut seen_here: HashSet<i32> = HashSet::with_capacity(tree.members.len());
    for member in &tree.members {
        match member {
            GraphJoinMember::Step(edge) => {
                if edge.from_step_seq == owner_step_seq
                    || !node_by_seq.contains_key(&edge.from_step_seq)
                {
                    problems.push(GraphValidationProblem::DependencyNotFound {
                        step_seq: owner_step_seq,
                        dep_step_seq: edge.from_step_seq,
                    });
                } else if !seen_here.insert(edge.from_step_seq) {
                    problems.push(GraphValidationProblem::DuplicateDependency {
                        step_seq: owner_step_seq,
                        dep_step_seq: edge.from_step_seq,
                    });
                } else {
                    let _inserted = valid_deps.insert(edge.from_step_seq);
                }
            }
            GraphJoinMember::Join(sub) => {
                validate_node_level(
                    owner_step_seq,
                    context,
                    sub,
                    node_by_seq,
                    valid_deps,
                    problems,
                );
            }
        }
    }
}

/// Validates `g.end(completes_when)` at every combinator level and returns all
/// distinct valid leaf step numbers referenced anywhere in the end join. Pure.
pub(crate) fn validate_end_join_tree(
    tree: &GraphJoinTree,
    node_by_seq: &HashMap<i32, &GraphNodeSpec>,
    problems: &mut Vec<GraphValidationProblem>,
) -> HashSet<i32> {
    const CONTEXT: &str = "g.end(completes_when)";
    if !check_join_tree_bounds(tree, CONTEXT, problems) {
        return HashSet::new();
    }
    let mut seen_any = HashSet::new();
    validate_end_level(CONTEXT, tree, node_by_seq, &mut seen_any, problems);
    seen_any
}

fn validate_end_level(
    context: &str,
    tree: &GraphJoinTree,
    node_by_seq: &HashMap<i32, &GraphNodeSpec>,
    seen_any: &mut HashSet<i32>,
    problems: &mut Vec<GraphValidationProblem>,
) {
    if tree.members.is_empty() {
        problems.push(GraphValidationProblem::EmptyJoin {
            context: context.to_owned(),
        });
        return;
    }
    check_quorum(context, tree.rule, tree.members.len(), problems);
    let mut seen_here: HashSet<i32> = HashSet::with_capacity(tree.members.len());
    for member in &tree.members {
        match member {
            GraphJoinMember::Step(edge) => {
                if !node_by_seq.contains_key(&edge.from_step_seq) {
                    problems.push(GraphValidationProblem::EndJoinMemberNotFound {
                        member_step_seq: edge.from_step_seq,
                    });
                } else if !seen_here.insert(edge.from_step_seq) {
                    problems.push(GraphValidationProblem::EndJoinMemberRepeated {
                        member_step_seq: edge.from_step_seq,
                    });
                } else {
                    let _inserted = seen_any.insert(edge.from_step_seq);
                }
            }
            GraphJoinMember::Join(sub) => {
                validate_end_level(context, sub, node_by_seq, seen_any, problems);
            }
        }
    }
}

/// Computes the set of step numbers mathematically guaranteed to have reached
/// `Succeeded` whenever `tree` holds, recursing through nested joins and
/// `GraphNodeKind::Join` nodes.
///
/// For `n` members requiring `needed` to hold, a step is guaranteed iff it is
/// required by at least `n - needed + 1` members (pigeonhole principle: union
/// for `AllOf`, intersection for `AnyOf`, exact threshold for `QuorumOf`). Pure.
pub(crate) fn required_succeeded_nodes_in_tree(
    tree: &GraphJoinTree,
    node_by_seq: &HashMap<i32, &GraphNodeSpec>,
    visiting: &mut HashSet<i32>,
) -> BTreeSet<i32> {
    let n = tree.members.len();
    if n == 0 {
        return BTreeSet::new();
    }
    let needed = tree.rule.needed(n).clamp(1, n);
    let threshold = n - needed + 1;
    let mut counts: BTreeMap<i32, usize> = BTreeMap::new();
    for member in &tree.members {
        let member_req = required_succeeded_for_member(member, node_by_seq, visiting);
        for step_seq in member_req {
            *counts.entry(step_seq).or_insert(0) += 1;
        }
    }
    counts
        .into_iter()
        .filter_map(|(seq, count)| (count >= threshold).then_some(seq))
        .collect()
}

fn required_succeeded_for_member(
    member: &GraphJoinMember,
    node_by_seq: &HashMap<i32, &GraphNodeSpec>,
    visiting: &mut HashSet<i32>,
) -> BTreeSet<i32> {
    match member {
        GraphJoinMember::Step(edge) => {
            if edge.allow_failure {
                return BTreeSet::new();
            }
            let mut set = BTreeSet::new();
            let _inserted = set.insert(edge.from_step_seq);
            if let Some(dep) = node_by_seq.get(&edge.from_step_seq) {
                if matches!(dep.kind, GraphNodeKind::Join) && visiting.insert(dep.step_seq) {
                    if let Some(ref dep_tree) = dep.waits_for {
                        set.extend(required_succeeded_nodes_in_tree(
                            dep_tree,
                            node_by_seq,
                            visiting,
                        ));
                    }
                    let _removed = visiting.remove(&dep.step_seq);
                }
            }
            set
        }
        GraphJoinMember::Join(sub) => required_succeeded_nodes_in_tree(sub, node_by_seq, visiting),
    }
}

/// Evaluates one leaf edge against `step_state` (`step_seq -> Option<state>`). Pure.
pub(crate) fn evaluate_edge<F>(edge: GraphEdge, step_state: &F) -> JoinEval
where
    F: Fn(i32) -> Option<i16>,
{
    match step_state(edge.from_step_seq) {
        Some(state) if state >= 4 => {
            if edge.allow_failure || state == 4 {
                JoinEval::Met
            } else {
                JoinEval::Impossible
            }
        }
        Some(_) | None => JoinEval::Pending,
    }
}

/// Evaluates `tree` into [`JoinEval::Met`], [`JoinEval::Impossible`], or
/// [`JoinEval::Pending`] against `step_state`. Pure.
pub(crate) fn evaluate_join_tree<F>(tree: &GraphJoinTree, step_state: &F) -> JoinEval
where
    F: Fn(i32) -> Option<i16>,
{
    let n = tree.members.len();
    let needed = tree.rule.needed(n);
    let mut met = 0usize;
    let mut pending = 0usize;
    for member in &tree.members {
        let eval = match member {
            GraphJoinMember::Step(edge) => evaluate_edge(*edge, step_state),
            GraphJoinMember::Join(sub) => evaluate_join_tree(sub, step_state),
        };
        match eval {
            JoinEval::Met => met += 1,
            JoinEval::Pending => pending += 1,
            JoinEval::Impossible => {}
        }
    }
    if met >= needed {
        JoinEval::Met
    } else if met + pending < needed {
        JoinEval::Impossible
    } else {
        JoinEval::Pending
    }
}

/// Collects leaf step numbers whose edge predicate is not satisfied inside
/// unsatisfied (`!= Met`) branches of `tree`. Already-satisfied sub-joins do
/// not blame irrelevant failed siblings. Pure.
pub(crate) fn collect_unsatisfied_leaf_steps<F>(
    tree: &GraphJoinTree,
    step_state: &F,
    out: &mut BTreeSet<i32>,
) where
    F: Fn(i32) -> Option<i16>,
{
    if evaluate_join_tree(tree, step_state) == JoinEval::Met {
        return;
    }
    for member in &tree.members {
        match member {
            GraphJoinMember::Step(edge) => {
                if evaluate_edge(*edge, step_state) != JoinEval::Met {
                    let _inserted = out.insert(edge.from_step_seq);
                }
            }
            GraphJoinMember::Join(sub) => {
                collect_unsatisfied_leaf_steps(sub, step_state, out);
            }
        }
    }
}

#[cfg(test)]
#[path = "join_tree_tests.rs"]
mod tests;
