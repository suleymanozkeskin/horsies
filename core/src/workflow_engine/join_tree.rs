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

/// The answer of [`StepGuarantees::tree_guarantees`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StepGuarantee {
    /// Whenever the tree holds, the step has `Succeeded`.
    Guaranteed,
    /// The tree can hold while the step has not `Succeeded`.
    NotGuaranteed,
    /// A join tree that the answer needs is nested deeper than
    /// [`GRAPH_JOIN_TREE_MAX_DEPTH`]. [`check_join_tree_bounds`] reports that
    /// tree on its own; no answer is made.
    TreeOutsideBounds,
}

/// Answers, for join trees of one acyclic graph, whether a tree holding
/// guarantees that a step has `Succeeded`.
///
/// The guarantee follows the pigeonhole rule: for `n` members of which
/// `needed` must hold, a step is guaranteed iff at least `n - needed + 1`
/// members require it (union for `AllOf`, intersection for `AnyOf`, exact
/// threshold for `QuorumOf`). A leaf member requires its own step. A leaf
/// member that names a `Join` node also requires what the tree of that node
/// guarantees.
///
/// The answer for each `(Join node, step)` is kept, so each pair is worked
/// out once and a layered graph costs the number of its edges for each step.
/// The walk over Join nodes keeps its own stack on the heap, so a chain of
/// Join nodes as long as the graph needs no call depth. The only recursion
/// is inside one tree, and it stops at [`GRAPH_JOIN_TREE_MAX_DEPTH`].
pub(crate) struct StepGuarantees<'a, 'node> {
    node_by_seq: &'a HashMap<i32, &'node GraphNodeSpec>,
    /// `(step_seq of a Join node, step)` to whether the tree of the node
    /// guarantees the step.
    joined: HashMap<(i32, i32), bool>,
}

impl<'a, 'node> StepGuarantees<'a, 'node> {
    /// The memo of a graph whose nodes are `node_by_seq`. The graph must have
    /// no cycle; the cycle check of the validation runs first. Pure.
    pub(crate) fn new(node_by_seq: &'a HashMap<i32, &'node GraphNodeSpec>) -> Self {
        Self {
            node_by_seq,
            joined: HashMap::new(),
        }
    }

    /// Whether `tree` holding guarantees that `step` has `Succeeded`. Pure.
    pub(crate) fn tree_guarantees(&mut self, tree: &GraphJoinTree, step: i32) -> StepGuarantee {
        match self.tree_guarantees_inside_bounds(tree, step) {
            Ok(true) => StepGuarantee::Guaranteed,
            Ok(false) => StepGuarantee::NotGuaranteed,
            Err(TreeTooDeep) => StepGuarantee::TreeOutsideBounds,
        }
    }

    fn tree_guarantees_inside_bounds(
        &mut self,
        tree: &GraphJoinTree,
        step: i32,
    ) -> Result<bool, TreeTooDeep> {
        let mut pending = Vec::new();
        collect_join_node_members(tree, (step, self.node_by_seq), 1, &mut pending)?;
        self.settle(pending, step)?;
        self.tree_requires(tree, step, 1)
    }

    /// Works out the answer of each node of `roots` and of every Join node
    /// below them, deepest first.
    fn settle(&mut self, roots: Vec<i32>, step: i32) -> Result<(), TreeTooDeep> {
        let node_by_seq = self.node_by_seq;
        let mut on_stack: HashSet<i32> = HashSet::new();
        let mut stack: Vec<i32> = Vec::new();
        for root in roots {
            if !self.joined.contains_key(&(root, step)) && on_stack.insert(root) {
                stack.push(root);
            }
        }
        // Each node goes on the stack once and its answer is kept when it
        // leaves, so the loop ends within twice the number of nodes.
        while let Some(&node) = stack.last() {
            let Some(tree) = node_by_seq
                .get(&node)
                .and_then(|spec| spec.waits_for.as_ref())
            else {
                let _stored = self.joined.insert((node, step), false);
                let _left = on_stack.remove(&node);
                let _popped = stack.pop();
                continue;
            };
            let mut below = Vec::new();
            collect_join_node_members(tree, (step, self.node_by_seq), 1, &mut below)?;
            let unsettled: Vec<i32> = below
                .into_iter()
                .filter(|member| !self.joined.contains_key(&(*member, step)))
                .filter(|member| !on_stack.contains(member))
                .collect();
            if unsettled.is_empty() {
                let answer = self.tree_requires(tree, step, 1)?;
                let _stored = self.joined.insert((node, step), answer);
                let _left = on_stack.remove(&node);
                let _popped = stack.pop();
            } else {
                for member in unsettled {
                    if on_stack.insert(member) {
                        stack.push(member);
                    }
                }
            }
        }
        Ok(())
    }

    /// Whether at least `n - needed + 1` members of `tree` require `step`.
    /// A Join node that is not settled (a cycle, which the validation reports
    /// on its own) counts as not requiring it.
    fn tree_requires(
        &self,
        tree: &GraphJoinTree,
        step: i32,
        depth: usize,
    ) -> Result<bool, TreeTooDeep> {
        if depth > GRAPH_JOIN_TREE_MAX_DEPTH {
            return Err(TreeTooDeep);
        }
        let n = tree.members.len();
        if n == 0 {
            return Ok(false);
        }
        let needed = tree.rule.needed(n).clamp(1, n);
        let threshold = n - needed + 1;
        let mut requiring = 0usize;
        for member in &tree.members {
            let requires = match member {
                GraphJoinMember::Step(edge) => {
                    !edge.allow_failure
                        && (edge.from_step_seq == step
                            || self
                                .joined
                                .get(&(edge.from_step_seq, step))
                                .copied()
                                .unwrap_or(false))
                }
                GraphJoinMember::Join(sub) => self.tree_requires(sub, step, depth + 1)?,
            };
            if requires {
                requiring += 1;
            }
        }
        Ok(requiring >= threshold)
    }
}

/// A join tree is nested deeper than [`GRAPH_JOIN_TREE_MAX_DEPTH`].
struct TreeTooDeep;

/// Adds to `out` the `Join` nodes that a leaf member of `tree` names and whose
/// answer for `step` the tree needs: a leaf that fails soft, a leaf that names
/// `step` itself, and a leaf that names a node that is no `Join` node need
/// none. `depth` is 1 for the root of a tree.
fn collect_join_node_members(
    tree: &GraphJoinTree,
    (step, node_by_seq): (i32, &HashMap<i32, &GraphNodeSpec>),
    depth: usize,
    out: &mut Vec<i32>,
) -> Result<(), TreeTooDeep> {
    if depth > GRAPH_JOIN_TREE_MAX_DEPTH {
        return Err(TreeTooDeep);
    }
    for member in &tree.members {
        match member {
            GraphJoinMember::Step(edge) => {
                let names_join_node = node_by_seq
                    .get(&edge.from_step_seq)
                    .is_some_and(|node| matches!(node.kind, GraphNodeKind::Join));
                if !edge.allow_failure && edge.from_step_seq != step && names_join_node {
                    out.push(edge.from_step_seq);
                }
            }
            GraphJoinMember::Join(sub) => {
                collect_join_node_members(sub, (step, node_by_seq), depth + 1, out)?;
            }
        }
    }
    Ok(())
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
