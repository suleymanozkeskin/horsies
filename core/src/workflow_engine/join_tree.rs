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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::workflow_engine::graph_runtime::{
    GraphEdge, GraphJoinRule, GraphNodeKind, GraphNodeSpec, GraphValidationProblem, JoinPlace,
};
use perennial_core_model::core::defaults::{GRAPH_JOIN_TREE_MAX_DEPTH, GRAPH_JOIN_TREE_MAX_NODES};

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

    /// Every leaf of this tree, at every level. Pure.
    fn leaf_edges(&self) -> Vec<GraphEdge> {
        let mut edges = Vec::new();
        let mut stack: Vec<&Self> = vec![self];
        while let Some(tree) = stack.pop() {
            for member in &tree.members {
                match member {
                    GraphJoinMember::Step(edge) => edges.push(*edge),
                    GraphJoinMember::Join(sub) => stack.push(sub),
                }
            }
        }
        edges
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
    place: &JoinPlace,
    problems: &mut Vec<GraphValidationProblem>,
) -> bool {
    let (depth, items) = tree.metrics();
    let mut ok = true;
    if depth > GRAPH_JOIN_TREE_MAX_DEPTH {
        problems.push(GraphValidationProblem::JoinTreeTooDeep {
            place: place.clone(),
            depth,
            max_depth: GRAPH_JOIN_TREE_MAX_DEPTH,
        });
        ok = false;
    }
    if items > GRAPH_JOIN_TREE_MAX_NODES {
        problems.push(GraphValidationProblem::JoinTreeTooLarge {
            place: place.clone(),
            items,
            max_items: GRAPH_JOIN_TREE_MAX_NODES,
        });
        ok = false;
    }
    ok
}

/// Validates a quorum threshold at one combinator level. Pure.
fn check_quorum(
    place: &JoinPlace,
    rule: GraphJoinRule,
    member_count: usize,
    problems: &mut Vec<GraphValidationProblem>,
) {
    let GraphJoinRule::QuorumOf { min_met } = rule else {
        return;
    };
    if min_met == 0 {
        problems.push(GraphValidationProblem::QuorumNotAboveZero {
            place: place.clone(),
            member_count,
        });
    } else if usize::from(min_met) > member_count {
        problems.push(GraphValidationProblem::QuorumAboveMemberCount {
            place: place.clone(),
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
    let place = JoinPlace::Node {
        step_seq: node.step_seq,
        node_id: node.node_id.clone(),
    };
    if !check_join_tree_bounds(tree, &place, problems) {
        return BTreeSet::new();
    }
    let mut valid_deps = BTreeSet::new();
    validate_node_level(
        node.step_seq,
        &place,
        tree,
        node_by_seq,
        &mut valid_deps,
        problems,
    );
    valid_deps
}

fn validate_node_level(
    owner_step_seq: i32,
    place: &JoinPlace,
    tree: &GraphJoinTree,
    node_by_seq: &HashMap<i32, &GraphNodeSpec>,
    valid_deps: &mut BTreeSet<i32>,
    problems: &mut Vec<GraphValidationProblem>,
) {
    if tree.members.is_empty() {
        problems.push(GraphValidationProblem::EmptyJoin {
            place: place.clone(),
        });
        return;
    }
    check_quorum(place, tree.rule, tree.members.len(), problems);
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
                    place,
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
    if !check_join_tree_bounds(tree, &JoinPlace::End, problems) {
        return HashSet::new();
    }
    let mut seen_any = HashSet::new();
    validate_end_level(tree, node_by_seq, &mut seen_any, problems);
    seen_any
}

fn validate_end_level(
    tree: &GraphJoinTree,
    node_by_seq: &HashMap<i32, &GraphNodeSpec>,
    seen_any: &mut HashSet<i32>,
    problems: &mut Vec<GraphValidationProblem>,
) {
    if tree.members.is_empty() {
        problems.push(GraphValidationProblem::EmptyJoin {
            place: JoinPlace::End,
        });
        return;
    }
    check_quorum(&JoinPlace::End, tree.rule, tree.members.len(), problems);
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
                validate_end_level(sub, node_by_seq, seen_any, problems);
            }
        }
    }
}

/// Whether a join tree that holds says that a step has `Succeeded`.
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

/// The bits of one word of a [`NodeSet`].
const NODE_SET_WORD_BITS: usize = 64;

/// A set of the nodes of one graph: one bit for each node, at the place that
/// [`StepGuarantees`] gives the node.
#[derive(Debug, Clone, PartialEq, Eq)]
struct NodeSet {
    words: Vec<u64>,
}

impl NodeSet {
    /// The empty set of a graph of `node_count` nodes. Pure.
    fn empty(node_count: usize) -> Self {
        Self {
            words: vec![0; node_count.div_ceil(NODE_SET_WORD_BITS)],
        }
    }

    fn insert(&mut self, place: usize) {
        if let Some(word) = self.words.get_mut(place / NODE_SET_WORD_BITS) {
            *word |= 1_u64 << (place % NODE_SET_WORD_BITS);
        }
    }

    fn contains(&self, place: usize) -> bool {
        self.words
            .get(place / NODE_SET_WORD_BITS)
            .is_some_and(|word| (*word >> (place % NODE_SET_WORD_BITS)) & 1 == 1)
    }

    fn is_empty(&self) -> bool {
        self.words.iter().all(|word| *word == 0)
    }

    /// Adds every node of `other`.
    fn add_all(&mut self, other: &Self) {
        for (word, added) in self.words.iter_mut().zip(&other.words) {
            *word |= *added;
        }
    }

    /// Adds the nodes that a member requires.
    fn add_required(&mut self, required: &RequiredNodes) {
        match required {
            RequiredNodes::Nothing => {}
            RequiredNodes::Node(place) => self.insert(*place),
            RequiredNodes::Nodes(nodes) => self.add_all(nodes),
        }
    }

    /// Takes away every node that is not in `other`.
    fn keep_common(&mut self, other: &Self) {
        for (word, kept) in self.words.iter_mut().zip(&other.words) {
            *word &= *kept;
        }
    }

    /// The places of the nodes of the set, in order. Pure.
    fn places(&self) -> Vec<usize> {
        let mut places = Vec::new();
        for (index, word) in self.words.iter().enumerate() {
            if *word == 0 {
                continue;
            }
            for bit in 0..NODE_SET_WORD_BITS {
                if (*word >> bit) & 1 == 1 {
                    places.push(index * NODE_SET_WORD_BITS + bit);
                }
            }
        }
        places
    }
}

/// What one join tree says of the nodes of its graph.
#[derive(Debug, Clone)]
pub(crate) struct TreeFacts {
    /// The nodes that a leaf of the tree names, and the nodes that the tree
    /// reaches through `Join` nodes.
    reached: NodeSet,
    guaranteed: GuaranteedNodes,
}

/// The nodes that have `Succeeded` whenever a join tree holds.
#[derive(Debug, Clone)]
enum GuaranteedNodes {
    Nodes(NodeSet),
    /// The tree, or the tree of a `Join` node that it needs, is nested deeper
    /// than [`GRAPH_JOIN_TREE_MAX_DEPTH`].
    TreeOutsideBounds,
}

/// The nodes that have `Succeeded` whenever one member of a join holds.
enum RequiredNodes {
    /// A member that tolerates a failure requires no success.
    Nothing,
    Node(usize),
    Nodes(NodeSet),
}

/// One visit of the walk over the followed nodes below a tree.
enum FollowedNodeVisit {
    /// The first visit: the followed nodes below the node come first.
    Enter(i32),
    /// The followed nodes below the node are settled: its facts are made.
    Settle(i32),
}

/// The nodes whose own join tree counts for a tree that names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FollowedNodes {
    /// No node: a tree says only what its own leaves say.
    None,
    /// A `Join` node: it holds nothing but its tree.
    Joins,
    /// Every node: a node that succeeded had a tree that held.
    Every,
}

/// Answers, for the join trees of one acyclic graph, which steps have
/// `Succeeded` whenever a tree holds, and which steps a tree reaches through
/// the nodes that it follows ([`FollowedNodes`]; [`Self::new`] follows the
/// `Join` nodes).
///
/// The guarantee follows the pigeonhole rule: for `n` members of which
/// `needed` must hold, a step is guaranteed iff at least `n - needed + 1`
/// members require it (union for `AllOf`, intersection for `AnyOf`, exact
/// threshold for `QuorumOf`). A leaf member requires its own step. A leaf
/// member that names a followed node also requires what the tree of that node
/// guarantees.
///
/// One walk of a tree gives the answer for every step ([`TreeFacts`]), and the
/// facts of each followed node are made once. So a graph costs the number of
/// its edges, with one operation on a [`NodeSet`] for each edge from a followed
/// node. The walk over the followed nodes keeps its own stack on the heap, so a
/// chain of nodes as long as the graph needs no call depth. The only recursion
/// is inside one tree, and it stops at [`GRAPH_JOIN_TREE_MAX_DEPTH`].
pub(crate) struct StepGuarantees<'a, 'node> {
    node_by_seq: &'a HashMap<i32, &'node GraphNodeSpec>,
    /// The place of each step in a [`NodeSet`] of the graph.
    place_of: HashMap<i32, usize>,
    follows: FollowedNodes,
    /// The facts of the tree of each followed node that an answer needed.
    joined: HashMap<i32, TreeFacts>,
}

impl<'a, 'node> StepGuarantees<'a, 'node> {
    /// The answers for a graph whose nodes are `node_by_seq`: a tree also says
    /// what the trees of its `Join` nodes say. The graph must have no cycle; the
    /// cycle check of the validation runs first. Pure.
    pub(crate) fn new(node_by_seq: &'a HashMap<i32, &'node GraphNodeSpec>) -> Self {
        Self::following(node_by_seq, FollowedNodes::Joins)
    }

    /// As [`Self::new`], and a tree also says what the tree of every node says
    /// that it needs to succeed: `b` after `a` needs `a`. Pure.
    pub(crate) fn through_every_node(node_by_seq: &'a HashMap<i32, &'node GraphNodeSpec>) -> Self {
        Self::following(node_by_seq, FollowedNodes::Every)
    }

    /// As [`Self::new`], and a tree says only what its own leaves say. Pure.
    pub(crate) fn of_leaves(node_by_seq: &'a HashMap<i32, &'node GraphNodeSpec>) -> Self {
        Self::following(node_by_seq, FollowedNodes::None)
    }

    fn following(
        node_by_seq: &'a HashMap<i32, &'node GraphNodeSpec>,
        follows: FollowedNodes,
    ) -> Self {
        let place_of = node_by_seq
            .keys()
            .enumerate()
            .map(|(place, step_seq)| (*step_seq, place))
            .collect();
        Self {
            node_by_seq,
            place_of,
            follows,
            joined: HashMap::new(),
        }
    }

    /// The facts of `tree`, a join tree of the graph. Pure.
    pub(crate) fn facts_of(&mut self, tree: &GraphJoinTree) -> TreeFacts {
        self.settle_followed_nodes_below(tree);
        self.facts_of_settled(tree)
    }

    /// Whether the tree of `facts` names `step`, in a leaf or through `Join`
    /// nodes. Pure.
    pub(crate) fn reaches(&self, facts: &TreeFacts, step: i32) -> bool {
        self.place_of
            .get(&step)
            .is_some_and(|place| facts.reached.contains(*place))
    }

    /// Whether the tree of `facts` holding guarantees that `step` has
    /// `Succeeded`. Pure.
    pub(crate) fn guarantee(&self, facts: &TreeFacts, step: i32) -> StepGuarantee {
        let nodes = match &facts.guaranteed {
            GuaranteedNodes::Nodes(nodes) => nodes,
            GuaranteedNodes::TreeOutsideBounds => return StepGuarantee::TreeOutsideBounds,
        };
        let guaranteed = self
            .place_of
            .get(&step)
            .is_some_and(|place| nodes.contains(*place));
        match guaranteed {
            true => StepGuarantee::Guaranteed,
            false => StepGuarantee::NotGuaranteed,
        }
    }

    /// Makes the facts of every followed node that `tree` reaches, the deepest
    /// first. Each node is entered once, so the loop ends within twice the
    /// number of followed nodes and the edges between them.
    fn settle_followed_nodes_below(&mut self, tree: &GraphJoinTree) {
        let mut entered: HashSet<i32> = HashSet::new();
        let mut visits = self.visits_of_followed_nodes(tree, &entered);
        while let Some(visit) = visits.pop() {
            match visit {
                FollowedNodeVisit::Enter(node) => {
                    if !entered.insert(node) {
                        continue;
                    }
                    visits.push(FollowedNodeVisit::Settle(node));
                    if let Some(below) = self.tree_of(node) {
                        visits.extend(self.visits_of_followed_nodes(below, &entered));
                    }
                }
                FollowedNodeVisit::Settle(node) => {
                    let facts = match self.tree_of(node) {
                        Some(below) => self.facts_of_settled(below),
                        None => TreeFacts {
                            reached: self.no_nodes(),
                            guaranteed: GuaranteedNodes::Nodes(self.no_nodes()),
                        },
                    };
                    let _none_before = self.joined.insert(node, facts);
                }
            }
        }
    }

    /// A first visit for each followed node that a leaf of `tree` names and that
    /// is not settled and not in `entered`. Pure.
    fn visits_of_followed_nodes(
        &self,
        tree: &GraphJoinTree,
        entered: &HashSet<i32>,
    ) -> Vec<FollowedNodeVisit> {
        tree.leaf_edges()
            .into_iter()
            .map(|edge| edge.from_step_seq)
            .filter(|step_seq| {
                self.node_by_seq
                    .get(step_seq)
                    .is_some_and(|node| self.follows_node(node))
            })
            .filter(|step_seq| !entered.contains(step_seq) && !self.joined.contains_key(step_seq))
            .map(FollowedNodeVisit::Enter)
            .collect()
    }

    /// Whether the tree of `node` counts for a tree that names it. Pure.
    fn follows_node(&self, node: &GraphNodeSpec) -> bool {
        match self.follows {
            FollowedNodes::None => false,
            FollowedNodes::Joins => matches!(node.kind, GraphNodeKind::Join),
            FollowedNodes::Every => true,
        }
    }

    /// The facts of `tree` from the facts of the followed nodes that it names. A
    /// followed node with no facts yet (a cycle, which the validation reports on
    /// its own) counts for itself alone. Pure.
    fn facts_of_settled(&self, tree: &GraphJoinTree) -> TreeFacts {
        let mut reached = self.no_nodes();
        for edge in tree.leaf_edges() {
            if let Some(place) = self.place_of.get(&edge.from_step_seq) {
                reached.insert(*place);
            }
            if let Some(below) = self.joined.get(&edge.from_step_seq) {
                reached.add_all(&below.reached);
            }
        }
        let guaranteed = match tree.depth() <= GRAPH_JOIN_TREE_MAX_DEPTH {
            true => match self.guaranteed_by(tree) {
                Ok(nodes) => GuaranteedNodes::Nodes(nodes),
                Err(TreeTooDeep) => GuaranteedNodes::TreeOutsideBounds,
            },
            false => GuaranteedNodes::TreeOutsideBounds,
        };
        TreeFacts {
            reached,
            guaranteed,
        }
    }

    /// The nodes that at least `n - needed + 1` of the `n` members of `tree`
    /// require. The caller checked the depth of `tree`, which bounds the
    /// recursion. Pure.
    ///
    /// Errors: the tree of a `Join` node that a member needs is too deep.
    fn guaranteed_by(&self, tree: &GraphJoinTree) -> Result<NodeSet, TreeTooDeep> {
        let members = tree.members.len();
        let mut guaranteed = self.no_nodes();
        if members == 0 {
            return Ok(guaranteed);
        }
        let threshold = members - tree.rule.needed(members).clamp(1, members) + 1;
        if threshold == 1 {
            for member in &tree.members {
                guaranteed.add_required(&self.required_by(member)?);
            }
            return Ok(guaranteed);
        }
        if threshold == members {
            return self.required_by_every(&tree.members);
        }
        let mut requiring = vec![0_usize; self.place_of.len()];
        for member in &tree.members {
            match self.required_by(member)? {
                RequiredNodes::Nothing => {}
                RequiredNodes::Node(place) => requiring[place] += 1,
                RequiredNodes::Nodes(nodes) => {
                    for place in nodes.places() {
                        requiring[place] += 1;
                    }
                }
            }
        }
        for (place, count) in requiring.into_iter().enumerate() {
            if count >= threshold {
                guaranteed.insert(place);
            }
        }
        Ok(guaranteed)
    }

    /// The nodes that every member of `members` requires. Pure.
    ///
    /// Errors: as [`Self::guaranteed_by`].
    fn required_by_every(&self, members: &[GraphJoinMember]) -> Result<NodeSet, TreeTooDeep> {
        let mut common: Option<NodeSet> = None;
        for member in members {
            let mut kept = self.no_nodes();
            kept.add_required(&self.required_by(member)?);
            if let Some(so_far) = &common {
                kept.keep_common(so_far);
            }
            // The members after this one can only take nodes away.
            if kept.is_empty() {
                return Ok(kept);
            }
            common = Some(kept);
        }
        Ok(common.unwrap_or_else(|| self.no_nodes()))
    }

    /// The nodes that have `Succeeded` whenever `member` holds. Pure.
    ///
    /// Errors: as [`Self::guaranteed_by`].
    fn required_by(&self, member: &GraphJoinMember) -> Result<RequiredNodes, TreeTooDeep> {
        let edge = match member {
            GraphJoinMember::Join(sub) => {
                return self.guaranteed_by(sub).map(RequiredNodes::Nodes);
            }
            GraphJoinMember::Step(edge) => edge,
        };
        let Some(place) = self.place_of.get(&edge.from_step_seq).copied() else {
            return Ok(RequiredNodes::Nothing);
        };
        if edge.allow_failure {
            return Ok(RequiredNodes::Nothing);
        }
        let below = self.joined.get(&edge.from_step_seq);
        match below.map(|facts| &facts.guaranteed) {
            None => Ok(RequiredNodes::Node(place)),
            Some(GuaranteedNodes::TreeOutsideBounds) => Err(TreeTooDeep),
            Some(GuaranteedNodes::Nodes(guaranteed)) => {
                let mut nodes = guaranteed.clone();
                nodes.insert(place);
                Ok(RequiredNodes::Nodes(nodes))
            }
        }
    }

    /// The join tree of the node `step_seq`. Pure.
    fn tree_of(&self, step_seq: i32) -> Option<&'node GraphJoinTree> {
        self.node_by_seq
            .get(&step_seq)
            .copied()
            .and_then(|node| node.waits_for.as_ref())
    }

    fn no_nodes(&self) -> NodeSet {
        NodeSet::empty(self.place_of.len())
    }
}

/// The tree of a `Join` node is nested deeper than
/// [`GRAPH_JOIN_TREE_MAX_DEPTH`].
struct TreeTooDeep;

/// The evaluation of a leaf edge whose step ended in `state` (4 to 8). Pure.
const fn ended_edge_eval(allow_failure: bool, state: i16) -> JoinEval {
    if allow_failure || state == 4 {
        JoinEval::Met
    } else {
        JoinEval::Impossible
    }
}

/// The evaluation of a combinator that needs `needed` members, of which `met`
/// hold and `pending` are open. Pure.
const fn combinator_eval(needed: usize, met: usize, pending: usize) -> JoinEval {
    if met >= needed {
        JoinEval::Met
    } else if met + pending < needed {
        JoinEval::Impossible
    } else {
        JoinEval::Pending
    }
}

/// Evaluates one leaf edge against `step_state` (`step_seq -> Option<state>`). Pure.
pub(crate) fn evaluate_edge<F>(edge: GraphEdge, step_state: &F) -> JoinEval
where
    F: Fn(i32) -> Option<i16>,
{
    match step_state(edge.from_step_seq) {
        Some(state) if state >= 4 => ended_edge_eval(edge.allow_failure, state),
        Some(_) | None => JoinEval::Pending,
    }
}

/// Evaluates `tree` into [`JoinEval::Met`], [`JoinEval::Impossible`], or
/// [`JoinEval::Pending`] against `step_state`. Pure.
pub(crate) fn evaluate_join_tree<F>(tree: &GraphJoinTree, step_state: &F) -> JoinEval
where
    F: Fn(i32) -> Option<i16>,
{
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
    combinator_eval(tree.rule.needed(tree.members.len()), met, pending)
}

/// How far one join tree is while the steps that it names end. It answers what
/// [`evaluate_join_tree`] answers for the ends that it counted, and an end costs
/// the leaves that name its step and the combinators above them, not a walk of
/// the tree.
#[derive(Debug, Clone)]
pub(crate) struct JoinProgress {
    /// Every combinator of the tree: the root is the first, and a nested join
    /// comes after the join that holds it.
    combinators: Vec<CombinatorProgress>,
    /// Every leaf of the tree, in the order of the steps.
    leaves: Vec<LeafProgress>,
}

#[derive(Debug, Clone, Copy)]
struct CombinatorProgress {
    /// The combinator that has this one as a member; the root has none.
    held_by: Option<usize>,
    needed: usize,
    met: usize,
    pending: usize,
    eval: JoinEval,
}

#[derive(Debug, Clone, Copy)]
struct LeafProgress {
    step_seq: i32,
    combinator: usize,
    allow_failure: bool,
    /// Whether the end of the step is counted: an end counts once.
    counted: bool,
}

impl JoinProgress {
    /// The progress of `tree` with every end that `step_state` holds. Pure.
    pub(crate) fn of<F>(tree: &GraphJoinTree, step_state: &F) -> Self
    where
        F: Fn(i32) -> Option<i16>,
    {
        let mut progress = Self {
            combinators: Vec::new(),
            leaves: Vec::new(),
        };
        let mut trees: VecDeque<(&GraphJoinTree, Option<usize>)> = VecDeque::from([(tree, None)]);
        while let Some((tree, held_by)) = trees.pop_front() {
            let combinator = progress.combinators.len();
            progress.combinators.push(CombinatorProgress {
                held_by,
                needed: tree.rule.needed(tree.members.len()),
                met: 0,
                pending: tree.members.len(),
                eval: JoinEval::Pending,
            });
            for member in &tree.members {
                match member {
                    GraphJoinMember::Step(edge) => progress.leaves.push(LeafProgress {
                        step_seq: edge.from_step_seq,
                        combinator,
                        allow_failure: edge.allow_failure,
                        counted: false,
                    }),
                    GraphJoinMember::Join(sub) => trees.push_back((sub, Some(combinator))),
                }
            }
        }
        progress.leaves.sort_unstable_by_key(|leaf| leaf.step_seq);
        // A combinator that no end decides (it needs no member) holds at once.
        for combinator in (0..progress.combinators.len()).rev() {
            progress.settle(combinator);
        }
        let ended: Vec<(i32, i16)> = progress
            .leaves
            .iter()
            .filter_map(|leaf| step_state(leaf.step_seq).map(|state| (leaf.step_seq, state)))
            .filter(|(_, state)| *state >= 4)
            .collect();
        for (step_seq, state) in ended {
            let _eval = progress.record_end(step_seq, state);
        }
        progress
    }

    /// Counts the end of step `step_seq` in `state` (4 to 8), once, and gives
    /// the evaluation of the tree after it.
    pub(crate) fn record_end(&mut self, step_seq: i32, state: i16) -> JoinEval {
        let mut at = self.leaves.partition_point(|leaf| leaf.step_seq < step_seq);
        while let Some(leaf) = self.leaves.get_mut(at) {
            if leaf.step_seq != step_seq {
                break;
            }
            at += 1;
            if leaf.counted {
                continue;
            }
            leaf.counted = true;
            let (combinator, eval) = (leaf.combinator, ended_edge_eval(leaf.allow_failure, state));
            self.count_member(combinator, eval);
            self.settle(combinator);
        }
        self.eval()
    }

    /// The evaluation of the tree. Pure.
    pub(crate) fn eval(&self) -> JoinEval {
        self.combinators
            .first()
            .map_or(JoinEval::Pending, |root| root.eval)
    }

    /// Counts one decided member of `combinator`.
    fn count_member(&mut self, combinator: usize, eval: JoinEval) {
        let Some(join) = self.combinators.get_mut(combinator) else {
            return;
        };
        join.pending = join.pending.saturating_sub(1);
        match eval {
            JoinEval::Met => join.met += 1,
            JoinEval::Impossible | JoinEval::Pending => {}
        }
    }

    /// Decides `combinator` when its counted members decide it, and then each
    /// combinator above it that this decides. An evaluation that is decided
    /// never changes.
    fn settle(&mut self, combinator: usize) {
        let mut next = Some(combinator);
        while let Some(at) = next {
            let Some(join) = self.combinators.get_mut(at) else {
                return;
            };
            if join.eval != JoinEval::Pending {
                return;
            }
            join.eval = combinator_eval(join.needed, join.met, join.pending);
            if join.eval == JoinEval::Pending {
                return;
            }
            let (eval, held_by) = (join.eval, join.held_by);
            if let Some(above) = held_by {
                self.count_member(above, eval);
            }
            next = held_by;
        }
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
