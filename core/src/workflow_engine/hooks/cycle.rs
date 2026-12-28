//! The hook graph check of `perennial check`: a cycle that holds a hook edge.
//!
//! The graph's nodes are workflow definitions. An edge from W to X is a hook
//! edge when a run hook or a step hook of W targets X, and a child edge when W
//! starts X as a child (a child's hook can start W again inside the tree). A
//! cycle with at least one hook edge is refused (`END_HOOK_CYCLE`). A cycle of
//! child edges only is not this check's subject. Pure: the caller builds the
//! edges from its definitions.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// What an edge of the hook graph is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum HookGraphEdgeKind {
    /// A run hook or a step hook of `from` targets `to`.
    Hook,
    /// `from` starts `to` as a child (a step or a graph node).
    Child,
}

/// One edge between two workflow definitions, by name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HookGraphEdge {
    pub from: String,
    pub to: String,
    pub kind: HookGraphEdgeKind,
}

/// A cycle of the hook graph: the workflows in order; the last one leads back
/// to the first, and at least one of the edges is a hook edge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndHookCycle {
    pub workflows: Vec<String>,
}

/// The first cycle (in edge order) that holds a hook edge, or none. Each
/// search is a breadth-first walk over the given edges, so the work is bounded
/// by the number of edges times the number of hook edges.
pub fn find_end_hook_cycle(edges: &[HookGraphEdge]) -> Option<EndHookCycle> {
    let mut successors: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for edge in edges {
        successors
            .entry(edge.from.as_str())
            .or_default()
            .insert(edge.to.as_str());
    }
    edges
        .iter()
        .filter(|edge| edge.kind == HookGraphEdgeKind::Hook)
        .find_map(|edge| {
            path_between(&successors, edge.to.as_str(), edge.from.as_str()).map(|path| {
                let mut workflows = vec![edge.from.clone()];
                workflows.extend(path.into_iter().map(str::to_owned));
                workflows.pop();
                EndHookCycle { workflows }
            })
        })
}

/// The shortest path from `start` to `goal`, both included, or none.
fn path_between<'a>(
    successors: &BTreeMap<&'a str, BTreeSet<&'a str>>,
    start: &'a str,
    goal: &'a str,
) -> Option<Vec<&'a str>> {
    let mut came_from: BTreeMap<&str, &str> = BTreeMap::new();
    let mut seen: BTreeSet<&str> = BTreeSet::from([start]);
    let mut queue: VecDeque<&str> = VecDeque::from([start]);
    while let Some(node) = queue.pop_front() {
        if node == goal {
            let mut path = vec![node];
            let mut current = node;
            while let Some(previous) = came_from.get(current) {
                path.push(previous);
                current = previous;
            }
            path.reverse();
            return Some(path);
        }
        for next in successors.get(node).into_iter().flatten() {
            if seen.insert(next) {
                came_from.insert(next, node);
                queue.push_back(next);
            }
        }
    }
    None
}
