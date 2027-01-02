//! `END_HOOK_CYCLE`: the end hooks of a workflow version lead back to it.
//!
//! The rule reads the edges between the listed workflow versions. An edge
//! from W to X is a hook edge when a run hook of W, or an end hook of a node
//! of its graph, targets X. It is a child edge when a node of the graph of W
//! starts X. A cycle with at least one hook edge is a problem. A cycle of
//! child edges only belongs to the rules about nesting.
//!
//! A durable function decides at run time whether it starts a target that it
//! declares, so a cycle through such a start can end: it makes no edge.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use super::found::Found;
use super::parse::version_number;
use crate::check::blueprint::{BuilderAnswer, BuiltBlueprint};
use crate::check::CheckProblemCode;
use perennial_core_model::check_words::declared::{
    DeclaredDefinitions, DeclaredHookTarget, DeclaredNumber,
};
use perennial_core_model::core::declarations::HookTargetSpec;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphNodeKind,
};

/// The place of a workflow version in `DeclaredDefinitions::workflow_versions`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct VersionPlace(usize);

/// The listed workflow versions by the names that an edge uses.
struct ListedVersions<'a> {
    by_number: HashMap<(&'a str, i16), VersionPlace>,
    /// The highest listed number of each workflow, which a child node that
    /// names no version starts.
    newest: HashMap<&'a str, i16>,
}

impl<'a> ListedVersions<'a> {
    /// The versions of `defs` whose number is inside its bound: the parse
    /// reports the others. The first of a repeated version counts.
    fn of(defs: &'a DeclaredDefinitions) -> Self {
        let mut listed = Self {
            by_number: HashMap::with_capacity(defs.workflow_versions.len()),
            newest: HashMap::new(),
        };
        for (index, version) in defs.workflow_versions.iter().enumerate() {
            let Some(number) = version_number(&version.version) else {
                continue;
            };
            let name = version.workflow_name.as_str();
            listed
                .by_number
                .entry((name, number))
                .or_insert(VersionPlace(index));
            listed
                .newest
                .entry(name)
                .and_modify(|newest| *newest = number.max(*newest))
                .or_insert(number);
        }
        listed
    }

    fn numbered(&self, name: &str, number: i16) -> Option<VersionPlace> {
        self.by_number.get(&(name, number)).copied()
    }

    fn declared(&self, name: &str, number: &DeclaredNumber) -> Option<VersionPlace> {
        self.numbered(name, version_number(number)?)
    }

    fn started_by(&self, child: &GraphChildNodeSpec) -> Option<VersionPlace> {
        let name = child.workflow_name.as_str();
        let number = match child.version {
            Some(number) => number,
            None => *self.newest.get(name)?,
        };
        self.numbered(name, number)
    }
}

/// The targets of the edges of each version, by the kind of the edge. A
/// target that is not listed makes no edge: another rule reports it.
#[derive(Default)]
struct Edges {
    hooks: BTreeMap<VersionPlace, BTreeSet<VersionPlace>>,
    children: BTreeMap<VersionPlace, BTreeSet<VersionPlace>>,
}

impl Edges {
    fn of(
        defs: &DeclaredDefinitions,
        blueprints: &[BuiltBlueprint],
        listed: &ListedVersions<'_>,
    ) -> Self {
        let mut edges = Self::default();
        for (index, version) in defs.workflow_versions.iter().enumerate() {
            for hook in &version.run_hooks {
                let target = match hook {
                    DeclaredHookTarget::Task { .. } => None,
                    DeclaredHookTarget::WorkflowVersion {
                        workflow_name,
                        version,
                    } => listed.declared(workflow_name, version),
                };
                add(&mut edges.hooks, VersionPlace(index), target);
            }
        }
        for built in blueprints {
            let Some(from) = listed.declared(&built.workflow_name, &built.version) else {
                continue;
            };
            match &built.answer {
                BuilderAnswer::Graph(graph) => edges.add_graph(from, graph, listed),
                // The graph is not known: `GRAPH_TOO_LARGE` reports it.
                BuilderAnswer::DataTooLong { .. } => {}
            }
        }
        edges
    }

    fn add_graph(
        &mut self,
        from: VersionPlace,
        graph: &GraphBlueprint,
        listed: &ListedVersions<'_>,
    ) {
        for node in &graph.nodes {
            for hook in node.kind.end_hooks() {
                let target = match hook {
                    HookTargetSpec::Task { .. } => None,
                    HookTargetSpec::WorkflowVersion {
                        workflow_name,
                        version,
                    } => listed.numbered(workflow_name, *version),
                };
                add(&mut self.hooks, from, target);
            }
            match &node.kind {
                GraphNodeKind::ChildWorkflow(child) => {
                    add(&mut self.children, from, listed.started_by(child));
                }
                GraphNodeKind::Task(_)
                | GraphNodeKind::Sleep(_)
                | GraphNodeKind::SignalWait(_)
                | GraphNodeKind::Join => {}
            }
        }
    }

    /// The versions of the shortest cycle that begins with a hook edge of
    /// `from`, `from` first; none when no hook of `from` leads back to it.
    /// Visits each version at most once.
    fn cycle_through_a_hook_of(&self, from: VersionPlace) -> Option<Vec<VersionPlace>> {
        let mut came_from: BTreeMap<VersionPlace, VersionPlace> = BTreeMap::new();
        let mut to_visit: VecDeque<VersionPlace> = VecDeque::new();
        for target in self.hooks.get(&from)? {
            came_from.insert(*target, from);
            to_visit.push_back(*target);
        }
        while let Some(at) = to_visit.pop_front() {
            if at == from {
                return Some(path_back(&came_from, from));
            }
            let hooks = self.hooks.get(&at).into_iter().flatten();
            for next in hooks.chain(self.children.get(&at).into_iter().flatten()) {
                if !came_from.contains_key(next) {
                    came_from.insert(*next, at);
                    to_visit.push_back(*next);
                }
            }
        }
        None
    }
}

fn add(
    edges: &mut BTreeMap<VersionPlace, BTreeSet<VersionPlace>>,
    from: VersionPlace,
    target: Option<VersionPlace>,
) {
    if let Some(target) = target {
        edges.entry(from).or_default().insert(target);
    }
}

/// The cycle that `came_from` holds for `start`, in the order of its edges.
/// `came_from` has at most one entry for each version, so the walk ends.
fn path_back(
    came_from: &BTreeMap<VersionPlace, VersionPlace>,
    start: VersionPlace,
) -> Vec<VersionPlace> {
    let mut path = Vec::new();
    let mut at = start;
    while let Some(previous) = came_from.get(&at) {
        path.push(*previous);
        if *previous == start {
            break;
        }
        at = *previous;
    }
    path.reverse();
    path
}

/// Adds one `END_HOOK_CYCLE` for each workflow version with a hook, of its
/// run or of a node of its graph, that leads back to the version.
pub(crate) fn end_hook_cycle_problems(
    defs: &DeclaredDefinitions,
    blueprints: &[BuiltBlueprint],
    found: &mut Found,
) {
    let edges = Edges::of(defs, blueprints, &ListedVersions::of(defs));
    for from in edges.hooks.keys() {
        let Some(cycle) = edges.cycle_through_a_hook_of(*from) else {
            continue;
        };
        let name = |place: &VersionPlace| {
            let version = &defs.workflow_versions[place.0];
            format!(
                "workflow {} version {}",
                version.workflow_name, version.version
            )
        };
        let way: Vec<String> = cycle.iter().chain([from]).map(name).collect();
        found.add(
            CheckProblemCode::EndHookCycle,
            &name(from),
            &format!("its end hooks lead back to it: {}", way.join(" -> ")),
            defs.workflow_versions[from.0].site.location(),
        );
    }
}
