//! `RUN_LIMIT_WAIT_CYCLE`, read from the definitions alone.
//!
//! The rule is the one of the stored check `perennial_limit_wait_cycle()` that
//! every registration runs: limit A has an edge to limit B when a definition
//! that holds A reaches a definition that holds B over one or more wait edges
//! (`WorkflowVersionDeclaration::wait_edges`), through any definitions. The
//! edge is tree-safe when B has the scope of the creating run and every wait
//! edge of every path that makes it is a step edge. A cycle that holds a
//! tree-unsafe edge is a problem. Both checks read the same edges; this one
//! reads the definitions of the app, the stored one reads the registry. The
//! stored check follows the edges of the versions that a worker serves, and a
//! worker serves every version of the definitions that it registers.
//!
//! A wait edge to a workflow reaches every declared version of it. The stored
//! check reaches the versions at or above the newest one that the registry
//! had when the source version registered; in an empty registry that is every
//! version, so the two answers are equal for a new app.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use super::found::Found;
use crate::check::CheckProblemCode;
use perennial_core_model::check_words::declared::{DeclaredDefinitions, DeclaredNumber};
use perennial_core_model::core::declarations::{RunLimitScope, WaitEdgeKind, WaitTarget};

/// A definition whose runs can wait or be waited for.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Definition {
    Task(String),
    Version(String, DeclaredNumber),
}

/// The run limit that a definition holds and the scope of its binding.
#[derive(Debug, Clone, Copy)]
struct Holder<'a> {
    limit: &'a str,
    scope: RunLimitScope,
}

/// Whether every wait edge of a path creates the run that it waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PathKind {
    EveryEdgeCreates,
    SomeEdgeObserves,
}

impl PathKind {
    const fn after(self, edge: WaitEdgeKind) -> Self {
        match (self, edge) {
            (Self::EveryEdgeCreates, WaitEdgeKind::Step) => Self::EveryEdgeCreates,
            (Self::EveryEdgeCreates, WaitEdgeKind::Observed)
            | (Self::SomeEdgeObserves, WaitEdgeKind::Step | WaitEdgeKind::Observed) => {
                Self::SomeEdgeObserves
            }
        }
    }

    const fn of_edge(edge: WaitEdgeKind) -> Self {
        Self::EveryEdgeCreates.after(edge)
    }
}

/// The edge between two run limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LimitEdgeSafety {
    TreeSafe,
    NotTreeSafe,
}

impl LimitEdgeSafety {
    const fn both(self, other: Self) -> Self {
        match (self, other) {
            (Self::TreeSafe, Self::TreeSafe) => Self::TreeSafe,
            (Self::TreeSafe | Self::NotTreeSafe, Self::NotTreeSafe)
            | (Self::NotTreeSafe, Self::TreeSafe) => Self::NotTreeSafe,
        }
    }

    const fn of_path(path: PathKind, holder: Holder<'_>) -> Self {
        match (path, holder.scope) {
            (PathKind::EveryEdgeCreates, RunLimitScope::CreatingRun) => Self::TreeSafe,
            (
                PathKind::EveryEdgeCreates | PathKind::SomeEdgeObserves,
                RunLimitScope::WholeLimit | RunLimitScope::InputField,
            )
            | (PathKind::SomeEdgeObserves, RunLimitScope::CreatingRun) => Self::NotTreeSafe,
        }
    }
}

/// The wait edges of the definitions and the limits that they hold.
struct WaitGraph<'a> {
    waits: BTreeMap<Definition, Vec<(Definition, WaitEdgeKind)>>,
    holders: BTreeMap<Definition, Holder<'a>>,
}

impl<'a> WaitGraph<'a> {
    /// Pure. A target that no definition lists reaches nothing; the rule
    /// about listed names reports it.
    fn of(defs: &'a DeclaredDefinitions) -> Self {
        let mut versions_of: BTreeMap<&str, Vec<Definition>> = BTreeMap::new();
        for version in &defs.workflow_versions {
            versions_of
                .entry(version.workflow_name.as_str())
                .or_default()
                .push(Definition::Version(
                    version.workflow_name.clone(),
                    version.version.clone(),
                ));
        }
        let mut holders = BTreeMap::new();
        for task in &defs.tasks {
            if let Some(binding) = task.run_limit() {
                holders.insert(
                    Definition::Task(task.name.clone()),
                    Holder {
                        limit: binding.limit_name.as_str(),
                        scope: binding.scope,
                    },
                );
            }
        }
        let mut waits = BTreeMap::new();
        for version in &defs.workflow_versions {
            let this = Definition::Version(version.workflow_name.clone(), version.version.clone());
            if let Some(binding) = &version.run_limit {
                holders.insert(
                    this.clone(),
                    Holder {
                        limit: binding.limit_name.as_str(),
                        scope: binding.scope,
                    },
                );
            }
            let mut targets = Vec::new();
            for edge in version.wait_edges() {
                match &edge.target {
                    WaitTarget::Task(name) => {
                        targets.push((Definition::Task(name.clone()), edge.edge_kind));
                    }
                    WaitTarget::Workflow(name) => {
                        for target in versions_of.get(name.as_str()).into_iter().flatten() {
                            targets.push((target.clone(), edge.edge_kind));
                        }
                    }
                }
            }
            waits.insert(this, targets);
        }
        Self { waits, holders }
    }

    /// The (definition, path kind) pairs that a run of `start` can come to
    /// wait for. Bounded by two per definition.
    fn reached_from(&self, start: &Definition) -> BTreeSet<(Definition, PathKind)> {
        let mut reached: BTreeSet<(Definition, PathKind)> = BTreeSet::new();
        let mut open: Vec<(Definition, PathKind)> = self
            .waits
            .get(start)
            .into_iter()
            .flatten()
            .map(|(target, edge)| (target.clone(), PathKind::of_edge(*edge)))
            .collect();
        while let Some(state) = open.pop() {
            if !reached.insert(state.clone()) {
                continue;
            }
            for (target, edge) in self.waits.get(&state.0).into_iter().flatten() {
                open.push((target.clone(), state.1.after(*edge)));
            }
        }
        reached
    }

    /// The edge from each limit to each limit that a run holding it can wait
    /// for, with its safety.
    fn limit_edges(&self) -> BTreeMap<(&'a str, &'a str), LimitEdgeSafety> {
        let mut edges: BTreeMap<(&'a str, &'a str), LimitEdgeSafety> = BTreeMap::new();
        for start in self.waits.keys() {
            let Some(from) = self.holders.get(start) else {
                continue;
            };
            for (target, path) in self.reached_from(start) {
                let Some(to) = self.holders.get(&target) else {
                    continue;
                };
                let safety = LimitEdgeSafety::of_path(path, *to);
                edges
                    .entry((from.limit, to.limit))
                    .and_modify(|stored| *stored = stored.both(safety))
                    .or_insert(safety);
            }
        }
        edges
    }
}

/// Whether `to` is `from` or follows from it over `edges`. Bounded by the
/// number of limits.
fn leads_to(edges: &BTreeSet<(&str, &str)>, from: &str, to: &str) -> bool {
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    let mut open: Vec<&str> = vec![from];
    while let Some(node) = open.pop() {
        if node == to {
            return true;
        }
        if !seen.insert(node) {
            continue;
        }
        for (_, next) in edges.range((node, "")..).take_while(|(a, _)| *a == node) {
            open.push(next);
        }
    }
    false
}

/// The tree-unsafe limit edges that close a cycle: (limit that is held, limit that is waited for). Pure.
pub(crate) fn closing_limit_edges(defs: &DeclaredDefinitions) -> BTreeSet<(String, String)> {
    let limit_edges = WaitGraph::of(defs).limit_edges();
    let all_edges: BTreeSet<(&str, &str)> = limit_edges.keys().copied().collect();
    limit_edges
        .iter()
        .filter(|((from, to), safety)| match safety {
            LimitEdgeSafety::TreeSafe => false,
            LimitEdgeSafety::NotTreeSafe => leads_to(&all_edges, to, from),
        })
        .map(|((from, to), _)| ((*from).to_owned(), (*to).to_owned()))
        .collect()
}

/// `RUN_LIMIT_WAIT_CYCLE`: one problem for each limit that is held on a tree-unsafe edge that closes a cycle; its
/// detail names the limits that its runs wait for. Pure.
pub(crate) fn run_limit_wait_cycle_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    let mut waited_for: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (from, to) in closing_limit_edges(defs) {
        waited_for.entry(from).or_default().push(to);
    }
    for (from, to) in waited_for {
        let site = defs
            .run_limit(&from)
            .map_or(&defs.site, |limit| &limit.site);
        found.add(
            CheckProblemCode::RunLimitWaitCycle,
            &format!("run limit {from}"),
            &format!(
                "a run that holds it waits for a run that holds {}, which leads back to it",
                to.join(", ")
            ),
            site.location(),
        );
    }
}
