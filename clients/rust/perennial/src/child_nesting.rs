//! The nesting walk of `CHILD_NESTING_CANNOT_END`: a graph whose check input starts child graphs with no wait and no
//! bound input, down a chain that comes back to a graph with the same input, or that is deeper than a run can nest.

use std::collections::BTreeMap;
use std::sync::Arc;

use perennial_core::check::CHILD_NESTING_WALK_DEPTH_MAXIMUM;
use perennial_core::host::{GraphBlueprint, GraphNodeKind, GraphNodeSpec, WorkflowVersionNumber};

use crate::compile::{check_input_context, code_version};
use crate::graph_build::plain_json_of_static_input;
use crate::registry::{CallSpecs, Registry, WorkflowKindEntry};

/// A workflow run to follow: the workflow version and its input as plain JSON.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct NestedRun {
    pub(crate) workflow_name: String,
    pub(crate) version: WorkflowVersionNumber,
    pub(crate) input_json: Vec<u8>,
}

/// The result of one walk.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NestingWalk {
    /// Every chain below the run ends. `levels`: how many child starts the longest one has.
    Ends { levels: u32 },
    /// A chain does not end inside the depth that a run can reach. `at`: the run that is on its own chain already, or
    /// the first start below that depth.
    CannotEnd { at: NestedRun },
}

/// What one walk knows so far.
struct Walk<'a> {
    /// What the builder of a run starts at once as child workflows.
    child_starts_of: &'a dyn Fn(&NestedRun) -> Vec<NestedRun>,
    on_chain: Vec<NestedRun>,
    /// The levels below each run whose chains all end.
    levels_below: BTreeMap<NestedRun, u32>,
}

impl Walk<'_> {
    /// Follows the child starts of `run`, which is `depth` levels below the first run of the walk.
    fn follow(&mut self, run: &NestedRun, depth: u32) -> NestingWalk {
        self.on_chain.push(run.clone());
        let mut levels = 0;
        for child in (self.child_starts_of)(run) {
            if depth == 0 && child == *run {
                continue;
            }
            if self.on_chain.contains(&child) || depth + 1 > CHILD_NESTING_WALK_DEPTH_MAXIMUM {
                return NestingWalk::CannotEnd { at: child };
            }
            // A run that ended on a shorter chain is followed again when this chain is too long for it: the walk then
            // finds the start that is too deep.
            let ended_below = self
                .levels_below
                .get(&child)
                .copied()
                .filter(|below| depth + 1 + *below <= CHILD_NESTING_WALK_DEPTH_MAXIMUM);
            let walked = match ended_below {
                Some(below) => NestingWalk::Ends { levels: below },
                None => self.follow(&child, depth + 1),
            };
            match walked {
                NestingWalk::Ends { levels: below } => levels = levels.max(below + 1),
                NestingWalk::CannotEnd { at } => return NestingWalk::CannotEnd { at },
            }
        }
        let _this_run = self.on_chain.pop();
        let _followed_before = self.levels_below.insert(run.clone(), levels);
        NestingWalk::Ends { levels }
    }
}

/// Follows the child starts of `first`. A start of `first` by `first` itself is not reported: the core answers
/// `GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR` for it.
///
/// Effects: calls `child_starts_of`, one time for each run, however many chains reach it, and once more for the runs of
/// a chain that is too deep. Bounded by `CHILD_NESTING_WALK_DEPTH_MAXIMUM`.
fn walk_child_nesting(
    first: &NestedRun,
    child_starts_of: &dyn Fn(&NestedRun) -> Vec<NestedRun>,
) -> NestingWalk {
    Walk {
        child_starts_of,
        on_chain: Vec::new(),
        levels_below: BTreeMap::new(),
    }
    .follow(first, 0)
}

/// The run that `node` starts at once: a child node with no `waits_for`, no bound input and a static input. Pure.
fn child_run_of(node: &GraphNodeSpec) -> Option<NestedRun> {
    let GraphNodeKind::ChildWorkflow(child) = &node.kind else {
        return None;
    };
    if node.waits_for.is_some() || !child.input_bindings.is_empty() {
        return None;
    }
    Some(NestedRun {
        workflow_name: child.workflow_name.clone(),
        version: WorkflowVersionNumber::new(child.version?).ok()?,
        input_json: plain_json_of_static_input(child.static_input.as_deref()?)?,
    })
}

/// The child workflows that the builder of `run` starts at once. Empty for a run that is no graph of `registry`, and for
/// a builder that fails: the check of that graph reports the failure. Effects: runs the builder.
fn child_runs_of(run: &NestedRun, registry: &Registry, specs: &Arc<CallSpecs>) -> Vec<NestedRun> {
    let entry = registry.workflows.iter().find(|entry| {
        entry.name == run.workflow_name && code_version(entry.version) == Some(run.version)
    });
    let Some(WorkflowKindEntry::Graph { build_check, .. }) = entry.map(|entry| &entry.kind) else {
        return Vec::new();
    };
    let ctx = check_input_context(&run.workflow_name, run.version, &run.input_json);
    match build_check(specs, &ctx) {
        Ok(built) => built
            .blueprint
            .nodes
            .iter()
            .filter_map(child_run_of)
            .collect(),
        Err(_stopped) => Vec::new(),
    }
}

/// Walks the child starts of the run `checked` of a check input, whose builder made `blueprint`. Effects: runs the
/// builders of the child graphs.
pub(crate) fn nesting_of_check_input(
    checked: &NestedRun,
    blueprint: &GraphBlueprint,
    registry: &Registry,
    specs: &Arc<CallSpecs>,
) -> NestingWalk {
    walk_child_nesting(checked, &|run| {
        if run == checked {
            blueprint.nodes.iter().filter_map(child_run_of).collect()
        } else {
            child_runs_of(run, registry, specs)
        }
    })
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    fn run(name: &str) -> NestedRun {
        NestedRun {
            workflow_name: name.to_owned(),
            version: WorkflowVersionNumber::new(1).expect("a version"),
            input_json: b"{}".to_vec(),
        }
    }

    /// The starts of each run of a program: a run with no entry starts none.
    type Starts = BTreeMap<String, Vec<String>>;

    /// A chain `g0`, `g1`, .. of `levels` child starts; each run starts the next one `width` times.
    fn chain(levels: u32, width: usize) -> Starts {
        (0..levels)
            .map(|level| (format!("g{level}"), vec![format!("g{}", level + 1); width]))
            .collect()
    }

    /// The walk from `first`, and the runs whose starts it asked for.
    fn walk(starts: &Starts, first: &str) -> (NestingWalk, Vec<String>) {
        let asked = RefCell::new(Vec::new());
        let walked = walk_child_nesting(&run(first), &|of| {
            asked.borrow_mut().push(of.workflow_name.clone());
            starts
                .get(&of.workflow_name)
                .map(|children| children.iter().map(|child| run(child)).collect())
                .unwrap_or_default()
        });
        (walked, asked.into_inner())
    }

    #[test]
    fn a_chain_as_deep_as_a_run_can_nest_ends() {
        let (walked, _asked) = walk(&chain(CHILD_NESTING_WALK_DEPTH_MAXIMUM, 1), "g0");
        assert_eq!(
            walked,
            NestingWalk::Ends {
                levels: CHILD_NESTING_WALK_DEPTH_MAXIMUM
            }
        );
    }

    #[test]
    fn a_chain_one_level_deeper_names_its_first_start_below_the_depth() {
        let levels = CHILD_NESTING_WALK_DEPTH_MAXIMUM + 1;
        let (walked, _asked) = walk(&chain(levels, 1), "g0");
        assert_eq!(
            walked,
            NestingWalk::CannotEnd {
                at: run(&format!("g{levels}"))
            }
        );
    }

    #[test]
    fn a_run_that_comes_back_on_its_own_chain_is_named() {
        let starts = Starts::from([
            ("a".to_owned(), vec!["b".to_owned()]),
            ("b".to_owned(), vec!["c".to_owned()]),
            ("c".to_owned(), vec!["b".to_owned()]),
        ]);
        let (walked, _asked) = walk(&starts, "a");
        assert_eq!(walked, NestingWalk::CannotEnd { at: run("b") });
    }

    #[test]
    fn a_first_run_that_starts_itself_is_not_named_because_the_core_reports_it() {
        let starts = Starts::from([("a".to_owned(), vec!["a".to_owned(), "b".to_owned()])]);
        let (walked, _asked) = walk(&starts, "a");
        assert_eq!(walked, NestingWalk::Ends { levels: 1 });
    }

    #[test]
    fn a_run_below_the_first_one_that_starts_itself_is_named() {
        let starts = Starts::from([
            ("a".to_owned(), vec!["b".to_owned()]),
            ("b".to_owned(), vec!["b".to_owned()]),
        ]);
        let (walked, _asked) = walk(&starts, "a");
        assert_eq!(walked, NestingWalk::CannotEnd { at: run("b") });
    }

    #[test]
    fn a_run_is_asked_one_time_when_each_level_starts_the_next_one_two_times() {
        let (walked, asked) = walk(&chain(12, 2), "g0");
        assert_eq!(walked, NestingWalk::Ends { levels: 12 });
        let each_level_once: Vec<String> = (0..=12).map(|level| format!("g{level}")).collect();
        assert_eq!(asked, each_level_once);
    }

    #[test]
    fn a_start_that_is_too_deep_on_a_long_way_is_named_when_a_short_way_reached_it_first() {
        let deepest = format!("g{}", CHILD_NESTING_WALK_DEPTH_MAXIMUM - 1);
        let mut starts = chain(CHILD_NESTING_WALK_DEPTH_MAXIMUM - 1, 1);
        let _chain_only =
            starts.insert("g0".to_owned(), vec!["shared".to_owned(), "g1".to_owned()]);
        let _no_start = starts.insert(deepest, vec!["shared".to_owned()]);
        let _no_start = starts.insert("shared".to_owned(), vec!["last".to_owned()]);
        let (walked, _asked) = walk(&starts, "g0");
        assert_eq!(walked, NestingWalk::CannotEnd { at: run("last") });
    }
}
