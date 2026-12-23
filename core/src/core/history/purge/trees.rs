//! The units of a workflow-family delete, and their packing into batches.
//!
//! A tree is the root workflow run, every workflow run with that root
//! (children, step hook runs, run hook runs), and the task runs that those
//! workflow runs own. A tree that fits the bounds of one transaction is one
//! unit with all its members. A larger tree is cut into chunks that delete
//! bottom-up: the workflow runs with the greatest depth first, the root
//! last, so a crash between two chunks leaves the root discoverable and the
//! next pass finishes the tree.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use uuid::Uuid;

/// One workflow run of a tree, with its depth below the root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WorkflowMember {
    pub(super) id: Uuid,
    pub(super) depth: i16,
}

/// One task run of a tree, with the workflow run that owns it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TaskMember {
    pub(super) id: Uuid,
    pub(super) owner: Uuid,
}

/// Every member of one tree, as one snapshot read them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TreeMembers {
    pub(super) root_id: Uuid,
    pub(super) workflow_runs: Vec<WorkflowMember>,
    pub(super) task_runs: Vec<TaskMember>,
}

/// The rows that one delete transaction removes for one tree: all of it, or
/// one chunk of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DeleteUnit {
    pub(super) root_id: Uuid,
    pub(super) workflow_run_ids: Vec<Uuid>,
    pub(super) task_run_ids: Vec<Uuid>,
    /// Whether the unit covers every member of the tree.
    pub(super) whole_tree: bool,
}

impl DeleteUnit {
    /// Whether the unit deletes the root workflow run of its tree.
    pub(super) fn deletes_root(&self) -> bool {
        self.workflow_run_ids.contains(&self.root_id)
    }
}

/// The bounds of one delete transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BatchLimits {
    pub(super) trees: NonZeroUsize,
    pub(super) workflow_runs: NonZeroUsize,
    pub(super) task_runs: NonZeroUsize,
}

impl TreeMembers {
    fn fits(&self, limits: BatchLimits) -> bool {
        self.workflow_runs.len() <= limits.workflow_runs.get()
            && self.task_runs.len() <= limits.task_runs.get()
    }

    fn as_whole_unit(&self) -> DeleteUnit {
        DeleteUnit {
            root_id: self.root_id,
            workflow_run_ids: self.workflow_runs.iter().map(|member| member.id).collect(),
            task_run_ids: self.task_runs.iter().map(|member| member.id).collect(),
            whole_tree: true,
        }
    }

    /// The chunks of a tree that does not fit one transaction, in delete
    /// order: workflow runs by depth, deepest first, then by id; the tasks of
    /// a chunk delete with it, or in task-only units before it when they
    /// exceed the bound. The last unit holds the root. Pure.
    fn as_chunks(&self, limits: BatchLimits) -> Vec<DeleteUnit> {
        let mut ordered: Vec<WorkflowMember> = self.workflow_runs.clone();
        ordered.sort_by(|left, right| {
            right
                .depth
                .cmp(&left.depth)
                .then_with(|| left.id.cmp(&right.id))
        });
        let mut tasks_of: BTreeMap<Uuid, Vec<Uuid>> = BTreeMap::new();
        for task in &self.task_runs {
            tasks_of.entry(task.owner).or_default().push(task.id);
        }

        let mut units = Vec::new();
        for chunk in ordered.chunks(limits.workflow_runs.get()) {
            let mut tasks: Vec<Uuid> = chunk
                .iter()
                .flat_map(|member| tasks_of.remove(&member.id).unwrap_or_default())
                .collect();
            while tasks.len() > limits.task_runs.get() {
                let rest = tasks.split_off(limits.task_runs.get());
                units.push(DeleteUnit {
                    root_id: self.root_id,
                    workflow_run_ids: Vec::new(),
                    task_run_ids: std::mem::replace(&mut tasks, rest),
                    whole_tree: false,
                });
            }
            units.push(DeleteUnit {
                root_id: self.root_id,
                workflow_run_ids: chunk.iter().map(|member| member.id).collect(),
                task_run_ids: tasks,
                whole_tree: false,
            });
        }
        units
    }
}

/// The bounds of half of `batch`, or `None` when `batch` holds one workflow run
/// and one task run at most. Pure.
pub(super) fn half_of_batch(batch: &[DeleteUnit]) -> Option<BatchLimits> {
    let trees = batch.len();
    let workflow_runs: usize = batch.iter().map(|unit| unit.workflow_run_ids.len()).sum();
    let task_runs: usize = batch.iter().map(|unit| unit.task_run_ids.len()).sum();
    if trees <= 1 && workflow_runs <= 1 && task_runs <= 1 {
        return None;
    }
    let half = |count: usize| NonZeroUsize::new(count / 2).unwrap_or(NonZeroUsize::MIN);
    Some(BatchLimits {
        trees: half(trees),
        workflow_runs: half(workflow_runs),
        task_runs: half(task_runs),
    })
}

/// Packs eligible trees into batches, in order. A tree that fits goes into
/// the current batch while the batch stays inside its bounds; a tree that
/// does not fit one transaction goes alone, chunk by chunk, each chunk in
/// its own batch. Pure.
pub(super) fn pack_batches(trees: &[TreeMembers], limits: BatchLimits) -> Vec<Vec<DeleteUnit>> {
    let mut batches: Vec<Vec<DeleteUnit>> = Vec::new();
    let mut current: Vec<DeleteUnit> = Vec::new();
    let mut workflow_runs = 0_usize;
    let mut task_runs = 0_usize;

    for tree in trees {
        if !tree.fits(limits) {
            if !current.is_empty() {
                batches.push(std::mem::take(&mut current));
                workflow_runs = 0;
                task_runs = 0;
            }
            batches.extend(tree.as_chunks(limits).into_iter().map(|unit| vec![unit]));
            continue;
        }
        let over_bounds = current.len() >= limits.trees.get()
            || workflow_runs + tree.workflow_runs.len() > limits.workflow_runs.get()
            || task_runs + tree.task_runs.len() > limits.task_runs.get();
        if over_bounds && !current.is_empty() {
            batches.push(std::mem::take(&mut current));
            workflow_runs = 0;
            task_runs = 0;
        }
        workflow_runs += tree.workflow_runs.len();
        task_runs += tree.task_runs.len();
        current.push(tree.as_whole_unit());
    }
    if !current.is_empty() {
        batches.push(current);
    }
    batches
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits(trees: usize, workflow_runs: usize, task_runs: usize) -> BatchLimits {
        BatchLimits {
            trees: NonZeroUsize::new(trees).expect("positive"),
            workflow_runs: NonZeroUsize::new(workflow_runs).expect("positive"),
            task_runs: NonZeroUsize::new(task_runs).expect("positive"),
        }
    }

    fn tree(workflow_runs: usize, task_runs: usize) -> TreeMembers {
        let root_id = Uuid::new_v4();
        let mut members = vec![WorkflowMember {
            id: root_id,
            depth: 0,
        }];
        for index in 1..workflow_runs {
            members.push(WorkflowMember {
                id: Uuid::new_v4(),
                depth: i16::try_from(index % 3 + 1).expect("small depth"),
            });
        }
        let tasks = (0..task_runs)
            .map(|index| TaskMember {
                id: Uuid::new_v4(),
                owner: members[index % members.len()].id,
            })
            .collect();
        TreeMembers {
            root_id,
            workflow_runs: members,
            task_runs: tasks,
        }
    }

    #[test]
    fn trees_that_fit_share_a_batch_until_a_bound_is_reached() {
        let trees: Vec<TreeMembers> = (0..5).map(|_| tree(2, 3)).collect();
        let batches = pack_batches(&trees, limits(2, 100, 100));
        let sizes: Vec<usize> = batches.iter().map(Vec::len).collect();
        assert_eq!(sizes, vec![2, 2, 1]);
        assert!(batches.iter().flatten().all(|unit| unit.whole_tree));

        let by_workflow_runs = pack_batches(&trees, limits(64, 5, 100));
        let sizes: Vec<usize> = by_workflow_runs.iter().map(Vec::len).collect();
        assert_eq!(sizes, vec![2, 2, 1]);

        let by_task_runs = pack_batches(&trees, limits(64, 100, 7));
        let sizes: Vec<usize> = by_task_runs.iter().map(Vec::len).collect();
        assert_eq!(sizes, vec![2, 2, 1]);
    }

    #[test]
    fn a_tree_over_a_bound_is_cut_bottom_up_and_its_root_is_deleted_last() {
        let big = tree(7, 11);
        let batches = pack_batches(std::slice::from_ref(&big), limits(64, 3, 4));
        assert!(batches.iter().all(|batch| batch.len() == 1));
        let units: Vec<&DeleteUnit> = batches.iter().flatten().collect();
        assert!(units.iter().all(|unit| !unit.whole_tree));

        let last = units.last().expect("a last unit");
        assert!(last.deletes_root());
        assert_eq!(units.iter().filter(|unit| unit.deletes_root()).count(), 1);

        let mut workflow_runs: Vec<Uuid> = units
            .iter()
            .flat_map(|unit| unit.workflow_run_ids.iter().copied())
            .collect();
        let mut task_runs: Vec<Uuid> = units
            .iter()
            .flat_map(|unit| unit.task_run_ids.iter().copied())
            .collect();
        workflow_runs.sort_unstable();
        task_runs.sort_unstable();
        let mut want_workflow_runs: Vec<Uuid> = big.workflow_runs.iter().map(|m| m.id).collect();
        let mut want_task_runs: Vec<Uuid> = big.task_runs.iter().map(|m| m.id).collect();
        want_workflow_runs.sort_unstable();
        want_task_runs.sort_unstable();
        assert_eq!(workflow_runs, want_workflow_runs);
        assert_eq!(task_runs, want_task_runs);

        for unit in &units {
            assert!(unit.workflow_run_ids.len() <= 3);
            assert!(unit.task_run_ids.len() <= 4);
        }
    }

    /// Each half is smaller than its batch, so repeated halves of any batch end
    /// at units of one workflow run and one task run.
    #[test]
    fn repeated_halves_of_a_batch_end_at_one_run() {
        let trees = vec![tree(3, 9), tree(1, 0)];
        let mut bounds = limits(64, 256, 2_048);
        for _halving in 0..12 {
            let batches = pack_batches(&trees, bounds);
            let first = batches.first().expect("a batch");
            match half_of_batch(first) {
                Some(half) => bounds = half,
                None => {
                    assert_eq!(first.len(), 1);
                    assert!(first[0].workflow_run_ids.len() <= 1);
                    assert!(first[0].task_run_ids.len() <= 1);
                    return;
                }
            }
        }
        panic!("the batch did not shrink to one run: {bounds:?}");
    }

    #[test]
    fn an_oversize_tree_closes_the_batch_before_it_and_starts_a_new_one_after_it() {
        let trees = vec![tree(1, 1), tree(9, 1), tree(1, 1)];
        let batches = pack_batches(&trees, limits(64, 4, 100));
        assert!(batches
            .first()
            .is_some_and(|batch| batch.len() == 1 && batch[0].whole_tree));
        assert!(batches
            .last()
            .is_some_and(|batch| batch.len() == 1 && batch[0].whole_tree));
        assert!(batches.len() >= 4);
    }
}
