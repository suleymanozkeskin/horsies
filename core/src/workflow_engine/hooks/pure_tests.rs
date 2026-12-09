//! Tests of the hook values with no database: lists, indexes, references,
//! ids and the hook graph check.

use uuid::Uuid;

use super::cycle::{find_end_hook_cycle, HookGraphEdge, HookGraphEdgeKind};
use super::ids::{hook_task_run_id, hook_workflow_run_id};
use super::model::{
    DeclaredEndHooks, EndHookList, EndHookListError, HookIndex, HookOwnerRun, HookSubject,
    HookTargetId,
};
use super::reference::{EndHookReference, EndHookReferenceError};
use super::targets::HookTargetLimit;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::core::history::identity::keys::{creating_run_limit_key_digest, whole_limit_key_digest};
use crate::core::history::identity::uuid7::{mint_workflow_id, uuid_time_birth_at};

fn ids(values: &[i32]) -> Vec<HookTargetId> {
    values
        .iter()
        .map(|value| HookTargetId::new(*value).expect("positive id"))
        .collect()
}

fn owner(root: Uuid, run: Uuid) -> HookOwnerRun {
    HookOwnerRun {
        run: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: 3,
        },
        root_workflow_run_id: root,
        depth: 1,
        wake_up_priority: 50,
    }
}

#[test]
fn a_hook_list_takes_one_to_eight_targets_and_an_empty_declaration_is_no_hooks() {
    assert_eq!(
        EndHookList::new(Vec::new()),
        Err(EndHookListError::EmptyList)
    );
    assert!(EndHookList::new(ids(&[1, 2, 3, 4, 5, 6, 7, 8])).is_ok());
    assert_eq!(
        EndHookList::new(ids(&[1, 2, 3, 4, 5, 6, 7, 8, 9])),
        Err(EndHookListError::TooManyHooks { count: 9 })
    );
    assert_eq!(
        DeclaredEndHooks::from_targets(Vec::new()),
        Ok(DeclaredEndHooks::NoHooks)
    );
    assert_eq!(
        DeclaredEndHooks::from_stored(None),
        Ok(DeclaredEndHooks::NoHooks)
    );
    assert_eq!(
        HookTargetId::new(0),
        Err(EndHookListError::TargetIdNotPositive { id: 0 })
    );
}

#[test]
fn a_hook_list_gives_each_place_its_one_based_index_and_keeps_a_repeated_target() {
    let list = EndHookList::new(ids(&[7, 7, 9])).expect("list");
    let indexed = list.indexed().expect("indexes");
    let indexes: Vec<i16> = indexed.iter().map(|(index, _)| index.get()).collect();
    assert_eq!(indexes, vec![1, 2, 3]);
    assert_eq!(list.stored_ids(), vec![7, 7, 9]);
    assert!(HookIndex::from_stored(0).is_err());
    assert!(HookIndex::from_stored(9).is_err());
    assert_eq!(HookIndex::from_stored(8).map(HookIndex::get), Ok(8));
}

#[test]
fn a_reference_round_trips_for_a_run_end_and_a_step_end_and_refuses_other_bytes() {
    let run = WorkflowRunLocation {
        workflow_run_id: mint_workflow_id().expect("id"),
        retention_class_id: 12,
    };
    for subject in [HookSubject::RunEnd, HookSubject::StepEnd { step_seq: 41 }] {
        let reference = EndHookReference {
            owner: run,
            subject,
        };
        let bytes = reference.encode();
        assert_eq!(EndHookReference::decode(&bytes), Ok(reference));
    }
    let step = EndHookReference {
        owner: run,
        subject: HookSubject::StepEnd { step_seq: 1 },
    }
    .encode();
    let mut wrong_format = step.clone();
    wrong_format[0] = 1;
    assert_eq!(
        EndHookReference::decode(&wrong_format),
        Err(EndHookReferenceError::UnknownFormat { found: 1 })
    );
    let mut wrong_kind = step.clone();
    wrong_kind[1] = 1;
    assert_eq!(
        EndHookReference::decode(&wrong_kind),
        Err(EndHookReferenceError::KindLengthMismatch {
            kind: 1,
            length: 24
        })
    );
    assert_eq!(
        EndHookReference::decode(&step[..5]),
        Err(EndHookReferenceError::WrongLength { length: 5 })
    );
}

#[test]
fn hook_run_ids_repeat_for_the_same_hook_differ_per_hook_and_carry_the_root_birth_time() {
    let root = mint_workflow_id().expect("root");
    let run = mint_workflow_id().expect("run");
    let owner = owner(root, run);
    let first = HookIndex::from_stored(1).expect("index");
    let second = HookIndex::from_stored(2).expect("index");
    let step = HookSubject::StepEnd { step_seq: 3 };
    let a = hook_task_run_id(&owner, step, first).expect("id");
    assert_eq!(a, hook_task_run_id(&owner, step, first).expect("id"));
    let others = [
        hook_task_run_id(&owner, step, second).expect("id"),
        hook_task_run_id(&owner, HookSubject::RunEnd, first).expect("id"),
        hook_task_run_id(&owner, HookSubject::StepEnd { step_seq: 4 }, first).expect("id"),
        hook_workflow_run_id(&owner, step, first).expect("id"),
        hook_workflow_run_id(&owner, HookSubject::RunEnd, first).expect("id"),
    ];
    for other in others {
        assert_ne!(a, other);
    }
    assert_eq!(uuid_time_birth_at(a), uuid_time_birth_at(root));
}

#[test]
fn a_limited_target_takes_the_whole_limit_key_or_the_key_of_its_owner_run() {
    let run = mint_workflow_id().expect("run");
    let whole = HookTargetLimit::WholeLimit {
        run_limit_id: 4,
        key_digest: whole_limit_key_digest("billing"),
    };
    assert_eq!(whole.key(run), Some((4, whole_limit_key_digest("billing"))));
    let per_run = HookTargetLimit::PerCreatingRun { run_limit_id: 5 };
    assert_eq!(
        per_run.key(run),
        Some((5, creating_run_limit_key_digest(run)))
    );
    assert_eq!(HookTargetLimit::Unlimited.key(run), None);
}

fn edge(from: &str, to: &str, kind: HookGraphEdgeKind) -> HookGraphEdge {
    HookGraphEdge {
        from: from.to_owned(),
        to: to.to_owned(),
        kind,
    }
}

#[test]
fn the_hook_graph_check_finds_a_cycle_through_a_hook_edge_and_ignores_child_only_cycles() {
    let hook = HookGraphEdgeKind::Hook;
    let child = HookGraphEdgeKind::Child;
    let through_child = [
        edge("a", "b", hook),
        edge("b", "c", child),
        edge("c", "a", child),
    ];
    let found = find_end_hook_cycle(&through_child).expect("cycle");
    assert_eq!(found.workflows, vec!["a", "b", "c"]);
    let self_hook = [edge("a", "a", hook)];
    assert_eq!(
        find_end_hook_cycle(&self_hook).map(|cycle| cycle.workflows),
        Some(vec!["a".to_owned()])
    );
    let children_only = [edge("a", "b", child), edge("b", "a", child)];
    assert_eq!(find_end_hook_cycle(&children_only), None);
    let chain = [edge("a", "b", hook), edge("b", "c", hook)];
    assert_eq!(find_end_hook_cycle(&chain), None);
}
