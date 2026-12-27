//! The engine-made ids of hook runs.
//!
//! A hook run's id is a version 8 id made from the tagged value of the hook
//! (the run kind, the owner run, the step number or none, the hook index),
//! with the birth time of the owner's tree root as its time part. So every
//! hook run is in its tree's id range, and a repeated end makes the same id.

use uuid::Uuid;

use crate::core::history::identity::uuid7::{try_mint_engine_v8_id, uuid_time_birth_at};
use crate::workflow_engine::hooks::model::{HookIndex, HookOwnerRun, HookSubject};

const STEP_HOOK_TASK_RUN_DOMAIN: &[u8] = b"perennial:0.9:step_end_hook_task_run";
const RUN_HOOK_TASK_RUN_DOMAIN: &[u8] = b"perennial:0.9:run_end_hook_task_run";
const HOOK_WORKFLOW_RUN_DOMAIN: &[u8] = b"perennial:0.9:end_hook_workflow_run";

/// The stored step part of a workflow hook id: a run end has no step.
const NO_STEP_PART: [u8; 1] = [0];

/// The id of the hook task run of `index` on `subject` of `owner`.
pub(crate) fn hook_task_run_id(
    owner: &HookOwnerRun,
    subject: HookSubject,
    index: HookIndex,
) -> Uuid {
    let run = owner.run.workflow_run_id;
    let index_bytes = index.get().to_be_bytes();
    match subject {
        HookSubject::StepEnd { step_seq } => {
            let step_bytes = step_seq.to_be_bytes();
            mint(
                owner,
                STEP_HOOK_TASK_RUN_DOMAIN,
                &[run.as_bytes(), &step_bytes, &index_bytes],
            )
        }
        HookSubject::RunEnd => mint(
            owner,
            RUN_HOOK_TASK_RUN_DOMAIN,
            &[run.as_bytes(), &index_bytes],
        ),
    }
}

/// The id of the hook workflow run of `index` on `subject` of `owner`.
pub(crate) fn hook_workflow_run_id(
    owner: &HookOwnerRun,
    subject: HookSubject,
    index: HookIndex,
) -> Uuid {
    let run = owner.run.workflow_run_id;
    let index_bytes = index.get().to_be_bytes();
    match subject {
        HookSubject::StepEnd { step_seq } => {
            let mut step_part = vec![1_u8];
            step_part.extend_from_slice(&step_seq.to_be_bytes());
            mint(
                owner,
                HOOK_WORKFLOW_RUN_DOMAIN,
                &[run.as_bytes(), &step_part, &index_bytes],
            )
        }
        HookSubject::RunEnd => mint(
            owner,
            HOOK_WORKFLOW_RUN_DOMAIN,
            &[run.as_bytes(), &NO_STEP_PART, &index_bytes],
        ),
    }
}

/// The engine-made id under the owner's tree root. A root id is a client id
/// (version 7) or an engine-made id (version 8), both with a birth time in the
/// range of an id, so the id is always made.
fn mint(owner: &HookOwnerRun, domain: &[u8], parts: &[&[u8]]) -> Uuid {
    let root = owner.root_workflow_run_id;
    let Some(birth) = uuid_time_birth_at(root) else {
        panic!("end hook id: the root workflow run id {root} has no birth time");
    };
    try_mint_engine_v8_id(birth.timestamp_millis(), domain, parts).unwrap_or_else(|cause| {
        panic!(
            "end hook id: cannot make the id under root {root} for run {}: {cause}",
            owner.run.workflow_run_id
        )
    })
}
