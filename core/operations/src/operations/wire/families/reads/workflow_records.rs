//! The records of a workflow run on the wire: the run, its live wake-up, its
//! failure, its steps and the events of its history.
//!
//! The state of a workflow run crosses as its public state
//! ([`PublicWorkflowRunState`]): each record writes the fields of its public
//! record one for one, and reads them back. The stored records hold more: the
//! registry row ids (`workflow_version_id`, `shape_id`, `pending_version_id`,
//! `run_limit_id`, `route_id`, `error_code_id`), the retention class id, the
//! digests (`limit_key_digest`, `request_digest`, `key_digest`), the
//! transaction id of the end (`ended_xact_id`), the fences of a wake-up
//! (`wake_up_state`, `wake_up_generation`, `wake_up_placement`,
//! `claim_generation`), the place in the wait line of a run limit
//! (`limit_wait_seq`), the next rank of an ended step (`next_ended_rank`) and
//! the trace carrier. The public records do not have them. The steps and
//! their outcomes write and read the same way.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::core::declarations::WorkflowForm;

use crate::operations::reads::definition::WorkflowOfRun;

use perennial_core_model::wire_answer_rw;

use perennial_core_model::wire::code::Code;
use perennial_core_store::broker::wire_forms::reads_codes::{small_of, smallint, StoredSmallint};
use perennial_core_store::broker::wire_forms::reads_task_records::{text, DefinitionNameText};

wire_answer_rw!(WorkflowOfRun {
    workflow_name: DefinitionNameText = |found| text(&found.workflow_name),
    version: StoredSmallint = |found| smallint(found.version),
    form: Code<WorkflowForm> = |found| Code(found.form),
} reads WorkflowOfRun {
    workflow_name: workflow_name.0,
    version: small_of(version),
    form: form.0,
});
