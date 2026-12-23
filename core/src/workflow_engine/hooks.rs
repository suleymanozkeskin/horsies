//! End hooks: when a subject ends, start one run of each of its hooks' targets
//! with that end as the run's input.
//!
//! A subject is a workflow run (run hooks, from its version's list) or a step
//! that has work (step hooks: a durable task or child step from its step row,
//! a graph node from its shape). A hook target is a queued task with its
//! written deadline, or a workflow version. Each start writes a run that is
//! outside its subject's lifecycle: no lock of the subject run, no state check
//! of it, no inbox item and no wake.
//!
//! - [`start::start_hooks_of_ends_in`]: the writes of the hooks of every end
//!   that a transaction writes, with set statements.
//! - [`run_end::end_workflow_run_in`]: the end of a run with its run hooks.
//! - [`steps::StepHookPlan`]: the step hooks of the steps that a transaction
//!   may end, read before its first in-flight write so it can take their limit
//!   key locks in order.
//! - [`read::read_end_hooks`]: the runs that a subject's hooks started.
//! - [`resolve::resolve_end_hook_input_in`]: the subject's end that a hook
//!   run's stored reference names (a subject that is itself a hook run with
//!   its own input resolved the same way).
//! - [`end_cause`]: why that end happened, from the run's ending event or the
//!   step's task run end.
//! - [`input_text::end_hook_input_text`]: the input text that a host receives
//!   for a hook run, built from that end.
//! - [`cycle::find_end_hook_cycle`]: a cycle of hook edges among definitions.
//! - [`target_ids::resolve_end_hook_targets`]: the ids of the targets that a
//!   step declares, with the rows of new targets written on first use.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

#[cfg(test)]
mod broken_row_tests;
pub mod cycle;
pub mod end_cause;
#[cfg(test)]
mod end_cause_tests;
#[cfg(test)]
mod end_cause_text_tests;
#[cfg(test)]
mod end_promise_tests;
mod events;
#[cfg(test)]
mod host_input_tests;
pub(crate) mod ids;
pub mod input_text;
#[cfg(test)]
mod input_text_tests;
pub mod model;
pub(crate) mod outcomes;
#[cfg(test)]
mod outcomes_tests;
#[cfg(test)]
mod pure_tests;
pub mod read;
pub mod reference;
#[cfg(test)]
mod refused_start_input_tests;
#[cfg(test)]
mod refused_start_tests;
pub mod refused_step;
pub mod resolve;
#[cfg(test)]
pub(crate) mod run_by_id_tests;
pub(crate) mod run_end;
#[cfg(test)]
mod set_start_tests;
pub(crate) mod start;
pub(crate) mod steps;
pub mod target_ids;
pub(crate) mod targets;
#[cfg(test)]
mod tests;

pub use cycle::{find_end_hook_cycle, EndHookCycle, HookGraphEdge, HookGraphEdgeKind};
pub use end_cause::{FailCommandIssuer, ResolvedEndCause, ResolvedStepEndCause};
pub use input_text::{
    end_hook_input_text, EndHookInputTextError, EndHookInputValue, END_HOOK_INPUT_TEXT_VERSION,
};
pub use model::{
    DeclaredEndHooks, EndHookList, EndHookListError, HookIndex, HookNotStartedCause, HookOwnerRun,
    HookRun, HookStart, HookStartReport, HookSubject, HookTargetId,
};
pub use read::{read_end_hooks, EndHooksRead, EndHooksReadError, EndHooksSubject};
pub use reference::{EndHookReference, EndHookReferenceError, END_HOOK_REFERENCE_FORMAT};
pub use refused_step::{
    RefusedStepEnd, RefusedStepEndError, RefusedStepInput, REFUSED_STEP_END_FORMAT,
};
pub use resolve::{
    resolve_end_hook_input, ResolveEndHookInputError, ResolvedEndHookInput, ResolvedEndRequest,
    ResolvedRunEnd, ResolvedRunInput, ResolvedStepEnd, ResolvedStepOutcome, ResolvedStepState,
    ResolvedStepWork, HOOK_SUBJECT_CHAIN_MAXIMUM,
};
pub use target_ids::{
    EndHookDeclarationRefusal, HookTargetCache, HookTargetMaximumReached,
    HOOK_TARGET_CACHE_ENTRIES, HOOK_TARGET_ROWS_MAXIMUM,
};
