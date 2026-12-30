//! Tests of the operations that use this layer.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

#[cfg(test)]
pub(crate) mod caller_clock;
#[cfg(test)]
pub(crate) mod caller_signals_held;
#[cfg(test)]
pub(crate) mod caller_signals_signal_or_start;
#[cfg(test)]
pub(crate) mod commands_run_commands;
#[cfg(test)]
pub(crate) mod history_of_a_run;
#[cfg(test)]
pub(crate) mod public_state_answers;
#[cfg(test)]
pub(crate) mod reads_of_a_workflow;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod repair;
#[cfg(test)]
pub(crate) mod sends_signals;
#[cfg(test)]
pub(crate) mod sends_workflow_start;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod sends_workflow_start_fixture;
#[cfg(test)]
pub(crate) mod signal_wait_nodes;
#[cfg(test)]
pub(crate) mod typed_workflow_facts;
#[cfg(test)]
pub(crate) mod waits_of_a_workflow;
#[cfg(test)]
pub(crate) mod wire_caller_step_rerun;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod workflow_world;
