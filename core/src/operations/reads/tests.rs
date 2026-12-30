//! Tests of the reads and the waits: the refusal sets, the conversions and
//! the pages (no database), and each operation on a database.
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
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

#[cfg(test)]
mod conversions;

#[cfg(test)]
mod history_states;
#[cfg(test)]
mod pages;

#[cfg(test)]
mod reads_of_a_task;

#[cfg(test)]
mod refusal_sets;

pub(crate) mod support;
#[cfg(any(test, feature = "test-support"))]
mod task_values;
#[cfg(test)]
mod typed_task_facts;

#[cfg(test)]
mod waits_of_a_task;
