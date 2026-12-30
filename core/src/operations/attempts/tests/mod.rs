//! Tests of the attempt operations: the facts, the conversions, and each
//! operation through `AttemptHandle::run` with the `Direct` transport.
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
mod facts;

#[cfg(test)]
mod output;
#[cfg(test)]
mod publish;
#[cfg(test)]
mod read_published;
#[cfg(test)]
mod refusal_sets;
pub(crate) mod support;
#[cfg(test)]
mod tree_root;
