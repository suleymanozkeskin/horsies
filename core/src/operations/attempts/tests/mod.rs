//! Tests of the attempt operations: the facts, the conversions, and each
//! operation through `AttemptHandle::run` with the `Direct` transport.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod app_entry;
mod conversions;
mod facts;
mod late_calls;
mod output;
mod publish;
mod read_published;
mod refusal_sets;
mod support;
mod tree_root;
