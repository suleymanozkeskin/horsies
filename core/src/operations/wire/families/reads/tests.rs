//! Tests of the reads and the waits on the wire: each operation through
//! `run_wire` on a database, the value refusals of the arguments, the kinds of
//! the value slots of the answers, and the texts of the stored enums.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod choices;
mod no_raw_codes;
mod slots;
mod support;
mod task_calls;
mod wait_calls;
mod workflow_calls;
