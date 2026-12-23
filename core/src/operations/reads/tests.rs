//! Tests of the reads and the waits: the refusal sets, the conversions and
//! the pages (no database), and each operation on a database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod conversions;
mod history_of_a_run;
mod history_states;
mod pages;
mod public_state_answers;
mod reads_of_a_task;
mod reads_of_a_workflow;
mod refusal_sets;
mod signal_wait_nodes;
mod support;
mod task_values;
mod typed_task_facts;
mod typed_workflow_facts;
mod waits_of_a_task;
mod waits_of_a_workflow;
mod workflow_world;
