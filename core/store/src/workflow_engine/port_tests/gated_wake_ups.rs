//! Wake-ups that stop between two of their transactions: a wake-up whose
//! process dies there, and a wake-up that other work overtakes there. The step
//! gate of the core (`perennial_core_db::db::step_gate`) holds the statement that comes
//! next, so the order is fixed and no sleep decides it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
