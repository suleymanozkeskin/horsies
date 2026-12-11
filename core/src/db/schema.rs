//! The PostgreSQL schema that holds every object of a horsies database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// The schema of every horsies object. The install creates it; each core
/// statement names its objects with it (`horsies.horsies_task_runs`); each
/// baseline function binds its search path to it; runtime DDL creates in it.
/// A catalog read that needs the schema as a value binds this constant.
pub const HORSIES_SCHEMA: &str = "horsies";
