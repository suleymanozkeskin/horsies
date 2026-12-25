//! The PostgreSQL schema that holds every object of a horsies database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// The text of [`HORSIES_SCHEMA`], for a script that is put together when the core is compiled.
macro_rules! horsies_schema {
    () => {
        "horsies"
    };
}

/// The text of [`HORSIES_SEARCH_PATH`], for such a script.
macro_rules! horsies_search_path {
    () => {
        concat!($crate::db::horsies_schema!(), ", pg_temp")
    };
}
pub(crate) use {horsies_schema, horsies_search_path};

/// The schema of every horsies object. The install creates it; each core
/// statement names its objects with it (`horsies.horsies_task_runs`); each
/// baseline function binds its search path to it; runtime DDL creates in it.
/// A catalog read that needs the schema as a value binds this constant.
pub const HORSIES_SCHEMA: &str = horsies_schema!();

/// The search path that each baseline function binds, that an install transaction has, and that
/// the sessions of the core keep: [`HORSIES_SCHEMA`], then `pg_temp`, so a temporary relation
/// never takes the place of a baseline name.
pub(crate) const HORSIES_SEARCH_PATH: &str = horsies_search_path!();
