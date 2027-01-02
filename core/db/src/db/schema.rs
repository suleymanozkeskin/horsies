//! The PostgreSQL schema that holds every object of a Perennial database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// The text of [`PERENNIAL_SCHEMA`], for a script that is put together when the core is compiled.
#[macro_export]
macro_rules! perennial_schema {
    () => {
        "perennial"
    };
}

/// The text of [`PERENNIAL_SEARCH_PATH`], for such a script.
#[macro_export]
macro_rules! perennial_search_path {
    () => {
        concat!($crate::db::perennial_schema!(), ", pg_temp")
    };
}
pub use {perennial_schema, perennial_search_path};

/// The schema of every Perennial object. The install creates it; each core
/// statement names its objects with it (`perennial.perennial_task_runs`); each
/// baseline function binds its search path to it; runtime DDL creates in it.
/// A catalog read that needs the schema as a value binds this constant.
pub const PERENNIAL_SCHEMA: &str = perennial_schema!();

/// The search path that each baseline function binds, that an install transaction has, and that
/// the sessions of the core keep: [`PERENNIAL_SCHEMA`], then `pg_temp`, so a temporary relation
/// never takes the place of a baseline name.
pub const PERENNIAL_SEARCH_PATH: &str = perennial_search_path!();
