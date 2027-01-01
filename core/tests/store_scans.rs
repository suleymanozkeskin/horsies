//! The scans that need the store of the core: an installed schema on a test server, or the logger names of the telemetry.
//!
//! It links the store and the crates below it, and none above. So a change of the worker, of the durable runs or of the
//! operations compiles nothing of the core for it.

mod built_ins_by_schema;
mod end_writers_of_the_server;
mod log_message_errors;
mod logger_of_each_crate;

/// The modules of the production code, for the scans that read its text.
#[path = "common/production_sources.rs"]
mod production_sources;

/// The crates of the core, for the scans that read their source.
#[path = "common/core_crates.rs"]
#[allow(
    dead_code,
    reason = "the programs of the scans share it, and each uses a part"
)]
mod core_crates;

/// Every SQL text of that source.
#[path = "common/sql_of_source.rs"]
mod sql_of_source;

/// SQL texts in one form.
#[path = "common/compact_sql.rs"]
#[allow(
    dead_code,
    reason = "the programs of the scans share it, and each uses a part"
)]
mod compact_sql;

use perennial_core_store::test_support::installed_database;
