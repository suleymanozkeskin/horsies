//! The integration tests that link the whole core: one program. The scans of the source are in `source_scans.rs` and `store_scans.rs`.
//!
//! A program of its own for each file is linked with the whole library each time. The tests of all files share one
//! process, so state of the process (a panic hook, a global log listener, an environment variable) has no place here: a
//! file that needs it gets a `[[test]]` of its own in `Cargo.toml`.

mod db_statement_layer;
mod listener_contract;

use perennial_core_db::db_test_support::databases as test_database;
