//! The integration tests of the core: one program for all files of this folder.
//!
//! A program of its own for each file is linked with the whole library each time. The tests of all files share one
//! process, so state of the process (a panic hook, a global log listener, an environment variable) has no place here: a
//! file that needs it gets a `[[test]]` of its own in `Cargo.toml`.

mod built_ins_by_schema;
mod db_statement_layer;
mod held_leaf_statements;
mod layer_rule;
mod leaf_lock_order;
mod listener_contract;
mod log_message_errors;
mod logger_of_each_crate;
mod partition_seed_guard;
mod permit_return_order;
mod public_surface;
mod queue_entry_deletes;
mod registry_digest_writers;
mod stop_look_places;
mod user_value_text;
#[cfg(feature = "web")]
mod web_public_api;
mod workflow_run_state_writers;
mod writer_inventory;

/// The modules of the production code, for the scans that read its text.
#[path = "common/production_sources.rs"]
mod production_sources;

/// The crates of the core, for the scans that read their source.
#[path = "common/core_crates.rs"]
mod core_crates;

/// Every SQL text of that source.
#[path = "common/sql_of_source.rs"]
mod sql_of_source;

use perennial_core_db::db_test_support::databases as test_database;
use perennial_core_store::test_support::installed_database;

/// A test file that no program compiles would run nowhere, and nothing would be red.
#[test]
fn each_file_of_the_folder_is_a_module_of_this_program() {
    let folder = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let program = include_str!("core_integration.rs");
    for entry in std::fs::read_dir(&folder).expect("read the folder of the tests") {
        let file = entry.expect("an entry of the folder").file_name();
        let file = file.to_str().expect("a UTF-8 file name");
        let Some(name) = file
            .strip_suffix(".rs")
            .filter(|name| *name != "core_integration")
        else {
            continue;
        };
        assert!(
            program.contains(&format!("\nmod {name};\n")),
            "tests/{file} is in no test program: add `mod {name};` to tests/core_integration.rs"
        );
    }
}
