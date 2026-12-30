//! The integration tests of the core: one program for all files of this folder.
//!
//! A program of its own for each file is linked with the whole library each time. The tests of all files share one
//! process, so state of the process (a panic hook, a global log listener, an environment variable) has no place here: a
//! file that needs it gets a `[[test]]` of its own in `Cargo.toml`.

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

/// The test databases of the core, once for the whole program: it keeps one template for each process.
#[allow(dead_code)]
#[path = "../src/db_test_support/databases.rs"]
mod databases;
/// The path that the library gives to this file.
mod db_test_support {
    pub(crate) use super::databases;
}
#[allow(dead_code)]
#[path = "../src/test_support/installed_database.rs"]
mod installed_database;

use databases as test_database;
// `installed_database` installs the schema of its template with the function of this name of its parent module.
use writer_inventory::install_template;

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
