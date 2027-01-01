//! The scans that read the source text of the core: one program for all of them.
//!
//! It links no crate of the core, so it compiles in seconds, whatever changed in the core. A test that needs the
//! compiled core has its place in `store_scans.rs` or in `core_integration.rs`.

mod held_leaf_statements;
mod layer_rule;
mod leaf_lock_order;
mod partition_seed_guard;
mod permit_return_order;
mod public_surface;
mod queue_entry_deletes;
mod registry_digest_writers;
mod stop_look_places;
mod user_value_text;
mod web_public_api;
mod workflow_run_state_writers;
mod writer_inventory;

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
#[allow(
    dead_code,
    reason = "the programs of the scans share it, and each uses a part"
)]
mod sql_of_source;

/// SQL texts in one form.
#[path = "common/compact_sql.rs"]
#[allow(
    dead_code,
    reason = "the programs of the scans share it, and each uses a part"
)]
mod compact_sql;

/// A test file that no program compiles would run nowhere, and nothing would be red.
#[test]
fn each_file_of_the_folder_is_a_module_of_one_program() {
    const PROGRAMS: [(&str, &str); 3] = [
        ("source_scans", include_str!("source_scans.rs")),
        ("store_scans", include_str!("store_scans.rs")),
        ("core_integration", include_str!("core_integration.rs")),
    ];
    let folder = core_crates::core_folder().join("tests");
    for entry in std::fs::read_dir(&folder).expect("read the folder of the tests") {
        let file = entry.expect("an entry of the folder").file_name();
        let file = file.to_str().expect("a UTF-8 file name");
        let Some(name) = file
            .strip_suffix(".rs")
            .filter(|name| PROGRAMS.iter().all(|(program, _)| program != name))
        else {
            continue;
        };
        let holders: Vec<&str> = PROGRAMS
            .iter()
            .filter(|(_, text)| text.contains(&format!("\nmod {name};\n")))
            .map(|(program, _)| *program)
            .collect();
        assert_eq!(
            holders.len(),
            1,
            "tests/{file} must be a module of one test program; it is in {holders:?}"
        );
    }
}
