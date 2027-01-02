//! The integration tests of the Rust client: one program for the files of this folder.
//!
//! A program of its own for each file is linked with the whole client and core each time. The tests of all files share one
//! process, so state of the process (a panic hook, a global log listener, an environment variable) has no place here: a
//! file that needs it, or a `main` of its own, gets a `[[test]]` of its own in `Cargo.toml`.

mod argument_refusals_are_answers;
mod attempt_output_e2e;
mod blocking_body_suspends_e2e;
mod blocking_call_defect;
mod blocking_caller_transaction_e2e;
mod body_panics_e2e;
mod call_candidates_e2e;
mod caller_driver_errors_e2e;
mod caller_transaction_borrow_e2e;
mod caller_transaction_e2e;
mod caller_transaction_serialization_e2e;
mod calls_on_dropped_and_graph_runs_e2e;
mod check_findings;
mod client_and_runtimes_e2e;
mod client_ops_and_faults_e2e;
mod client_surface_e2e;
mod config_and_checks;
mod database_step_e2e;
mod database_step_statements_e2e;
mod dropped_caller_call_e2e;
mod durable_body_checks;
mod durable_body_ends_e2e;
mod durable_body_suspends_e2e;
mod durable_reads_and_ended_facts_e2e;
mod durable_values_e2e;
mod inline_step_app_calls_e2e;
mod inline_step_ends_e2e;
mod map_values_e2e;
mod nested_values_e2e;
mod new_segment_e2e;
mod not_known_retention_e2e;
mod pause_new_work_e2e;
mod placement_group_e2e;
mod reads_of_signal_wait_nodes_e2e;
mod recorded_calls_e2e;
mod refs_of_another_retention_e2e;
mod refusal_matrix;
mod refusals_of_a_live_database_are_answers_e2e;
mod refused_child_e2e;
mod repeat_of_signal_or_start_e2e;
mod reply_of_an_absent_run_e2e;
mod reruns_by_a_ref_of_another_definition_e2e;
mod results_codec_and_ids;
mod run_limit_per_key_between_graphs_e2e;
mod run_lists_of_other_definitions_e2e;
mod stand_in_bodies_e2e;
mod start_steps_e2e;
mod step_has_no_run_e2e;
mod step_input_refused_e2e;
mod steps_that_run_no_definition_e2e;
mod task_body_future_is_send;
mod unlisted_targets_e2e;
mod values_read_back_e2e;
mod wait_edges_e2e;
mod wait_first_other_members_e2e;
mod wait_members_e2e;
mod watched_run_ends_e2e;
mod web_access;
mod web_ui_segment_fill_warning;

#[path = "support/psql.rs"]
mod psql;

/// A test file that no program compiles would run nowhere, and nothing would be red.
#[test]
fn each_file_of_the_folder_is_a_module_of_this_program_or_a_program_of_its_own() {
    let folder = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let program = include_str!("client_integration.rs");
    let manifest = include_str!("../Cargo.toml");
    for entry in std::fs::read_dir(&folder).expect("read the folder of the tests") {
        let file = entry.expect("an entry of the folder").file_name();
        let file = file.to_str().expect("a UTF-8 file name");
        let Some(name) = file
            .strip_suffix(".rs")
            .filter(|name| *name != "client_integration")
        else {
            continue;
        };
        assert!(
            program.contains(&format!("\nmod {name};\n"))
                || manifest.contains(&format!("path = \"tests/{file}\"")),
            "tests/{file} is in no test program: add `mod {name};` to tests/client_integration.rs"
        );
    }
}
