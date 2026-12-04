//! Database tests of the SQL of the migration chain (`core/baseline/`,
//! `core/migrations/`).
//!
//! - The case files are in `cases/`. The tests compile them in with
//!   `include_str!`, so the files ship with the crate.
//! - Each test creates the databases it uses ([`harness::BaselineDatabase`]):
//!   the text of every migration of the chain applied to an empty database in
//!   one transaction, with no reader publication and no client family row
//!   unless the test applies them.
//! - A case file runs as one simple-query message. A failed case raises, and
//!   the server error fails the test with the case name in it.

mod allow_failed_only_sql;
mod baseline_key_reservation_claim;
mod baseline_lifecycle_functions;
mod baseline_scheduler_monitoring_sql;
mod baseline_sql;
mod baseline_workflow_functions;
mod harness;
mod history_functions_sql;
mod history_leaf_detached_sql;
mod history_maintenance_sql;
mod installation_sql;
mod lifecycle_record_sql;
mod monitoring_timing_sql;
mod notices_after_the_commit;
mod release_line_sql;
mod rerun_in_sql;
mod retry_count_rule;
mod run_action_records_sql;
mod run_function_names_sql;
mod send_in_sql;
mod task_origin_result_rows;
mod task_origin_sql;
mod terminalization_functions;
mod workflow_events_sql;
