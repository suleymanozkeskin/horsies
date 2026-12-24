//! Database tests of the 0.9.0 baseline schema (`core/baseline/`).
//!
//! - The case files are in `cases/`. The tests compile them in with
//!   `include_str!`, so the files ship with the crate.
//! - Each bookkeeping SQL test creates the databases it uses
//!   ([`harness::BaselineDatabase`]): the text of every file of the baseline
//!   applied to an empty database in one transaction, with no client family
//!   row unless the test applies one.
//! - The `v57` module runs the 12 baseline schema verification suites directly
//!   against `0001_schema.sql`, `0002_compact_checks.sql` and
//!   `0002_row_rules.sql`.
//! - The `state_events` module runs every pair of a state and an event of a task
//!   run and of a workflow run against its table.
//! - The `workflow_measures` module measures the work of the workflow write
//!   paths (WAL, SQL time, lock entries, statements and their generic plans);
//!   its measures are ignored and run one at a time on a quiet server, and
//!   its WAL check of the recorded calls runs in the regression set.

mod harness;
mod installation_sql;
mod notices_after_the_commit;
mod rerun_in_sql;
mod retry_count_rule;
mod seat_end_checks;
mod send_in_sql;
mod state_events;
mod terminalization_functions;
mod v57;
mod workflow_measures;
