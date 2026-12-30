//! The values of steps as rows, for the queries of the tests.
//!
//! The value of a step is on its row or on the end row of its task run
//! ([`crate::broker::step_value_home`]). A test that asks what a step stored, and not
//! where, reads this list.

/// The text of a table expression with one row for each step that has a value:
/// `workflow_run_id`, `step_seq`, `retention_class_id`, `outcome_kind` (1 a success, 2 an
/// error), `error_code_id`, `signal_seq` and `envelope` (the stored bytes; for an error on
/// an end row its message and its data). The query gives it an alias.
#[macro_export]
macro_rules! step_values {
    () => {
        concat!(
            "(SELECT s.workflow_run_id, s.step_seq, s.retention_class_id, \
                     CASE WHEN coalesce(s.outcome_error_code_id, e.error_code_id) IS NULL \
                          THEN 1 ELSE 2 END::smallint AS outcome_kind, \
                     coalesce(s.outcome_error_code_id, e.error_code_id) AS error_code_id, \
                     s.outcome_signal_seq AS signal_seq, \
                     coalesce(s.envelope, e.result, \
                              convert_to(e.error_message, 'UTF8') \
                                  || coalesce(e.error_data, ''::bytea)) AS envelope \
              FROM perennial.perennial_workflow_run_steps s \
              LEFT JOIN perennial.perennial_task_run_ends e \
                ON e.task_run_id = s.task_run_id \
               AND e.retention_class_id = s.retention_class_id \
               AND e.outcome <> 3 AND ",
            $crate::broker::step_value_home::step_value_is_on_the_end_row!("s"),
            " WHERE s.envelope IS NOT NULL OR s.outcome_signal_seq IS NOT NULL \
                 OR e.task_run_id IS NOT NULL)"
        )
    };
}

pub use step_values;
