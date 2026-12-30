//! Helpers of the tests of `broker::claims::replaced_wake_ups`.

use crate::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_store::test_support::broken_rows::{change_one_row, lift_checks};
use uuid::Uuid;

/// A run whose last begun wake-up was lost in a reused child process.
pub(crate) async fn run_lost_in_a_reused_child(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let begun = h.begin_next_wake_up_of("wf.main").await;
    assert_eq!(begun.workflow_run_id, run);
    let lost_in_a_reused_child = SeatEndCode::LostInReusedChildProcess.to_db_code();
    let released: String =
        h.db.client()
            .query_one(
                "SELECT perennial.perennial_release_wake_up($1, $2, $3, $4, p_ended_how => $5, \
                     p_exit_kind => 1::smallint, p_exit_value => 9)",
                &[
                    &run,
                    &h.workflow_class_id,
                    &begun.worker_id,
                    &begun.claim_generation,
                    &lost_in_a_reused_child,
                ],
            )
            .await
            .expect("the release of the lost wake-up")
            .get(0);
    assert_eq!(released, "RELEASED");
    run
}

/// Gives the one wake-up record of `run` a seat end that no build writes.
pub(crate) async fn break_the_wake_up_record(h: &GraphTestHarness, run: Uuid) {
    let client = h.db.client();
    lift_checks(
        client,
        "perennial_workflow_run_wake_ups",
        &[
            "perennial_workflow_run_wake_ups_how_known",
            "perennial_workflow_run_wake_ups_exit_by_seat_end",
        ],
    )
    .await;
    change_one_row(
        client,
        "UPDATE perennial.perennial_workflow_run_wake_ups SET ended_how = 99 \
         WHERE workflow_run_id = $1",
        &[&run],
    )
    .await;
}
