//! Helpers of the tests of `workflow_engine::port_tests::run_state_notices`.

use crate::durable_test_support::graph_harness::GraphTestHarness;
use uuid::Uuid;

/// The parent commands that a pause and a resume of a parent write into the inbox of a child.
pub(crate) const PARENT_PAUSE_COMMAND: i16 = 8;

pub(crate) const PARENT_RESUME_COMMAND: i16 = 7;

/// Writes the command of a parent into the inbox of `run` and arms its wake-up, as the
/// cascade of a parent does.
pub(crate) async fn send_parent_command(h: &GraphTestHarness, run: Uuid, command: i16) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_inbox ( \
                 workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
                 kind, outcome_kind, command, fact_kind, ending_task_policy \
             ) VALUES ($1, nextval('perennial.perennial_workflow_run_inbox_seq'), NULL, NULL, NULL, \
                 4::smallint, NULL, $2, NULL, NULL)",
            &[&run, &command],
        )
        .await
        .expect("write the parent command");
    client
        .execute(
            "SELECT perennial.perennial_arm_wake_up(w.id, w.retention_class_id, r.route_id, \
                 50::smallint, perennial.perennial_now()) \
             FROM perennial.perennial_workflow_runs w \
             JOIN perennial.perennial_workflow_versions v \
               ON v.workflow_version_id = w.workflow_version_id \
             JOIN perennial.perennial_claim_routes r \
               ON r.kind = 2 AND r.workflow_version_id = v.workflow_version_id \
              AND r.queue_id = v.wake_up_queue_id \
             WHERE w.id = $1 \
             LIMIT 1",
            &[&run],
        )
        .await
        .expect("arm the wake-up");
}
