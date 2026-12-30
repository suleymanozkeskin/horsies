//! Helpers of the tests of `workflow_engine::lifecycle`.

use crate::durable::wake_up::BeginWakeUpOutcome;
use crate::durable_test_support::graph_harness::GraphTestHarness;
use uuid::Uuid;

/// The crash limit of the begins of these tests.
pub(crate) const CRASH_LIMIT: i16 = 3;

/// Puts the crash count of `run` at the limit, then begins its due wake-up
/// under the limit: the begin quarantines the run and runs nothing.
pub(crate) async fn stop_at_the_crash_limit(h: &GraphTestHarness, run: Uuid) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let _updated = client
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET wake_up_crash_count = $2, wake_up_placement = 2 \
             WHERE id = $1",
            &[&run, &CRASH_LIMIT],
        )
        .await
        .expect("crash count at the limit");
    let begun = h
        .claim_and_begin_wake_up(Some(CRASH_LIMIT))
        .await
        .expect("a wake-up is due");
    assert!(
        matches!(begun, BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }),
        "{begun:?}"
    );
}
