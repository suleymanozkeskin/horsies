//! The begin of a wake-up on a session that is not `READ COMMITTED`: a run that begins to
//! wait for a state change of the target, while the begin waits for the lock of the target,
//! gets its notice.

use super::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use crate::durable_test_support::run_end::durable_spec;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest, ClaimedWakeUp};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::test_support::isolation::{
    answer_after_a_lock_wait, begin_to_wait, change_notices_of, pool_at_server_level,
    LEVELS_WITH_ONE_SNAPSHOT,
};
use perennial_core_store::test_support::registries::registration_of;

const FLOW: &str = "dur.watched";
const CRASH_LIMIT: i16 = 3;

/// Claims the one due wake-up of a run that reached [`CRASH_LIMIT`].
async fn claimed_at_the_crash_limit(h: &GraphTestHarness) -> ClaimedWakeUp {
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let _changed =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_workflow_runs \
             SET wake_up_crash_count = $2, wake_up_placement = 2 WHERE id = $1",
                &[&run, &CRASH_LIMIT],
            )
            .await
            .expect("crash count");
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let claimed = claim_wake_ups(&h.pool, StatementLog::Off, &request)
        .await
        .expect("claim")
        .claimed;
    claimed.into_iter().next().expect("a due wake-up")
}

#[tokio::test]
async fn a_run_that_begins_to_wait_during_the_begin_gets_its_notice_at_every_level() {
    for level in LEVELS_WITH_ONE_SNAPSHOT {
        let h =
            GraphTestHarness::new(HarnessConfig::default().with_workflow(durable_spec(FLOW))).await;
        let claimed = claimed_at_the_crash_limit(&h).await;
        let run = claimed.workflow_run_id;
        let waiter = h.db.connect().await;
        let shared_lock = format!(
            "SELECT pg_advisory_xact_lock_shared(1213354823, \
                    perennial.perennial_workflow_run_lock_key('{run}'))"
        );
        begin_to_wait(&waiter, &shared_lock, run, 2, 2).await;
        let pool = pool_at_server_level(h.db.client(), h.db.url(), level).await;
        let request = BeginWakeUpRequest {
            workflow_run_id: run,
            retention_class_id: claimed.retention_class_id,
            worker_id: h.ids.worker_id,
            claim_generation: claimed.claim_generation,
            served_version_ids: None,
            crash_limit: Some(CRASH_LIMIT),
        };

        let begin = begin_wake_up(&pool, StatementLog::Off, &request);
        let begun = answer_after_a_lock_wait(h.db.client(), &waiter, begin)
            .await
            .expect("the begin");

        assert!(
            matches!(begun, BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }),
            "{level}: {begun:?}"
        );
        assert_eq!(change_notices_of(h.db.client(), run).await, 1, "{level}");
        h.teardown().await;
    }
}
