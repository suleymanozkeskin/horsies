//! The tests of `broker::claims::tests::left_in_routes` that use the layer durable.

use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use crate::durable_test_support::run_end::durable_spec;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_store::broker::claims::{
    claim_wake_ups, ClaimWakeUpsRequest, LeftInRoutes, NextDue,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::test_support::registries::registration_of;
use std::time::Duration;
use tokio::time::Instant;

/// The time that a test can need from a write to its last claim.
const TEST_TIME: Duration = Duration::from_secs(20);

/// Two later due times, more than [`TEST_TIME`] apart.
const SOONER: Duration = Duration::from_secs(60);

/// Asserts that `left` names the due time of an entry that was written with the
/// delay `delay` in this test.
fn assert_next_due(left: LeftInRoutes, delay: Duration) {
    let LeftInRoutes::NoneDue(NextDue::At(due_at)) = left else {
        panic!("a later due time in at most {delay:?}, not {left:?}");
    };
    let away = due_at.saturating_duration_since(Instant::now());
    assert!(
        away <= delay && away + TEST_TIME > delay,
        "the entry was written with a delay of {delay:?} and is due in {away:?}"
    );
}

#[tokio::test]
async fn a_claim_of_wake_ups_answers_the_first_later_due_time_of_its_routes() {
    let cfg = HarnessConfig::default().with_workflow(durable_spec("dur.sleeps"));
    let h = GraphTestHarness::new(cfg).await;
    let sleeps = h.start_graph("dur.sleeps", 1, b"{}").await;
    let moved =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_wake_up_queue \
             SET due_at = perennial.perennial_now() + interval '60 seconds' WHERE workflow_run_id = $1",
                &[&sleeps],
            )
            .await
            .expect("the run is due later");
    assert_eq!(moved, 1);
    let registration = registration_of(&h.pool, h.ids.worker_id).await;
    let claim = |limit: usize| {
        let request = ClaimWakeUpsRequest {
            registration,
            routes: h.all_wake_up_routes(),
            limit: ClaimLimit::try_from(limit).expect("a positive limit"),
            runs_held_by_worker: Vec::new(),
        };
        let pool = &h.pool;
        async move {
            let outcome = claim_wake_ups(pool, StatementLog::Off, &request)
                .await
                .expect("the claim");
            (outcome.claimed.len(), outcome.left)
        }
    };
    let (claimed, left) = claim(5).await;
    assert_eq!(claimed, 0, "the run is due later");
    assert_next_due(left, SOONER);

    let _due_now = h.start_graph("dur.sleeps", 1, b"{}").await;
    assert_eq!(claim(1).await, (1, LeftInRoutes::MoreCanBeDue));
    let (claimed, left) = claim(1).await;
    assert_eq!(claimed, 0);
    assert_next_due(left, SOONER);
    h.teardown().await;
}
