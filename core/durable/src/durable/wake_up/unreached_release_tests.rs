//! Live PostgreSQL tests of the release of a begun wake-up that no child
//! process took ([`release_unreached_wake_up`]): it leaves no record, and the
//! run reads as before its begin.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::{release_unreached_wake_up, yield_wake_up, YieldWakeUpRequest};
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::unbegun_wake_up::{BegunWakeUp, WakeUpReleaseOutcome};

/// The durable function of these tests.
const FLOW: &str = "dur.unreached";
/// `wake_up_state` of a run with no wake-up in progress.
const IDLE: i16 = 1;
/// `state` of a wake-up entry that waits for a claim.
const WAITING: i16 = 1;

async fn fixture() -> GraphTestHarness {
    let flow = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(FLOW)
    };
    GraphTestHarness::new(HarnessConfig::default().with_workflow(flow)).await
}

/// Releases `begun`, which no child process took.
async fn release(h: &GraphTestHarness, begun: &BegunWakeUp) -> WakeUpReleaseOutcome {
    release_unreached_wake_up(
        &h.pool,
        StatementLog::Off,
        begun.workflow_run_id,
        begun.retention_class_id,
        begun.worker_id,
        begun.claim_generation,
    )
    .await
    .expect("the release")
}

/// What the tables say about the wake-ups of a run that no worker holds.
#[derive(Debug, PartialEq, Eq)]
struct WakeUpsRead {
    /// The generation of each record, in order.
    records: Vec<i64>,
    wake_up_state: i16,
    /// The begun generation of the run row.
    begun_generation: Option<i64>,
    /// The state of the entry, and whether a claim takes it now.
    entry: (i16, bool),
}

async fn wake_ups_of(h: &GraphTestHarness, run: Uuid) -> WakeUpsRead {
    let row =
        h.db.client()
            .query_one(
                "SELECT ARRAY(SELECT w.wake_up_generation \
                          FROM perennial.perennial_workflow_run_wake_ups w \
                          WHERE w.workflow_run_id = r.id ORDER BY 1), \
                    r.wake_up_state, r.wake_up_generation, q.state, \
                    q.due_at <= perennial.perennial_now() \
             FROM perennial.perennial_workflow_runs r \
             JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = r.id \
             WHERE r.id = $1",
                &[&run],
            )
            .await
            .expect("the run and its entry");
    WakeUpsRead {
        records: row.get(0),
        wake_up_state: row.get(1),
        begun_generation: row.get(2),
        entry: (row.get(3), row.get(4)),
    }
}

/// The release of the first wake-up of a run leaves no record and no begun
/// generation. The release of a later one leaves the record of the wake-up
/// before it as the last one, and the begun generation is that of this
/// record. In both cases the entry waits, due at once.
#[tokio::test]
async fn a_begun_wake_up_that_no_child_took_leaves_no_record_and_no_begun_generation() {
    let h = fixture().await;
    let run = h.start_graph(FLOW, 1, b"{}").await;

    let first = h.begin_next_wake_up_of(FLOW).await;
    assert_eq!(release(&h, &first).await, WakeUpReleaseOutcome::Released);
    assert_eq!(
        wake_ups_of(&h, run).await,
        WakeUpsRead {
            records: Vec::new(),
            wake_up_state: IDLE,
            begun_generation: None,
            entry: (WAITING, true),
        }
    );

    let ran = h.begin_next_wake_up_of(FLOW).await;
    let yielded = yield_wake_up(
        &h.pool,
        StatementLog::Off,
        &YieldWakeUpRequest {
            workflow_run_id: ran.workflow_run_id,
            retention_class_id: ran.retention_class_id,
            worker_id: ran.worker_id,
            claim_generation: ran.claim_generation,
            steps_recorded: 0,
            next_route_id: None,
        },
    )
    .await
    .expect("the yield");
    assert_eq!(yielded, WakeUpReleaseOutcome::Released);
    let after_the_record = wake_ups_of(&h, run).await;
    assert_eq!(after_the_record.records, [ran.claim_generation]);

    let unreached = h.begin_next_wake_up_of(FLOW).await;
    assert!(unreached.claim_generation > ran.claim_generation);
    assert_eq!(
        release(&h, &unreached).await,
        WakeUpReleaseOutcome::Released
    );
    assert_eq!(wake_ups_of(&h, run).await, after_the_record);
    h.teardown().await;
}

/// A release that finds its claim, its entry or its run gone changes
/// nothing and names what it found.
#[tokio::test]
async fn the_release_of_an_unreached_wake_up_names_the_claim_the_entry_or_the_run_that_is_gone() {
    let h = fixture().await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(FLOW).await;
    assert_eq!(release(&h, &begun).await, WakeUpReleaseOutcome::Released);
    let released = wake_ups_of(&h, run).await;

    assert_eq!(release(&h, &begun).await, WakeUpReleaseOutcome::LostClaim);
    assert_eq!(wake_ups_of(&h, run).await, released);

    let deleted =
        h.db.client()
            .execute(
                "DELETE FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("delete the entry");
    assert_eq!(deleted, 1);
    assert_eq!(
        release(&h, &begun).await,
        WakeUpReleaseOutcome::WakeUpAbsent
    );

    let of_no_run = BegunWakeUp {
        workflow_run_id: Uuid::from_u128(begun.workflow_run_id.as_u128() + 1),
        ..begun
    };
    assert_eq!(
        release(&h, &of_no_run).await,
        WakeUpReleaseOutcome::RunAbsent
    );
    h.teardown().await;
}
