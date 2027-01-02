//! Races of a relay that opens the closed id range of a committed call again:
//! beside another relay that opens the same range, and after a drop that took
//! the range first.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::harness::{wait_until_blocked_by, Holder, LockWait};
use super::support::{checkout_statement, signals_fixture, DURABLE};
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::{LOCK_NS_ID_RANGE, RELAY_BATCH};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::outbox::start_in_caller_tx;
use perennial_core_store::broker::partition_maintenance::{
    close_eligible_ranges, ensure_partition_coverage, lookup_range_for_id,
};
use perennial_core_store::history::commands::{CloseOptions, CoverageOptions};
use perennial_core_store::history::outcomes::{PartitionRangeRow, RangeState};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PreparedWorkflowStart, WorkflowStartItem,
};
use perennial_core_worker::worker::relay::{relay_same_db_commands, RelayPassReport};

/// The time between the commit of the call and the relay pass.
const TWO_DAYS_IN_SECONDS: i64 = 2 * 86_400;

/// A held start whose id range closed before a relay reached it.
struct LateStart {
    h: GraphTestHarness,
    start: PreparedWorkflowStart,
    range_id: i32,
}

impl LateStart {
    async fn range(&self) -> PartitionRangeRow {
        let class = self.h.workflow_class_id;
        let run = self.start.workflow_run_id;
        let deadline = self.h.pool.caller_work_deadline();
        lookup_range_for_id(&self.h.pool, StatementLog::Off, class, run, deadline)
            .await
            .expect("read the range of the run")
            .expect("the range of the run exists")
    }

    async fn relay_pass(&self) -> RelayPassReport {
        relay_same_db_commands(&self.h.pool, StatementLog::Off, None, None, RELAY_BATCH)
            .await
            .expect("a relay pass")
    }
}

/// Commits `start` in a caller's transaction on the Perennial database.
async fn hold(h: &GraphTestHarness, start: &PreparedWorkflowStart) {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let main = AppDatabaseName::parse("main").expect("a database name");
    let _held = start_in_caller_tx(&mut tx, StatementLog::Off, main, start, deadline)
        .await
        .expect("the held start");
    tx.commit(deadline).await.expect("commit the caller");
}

async fn late_start() -> LateStart {
    let h = signals_fixture().await;
    h.install_test_clock().await;
    let item = WorkflowStartItem::new(DURABLE, Some(1), h.workflow_class_id, b"{}".to_vec());
    let start = prepare_workflow_start(&item, &Default::default()).expect("a valid start");
    hold(&h, &start).await;
    h.advance_clock(TWO_DAYS_IN_SECONDS).await;
    let _covered =
        ensure_partition_coverage(&h.pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("a coverage pass");
    let _closed = close_eligible_ranges(&h.pool, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("a close pass");
    let mut late = LateStart {
        h,
        start,
        range_id: 0,
    };
    let range = late.range().await;
    assert!(
        matches!(
            range.state,
            RangeState::Closed {
                purged_at: None,
                ..
            }
        ),
        "{range:?}"
    );
    late.range_id = range.range_id;
    late
}

/// Opens the range `range_id` again in the open transaction of `relay`, as the
/// apply of a relay does.
async fn open_range(relay: &Holder, range_id: i32) {
    let _admitted = relay
        .query(
            "SELECT perennial.perennial_id_range_admit(ARRAY[$1::integer])",
            &[&range_id],
        )
        .await;
    let opened = relay
        .execute(
            "UPDATE perennial.perennial_partition_ranges SET state = 1, closed_at = NULL \
             WHERE range_id = $1 AND state = 2",
            &[&range_id],
        )
        .await;
    assert_eq!(opened, 1, "the other relay opens the range {range_id}");
}

/// How the relay that opened the range first ends its transaction.
#[derive(Debug, Clone, Copy)]
enum FirstRelay {
    Commits,
    RollsBack,
}

#[tokio::test]
async fn a_relay_applies_its_call_after_another_relay_opened_the_same_closed_id_range_or_gave_up() {
    for end in [FirstRelay::Commits, FirstRelay::RollsBack] {
        let late = late_start().await;
        let observer = late.h.db.connect().await;
        let first = Holder::connect(late.h.db.url()).await;
        first.begin().await;
        open_range(&first, late.range_id).await;

        let (pass, ()) = tokio::join!(late.relay_pass(), async {
            let _second = wait_until_blocked_by(&observer, first.pid(), LockWait::Row).await;
            match end {
                FirstRelay::Commits => first.commit().await,
                FirstRelay::RollsBack => first.rollback().await,
            }
        });

        assert_eq!(
            (pass.applied, pass.refused.len()),
            (1, 0),
            "{end:?}: {pass:?}"
        );
        assert_eq!(late.range().await.state, RangeState::Open, "{end:?}");
        late.h.teardown().await;
    }
}

#[tokio::test]
async fn a_relay_refuses_its_call_after_a_drop_took_the_closed_id_range_first() {
    let late = late_start().await;
    let observer = late.h.db.connect().await;
    let drop_pass = Holder::connect(late.h.db.url()).await;
    drop_pass.begin().await;
    let _locked = drop_pass
        .query(
            "SELECT pg_advisory_xact_lock($1, $2)",
            &[&LOCK_NS_ID_RANGE, &late.range_id],
        )
        .await;

    let (pass, ()) = tokio::join!(late.relay_pass(), async {
        let _relay = wait_until_blocked_by(&observer, drop_pass.pid(), LockWait::Advisory).await;
        let taken = drop_pass
            .execute(
                "UPDATE perennial.perennial_partition_ranges SET state = 3 \
                 WHERE range_id = $1 AND state = 2",
                &[&late.range_id],
            )
            .await;
        assert_eq!(taken, 1, "the drop takes the range");
        drop_pass.commit().await;
    });

    assert_eq!((pass.applied, pass.refused.len()), (0, 1), "{pass:?}");
    let state = late.range().await.state;
    assert!(
        matches!(state, RangeState::Detaching { .. }),
        "the range stays with the drop: {state:?}"
    );
    late.h.teardown().await;
}
