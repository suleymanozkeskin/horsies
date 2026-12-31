//! The purge beside the paths that touch the same rows, on a pinned range
//! that the graph engine fills with real trees. Each test holds one lock of
//! another path in a second session and checks that the purge waits for
//! nothing, deletes nothing that the other path holds, and deletes it at the
//! next pass.
//!
//! - A live tree: a wake-up of the pinning run holds its run lock.
//! - An operator command: it holds the row of an ended tree.
//! - A reader: it reads purged trees while the purge deletes them.
//! - A signal: it holds the run lock of an ended tree across its reads.
//! - A close pass beside a purge batch, in both orders.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use perennial_core_durable::durable_test_support::purge_runs::{
    assert_other_paths_go_on, members_of, purge_until_idle, purged_counts, rows_of, BlockedPurge,
    PinnedLeaf,
};
use perennial_core_model::core::defaults::{LOCK_NS_ID_RANGE, LOCK_NS_WORKFLOW_RUN};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::{
    read_workflow_run, WorkflowAbsenceReason, WorkflowReadOutcome,
};
use perennial_core_store::history::purge::{PurgeOptions, RangePurgeOutcome};
use perennial_core_store::test_support::purge_ranges::{finishes_without_waiting, range_id_of};

/// An open run whose wake-up holds its run lock does not slow the purge: the
/// purge never names an open tree, and takes no lock on it. The promise is
/// that the open tree is no candidate at all: it is not counted as kept, it
/// is read by no check, and it stays whole. (The try lock of the run lock
/// of an ended tree is the promise of the signal test below.)
#[tokio::test]
async fn the_wake_up_lock_of_an_open_tree_does_not_make_the_purge_wait() {
    let leaf = PinnedLeaf::new(2).await;
    leaf.seal_and_index().await;
    let holder = perennial_core_store::test_support::connect(leaf.h.db.url()).await;
    holder.batch_execute("BEGIN").await.expect("begin");
    holder
        .query(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
            &[&LOCK_NS_WORKFLOW_RUN, &leaf.pinning],
        )
        .await
        .expect("hold the run lock of the open tree");

    let outcomes = finishes_without_waiting("the purge", async {
        purge_until_idle(&leaf.pool, &PurgeOptions::default()).await
    })
    .await;
    assert_eq!(purged_counts(&outcomes).trees, 2, "{outcomes:?}");
    assert_eq!(
        purged_counts(&outcomes).kept,
        0,
        "the open tree is no candidate of the purge: {outcomes:?}"
    );
    let pinning_members = members_of(leaf.client(), leaf.pinning).await;
    assert!(
        rows_of(leaf.client(), &pinning_members).await > 0,
        "the open tree stays whole"
    );
    holder.batch_execute("COMMIT").await.expect("commit");
    leaf.h.teardown().await;
}

/// An operator command that holds the row of an ended tree is skipped, not
/// waited for; its sibling goes; the held tree goes at the next pass.
#[tokio::test]
async fn an_operator_command_on_an_ended_tree_is_skipped_and_the_tree_goes_at_the_next_pass() {
    let leaf = PinnedLeaf::new(2).await;
    leaf.seal_and_index().await;
    let client = leaf.client();
    let (held, sibling) = (leaf.ended[0], leaf.ended[1]);
    let class = leaf.h.workflow_class_id;
    let held_members = members_of(client, held).await;
    let sibling_members = members_of(client, sibling).await;

    let holder = perennial_core_store::test_support::connect(leaf.h.db.url()).await;
    holder.batch_execute("BEGIN").await.expect("begin");
    holder
        .query(
            "SELECT id FROM perennial.perennial_workflow_runs \
             WHERE id = $1 AND retention_class_id = $2 FOR UPDATE",
            &[&held, &class],
        )
        .await
        .expect("hold the row of the ended tree");

    let outcomes = finishes_without_waiting("the purge", async {
        purge_until_idle(&leaf.pool, &PurgeOptions::default()).await
    })
    .await;
    assert_eq!(purged_counts(&outcomes).trees, 1, "{outcomes:?}");
    assert_eq!(rows_of(client, &sibling_members).await, 0);
    assert!(
        rows_of(client, &held_members).await > 0,
        "the held tree stays whole"
    );

    holder.batch_execute("COMMIT").await.expect("commit");
    let later = purge_until_idle(&leaf.pool, &PurgeOptions::default()).await;
    assert_eq!(purged_counts(&later).trees, 1, "{later:?}");
    assert_eq!(rows_of(client, &held_members).await, 0);
    leaf.h.teardown().await;
}

/// A reader that reads the trees while the purge deletes them sees each tree
/// whole or lost to retention, never "not found".
#[tokio::test]
async fn a_reader_beside_the_purge_sees_a_tree_found_or_lost_to_retention_never_not_found() {
    let leaf = PinnedLeaf::new(3).await;
    let class = leaf.h.workflow_class_id;
    let roots = leaf.ended.clone();
    let reader_pool = Arc::clone(&leaf.h.pool);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader_stop = Arc::clone(&stop);
    let reader = tokio::spawn(async move {
        let mut seen_found = 0_usize;
        let mut seen_lost = 0_usize;
        while !reader_stop.load(std::sync::atomic::Ordering::Acquire) {
            for root in &roots {
                match read_workflow_run(&reader_pool, StatementLog::Off, *root, Some(class), None)
                    .await
                    .expect("a read")
                {
                    WorkflowReadOutcome::Found(_) => seen_found += 1,
                    WorkflowReadOutcome::Absent(WorkflowAbsenceReason::RunDroppedByRetention) => {
                        seen_lost += 1;
                    }
                    WorkflowReadOutcome::Absent(other) => {
                        panic!("a purged tree read as {other:?}");
                    }
                }
            }
        }
        (seen_found, seen_lost)
    });

    let _ = purge_until_idle(&leaf.pool, &PurgeOptions::default()).await;
    stop.store(true, std::sync::atomic::Ordering::Release);
    let (found, lost) = reader.await.expect("the reader task");
    assert!(found + lost >= 3, "the reader read the trees");
    for root in &leaf.ended {
        assert_eq!(
            match read_workflow_run(&leaf.h.pool, StatementLog::Off, *root, Some(class), None)
                .await
                .expect("a read")
            {
                WorkflowReadOutcome::Absent(reason) => Some(reason),
                WorkflowReadOutcome::Found(_) => None,
            },
            Some(WorkflowAbsenceReason::RunDroppedByRetention)
        );
    }
    leaf.h.teardown().await;
}

/// A signal path holds the run lock of an ended tree across its two reads:
/// the purge skips the tree (its try of the lock answers false) and no read
/// of the sender sees the tree half deleted. The tree goes after the signal.
#[tokio::test]
async fn a_signal_holding_the_run_lock_of_an_ended_tree_makes_the_purge_skip_it() {
    let leaf = PinnedLeaf::new(2).await;
    leaf.seal_and_index().await;
    let client = leaf.client();
    let held = leaf.ended[0];
    let held_members = members_of(client, held).await;

    let holder = perennial_core_store::test_support::connect(leaf.h.db.url()).await;
    holder.batch_execute("BEGIN").await.expect("begin");
    holder
        .query(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
            &[&LOCK_NS_WORKFLOW_RUN, &held],
        )
        .await
        .expect("hold the run lock");

    let outcomes = finishes_without_waiting("the purge", async {
        purge_until_idle(&leaf.pool, &PurgeOptions::default()).await
    })
    .await;
    assert_eq!(purged_counts(&outcomes).trees, 1, "{outcomes:?}");
    let before = rows_of(client, &held_members).await;
    assert!(
        before > 0,
        "the tree is whole while the signal holds its lock"
    );

    holder.batch_execute("COMMIT").await.expect("commit");
    let _ = purge_until_idle(&leaf.pool, &PurgeOptions::default()).await;
    assert_eq!(rows_of(client, &held_members).await, 0);
    leaf.h.teardown().await;
}

/// A close that holds the id range lock keeps the purge out: the seal tries
/// the lock, answers that another session holds it, and writes nothing; the
/// next pass seals and purges.
#[tokio::test]
async fn a_close_holding_the_range_lock_keeps_the_seal_out_and_the_next_pass_purges() {
    let leaf = PinnedLeaf::new(2).await;
    let client = leaf.client();
    let range_id = range_id_of(client, leaf.pinning, leaf.h.workflow_class_id).await;

    let holder = perennial_core_store::test_support::connect(leaf.h.db.url()).await;
    holder.batch_execute("BEGIN").await.expect("begin");
    holder
        .query(
            "SELECT pg_advisory_xact_lock($1, $2)",
            &[&LOCK_NS_ID_RANGE, &range_id],
        )
        .await
        .expect("hold the id range lock");

    let report = finishes_without_waiting("the purge pass", async {
        perennial_core_store::history::purge::run_purge_pass(
            &leaf.pool,
            StatementLog::Off,
            &PurgeOptions::default(),
            &mut perennial_core_store::history::purge::PurgePlaces::default(),
        )
        .await
        .expect("a pass")
    })
    .await;
    assert!(
        report.ranges.iter().any(|outcome| matches!(
            outcome,
            RangePurgeOutcome::SealLockHeldByAnotherSession { range_id: held } if *held == range_id
        )),
        "{report:?}"
    );
    let state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_partition_ranges WHERE range_id = $1",
            &[&range_id],
        )
        .await
        .expect("read the range")
        .get(0);
    assert_eq!(state, 1, "the seal wrote nothing");

    holder.batch_execute("COMMIT").await.expect("commit");
    let later = purge_until_idle(&leaf.pool, &PurgeOptions::default()).await;
    assert_eq!(purged_counts(&later).trees, 2, "{later:?}");
    leaf.h.teardown().await;
}

/// A delete batch in flight holds the id range lock, the run locks and the
/// row locks of its trees. Every other path of the engine goes on: a close
/// pass answers busy at once, a second purge pass answers that another
/// session holds the lock, reads answer found, a new run starts in the
/// current range, and the run that pins the range ends. After the row is
/// released, the batch commits and the trees are gone.
#[tokio::test]
async fn a_delete_batch_in_flight_blocks_no_other_path_and_a_second_purge_and_a_close_answer_busy()
{
    let leaf = PinnedLeaf::new(2).await;
    let blocked = BlockedPurge::start(&leaf).await;
    assert_other_paths_go_on(&leaf, &blocked).await;
    let outcomes = blocked.release().await.expect("the purge");
    assert_eq!(purged_counts(&outcomes).trees, 2, "{outcomes:?}");
    leaf.h.teardown().await;
}
