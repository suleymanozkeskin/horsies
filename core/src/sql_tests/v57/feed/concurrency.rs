//! The concurrency check of the feed order (`check_feed_v57`): parallel
//! writers (a send; a transaction of two statements; a send that rolls back),
//! two sequencers and a reader. Then the checks C1 to C5 of
//! [`check_feed_order`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::feed::load_support::{
    check_feed_order, reader_loop, run_writers, sequencer_loop, LoadPlan,
};
use perennial_core_store::feed::position::FeedPosition;
use perennial_core_store::feed::sequencer::{sequence_until_idle, SequenceBatch};
use perennial_core_store::feed::support::{feed_fixture, pending_groups};

/// The writers of the check, and the iterations of each (a cycle of nine
/// iterations holds five sends, three transactions of two statements and one
/// rollback).
const PLAN: LoadPlan = LoadPlan {
    writers: 4,
    iterations_per_writer: 45,
};

/// The connections of the load pool: the writers' sends, two sequencers and
/// the reader.
const LOAD_POOL_CONNECTIONS: u32 = 14;

#[tokio::test]
async fn dense_positions_hold_under_parallel_writers_rollbacks_and_two_sequencers() {
    let fx = feed_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let pool = session_core_pool_for_test_url(fx.pool.url(), LOAD_POOL_CONNECTIONS);
    let done = AtomicBool::new(false);
    let (written, moved_a, moved_b, first_trace) = {
        let writers = async {
            let written = run_writers(&pool, fx.period_14d_class, fx.pool.url(), PLAN).await;
            done.store(true, Ordering::Release);
            written
        };
        let (written, moved_a, moved_b, trace) = tokio::join!(
            writers,
            sequencer_loop(&pool, &done, Duration::from_millis(10)),
            sequencer_loop(&pool, &done, Duration::from_millis(17)),
            reader_loop(
                &pool,
                &done,
                Duration::from_millis(20),
                FeedPosition::BEFORE_THE_FIRST
            ),
        );
        (written, moved_a, moved_b, trace)
    };
    let idle = sequence_until_idle(&pool, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("sequence what the loops left");
    assert_eq!(pending_groups(&observer).await, 0);
    let resume_after = first_trace
        .last()
        .and_then(|window| window.positions.last().copied())
        .map_or(FeedPosition::BEFORE_THE_FIRST, |last| {
            FeedPosition::end_of_group(last).expect("a position")
        });
    let rest = reader_loop(
        &pool,
        &AtomicBool::new(true),
        Duration::from_millis(5),
        resume_after,
    )
    .await;
    let trace: Vec<_> = first_trace.into_iter().chain(rest).collect();
    assert!(
        written.committed_groups() > 100,
        "the load wrote {} groups",
        written.committed_groups()
    );
    assert!(!written.rolled_back.is_empty());
    assert_eq!(
        moved_a + moved_b + idle.groups_moved,
        u64::try_from(written.committed_groups()).expect("a count"),
        "every committed group was moved exactly once"
    );
    check_feed_order(&observer, &written, &trace).await;
    pool.close();
}
