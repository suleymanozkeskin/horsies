//! Fault tests of the feed (the core part of the sequencer fault row): a
//! sequencer backend terminated in mid-transaction, a missing leaf, two
//! sequencers under load with a killed one, and an open transaction in
//! another database. In each, the positions stay dense, no committed event is
//! lost, no rolled back event appears, and nothing stalls.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use chrono::Utc;
use uuid::Uuid;

use super::load_support::{check_feed_order, reader_loop, run_writers, sequencer_loop, LoadPlan};
use super::position::FeedPosition;
use super::sequencer::{
    sequence_once, sequence_until_idle, IdleStop, SequenceBatch, SequenceScope, SequencerError,
    SequencerOutcome,
};
use super::support::{
    counter_next_position, event_of, feed_fixture, pending_groups, sequenced_groups, write_group,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::test_support::partitions::covered_feed_leaf;
use crate::test_support::{TestDatabase, TERMINATE_WAIT_MS};
use perennial_core_model::events::feed_codes::FeedEventKind;

/// The longest wait for a backend to show in `pg_stat_activity`.
const BACKEND_WAIT: Duration = Duration::from_secs(20);

/// Starts a sequencer session that runs the sequence function and then sleeps
/// without committing; returns its backend pid and the task that holds it.
async fn slow_sequencer(
    url: &str,
) -> (
    i32,
    tokio::task::JoinHandle<Result<(), tokio_postgres::Error>>,
) {
    let client = crate::test_support::connect(url).await;
    let pid: i32 = client
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("read the pid")
        .get(0);
    let held = tokio::spawn(async move {
        client
            .batch_execute(
                "BEGIN; SET LOCAL synchronous_commit = on; \
                 SELECT perennial.perennial_feed_sequence(1000, 1000000, false); SELECT pg_sleep(60); COMMIT",
            )
            .await
    });
    (pid, held)
}

/// Waits until the backend `pid` waits in its `pg_sleep` (it has run the
/// sequence function before, and holds the sequencer lock).
async fn wait_until_sleeping(observer: &tokio_postgres::Client, pid: i32) {
    let started = Instant::now();
    loop {
        let sleeping: bool = observer
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND wait_event = 'PgSleep')",
                &[&pid],
            )
            .await
            .expect("read pg_stat_activity")
            .get(0);
        if sleeping {
            return;
        }
        assert!(
            started.elapsed() < BACKEND_WAIT,
            "backend {pid} never reached its sleep"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Terminates the backend `pid` and waits until its process is gone. The server sends
/// the error to the client of a terminated session first, and ends the session after it:
/// for some milliseconds the client has its error and the session still holds its locks.
async fn terminate(observer: &tokio_postgres::Client, pid: i32) {
    let gone: bool = observer
        .query_one(
            "SELECT pg_terminate_backend($1, $2)",
            &[&pid, &TERMINATE_WAIT_MS],
        )
        .await
        .expect("terminate the backend")
        .get(0);
    assert!(gone, "the backend {pid} is not gone");
}

/// The rounds of the test of [`terminate`]. Without the wait the lock was held in 14 of
/// 100 rounds on a host with 16 processors, so 40 rounds miss it with a chance of 1 in
/// 400.
const TERMINATE_ROUNDS: usize = 40;

#[tokio::test]
async fn a_terminated_session_holds_no_lock_after_the_wait_for_its_end() {
    const LOCK_OF_THE_TEST: i64 = 7;
    let database = TestDatabase::create_empty().await;
    let observer = database.connect().await;
    let mut held_rounds = 0;
    for _round in 0..TERMINATE_ROUNDS {
        let client = database.connect().await;
        let pid: i32 = client
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .expect("read the pid")
            .get(0);
        let held = tokio::spawn(async move {
            client
                .batch_execute(&format!(
                    "BEGIN; SELECT pg_advisory_xact_lock({LOCK_OF_THE_TEST}); \
                     SELECT pg_sleep(60); COMMIT"
                ))
                .await
        });
        wait_until_sleeping(&observer, pid).await;
        terminate(&observer, pid).await;
        assert!(held.await.expect("the task ends").is_err());
        let free: bool = observer
            .query_one("SELECT pg_try_advisory_lock($1)", &[&LOCK_OF_THE_TEST])
            .await
            .expect("try the lock")
            .get(0);
        match free {
            true => observer
                .batch_execute(&format!("SELECT pg_advisory_unlock({LOCK_OF_THE_TEST})"))
                .await
                .expect("release the lock"),
            false => held_rounds += 1,
        }
    }
    assert_eq!(held_rounds, 0, "of {TERMINATE_ROUNDS} rounds");
    database.drop().await;
}

#[tokio::test]
async fn sequencer_fault_a_sequencer_backend_terminated_in_mid_transaction_leaves_every_group_pending(
) {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    for _ in 0..5 {
        write_group(
            &observer,
            &[event_of(
                FeedEventKind::TaskRunSent,
                Uuid::new_v4(),
                Utc::now(),
            )],
        )
        .await;
    }
    let (pid, held) = slow_sequencer(fx.pool.url()).await;
    wait_until_sleeping(&observer, pid).await;
    let tried = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the second sequencer");
    assert_eq!(
        tried,
        SequencerOutcome::AnotherSequencerRuns,
        "the held sequencer keeps its lock"
    );
    terminate(&observer, pid).await;
    assert!(
        held.await.expect("the task ends").is_err(),
        "the terminated session fails"
    );
    assert_eq!(
        pending_groups(&observer).await,
        5,
        "every group stays pending"
    );
    assert!(sequenced_groups(&observer).await.is_empty());
    assert_eq!(counter_next_position(&observer).await, Some(1));
    let moved = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the next sequencer");
    assert!(
        matches!(moved, SequencerOutcome::Moved { groups: 5, .. }),
        "{moved:?}"
    );
    let positions: Vec<i64> = sequenced_groups(&observer)
        .await
        .iter()
        .map(|(p, _, _)| *p)
        .collect();
    assert_eq!(positions, vec![1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn sequencer_fault_a_missing_leaf_fails_the_sequencer_and_every_group_stays_pending_until_the_leaf_exists(
) {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    let leaf_width = 5;
    let _leaf = covered_feed_leaf(&core, 1, leaf_width).await;
    let writer = crate::test_support::connect(pool.url()).await;
    for _ in 0..16 {
        write_group(
            &writer,
            &[event_of(
                FeedEventKind::TaskRunSent,
                Uuid::new_v4(),
                Utc::now(),
            )],
        )
        .await;
    }
    let failed = sequence_once(
        &core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await;
    assert!(
        matches!(failed, Err(SequencerError::NotCommitted(_))),
        "three leaves of 5 (the one of the counter and two ahead) cover positions 1 to 15; position 16 has no leaf: {failed:?}"
    );
    assert_eq!(pending_groups(&writer).await, 16, "nothing was lost");
    assert!(sequenced_groups(&writer).await.is_empty());
    assert_eq!(counter_next_position(&writer).await, Some(1));
    let _third = covered_feed_leaf(&core, 16, leaf_width).await;
    let idle = sequence_until_idle(&core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("sequence");
    assert_eq!(idle.groups_moved, 16);
    assert_eq!(idle.stopped_by, IdleStop::NothingPending);
    let positions: Vec<i64> = sequenced_groups(&writer)
        .await
        .iter()
        .map(|(p, _, _)| *p)
        .collect();
    assert_eq!(positions, (1..=16).collect::<Vec<i64>>());
    core.close();
}

#[tokio::test]
async fn sequencer_fault_under_load_a_killed_sequencer_a_second_sequencer_and_an_open_xid_elsewhere_keep_the_feed_dense_and_lossless(
) {
    let fx = feed_fixture().await;
    let elsewhere = TestDatabase::create_empty().await;
    elsewhere
        .client()
        .batch_execute("CREATE TABLE unrelated (x int); BEGIN; INSERT INTO unrelated VALUES (1)")
        .await
        .expect("open a transaction with an xid in another database");
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let pool = crate::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 14);
    let done = AtomicBool::new(false);
    let plan = LoadPlan {
        writers: 4,
        iterations_per_writer: 27,
    };
    let (written, (), moved_a, moved_b, trace) = {
        let killer = async {
            for _ in 0..3 {
                let (pid, held) = slow_sequencer(fx.pool.url()).await;
                wait_until_sleeping(&observer, pid).await;
                tokio::time::sleep(Duration::from_millis(100)).await;
                terminate(&observer, pid).await;
                assert!(held.await.expect("the task ends").is_err());
            }
        };
        let writers = async {
            let written = run_writers(&pool, fx.period_14d_class, fx.pool.url(), plan).await;
            done.store(true, Ordering::Release);
            written
        };
        tokio::join!(
            writers,
            killer,
            sequencer_loop(&pool, &done, Duration::from_millis(15)),
            sequencer_loop(&pool, &done, Duration::from_millis(25)),
            reader_loop(
                &pool,
                &done,
                Duration::from_millis(20),
                FeedPosition::BEFORE_THE_FIRST
            ),
        )
    };
    let _idle = sequence_until_idle(&pool, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("sequence the rest");
    let open: bool = elsewhere
        .client()
        .query_one("SELECT pg_current_xact_id_if_assigned() IS NOT NULL", &[])
        .await
        .expect("the other transaction")
        .get(0);
    assert!(open, "the transaction with an xid was open the whole time");
    elsewhere
        .client()
        .batch_execute("ROLLBACK")
        .await
        .expect("close it");
    assert_eq!(pending_groups(&observer).await, 0);
    let all = sequenced_groups(&observer).await;
    assert_eq!(
        all.len(),
        written.committed_groups(),
        "no committed event was lost"
    );
    assert!(moved_a + moved_b <= u64::try_from(all.len()).expect("a count"));
    let resume_after = trace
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
    let full: Vec<_> = trace.into_iter().chain(rest).collect();
    check_feed_order(&observer, &written, &full).await;
    pool.close();
}
