//! The four demonstrations of the sequenced feed:
//!
//! - D1: an open transaction with an xid in another database stops no reader.
//! - D2: commits out of order get positions in commit order; no event
//!   appears at a position below one that a reader read.
//! - D3: a failed sequencer, and a missing leaf, leave every group pending.
//! - D4: a second sequencer finds the lock held and writes nothing; no writer
//!   waits for the first.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use chrono::Utc;
use uuid::Uuid;

use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::feed::position::FeedPosition;
use perennial_core_store::feed::reader::{
    read_feed, register_reader, Doorbell, FeedMaxLag, FeedPositionSaves, FeedRead, FeedReadContext,
    FeedReadRequest, FeedReaderName, FeedStart,
};
use perennial_core_store::feed::sequencer::{
    sequence_once, SequenceBatch, SequenceScope, SequencerOutcome,
};
use perennial_core_store::feed::support::{
    counter_next_position, event_of, feed_fixture, pending_groups, send_plain, sequenced_groups,
    write_group,
};
use perennial_core_store::test_support::partitions::covered_feed_leaf;
use perennial_core_store::test_support::TestDatabase;

/// How long the unrelated transaction of D1 stays open.
const D1_OPEN_SECONDS: u64 = 10;

/// How long a sequencer holds its transaction open in D4.
const D4_HOLD: Duration = Duration::from_millis(1_500);

/// The longest a writer or a tried sequencer may take while another sequencer
/// holds its transaction open.
const D4_NO_WAIT_LIMIT: Duration = Duration::from_secs(1);

async fn read_after(
    core: &perennial_core_db::db::CorePool,
    reader: &FeedReaderName,
    after: i64,
) -> Vec<i64> {
    let saves = FeedPositionSaves::of_design();
    let context = FeedReadContext {
        pool: core,
        log: StatementLog::Off,
        saves: &saves,
        doorbell: Doorbell::PollOnly,
    };
    let request = FeedReadRequest {
        name: reader,
        after: FeedPosition::end_of_group(after).expect("a position"),
        max_wait: Duration::ZERO,
        good_reads: perennial_core_store::broker::good_reads::GoodReads::default(),
    };
    match read_feed(&context, &request).await.expect("read") {
        FeedRead::Window { events, .. } => {
            let mut groups: Vec<i64> = events.iter().map(|item| item.position.group()).collect();
            groups.dedup();
            groups
        }
        FeedRead::Empty { .. } => Vec::new(),
    }
}

async fn register(core: &perennial_core_db::db::CorePool, name: &str) -> FeedReaderName {
    let reader = FeedReaderName::parse(name).expect("a name");
    let _registered = register_reader(
        core,
        StatementLog::Off,
        &reader,
        FeedStart::After(FeedPosition::BEFORE_THE_FIRST),
        FeedMaxLag::new(Duration::from_secs(3_600)).expect("a lag"),
    )
    .await
    .expect("register");
    reader
}

async fn sequence(core: &perennial_core_db::db::CorePool) -> SequencerOutcome {
    sequence_once(
        core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer")
}

#[tokio::test]
async fn demo_d1_an_open_transaction_with_an_xid_in_another_database_stalls_no_reader() {
    let fx = feed_fixture().await;
    let elsewhere = TestDatabase::create_empty().await;
    elsewhere
        .client()
        .batch_execute("CREATE TABLE unrelated (x int); BEGIN; INSERT INTO unrelated VALUES (1)")
        .await
        .expect("open a transaction with an xid in another database");
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let reader = register(&fx.core, "d1").await;
    let opened = Instant::now();
    let mut read_total = 0;
    let mut after = 0;
    for round in 1..=D1_OPEN_SECONDS {
        let _run = send_plain(&fx, &format!("round-{round}")).await;
        assert!(matches!(
            sequence(&fx.core).await,
            SequencerOutcome::Moved { .. }
        ));
        let positions = read_after(&fx.core, &reader, after).await;
        assert_eq!(
            positions.len(),
            1,
            "round {round}: the reader sees the group of the round at once"
        );
        after = *positions.last().expect("a position");
        read_total += positions.len();
        tokio::time::sleep(Duration::from_secs(1).saturating_sub(Duration::from_millis(50))).await;
    }
    assert!(opened.elapsed() >= Duration::from_secs(D1_OPEN_SECONDS - 1));
    let still_open: bool = elsewhere
        .client()
        .query_one("SELECT pg_current_xact_id_if_assigned() IS NOT NULL", &[])
        .await
        .expect("the other transaction")
        .get(0);
    assert!(
        still_open,
        "the unrelated transaction held its xid the whole time"
    );
    assert_eq!(read_total, 10);
    assert_eq!(pending_groups(&observer).await, 0);
    elsewhere
        .client()
        .batch_execute("ROLLBACK")
        .await
        .expect("close it");
}

#[tokio::test]
async fn demo_d2_commits_out_of_order_get_positions_in_commit_order_and_no_event_appears_below_a_read_position(
) {
    let fx = feed_fixture().await;
    let reader = register(&fx.core, "d2").await;
    let mut first_writer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let second_writer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let w1 = Uuid::new_v4();
    let w2 = Uuid::new_v4();
    let tx = first_writer.transaction().await.expect("W1 begins first");
    write_group(&tx, &[event_of(FeedEventKind::TaskRunSent, w1, Utc::now())]).await;
    write_group(
        &second_writer,
        &[event_of(FeedEventKind::TaskRunSent, w2, Utc::now())],
    )
    .await;
    assert!(matches!(
        sequence(&fx.core).await,
        SequencerOutcome::Moved { groups: 1, .. }
    ));
    let seen = read_after(&fx.core, &reader, 0).await;
    assert_eq!(seen, vec![1], "the reader reads W2, which committed first");
    tx.commit().await.expect("W1 commits last");
    assert!(matches!(
        sequence(&fx.core).await,
        SequencerOutcome::Moved { groups: 1, .. }
    ));
    let later = read_after(&fx.core, &reader, 1).await;
    assert_eq!(
        later,
        vec![2],
        "W1 got a position above the one the reader read"
    );
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let owners: Vec<(i64, Vec<u8>)> = observer
        .query(
            "SELECT position, events FROM perennial.perennial_feed_events ORDER BY position",
            &[],
        )
        .await
        .expect("read the feed")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert!(owners[0]
        .1
        .windows(16)
        .any(|window| window == w2.as_bytes()));
    assert!(owners[1]
        .1
        .windows(16)
        .any(|window| window == w1.as_bytes()));
}

#[tokio::test]
async fn demo_d3_a_failed_sequencer_and_a_missing_leaf_leave_every_group_pending() {
    let fx = feed_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    for _ in 0..3 {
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
    let failing = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let error = failing
        .batch_execute(
            "BEGIN; SET LOCAL synchronous_commit = on; SELECT perennial.perennial_feed_sequence(1000, 1000000, false); SELECT 1 / 0; COMMIT",
        )
        .await;
    assert!(error.is_err(), "an error inside the sequencer transaction");
    failing
        .batch_execute("ROLLBACK")
        .await
        .expect("end the failed transaction");
    assert_eq!(pending_groups(&observer).await, 3);
    assert_eq!(counter_next_position(&observer).await, Some(1));
    assert!(sequenced_groups(&observer).await.is_empty());
    assert!(matches!(
        sequence(&fx.core).await,
        SequencerOutcome::Moved { groups: 3, .. }
    ));

    // The fixture database holds a leaf of the design width; the missing leaf needs its own database.
    let own = perennial_core_store::test_support::installed_database().await;
    let core = session_core_pool_for_test_url(own.url(), 4);
    let _leaf = covered_feed_leaf(&core, 1, 5).await;
    let writer = own.connect().await;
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
    let refused = sequence_once(
        &core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await;
    assert!(refused.is_err(), "no leaf holds position 16");
    assert_eq!(pending_groups(&writer).await, 16);
    let _third = covered_feed_leaf(&core, 16, 5).await;
    assert!(matches!(
        sequence(&core).await,
        SequencerOutcome::Moved { groups: 16, .. }
    ));
    core.close();
}

#[tokio::test]
async fn demo_d4_a_second_sequencer_finds_the_lock_held_and_no_writer_waits_for_the_first() {
    let fx = feed_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    for _ in 0..3 {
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
    let first = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let held = tokio::spawn(async move {
        first
            .batch_execute(&format!(
                "BEGIN; SET LOCAL synchronous_commit = on; SELECT perennial.perennial_feed_sequence(1000, 1000000, false); \
                 SELECT pg_sleep({}); COMMIT",
                D4_HOLD.as_secs_f64()
            ))
            .await
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    let started = Instant::now();
    assert_eq!(
        sequence(&fx.core).await,
        SequencerOutcome::AnotherSequencerRuns
    );
    assert!(
        started.elapsed() < D4_NO_WAIT_LIMIT,
        "the tried sequencer waited"
    );
    let started = Instant::now();
    write_group(
        &observer,
        &[event_of(
            FeedEventKind::TaskRunSent,
            Uuid::new_v4(),
            Utc::now(),
        )],
    )
    .await;
    write_group(
        &observer,
        &[event_of(
            FeedEventKind::TaskRunSent,
            Uuid::new_v4(),
            Utc::now(),
        )],
    )
    .await;
    assert!(
        started.elapsed() < D4_NO_WAIT_LIMIT,
        "a writer waited for the sequencer"
    );
    held.await
        .expect("the task ends")
        .expect("the first sequencer commits");
    assert!(matches!(
        sequence(&fx.core).await,
        SequencerOutcome::Moved { groups: 2, .. }
    ));
    assert_dense_from_one(&observer, 5).await;
}

/// The feed holds positions 1 to `count` and no group waits.
async fn assert_dense_from_one(observer: &tokio_postgres::Client, count: i64) {
    let positions: Vec<i64> = sequenced_groups(observer)
        .await
        .iter()
        .map(|(p, _, _)| *p)
        .collect();
    assert_eq!(
        positions,
        (1..=count).collect::<Vec<i64>>(),
        "dense; the late writers have the higher positions"
    );
    assert_eq!(pending_groups(observer).await, 0);
}
