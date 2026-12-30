//! The sequencer on PostgreSQL: dense positions, the tried lock, a failed
//! transaction, a missing counter row (the loss that the counter row seed
//! guards), the doorbell notice, and the batch.

use chrono::Utc;
use uuid::Uuid;

use super::sequencer::{
    sequence_once, sequence_until_idle, IdleStop, SequenceBatch, SequencerAnswer,
    SequencerAnswerOutsideCatalog, SequencerError, SequencerOutcome,
};
use super::support::{
    counter_next_position, event_of, feed_fixture, pending_groups, sequenced_groups, write_group,
};
use crate::broker::core_rows::StatementLog;
use crate::history::ddl::runtime_names::feed_leaf_name;
use crate::test_support::owed_notices::send_every_owed_notice;
use crate::test_support::queue_plans::PLANNERS;
use perennial_core_db::db::KEPT_SESSION_SETUP_SQL;
use perennial_core_model::events::feed_codes::FeedEventKind;

async fn write_n_groups(client: &tokio_postgres::Client, count: usize) {
    for _ in 0..count {
        write_group(
            client,
            &[event_of(
                FeedEventKind::TaskRunSent,
                Uuid::new_v4(),
                Utc::now(),
            )],
        )
        .await;
    }
}

#[test]
fn a_sequencer_batch_is_one_to_the_design_maximum() {
    assert!(SequenceBatch::new(0).is_err());
    assert!(SequenceBatch::new(1).is_ok());
    assert!(SequenceBatch::new(1_000).is_ok());
    assert!(SequenceBatch::new(1_001).is_err());
}

#[test]
fn every_answer_of_the_sequence_function_is_one_closed_outcome() {
    assert_eq!(
        SequencerAnswer::from_stored(-2),
        Ok(SequencerAnswer::CounterRowMissing)
    );
    assert_eq!(
        SequencerAnswer::from_stored(-1),
        Ok(SequencerAnswer::AnotherSequencerRuns)
    );
    assert_eq!(
        SequencerAnswer::from_stored(0),
        Ok(SequencerAnswer::NothingPending)
    );
    assert_eq!(
        SequencerAnswer::from_stored(7),
        Ok(SequencerAnswer::Moved { groups: 7 })
    );
    assert_eq!(
        SequencerAnswer::from_stored(-3),
        Err(SequencerAnswerOutsideCatalog { answer: -3 })
    );
}

#[tokio::test]
async fn a_sequencer_moves_every_pending_group_with_dense_positions_and_the_next_has_nothing_to_move(
) {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    write_n_groups(&observer, 5).await;
    let moved = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("the sequencer");
    assert_eq!(
        moved,
        SequencerOutcome::Moved {
            groups: 5,
            last_position: 5
        },
        "the last position is the position of the fifth group"
    );
    let positions: Vec<i64> = sequenced_groups(&observer)
        .await
        .iter()
        .map(|(position, _, _)| *position)
        .collect();
    assert_eq!(positions, vec![1, 2, 3, 4, 5]);
    assert_eq!(pending_groups(&observer).await, 0);
    assert_eq!(counter_next_position(&observer).await, Some(6));
    let again = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("the sequencer");
    assert_eq!(again, SequencerOutcome::NothingPending);
}

#[tokio::test]
async fn a_sequencer_that_finds_the_lock_held_writes_nothing_and_the_next_one_moves_the_groups() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    write_n_groups(&observer, 3).await;
    let holder = crate::test_support::connect(fx.pool.url()).await;
    holder
        .batch_execute("BEGIN; SELECT pg_advisory_xact_lock(1213354831, 0)")
        .await
        .expect("the holder takes the sequencer lock");
    let tried = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("the sequencer");
    assert_eq!(tried, SequencerOutcome::AnotherSequencerRuns);
    assert_eq!(pending_groups(&observer).await, 3);
    assert!(sequenced_groups(&observer).await.is_empty());
    holder.batch_execute("ROLLBACK").await.expect("release");
    let moved = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("the sequencer");
    assert!(
        matches!(moved, SequencerOutcome::Moved { groups: 3, .. }),
        "{moved:?}"
    );
}

#[tokio::test]
async fn with_no_counter_row_every_pending_group_stays_pending_and_the_row_makes_them_move() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    observer
        .batch_execute("DELETE FROM perennial.perennial_feed_counter")
        .await
        .expect("remove the counter row");
    write_n_groups(&observer, 4).await;
    let first = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("the sequencer");
    assert_eq!(first, SequencerOutcome::CounterRowMissing);
    assert_eq!(pending_groups(&observer).await, 4, "no group was deleted");
    assert!(sequenced_groups(&observer).await.is_empty());
    observer
        .batch_execute(
            "INSERT INTO perennial.perennial_feed_counter (next_position, dropped_below) VALUES (1, 1)",
        )
        .await
        .expect("seed the counter row");
    let moved = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("the sequencer");
    assert!(
        matches!(moved, SequencerOutcome::Moved { groups: 4, .. }),
        "{moved:?}"
    );
    assert_eq!(sequenced_groups(&observer).await.len(), 4);
}

#[tokio::test]
async fn a_failed_sequencer_transaction_leaves_every_group_pending_and_the_counter_unchanged() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    write_n_groups(&observer, 3).await;
    // A leaf that refuses every insert: the sequencer statement fails inside
    // its transaction.
    let leaf = feed_leaf_name(1).expect("a leaf name");
    observer
        .batch_execute(&format!(
            "ALTER TABLE perennial.{} ADD CONSTRAINT feed_test_refuses CHECK (position < 0)",
            leaf.as_str()
        ))
        .await
        .expect("make the leaf refuse inserts");
    let failed = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None).await;
    assert!(
        matches!(failed, Err(SequencerError::NotCommitted(_))),
        "got {failed:?}"
    );
    let check = crate::test_support::connect(fx.pool.url()).await;
    assert_eq!(pending_groups(&check).await, 3);
    assert_eq!(counter_next_position(&check).await, Some(1));
    check
        .batch_execute(&format!(
            "ALTER TABLE perennial.{} DROP CONSTRAINT feed_test_refuses",
            leaf.as_str()
        ))
        .await
        .expect("restore the leaf");
    let moved = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("the sequencer");
    assert!(
        matches!(moved, SequencerOutcome::Moved { groups: 3, .. }),
        "{moved:?}"
    );
}

#[tokio::test]
async fn a_sequencer_that_moves_groups_owes_one_doorbell_notice_and_one_that_moves_none_owes_none()
{
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    write_n_groups(&observer, 6).await;
    let before: i64 = observer
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = $1",
            &[&perennial_core_model::core::defaults::FEED_DOORBELL_CHANNEL],
        )
        .await
        .expect("count")
        .get(0);
    let moved = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("the sequencer");
    assert!(
        matches!(moved, SequencerOutcome::Moved { groups: 6, .. }),
        "{moved:?}"
    );
    let payloads: Vec<String> = observer
        .query(
            "SELECT payload FROM perennial.perennial_notice_outbox WHERE channel = $1",
            &[&perennial_core_model::core::defaults::FEED_DOORBELL_CHANNEL],
        )
        .await
        .expect("read the outbox")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(before, 0);
    assert_eq!(
        payloads,
        vec!["6".to_owned()],
        "one notice, the last position"
    );
    let none = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("the sequencer");
    assert_eq!(none, SequencerOutcome::NothingPending);
    let after: i64 = observer
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = $1",
            &[&perennial_core_model::core::defaults::FEED_DOORBELL_CHANNEL],
        )
        .await
        .expect("count")
        .get(0);
    assert_eq!(after, 1, "a sequencer that moved nothing owes no notice");
    send_every_owed_notice(&fx.pool).await;
}

#[tokio::test]
async fn a_batch_takes_whole_writing_transactions_oldest_first_and_their_groups_stay_contiguous() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let mut writer = crate::test_support::connect(fx.pool.url()).await;
    for _ in 0..3 {
        let tx = writer.transaction().await.expect("begin");
        write_group(
            &tx,
            &[event_of(
                FeedEventKind::TaskRunSent,
                Uuid::new_v4(),
                Utc::now(),
            )],
        )
        .await;
        write_group(
            &tx,
            &[event_of(
                FeedEventKind::WorkflowRunEvent,
                Uuid::new_v4(),
                Utc::now(),
            )],
        )
        .await;
        tx.commit().await.expect("commit");
    }
    let batch = SequenceBatch::new(2).expect("a batch of 2");
    let first = sequence_once(&fx.core, StatementLog::Off, batch, None)
        .await
        .expect("the sequencer");
    assert_eq!(
        first,
        SequencerOutcome::Moved {
            groups: 4,
            last_position: 4
        },
        "2 transactions, 2 groups each"
    );
    let groups = sequenced_groups(&observer).await;
    assert_eq!(groups.len(), 4);
    assert_eq!(
        groups[0].1, groups[1].1,
        "the two groups of one transaction are adjacent"
    );
    assert_eq!(groups[2].1, groups[3].1);
    assert!(groups[0].1 < groups[2].1, "oldest transaction first");
    assert_eq!(pending_groups(&observer).await, 2);
}

#[tokio::test]
async fn sequencing_until_idle_counts_the_moved_groups_and_stops_when_nothing_is_pending() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    write_n_groups(&observer, 7).await;
    let batch = SequenceBatch::new(2).expect("a batch of 2");
    let idle = sequence_until_idle(&fx.core, StatementLog::Off, batch, None)
        .await
        .expect("sequence until idle");
    assert_eq!(idle.groups_moved, 7);
    assert_eq!(idle.stopped_by, IdleStop::NothingPending);
    assert_eq!(
        idle.passes, 5,
        "four passes of up to 2, then one that finds none"
    );
}

#[tokio::test]
async fn the_install_writes_the_counter_row_so_a_group_before_any_registration_is_sequenced() {
    use crate::broker::migrations::{install_schema_on, InstallLockPlan};
    use crate::test_support::TestDatabase;
    use perennial_core_model::core::client_family::ClientFamily;

    let database = TestDatabase::create_empty().await;
    let pool = crate::broker::pools::core_pool_for_test_url(database.url());
    install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("install the baseline");
    let client = database.client();
    assert_eq!(
        counter_next_position(client).await,
        Some(1),
        "the install holds the one counter row at position 1"
    );
    let dropped_below: i64 = client
        .query_one(
            "SELECT dropped_below FROM perennial.perennial_feed_counter",
            &[],
        )
        .await
        .expect("read the counter row")
        .get(0);
    assert_eq!(dropped_below, 1);
    let answer: i32 = client
        .query_one("SELECT perennial.perennial_feed_sequence(10)", &[])
        .await
        .expect("sequence an empty feed")
        .get(0);
    assert_eq!(answer, 0, "no pending group, and the row is not missing");
}

/// The writing transactions of [`write_interleaved_groups`], and the groups of each.
const TRANSACTIONS: i32 = 100;
const GROUPS_EACH: i32 = 3;
/// The transactions that one sequence of these tests takes.
const TAKEN: i32 = 60;

/// Leaves [`GROUPS_EACH`] groups of each of [`TRANSACTIONS`] transactions pending, each with
/// other bytes. The rows of one transaction are not beside each other in the table.
async fn write_interleaved_groups(client: &tokio_postgres::Client) {
    client
        .batch_execute(&format!(
            "INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
             SELECT 1 + g % {TRANSACTIONS}, nextval('perennial.perennial_feed_pending_seq'), 1, \
                    overlay(decode(repeat('00', 58), 'hex') PLACING int8send(g) FROM 3 FOR 8) \
             FROM generate_series(1, {TRANSACTIONS} * {GROUPS_EACH}) g"
        ))
        .await
        .expect("write the groups of many transactions");
}

/// The groups that wait at the last `ANALYZE` of [`ANALYZED_WHILE_ALMOST_EMPTY`].
const LEFT_AT_ANALYZE: i64 = 5;

/// The table after a quiet moment: many pages, and statistics that expect five groups. A join
/// of the taken transactions with the table reads the whole table for each of them then.
const ANALYZED_WHILE_ALMOST_EMPTY: &str = "\
     ALTER TABLE perennial.perennial_feed_pending SET (autovacuum_enabled = off); \
     INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
     SELECT 1000000 + g, g, 1, decode(repeat('00', 58), 'hex') FROM generate_series(1, 20000) g; \
     DELETE FROM perennial.perennial_feed_pending WHERE xact_id > 1000005; \
     ANALYZE perennial.perennial_feed_pending";

/// The table of the pending groups has no index, so each read of it is a read of the whole
/// table: one to find the oldest transactions, one to delete their groups, for a batch of any
/// size.
#[tokio::test]
async fn a_sequence_reads_the_pending_groups_two_times_for_a_batch_of_many_transactions() {
    let fx = feed_fixture().await;
    let writer = crate::test_support::connect(fx.pool.url()).await;
    writer
        .batch_execute(ANALYZED_WHILE_ALMOST_EMPTY)
        .await
        .expect("statistics of a quiet moment");
    let state = writer
        .query_one(
            "SELECT reltuples::bigint, relpages FROM pg_class \
             WHERE oid = 'perennial.perennial_feed_pending'::regclass",
            &[],
        )
        .await
        .expect("read the statistics");
    let (rows, pages): (i64, i32) = (state.get(0), state.get(1));
    assert!(
        rows == LEFT_AT_ANALYZE && pages > 100,
        "the statistics are not those of a quiet moment: {rows} rows on {pages} pages"
    );
    write_interleaved_groups(&writer).await;
    for planner in PLANNERS {
        // The counters hold what this session read, so each planner gets a session of its own.
        let session = crate::test_support::connect(fx.pool.url()).await;
        session
            .batch_execute(&format!("{KEPT_SESSION_SETUP_SQL}; {planner}; BEGIN"))
            .await
            .expect("begin in a session of the core");
        let moved: i32 = session
            .query_one("SELECT perennial.perennial_feed_sequence($1)", &[&TAKEN])
            .await
            .expect("sequence")
            .get(0);
        let read = session
            .query_one(
                "SELECT seq_scan, seq_tup_read FROM pg_stat_xact_user_tables \
                 WHERE schemaname = 'perennial' AND relname = 'perennial_feed_pending'",
                &[],
            )
            .await
            .expect("the reads of the transaction");
        session.batch_execute("ROLLBACK").await.expect("roll back");
        let pending = i64::from(TRANSACTIONS * GROUPS_EACH) + LEFT_AT_ANALYZE;
        assert_eq!(moved, TAKEN * GROUPS_EACH, "{planner}");
        assert_eq!(
            (read.get::<_, i64>(0), read.get::<_, i64>(1)),
            (2, 2 * pending),
            "{planner}: the reads of the table and the rows that they gave"
        );
    }
}

/// Two sequences move the groups in the order of the transactions and, in one transaction, in
/// the order of its writes, whatever the order of the rows in the table. The first one takes
/// the groups of the oldest transactions, and all groups of each.
#[tokio::test]
async fn the_groups_get_their_positions_by_transaction_and_place_across_two_batches() {
    let fx = feed_fixture().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    write_interleaved_groups(&client).await;
    let expected: Vec<(i64, Vec<u8>)> = client
        .query(
            "SELECT xact_id, events FROM perennial.perennial_feed_pending ORDER BY xact_id, seq",
            &[],
        )
        .await
        .expect("read the pending groups")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();

    let mut moved = Vec::new();
    for _batch in 0..2 {
        let row = client
            .query_one("SELECT perennial.perennial_feed_sequence($1)", &[&TAKEN])
            .await
            .expect("sequence");
        moved.push(row.get::<_, i32>(0));
    }

    let left = TRANSACTIONS - TAKEN;
    assert_eq!(moved, [TAKEN * GROUPS_EACH, left * GROUPS_EACH]);
    let sequenced = client
        .query(
            "SELECT position, xact_id, events FROM perennial.perennial_feed_events ORDER BY position",
            &[],
        )
        .await
        .expect("read the sequenced groups");
    let positions: Vec<i64> = sequenced.iter().map(|row| row.get(0)).collect();
    let groups: Vec<(i64, Vec<u8>)> = sequenced
        .iter()
        .map(|row| (row.get(1), row.get(2)))
        .collect();
    let count = i64::from(TRANSACTIONS * GROUPS_EACH);
    assert_eq!(positions, (1..=count).collect::<Vec<i64>>());
    assert_eq!(groups, expected);
    assert_eq!(pending_groups(&client).await, 0);
}
