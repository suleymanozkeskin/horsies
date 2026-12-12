//! The sequencer on PostgreSQL: dense positions, the tried lock, a failed
//! transaction, a missing counter row (the loss that the counter row seed
//! guards), the doorbell notice, and the batch.

use chrono::Utc;
use uuid::Uuid;

use super::packed::FeedEventKind;
use super::sequencer::{
    sequence_once, sequence_until_idle, IdleStop, SequenceBatch, SequencerAnswer,
    SequencerAnswerOutsideCatalog, SequencerError, SequencerOutcome,
};
use super::support::{
    counter_next_position, event_of, feed_fixture, pending_groups, sequenced_groups, write_group,
};
use crate::broker::core_rows::StatementLog;
use crate::core::history::ddl::runtime_names::feed_leaf_name;
use crate::test_support::owed_notices::send_every_owed_notice;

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
    assert!(matches!(moved, SequencerOutcome::Moved { groups: 3, .. }));
}

#[tokio::test]
async fn with_no_counter_row_every_pending_group_stays_pending_and_the_row_makes_them_move() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    observer
        .batch_execute("DELETE FROM horsies.horsies_feed_counter")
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
            "INSERT INTO horsies.horsies_feed_counter (next_position, dropped_below) VALUES (1, 1)",
        )
        .await
        .expect("seed the counter row");
    let moved = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("the sequencer");
    assert!(matches!(moved, SequencerOutcome::Moved { groups: 4, .. }));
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
            "ALTER TABLE horsies.{} ADD CONSTRAINT feed_test_refuses CHECK (position < 0)",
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
            "ALTER TABLE horsies.{} DROP CONSTRAINT feed_test_refuses",
            leaf.as_str()
        ))
        .await
        .expect("restore the leaf");
    let moved = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("the sequencer");
    assert!(matches!(moved, SequencerOutcome::Moved { groups: 3, .. }));
}

#[tokio::test]
async fn a_sequencer_that_moves_groups_owes_one_doorbell_notice_and_one_that_moves_none_owes_none()
{
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    write_n_groups(&observer, 6).await;
    let before: i64 = observer
        .query_one(
            "SELECT count(*) FROM horsies.horsies_notice_outbox WHERE channel = $1",
            &[&crate::core::defaults::FEED_DOORBELL_CHANNEL],
        )
        .await
        .expect("count")
        .get(0);
    let moved = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("the sequencer");
    assert!(matches!(moved, SequencerOutcome::Moved { groups: 6, .. }));
    let payloads: Vec<String> = observer
        .query(
            "SELECT payload FROM horsies.horsies_notice_outbox WHERE channel = $1",
            &[&crate::core::defaults::FEED_DOORBELL_CHANNEL],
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
            "SELECT count(*) FROM horsies.horsies_notice_outbox WHERE channel = $1",
            &[&crate::core::defaults::FEED_DOORBELL_CHANNEL],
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
    use crate::broker::client_family::ClientFamily;
    use crate::broker::migrations::{install_schema_on, InstallLockPlan};
    use crate::test_support::TestDatabase;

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
            "SELECT dropped_below FROM horsies.horsies_feed_counter",
            &[],
        )
        .await
        .expect("read the counter row")
        .get(0);
    assert_eq!(dropped_below, 1);
    let answer: i32 = client
        .query_one("SELECT horsies.horsies_feed_sequence(10)", &[])
        .await
        .expect("sequence an empty feed")
        .get(0);
    assert_eq!(answer, 0, "no pending group, and the row is not missing");
}
