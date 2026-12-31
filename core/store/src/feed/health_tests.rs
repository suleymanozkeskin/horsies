//! The lag facts: the age of a pending group, the pending read, and the reader ages.

use std::time::{Duration, Instant};

use chrono::Utc;
use uuid::Uuid;

use super::health::{
    read_lag_facts, read_pending, PendingAge, PendingGroups, PendingSnapshot, ReaderLagFact,
};
use super::reader::{register_reader, FeedMaxLag, FeedReaderName, FeedStart};
use super::sequencer::{sequence_once, SequenceBatch, SequenceScope};
use super::support::{event_of, feed_fixture, write_group};
use crate::broker::core_rows::StatementLog;
use perennial_core_model::events::feed_codes::FeedEventKind;

fn snapshot(oldest: Option<i64>) -> PendingSnapshot {
    PendingSnapshot {
        groups: PendingGroups::Exactly(u64::from(oldest.is_some())),
        oldest_pending_xact_id: oldest,
        next_xact_id: 1_000,
        open_xact_ids: Vec::new(),
        whole_look_due: false,
    }
}

#[test]
fn the_age_of_a_pending_group_counts_from_the_first_read_that_can_have_seen_it() {
    let start = Instant::now();
    let after = |seconds| start + Duration::from_secs(seconds);
    let mut age = PendingAge::default();
    let mut read = |oldest, next_xact_id, open_xact_ids, second| {
        let read = PendingSnapshot {
            next_xact_id,
            open_xact_ids,
            ..snapshot(oldest)
        };
        age.observe(&read, after(second)).as_secs()
    };
    assert_eq!(read(Some(10), 20, vec![15], 0), 0, "the first sight");
    assert_eq!(read(Some(10), 30, vec![], 3), 3, "the same group");
    assert_eq!(
        read(Some(19), 40, vec![], 4),
        4,
        "another group that also waited at the first read: the sequencer is too slow"
    );
    assert_eq!(
        read(Some(15), 50, vec![], 6),
        0,
        "its transaction was open at the first read"
    );
    assert_eq!(read(Some(60), 70, vec![], 8), 0, "every older group moved");
    assert_eq!(read(None, 80, vec![], 9), 0, "nothing waits");
    assert_eq!(read(Some(60), 90, vec![], 10), 0, "a new wait");
}

/// A group that came with the dump of another server can have an id that this server has not
/// given yet. It waits like any other.
#[test]
fn a_group_with_an_id_of_another_server_gets_older_too() {
    let start = Instant::now();
    let mut age = PendingAge::default();
    let of_a_dump = snapshot(Some(5_000_000_000));
    assert_eq!(age.observe(&of_a_dump, start), Duration::ZERO);
    let later = start + Duration::from_secs(11);
    assert_eq!(age.observe(&of_a_dump, later), Duration::from_secs(11));
}

#[test]
fn a_reader_is_past_its_maximum_lag_when_its_position_is_older() {
    let fact = |age: u64| ReaderLagFact {
        name: "r".to_owned(),
        next_position: 1,
        moved_at: Utc::now(),
        position_age: Duration::from_secs(age),
        max_lag: Duration::from_secs(60),
    };
    assert!(!fact(60).is_past_max_lag());
    assert!(fact(61).is_past_max_lag());
}

#[tokio::test]
async fn the_lag_facts_count_the_pending_groups_the_current_position_and_each_reader_age() {
    let fx = feed_fixture().await;
    let writer = crate::test_support::connect(fx.pool.url()).await;
    for _ in 0..3 {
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
    let pending = read_pending(&fx.core, StatementLog::Off)
        .await
        .expect("pending");
    assert_eq!(pending.groups, PendingGroups::Exactly(3));
    assert!(pending.oldest_pending_xact_id.is_some());
    let _moved = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    let name = FeedReaderName::parse("lagging").expect("a name");
    let lag = FeedMaxLag::new(Duration::from_secs(60)).expect("a lag");
    let _registered = register_reader(&fx.core, StatementLog::Off, &name, FeedStart::Oldest, lag)
        .await
        .expect("register");
    writer
        .batch_execute(
            "UPDATE perennial.perennial_feed_readers SET moved_at = moved_at - interval '5 minutes'",
        )
        .await
        .expect("age the reader");
    let facts = read_lag_facts(&fx.core, StatementLog::Off)
        .await
        .expect("facts");
    assert_eq!(facts.pending.groups, PendingGroups::Exactly(0));
    assert_eq!(facts.pending.oldest_pending_xact_id, None);
    assert_eq!(facts.current_position.group(), 3);
    assert!(facts.newest_sequenced_at.is_some());
    let [reader] = facts.readers.as_slice() else {
        panic!("one reader, got {:?}", facts.readers);
    };
    assert_eq!(reader.name, "lagging");
    assert_eq!(reader.max_lag, Duration::from_secs(60));
    assert!(
        reader.position_age >= Duration::from_secs(299),
        "age {:?}",
        reader.position_age
    );
    assert!(reader.is_past_max_lag());
    assert!(!facts.readers_truncated);
}
