//! The lag facts: the stall rule, the pending read, and the reader ages.

use std::time::Duration;

use chrono::Utc;
use uuid::Uuid;

use super::health::{
    decide_sequencer_stall, read_lag_facts, read_pending, PendingGroups, PendingSnapshot,
    ReaderLagFact, SequencerStall,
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
    }
}

#[test]
fn the_stall_rule_names_a_group_that_is_still_pending_after_the_interval() {
    assert_eq!(
        decide_sequencer_stall(&snapshot(None), &snapshot(Some(5))),
        SequencerStall::NothingPending
    );
    assert_eq!(
        decide_sequencer_stall(&snapshot(Some(5)), &snapshot(None)),
        SequencerStall::Moving
    );
    assert_eq!(
        decide_sequencer_stall(&snapshot(Some(5)), &snapshot(Some(9))),
        SequencerStall::Moving,
        "a newer group only: the oldest moved"
    );
    assert_eq!(
        decide_sequencer_stall(&snapshot(Some(5)), &snapshot(Some(5))),
        SequencerStall::Stalled
    );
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
