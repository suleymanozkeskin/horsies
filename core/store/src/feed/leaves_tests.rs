//! The served drop of a feed leaf with registered readers: a leaf of
//! sequenced groups drops only when every reader passed it or its maximum lag
//! passed, and a reader below the dropped groups gets a gap at its next read.

use std::time::Duration;

use chrono::Utc;
use uuid::Uuid;

use super::position::FeedPosition;
use super::reader::{
    read_feed, register_reader, Doorbell, FeedMaxLag, FeedPositionSaves, FeedRead, FeedReadContext,
    FeedReadError, FeedReadRequest, FeedReaderName, FeedStart,
};
use super::sequencer::{sequence_once, SequenceBatch, SequenceScope, SequencerOutcome};
use super::support::{event_of, write_group};
use crate::broker::core_rows::StatementLog;
use crate::broker::partition_maintenance::drop_expired_feed_leaves;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::history::commands::DropOptions;
use crate::history::outcomes::FeedLeafDropOutcome;
use crate::test_support::partitions::covered_feed_leaf;
use perennial_core_model::events::feed_codes::FeedEventKind;

const LEAF_WIDTH: i64 = 10;

#[tokio::test]
async fn a_leaf_drops_after_keep_when_every_reader_passed_it_or_its_maximum_lag_passed_and_a_reader_below_gets_a_gap(
) {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    let leaf = covered_feed_leaf(&core, 1, LEAF_WIDTH).await;
    assert_eq!((leaf.lower_position, leaf.upper_position), (1, 11));
    let writer = crate::test_support::connect(pool.url()).await;
    for _ in 0..LEAF_WIDTH {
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
    let moved = sequence_once(
        &core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    assert!(
        matches!(moved, SequencerOutcome::Moved { groups: 10, .. }),
        "{moved:?}"
    );
    let slow = FeedReaderName::parse("slow").expect("a name");
    let fast = FeedReaderName::parse("fast").expect("a name");
    let minute = FeedMaxLag::new(Duration::from_secs(60)).expect("a lag");
    let _slow = register_reader(&core, StatementLog::Off, &slow, FeedStart::Oldest, minute)
        .await
        .expect("register the slow reader");
    let _fast = register_reader(&core, StatementLog::Off, &fast, FeedStart::Oldest, minute)
        .await
        .expect("register the fast reader");
    let keep_nothing = DropOptions {
        feed_keep: Duration::ZERO,
        ..DropOptions::default()
    };
    // The feed drop computes its cutoffs from the clock of retention, which a drop pass writes first.
    let _clock = crate::history::retention_clock::count_time_of_retention(
        &core,
        StatementLog::Off,
        Duration::ZERO,
    )
    .await
    .expect("write the clock of retention");
    let blocked = drop_expired_feed_leaves(&core, StatementLog::Off, &keep_nothing)
        .await
        .expect("the drop pass");
    assert!(
        blocked.is_empty(),
        "both readers are below the leaf and inside their lag: {blocked:?}"
    );
    writer
        .batch_execute(
            "UPDATE perennial.perennial_feed_readers SET position = 11 WHERE name = 'fast'; \
             UPDATE perennial.perennial_feed_events SET sequenced_at = sequenced_at - interval '2 minutes'",
        )
        .await
        .expect("the fast reader passes the leaf and the groups age past the slow reader's lag");
    let dropped = drop_expired_feed_leaves(&core, StatementLog::Off, &keep_nothing)
        .await
        .expect("the drop pass");
    assert!(
        matches!(
            dropped.as_slice(),
            [FeedLeafDropOutcome::Dropped {
                lower_position: 1,
                upper_position: 11,
                ..
            }]
        ),
        "the slow reader's lag passed: {dropped:?}"
    );
    let saves = FeedPositionSaves::of_design();
    let context = FeedReadContext {
        pool: &core,
        log: StatementLog::Off,
        saves: &saves,
        doorbell: Doorbell::PollOnly,
    };
    let below = read_feed(
        &context,
        &FeedReadRequest {
            name: &slow,
            after: FeedPosition::BEFORE_THE_FIRST,
            max_wait: Duration::ZERO,
            good_reads: crate::broker::good_reads::GoodReads::default(),
        },
    )
    .await;
    match below {
        Err(FeedReadError::Gap { resume_after, .. }) => assert_eq!(resume_after.group(), 10),
        other => panic!("expected a gap, got {other:?}"),
    }
    let past = read_feed(
        &context,
        &FeedReadRequest {
            name: &fast,
            after: FeedPosition::end_of_group(10).expect("a position"),
            max_wait: Duration::ZERO,
            good_reads: crate::broker::good_reads::GoodReads::default(),
        },
    )
    .await
    .expect("the fast reader reads");
    assert!(matches!(past, FeedRead::Empty { .. }));
    core.close();
}
