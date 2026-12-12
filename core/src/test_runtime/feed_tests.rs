//! The feed calls of a test runtime and its sequencer pass, on PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::tests::{idle, runtime_on, send_echo};
use super::*;
use crate::broker::partition_maintenance::ensure_partition_coverage;
use crate::broker::repeat::FeedPositionText;
use crate::core::history::commands::CoverageOptions;
use crate::test_support::TestDatabase;

const READER: &str = "feed.reader";
const LAG: Duration = Duration::from_secs(3_600);

/// A runtime whose feed has its counter row and its first leaves. The install
/// seeds the counter row; the seed here is the same statement, so it does
/// nothing where the install did it.
async fn runtime_with_feed(database: &TestDatabase) -> TestRuntime {
    let runtime = runtime_on(database).await;
    database
        .client()
        .batch_execute(
            "INSERT INTO horsies.horsies_feed_counter (next_position, dropped_below) \
             VALUES (1, 1) ON CONFLICT ((true)) DO NOTHING",
        )
        .await
        .expect("seed the feed counter");
    let pools = runtime
        .control_pools(CallName::FeedPosition)
        .expect("pools");
    ensure_partition_coverage(
        pools.pools().main(),
        StatementLog::Off,
        &CoverageOptions::default(),
    )
    .await
    .expect("cover the feed leaves");
    runtime
}

async fn pending_groups(database: &TestDatabase) -> i64 {
    database
        .client()
        .query_one("SELECT count(*) FROM horsies.horsies_feed_pending", &[])
        .await
        .expect("count the pending groups")
        .get(0)
}

/// A reader registers, a stepped runtime sequences the groups of a send, the
/// reader reads them, and the unregistration removes the reader.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_reader_reads_the_groups_that_the_steps_of_the_runtime_sequenced() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_with_feed(&database).await;

    let registered = runtime
        .register_feed_reader(READER, FeedStartAt::Oldest, LAG)
        .await
        .expect("register");
    assert_eq!(
        registered,
        FeedReaderRegistered {
            position: FeedPositionText::end_of_group(0),
            already_registered: false
        }
    );
    assert_eq!(
        runtime.feed_position().await.expect("position"),
        FeedPositionText::end_of_group(0)
    );

    let _id = send_echo(&runtime, b"1").await;
    assert!(
        pending_groups(&database).await > 0,
        "the send wrote a group"
    );
    idle(&runtime).await;
    assert_eq!(pending_groups(&database).await, 0, "the steps sequenced it");

    let position = runtime.feed_position().await.expect("position");
    assert!(position.group >= 1, "the feed has a group: {position:?}");
    let read = runtime
        .read_feed(READER, FeedPositionText::end_of_group(0), Duration::ZERO)
        .await
        .expect("read");
    let FeedWindowRead::Window {
        events,
        last_position,
    } = read
    else {
        panic!("the read of a feed with groups is a window: {read:?}");
    };
    assert_eq!(last_position, position);
    assert!(!events.is_empty());

    let again = runtime
        .register_feed_reader(READER, FeedStartAt::Now, LAG)
        .await
        .expect("register again");
    assert!(again.already_registered);
    let removed = runtime
        .unregister_feed_reader(READER)
        .await
        .expect("remove");
    assert!(!removed.already_absent);
    let removed_again = runtime
        .unregister_feed_reader(READER)
        .await
        .expect("remove");
    assert!(removed_again.already_absent);
    let refused = runtime
        .read_feed(READER, FeedPositionText::end_of_group(0), Duration::ZERO)
        .await;
    assert!(
        matches!(refused, Err(CallError::Refused { .. })),
        "{refused:?}"
    );
    runtime.close().await.expect("close");
}

/// A lost reply of a feed call commits the call and answers
/// `OutcomeUnknownCallAgain`; the same call, repeated, finds the state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_reply_of_a_feed_call_answers_call_again_and_the_repeat_finds_the_state() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_with_feed(&database).await;

    runtime
        .lose_next_reply(CallName::RegisterFeedReader)
        .expect("armed");
    let lost = runtime
        .register_feed_reader(READER, FeedStartAt::Now, LAG)
        .await;
    assert!(
        matches!(
            lost,
            Err(CallError::OutcomeUnknownCallAgain {
                call: CallName::RegisterFeedReader
            })
        ),
        "{lost:?}"
    );
    let repeat = runtime
        .register_feed_reader(READER, FeedStartAt::Now, LAG)
        .await
        .expect("the repeat");
    assert!(repeat.already_registered, "the first call had committed");

    runtime
        .lose_next_reply(CallName::FeedPosition)
        .expect("armed");
    let lost_position = runtime.feed_position().await;
    assert!(
        matches!(
            lost_position,
            Err(CallError::OutcomeUnknownCallAgain {
                call: CallName::FeedPosition
            })
        ),
        "{lost_position:?}"
    );
    assert_eq!(
        runtime.feed_position().await.expect("the repeat"),
        FeedPositionText::end_of_group(0)
    );

    runtime
        .lose_next_reply(CallName::UnregisterFeedReader)
        .expect("armed");
    assert!(runtime.unregister_feed_reader(READER).await.is_err());
    let removed = runtime
        .unregister_feed_reader(READER)
        .await
        .expect("repeat");
    assert!(removed.already_absent, "the first call had committed");

    runtime.lose_next_reply(CallName::ReadFeed).expect("armed");
    let lost_read = runtime
        .read_feed("none", FeedPositionText::end_of_group(0), Duration::ZERO)
        .await;
    assert!(
        matches!(lost_read, Err(CallError::Refused { .. })),
        "a refused call is not a lost reply: {lost_read:?}"
    );
    runtime.close().await.expect("close");
}
