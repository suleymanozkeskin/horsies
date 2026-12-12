//! The readers on PostgreSQL: registration, unregistration, the read (window,
//! empty, gap, ahead of the feed, not registered), the page bound, the
//! doorbell, the saved position, and the text forms of the positions.

use std::time::{Duration, Instant};

use chrono::Utc;
use uuid::Uuid;

use super::packed::{FeedEventKind, PackedEvent};
use super::position::{FeedPosition, FeedPositionTextError};
use super::reader::{
    current_position, read_feed, read_feed_polling, register_reader, unregister_reader, Doorbell,
    FeedMaxLag, FeedMaxLagError, FeedPositionSaves, FeedRead, FeedReadContext, FeedReadError,
    FeedReadRequest, FeedReaderName, FeedReaderNameError, FeedRegisterError, FeedStart,
};
use super::sequencer::{sequence_once, SequenceBatch};
use super::support::{doorbell_subscription, event_of, feed_fixture, write_group};
use crate::broker::core_rows::StatementLog;
use crate::core::defaults::LOCK_NS_FEED_REGISTRY;
use crate::test_support::owed_notices::send_every_owed_notice;
use crate::test_support::task_send_fixture::TaskSendFixture;

fn name(text: &str) -> FeedReaderName {
    FeedReaderName::parse(text).expect("a reader name")
}

fn lag(seconds: u64) -> FeedMaxLag {
    FeedMaxLag::new(Duration::from_secs(seconds)).expect("a maximum lag")
}

async fn sequence(fx: &TaskSendFixture) {
    let _moved = sequence_once(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("the sequencer");
}

async fn write_groups(fx: &TaskSendFixture, groups: &[usize]) {
    let client = crate::test_support::connect(fx.pool.url()).await;
    for events in groups {
        let group: Vec<PackedEvent> = (0..*events)
            .map(|_| event_of(FeedEventKind::TaskRunSent, Uuid::new_v4(), Utc::now()))
            .collect();
        write_group(&client, &group).await;
    }
}

async fn read_now(
    fx: &TaskSendFixture,
    reader: &FeedReaderName,
    after: i64,
) -> Result<FeedRead, FeedReadError> {
    let saves = FeedPositionSaves::of_design();
    let context = FeedReadContext {
        pool: &fx.core,
        log: StatementLog::Off,
        saves: &saves,
        doorbell: Doorbell::PollOnly,
    };
    let request = FeedReadRequest {
        name: reader,
        after: FeedPosition::from_stored(after).expect("a position"),
        max_wait: Duration::ZERO,
    };
    read_feed(&context, &request).await
}

#[test]
fn a_reader_name_is_one_to_255_bytes_and_a_maximum_lag_is_at_least_one_minute() {
    assert_eq!(FeedReaderName::parse(""), Err(FeedReaderNameError::Empty));
    assert!(FeedReaderName::parse(&"n".repeat(255)).is_ok());
    assert_eq!(
        FeedReaderName::parse(&"n".repeat(256)),
        Err(FeedReaderNameError::TooLong { bytes: 256 })
    );
    assert_eq!(
        FeedMaxLag::new(Duration::from_secs(59)),
        Err(FeedMaxLagError::BelowMinimum {
            given: Duration::from_secs(59)
        })
    );
    assert!(FeedMaxLag::new(Duration::from_secs(60)).is_ok());
    assert!(
        FeedMaxLag::new(Duration::from_secs(365 * 86_400 * 10)).is_ok(),
        "no maximum of days"
    );
    assert!(matches!(
        FeedMaxLag::new(Duration::MAX),
        Err(FeedMaxLagError::OverStorageLimit { .. })
    ));
}

#[test]
fn a_feed_position_has_a_text_form_that_parses_back_and_refuses_other_text() {
    let position = FeedPosition::from_stored(123_456).expect("a position");
    let text = position.to_text().expect("the text form");
    assert!(text.starts_with("fp_"));
    assert_eq!(FeedPosition::parse(&text), Ok(position));
    assert_eq!(
        FeedPosition::parse(&FeedPosition::BEFORE_THE_FIRST.to_text().expect("text")),
        Ok(FeedPosition::BEFORE_THE_FIRST)
    );
    assert!(matches!(
        FeedPosition::parse("tr_AAAA"),
        Err(FeedPositionTextError::Form(_))
    ));
    assert!(matches!(
        FeedPosition::parse("not a position"),
        Err(FeedPositionTextError::Form(_))
    ));
    assert!(FeedPosition::from_stored(-1).is_err());
}

#[tokio::test]
async fn a_reader_registers_at_now_oldest_or_after_a_position_and_a_repeat_gives_the_stored_position(
) {
    let fx = feed_fixture().await;
    write_groups(&fx, &[1, 1, 1]).await;
    sequence(&fx).await;
    let now = register_reader(
        &fx.core,
        StatementLog::Off,
        &name("now"),
        FeedStart::Now,
        lag(60),
    )
    .await
    .expect("register at now");
    assert_eq!(now.position.get(), 3);
    assert!(!now.already_registered);
    let oldest = register_reader(
        &fx.core,
        StatementLog::Off,
        &name("oldest"),
        FeedStart::Oldest,
        lag(3_600),
    )
    .await
    .expect("register at the oldest");
    assert_eq!(
        oldest.position.get(),
        0,
        "nothing was dropped: stand before the first group"
    );
    let at = FeedPosition::from_stored(2).expect("a position");
    let after = register_reader(
        &fx.core,
        StatementLog::Off,
        &name("after"),
        FeedStart::After(at),
        lag(86_400),
    )
    .await
    .expect("register after a position");
    assert_eq!(after.position.get(), 2);
    let again = register_reader(
        &fx.core,
        StatementLog::Off,
        &name("after"),
        FeedStart::Now,
        lag(60),
    )
    .await
    .expect("register again");
    assert!(again.already_registered);
    assert_eq!(
        again.position.get(),
        2,
        "the stored position, not the new start"
    );
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let max_lag_seconds: f64 = observer
        .query_one(
            "SELECT extract(epoch FROM max_lag)::float8 FROM horsies.horsies_feed_readers WHERE name = 'after'",
            &[],
        )
        .await
        .expect("read the lag")
        .get(0);
    assert!(
        (max_lag_seconds - 86_400.0).abs() < 0.5,
        "the declared lag is unchanged"
    );
}

#[tokio::test]
async fn a_start_after_a_position_the_feed_never_gave_is_refused() {
    let fx = feed_fixture().await;
    write_groups(&fx, &[1]).await;
    sequence(&fx).await;
    let ahead = FeedPosition::from_stored(2).expect("a position");
    let refused = register_reader(
        &fx.core,
        StatementLog::Off,
        &name("ahead"),
        FeedStart::After(ahead),
        lag(60),
    )
    .await;
    assert!(
        matches!(
            refused,
            Err(FeedRegisterError::StartPositionOutOfRange {
                start: 2,
                lowest: 0,
                highest: 1
            })
        ),
        "got {refused:?}"
    );
}

#[tokio::test]
async fn unregister_removes_the_reader_and_an_unknown_name_is_already_absent() {
    let fx = feed_fixture().await;
    let reader = name("to-remove");
    let _registered = register_reader(
        &fx.core,
        StatementLog::Off,
        &reader,
        FeedStart::Now,
        lag(60),
    )
    .await
    .expect("register");
    let removed = unregister_reader(&fx.core, StatementLog::Off, &reader)
        .await
        .expect("unregister");
    assert!(!removed.already_absent);
    let again = unregister_reader(&fx.core, StatementLog::Off, &reader)
        .await
        .expect("unregister again");
    assert!(again.already_absent);
    let gone = read_now(&fx, &reader, 0).await;
    assert!(
        matches!(gone, Err(FeedReadError::ReaderNotRegistered { .. })),
        "got {gone:?}"
    );
}

#[tokio::test]
async fn unregister_waits_for_the_registry_lock_that_a_leaf_drop_decision_holds() {
    let fx = feed_fixture().await;
    let reader = name("locked");
    let _registered = register_reader(
        &fx.core,
        StatementLog::Off,
        &reader,
        FeedStart::Now,
        lag(60),
    )
    .await
    .expect("register");
    let holder = crate::test_support::connect(fx.pool.url()).await;
    holder
        .batch_execute(&format!(
            "BEGIN; SELECT pg_advisory_xact_lock({LOCK_NS_FEED_REGISTRY}, 0)"
        ))
        .await
        .expect("hold the registry lock");
    let hold = Duration::from_millis(400);
    let started = Instant::now();
    let (removed, ()) = tokio::join!(
        unregister_reader(&fx.core, StatementLog::Off, &reader),
        async {
            tokio::time::sleep(hold).await;
            holder.batch_execute("COMMIT").await.expect("release");
        }
    );
    assert!(!removed.expect("unregister").already_absent);
    assert!(
        started.elapsed() >= hold,
        "the unregister ran while the registry lock was held"
    );
}

#[tokio::test]
async fn a_read_returns_whole_groups_in_order_and_empty_when_none_follow() {
    let fx = feed_fixture().await;
    let reader = name("window");
    let _registered = register_reader(
        &fx.core,
        StatementLog::Off,
        &reader,
        FeedStart::Now,
        lag(60),
    )
    .await
    .expect("register");
    write_groups(&fx, &[2, 1, 3]).await;
    sequence(&fx).await;
    let FeedRead::Window {
        groups,
        last_position,
    } = read_now(&fx, &reader, 0).await.expect("read")
    else {
        panic!("expected a window");
    };
    let shape: Vec<(i64, usize)> = groups
        .iter()
        .map(|group| (group.position.get(), group.events.len()))
        .collect();
    assert_eq!(shape, vec![(1, 2), (2, 1), (3, 3)]);
    assert_eq!(last_position.get(), 3);
    let empty = read_now(&fx, &reader, 3).await.expect("read");
    assert_eq!(
        empty,
        FeedRead::Empty {
            position: last_position
        }
    );
    let FeedRead::Window { groups: tail, .. } = read_now(&fx, &reader, 1).await.expect("read")
    else {
        panic!("expected a window");
    };
    assert_eq!(
        tail.len(),
        2,
        "a position below the saved one reads again, never an error"
    );
}

#[tokio::test]
async fn a_window_holds_whole_groups_up_to_1000_events_and_the_first_group_always_fits() {
    let fx = feed_fixture().await;
    let reader = name("page");
    let _registered = register_reader(
        &fx.core,
        StatementLog::Off,
        &reader,
        FeedStart::Now,
        lag(60),
    )
    .await
    .expect("register");
    write_groups(&fx, &[600, 400, 1, 1_000, 1_000]).await;
    sequence(&fx).await;
    let mut after = 0;
    let mut windows = Vec::new();
    while let FeedRead::Window {
        groups,
        last_position,
    } = read_now(&fx, &reader, after).await.expect("read")
    {
        let events: usize = groups.iter().map(|group| group.events.len()).sum();
        windows.push((groups.len(), events));
        after = last_position.get();
    }
    assert_eq!(windows, vec![(2, 1_000), (1, 1), (1, 1_000), (1, 1_000)]);
}

#[tokio::test]
async fn a_read_ahead_of_the_feed_or_for_an_unknown_reader_or_below_the_dropped_groups_is_refused()
{
    let fx = feed_fixture().await;
    let reader = name("refusals");
    let _registered = register_reader(
        &fx.core,
        StatementLog::Off,
        &reader,
        FeedStart::Now,
        lag(60),
    )
    .await
    .expect("register");
    write_groups(&fx, &[1, 1, 1, 1]).await;
    sequence(&fx).await;
    let ahead = read_now(&fx, &reader, 5).await;
    assert!(
        matches!(
            ahead,
            Err(FeedReadError::PositionAheadOfFeed {
                after: 5,
                current: 4
            })
        ),
        "got {ahead:?}"
    );
    let unknown = read_now(&fx, &name("nobody"), 0).await;
    assert!(
        matches!(unknown, Err(FeedReadError::ReaderNotRegistered { .. })),
        "got {unknown:?}"
    );
    let observer = crate::test_support::connect(fx.pool.url()).await;
    observer
        .batch_execute("UPDATE horsies.horsies_feed_counter SET dropped_below = 3")
        .await
        .expect("drop groups 1 and 2");
    match read_now(&fx, &reader, 1).await {
        Err(FeedReadError::Gap {
            after: 1,
            resume_after,
        }) => {
            assert_eq!(resume_after.get(), 2);
            let FeedRead::Window { groups, .. } = read_now(&fx, &reader, resume_after.get())
                .await
                .expect("read")
            else {
                panic!("expected a window");
            };
            assert_eq!(groups.first().map(|group| group.position.get()), Some(3));
        }
        other => panic!("expected a gap, got {other:?}"),
    }
}

#[tokio::test]
async fn the_current_position_is_the_next_position_minus_one_and_zero_before_any_group() {
    let fx = feed_fixture().await;
    assert_eq!(
        current_position(&fx.core, StatementLog::Off)
            .await
            .expect("position")
            .get(),
        0
    );
    write_groups(&fx, &[1, 1]).await;
    sequence(&fx).await;
    assert_eq!(
        current_position(&fx.core, StatementLog::Off)
            .await
            .expect("position")
            .get(),
        2
    );
    let observer = crate::test_support::connect(fx.pool.url()).await;
    observer
        .batch_execute("DELETE FROM horsies.horsies_feed_counter")
        .await
        .expect("remove the counter row");
    assert_eq!(
        current_position(&fx.core, StatementLog::Off)
            .await
            .expect("position")
            .get(),
        0
    );
}

#[tokio::test]
async fn a_waiting_read_returns_after_the_wait_when_nothing_comes_and_soon_when_a_group_is_sequenced(
) {
    let fx = feed_fixture().await;
    let reader = name("waiter");
    let _registered = register_reader(
        &fx.core,
        StatementLog::Off,
        &reader,
        FeedStart::Now,
        lag(60),
    )
    .await
    .expect("register");
    let saves = FeedPositionSaves::of_design();
    let context = FeedReadContext {
        pool: &fx.core,
        log: StatementLog::Off,
        saves: &saves,
        doorbell: Doorbell::PollOnly,
    };
    let after = FeedPosition::BEFORE_THE_FIRST;
    let started = Instant::now();
    let empty = read_feed(
        &context,
        &FeedReadRequest {
            name: &reader,
            after,
            max_wait: Duration::from_millis(300),
        },
    )
    .await
    .expect("read");
    assert_eq!(empty, FeedRead::Empty { position: after });
    assert!(started.elapsed() >= Duration::from_millis(250));
    let writer = crate::test_support::connect(fx.pool.url()).await;
    let wait = FeedReadRequest {
        name: &reader,
        after,
        max_wait: Duration::from_secs(20),
    };
    let (read, ()) = tokio::join!(read_feed(&context, &wait), async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        write_group(
            &writer,
            &[event_of(
                FeedEventKind::TaskRunSent,
                Uuid::new_v4(),
                Utc::now(),
            )],
        )
        .await;
        sequence(&fx).await;
    });
    assert!(matches!(read.expect("read"), FeedRead::Window { .. }));
}

#[tokio::test]
async fn a_read_wakes_at_the_doorbell_notice_of_a_sequencer_before_its_next_poll() {
    let fx = feed_fixture().await;
    let reader = name("bell");
    let _registered = register_reader(
        &fx.core,
        StatementLog::Off,
        &reader,
        FeedStart::Now,
        lag(60),
    )
    .await
    .expect("register");
    let (_listener, subscription) = doorbell_subscription(fx.pool.url()).await;
    let saves = FeedPositionSaves::of_design();
    let context = FeedReadContext {
        pool: &fx.core,
        log: StatementLog::Off,
        saves: &saves,
        doorbell: Doorbell::Subscribed(&subscription),
    };
    let writer = crate::test_support::connect(fx.pool.url()).await;
    write_group(
        &writer,
        &[event_of(
            FeedEventKind::TaskRunSent,
            Uuid::new_v4(),
            Utc::now(),
        )],
    )
    .await;
    let request = FeedReadRequest {
        name: &reader,
        after: FeedPosition::BEFORE_THE_FIRST,
        max_wait: Duration::from_secs(20),
    };
    let started = Instant::now();
    // The poll interval is longer than the wait: only the notice can wake the
    // read before its wait ends.
    let (read, ()) = tokio::join!(
        read_feed_polling(&context, &request, Duration::from_secs(3_600)),
        async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            sequence(&fx).await;
            send_every_owed_notice(&fx.pool).await;
        }
    );
    assert!(matches!(read.expect("read"), FeedRead::Window { .. }));
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the read woke at the notice, not at its poll or at the end of its wait"
    );
}

#[tokio::test]
async fn a_saved_position_only_moves_up_and_a_lost_save_only_reads_the_groups_again() {
    let fx = feed_fixture().await;
    let reader = name("saver");
    let _registered = register_reader(
        &fx.core,
        StatementLog::Off,
        &reader,
        FeedStart::Now,
        lag(60),
    )
    .await
    .expect("register");
    write_groups(&fx, &[1, 1, 1]).await;
    sequence(&fx).await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let stored = || async {
        let position: i64 = observer
            .query_one(
                "SELECT position FROM horsies.horsies_feed_readers WHERE name = 'saver'",
                &[],
            )
            .await
            .expect("read the reader")
            .get(0);
        position
    };
    assert_eq!(
        stored().await,
        1,
        "registered at now: the next position is 1"
    );
    let _read = read_now(&fx, &reader, 3).await.expect("read");
    assert_eq!(
        stored().await,
        4,
        "reading after position 3 acknowledges it: the next position is 4"
    );
    let _older = read_now(&fx, &reader, 1).await.expect("read");
    assert_eq!(
        stored().await,
        4,
        "an older `after` never moves the stored position down"
    );
    observer
        .batch_execute("UPDATE horsies.horsies_feed_readers SET position = 1 WHERE name = 'saver'")
        .await
        .expect("lose the save");
    let FeedRead::Window { groups, .. } = read_now(&fx, &reader, 0).await.expect("read") else {
        panic!("expected a window");
    };
    assert_eq!(
        groups.len(),
        3,
        "nothing was lost: the groups are read again"
    );
}
