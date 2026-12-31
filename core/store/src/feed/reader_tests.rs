//! The readers on PostgreSQL: registration, unregistration, the read (window,
//! empty, gap, ahead of the feed, not registered), the page bound, the
//! doorbell, the saved position, and the text forms of the positions.

use std::time::{Duration, Instant};

use chrono::Utc;
use uuid::Uuid;

use super::packed::PackedEvent;
use super::position::{FeedPosition, FeedPositionTextError};
use super::reader::{
    current_position, read_feed, read_feed_polling, register_reader, unregister_reader, Doorbell,
    FeedMaxLag, FeedMaxLagError, FeedPositionSaves, FeedRead, FeedReadContext, FeedReadError,
    FeedReadRequest, FeedReaderName, FeedReaderNameError, FeedRegisterError, FeedStart,
    PositionedEvent,
};
use super::sequencer::{sequence_once, SequenceBatch, SequenceScope};
use super::support::{event_of, feed_fixture, write_group};
use crate::broker::core_rows::StatementLog;
use crate::broker::process_listener::ProcessListener;
use crate::test_support::owed_notices::send_every_owed_notice;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_db::db::ConnectPurpose;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;
use perennial_core_model::core::defaults::LOCK_NS_FEED_REGISTRY;
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_model::refusal::TextHasNul;

fn name(text: &str) -> FeedReaderName {
    FeedReaderName::parse(text).expect("a reader name")
}

fn lag(seconds: u64) -> FeedMaxLag {
    FeedMaxLag::new(Duration::from_secs(seconds)).expect("a maximum lag")
}

async fn sequence(fx: &TaskSendFixture) {
    let _moved = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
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

fn end_of(group: i64) -> FeedPosition {
    FeedPosition::end_of_group(group).expect("a position")
}

fn event_at(group: i64, index: u16) -> FeedPosition {
    FeedPosition::of_event(group, index).expect("a position")
}

async fn read_now(
    fx: &TaskSendFixture,
    reader: &FeedReaderName,
    after: i64,
) -> Result<FeedRead, FeedReadError> {
    read_after(fx, reader, end_of(after)).await
}

async fn read_after(
    fx: &TaskSendFixture,
    reader: &FeedReaderName,
    after: FeedPosition,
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
        after,
        max_wait: Duration::ZERO,
        good_reads: crate::broker::good_reads::GoodReads::default(),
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
    let nul = FeedReaderName::parse("a\0b").expect_err("a NUL character");
    assert_eq!(nul, FeedReaderNameError::HasNul(TextHasNul { offset: 1 }));
    assert_eq!(nul.invalid_call(), InvalidCallCode::TextHasNul);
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
    let position = FeedPosition::end_of_group(123_456).expect("a position");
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
    assert!(FeedPosition::end_of_group(-1).is_err());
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
    assert_eq!(now.position, end_of(3));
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
        oldest.position,
        end_of(0),
        "nothing was dropped: stand before the first group"
    );
    let at = FeedPosition::end_of_group(2).expect("a position");
    let after = register_reader(
        &fx.core,
        StatementLog::Off,
        &name("after"),
        FeedStart::After(at),
        lag(86_400),
    )
    .await
    .expect("register after a position");
    assert_eq!(after.position, end_of(2));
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
        again.position,
        end_of(2),
        "the stored position, not the new start"
    );
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let max_lag_seconds: f64 = observer
        .query_one(
            "SELECT extract(epoch FROM max_lag)::float8 FROM perennial.perennial_feed_readers WHERE name = 'after'",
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

/// A maximum lag with a part below a microsecond has no stored form and is
/// refused, never rounded; a lag of whole microseconds is stored exactly,
/// also above the range where a float of seconds loses microseconds.
#[test]
fn a_maximum_lag_is_whole_microseconds() {
    let part = Duration::from_secs(60) + Duration::from_nanos(1);
    assert_eq!(
        FeedMaxLag::new(part),
        Err(FeedMaxLagError::NotWholeMicroseconds { given: part })
    );
    assert!(FeedMaxLag::new(Duration::from_secs(60) + Duration::from_micros(1)).is_ok());
}

#[tokio::test]
async fn a_registered_maximum_lag_is_stored_in_whole_microseconds() {
    let fx = feed_fixture().await;
    let given = Duration::from_secs(400 * 365 * 86_400) + Duration::from_micros(1);
    register_reader(
        &fx.core,
        StatementLog::Off,
        &name("exact"),
        FeedStart::Now,
        FeedMaxLag::new(given).expect("a maximum lag"),
    )
    .await
    .expect("register");
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let stored: i64 = observer
        .query_one(
            "SELECT round(extract(epoch FROM max_lag)::numeric * 1000000)::int8 \
             FROM perennial.perennial_feed_readers WHERE name = 'exact'",
            &[],
        )
        .await
        .expect("read the lag")
        .get(0);
    assert_eq!(
        u64::try_from(stored).ok(),
        u64::try_from(given.as_micros()).ok()
    );
}

#[tokio::test]
async fn a_start_after_a_position_the_feed_never_gave_is_refused() {
    let fx = feed_fixture().await;
    write_groups(&fx, &[1]).await;
    sequence(&fx).await;
    let ahead = FeedPosition::end_of_group(2).expect("a position");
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
            Err(FeedRegisterError::StartPositionOutOfRange { start, lowest, highest })
                if start == end_of(2) && lowest == end_of(0) && highest == end_of(1)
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
    let ((removed, unregister_ended_at), commit_issued_at) = tokio::join!(
        async {
            let removed = unregister_reader(&fx.core, StatementLog::Off, &reader).await;
            (removed, Instant::now())
        },
        async {
            tokio::time::sleep(hold).await;
            let issued_at = Instant::now();
            holder.batch_execute("COMMIT").await.expect("release");
            issued_at
        }
    );
    assert!(!removed.expect("unregister").already_absent);
    assert!(
        unregister_ended_at >= commit_issued_at,
        "the unregister call ended before the holder released the registry lock"
    );
}

#[tokio::test]
async fn a_read_returns_events_in_order_and_empty_when_none_follow() {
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
        events,
        last_position,
    } = read_now(&fx, &reader, 0).await.expect("read")
    else {
        panic!("expected a window");
    };
    assert_eq!(
        group_shape(&events),
        vec![(1, 2), (2, 1), (3, 3)],
        "the events of a window are in feed order, grouped by their group"
    );
    assert_eq!(last_position, end_of(3));
    let empty = read_now(&fx, &reader, 3).await.expect("read");
    assert_eq!(
        empty,
        FeedRead::Empty {
            position: last_position
        }
    );
    let FeedRead::Window { events: tail, .. } = read_now(&fx, &reader, 1).await.expect("read")
    else {
        panic!("expected a window");
    };
    assert_eq!(
        group_shape(&tail),
        vec![(2, 1), (3, 3)],
        "a position below the saved one reads again, never an error"
    );
}

/// The groups of the events of a window with the count of the events of each:
/// `(group, events)` in order.
fn group_shape(events: &[PositionedEvent]) -> Vec<(i64, usize)> {
    let mut shape: Vec<(i64, usize)> = Vec::new();
    for item in events {
        match shape.last_mut() {
            Some((group, count)) if *group == item.position.group() => *count += 1,
            Some(_) | None => shape.push((item.position.group(), 1)),
        }
    }
    shape
}

#[tokio::test]
async fn a_window_holds_at_most_1000_events_and_a_group_over_the_bound_is_cut_into_windows() {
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
    let mut after = end_of(0);
    let mut windows = Vec::new();
    while let FeedRead::Window {
        events,
        last_position,
    } = read_after(&fx, &reader, after).await.expect("read")
    {
        windows.push(group_shape(&events));
        after = last_position;
    }
    assert_eq!(
        windows,
        vec![
            vec![(1, 600), (2, 400)],
            vec![(3, 1), (4, 999)],
            vec![(4, 1), (5, 999)],
            vec![(5, 1)],
        ],
        "every window but the last holds 1,000 events; a window starts and ends inside a group"
    );
}

#[tokio::test]
async fn a_window_cut_inside_a_group_ends_at_the_event_that_the_next_read_follows() {
    let fx = feed_fixture().await;
    let reader = name("cut");
    let _registered = register_reader(
        &fx.core,
        StatementLog::Off,
        &reader,
        FeedStart::Now,
        lag(60),
    )
    .await
    .expect("register");
    write_groups(&fx, &[600, 600]).await;
    sequence(&fx).await;
    let FeedRead::Window {
        events,
        last_position,
    } = read_now(&fx, &reader, 0).await.expect("read")
    else {
        panic!("expected a window");
    };
    assert_eq!(group_shape(&events), vec![(1, 600), (2, 400)]);
    assert_eq!(last_position, event_at(2, 399));
    assert_eq!(events[0].position, event_at(1, 0));
    assert_eq!(events[599].position, end_of(1), "the last event of a group");
    assert_eq!(events[600].position, event_at(2, 0));
    let FeedRead::Window {
        events: rest,
        last_position: rest_last,
    } = read_after(&fx, &reader, last_position).await.expect("read")
    else {
        panic!("expected a window");
    };
    assert_eq!(group_shape(&rest), vec![(2, 200)]);
    assert_eq!(
        rest[0].position,
        event_at(2, 400),
        "resumes at the next event"
    );
    assert_eq!(
        rest_last,
        end_of(2),
        "the last event of a group has the position at the end of its group"
    );
}

#[tokio::test]
async fn a_reader_that_saves_the_position_of_an_event_and_crashes_resumes_at_the_next_event() {
    let fx = feed_fixture().await;
    let reader = name("crash");
    let _registered = register_reader(
        &fx.core,
        StatementLog::Off,
        &reader,
        FeedStart::Now,
        lag(60),
    )
    .await
    .expect("register");
    write_groups(&fx, &[5, 3]).await;
    sequence(&fx).await;
    let FeedRead::Window { events, .. } = read_now(&fx, &reader, 0).await.expect("read") else {
        panic!("expected a window");
    };
    assert_eq!(events.len(), 8);
    let handled: Vec<Uuid> = events[..3]
        .iter()
        .map(|item| item.event.subject.expect("a subject"))
        .collect();
    let saved = events[2].position;
    assert_eq!(saved, event_at(1, 2));
    // The reader process crashes here: it restarts and passes the saved
    // position of the last event that it handled.
    let text = saved.to_text().expect("the text form");
    let restored = FeedPosition::parse(&text).expect("the saved position");
    let FeedRead::Window {
        events: resumed, ..
    } = read_after(&fx, &reader, restored).await.expect("read")
    else {
        panic!("expected a window");
    };
    let resumed_subjects: Vec<Uuid> = resumed
        .iter()
        .map(|item| item.event.subject.expect("a subject"))
        .collect();
    let all_subjects: Vec<Uuid> = events
        .iter()
        .map(|item| item.event.subject.expect("a subject"))
        .collect();
    assert_eq!(
        [handled, resumed_subjects].concat(),
        all_subjects,
        "no event is skipped and none is read twice"
    );
    assert_eq!(group_shape(&resumed), vec![(1, 2), (2, 3)]);
}

#[tokio::test]
async fn a_start_inside_a_group_resumes_at_the_next_event_and_one_past_the_group_is_refused() {
    let fx = feed_fixture().await;
    write_groups(&fx, &[4, 2]).await;
    sequence(&fx).await;
    let inside = register_reader(
        &fx.core,
        StatementLog::Off,
        &name("inside"),
        FeedStart::After(event_at(1, 1)),
        lag(60),
    )
    .await
    .expect("register inside a group");
    assert_eq!(inside.position, event_at(1, 1));
    let FeedRead::Window { events, .. } = read_after(&fx, &name("inside"), inside.position)
        .await
        .expect("read")
    else {
        panic!("expected a window");
    };
    assert_eq!(group_shape(&events), vec![(1, 2), (2, 2)]);
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let stored: i64 = observer
        .query_one(
            "SELECT position FROM perennial.perennial_feed_readers WHERE name = 'inside'",
            &[],
        )
        .await
        .expect("read the reader")
        .get(0);
    assert_eq!(
        stored, 1,
        "the watermark keeps the group that the reader is inside"
    );
    for refused in [
        event_at(1, 3),
        event_at(1, 9),
        event_at(3, 0),
        event_at(0, 0),
    ] {
        let answer = register_reader(
            &fx.core,
            StatementLog::Off,
            &name("refused"),
            FeedStart::After(refused),
            lag(60),
        )
        .await;
        assert!(
            matches!(
                answer,
                Err(FeedRegisterError::StartPositionOutOfRange { start, .. }) if start == refused
            ),
            "{refused}: {answer:?}"
        );
    }
    let past_end = read_after(&fx, &name("inside"), event_at(2, 1)).await;
    assert!(
        matches!(
            past_end,
            Err(FeedReadError::PositionPastGroupEnd { event_count: 2, .. })
        ),
        "{past_end:?}"
    );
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
            Err(FeedReadError::PositionAheadOfFeed { after, current: 4 }) if after == end_of(5)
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
        .batch_execute("UPDATE perennial.perennial_feed_counter SET dropped_below = 3")
        .await
        .expect("drop groups 1 and 2");
    match read_now(&fx, &reader, 1).await {
        Err(FeedReadError::Gap {
            after,
            resume_after,
        }) if after == end_of(1) => {
            assert_eq!(resume_after, end_of(2));
            let FeedRead::Window { events, .. } =
                read_after(&fx, &reader, resume_after).await.expect("read")
            else {
                panic!("expected a window");
            };
            assert_eq!(events.first().map(|item| item.position.group()), Some(3));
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
            .expect("position"),
        end_of(0)
    );
    write_groups(&fx, &[1, 1]).await;
    sequence(&fx).await;
    assert_eq!(
        current_position(&fx.core, StatementLog::Off)
            .await
            .expect("position"),
        end_of(2)
    );
    let observer = crate::test_support::connect(fx.pool.url()).await;
    observer
        .batch_execute("DELETE FROM perennial.perennial_feed_counter")
        .await
        .expect("remove the counter row");
    assert_eq!(
        current_position(&fx.core, StatementLog::Off)
            .await
            .expect("position"),
        end_of(0)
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
            good_reads: crate::broker::good_reads::GoodReads::default(),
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
        good_reads: crate::broker::good_reads::GoodReads::default(),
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
    let listener = ProcessListener::on_session_url(
        fx.pool.url(),
        DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    );
    let saves = FeedPositionSaves::of_design();
    let context = FeedReadContext {
        pool: &fx.core,
        log: StatementLog::Off,
        saves: &saves,
        doorbell: Doorbell::ProcessListener(&listener),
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
        good_reads: crate::broker::good_reads::GoodReads::default(),
    };
    let started = Instant::now();
    // The poll interval is longer than the wait: only the notice can wake the
    // read before its wait ends.
    let (read, ()) = tokio::join!(
        read_feed_polling(&context, &request, Duration::from_secs(3_600)),
        async {
            perennial_core_db::db_test_support::listening::until_the_wait_listens(fx.pool.url())
                .await;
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
async fn a_read_with_no_listener_still_advances_at_its_poll_interval() {
    let fx = feed_fixture().await;
    let reader = name("down");
    let _registered = register_reader(
        &fx.core,
        StatementLog::Off,
        &reader,
        FeedStart::Now,
        lag(60),
    )
    .await
    .expect("register");
    let listener = ProcessListener::without_session_url();
    let saves = FeedPositionSaves::of_design();
    let context = FeedReadContext {
        pool: &fx.core,
        log: StatementLog::Off,
        saves: &saves,
        doorbell: Doorbell::ProcessListener(&listener),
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
        good_reads: crate::broker::good_reads::GoodReads::default(),
    };
    let started = Instant::now();
    // The listener refuses every subscription and no notice is sent: only the
    // poll can find the group.
    let (read, ()) = tokio::join!(
        read_feed_polling(&context, &request, Duration::from_millis(100)),
        async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            sequence(&fx).await;
        }
    );
    assert!(matches!(read.expect("read"), FeedRead::Window { .. }));
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the read found the group at a poll, not at the end of its wait"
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
                "SELECT position FROM perennial.perennial_feed_readers WHERE name = 'saver'",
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
        .batch_execute(
            "UPDATE perennial.perennial_feed_readers SET position = 1 WHERE name = 'saver'",
        )
        .await
        .expect("lose the save");
    let FeedRead::Window { events, .. } = read_now(&fx, &reader, 0).await.expect("read") else {
        panic!("expected a window");
    };
    assert_eq!(
        events.len(),
        3,
        "nothing was lost: the events are read again"
    );
}
