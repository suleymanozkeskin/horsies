//! Test support of the feed tests: the fixture, the production-shaped group
//! writer, and reads of the feed tables.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use tokio_postgres::{Client, GenericClient};
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::pools::core_pool_for_test_url;
use crate::feed::decode::{decode_event, needs_of, read_facts, NameCache};
use crate::feed::event::FeedEvent;
use crate::feed::packed::{decode_group, encode_event, PackedEvent};
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::events::feed_codes::FeedEventKind;

/// The task of the fixture that has no run limit.
pub(crate) const PLAIN_TASK: &str = "plain_task";

/// The fixture: one registered worker (the counter row exists), the test
/// clock, and the feed leaves of the design width that cover position 1.
pub(crate) async fn feed_fixture() -> TaskSendFixture {
    TaskSendFixture::new().await
}

/// A send item of [`PLAIN_TASK`] in the 14-day class of the fixture.
pub(crate) fn plain_item(fx: &TaskSendFixture, tag: &str) -> TaskSendItem {
    TaskSendItem::new(PLAIN_TASK, fx.period_14d_class, tag.as_bytes().to_vec())
}

/// Sends one task run through the production send. The statement writes its
/// feed group in the same statement. Returns the task run.
pub(crate) async fn send_plain(fx: &TaskSendFixture, tag: &str) -> Uuid {
    send_plain_on(&fx.core, fx.period_14d_class, tag).await
}

/// Sends one task run of [`PLAIN_TASK`] on `pool` in retention class `class`.
pub(crate) async fn send_plain_on(
    pool: &perennial_core_db::db::CorePool,
    class: i16,
    tag: &str,
) -> Uuid {
    let item = TaskSendItem::new(PLAIN_TASK, class, tag.as_bytes().to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send");
    let answer = send_task(
        pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("the send");
    match answer.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other @ SendItemOutcome::Replayed { .. } => {
            panic!("expected a new task run, got {other:?}")
        }
    }
}

/// One event of the given kind with plausible head fields: the subject, no
/// other, no data, no reason.
pub(crate) fn event_of(kind: FeedEventKind, subject: Uuid, at: DateTime<Utc>) -> PackedEvent {
    PackedEvent {
        kind,
        subject: Some(subject),
        other: None,
        code: 1,
        detail: 1,
        number: 1,
        at,
        data: Vec::new(),
        reason: None,
    }
}

static WRITE_GROUP_SQL: &str = "INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
     VALUES (pg_current_xact_id()::text::bigint, nextval('perennial.perennial_feed_pending_seq'), $1, $2)";

/// Writes one group row for `events`, as a writing statement does: the
/// transaction id of the session's transaction, the next place in it, and the
/// packed events in order. The caller owns the transaction (an autocommit
/// statement is one transaction).
pub(crate) async fn write_group<C: GenericClient>(client: &C, events: &[PackedEvent]) {
    let mut bytes = Vec::new();
    for event in events {
        bytes.extend(encode_event(event).expect("an event within the maxima"));
    }
    let count = i16::try_from(events.len()).expect("a group of at most 1,000 events");
    let _written = client
        .execute(WRITE_GROUP_SQL, &[&count, &bytes])
        .await
        .expect("write a feed group");
}

/// The count of group rows that wait for the sequencer.
pub(crate) async fn pending_groups(client: &Client) -> i64 {
    client
        .query_one("SELECT count(*) FROM perennial.perennial_feed_pending", &[])
        .await
        .expect("count the pending groups")
        .get(0)
}

/// One sequenced group row: position, writing transaction, event count.
pub(crate) async fn sequenced_groups(client: &Client) -> Vec<(i64, i64, i16)> {
    client
        .query(
            "SELECT position, xact_id, event_count FROM perennial.perennial_feed_events ORDER BY position",
            &[],
        )
        .await
        .expect("read the sequenced groups")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

/// The next position of the counter; `None`: no counter row.
pub(crate) async fn counter_next_position(client: &Client) -> Option<i64> {
    client
        .query_opt(
            "SELECT next_position FROM perennial.perennial_feed_counter",
            &[],
        )
        .await
        .expect("read the counter")
        .map(|row| row.get(0))
}

/// The packed events of every pending group of the database at `url`, in the
/// order of their groups. A group that does not decode is a defect of the
/// writer under test.
pub(crate) async fn pending_packed_events(url: &str) -> Vec<PackedEvent> {
    let client = crate::test_support::connect(url).await;
    let rows = client
        .query(
            "SELECT event_count, events FROM perennial.perennial_feed_pending ORDER BY xact_id, seq",
            &[],
        )
        .await
        .expect("read the pending groups");
    rows.iter()
        .flat_map(|row| {
            let count: i16 = row.get("event_count");
            let bytes: Vec<u8> = row.get("events");
            decode_group(&bytes, count).expect("a pending group decodes")
        })
        .collect()
}

/// The typed events of every pending group of the database at `url`, with real
/// registry reads. A packed event that does not decode is a defect of the
/// writer under test.
pub(crate) async fn pending_typed_events(url: &str) -> Vec<FeedEvent> {
    let packed = pending_packed_events(url).await;
    let pool = core_pool_for_test_url(url);
    let facts = read_facts(
        &pool,
        crate::broker::core_rows::StatementLog::Off,
        &NameCache::default(),
        &needs_of(&packed),
    )
    .await
    .expect("read the facts of the pending events");
    packed
        .iter()
        .map(|event| {
            decode_event(event, &facts)
                .unwrap_or_else(|error| panic!("the writer wrote {event:?}: {error}"))
        })
        .collect()
}

/// Asserts that no field of `events` is absent: every field of the typed event
/// is known. A production writer packs every fact of its event, so no event
/// answers `NotPacked` or `FactRowGone`.
pub(crate) fn assert_every_field_known(events: &[FeedEvent]) {
    for event in events {
        let printed = format!("{event:?}");
        assert!(
            !printed.contains("NotPacked") && !printed.contains("FactRowGone"),
            "a field of the event is absent: {event:?}"
        );
    }
}

/// The typed events of every pending group of the database at `url`, after
/// asserting that every field is known.
pub(crate) async fn assert_pending_events_known(url: &str) -> Vec<FeedEvent> {
    let events = pending_typed_events(url).await;
    assert!(!events.is_empty(), "the writer under test wrote no event");
    assert_every_field_known(&events);
    events
}
