//! The feed calls of the app of a test runtime and its sequencer pass, on
//! PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};

use super::tests::{app_call, app_call_within, idle, runtime_on, send_echo, SHORT_GIVE_UP_MICROS};
use super::*;
use crate::client::operation_tests::wire_support::{answered, refused};
use perennial_core_model::core::id_texts::FeedPositionText;
use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
use perennial_core_store::history::commands::CoverageOptions;
use perennial_core_store::test_support::TestDatabase;

const READER: &str = "feed.reader";
const ONE_HOUR_MICROS: i64 = 3_600_000_000;

/// A runtime whose feed has its counter row and its first leaves. The install
/// seeds the counter row; the seed here is the same statement, so it does
/// nothing where the install did it.
async fn runtime_with_feed(database: &TestDatabase) -> TestRuntime {
    let runtime = runtime_on(database).await;
    database
        .client()
        .batch_execute(
            "INSERT INTO perennial.perennial_feed_counter (next_position, dropped_below, pending_from, open_xact_ids, whole_look_at) \
             VALUES (1, 1, pg_current_xact_id()::text::bigint, '{}', '-infinity') ON CONFLICT ((true)) DO NOTHING",
        )
        .await
        .expect("seed the feed counter");
    let pools = runtime.control_pools().expect("pools");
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
        .query_one("SELECT count(*) FROM perennial.perennial_feed_pending", &[])
        .await
        .expect("count the pending groups")
        .get(0)
}

fn register_args(start: &str) -> Value {
    json!({"name": READER, "start": {"kind": start}, "max_lag": ONE_HOUR_MICROS})
}

fn text_of(position: FeedPositionText) -> String {
    position.to_text().expect("a position has a text form")
}

async fn register(runtime: &TestRuntime, start: &str) -> Value {
    answered(app_call(runtime, "register_feed_reader", register_args(start), &[]).await).0
}

async fn unregister(runtime: &TestRuntime) -> Value {
    answered(
        app_call(
            runtime,
            "unregister_feed_reader",
            json!({"name": READER}),
            &[],
        )
        .await,
    )
    .0
}

async fn position(runtime: &TestRuntime) -> Value {
    answered(app_call(runtime, "read_feed_position", json!({}), &[]).await).0
}

/// A reader registers, a stepped runtime sequences the groups of a send, the
/// reader reads them, and the unregistration removes the reader.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_reader_reads_the_groups_that_the_steps_of_the_runtime_sequenced() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_with_feed(&database).await;

    let registered = register(&runtime, "now").await;
    assert_eq!(registered["already_registered"], false, "{registered}");
    assert_eq!(
        registered["position"],
        text_of(FeedPositionText::end_of_group(0))
    );
    assert_eq!(
        position(&runtime).await,
        json!(text_of(FeedPositionText::end_of_group(0)))
    );

    let _id = send_echo(&runtime, b"1").await;
    assert!(
        pending_groups(&database).await > 0,
        "the send wrote a group"
    );
    idle(&runtime).await;
    assert_eq!(pending_groups(&database).await, 0, "the steps sequenced it");

    let latest = position(&runtime).await;
    let read_args = json!({
        "name": READER,
        "after": text_of(FeedPositionText::end_of_group(0)),
        "max_wait": 1_000_000,
    });
    let (read, _) = answered(app_call(&runtime, "read_feed", read_args.clone(), &[]).await);
    assert_eq!(read["kind"], "window", "{read}");
    assert_eq!(read["last_position"], latest);
    assert!(!read["events"].as_array().expect("events").is_empty());

    assert_eq!(register(&runtime, "now").await["already_registered"], true);
    assert_eq!(unregister(&runtime).await["already_absent"], false);
    assert_eq!(unregister(&runtime).await["already_absent"], true);
    let record = refused(app_call(&runtime, "read_feed", read_args, &[]).await);
    assert_eq!(record["subject"]["call"], "READ_FEED", "{record}");
    runtime.close().await.expect("close");
}

/// A lost reply of a feed call commits the call and answers
/// `OutcomeUnknownCallAgain`; the same call, repeated, finds the state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_reply_of_a_feed_call_answers_call_again_and_the_repeat_finds_the_state() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_with_feed(&database).await;

    runtime.lose_reply_until_give_up(CallName::RegisterFeedReader);
    let lost = refused(
        app_call_within(
            &runtime,
            "register_feed_reader",
            register_args("now"),
            &[],
            Some(SHORT_GIVE_UP_MICROS),
        )
        .await,
    );
    assert_eq!(lost["class"], "OutcomeUnknownCallAgain", "{lost}");
    assert_eq!(register(&runtime, "now").await["already_registered"], true);

    runtime.lose_reply_until_give_up(CallName::FeedPosition);
    let lost_position = refused(
        app_call_within(
            &runtime,
            "read_feed_position",
            json!({}),
            &[],
            Some(SHORT_GIVE_UP_MICROS),
        )
        .await,
    );
    assert_eq!(lost_position["class"], "Transient", "{lost_position}");
    assert_eq!(
        lost_position["code"], "DATABASE_CONNECTION_LOST",
        "a lost read answers the lost connection: {lost_position}"
    );
    assert_eq!(
        position(&runtime).await,
        json!(text_of(FeedPositionText::end_of_group(0)))
    );

    runtime.lose_reply_until_give_up(CallName::UnregisterFeedReader);
    let lost_removal = refused(
        app_call_within(
            &runtime,
            "unregister_feed_reader",
            json!({"name": READER}),
            &[],
            Some(SHORT_GIVE_UP_MICROS),
        )
        .await,
    );
    assert_eq!(
        lost_removal["class"], "OutcomeUnknownCallAgain",
        "{lost_removal}"
    );
    assert_eq!(unregister(&runtime).await["already_absent"], true);
    runtime.close().await.expect("close");
}
