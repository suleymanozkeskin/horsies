//! Post-commit owed notices: `perennial_owe_notice`, the drain
//! `perennial_send_owed_notices`, the bound of the outbox, and verifying that
//! the drain is the only function of the schema that calls `pg_notify`.
//!
//! - One statement of a client calls `pg_notify` too: the second statement of
//!   a send of one item (`broker::send_in_one_statement`). It runs after the
//!   commit of its send, in a transaction that writes nothing, so no commit
//!   of a write calls `pg_notify`.
//! - The drain tests owe notices in committed or open transactions of one
//!   session and drain on another; a third session listens.

use std::time::Duration;

use tokio_postgres::types::ToSql;

use super::harness::{describe, BaselineDatabase, Session};
use perennial_core_store::test_support::commit_waits;

/// The signature of each function of the schema whose source calls
/// `pg_notify`.
const NOTIFYING_FUNCTIONS_SQL: &str = "
    SELECT p.oid::regprocedure::text
    FROM pg_proc AS p
    WHERE p.pronamespace = 'perennial'::regnamespace AND p.prosrc LIKE '%pg\\_notify(%'
    ORDER BY 1
";

/// Owe one notice: `$1` the channel, `$2` the payload.
const OWE_SQL: &str = "SELECT perennial.perennial_owe_notice($1, $2)";

/// One drain: `$1` the most rows to take.
const DRAIN_SQL: &str =
    "SELECT notices_sent, gap_rows_taken FROM perennial.perennial_send_owed_notices($1)";

/// The owed rows and the overflow rows.
const OUTBOX_ROWS_SQL: &str = "
    SELECT (SELECT count(*) FROM perennial.perennial_notice_outbox), (SELECT count(*) FROM perennial.perennial_notice_overflow)
";

/// Sets the outbox sequence so that its next id is `$1 + 1`.
const SET_NEXT_ID_SQL: &str = "SELECT setval('perennial.perennial_notice_outbox_id', $1)";

/// One owed row with the id `$1`, as an older write left it.
const OLD_ROW_SQL: &str =
    "INSERT INTO perennial.perennial_notice_outbox (id, channel, payload) VALUES ($1, 'chan_head', 'first')";

/// The time a listener gets to receive the notices of a drain.
const NOTIFY_WAIT: Duration = Duration::from_millis(300);

/// The bound of the drain of a session that must not wait on another
/// session's row locks.
const NO_WAIT_TIMEOUT_SQL: &str = "SET statement_timeout = '5s'";

/// The channels that the drain tests owe on.
const CHANNELS: [&str; 4] = ["chan_head", "chan_a", "chan_b", "chan_c"];

/// The SQLSTATE of a refused argument.
const INVALID_PARAMETER_VALUE: &str = "22023";

/// The SQLSTATE of a drain in a transaction that has an id.
const OBJECT_NOT_IN_PREREQUISITE_STATE: &str = "55000";

/// Runs `statement` on `session` and panics with `name` and the server error
/// when it fails.
async fn execute(
    session: &Session,
    name: &str,
    statement: &str,
    parameters: &[&(dyn ToSql + Sync)],
) {
    let _rows = session
        .client()
        .query(statement, parameters)
        .await
        .unwrap_or_else(|error| panic!("{name}: {}", describe(&error)));
}

/// Owes `(channel, payload)` on `session`.
async fn owe(session: &Session, channel: &str, payload: &str) {
    execute(session, "owe a notice", OWE_SQL, &[&channel, &payload]).await;
}

/// One drain of at most `limit` rows on `session`: the rows it took.
async fn drain(session: &Session, limit: i32) -> (i32, i32) {
    let row = session
        .client()
        .query_one(DRAIN_SQL, &[&limit])
        .await
        .unwrap_or_else(|error| panic!("drain: {}", describe(&error)));
    (row.get(0), row.get(1))
}

/// The owed rows and the overflow rows, read on `session`.
async fn outbox_rows(session: &Session) -> (i64, i64) {
    let row = session
        .client()
        .query_one(OUTBOX_ROWS_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("count the owed rows: {}", describe(&error)));
    (row.get(0), row.get(1))
}

/// A session that listens on every channel of [`CHANNELS`].
async fn listener(database: &BaselineDatabase) -> Session {
    let session = database.session().await;
    for channel in CHANNELS {
        session
            .run_script("LISTEN", &format!("LISTEN {channel}"))
            .await;
    }
    session
}

/// The notifications that `listener` received within [`NOTIFY_WAIT`].
async fn received(listener: &Session) -> Vec<(String, String)> {
    tokio::time::sleep(NOTIFY_WAIT).await;
    listener.take_notifications()
}

fn notice(channel: &str, payload: &str) -> (String, String) {
    (channel.to_owned(), payload.to_owned())
}

/// The SQLSTATE of the failure of `statement` with `parameters` on `session`.
async fn refusal(session: &Session, statement: &str, parameters: &[&(dyn ToSql + Sync)]) -> String {
    let error = session
        .client()
        .query(statement, parameters)
        .await
        .expect_err("the statement is refused");
    error
        .as_db_error()
        .map(|database_error| database_error.code().code().to_owned())
        .unwrap_or_else(|| panic!("not a server error: {error}"))
}

/// On the baseline schema, only `perennial_send_owed_notices` calls `pg_notify`.
#[tokio::test]
async fn only_the_drain_calls_pg_notify() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let notifying: Vec<String> = session
        .client()
        .query(NOTIFYING_FUNCTIONS_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("read the notifying functions: {}", describe(&error)))
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(notifying, ["perennial_send_owed_notices(integer)"]);
}

/// A committed write owes its notices; nothing goes out at its commit. The
/// drain sends them at its own commit, in the order they were owed, and
/// deletes their rows.
#[tokio::test]
async fn the_drain_sends_the_committed_owed_notices_in_order() {
    let database = BaselineDatabase::create(&[]).await;
    let (writer, listener) = (database.session().await, listener(&database).await);
    writer.run_script("BEGIN", "BEGIN").await;
    owe(&writer, "chan_a", "one").await;
    owe(&writer, "chan_b", "two").await;
    owe(&writer, "chan_a", "three").await;
    writer.run_script("COMMIT", "COMMIT").await;
    assert_eq!(
        received(&listener).await,
        Vec::<(String, String)>::new(),
        "the write's commit sends nothing"
    );
    assert_eq!(outbox_rows(&writer).await, (3, 0));

    assert_eq!(drain(&writer, 10).await, (3, 0));
    assert_eq!(
        received(&listener).await,
        [
            notice("chan_a", "one"),
            notice("chan_b", "two"),
            notice("chan_a", "three"),
        ]
    );
    assert_eq!(outbox_rows(&writer).await, (0, 0));
}

/// A drain takes at most its limit, the oldest rows first; the next drain
/// takes the rest.
#[tokio::test]
async fn a_drain_takes_at_most_its_limit_oldest_first() {
    let database = BaselineDatabase::create(&[]).await;
    let (writer, listener) = (database.session().await, listener(&database).await);
    for payload in ["1", "2", "3", "4", "5"] {
        owe(&writer, "chan_a", payload).await;
    }
    assert_eq!(drain(&writer, 2).await, (2, 0));
    assert_eq!(
        received(&listener).await,
        [notice("chan_a", "1"), notice("chan_a", "2")]
    );
    assert_eq!(drain(&writer, 10).await, (3, 0));
    assert_eq!(
        received(&listener).await,
        [
            notice("chan_a", "3"),
            notice("chan_a", "4"),
            notice("chan_a", "5"),
        ]
    );
}

/// The row of a write that has not committed is not taken; a write that
/// rolls back owes nothing.
#[tokio::test]
async fn an_open_write_is_not_drained_and_a_rolled_back_write_owes_nothing() {
    let database = BaselineDatabase::create(&[]).await;
    let (writer, drainer) = (database.session().await, database.session().await);
    let listener = listener(&database).await;
    writer.run_script("BEGIN", "BEGIN").await;
    owe(&writer, "chan_a", "open").await;
    assert_eq!(drain(&drainer, 10).await, (0, 0));
    writer.run_script("ROLLBACK", "ROLLBACK").await;
    assert_eq!(drain(&drainer, 10).await, (0, 0));
    assert_eq!(outbox_rows(&drainer).await, (0, 0));
    assert_eq!(received(&listener).await, Vec::<(String, String)>::new());
}

/// Two drains at once take disjoint rows: the second skips the rows that
/// the first holds and does not wait for them. Each notice goes out once.
#[tokio::test]
async fn two_drains_at_once_take_disjoint_rows() {
    let database = BaselineDatabase::create(&[]).await;
    let (first, second) = (database.session().await, database.session().await);
    let listener = listener(&database).await;
    for payload in ["1", "2", "3", "4", "5"] {
        owe(&first, "chan_a", payload).await;
    }
    second
        .run_script("statement timeout", NO_WAIT_TIMEOUT_SQL)
        .await;
    first.run_script("BEGIN", "BEGIN").await;
    assert_eq!(drain(&first, 2).await, (2, 0));
    assert_eq!(
        drain(&second, 10).await,
        (3, 0),
        "the held rows are skipped"
    );
    first.run_script("COMMIT", "COMMIT").await;
    let mut payloads: Vec<String> = received(&listener)
        .await
        .into_iter()
        .map(|(_, payload)| payload)
        .collect();
    payloads.sort();
    assert_eq!(payloads, ["1", "2", "3", "4", "5"]);
}

/// The drain turns off synchronous commit for its transaction and writes no
/// WAL before its commit record (UNLOGGED rows), so its commit neither
/// flushes nor waits for the synchronous standbys.
#[tokio::test]
async fn the_drain_commits_with_synchronous_commit_off_and_writes_no_wal() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    for payload in ["1", "2", "3"] {
        owe(&session, "chan_a", payload).await;
    }
    let limit: i32 = 10;
    let writes = commit_waits::call_writes(session.client(), "drain", DRAIN_SQL, &[&limit]).await;
    assert!(writes.transaction_id_taken, "the delete takes an id");
    assert_eq!(writes.wal_records, 0, "the drain writes no WAL");
    session.run_script("BEGIN", "BEGIN").await;
    let _taken = drain(&session, limit).await;
    let setting: String = session
        .client()
        .query_one("SELECT current_setting('synchronous_commit')", &[])
        .await
        .unwrap_or_else(|error| panic!("read the setting: {}", describe(&error)))
        .get(0);
    session.run_script("ROLLBACK", "ROLLBACK").await;
    assert_eq!(setting, "off");
}

/// The measurement of the test above sees a drain that writes: of logged rows, each run
/// writes WAL.
#[tokio::test]
async fn a_drain_of_logged_rows_is_measured_with_its_wal() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let logged = "ALTER TABLE perennial.perennial_notice_outbox SET LOGGED";
    session.run_script("logged rows", logged).await;
    owe(&session, "chan_a", "1").await;
    let limit: i32 = 10;
    let writes = commit_waits::call_writes(session.client(), "drain", DRAIN_SQL, &[&limit]).await;
    assert!(writes.wal_records >= 1, "{}", writes.wal_records);
}

/// A drain in a transaction that already has an id is refused (55000), as
/// is a limit below 1 or NULL (22023); each refusal takes nothing.
#[tokio::test]
async fn a_drain_in_a_written_transaction_or_with_no_positive_limit_is_refused() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    owe(&session, "chan_a", "kept").await;
    session
        .run_script("BEGIN", "BEGIN; SELECT pg_current_xact_id()")
        .await;
    let limit: i32 = 10;
    assert_eq!(
        refusal(&session, DRAIN_SQL, &[&limit]).await,
        OBJECT_NOT_IN_PREREQUISITE_STATE
    );
    session.run_script("ROLLBACK", "ROLLBACK").await;
    let (zero, null): (i32, Option<i32>) = (0, None);
    assert_eq!(
        refusal(&session, DRAIN_SQL, &[&zero]).await,
        INVALID_PARAMETER_VALUE
    );
    assert_eq!(
        refusal(&session, DRAIN_SQL, &[&null]).await,
        INVALID_PARAMETER_VALUE
    );
    assert_eq!(outbox_rows(&session).await, (1, 0));
}

/// `perennial_owe_notice` refuses (22023) what `pg_notify` refuses, and the
/// empty payload, which is the gap notice. The largest channel and payload
/// that `pg_notify` takes are owed.
#[tokio::test]
async fn owe_refuses_what_pg_notify_refuses_and_the_empty_payload() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let long_channel = "c".repeat(64);
    let long_payload = "p".repeat(8_000);
    let refused: [(Option<&str>, Option<&str>); 6] = [
        (None, Some("p")),
        (Some(""), Some("p")),
        (Some(long_channel.as_str()), Some("p")),
        (Some("chan_a"), None),
        (Some("chan_a"), Some("")),
        (Some("chan_a"), Some(long_payload.as_str())),
    ];
    for (channel, payload) in refused {
        assert_eq!(
            refusal(&session, OWE_SQL, &[&channel, &payload]).await,
            INVALID_PARAMETER_VALUE,
            "{channel:?} {payload:?}"
        );
    }
    assert_eq!(outbox_rows(&session).await, (0, 0));
    owe(&session, &"c".repeat(63), "p").await;
    owe(&session, "chan_a", &"p".repeat(7_999)).await;
    assert_eq!(outbox_rows(&session).await, (2, 0));
    assert_eq!(drain(&session, 10).await, (2, 0), "pg_notify takes both");
}

/// At a stride id (a multiple of 1024) the write reads the oldest owed id.
/// One below the bound (65536) the notice is stored; at the bound it is not,
/// and its channel gets an overflow row. While an overflow row exists, each
/// write reads the bound, and each channel past it gets one row. The drain
/// sends the owed notices, then one gap notice (the empty payload) per
/// overflowed channel.
#[tokio::test]
async fn at_the_bound_a_write_overflows_and_the_drain_sends_one_gap_notice_per_channel() {
    let database = BaselineDatabase::create(&[]).await;
    let (session, listener) = (database.session().await, listener(&database).await);
    let oldest: i64 = 1;
    execute(&session, "the oldest row", OLD_ROW_SQL, &[&oldest]).await;
    let below_bound: i64 = 65_535;
    execute(&session, "next id 65536", SET_NEXT_ID_SQL, &[&below_bound]).await;
    owe(&session, "chan_c", "below the bound").await;
    assert_eq!(
        outbox_rows(&session).await,
        (2, 0),
        "65536 - 1 is below the bound"
    );
    let at_bound: i64 = 66_559;
    execute(&session, "next id 66560", SET_NEXT_ID_SQL, &[&at_bound]).await;
    owe(&session, "chan_a", "lost").await;
    assert_eq!(
        outbox_rows(&session).await,
        (2, 1),
        "66560 - 1 reaches the bound"
    );
    owe(&session, "chan_b", "lost").await;
    owe(&session, "chan_a", "lost again").await;
    assert_eq!(
        outbox_rows(&session).await,
        (2, 2),
        "one overflow row per channel"
    );

    assert_eq!(drain(&session, 10).await, (2, 2));
    assert_eq!(
        received(&listener).await,
        [
            notice("chan_head", "first"),
            notice("chan_c", "below the bound"),
            notice("chan_a", ""),
            notice("chan_b", ""),
        ]
    );
    assert_eq!(outbox_rows(&session).await, (0, 0));
    owe(&session, "chan_a", "stored again").await;
    assert_eq!(outbox_rows(&session).await, (1, 0), "the overflow ended");
}

/// Brings the outbox to its bound with one old row, and writes the notice of
/// `channel` that overflows; commits both.
async fn overflow(session: &Session, channel: &str) {
    let oldest: i64 = 1;
    execute(session, "the oldest row", OLD_ROW_SQL, &[&oldest]).await;
    let at_bound: i64 = 66_559;
    execute(session, "next id 66560", SET_NEXT_ID_SQL, &[&at_bound]).await;
    owe(session, channel, "overflows").await;
    assert_eq!(outbox_rows(session).await, (1, 1));
}

/// A write past the bound is covered by the overflow row of its channel. A
/// drain that runs while that write is open sends the gap notice of the
/// writes before it; the listener that reads at that notice does not see the
/// open write. So a drain after its commit sends the gap notice again, and
/// then no overflow row is left. A new write is stored as soon as the outbox
/// is drained, also while the open write holds the overflow row.
#[tokio::test]
async fn a_write_that_is_open_during_the_drain_of_its_overflowed_channel_gets_its_own_gap_notice() {
    let database = BaselineDatabase::create(&[]).await;
    let (writer, drainer) = (database.session().await, database.session().await);
    let listener = listener(&database).await;
    overflow(&drainer, "chan_a").await;
    writer.run_script("BEGIN", "BEGIN").await;
    owe(&writer, "chan_a", "covered by the overflow row").await;

    let _taken = drain(&drainer, 10).await;
    assert_eq!(
        received(&listener).await,
        [notice("chan_head", "first"), notice("chan_a", "")],
        "the notices of the committed writes"
    );
    owe(&drainer, "chan_b", "stored").await;
    let held = outbox_rows(&drainer).await;

    writer.run_script("COMMIT", "COMMIT").await;
    let _taken = drain(&drainer, 10).await;
    assert_eq!(
        received(&listener).await,
        [notice("chan_b", "stored"), notice("chan_a", "")],
        "the gap notice of the write that committed after the first drain"
    );
    assert_eq!(held, (1, 1), "the open write held its overflow row");
    assert_eq!(outbox_rows(&drainer).await, (0, 0));
}

/// A transaction that reads one snapshot can see an overflow row that a drain
/// took since. The write does not fail for it: it adds a row of its own.
#[tokio::test]
async fn a_repeatable_read_write_that_sees_a_taken_overflow_row_adds_its_own() {
    let database = BaselineDatabase::create(&[]).await;
    let (writer, drainer) = (database.session().await, database.session().await);
    let listener = listener(&database).await;
    overflow(&drainer, "chan_a").await;
    writer
        .run_script("BEGIN", "BEGIN ISOLATION LEVEL REPEATABLE READ")
        .await;
    assert_eq!(outbox_rows(&writer).await, (1, 1), "the snapshot");
    assert_eq!(drain(&drainer, 10).await, (1, 1));
    let _earlier = received(&listener).await;

    let oldest: i64 = 2;
    execute(&writer, "an old row", OLD_ROW_SQL, &[&oldest]).await;
    owe(&writer, "chan_a", "past the bound").await;
    writer.run_script("COMMIT", "COMMIT").await;
    assert_eq!(drain(&drainer, 10).await, (1, 1));
    assert_eq!(
        received(&listener).await,
        [notice("chan_head", "first"), notice("chan_a", "")]
    );
}

/// Between two stride ids the bound is not read: a write past the bound is
/// stored until the next stride id. The outbox then holds at most the bound
/// plus one stride plus the rows of the writes open at the stride check.
#[tokio::test]
async fn between_two_stride_ids_the_bound_is_not_read() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let oldest: i64 = 1;
    execute(&session, "the oldest row", OLD_ROW_SQL, &[&oldest]).await;
    let past_bound: i64 = 66_560;
    execute(&session, "next id 66561", SET_NEXT_ID_SQL, &[&past_bound]).await;
    owe(&session, "chan_a", "stored").await;
    assert_eq!(outbox_rows(&session).await, (2, 0));
}
