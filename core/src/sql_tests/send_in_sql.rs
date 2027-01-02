//! SQL-level baseline schema tests for caller transactions, held caller
//! commands (`perennial_caller_commands`), owed relay notices, shared id-range
//! admission locks (`LOCK_NS_ID_RANGE`), and the separate app-database outbox
//! (`perennial_app_outbox`, `LOCK_NS_APP_OUTBOX_CALL`).

use std::time::Duration;

use tokio_postgres::error::SqlState;
use uuid::Uuid;

use super::harness::{describe, BaselineDatabase, Session};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::{
    LOCK_NS_APP_OUTBOX_CALL, LOCK_NS_ID_RANGE, RELAY_NOTICE_CHANNEL, RELAY_NOTICE_PAYLOAD,
};
use perennial_core_store::broker::outbox::{
    app_outbox_insert_statement, held_caller_command_statement, AppOutbox, CallerCommandKind,
};
use perennial_core_store::history::identity::uuid7::mint_task_id;
use perennial_core_store::test_support::TestDatabase;

const SEED_PERIOD_RANGE_SQL: &str = r#"
INSERT INTO perennial.perennial_retention_classes (retention_class_id, family, kind, period_days, leaf_days)
VALUES (1, 1, 1, 14, 1);

INSERT INTO perennial.perennial_partition_ranges (
    range_id, retention_class_id, lower_id, upper_id, state
) VALUES (
    101,
    1,
    '00000000-0000-7000-8000-000000000000'::uuid,
    '7fffffff-ffff-7fff-bfff-ffffffffffff'::uuid,
    1
);

INSERT INTO perennial.perennial_partition_ranges (
    range_id, retention_class_id, lower_id, upper_id, state, closed_at
) VALUES (
    102,
    1,
    '80000000-0000-7000-8000-000000000000'::uuid,
    'ffffffff-ffff-7fff-bfff-ffffffffffff'::uuid,
    2,
    perennial.perennial_now()
);
"#;

#[tokio::test]
async fn perennial_caller_commands_check_constraints_and_absent_app_outbox() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();

    // Baseline Perennial database must NEVER define perennial_app_outbox.
    let has_app_outbox: bool = client
        .query_one(
            "SELECT to_regclass('perennial.perennial_app_outbox') IS NOT NULL AS present",
            &[],
        )
        .await
        .expect("check regclass")
        .get("present");
    assert!(
        !has_app_outbox,
        "perennial_app_outbox must not exist in the Perennial baseline schema"
    );

    let cmd1 = mint_task_id().expect("mint id");
    // state = 1 with NULL payload must fail CHECK.
    let err = client
        .execute(
            "INSERT INTO perennial.perennial_caller_commands \
             (command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail) \
             VALUES ($1, perennial.perennial_now(), NULL, 3, 1, NULL, NULL, NULL)",
            &[&cmd1],
        )
        .await
        .expect_err("state = 1 without payload must violate CHECK");
    assert_eq!(err.code(), Some(&SqlState::CHECK_VIOLATION));

    // state = 3 does not exist (only 1 queued and 2 applied).
    let err = client
        .execute(
            "INSERT INTO perennial.perennial_caller_commands \
             (command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail) \
             VALUES ($1, perennial.perennial_now(), perennial.perennial_now(), 3, 3, 3, NULL, '\\x01'::bytea)",
            &[&cmd1],
        )
        .await
        .expect_err("state = 3 must violate CHECK");
    assert_eq!(err.code(), Some(&SqlState::CHECK_VIOLATION));

    // kind outside 1..=8 must fail CHECK.
    let err = client
        .execute(
            "INSERT INTO perennial.perennial_caller_commands \
             (command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail) \
             VALUES ($1, perennial.perennial_now(), NULL, 9, 1, NULL, '\\x01'::bytea, NULL)",
            &[&cmd1],
        )
        .await
        .expect_err("kind = 9 must violate CHECK");
    assert_eq!(err.code(), Some(&SqlState::CHECK_VIOLATION));

    // answer_detail > 32,768 bytes must fail CHECK; 32,768 bytes pass it.
    let oversized_detail = vec![0xab_u8; 32_769];
    let err = client
        .execute(
            "INSERT INTO perennial.perennial_caller_commands \
             (command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail) \
             VALUES ($1, perennial.perennial_now(), perennial.perennial_now(), 3, 2, 3, NULL, $2)",
            &[&cmd1, &oversized_detail],
        )
        .await
        .expect_err("answer_detail > 32,768 bytes must violate CHECK");
    assert_eq!(err.code(), Some(&SqlState::CHECK_VIOLATION));

    // Valid state = 1 -> state = 2 transition succeeds.
    client
        .execute(
            "INSERT INTO perennial.perennial_caller_commands \
             (command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail) \
             VALUES ($1, perennial.perennial_now(), NULL, 3, 1, NULL, '\\x0103'::bytea, NULL)",
            &[&cmd1],
        )
        .await
        .unwrap_or_else(|e| panic!("valid state=1 insert failed: {}", describe(&e)));
    let max_detail = vec![0xcd_u8; 1_024];
    client
        .execute(
            "UPDATE perennial.perennial_caller_commands \
             SET state = 2, applied_at = perennial.perennial_now(), answer = 3, payload = NULL, answer_detail = $2 \
             WHERE command_id = $1",
            &[&cmd1, &max_detail],
        )
        .await
        .unwrap_or_else(|e| panic!("valid state=2 update failed: {}", describe(&e)));
}

#[tokio::test]
async fn same_db_held_command_two_sessions_range_lock_notice_commit_and_rollback() {
    let database = BaselineDatabase::create(&[SEED_PERIOD_RANGE_SQL]).await;
    let writer = database.session().await;
    let reader = database.session().await;
    let listener = database.session().await;

    listener
        .client()
        .batch_execute(&format!("LISTEN \"{RELAY_NOTICE_CHANNEL}\""))
        .await
        .expect("listen perennial_relay");

    let cmd_commit = mint_task_id().expect("mint cmd_commit");
    let payload: Vec<u8> = vec![1, 3, 42];
    let range_csv = Some("101".to_owned());
    let held_sql = held_caller_command_statement(
        cmd_commit,
        CallerCommandKind::TaskSend,
        payload.clone(),
        &[101],
    )
    .expect("build held statement")
    .sql()
    .to_owned();

    // 1. Writer opens tx and inserts held command on open range 101.
    writer.client().batch_execute("BEGIN").await.expect("begin");
    let row = writer
        .client()
        .query_one(
            &held_sql,
            &[
                &cmd_commit,
                &3_i16,
                &payload,
                &range_csv,
                &RELAY_NOTICE_CHANNEL,
                &RELAY_NOTICE_PAYLOAD,
            ],
        )
        .await
        .unwrap_or_else(|e| panic!("held insert failed: {}", describe(&e)));
    let inserted_id: Option<Uuid> = row.get("command_id");
    let notices_owed: i64 = row.get("notices_owed");
    assert_eq!(inserted_id, Some(cmd_commit));
    assert_eq!(notices_owed, 1);

    // 2. While writer tx is open:
    //    - Reader sees 0 rows in perennial_caller_commands.
    //    - Reader trying exclusive LOCK_NS_ID_RANGE on range 101 returns false without waiting.
    let visible_before: i64 = reader
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_caller_commands WHERE command_id = $1",
            &[&cmd_commit],
        )
        .await
        .expect("count before commit")
        .get(0);
    assert_eq!(visible_before, 0);

    reader.client().batch_execute("BEGIN").await.expect("begin");
    let close_try_while_open: bool = reader
        .client()
        .query_one(
            "SELECT pg_try_advisory_xact_lock($1::integer, $2::integer) AS acquired",
            &[&LOCK_NS_ID_RANGE, &101_i32],
        )
        .await
        .expect("try exclusive range lock")
        .get("acquired");
    reader
        .client()
        .batch_execute("ROLLBACK")
        .await
        .expect("rollback reader");
    assert!(
        !close_try_while_open,
        "open caller tx must hold shared LOCK_NS_ID_RANGE lock on range 101"
    );

    // 3. Writer commits -> reader sees state=1 row, range lock is released,
    //    and draining owed notices delivers the relay notification.
    writer
        .client()
        .batch_execute("COMMIT")
        .await
        .expect("commit writer");

    let state_after: i16 = reader
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_caller_commands WHERE command_id = $1",
            &[&cmd_commit],
        )
        .await
        .expect("read committed held command")
        .get("state");
    assert_eq!(state_after, 1);

    reader.client().batch_execute("BEGIN").await.expect("begin");
    let close_try_after_commit: bool = reader
        .client()
        .query_one(
            "SELECT pg_try_advisory_xact_lock($1::integer, $2::integer) AS acquired",
            &[&LOCK_NS_ID_RANGE, &101_i32],
        )
        .await
        .expect("try exclusive range lock after commit")
        .get("acquired");
    reader
        .client()
        .batch_execute("ROLLBACK")
        .await
        .expect("rollback reader");
    assert!(close_try_after_commit);

    let (notices_sent, _gaps) = reader.drain_owed_notices().await;
    assert!(notices_sent >= 1);
    let mut notifications = Vec::new();
    for _ in 0..40 {
        let _ = listener.client().query_one("SELECT 1", &[]).await;
        notifications.extend(listener.take_notifications());
        if !notifications.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        notifications.contains(&(
            RELAY_NOTICE_CHANNEL.to_owned(),
            RELAY_NOTICE_PAYLOAD.to_owned()
        )),
        "listener must receive perennial_relay notification; got {notifications:?}"
    );

    // 4. Writer rolls back a second held command -> zero rows leaked.
    let cmd_rollback = mint_task_id().expect("mint cmd_rollback");
    writer.client().batch_execute("BEGIN").await.expect("begin");
    let _ = writer
        .client()
        .query_one(
            &held_sql,
            &[
                &cmd_rollback,
                &3_i16,
                &payload,
                &range_csv,
                &RELAY_NOTICE_CHANNEL,
                &RELAY_NOTICE_PAYLOAD,
            ],
        )
        .await
        .expect("held insert before rollback");
    writer
        .client()
        .batch_execute("ROLLBACK")
        .await
        .expect("rollback writer");

    let leaked: i64 = reader
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_caller_commands WHERE command_id = $1",
            &[&cmd_rollback],
        )
        .await
        .expect("count leaked held command")
        .get(0);
    assert_eq!(leaked, 0);

    // 5. Held command on closed range 102 refuses cleanly without aborting
    //    the caller's transaction (transaction stays usable!).
    let cmd_closed = mint_task_id().expect("mint cmd_closed");
    let closed_csv = Some("102".to_owned());
    writer.client().batch_execute("BEGIN").await.expect("begin");
    let closed_row = writer
        .client()
        .query_one(
            &held_sql,
            &[
                &cmd_closed,
                &3_i16,
                &payload,
                &closed_csv,
                &RELAY_NOTICE_CHANNEL,
                &RELAY_NOTICE_PAYLOAD,
            ],
        )
        .await
        .expect("closed range must answer as a row without aborting tx");
    let inserted_closed: Option<Uuid> = closed_row.get("command_id");
    let not_open_ranges: Option<String> = closed_row.get("not_open_ranges");
    let closed_notices: i64 = closed_row.get("notices_owed");
    assert_eq!(inserted_closed, None);
    assert_eq!(not_open_ranges.as_deref(), Some("102"));
    assert_eq!(closed_notices, 0);

    // Subsequent statement in the same caller transaction still works.
    let still_usable: i32 = writer
        .client()
        .query_one("SELECT 1::integer", &[])
        .await
        .expect("caller tx must remain usable after range refusal")
        .get(0);
    assert_eq!(still_usable, 1);
    writer
        .client()
        .batch_execute("ROLLBACK")
        .await
        .expect("rollback writer");
}

#[tokio::test]
async fn separate_app_outbox_two_sessions_advisory_call_lock_and_check_constraints() {
    let app_db = TestDatabase::create_empty().await;
    let outbox =
        AppOutbox::in_public_schema_without_notice(AppDatabaseName::parse("orders").expect("name"));
    app_db
        .client()
        .batch_execute(&outbox.install_sql())
        .await
        .unwrap_or_else(|e| panic!("install app outbox DDL failed: {}", describe(&e)));

    let writer = Session::open(app_db.url()).await;
    let reader = Session::open(app_db.url()).await;
    reader
        .client()
        .batch_execute("SET lock_timeout = '1s'")
        .await
        .expect("set lock_timeout");

    let bad_id = mint_task_id().expect("mint bad_id");
    let outbox_sql = app_outbox_insert_statement(
        &outbox,
        bad_id,
        CallerCommandKind::TaskSend,
        vec![1, 3, 9, 9],
    )
    .expect("build app outbox statement")
    .sql()
    .to_owned();

    // Empty payload must fail CHECK on perennial_app_outbox.
    let empty: Vec<u8> = Vec::new();
    let err = writer
        .client()
        .query_one(
            &outbox_sql,
            &[&LOCK_NS_APP_OUTBOX_CALL, &bad_id, &3_i16, &empty],
        )
        .await
        .expect_err("empty outbox payload must violate CHECK");
    assert_eq!(err.code(), Some(&SqlState::CHECK_VIOLATION));

    // Two-session advisory call-lock check while writer transaction is open.
    let cmd_id = mint_task_id().expect("mint cmd_id");
    let payload: Vec<u8> = vec![1, 3, 9, 9];
    writer.client().batch_execute("BEGIN").await.expect("begin");
    let inserted: Uuid = writer
        .client()
        .query_one(
            &outbox_sql,
            &[&LOCK_NS_APP_OUTBOX_CALL, &cmd_id, &3_i16, &payload],
        )
        .await
        .unwrap_or_else(|e| panic!("app outbox insert failed: {}", describe(&e)))
        .get("command_id");
    assert_eq!(inserted, cmd_id);

    // Reader runs Step 1 exclusive try-lock -> MUST return false immediately
    // without blocking (proving NotCommittedYet).
    reader
        .client()
        .batch_execute("BEGIN ISOLATION LEVEL READ COMMITTED")
        .await
        .expect("begin reader");
    let acquired_while_open: bool = reader
        .client()
        .query_one(
            "SELECT pg_try_advisory_xact_lock($1::integer, hashtext(($2::uuid)::text)) AS acquired",
            &[&LOCK_NS_APP_OUTBOX_CALL, &cmd_id],
        )
        .await
        .expect("try app call lock while open")
        .get("acquired");
    reader
        .client()
        .batch_execute("ROLLBACK")
        .await
        .expect("rollback reader");
    assert!(!acquired_while_open);

    // Writer commits -> Reader gets true on Step 1 and sees row on Step 2
    // (fresh READ COMMITTED statement inside same transaction -> NotYetApplied).
    writer
        .client()
        .batch_execute("COMMIT")
        .await
        .expect("commit writer");

    reader
        .client()
        .batch_execute("BEGIN ISOLATION LEVEL READ COMMITTED")
        .await
        .expect("begin reader");
    let acquired_after_commit: bool = reader
        .client()
        .query_one(
            "SELECT pg_try_advisory_xact_lock($1::integer, hashtext(($2::uuid)::text)) AS acquired",
            &[&LOCK_NS_APP_OUTBOX_CALL, &cmd_id],
        )
        .await
        .expect("try app call lock after commit")
        .get("acquired");
    assert!(acquired_after_commit);
    let present_after_commit: i64 = reader
        .client()
        .query_one(
            "SELECT count(*) FROM perennial_app_outbox WHERE command_id = $1",
            &[&cmd_id],
        )
        .await
        .expect("probe outbox row")
        .get(0);
    reader
        .client()
        .batch_execute("ROLLBACK")
        .await
        .expect("rollback reader");
    assert_eq!(present_after_commit, 1);

    // Rolled-back writer transaction -> Step 1 returns true, Step 2 sees 0 rows
    // (proving NotCommitted cleanly).
    let rb_id = mint_task_id().expect("mint rb_id");
    writer.client().batch_execute("BEGIN").await.expect("begin");
    let _ = writer
        .client()
        .query_one(
            &outbox_sql,
            &[&LOCK_NS_APP_OUTBOX_CALL, &rb_id, &7_i16, &payload],
        )
        .await
        .expect("outbox insert before rollback");
    writer
        .client()
        .batch_execute("ROLLBACK")
        .await
        .expect("rollback writer");

    reader
        .client()
        .batch_execute("BEGIN ISOLATION LEVEL READ COMMITTED")
        .await
        .expect("begin reader");
    let acquired_after_rb: bool = reader
        .client()
        .query_one(
            "SELECT pg_try_advisory_xact_lock($1::integer, hashtext(($2::uuid)::text)) AS acquired",
            &[&LOCK_NS_APP_OUTBOX_CALL, &rb_id],
        )
        .await
        .expect("try app call lock after rollback")
        .get("acquired");
    assert!(acquired_after_rb);
    let present_after_rb: i64 = reader
        .client()
        .query_one(
            "SELECT count(*) FROM perennial_app_outbox WHERE command_id = $1",
            &[&rb_id],
        )
        .await
        .expect("probe outbox row after rollback")
        .get(0);
    reader
        .client()
        .batch_execute("ROLLBACK")
        .await
        .expect("rollback reader");
    assert_eq!(present_after_rb, 0);
}
