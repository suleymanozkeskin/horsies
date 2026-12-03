//! A send in the caller's transaction end to end on a test database: the
//! statement that a checked send builds, run in a transaction of the core's
//! own driver ([`OwnTransaction`], a `CallerTransaction` as a client's
//! adapter is), its answer, the caller's commit or rollback, and the answer
//! that the app's handle reads afterwards.

use chrono::Utc;
use uuid::Uuid;

use super::*;
use crate::broker::client_family::ClientFamily;
use crate::broker::enqueue_task::SendKind;
use crate::broker::error::BrokerError;
use crate::broker::pools::core_pool_for_test_url;
use crate::broker::release_line::{ReleaseLineRefusal, StoredLine};
use crate::core::config::EnqueueRetention;
use crate::core::history::identity::key_horizon::{KeyHorizon, SendKey};
use crate::core::history::rerun::caller::{CallerTransaction, OwnTransaction, SqlStateCode};
use crate::core::task::send_in::{FoundInstallation, SendInRefusal};
use crate::db::{CorePool, IsolationLevel};
use crate::test_support::sql::{self, TestPool};
use crate::test_support::{
    begin_advance_past_this_build, migrated_pool, test_deadline, TestDatabase,
};
use crate::CallerTransactionAfter;

/// The task of every send of these tests.
const TASK_NAME: &str = "send_in.task";

fn one_day() -> KeyHorizon {
    KeyHorizon::from_days(1).expect("one day is a horizon")
}

/// A checked first send of [`TASK_NAME`] with `input`, `key` and
/// `retention`; the check mints the task id (a UUIDv7).
fn checked<'a>(input: &'a str, key: SendKey<'a>, retention: EnqueueRetention) -> CheckedSend<'a> {
    CheckedSend::check(
        TASK_NAME,
        input,
        "default",
        100,
        Some(Utc::now()),
        None,
        None,
        None,
        None,
        None,
        key,
        retention,
        false,
    )
    .expect("the send passes its checks")
}

fn keyed(key: &str) -> SendKey<'_> {
    SendKey::Keyed {
        key,
        horizon: one_day(),
    }
}

fn core_database() -> AppDatabaseName {
    AppDatabaseName::parse("core").expect("a name")
}

/// Runs `send` in `transaction` and gives its answer through `broker`
/// ([`PostgresBroker::watch_caller_commit`], as a client does), or the
/// driver error.
async fn send_in(
    broker: &PostgresBroker,
    transaction: &mut crate::db::Transaction<'_>,
    send: &SendInStatement,
) -> Result<Result<CommandId, SendInRefusal>, crate::OwnTransactionError> {
    let row = OwnTransaction::new(transaction, test_deadline())
        .query_one(send.statement())
        .await?;
    Ok(send
        .answer(&row)
        .map(|commit| broker.watch_caller_commit(commit)))
}

/// The count of task rows, answer rows and key reservations that name `id`.
async fn written(pool: &TestPool, id: Uuid) -> (i64, i64, i64) {
    sql::query_as(
        "SELECT (SELECT count(*) FROM horsies_tasks WHERE id = $1),
                (SELECT count(*) FROM horsies_command_answers WHERE command_id = $1),
                (SELECT count(*) FROM horsies_key_reservations WHERE task_id = $1)",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .expect("count what the send wrote")
}

struct Fixture {
    pool: TestPool,
    core: CorePool,
    broker: PostgresBroker,
    installation: InstallationId,
}

async fn fixture() -> Fixture {
    let pool = migrated_pool().await;
    let core = core_pool_for_test_url(pool.url());
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    let installation = broker
        .send_in_installation()
        .await
        .expect("the handle gives the installation id");
    Fixture {
        pool,
        core,
        broker,
        installation,
    }
}

/// The handle gives the stored installation id, after the client family
/// check of a write.
#[tokio::test]
async fn the_handle_gives_the_stored_installation_id() {
    let fixture = fixture().await;
    let stored: Uuid = sql::query_scalar("SELECT installation_id FROM horsies_installation")
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
    assert_eq!(fixture.installation, InstallationId::from_uuid(stored));
}

/// The count of horsies relations in `database`.
async fn horsies_relations(database: &TestDatabase) -> i64 {
    database
        .client()
        .query_one(
            "SELECT count(*) FROM pg_class WHERE relname LIKE 'horsies%'",
            &[],
        )
        .await
        .expect("count horsies relations")
        .get(0)
}

/// A handle of schema mode `MIGRATE_AND_VALIDATE` on a database with no
/// horsies schema installs the schema before it reads the installation id,
/// as a plain send's handle does.
#[tokio::test]
async fn a_send_in_handle_installs_the_schema_on_a_fresh_database() {
    let database = TestDatabase::create_empty().await;
    let broker = PostgresBroker::from_test_url(database.url(), ClientFamily::Rust);
    let installation = broker
        .send_in_installation()
        .await
        .expect("the handle installs the schema, then reads the id");
    let stored: Uuid = database
        .client()
        .query_one("SELECT installation_id FROM horsies_installation", &[])
        .await
        .expect("read the stored installation id")
        .get(0);
    assert_eq!(installation, InstallationId::from_uuid(stored));
    drop(broker);
    database.drop().await;
}

/// A handle of schema mode `OBSERVE_ONLY` installs nothing: on a database
/// with no horsies schema the release line check of its first operation
/// refuses it (no line table: this build's line is not yet admitted), and no
/// horsies relation exists afterwards.
#[tokio::test]
async fn an_observe_only_send_in_handle_installs_nothing() {
    let database = TestDatabase::create_empty().await;
    let broker = PostgresBroker::from_test_url_observe_only(database.url(), ClientFamily::Rust);
    let refused = broker
        .send_in_installation()
        .await
        .expect_err("the database has no release line");
    assert!(
        matches!(
            &refused,
            SendInHandleError::SchemaInstall(BrokerError::ReleaseLine(
                ReleaseLineRefusal::NotYetAdvanced {
                    stored: StoredLine::NoSchema,
                    own_line: own,
                }
            )) if *own == RELEASE_LINE
        ),
        "{refused}"
    );
    assert_eq!(horsies_relations(&database).await, 0);
    drop(broker);
    database.drop().await;
}

/// A handle of schema mode `OBSERVE_ONLY` on an installed database at this
/// build's line is admitted, runs no install, and gives the stored
/// installation id.
#[tokio::test]
async fn an_observe_only_send_in_handle_on_an_installed_database_gives_the_installation_id() {
    let pool = migrated_pool().await;
    let broker = PostgresBroker::from_test_url_observe_only(pool.url(), ClientFamily::Rust);
    let installation = broker
        .send_in_installation()
        .await
        .expect("the line admits the handle and the family is its own");
    let stored: Uuid = sql::query_scalar("SELECT installation_id FROM horsies_installation")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(installation, InstallationId::from_uuid(stored));
}

/// The send is queued in the caller's transaction. Before the caller's
/// commit the handle reads `NotRecorded`; after it, `Enqueued` with the
/// command id as the task id.
#[tokio::test]
async fn a_send_commits_with_the_callers_transaction_and_its_answer_is_the_task() {
    let fixture = fixture().await;
    let send = checked("{\"a\":1}", SendKey::Unkeyed, EnqueueRetention::Forever)
        .send_in_statement(fixture.installation)
        .expect("a minted id is a UUIDv7");
    let mut connection = fixture.core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .unwrap();
    assert_eq!(
        send_in(&fixture.broker, &mut transaction, &send)
            .await
            .unwrap(),
        Ok(send.command_id())
    );
    assert_eq!(
        fixture
            .broker
            .task_send_command_result(send.command_id())
            .await
            .unwrap(),
        CommandResult::NotRecorded,
        "another session reads nothing before the caller's commit"
    );
    transaction.commit(test_deadline()).await.unwrap();
    assert_eq!(
        fixture
            .broker
            .task_send_command_result(send.command_id())
            .await
            .unwrap(),
        CommandResult::Applied(TaskSendApplied::Enqueued {
            task_id: send.command_id().as_uuid()
        })
    );
    assert_eq!(
        written(&fixture.pool, send.command_id().as_uuid()).await,
        (1, 0, 0)
    );
}

/// A rollback removes the task, the key reservation and every answer; the
/// handle reads `NotRecorded`.
#[tokio::test]
async fn a_rolled_back_send_leaves_nothing() {
    let fixture = fixture().await;
    let send = checked("{}", keyed("rolled-back"), EnqueueRetention::Forever)
        .send_in_statement(fixture.installation)
        .unwrap();
    let mut connection = fixture.core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .unwrap();
    assert_eq!(
        send_in(&fixture.broker, &mut transaction, &send)
            .await
            .unwrap(),
        Ok(send.command_id())
    );
    let _rolled_back = transaction.rollback(test_deadline()).await;
    assert_eq!(
        written(&fixture.pool, send.command_id().as_uuid()).await,
        (0, 0, 0)
    );
    assert_eq!(
        fixture
            .broker
            .task_send_command_result(send.command_id())
            .await
            .unwrap(),
        CommandResult::NotRecorded
    );
}

/// A key that another command holds is refused at the call. The
/// transaction stays usable: a second send in it is queued. After the
/// commit the handle reads the refusal.
#[tokio::test]
async fn a_key_conflict_is_refused_at_the_call_and_the_transaction_stays_usable() {
    let fixture = fixture().await;
    let holder = fixture
        .broker
        .enqueue_checked(
            &checked("{\"first\":1}", keyed("held"), EnqueueRetention::Forever),
            SendKind::First,
        )
        .await
        .expect("the first send holds the key");
    let conflicting = checked("{\"other\":1}", keyed("held"), EnqueueRetention::Forever)
        .send_in_statement(fixture.installation)
        .unwrap();
    let after = checked("{}", SendKey::Unkeyed, EnqueueRetention::Forever)
        .send_in_statement(fixture.installation)
        .unwrap();
    let mut connection = fixture.core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .unwrap();
    assert_eq!(
        send_in(&fixture.broker, &mut transaction, &conflicting)
            .await
            .unwrap(),
        Err(SendInRefusal::Refused(TaskSendRefused::KeyConflict {
            holder_task_id: holder
        }))
    );
    assert_eq!(
        send_in(&fixture.broker, &mut transaction, &after)
            .await
            .unwrap(),
        Ok(after.command_id())
    );
    transaction.commit(test_deadline()).await.unwrap();
    assert_eq!(
        fixture
            .broker
            .task_send_command_result(conflicting.command_id())
            .await
            .unwrap(),
        CommandResult::Refused(TaskSendRefused::KeyConflict {
            holder_task_id: holder
        })
    );
    assert_eq!(
        written(&fixture.pool, conflicting.command_id().as_uuid()).await,
        (0, 1, 0)
    );
}

/// The same command under a held key is queued; its answer names the first
/// task.
#[tokio::test]
async fn a_key_replay_is_queued_and_its_answer_names_the_first_task() {
    let fixture = fixture().await;
    let input = "{\"same\":1}";
    let holder = fixture
        .broker
        .enqueue_checked(
            &checked(input, keyed("replayed"), EnqueueRetention::Forever),
            SendKind::First,
        )
        .await
        .expect("the first send holds the key");
    let replay = checked(input, keyed("replayed"), EnqueueRetention::Forever)
        .send_in_statement(fixture.installation)
        .unwrap();
    let mut connection = fixture.core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .unwrap();
    assert_eq!(
        send_in(&fixture.broker, &mut transaction, &replay)
            .await
            .unwrap(),
        Ok(replay.command_id())
    );
    transaction.commit(test_deadline()).await.unwrap();
    assert_eq!(
        fixture
            .broker
            .task_send_command_result(replay.command_id())
            .await
            .unwrap(),
        CommandResult::Applied(TaskSendApplied::KeyReplayed { task_id: holder })
    );
}

/// A retention class that the database does not hold is refused at the
/// call, with its key, and nothing is written: after the commit the handle
/// reads `NotRecorded`. Once the class is registered, the same command
/// sent in a new transaction is queued.
#[tokio::test]
async fn a_class_that_is_not_registered_is_refused_at_the_call_and_the_command_stays_unused() {
    let fixture = fixture().await;
    let retention = EnqueueRetention::from_class_key("standard_9d").expect("a class key");
    let send = checked("{}", keyed("class-not-registered"), retention)
        .send_in_statement(fixture.installation)
        .unwrap();
    let mut connection = fixture.core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .unwrap();
    let refusal = SendInRefusal::Refused(TaskSendRefused::RetentionClassNotRegistered {
        class_key: "standard_9d".to_owned(),
    });
    assert_eq!(
        send_in(&fixture.broker, &mut transaction, &send)
            .await
            .unwrap(),
        Err(refusal.clone())
    );
    assert_eq!(
        refusal
            .into_error::<std::io::Error>(core_database(), send.command_id())
            .transaction_after(),
        CallerTransactionAfter::UsableNothingWritten
    );
    transaction.commit(test_deadline()).await.unwrap();
    assert_eq!(
        written(&fixture.pool, send.command_id().as_uuid()).await,
        (0, 0, 0)
    );
    assert_eq!(
        fixture
            .broker
            .task_send_command_result(send.command_id())
            .await
            .unwrap(),
        CommandResult::NotRecorded
    );

    sql::query(
        "INSERT INTO horsies_retention_classes (class_key, class_kind, retention_days, \
         heartbeat_horizon_hours, created_at) VALUES ('standard_9d', 'PERIOD', 9, NULL, now())",
    )
    .execute(&fixture.pool)
    .await
    .expect("register the class");
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .unwrap();
    assert_eq!(
        send_in(&fixture.broker, &mut transaction, &send)
            .await
            .unwrap(),
        Ok(send.command_id())
    );
    transaction.commit(test_deadline()).await.unwrap();
    assert_eq!(
        written(&fixture.pool, send.command_id().as_uuid()).await,
        (1, 0, 1)
    );
}

/// A statement that carries another installation id is refused with the
/// stored id, and writes nothing.
#[tokio::test]
async fn another_installation_is_refused_with_the_stored_id() {
    let fixture = fixture().await;
    let other = InstallationId::from_uuid(Uuid::new_v4());
    let send = checked("{}", keyed("other-installation"), EnqueueRetention::Forever)
        .send_in_statement(other)
        .unwrap();
    let mut connection = fixture.core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .unwrap();
    assert_eq!(
        send_in(&fixture.broker, &mut transaction, &send)
            .await
            .unwrap(),
        Err(SendInRefusal::OtherInstallation {
            expected: other,
            found: FoundInstallation::Recorded(fixture.installation),
        })
    );
    transaction.commit(test_deadline()).await.unwrap();
    assert_eq!(
        written(&fixture.pool, send.command_id().as_uuid()).await,
        (0, 0, 0)
    );
}

/// While the advance migrations away from this build's line run, the fence
/// of the statement refuses the line as advanced, with a row; the
/// transaction stays usable and commits.
#[tokio::test]
async fn a_line_refusal_is_a_row_and_the_transaction_commits() {
    let fixture = fixture().await;
    begin_advance_past_this_build(&fixture.pool).await;
    let send = checked("{}", SendKey::Unkeyed, EnqueueRetention::Forever)
        .send_in_statement(fixture.installation)
        .unwrap();
    let mut connection = fixture.core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .unwrap();
    let own = RELEASE_LINE;
    let next = crate::ReleaseLine::from_stored(own.as_sql() + 1).unwrap();
    assert_eq!(
        send_in(&fixture.broker, &mut transaction, &send)
            .await
            .unwrap(),
        Err(SendInRefusal::ReleaseLineSuperseded { to_line: next })
    );
    transaction.commit(test_deadline()).await.unwrap();
    assert_eq!(
        written(&fixture.pool, send.command_id().as_uuid()).await,
        (0, 0, 0)
    );
}

/// A database without `horsies_send_in` refuses the statement with
/// `42883`: the handle reads the stored line and answers
/// `HorsiesSchemaMissing` while the line is this build's, and
/// `ReleaseLineSuperseded` once an advance away from it runs.
#[tokio::test]
async fn a_missing_function_is_schema_missing_until_the_line_advances() {
    let fixture = fixture().await;
    sql::query("DROP FUNCTION horsies_send_in")
        .execute(&fixture.pool)
        .await
        .expect("drop the function on the database of this test");
    let send = checked("{}", SendKey::Unkeyed, EnqueueRetention::Forever)
        .send_in_statement(fixture.installation)
        .unwrap();
    let mut connection = fixture.core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .unwrap();
    let failed = send_in(&fixture.broker, &mut transaction, &send)
        .await
        .expect_err("the function is missing");
    let _rolled_back = transaction.rollback(test_deadline()).await;
    drop(connection);
    let sql_state = OwnTransaction::sql_state(&failed);
    let missing = SqlStateCode::parse("42883").unwrap();
    assert_eq!(sql_state, SqlStateOf::Database(missing));

    let error = fixture
        .broker
        .send_in_failure(core_database(), sql_state, failed)
        .await;
    assert!(
        matches!(
            &error,
            TaskSendInError::HorsiesSchemaMissing { database, sql_state }
                if database.as_str() == "core" && *sql_state == missing
        ),
        "{error}"
    );

    begin_advance_past_this_build(&fixture.pool).await;
    let error = fixture
        .broker
        .send_in_failure(core_database(), sql_state, "driver error")
        .await;
    let next = crate::ReleaseLine::from_stored(RELEASE_LINE.as_sql() + 1).unwrap();
    assert!(
        matches!(
            error,
            TaskSendInError::ReleaseLineSuperseded {
                own_line: own,
                to_line,
                seen: LineAdvanceSeen::MissingFunction { sql_state },
            } if to_line == next && own == RELEASE_LINE && sql_state == missing
        ),
        "{error}"
    );
}

/// A missing function whose line read then fails is `ReleaseLineNotRead`
/// with the cause of the read, not `HorsiesSchemaMissing`; the caller's
/// transaction is aborted.
#[tokio::test]
async fn a_failed_line_read_after_a_missing_function_is_release_line_not_read() {
    let fixture = fixture().await;
    sql::query("ALTER FUNCTION horsies_release_line_stage() RENAME TO moved_release_line_stage")
        .execute(&fixture.pool)
        .await
        .expect("move the line read away on the database of this test");
    let missing = SqlStateCode::parse("42883").unwrap();
    let error = fixture
        .broker
        .send_in_failure(
            core_database(),
            SqlStateOf::Database(missing),
            "driver error",
        )
        .await;
    assert_eq!(error.transaction_after(), CallerTransactionAfter::Aborted);
    assert!(
        matches!(
            &error,
            TaskSendInError::ReleaseLineNotRead {
                database,
                sql_state,
                cause: LineReadFailure::ReadFailed(_),
            } if database.as_str() == "core" && *sql_state == missing
        ),
        "{error}"
    );
}

/// Any other driver error is `StatementFailed`, with its driver error and
/// no read.
#[tokio::test]
async fn another_driver_error_is_a_statement_failure() {
    let fixture = fixture().await;
    let serialization = SqlStateOf::Database(SqlStateCode::parse("40001").unwrap());
    let error = fixture
        .broker
        .send_in_failure(core_database(), serialization, "serialization failure")
        .await;
    assert!(matches!(
        error,
        TaskSendInError::StatementFailed {
            sql_state,
            driver_error: "serialization failure",
            ..
        } if sql_state == serialization
    ));
}

/// The read of an answer row that breaks the function's contract is
/// unreadable, not an answer.
#[test]
fn a_command_row_outside_the_contract_is_refused() {
    // The reader of the rows is pure over the decoded columns; its refusal of
    // zero rows names the statement.
    let refused = recorded_command(&[]).expect_err("no row");
    assert!(refused.to_string().contains("command_result"), "{refused}");
}

/// One send that the fence refuses, run in `transaction` of the core's own
/// driver, as its send error. The statement wrote nothing.
async fn refused_send_in(
    fixture: &Fixture,
    transaction: &mut crate::db::Transaction<'_>,
) -> TaskSendInError<&'static str> {
    let send = checked("{}", SendKey::Unkeyed, EnqueueRetention::Forever)
        .send_in_statement(fixture.installation)
        .unwrap();
    let refusal = send_in(&fixture.broker, transaction, &send)
        .await
        .unwrap()
        .expect_err("the fence refuses the send");
    assert_eq!(
        written(&fixture.pool, send.command_id().as_uuid()).await,
        (0, 0, 0)
    );
    refusal.into_error(core_database(), send.command_id())
}

/// The error of one send that the line refuses, in a transaction of the
/// core's own driver that commits afterwards (the refusal wrote nothing).
async fn refused_send_in_a_committed_transaction(
    fixture: &Fixture,
) -> TaskSendInError<&'static str> {
    let mut connection = fixture.core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .unwrap();
    let error = refused_send_in(fixture, &mut transaction).await;
    transaction.commit(test_deadline()).await.unwrap();
    error
}

/// A send refused as not yet advanced while the advance to this build's
/// line migrates, and the line records a failed migration of the advance:
/// the row of the statement carries the record, so the error is
/// `ReleaseLineMigrationFailed` with it, with no other read. Not
/// retryable; the statement wrote nothing and the transaction stays usable.
#[tokio::test]
async fn a_send_refused_as_not_yet_advanced_names_a_recorded_failure_of_the_advance() {
    let fixture = fixture().await;
    crate::test_support::migrating_to_this_build_behind_the_fence(&fixture.pool).await;
    crate::test_support::record_the_refused_migration(&fixture.pool).await;

    let error = refused_send_in_a_committed_transaction(&fixture).await;

    match &error {
        TaskSendInError::ReleaseLineMigrationFailed { failed } => {
            assert_eq!(failed.to, RELEASE_LINE);
            assert_eq!(failed.own_line, RELEASE_LINE);
            assert_eq!(failed.version, 1024);
            assert_eq!(failed.failure, "a test refusal");
        }
        other => panic!("expected ReleaseLineMigrationFailed, got {other}"),
    }
    assert_eq!(
        error.code(),
        crate::TaskSendInErrorCode::ReleaseLineMigrationFailed
    );
    assert_eq!(
        error.transaction_after(),
        CallerTransactionAfter::UsableNothingWritten
    );
    assert_eq!(error.retry(), crate::SendInRetry::Never);
}

/// With no recorded failure the send stays refused as not yet advanced,
/// retried after the line settles.
#[tokio::test]
async fn a_send_refused_as_not_yet_advanced_with_no_record_stays_not_yet_advanced() {
    let fixture = fixture().await;
    crate::test_support::migrating_to_this_build_behind_the_fence(&fixture.pool).await;

    let error = refused_send_in_a_committed_transaction(&fixture).await;

    assert!(
        matches!(error, TaskSendInError::ReleaseLineNotYetAdvanced { .. }),
        "{error}"
    );
    assert_eq!(error.retry(), crate::SendInRetry::AfterLineSettles);
}

/// A recorded failure of an advance that does not migrate from a line below
/// this build's line is not named by a refusal: the advance away from this
/// build's line is `ReleaseLineSuperseded`, with no failure.
#[tokio::test]
async fn a_refusal_of_an_advance_away_from_this_line_names_no_failure() {
    let fixture = fixture().await;
    begin_advance_past_this_build(&fixture.pool).await;
    let record: String = sql::query_scalar(
        "SELECT horsies_record_line_migration_failure($1, 1024, '23505', 'a test refusal')",
    )
    .bind(RELEASE_LINE.as_sql() + 1)
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(record, "RECORDED");

    let error = refused_send_in_a_committed_transaction(&fixture).await;

    assert!(
        matches!(error, TaskSendInError::ReleaseLineSuperseded { .. }),
        "{error}"
    );
}

/// The longest wait of a test for the settle to queue its lock request.
const SETTLE_QUEUE_POLLS: u32 = 400;

/// The pause between two reads of `pg_locks`.
const SETTLE_QUEUE_POLL_PAUSE: std::time::Duration = std::time::Duration::from_millis(25);

/// The `lock_timeout` of the settle of the test below: far above the bound
/// of the refusal, so a refusal that waited for the settle fails the bound
/// and not the settle.
const SETTLE_LOCK_WAIT: &str = "SET LOCAL lock_timeout = '60s'";

/// The most that the refusal of the test below may take while the settle
/// waits.
const REFUSAL_BOUND: std::time::Duration = std::time::Duration::from_secs(10);

/// Waits until a session waits for `ACCESS EXCLUSIVE` on
/// `horsies_release_line`.
async fn wait_until_a_settle_is_queued(pool: &TestPool) {
    for _poll in 0..SETTLE_QUEUE_POLLS {
        let waiting: i64 = sql::query_scalar(
            "SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation \
             WHERE c.relname = 'horsies_release_line' AND l.mode = 'AccessExclusiveLock' \
             AND NOT l.granted",
        )
        .fetch_one(pool)
        .await
        .expect("read the lock queue");
        if waiting > 0 {
            return;
        }
        tokio::time::sleep(SETTLE_QUEUE_POLL_PAUSE).await;
    }
    panic!("the settle did not queue its lock request");
}

/// The caller's transaction holds the fence lock (`ACCESS SHARE` on
/// `horsies_release_line`) from its first statement to its end. While a
/// settle of the advance waits for that end (`ACCESS EXCLUSIVE`), a further
/// statement of the same transaction that the line refuses as not yet
/// advanced returns its error with the recorded failure at once: the answer
/// is in the row of the statement, and no second connection reads the
/// record behind the queued settle. After the caller commits, the settle
/// finishes.
#[tokio::test]
async fn a_refusal_returns_while_a_settle_waits_for_the_open_transaction() {
    let fixture = fixture().await;
    crate::test_support::migrating_to_this_build_behind_the_fence(&fixture.pool).await;
    crate::test_support::record_the_refused_migration(&fixture.pool).await;
    let mut connection = fixture.core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, test_deadline())
        .await
        .unwrap();
    let first = refused_send_in(&fixture, &mut transaction).await;
    assert!(
        matches!(first, TaskSendInError::ReleaseLineMigrationFailed { .. }),
        "{first}"
    );

    let settle_pool = fixture.pool.clone();
    let settle = tokio::spawn(async move {
        let mut settling = settle_pool.begin().await.expect("begin the settle");
        let _bounded = sql::query(SETTLE_LOCK_WAIT)
            .execute(&mut settling)
            .await
            .expect("bound the lock wait of the settle");
        let answer: String = sql::query_scalar("SELECT horsies_settle_line_advance($1)")
            .bind(RELEASE_LINE.as_sql())
            .fetch_one(&mut settling)
            .await
            .expect("settle the advance");
        settling.commit().await.expect("commit the settle");
        answer
    });
    wait_until_a_settle_is_queued(&fixture.pool).await;

    let second = tokio::time::timeout(REFUSAL_BOUND, refused_send_in(&fixture, &mut transaction))
        .await
        .expect("the refusal returns while the settle waits");
    assert!(
        matches!(second, TaskSendInError::ReleaseLineMigrationFailed { .. }),
        "{second}"
    );

    transaction.commit(test_deadline()).await.unwrap();
    assert_eq!(settle.await.expect("the settle task ends"), "SETTLED");
}
