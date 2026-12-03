//! The send of a task in the caller's transaction through the Rust API,
//! against PostgreSQL, through both adapters: one test per outcome of the
//! statement, of the caller's transaction around it, and of the read of
//! the command's answer.
//!
//! Each test runs on a database of its own, a copy of the core's test
//! template (`core/src/test_support/database.rs`): the installed schema,
//! Rust family. The app's handle and the caller's transaction run on that
//! database, except where a test names another one.

#![cfg(all(feature = "tokio-postgres", feature = "sqlx"))]
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use horsies::{
    task, AppConfig, AppDatabase, AppDatabases, AppTransaction, CallerTransaction,
    CallerTransactionAfter, CommandId, CommandReadError, CommandResult, DeclaredAppDatabase,
    FoundInstallation, Horsies, IdempotencyKey, LineAdvanceSeen, Queued, SendInRetry, SqlStateCode,
    SqlStateOf, SqlxCaller, TaskError, TaskFunction, TaskSendApplied, TaskSendInError,
    TaskSendOptions, TaskSendRefused, TokioPostgresCaller, WholeSeconds,
};
use horsies_core::{CallerRow, CallerStatement, StatementValue};
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Postgres};
use uuid::Uuid;

/// The test databases of the core. This binary creates copies of the
/// template, and empty databases.
#[allow(dead_code)]
#[path = "../../../../core/src/test_support/database.rs"]
mod test_database;

use test_database::TestDatabase;

/// Installs the schema into a test template through the public API, with
/// the Rust client family.
async fn install_template(url: &str) {
    let broker = horsies_core::PostgresBroker::connect(url, horsies_core::ClientFamily::Rust)
        .await
        .expect("connect the template broker");
    broker
        .migrate()
        .await
        .expect("install the schema into the test template");
    broker.close().await;
}

/// The app database of every test.
const CORE: &str = "core";

/// The delay of the delayed send, in seconds.
const DELAY_SECONDS: u32 = 60;

/// How long the caller's transaction of the delayed send stays open after
/// the send: the commit comes at least this long after the statement.
const HELD_AFTER_SEND: Duration = Duration::from_secs(1);

/// The bound of the wait for a session that waits for a lock: polls, and
/// the time between two polls.
const LOCK_WAIT_POLLS: u32 = 100;
const LOCK_WAIT_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// The lock wait of a release line transition in a test: the transition
/// waits for no other session here, and a wait past it fails the test.
const TRANSITION_LOCK_WAIT_SQL: &str = "SET LOCAL lock_timeout = '10s'";

#[task("send_in_receipt")]
async fn send_receipt(order_id: u32) -> Result<u32, TaskError<Infallible>> {
    Ok(order_id)
}

type ReceiptFunction = TaskFunction<send_receipt::Input, u32, Infallible>;
type ReceiptQueued = Queued<TaskSendApplied<u32, Infallible>, TaskSendRefused>;
type ReceiptResult = CommandResult<TaskSendApplied<u32, Infallible>, TaskSendRefused>;
type ReceiptCommandId = CommandId<TaskSendApplied<u32, Infallible>, TaskSendRefused>;
type ReceiptSendInError<D> = TaskSendInError<D, ReceiptCommandId>;

async fn pool_of(url: &str) -> PgPool {
    PgPoolOptions::new()
        .max_connections(2)
        .connect(url)
        .await
        .unwrap()
}

/// The config of an app on `url` that declares the app database `core`.
fn config_on(url: &str) -> AppConfig {
    AppConfig {
        app_databases: AppDatabases::new([(CORE, AppDatabase::same_as_horsies_database())])
            .unwrap(),
        ..AppConfig::from_database_url(
            url,
            horsies::OutageTolerance::none(),
            horsies::KeyHorizon::from_days(1).expect("one day is a key horizon"),
        )
    }
}

/// An app on `url` with the task registered, its typed function, and its
/// app database `core`.
fn app_on(url: &str) -> (Horsies, ReceiptFunction, DeclaredAppDatabase) {
    let mut app = Horsies::new(config_on(url)).unwrap();
    let function = send_receipt::register(&mut app).unwrap();
    let core = app.app_database(CORE).unwrap();
    (app, function, core)
}

fn keyed(key: &str) -> TaskSendOptions {
    TaskSendOptions::new().idempotency_key(IdempotencyKey::new(key).unwrap())
}

/// Send `order_id` with `options` in `transaction` through `function`.
async fn send_in_sqlx(
    function: &ReceiptFunction,
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    core: &DeclaredAppDatabase,
    options: TaskSendOptions,
    order_id: u32,
) -> Result<ReceiptQueued, ReceiptSendInError<sqlx::Error>> {
    let mut caller = SqlxCaller::new(transaction);
    function
        .send_in_with_options(
            &mut AppTransaction::new(&mut caller, core),
            options,
            send_receipt::Input { order_id },
        )
        .await
}

/// Whether the live table holds the task `task_id`.
async fn task_exists(pool: &PgPool, task_id: Uuid) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM horsies_tasks WHERE id = $1)")
        .bind(task_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// The answer rows of the command `command_id`.
async fn answer_rows(pool: &PgPool, command_id: Uuid) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM horsies_command_answers WHERE command_id = $1")
        .bind(command_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// The transaction is usable: a statement runs in it.
async fn assert_usable(transaction: &mut sqlx::Transaction<'_, Postgres>) {
    let one: i32 = sqlx::query_scalar("SELECT 1")
        .fetch_one(&mut **transaction)
        .await
        .expect("the caller's transaction is usable");
    assert_eq!(one, 1);
}

/// A send whose statement ran once: the app's handle has installed and
/// read its installation id, so a later change of the database meets the
/// statement, not the install.
async fn warm_up(function: &ReceiptFunction, pool: &PgPool, core: &DeclaredAppDatabase) {
    let mut transaction = pool.begin().await.unwrap();
    let _queued = send_in_sqlx(function, &mut transaction, core, TaskSendOptions::new(), 1)
        .await
        .unwrap();
    transaction.rollback().await.unwrap();
}

/// The generated helper sends in the caller's transaction; before the
/// commit the answer is `NotRecorded`; after it, `Enqueued` with the
/// handle of the task whose id is the command id.
#[tokio::test]
async fn a_send_commits_with_the_callers_transaction_and_its_answer_is_the_task() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (app, _function, core) = app_on(database.url());

    let mut transaction = pool.begin().await.unwrap();
    let queued = {
        let mut caller = SqlxCaller::new(&mut transaction);
        send_receipt::send_in(&app, &mut AppTransaction::new(&mut caller, &core), 7)
            .await
            .unwrap()
    };
    let command_id = queued.command_id();
    assert!(matches!(
        app.command_result(&command_id).await,
        Ok(CommandResult::NotRecorded)
    ));
    transaction.commit().await.unwrap();

    assert!(task_exists(&pool, command_id.as_uuid()).await);
    match app.command_result(&command_id).await {
        Ok(CommandResult::Applied(TaskSendApplied::Enqueued(handle))) => {
            assert_eq!(handle.task_id(), command_id.as_uuid());
        }
        other => panic!("expected Enqueued, got {other:?}"),
    }
    pool.close().await;
    database.drop().await;
}

/// tokio-postgres: a send that the caller rolls back leaves no task, no
/// answer and no key reservation, and its answer stays `NotRecorded`.
#[tokio::test]
async fn a_rolled_back_send_leaves_nothing() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (app, function, core) = app_on(database.url());
    let mut client = database.connect().await;

    let mut transaction = client.transaction().await.unwrap();
    let queued = {
        let mut caller = TokioPostgresCaller::new(&mut transaction);
        function
            .with_options(keyed("rolled-back"))
            .send_in(
                &mut AppTransaction::new(&mut caller, &core),
                send_receipt::Input { order_id: 7 },
            )
            .await
            .unwrap()
    };
    transaction.rollback().await.unwrap();

    let command_id = queued.command_id();
    assert!(!task_exists(&pool, command_id.as_uuid()).await);
    assert_eq!(answer_rows(&pool, command_id.as_uuid()).await, 0);
    let reservations: i64 = sqlx::query_scalar("SELECT count(*) FROM horsies_key_reservations")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(reservations, 0);
    assert!(matches!(
        app.command_result(&command_id).await,
        Ok(CommandResult::NotRecorded)
    ));
    pool.close().await;
    database.drop().await;
}

/// A key that another task holds with another command is refused at the
/// call with its holder; the transaction stays usable and its commit
/// records the refusal, which the command id of the answer row reads.
#[tokio::test]
async fn a_key_conflict_is_refused_at_the_call_and_recorded_at_the_commit() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (app, function, core) = app_on(database.url());
    let holder = function
        .send_with_options(keyed("conflict"), send_receipt::Input { order_id: 7 })
        .await
        .unwrap()
        .task_id();

    let mut transaction = pool.begin().await.unwrap();
    let refused = send_in_sqlx(&function, &mut transaction, &core, keyed("conflict"), 8)
        .await
        .unwrap_err();
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::UsableAnswerWritten
    );
    assert_eq!(refused.retry(), SendInRetry::Never);
    let command_id = match refused {
        TaskSendInError::Refused {
            command_id,
            refusal: TaskSendRefused::KeyConflict { holder_task_id },
        } if holder_task_id == holder => command_id,
        other => panic!("expected Refused(KeyConflict), got {other:?}"),
    };
    assert_usable(&mut transaction).await;
    transaction.commit().await.unwrap();

    let recorded: Uuid = sqlx::query_scalar(
        "SELECT command_id FROM horsies_command_answers \
         WHERE subject_task_id = $1 AND answer = 'KEY_CONFLICT'",
    )
    .bind(holder)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(recorded, command_id.as_uuid());
    assert!(matches!(
        app.command_result(&command_id).await,
        Ok(CommandResult::Refused(TaskSendRefused::KeyConflict { holder_task_id }))
            if holder_task_id == holder
    ));
    pool.close().await;
    database.drop().await;
}

/// The task of a plain send of `order_id` under the key `key`.
async fn first_keyed_task(function: &ReceiptFunction, key: &str, order_id: u32) -> Uuid {
    function
        .send_with_options(keyed(key), send_receipt::Input { order_id })
        .await
        .unwrap()
        .task_id()
}

/// After the commit, the queued send `queued` is a key replay of the task
/// `first`: no task has its command id, and its answer is `KeyReplayed`
/// with the handle of `first`. A send whose options were dropped is
/// unkeyed: its own task exists and its answer is `Enqueued`.
async fn assert_key_replayed(app: &Horsies, pool: &PgPool, queued: &ReceiptQueued, first: Uuid) {
    let command_id = queued.command_id();
    assert!(!task_exists(pool, command_id.as_uuid()).await);
    match app.command_result(&command_id).await {
        Ok(CommandResult::Applied(TaskSendApplied::KeyReplayed(handle))) => {
            assert_eq!(handle.task_id(), first);
        }
        other => panic!("expected KeyReplayed, got {other:?}"),
    }
}

/// The same command under a held key, sent through the generated
/// `with_options(..).send_in`, is queued; after the commit its answer is
/// `KeyReplayed` with the handle of the first task, and no task has the
/// command id. The key reaches the statement only through the options of
/// the generated helper.
#[tokio::test]
async fn a_key_replay_is_queued_and_its_answer_names_the_first_task() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (app, function, core) = app_on(database.url());
    let first = first_keyed_task(&function, "replay", 7).await;

    let mut transaction = pool.begin().await.unwrap();
    let queued = {
        let mut caller = SqlxCaller::new(&mut transaction);
        send_receipt::with_options(keyed("replay"))
            .send_in(&app, &mut AppTransaction::new(&mut caller, &core), 7)
            .await
            .unwrap()
    };
    transaction.commit().await.unwrap();

    assert_key_replayed(&app, &pool, &queued, first).await;
    pool.close().await;
    database.drop().await;
}

/// The same command under a held key, sent through
/// `TaskFunction::with_options(..).send_in`, is a key replay: the options of
/// the function's send reach the statement.
#[tokio::test]
async fn a_key_replay_through_the_options_of_the_function_is_queued() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (app, function, core) = app_on(database.url());
    let first = first_keyed_task(&function, "function-replay", 7).await;

    let mut transaction = pool.begin().await.unwrap();
    let queued = {
        let mut caller = SqlxCaller::new(&mut transaction);
        function
            .with_options(keyed("function-replay"))
            .send_in(
                &mut AppTransaction::new(&mut caller, &core),
                send_receipt::Input { order_id: 7 },
            )
            .await
            .unwrap()
    };
    transaction.commit().await.unwrap();

    assert_key_replayed(&app, &pool, &queued, first).await;
    pool.close().await;
    database.drop().await;
}

/// A retention class that the database does not hold is refused at the
/// call with its key; the statement writes nothing, so the answer stays
/// `NotRecorded`. The app's config declares the period; the handle that it
/// shares was built with the default coverage, so its install did not
/// register the class.
#[tokio::test]
async fn a_retention_class_that_is_not_registered_is_refused_and_writes_nothing() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let nine_days = chrono::Duration::days(9);
    let mut config = config_on(database.url());
    config.retention.retention_periods = vec![nine_days];
    let manifest = horsies_core::manifest::producer_manifest(
        &config.database,
        horsies::SchemaMode::MigrateAndValidate,
        &config.app_databases,
    )
    .unwrap();
    let connection = horsies::CoreConnection::new(
        manifest,
        horsies_core::PoolProfile::Producer,
        horsies_core::ClientFamily::Rust,
    );
    let mut app = Horsies::with_core_connection(config, std::sync::Arc::new(connection)).unwrap();
    let function = send_receipt::register(&mut app).unwrap();
    let core = app.app_database(CORE).unwrap();
    let period = horsies::RetentionDays::parse_period(nine_days).unwrap();
    let options = TaskSendOptions::new().retention(horsies::SendRetention::Period(period));

    let mut transaction = pool.begin().await.unwrap();
    let refused = send_in_sqlx(&function, &mut transaction, &core, options, 7)
        .await
        .unwrap_err();
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::UsableNothingWritten
    );
    assert_eq!(refused.retry(), SendInRetry::InNewTransaction);
    let command_id = match refused {
        TaskSendInError::Refused {
            command_id,
            refusal: TaskSendRefused::RetentionClassNotRegistered { class_key },
        } if class_key == "standard_9d" => command_id,
        other => panic!("expected Refused(RetentionClassNotRegistered), got {other:?}"),
    };
    assert_usable(&mut transaction).await;
    transaction.commit().await.unwrap();
    let tasks: i64 = sqlx::query_scalar("SELECT count(*) FROM horsies_tasks")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(tasks, 0);
    let answers: i64 = sqlx::query_scalar("SELECT count(*) FROM horsies_command_answers")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(answers, 0);
    assert!(matches!(
        app.command_result(&command_id).await,
        Ok(CommandResult::NotRecorded)
    ));
    pool.close().await;
    database.drop().await;
}

/// A caller's transaction on a horsies database of another installation
/// is refused with the stored id; nothing is written there and the
/// transaction stays usable.
#[tokio::test]
async fn a_transaction_on_another_installation_is_refused_with_the_stored_id() {
    let horsies_database = TestDatabase::create().await;
    let other = TestDatabase::create().await;
    let other_pool = pool_of(other.url()).await;
    let reset: String = sqlx::query_scalar(
        "SELECT outcome FROM horsies_reset_installation(\
         (SELECT installation_id FROM horsies_installation))",
    )
    .fetch_one(&other_pool)
    .await
    .unwrap();
    assert_eq!(reset, "RESET");
    let stored: Uuid = sqlx::query_scalar("SELECT installation_id FROM horsies_installation")
        .fetch_one(&other_pool)
        .await
        .unwrap();
    let (_app, function, core) = app_on(horsies_database.url());

    let mut transaction = other_pool.begin().await.unwrap();
    let refused = send_in_sqlx(
        &function,
        &mut transaction,
        &core,
        TaskSendOptions::new(),
        7,
    )
    .await
    .unwrap_err();
    match &refused {
        TaskSendInError::TransactionOnOtherDatabase {
            database,
            found: FoundInstallation::Recorded(found),
            ..
        } => {
            assert_eq!(database.as_str(), CORE);
            assert_eq!(found.as_uuid(), stored);
        }
        other => panic!("expected TransactionOnOtherDatabase, got {other:?}"),
    }
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::UsableNothingWritten
    );
    assert_usable(&mut transaction).await;
    transaction.commit().await.unwrap();
    let tasks: i64 = sqlx::query_scalar("SELECT count(*) FROM horsies_tasks")
        .fetch_one(&other_pool)
        .await
        .unwrap();
    assert_eq!(tasks, 0);
    other_pool.close().await;
    other.drop().await;
    horsies_database.drop().await;
}

/// Reset the installation id of the database of `pool`, on a connection of
/// its own (committed at once): the new id.
async fn reset_installation(pool: &PgPool) -> Uuid {
    let reset: (String, Uuid) = sqlx::query_as(
        "SELECT outcome, installation_id FROM horsies_reset_installation(\
         (SELECT installation_id FROM horsies_installation))",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(reset.0, "RESET");
    reset.1
}

/// When the sqlx adapter of [`ResettingCaller`] resets the installation id.
#[derive(Clone, Copy)]
enum ResetBefore {
    /// It never resets.
    Never,
    /// It resets before its statement of this number (from 1).
    Statement(u32),
}

/// The sqlx adapter, counting its statements. Before the statement that
/// `reset_before` names, it resets the installation id on `pool`, outside
/// the caller's transaction.
struct ResettingCaller<'a, 'c> {
    inner: SqlxCaller<'a, 'c>,
    pool: PgPool,
    reset_before: ResetBefore,
    statements: u32,
}

impl CallerTransaction for ResettingCaller<'_, '_> {
    type Error = sqlx::Error;

    async fn query_one(&mut self, statement: &CallerStatement) -> Result<CallerRow, sqlx::Error> {
        self.statements += 1;
        match self.reset_before {
            ResetBefore::Statement(number) if number == self.statements => {
                let _reset = reset_installation(&self.pool).await;
            }
            ResetBefore::Statement(_) | ResetBefore::Never => {}
        }
        self.inner.query_one(statement).await
    }

    fn sql_state(error: &sqlx::Error) -> SqlStateOf {
        <SqlxCaller<'_, '_> as CallerTransaction>::sql_state(error)
    }
}

/// Send `order_id` in `transaction` through the adapter that resets as
/// `reset_before` says: the answer and the statements that ran.
async fn send_in_resetting(
    function: &ReceiptFunction,
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    core: &DeclaredAppDatabase,
    pool: &PgPool,
    reset_before: ResetBefore,
    order_id: u32,
) -> (Result<ReceiptQueued, ReceiptSendInError<sqlx::Error>>, u32) {
    let mut caller = ResettingCaller {
        inner: SqlxCaller::new(transaction),
        pool: pool.clone(),
        reset_before,
        statements: 0,
    };
    let sent = function
        .send_in(
            &mut AppTransaction::new(&mut caller, core),
            send_receipt::Input { order_id },
        )
        .await;
    (sent, caller.statements)
}

/// An installation reset between two sends of one caller's transaction:
/// the second statement finds the new id, the handle reads its own id
/// again, and the send runs once more on the new id in the same
/// transaction. Both tasks commit; a later send carries the new id at its
/// first statement.
#[tokio::test]
async fn a_reset_between_two_sends_in_one_transaction_queues_the_second_send() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (_app, function, core) = app_on(database.url());

    let mut transaction = pool.begin().await.unwrap();
    let first = send_in_sqlx(
        &function,
        &mut transaction,
        &core,
        TaskSendOptions::new(),
        1,
    )
    .await
    .unwrap();
    let _reset = reset_installation(&pool).await;
    let (second, statements) = send_in_resetting(
        &function,
        &mut transaction,
        &core,
        &pool,
        ResetBefore::Never,
        2,
    )
    .await;
    let second = second.unwrap();
    assert_eq!(
        statements, 2,
        "the refused statement and the one on the new id"
    );
    transaction.commit().await.unwrap();

    assert!(task_exists(&pool, first.command_id().as_uuid()).await);
    assert!(task_exists(&pool, second.command_id().as_uuid()).await);
    let mut later = pool.begin().await.unwrap();
    let (third, statements) =
        send_in_resetting(&function, &mut later, &core, &pool, ResetBefore::Never, 3).await;
    let _third = third.unwrap();
    assert_eq!(statements, 1, "the handle keeps the new id");
    later.rollback().await.unwrap();
    pool.close().await;
    database.drop().await;
}

/// A second reset in the same send: the handle keeps the id of the first
/// reset, and the statement on it finds the id of the second. The send
/// ends with the refusal of that second statement; nothing is written and
/// the transaction stays usable.
#[tokio::test]
async fn a_second_reset_in_the_same_send_is_a_transaction_on_another_database() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (_app, function, core) = app_on(database.url());
    warm_up(&function, &pool, &core).await;
    let first_reset = reset_installation(&pool).await;

    let mut transaction = pool.begin().await.unwrap();
    let (refused, statements) = send_in_resetting(
        &function,
        &mut transaction,
        &core,
        &pool,
        ResetBefore::Statement(2),
        7,
    )
    .await;
    let refused = refused.unwrap_err();
    let second_reset: Uuid = sqlx::query_scalar("SELECT installation_id FROM horsies_installation")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_ne!(second_reset, first_reset);
    assert_eq!(
        statements, 2,
        "one statement more after the recheck, and no third"
    );
    match &refused {
        TaskSendInError::TransactionOnOtherDatabase {
            expected,
            found: FoundInstallation::Recorded(found),
            ..
        } => {
            assert_eq!(expected.as_uuid(), first_reset);
            assert_eq!(found.as_uuid(), second_reset);
        }
        other => panic!("expected TransactionOnOtherDatabase, got {other:?}"),
    }
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::UsableNothingWritten
    );
    assert_usable(&mut transaction).await;
    transaction.commit().await.unwrap();
    let tasks: i64 = sqlx::query_scalar("SELECT count(*) FROM horsies_tasks")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(tasks, 0);
    pool.close().await;
    database.drop().await;
}

/// A caller's transaction on a database with no horsies schema fails with
/// `42883`; the app's database holds this build's line, so the error is
/// `HorsiesSchemaMissing` and the server aborted the transaction.
#[tokio::test]
async fn a_transaction_on_a_database_without_the_schema_is_schema_missing() {
    let horsies_database = TestDatabase::create().await;
    let empty = TestDatabase::create_empty().await;
    let empty_pool = pool_of(empty.url()).await;
    let (_app, function, core) = app_on(horsies_database.url());

    let mut transaction = empty_pool.begin().await.unwrap();
    let refused = send_in_sqlx(
        &function,
        &mut transaction,
        &core,
        TaskSendOptions::new(),
        7,
    )
    .await
    .unwrap_err();
    let missing = SqlStateCode::parse("42883").unwrap();
    assert!(
        matches!(
            &refused,
            TaskSendInError::HorsiesSchemaMissing { database, sql_state }
                if database.as_str() == CORE && *sql_state == missing
        ),
        "{refused:?}"
    );
    assert_eq!(refused.transaction_after(), CallerTransactionAfter::Aborted);
    transaction.rollback().await.unwrap();
    empty_pool.close().await;
    empty.drop().await;
    horsies_database.drop().await;
}

/// A missing function whose line read on the app's handle then fails is
/// `ReleaseLineNotRead`, not `HorsiesSchemaMissing`.
#[tokio::test]
async fn a_failed_line_read_after_a_missing_function_is_release_line_not_read() {
    let horsies_database = TestDatabase::create().await;
    let pool = pool_of(horsies_database.url()).await;
    let empty = TestDatabase::create_empty().await;
    let empty_pool = pool_of(empty.url()).await;
    let (_app, function, core) = app_on(horsies_database.url());
    warm_up(&function, &pool, &core).await;
    sqlx::query("ALTER FUNCTION horsies_release_line_stage() RENAME TO moved_release_line_stage")
        .execute(&pool)
        .await
        .unwrap();

    let mut transaction = empty_pool.begin().await.unwrap();
    let refused = send_in_sqlx(
        &function,
        &mut transaction,
        &core,
        TaskSendOptions::new(),
        7,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(refused, TaskSendInError::ReleaseLineNotRead { .. }),
        "{refused:?}"
    );
    assert_eq!(refused.transaction_after(), CallerTransactionAfter::Aborted);
    transaction.rollback().await.unwrap();
    pool.close().await;
    empty_pool.close().await;
    empty.drop().await;
    horsies_database.drop().await;
}

/// The line that the database settled.
async fn settled_line(pool: &PgPool) -> i32 {
    sqlx::query_scalar("SELECT settled_line FROM horsies_release_line WHERE only_row")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Moves the database of `pool` from its settled line to the next one,
/// through `MIGRATING`: from then on the fence refuses this build's
/// writes.
async fn begin_advance(pool: &PgPool) -> i32 {
    let own = settled_line(pool).await;
    let requested: String = sqlx::query_scalar(
        "SELECT outcome FROM horsies_request_line_advance($1, $2, 'send in test')",
    )
    .bind(own)
    .bind(own + 1)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(requested, "REQUESTED");
    let mut transition = pool.begin().await.unwrap();
    let _bounded = sqlx::query(TRANSITION_LOCK_WAIT_SQL)
        .execute(&mut *transition)
        .await
        .unwrap();
    let began: String = sqlx::query_scalar("SELECT horsies_begin_line_migration($1)")
        .bind(own + 1)
        .fetch_one(&mut *transition)
        .await
        .unwrap();
    assert_eq!(began, "MIGRATING");
    transition.commit().await.unwrap();
    own
}

/// While the advance migrations away from this build's line run, the fence
/// of the statement refuses with a row: `ReleaseLineSuperseded` with the
/// target line, and the transaction stays usable.
#[tokio::test]
async fn an_advanced_line_is_refused_and_the_transaction_stays_usable() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (_app, function, core) = app_on(database.url());
    warm_up(&function, &pool, &core).await;
    let own = begin_advance(&pool).await;

    let mut transaction = pool.begin().await.unwrap();
    let refused = send_in_sqlx(
        &function,
        &mut transaction,
        &core,
        TaskSendOptions::new(),
        7,
    )
    .await
    .unwrap_err();
    match &refused {
        TaskSendInError::ReleaseLineSuperseded {
            own_line,
            to_line,
            seen: LineAdvanceSeen::FenceAnswered,
        } => {
            assert_eq!(i32::from(own_line.get()), own);
            assert_eq!(i32::from(to_line.get()), own + 1);
        }
        other => panic!("expected ReleaseLineSuperseded, got {other:?}"),
    }
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::UsableNothingWritten
    );
    assert_eq!(refused.retry(), SendInRetry::Never);
    assert_usable(&mut transaction).await;
    transaction.commit().await.unwrap();
    pool.close().await;
    database.drop().await;
}

/// A database that admits no line yet (the fence's body before the first
/// settle) refuses with a row: `ReleaseLineNotYetAdvanced`, retried after
/// the line settles, and the transaction stays usable.
#[tokio::test]
async fn a_line_not_yet_admitted_is_refused_and_the_transaction_stays_usable() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (_app, function, core) = app_on(database.url());
    warm_up(&function, &pool, &core).await;
    sqlx::query(
        "CREATE OR REPLACE FUNCTION horsies_release_line_fence_answer(p_line integer) \
         RETURNS text LANGUAGE plpgsql VOLATILE AS $$ \
         BEGIN RETURN 'LINE_NOT_YET_ADVANCED'; END $$",
    )
    .execute(&pool)
    .await
    .unwrap();
    // The stage of that body: no line has settled, so the stage has no row.
    sqlx::query(
        "CREATE OR REPLACE FUNCTION horsies_release_line_fence_stage() \
         RETURNS TABLE(state text, settled_line integer, target_line integer) \
         LANGUAGE plpgsql VOLATILE AS $$ \
         BEGIN RETURN; END $$",
    )
    .execute(&pool)
    .await
    .unwrap();

    let mut transaction = pool.begin().await.unwrap();
    let refused = send_in_sqlx(
        &function,
        &mut transaction,
        &core,
        TaskSendOptions::new(),
        7,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(refused, TaskSendInError::ReleaseLineNotYetAdvanced { .. }),
        "{refused:?}"
    );
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::UsableNothingWritten
    );
    assert_eq!(refused.retry(), SendInRetry::AfterLineSettles);
    assert_usable(&mut transaction).await;
    transaction.commit().await.unwrap();
    pool.close().await;
    database.drop().await;
}

/// tokio-postgres: a transaction that already failed refuses the statement
/// with `25P02`: `StatementFailed` with that SQLSTATE and the driver's
/// error, under the driver's retry rule.
#[tokio::test]
async fn a_failed_transaction_is_a_statement_failure_with_its_sqlstate() {
    let database = TestDatabase::create().await;
    let (_app, function, core) = app_on(database.url());
    let mut client = database.connect().await;
    let mut transaction = client.transaction().await.unwrap();
    assert!(
        transaction.simple_query("SELECT 1/0").await.is_err(),
        "the division fails the transaction"
    );

    let refused = {
        let mut caller = TokioPostgresCaller::new(&mut transaction);
        function
            .send_in(
                &mut AppTransaction::new(&mut caller, &core),
                send_receipt::Input { order_id: 7 },
            )
            .await
            .unwrap_err()
    };
    let in_failed_transaction = SqlStateOf::Database(SqlStateCode::parse("25P02").unwrap());
    assert!(
        matches!(
            &refused,
            TaskSendInError::StatementFailed { sql_state, .. } if *sql_state == in_failed_transaction
        ),
        "{refused:?}"
    );
    assert_eq!(refused.transaction_after(), CallerTransactionAfter::Aborted);
    assert_eq!(refused.retry(), SendInRetry::DriverRule);
    transaction.rollback().await.unwrap();
    database.drop().await;
}

/// Under `REPEATABLE READ`, a key that another transaction committed after
/// the caller's snapshot is a serialization failure (`40001`): the whole
/// transaction runs again, and the retry answers the key replay.
#[tokio::test]
async fn a_repeatable_read_send_after_another_commit_of_its_key_retries_the_whole_transaction() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (app, function, core) = app_on(database.url());
    // The startup install of the documented rule: the schema install
    // registers the retention class before the caller's snapshot.
    let _installed = app.install_schema().await.unwrap();

    let mut transaction = pool.begin().await.unwrap();
    let _isolation = sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *transaction)
        .await
        .unwrap();
    assert_usable(&mut transaction).await;
    let first = function
        .send_with_options(keyed("snapshot"), send_receipt::Input { order_id: 7 })
        .await
        .unwrap()
        .task_id();
    let refused = send_in_sqlx(&function, &mut transaction, &core, keyed("snapshot"), 7)
        .await
        .unwrap_err();
    let serialization = SqlStateOf::Database(SqlStateCode::parse("40001").unwrap());
    assert!(
        matches!(
            &refused,
            TaskSendInError::StatementFailed { sql_state, .. } if *sql_state == serialization
        ),
        "{refused:?}"
    );
    assert_eq!(refused.retry(), SendInRetry::WholeTransaction);
    transaction.rollback().await.unwrap();

    let mut retry = pool.begin().await.unwrap();
    let _isolation = sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *retry)
        .await
        .unwrap();
    let queued = send_in_sqlx(&function, &mut retry, &core, keyed("snapshot"), 7)
        .await
        .unwrap();
    retry.commit().await.unwrap();
    match app.command_result(&queued.command_id()).await {
        Ok(CommandResult::Applied(TaskSendApplied::KeyReplayed(handle))) => {
            assert_eq!(handle.task_id(), first);
        }
        other => panic!("expected KeyReplayed, got {other:?}"),
    }
    pool.close().await;
    database.drop().await;
}

/// The sessions of the test database that wait for a lock.
async fn lock_waiters(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_activity \
         WHERE datname = current_database() AND wait_event_type = 'Lock'",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Waits until a session of the test database waits for a lock, at most
/// [`LOCK_WAIT_POLLS`] polls.
async fn until_a_session_waits(pool: &PgPool) {
    for _poll in 0..LOCK_WAIT_POLLS {
        if lock_waiters(pool).await > 0 {
            return;
        }
        tokio::time::sleep(LOCK_WAIT_POLL_INTERVAL).await;
    }
    panic!("no session waited for the key reservation within the bound");
}

/// A keyed send in the caller's transaction holds its new key reservation
/// until the caller's transaction ends: a plain send of the same key waits
/// for the commit, then answers with the task of the send.
#[tokio::test]
async fn a_keyed_send_holds_its_key_until_the_caller_commits() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (_app, function, core) = app_on(database.url());

    let mut transaction = pool.begin().await.unwrap();
    let queued = send_in_sqlx(&function, &mut transaction, &core, keyed("held"), 7)
        .await
        .unwrap();
    let plain = function.clone();
    let waiting = tokio::spawn(async move {
        plain
            .send_with_options(keyed("held"), send_receipt::Input { order_id: 7 })
            .await
            .map(|handle| handle.task_id())
    });
    until_a_session_waits(&pool).await;
    assert!(!waiting.is_finished());
    transaction.commit().await.unwrap();

    let sent = waiting.await.unwrap().unwrap();
    assert_eq!(sent, queued.command_id().as_uuid());
    pool.close().await;
    database.drop().await;
}

/// The due time of a delayed send counts from the statement, not from the
/// caller's commit.
#[tokio::test]
async fn a_delayed_send_counts_its_delay_from_the_statement() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (_app, function, core) = app_on(database.url());
    let delay = WholeSeconds::from_secs(DELAY_SECONDS);

    let mut transaction = pool.begin().await.unwrap();
    let before: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
    let queued = send_in_sqlx(
        &function,
        &mut transaction,
        &core,
        TaskSendOptions::new().delay(delay),
        7,
    )
    .await
    .unwrap();
    tokio::time::sleep(HELD_AFTER_SEND).await;
    let before_commit: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    let due: DateTime<Utc> =
        sqlx::query_scalar("SELECT enqueued_at FROM horsies_tasks WHERE id = $1")
            .bind(queued.command_id().as_uuid())
            .fetch_one(&pool)
            .await
            .unwrap();
    let statement_time = due - chrono::Duration::seconds(i64::from(DELAY_SECONDS));
    assert!(statement_time >= before, "{statement_time} < {before}");
    assert!(
        statement_time <= before_commit - chrono::Duration::from_std(HELD_AFTER_SEND).unwrap(),
        "the due time counts from the commit: {statement_time}, commit after {before_commit}"
    );
    pool.close().await;
    database.drop().await;
}

/// The app's handle cannot reach its server: the send is
/// `HandleConnectFailed` before any statement, and the caller's
/// transaction is as it was. The read of an answer fails as `ReadFailed`,
/// whose cause may clear.
#[tokio::test]
async fn an_unreachable_app_handle_fails_before_any_statement() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let absent = test_database::with_database(
        &test_database::server_url(),
        &format!(
            "{}absent_{}",
            test_database::database_name_prefix(),
            Uuid::new_v4().simple()
        ),
    );
    let mut config = config_on(&absent);
    config.database.pool_timeout_seconds = 1;
    let mut app = Horsies::new(config).unwrap();
    let function = send_receipt::register(&mut app).unwrap();
    let core = app.app_database(CORE).unwrap();

    let mut transaction = pool.begin().await.unwrap();
    let refused = send_in_sqlx(
        &function,
        &mut transaction,
        &core,
        TaskSendOptions::new(),
        7,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(refused, TaskSendInError::HandleConnectFailed(_)),
        "{refused:?}"
    );
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::Unchanged
    );
    assert_usable(&mut transaction).await;
    transaction.rollback().await.unwrap();

    let id = function
        .parse_command_id(&horsies_core::CommandId::mint().unwrap().to_string())
        .unwrap();
    let read: Result<ReceiptResult, CommandReadError> = app.command_result(&id).await;
    assert!(
        matches!(read, Err(CommandReadError::ReadFailed(_))),
        "{read:?}"
    );
    pool.close().await;
    database.drop().await;
}

/// An adapter whose row does not fit the statement: `RowRefused`, and the
/// statement may have written. A driver error that no server reply gave
/// is `StatementFailed` with `NotADatabaseError`.
struct ScriptedCaller {
    answer: Scripted,
}

enum Scripted {
    RowOfOtherColumns,
    NotADatabaseError,
}

#[derive(Debug, thiserror::Error)]
#[error("the scripted connection is gone")]
struct ScriptedFailure;

impl CallerTransaction for ScriptedCaller {
    type Error = ScriptedFailure;

    fn query_one(
        &mut self,
        _statement: &CallerStatement,
    ) -> impl Future<Output = Result<CallerRow, ScriptedFailure>> + Send {
        let answer = match self.answer {
            Scripted::RowOfOtherColumns => Ok(CallerRow::new(vec![StatementValue::Bool(true)])),
            Scripted::NotADatabaseError => Err(ScriptedFailure),
        };
        async move { answer }
    }

    fn sql_state(_error: &ScriptedFailure) -> SqlStateOf {
        SqlStateOf::NotADatabaseError
    }
}

#[tokio::test]
async fn a_row_outside_the_statement_is_refused_and_a_lost_connection_follows_the_driver() {
    let database = TestDatabase::create().await;
    let (_app, function, core) = app_on(database.url());
    let send = |answer: Scripted| {
        let function = function.clone();
        let core = core.clone();
        async move {
            let mut caller = ScriptedCaller { answer };
            function
                .send_in(
                    &mut AppTransaction::new(&mut caller, &core),
                    send_receipt::Input { order_id: 7 },
                )
                .await
                .unwrap_err()
        }
    };

    let refused = send(Scripted::RowOfOtherColumns).await;
    assert!(
        matches!(&refused, TaskSendInError::RowRefused { database, .. } if database.as_str() == CORE),
        "{refused:?}"
    );
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::MayHaveWritten
    );

    let failed = send(Scripted::NotADatabaseError).await;
    assert!(
        matches!(
            failed,
            TaskSendInError::StatementFailed {
                sql_state: SqlStateOf::NotADatabaseError,
                driver_error: ScriptedFailure,
                ..
            }
        ),
        "{failed:?}"
    );
    assert_eq!(failed.retry(), SendInRetry::DriverRule);
    database.drop().await;
}

/// The channel of the notice of a new task, whose payload is its id.
const TASK_NEW_CHANNEL: &str = "task_new";

/// The bound of the wake of a listener after the caller's commit: well
/// under the poll of a listener that reads no notice (the default
/// `notify_poll_interval_ms`, 5 s).
const WAKE_BOUND: Duration = Duration::from_secs(1);

/// How long a test waits after its warm-up, so the drains that the warm-up's
/// writes on the app's handle started have ended.
const WARM_UP_DRAINS_END: Duration = Duration::from_secs(1);

/// How long a test waits after the caller's rollback: the watch of the
/// caller's commit reads at about 0, 1, 3 and 7 ms, and the first read after
/// the rollback ends it.
const WATCH_END_WAIT: Duration = Duration::from_millis(500);

/// The owed rows of the database.
async fn owed_rows(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM horsies_notice_outbox")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// A send in the caller's transaction owes the notices of its task in that
/// transaction. The app's handle watches the transaction: its commit starts
/// a drain, so a listener reads the task's `task_new` well under its own
/// poll.
#[tokio::test]
async fn a_committed_send_wakes_a_listener_well_under_the_listener_poll() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (_app, function, core) = app_on(database.url());
    warm_up(&function, &pool, &core).await;
    let mut listener = sqlx::postgres::PgListener::connect(database.url())
        .await
        .unwrap();
    listener.listen(TASK_NEW_CHANNEL).await.unwrap();

    let mut transaction = pool.begin().await.unwrap();
    let queued = send_in_sqlx(
        &function,
        &mut transaction,
        &core,
        TaskSendOptions::new(),
        7,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    let committed = tokio::time::Instant::now();
    let task_id = queued.command_id().as_uuid().to_string();
    let woken = tokio::time::timeout(WAKE_BOUND, async {
        loop {
            let notification = listener.recv().await.expect("the listener reads");
            if notification.payload() == task_id {
                return;
            }
        }
    })
    .await;
    assert!(
        woken.is_ok(),
        "no task_new of the task within {WAKE_BOUND:?} of the commit"
    );
    assert!(committed.elapsed() < WAKE_BOUND);
    listener.unlisten_all().await.unwrap();
    pool.close().await;
    database.drop().await;
}

/// The rollback of the caller's transaction ends the watch of its commit
/// with no drain: a row that a raw write owed before the send is still owed
/// after the watch ended.
#[tokio::test]
async fn a_rolled_back_send_ends_its_watch_with_no_drain() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (_app, function, core) = app_on(database.url());
    warm_up(&function, &pool, &core).await;
    tokio::time::sleep(WARM_UP_DRAINS_END).await;
    let _owed = sqlx::query("SELECT horsies_owe_notice('send_in_marker', 'owed before the send')")
        .execute(&pool)
        .await
        .unwrap();

    let mut transaction = pool.begin().await.unwrap();
    let _queued = send_in_sqlx(
        &function,
        &mut transaction,
        &core,
        TaskSendOptions::new(),
        7,
    )
    .await
    .unwrap();
    transaction.rollback().await.unwrap();
    tokio::time::sleep(WATCH_END_WAIT).await;
    assert_eq!(owed_rows(&pool).await, 1, "no drain ran after the rollback");
    pool.close().await;
    database.drop().await;
}

/// `future` is `Send`. Pure: the check is the compile.
fn assert_send<F: Send>(_future: &F) {}

/// The futures of a send in the caller's transaction, through each adapter
/// and each call shape, and of the read of its answer are `Send`: an axum
/// handler or a `tokio::spawn` task can await them. The check is the
/// compile of this function; it runs no statement.
#[allow(dead_code)]
fn the_send_in_futures_of_both_adapters_are_send(
    app: &Horsies,
    function: &ReceiptFunction,
    core: &DeclaredAppDatabase,
    sqlx_transaction: &mut sqlx::Transaction<'_, Postgres>,
    tokio_postgres_transaction: &mut tokio_postgres::Transaction<'_>,
    command_id: &ReceiptCommandId,
) {
    let mut sqlx_caller = SqlxCaller::new(sqlx_transaction);
    let mut on_sqlx = AppTransaction::new(&mut sqlx_caller, core);
    assert_send(&function.send_in(&mut on_sqlx, send_receipt::Input { order_id: 1 }));
    assert_send(&send_receipt::send_in(app, &mut on_sqlx, 1));
    let mut tokio_postgres_caller = TokioPostgresCaller::new(tokio_postgres_transaction);
    let mut on_tokio_postgres = AppTransaction::new(&mut tokio_postgres_caller, core);
    assert_send(
        &function
            .with_options(TaskSendOptions::new())
            .send_in(&mut on_tokio_postgres, send_receipt::Input { order_id: 1 }),
    );
    assert_send(&send_receipt::with_options(TaskSendOptions::new()).send_in(
        app,
        &mut on_tokio_postgres,
        1,
    ));
    assert_send(&app.command_result(command_id));
}

/// Moves the database of `pool` to an advance from the line before its
/// settled line (this build's line) to that line that migrates behind the
/// fence, as `horsies_begin_line_migration` leaves it, and records a failed
/// migration of that advance (version 1024, SQLSTATE `23505`). Returns this
/// build's line.
async fn record_a_failed_advance_to_this_line(pool: &PgPool, writer: &str) -> i32 {
    let own = settled_line(pool).await;
    let from = own - 1;
    assert!(from >= 1, "this build's line is 1; no older line exists");
    let _migrating = sqlx::query(
        "UPDATE horsies_release_line SET state = 'MIGRATING', settled_line = $1, \
         target_line = $2, requested_at = now(), requested_by = $3, migrating_at = now()",
    )
    .bind(from)
    .bind(own)
    .bind(writer)
    .execute(pool)
    .await
    .unwrap();
    let _fence = sqlx::query("SELECT horsies_release_line_fence_migrating($1, $2)")
        .bind(from)
        .bind(own)
        .execute(pool)
        .await
        .unwrap();
    let recorded: String = sqlx::query_scalar(
        "SELECT horsies_record_line_migration_failure($1, 1024, '23505', 'a test refusal')",
    )
    .bind(own)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(recorded, "RECORDED");
    own
}

/// While the advance to this build's line migrates and the line records a
/// failed migration of it, the fence refuses the statement as not yet
/// advanced and the row of the statement carries the record:
/// `ReleaseLineMigrationFailed` with the record, not retryable, and the
/// transaction stays usable.
#[tokio::test]
async fn a_recorded_failure_of_the_advance_to_this_line_is_release_line_migration_failed() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (_app, function, core) = app_on(database.url());
    warm_up(&function, &pool, &core).await;
    let own = record_a_failed_advance_to_this_line(&pool, "send in test").await;

    let mut transaction = pool.begin().await.unwrap();
    let refused = send_in_sqlx(
        &function,
        &mut transaction,
        &core,
        TaskSendOptions::new(),
        7,
    )
    .await
    .unwrap_err();
    match &refused {
        TaskSendInError::ReleaseLineMigrationFailed { failed } => {
            assert_eq!(i32::from(failed.from.get()), own - 1);
            assert_eq!(i32::from(failed.to.get()), own);
            assert_eq!(failed.version, 1024);
            assert_eq!(failed.failure, "a test refusal");
        }
        other => panic!("expected ReleaseLineMigrationFailed, got {other:?}"),
    }
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::UsableNothingWritten
    );
    assert_eq!(refused.retry(), SendInRetry::Never);
    assert_usable(&mut transaction).await;
    transaction.commit().await.unwrap();
    pool.close().await;
    database.drop().await;
}
