//! The rerun in the caller's transaction through the Rust API, against
//! PostgreSQL, through both adapters: one test per outcome of the
//! statements, of the caller's transaction around them, and of the read of
//! the command's answer; and the classification of a driver error by each
//! adapter.
//!
//! Each test runs on a database of its own, a copy of the core's test
//! template (`core/src/test_support/database.rs`): the installed schema,
//! Rust family. The app's handle and the caller's transaction run on that
//! database, except where a test names another one.

#![cfg(all(feature = "tokio-postgres", feature = "sqlx"))]
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;

use horsies::rerun::{
    parse_rerun_command_id, rerun_task_in, AppRerunError, EnqueueRetention, RerunApplied,
    RerunCommand, RerunCommandId, RerunEnqueuePolicy, RerunInError, RerunInFailure, RerunRefused,
    SqlStateCode, SqlStateOf, SqlxCaller, TaskAbsenceReason, TokioPostgresCaller,
    UnknownStoredFamily,
};
use horsies::{
    task, AppConfig, AppDatabase, AppDatabases, AppTransaction, CallerTransactionAfter,
    CommandResult, DeclaredAppDatabase, FoundInstallation, Horsies, Queued, SendInHandleError,
    SendInRetry, TaskError,
};
use horsies_core::db::{ParameterType, TypedStatement};
use horsies_core::{
    BrokerError, CallerColumn, CallerStatement, CallerTransaction, CallerType, OperationalCode,
    TaskResult,
};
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

/// The connections of the test pool: two transactions of the caller and
/// the session that watches for a lock wait.
const POOL_CONNECTIONS: u32 = 4;

/// The bound of the wait for a session that waits for a lock: polls, and
/// the time between two polls.
const LOCK_WAIT_POLLS: u32 = 100;
const LOCK_WAIT_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);

/// The app database of every test.
const CORE: &str = "core";
/// The retention class of the seeded source and of the reruns.
const CLASS: &str = "forever";
/// A retention class that no install registers.
const UNREGISTERED_CLASS: &str = "standard_9d";
const WORKER: &str = "rerun-in-worker";
/// The task name of the seeded source.
const TASK_NAME: &str = "rerun.adapter";
/// The stored options of the seeded source.
const SOURCE_OPTIONS: &str = "{\"timeout_ms\":5}";
/// Stored options whose retry list names the custom code `TRANSIENT`.
const CUSTOM_RETRY_OPTIONS: &str = "{\"retry_policy\":{\"max_retries\":3,\
     \"intervals_seconds\":[1,1,1],\"backoff_strategy\":\"fixed\",\"jitter\":true,\
     \"retry_for\":[\"WORKER_CRASHED\",\"TRANSIENT\"]}}";

/// The lock wait of a release line transition in a test: the transition
/// waits for no other session here, and a wait past it fails the test.
const TRANSITION_LOCK_WAIT_SQL: &str = "SET LOCAL lock_timeout = '10s'";

/// The task of the seeded source, registered by the apps that check the
/// codes of a stored retry list: it declares no custom code.
#[task("rerun.adapter")]
async fn rerun_adapter(value: u32) -> Result<u32, TaskError<Infallible>> {
    Ok(value)
}

type RerunQueued = Queued<RerunApplied, RerunRefused>;
type RerunResult = CommandResult<RerunApplied, RerunRefused>;

async fn pool_of(url: &str) -> PgPool {
    PgPoolOptions::new()
        .max_connections(POOL_CONNECTIONS)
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

/// An app on `url` and its app database `core`.
fn app_on(url: &str) -> (Horsies, DeclaredAppDatabase) {
    let app = Horsies::new(config_on(url)).unwrap();
    let core = app.app_database(CORE).unwrap();
    (app, core)
}

fn policy_of(class: &str) -> RerunEnqueuePolicy {
    let retention = EnqueueRetention::from_class_key(class).unwrap();
    RerunEnqueuePolicy::new(retention, true, chrono::Duration::hours(24)).unwrap()
}

fn policy() -> RerunEnqueuePolicy {
    policy_of(CLASS)
}

/// A FAILED plain task with the stored options `task_options`, moved to
/// history by the failure function. `retain_rerun_input` decides whether
/// history keeps its input envelope.
async fn seed_failed_source(pool: &PgPool, task_options: &str, retain_rerun_input: bool) -> Uuid {
    let task_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO horsies_tasks (
             id, task_name, queue_name, priority, input, task_options, execution,
             status, sent_at, enqueued_at, started_at, claimed_at,
             claimed_by_worker_id, claim_expires_at, good_until, is_workflow_task,
             worker_pid, worker_hostname, worker_process_name,
             retry_count, max_retries,
             command_fingerprint_version, command_fingerprint,
             retention_class_key, rerun_of_task_id,
             rerun_root_task_id, retain_rerun_input,
             created_at, updated_at
         ) VALUES (
             $1, $5, 'default', 50, '{\"k\":\"v\"}', $6,
             'ISOLATED', 'RUNNING', NOW(), NOW(), NOW(), NOW(), $2, NULL, NULL, FALSE,
             81, 'adapter-host', 'adapter-process', 0, 3, 1, $3, $4, NULL, NULL, $7,
             NOW(), NOW()
         )",
    )
    .bind(task_id)
    .bind(WORKER)
    .bind(vec![9_u8; 32])
    .bind(CLASS)
    .bind(TASK_NAME)
    .bind(task_options)
    .bind(retain_rerun_input)
    .execute(pool)
    .await
    .unwrap();
    let result_json = serde_json::to_string(&TaskResult::<serde_json::Value>::Err(
        horsies_core::TaskError::built_in(OperationalCode::TaskException, "adapter source"),
    ))
    .unwrap();
    let finished: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM horsies_finish_failed_attempt(
             $1, $2, (SELECT t.claimed_at FROM horsies_tasks t WHERE t.id = $1),
             'NONE', NULL, NULL, NULL, $3, $4, $5, $6, $7, $8, 'REFUSE', TRUE,
             'NOT_OBSERVED', NULL)",
    )
    .bind(task_id)
    .bind(WORKER)
    .bind(result_json.as_str())
    .bind(Some("ADAPTER"))
    .bind(Some("adapter failure"))
    .bind("FAILED")
    .bind(None::<&str>)
    .bind(Some("adapter failure"))
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(finished, 1);
    task_id
}

/// A failed source with a retained input and plain options.
async fn seed_source(pool: &PgPool) -> Uuid {
    seed_failed_source(pool, SOURCE_OPTIONS, true).await
}

/// Rerun `command` with `policy` in `transaction` through sqlx.
async fn rerun_sqlx(
    app: &Horsies,
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    core: &DeclaredAppDatabase,
    command: &RerunCommand,
    policy: &RerunEnqueuePolicy,
) -> Result<RerunQueued, RerunInFailure<sqlx::Error>> {
    let mut caller = SqlxCaller::new(transaction);
    rerun_task_in(
        app,
        &mut AppTransaction::new(&mut caller, core),
        command,
        policy,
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

/// The tasks of the live table.
async fn live_tasks(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM horsies_tasks")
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

/// The answer of `command_id` on `app`.
async fn result_of(app: &Horsies, command_id: &RerunCommandId) -> RerunResult {
    app.command_result(command_id).await.unwrap()
}

/// The refusal and the command id of a refused rerun.
fn refusal_of<D: std::fmt::Debug>(error: RerunInFailure<D>) -> (RerunCommandId, RerunRefused) {
    match error {
        RerunInError::Refused {
            command_id,
            refusal,
        } => (command_id, refusal),
        other => panic!("expected a refused rerun, got {other:?}"),
    }
}

/// tokio-postgres: a rerun that the caller rolls back leaves no task and its
/// id reads `NotRecorded`; one that the caller commits is `Queued`, and its
/// answer is the new task, a rerun of the source, whose id is the command
/// id.
#[tokio::test]
async fn a_tokio_postgres_rerun_commits_or_rolls_back_with_the_caller() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_source(&pool).await;
    let (app, core) = app_on(database.url());
    let command = RerunCommand::new(source, None, None);
    let mut client = database.connect().await;

    let mut transaction = client.transaction().await.unwrap();
    let mut caller = TokioPostgresCaller::new(&mut transaction);
    let rolled_back = rerun_task_in(
        &app,
        &mut AppTransaction::new(&mut caller, &core),
        &command,
        &policy(),
    )
    .await
    .unwrap();
    transaction.rollback().await.unwrap();
    let rolled_back_id = rolled_back.command_id();
    assert!(!task_exists(&pool, rolled_back_id.as_uuid()).await);
    assert_eq!(
        result_of(&app, &rolled_back_id).await,
        CommandResult::NotRecorded
    );

    let mut transaction = client.transaction().await.unwrap();
    let mut caller = TokioPostgresCaller::new(&mut transaction);
    let committed = rerun_task_in(
        &app,
        &mut AppTransaction::new(&mut caller, &core),
        &command,
        &policy(),
    )
    .await
    .unwrap();
    let committed_id = committed.command_id();
    assert_eq!(
        result_of(&app, &committed_id).await,
        CommandResult::NotRecorded,
        "before the caller's commit"
    );
    transaction.commit().await.unwrap();
    assert!(task_exists(&pool, committed_id.as_uuid()).await);
    assert_eq!(
        result_of(&app, &committed_id).await,
        CommandResult::Applied(RerunApplied::Enqueued {
            new_task_id: committed_id.as_uuid(),
            source_task_id: source,
            rerun_root_task_id: source,
        })
    );

    drop(client);
    pool.close().await;
    database.drop().await;
}

/// sqlx: the same rerun commits with the caller; the text of its command id
/// reads back as the same id, and the id reads the rerun's own answer.
#[tokio::test]
async fn a_sqlx_rerun_commits_and_its_id_reads_its_answer() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_source(&pool).await;
    let (app, core) = app_on(database.url());
    let command = RerunCommand::new(source, None, None);

    let mut transaction = pool.begin().await.unwrap();
    let queued = rerun_sqlx(&app, &mut transaction, &core, &command, &policy())
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let parsed = parse_rerun_command_id(&queued.command_id().to_string()).unwrap();
    assert_eq!(parsed, queued.command_id());
    assert_eq!(
        result_of(&app, &parsed).await,
        CommandResult::Applied(RerunApplied::Enqueued {
            new_task_id: parsed.as_uuid(),
            source_task_id: source,
            rerun_root_task_id: source,
        })
    );
    pool.close().await;
    database.drop().await;
}

/// sqlx: a rerun that the caller rolls back leaves no task of the new id,
/// and its id reads `NotRecorded`.
#[tokio::test]
async fn a_sqlx_rerun_rolls_back_with_the_caller() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_source(&pool).await;
    let (app, core) = app_on(database.url());
    let command = RerunCommand::new(source, None, None);

    let mut transaction = pool.begin().await.unwrap();
    let queued = rerun_sqlx(&app, &mut transaction, &core, &command, &policy())
        .await
        .unwrap();
    transaction.rollback().await.unwrap();
    let rolled_back_id = queued.command_id();
    assert!(!task_exists(&pool, rolled_back_id.as_uuid()).await);
    assert_eq!(answer_rows(&pool, rolled_back_id.as_uuid()).await, 0);
    assert_eq!(
        result_of(&app, &rolled_back_id).await,
        CommandResult::NotRecorded
    );
    pool.close().await;
    database.drop().await;
}

/// A rerun of a live task is refused at the call with `SourceLive` and the
/// typed command id; the transaction is usable and holds only the answer.
/// After the commit the id reads `Refused(SourceLive)`; a rolled-back
/// refusal reads `NotRecorded`.
#[tokio::test]
async fn a_live_source_is_refused_at_the_call_and_recorded_at_the_commit() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let live = Uuid::new_v4();
    let enqueued: String = sqlx::query_scalar(
        "SELECT outcome FROM horsies_enqueue_task(
             $1, 'rerun.live', 'default', 50, '{}', NULL, 'ISOLATED', 'forever', TRUE, 3, NULL,
             now(), 'NOW', NULL, NULL, 1::smallint, sha256('live'::bytea),
             'FIRST_RUN', NULL, NULL, 'UNKEYED', NULL, NULL, NULL, 'FIRST', 'NO_CARRIER', NULL,
             NULL, (SELECT settled_line FROM horsies_release_line WHERE only_row))",
    )
    .bind(live)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(enqueued, "INSERTED");
    let (app, core) = app_on(database.url());
    let command = RerunCommand::new(live, None, None);

    let mut transaction = pool.begin().await.unwrap();
    let refused = rerun_sqlx(&app, &mut transaction, &core, &command, &policy())
        .await
        .unwrap_err();
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::UsableAnswerWritten
    );
    assert_eq!(refused.retry(), SendInRetry::WhenCauseClears);
    let (committed_id, refusal) = refusal_of(refused);
    assert_eq!(
        refusal,
        RerunRefused::SourceLive {
            source_task_id: live
        }
    );
    assert_usable(&mut transaction).await;
    transaction.commit().await.unwrap();
    assert_eq!(answer_rows(&pool, committed_id.as_uuid()).await, 1);
    assert_eq!(
        result_of(&app, &committed_id).await,
        CommandResult::Refused(RerunRefused::SourceLive {
            source_task_id: live
        })
    );

    let mut transaction = pool.begin().await.unwrap();
    let (rolled_back_id, _refusal) = refusal_of(
        rerun_sqlx(&app, &mut transaction, &core, &command, &policy())
            .await
            .unwrap_err(),
    );
    transaction.rollback().await.unwrap();
    assert_eq!(answer_rows(&pool, rolled_back_id.as_uuid()).await, 0);
    assert_eq!(
        result_of(&app, &rolled_back_id).await,
        CommandResult::NotRecorded
    );
    pool.close().await;
    database.drop().await;
}

/// A source that no table holds: each adapter decodes the read's row, NULL
/// columns of every type included, and the rerun is refused with
/// `SourceAbsent` and its reason; the committed answer carries the reason.
#[tokio::test]
async fn an_absent_source_is_refused_through_both_adapters() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (app, core) = app_on(database.url());
    let command = RerunCommand::new(Uuid::new_v4(), None, None);
    let absent = RerunRefused::SourceAbsent {
        source_task_id: command.source_task_id(),
        reason: TaskAbsenceReason::NotClassified,
    };

    let mut client = database.connect().await;
    let mut transaction = client.transaction().await.unwrap();
    let mut caller = TokioPostgresCaller::new(&mut transaction);
    let through_tokio_postgres = rerun_task_in(
        &app,
        &mut AppTransaction::new(&mut caller, &core),
        &command,
        &policy(),
    )
    .await
    .unwrap_err();
    transaction.commit().await.unwrap();
    let (tokio_postgres_id, refusal) = refusal_of(through_tokio_postgres);
    assert_eq!(refusal, absent);
    assert_eq!(
        result_of(&app, &tokio_postgres_id).await,
        CommandResult::Refused(absent.clone())
    );

    let mut transaction = pool.begin().await.unwrap();
    let (_sqlx_id, refusal) = refusal_of(
        rerun_sqlx(&app, &mut transaction, &core, &command, &policy())
            .await
            .unwrap_err(),
    );
    transaction.rollback().await.unwrap();
    assert_eq!(refusal, absent);
    drop(client);
    pool.close().await;
    database.drop().await;
}

/// A source whose input history did not keep is refused with
/// `InputUnavailable` and its stored disposition.
#[tokio::test]
async fn a_source_without_a_retained_input_is_refused_with_its_disposition() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_failed_source(&pool, SOURCE_OPTIONS, false).await;
    let (app, core) = app_on(database.url());

    let mut transaction = pool.begin().await.unwrap();
    let (command_id, refusal) = refusal_of(
        rerun_sqlx(
            &app,
            &mut transaction,
            &core,
            &RerunCommand::new(source, None, None),
            &policy(),
        )
        .await
        .unwrap_err(),
    );
    transaction.commit().await.unwrap();
    assert!(
        matches!(
            &refusal,
            RerunRefused::InputUnavailable { source_task_id, .. } if *source_task_id == source
        ),
        "{refusal:?}"
    );
    assert_eq!(
        result_of(&app, &command_id).await,
        CommandResult::Refused(refusal)
    );
    pool.close().await;
    database.drop().await;
}

/// A keyed rerun that the caller committed holds its key: the same keyed
/// rerun again is `Queued`, writes no task, and its answer names the first
/// task. A keyed rerun of another source with the same key is refused with
/// `KeyConflict` naming the first task.
#[tokio::test]
async fn a_key_replay_is_queued_and_a_key_conflict_is_refused() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_source(&pool).await;
    let other_source = seed_source(&pool).await;
    let (app, core) = app_on(database.url());
    let keyed = RerunCommand::new(source, None, Some("rerun-key".to_owned()));

    let mut transaction = pool.begin().await.unwrap();
    let first = rerun_sqlx(&app, &mut transaction, &core, &keyed, &policy())
        .await
        .unwrap()
        .command_id();
    transaction.commit().await.unwrap();

    let mut transaction = pool.begin().await.unwrap();
    let replay = rerun_sqlx(&app, &mut transaction, &core, &keyed, &policy())
        .await
        .unwrap()
        .command_id();
    transaction.commit().await.unwrap();
    assert!(!task_exists(&pool, replay.as_uuid()).await);
    assert_eq!(
        result_of(&app, &replay).await,
        CommandResult::Applied(RerunApplied::KeyReplayed {
            existing_task_id: first.as_uuid(),
        })
    );

    let conflicting = RerunCommand::new(other_source, None, Some("rerun-key".to_owned()));
    let mut transaction = pool.begin().await.unwrap();
    let refused = rerun_sqlx(&app, &mut transaction, &core, &conflicting, &policy())
        .await
        .unwrap_err();
    assert_eq!(refused.retry(), SendInRetry::Never);
    let (conflict_id, refusal) = refusal_of(refused);
    let expected = RerunRefused::KeyConflict {
        source_task_id: other_source,
        owner_task_id: first.as_uuid(),
    };
    assert_eq!(refusal, expected);
    transaction.commit().await.unwrap();
    assert_eq!(
        result_of(&app, &conflict_id).await,
        CommandResult::Refused(expected)
    );
    pool.close().await;
    database.drop().await;
}

/// A rerun into a retention class that the database does not hold is
/// refused with `RetentionClassNotRegistered`; it writes nothing, so its id
/// reads `NotRecorded`, and a new transaction can rerun.
#[tokio::test]
async fn a_retention_class_that_is_not_registered_is_refused_and_writes_nothing() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_source(&pool).await;
    let (app, core) = app_on(database.url());
    let tasks_before = live_tasks(&pool).await;

    let mut transaction = pool.begin().await.unwrap();
    let refused = rerun_sqlx(
        &app,
        &mut transaction,
        &core,
        &RerunCommand::new(source, None, None),
        &policy_of(UNREGISTERED_CLASS),
    )
    .await
    .unwrap_err();
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::UsableNothingWritten
    );
    assert_eq!(refused.retry(), SendInRetry::InNewTransaction);
    let (command_id, refusal) = refusal_of(refused);
    assert_eq!(
        refusal,
        RerunRefused::RetentionClassNotRegistered {
            source_task_id: source,
            class_key: UNREGISTERED_CLASS.to_owned()
        }
    );
    assert_usable(&mut transaction).await;
    transaction.commit().await.unwrap();
    assert_eq!(answer_rows(&pool, command_id.as_uuid()).await, 0);
    assert_eq!(live_tasks(&pool).await, tasks_before);
    assert_eq!(
        result_of(&app, &command_id).await,
        CommandResult::NotRecorded
    );
    pool.close().await;
    database.drop().await;
}

/// A stored retry list that names the custom code `TRANSIENT` is checked
/// against the app: an app that does not register the task gets
/// `TaskNotRegistered`, an app whose task does not declare the code gets
/// `RetryCodeNotDeclared`. Each ends after the read: the transaction is
/// usable and no task or answer is written.
#[tokio::test]
async fn a_stored_custom_retry_code_is_checked_against_the_app() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_failed_source(&pool, CUSTOM_RETRY_OPTIONS, true).await;
    let command = RerunCommand::new(source, None, None);
    let (bare, bare_core) = app_on(database.url());
    let mut registering = Horsies::new(config_on(database.url())).unwrap();
    let _function = rerun_adapter::register(&mut registering).unwrap();
    let registering_core = registering.app_database(CORE).unwrap();
    let tasks_before = live_tasks(&pool).await;

    let mut transaction = pool.begin().await.unwrap();
    let unregistered = rerun_sqlx(&bare, &mut transaction, &bare_core, &command, &policy())
        .await
        .unwrap_err();
    assert!(
        matches!(
            &unregistered,
            RerunInError::TaskNotRegistered { task_name } if task_name == TASK_NAME
        ),
        "{unregistered:?}"
    );
    assert_eq!(
        unregistered.transaction_after(),
        CallerTransactionAfter::UsableNothingWritten
    );
    let undeclared = rerun_sqlx(
        &registering,
        &mut transaction,
        &registering_core,
        &command,
        &policy(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            &undeclared,
            RerunInError::RetryCodeNotDeclared { task_name, retry_code }
                if task_name == TASK_NAME && retry_code == "TRANSIENT"
        ),
        "{undeclared:?}"
    );
    assert_usable(&mut transaction).await;
    transaction.commit().await.unwrap();
    assert_eq!(live_tasks(&pool).await, tasks_before);
    let answers: i64 = sqlx::query_scalar("SELECT count(*) FROM horsies_command_answers")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(answers, 0);
    pool.close().await;
    database.drop().await;
}

/// Writes `value` into the family row past its CHECK
/// (`horsies_client_family_family_known`), which it drops first: stored data
/// that no horsies path writes.
async fn corrupt_family_row(pool: &PgPool, value: &str) {
    sqlx::query(
        "ALTER TABLE horsies_client_family \
         DROP CONSTRAINT horsies_client_family_family_known",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query("UPDATE horsies_client_family SET family = $1")
        .bind(value)
        .execute(pool)
        .await
        .unwrap();
}

/// A family row that holds no client family is corrupt stored data. The
/// app's handle refuses it before any statement of the rerun in the
/// caller's transaction (`HandleConnectFailed` with
/// `UnknownStoredFamily`), and the app's own rerun is refused at its schema
/// install. No new task exists.
#[tokio::test]
async fn a_family_row_that_holds_no_client_family_is_refused_by_the_handle() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_source(&pool).await;
    corrupt_family_row(&pool, "GO").await;
    let command = RerunCommand::new(source, None, None);
    let tasks_before = live_tasks(&pool).await;
    let (app, core) = app_on(database.url());

    let mut transaction = pool.begin().await.unwrap();
    let refused = rerun_sqlx(&app, &mut transaction, &core, &command, &policy())
        .await
        .unwrap_err();
    assert!(
        matches!(
            &refused,
            RerunInError::HandleConnectFailed(
                SendInHandleError::SchemaInstall(BrokerError::UnknownStoredFamily(
                    UnknownStoredFamily { stored }
                )) | SendInHandleError::ClientFamily(BrokerError::UnknownStoredFamily(
                    UnknownStoredFamily { stored }
                ))
            ) if stored == "GO"
        ),
        "{refused:?}"
    );
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::Unchanged
    );
    transaction.rollback().await.unwrap();

    match app.rerun_task(command, policy()).await {
        Err(AppRerunError::ConnectFailed(BrokerError::UnknownStoredFamily(
            UnknownStoredFamily { stored },
        ))) => assert_eq!(stored, "GO"),
        other => panic!("expected the unknown stored family at the install, got {other:?}"),
    }
    assert_eq!(live_tasks(&pool).await, tasks_before);
    pool.close().await;
    database.drop().await;
}

/// A caller's transaction on a horsies database of another installation is
/// refused by the read with the stored id; nothing is written there and the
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
    let source = seed_source(&other_pool).await;
    let (app, core) = app_on(horsies_database.url());

    let mut transaction = other_pool.begin().await.unwrap();
    let mut caller = CountingCaller {
        inner: SqlxCaller::new(&mut transaction),
        ran: Vec::new(),
    };
    let refused = rerun_task_in(
        &app,
        &mut AppTransaction::new(&mut caller, &core),
        &RerunCommand::new(source, None, None),
        &policy(),
    )
    .await
    .unwrap_err();
    // The read answers the installation before the source read: one
    // statement ran, and no write was decided.
    assert_eq!(caller.ran, ["rerun_in_read"]);
    match &refused {
        RerunInError::TransactionOnOtherDatabase {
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
    let answers: i64 = sqlx::query_scalar("SELECT count(*) FROM horsies_command_answers")
        .fetch_one(&other_pool)
        .await
        .unwrap();
    assert_eq!(answers, 0);
    other_pool.close().await;
    other.drop().await;
    horsies_database.drop().await;
}

/// A caller's transaction on a database with no horsies schema fails the
/// read with `42883`; the app's database holds this build's line, so the
/// error is `HorsiesSchemaMissing` and the server aborted the transaction.
#[tokio::test]
async fn a_transaction_on_a_database_without_the_schema_is_schema_missing() {
    let horsies_database = TestDatabase::create().await;
    let empty = TestDatabase::create_empty().await;
    let empty_pool = pool_of(empty.url()).await;
    let (app, core) = app_on(horsies_database.url());

    let mut transaction = empty_pool.begin().await.unwrap();
    let refused = rerun_sqlx(
        &app,
        &mut transaction,
        &core,
        &RerunCommand::new(Uuid::new_v4(), None, None),
        &policy(),
    )
    .await
    .unwrap_err();
    let missing = SqlStateCode::parse("42883").unwrap();
    assert!(
        matches!(
            &refused,
            RerunInError::HorsiesSchemaMissing { database, sql_state }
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

/// The line that the database settled.
async fn settled_line(pool: &PgPool) -> i32 {
    sqlx::query_scalar("SELECT settled_line FROM horsies_release_line WHERE only_row")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// While the advance migrations away from this build's line run, the fence
/// of the read refuses with a row: `ReleaseLineSuperseded`, nothing written,
/// and the transaction stays usable. The app's handle read its installation
/// before the advance (a first rerun).
#[tokio::test]
async fn an_advanced_line_is_refused_and_the_transaction_stays_usable() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_source(&pool).await;
    let (app, core) = app_on(database.url());
    let command = RerunCommand::new(source, None, None);
    let mut warm = pool.begin().await.unwrap();
    let _queued = rerun_sqlx(&app, &mut warm, &core, &command, &policy())
        .await
        .unwrap();
    warm.rollback().await.unwrap();
    let own = settled_line(&pool).await;
    let requested: String = sqlx::query_scalar(
        "SELECT outcome FROM horsies_request_line_advance($1, $2, 'rerun in test')",
    )
    .bind(own)
    .bind(own + 1)
    .fetch_one(&pool)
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
    let tasks_before = live_tasks(&pool).await;

    let mut transaction = pool.begin().await.unwrap();
    let refused = rerun_sqlx(&app, &mut transaction, &core, &command, &policy())
        .await
        .unwrap_err();
    assert!(
        matches!(refused, RerunInError::ReleaseLineSuperseded { .. }),
        "{refused:?}"
    );
    assert_eq!(
        refused.transaction_after(),
        CallerTransactionAfter::UsableNothingWritten
    );
    assert_usable(&mut transaction).await;
    transaction.commit().await.unwrap();
    assert_eq!(live_tasks(&pool).await, tasks_before);
    pool.close().await;
    database.drop().await;
}

/// A database that admits no line yet refuses with a row:
/// `ReleaseLineNotYetAdvanced`, retried after the line settles.
#[tokio::test]
async fn a_line_not_yet_admitted_is_refused_and_the_transaction_stays_usable() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_source(&pool).await;
    let (app, core) = app_on(database.url());
    let command = RerunCommand::new(source, None, None);
    let mut warm = pool.begin().await.unwrap();
    let _queued = rerun_sqlx(&app, &mut warm, &core, &command, &policy())
        .await
        .unwrap();
    warm.rollback().await.unwrap();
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
    let refused = rerun_sqlx(&app, &mut transaction, &core, &command, &policy())
        .await
        .unwrap_err();
    assert!(
        matches!(refused, RerunInError::ReleaseLineNotYetAdvanced { .. }),
        "{refused:?}"
    );
    assert_eq!(refused.retry(), SendInRetry::AfterLineSettles);
    assert_usable(&mut transaction).await;
    transaction.commit().await.unwrap();
    pool.close().await;
    database.drop().await;
}

/// A transaction that already failed refuses the read with `25P02`:
/// `StatementFailed` with that SQLSTATE, aborted, under the driver's rule.
#[tokio::test]
async fn a_failed_transaction_is_a_statement_failure_with_its_sqlstate() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let (app, core) = app_on(database.url());

    let mut transaction = pool.begin().await.unwrap();
    let failed = sqlx::query("SELECT 1 / 0").execute(&mut *transaction).await;
    assert!(failed.is_err());
    let refused = rerun_sqlx(
        &app,
        &mut transaction,
        &core,
        &RerunCommand::new(Uuid::new_v4(), None, None),
        &policy(),
    )
    .await
    .unwrap_err();
    let aborted = SqlStateCode::parse("25P02").unwrap();
    assert!(
        matches!(
            &refused,
            RerunInError::StatementFailed { sql_state: SqlStateOf::Database(state), .. }
                if *state == aborted
        ),
        "{refused:?}"
    );
    assert_eq!(refused.transaction_after(), CallerTransactionAfter::Aborted);
    assert_eq!(refused.retry(), SendInRetry::DriverRule);
    transaction.rollback().await.unwrap();
    pool.close().await;
    database.drop().await;
}

/// An adapter that records the name of each statement that it runs on its
/// inner adapter.
struct CountingCaller<C> {
    inner: C,
    ran: Vec<&'static str>,
}

impl<C: CallerTransaction> CallerTransaction for CountingCaller<C> {
    type Error = C::Error;

    fn query_one(
        &mut self,
        statement: &CallerStatement,
    ) -> impl std::future::Future<Output = Result<horsies_core::CallerRow, Self::Error>> + Send
    {
        self.ran.push(statement.name());
        self.inner.query_one(statement)
    }

    fn sql_state(error: &Self::Error) -> SqlStateOf {
        C::sql_state(error)
    }
}

/// Ends the live task `task_id` with a failure, so that it moves to
/// history, as the seed of a source does.
async fn end_task(pool: &PgPool, task_id: Uuid) {
    let claimed = sqlx::query(
        "UPDATE horsies_tasks SET status = 'RUNNING', claimed_at = NOW(), started_at = NOW(), \
         claimed_by_worker_id = $2, worker_pid = 81, worker_hostname = 'adapter-host', \
         worker_process_name = 'adapter-process', updated_at = NOW(), \
         attempt_claims = 1, first_claimed_at = NOW() \
         WHERE id = $1 AND status = 'PENDING'",
    )
    .bind(task_id)
    .bind(WORKER)
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(claimed.rows_affected(), 1);
    let result_json = serde_json::to_string(&TaskResult::<serde_json::Value>::Err(
        horsies_core::TaskError::built_in(OperationalCode::TaskException, "ended rerun"),
    ))
    .unwrap();
    let finished: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM horsies_finish_failed_attempt(
             $1, $2, (SELECT t.claimed_at FROM horsies_tasks t WHERE t.id = $1),
             'NONE', NULL, NULL, NULL, $3, $4, $5, $6, $7, $8, 'REFUSE', TRUE,
             'NOT_OBSERVED', NULL)",
    )
    .bind(task_id)
    .bind(WORKER)
    .bind(result_json.as_str())
    .bind(Some("ADAPTER"))
    .bind(Some("ended rerun"))
    .bind("FAILED")
    .bind(None::<&str>)
    .bind(Some("ended rerun"))
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(finished, 1);
    assert!(!task_exists(pool, task_id).await);
}

/// The answer of a rerun whose new task has ended and moved to history is
/// read from history: `Enqueued` with the source and the root of the task.
#[tokio::test]
async fn the_answer_of_a_rerun_is_read_from_history_after_its_task_ended() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_source(&pool).await;
    let (app, core) = app_on(database.url());

    let mut transaction = pool.begin().await.unwrap();
    let queued = rerun_sqlx(
        &app,
        &mut transaction,
        &core,
        &RerunCommand::new(source, None, None),
        &policy(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    end_task(&pool, queued.command_id().as_uuid()).await;
    assert_eq!(
        result_of(&app, &queued.command_id()).await,
        CommandResult::Applied(RerunApplied::Enqueued {
            new_task_id: queued.command_id().as_uuid(),
            source_task_id: source,
            rerun_root_task_id: source,
        })
    );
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

/// The isolation level of a caller's transaction in a test.
#[derive(Clone, Copy)]
enum Isolation {
    ReadCommitted,
    Serializable,
}

impl Isolation {
    /// The statement that sets the level, first in the transaction.
    fn statement(self) -> &'static str {
        match self {
            Self::ReadCommitted => "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
            Self::Serializable => "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        }
    }
}

/// Begins a transaction on `pool` at `isolation`.
async fn begin_at(pool: &PgPool, isolation: Isolation) -> sqlx::Transaction<'static, Postgres> {
    let mut transaction = pool.begin().await.unwrap();
    let _isolation = sqlx::query(isolation.statement())
        .execute(&mut *transaction)
        .await
        .unwrap();
    transaction
}

/// Two transactions rerun one source with one key under `READ COMMITTED`.
/// The second waits for the first. After the first commits, the second is
/// `Queued` and its answer is `KeyReplayed` with the first task: one task.
/// After the first rolls back, the second writes its own task.
#[tokio::test]
async fn two_read_committed_transactions_with_one_rerun_key_make_one_task() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_source(&pool).await;
    let (app, core) = app_on(database.url());
    let keyed = RerunCommand::new(source, None, Some("one-key".to_owned()));
    let policy = policy();
    let _installed = app.install_schema().await.unwrap();

    for first_commits in [true, false] {
        let mut first = begin_at(&pool, Isolation::ReadCommitted).await;
        let first_id = rerun_sqlx(&app, &mut first, &core, &keyed, &policy)
            .await
            .unwrap()
            .command_id();
        let mut second = begin_at(&pool, Isolation::ReadCommitted).await;
        let (second_rerun, ()) = tokio::join!(
            rerun_sqlx(&app, &mut second, &core, &keyed, &policy),
            async {
                until_a_session_waits(&pool).await;
                match first_commits {
                    true => first.commit().await.unwrap(),
                    false => first.rollback().await.unwrap(),
                }
            },
        );
        let second_id = second_rerun.unwrap().command_id();
        second.commit().await.unwrap();
        match first_commits {
            true => {
                assert!(!task_exists(&pool, second_id.as_uuid()).await);
                assert_eq!(
                    result_of(&app, &second_id).await,
                    CommandResult::Applied(RerunApplied::KeyReplayed {
                        existing_task_id: first_id.as_uuid(),
                    })
                );
                // End the first task so the key can serve the next round.
                end_task(&pool, first_id.as_uuid()).await;
                sqlx::query("DELETE FROM horsies_key_reservations")
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            false => {
                assert!(task_exists(&pool, second_id.as_uuid()).await);
                assert_eq!(result_of(&app, &first_id).await, CommandResult::NotRecorded);
                assert_eq!(
                    result_of(&app, &second_id).await,
                    CommandResult::Applied(RerunApplied::Enqueued {
                        new_task_id: second_id.as_uuid(),
                        source_task_id: source,
                        rerun_root_task_id: source,
                    })
                );
            }
        }
    }
    pool.close().await;
    database.drop().await;
}

/// Two transactions rerun one source with one key under `SERIALIZABLE`.
/// The second waits for the first; after the first commits, the second
/// fails with `40001`, retried as a whole transaction. Its retry is
/// `KeyReplayed` with the first task: one task.
#[tokio::test]
async fn two_serializable_transactions_with_one_rerun_key_retry_the_second() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_source(&pool).await;
    let (app, core) = app_on(database.url());
    let keyed = RerunCommand::new(source, None, Some("one-key".to_owned()));
    let policy = policy();
    let _installed = app.install_schema().await.unwrap();

    let mut first = begin_at(&pool, Isolation::Serializable).await;
    let first_id = rerun_sqlx(&app, &mut first, &core, &keyed, &policy)
        .await
        .unwrap()
        .command_id();
    let mut second = begin_at(&pool, Isolation::Serializable).await;
    let (second_rerun, ()) = tokio::join!(
        rerun_sqlx(&app, &mut second, &core, &keyed, &policy),
        async {
            until_a_session_waits(&pool).await;
            first.commit().await.unwrap();
        },
    );
    let refused = second_rerun.unwrap_err();
    let serialization = SqlStateOf::Database(SqlStateCode::parse("40001").unwrap());
    assert!(
        matches!(
            &refused,
            RerunInError::StatementFailed { sql_state, .. } if *sql_state == serialization
        ),
        "{refused:?}"
    );
    assert_eq!(refused.retry(), SendInRetry::WholeTransaction);
    assert_eq!(refused.transaction_after(), CallerTransactionAfter::Aborted);
    second.rollback().await.unwrap();

    let mut retry = begin_at(&pool, Isolation::Serializable).await;
    let retried = rerun_sqlx(&app, &mut retry, &core, &keyed, &policy)
        .await
        .unwrap()
        .command_id();
    retry.commit().await.unwrap();
    assert_eq!(
        result_of(&app, &retried).await,
        CommandResult::Applied(RerunApplied::KeyReplayed {
            existing_task_id: first_id.as_uuid(),
        })
    );
    pool.close().await;
    database.drop().await;
}

fn assert_send<F: Send>(_future: &F) {}

/// The future of a rerun in the caller's transaction is `Send` through both
/// adapters, so a tokio-spawned handler can await it.
#[allow(dead_code)]
fn the_rerun_in_futures_of_both_adapters_are_send(
    app: &Horsies,
    core: &DeclaredAppDatabase,
    sqlx_transaction: &mut sqlx::Transaction<'_, Postgres>,
    tokio_postgres_transaction: &mut tokio_postgres::Transaction<'_>,
    command_id: &RerunCommandId,
) {
    let command = RerunCommand::new(Uuid::new_v4(), None, None);
    let policy = policy();
    let mut sqlx_caller = SqlxCaller::new(sqlx_transaction);
    let mut sqlx_in = AppTransaction::new(&mut sqlx_caller, core);
    assert_send(&rerun_task_in(app, &mut sqlx_in, &command, &policy));
    let mut tokio_caller = TokioPostgresCaller::new(tokio_postgres_transaction);
    let mut tokio_in = AppTransaction::new(&mut tokio_caller, core);
    assert_send(&rerun_task_in(app, &mut tokio_in, &command, &policy));
    assert_send(&app.command_result(command_id));
}

static VALUE_COLUMN: [CallerColumn; 1] = [CallerColumn {
    name: "value",
    value_type: CallerType::Int4,
}];

static MISSING_FUNCTION: TypedStatement = TypedStatement::new(
    "missing_function",
    "SELECT horsies_no_such_function() AS value",
    &[],
);

static MISSING_TABLE: TypedStatement = TypedStatement::new(
    "missing_table",
    "SELECT count(*)::int4 AS value FROM horsies_no_such_table",
    &[],
);

/// The server answers with a text where the statement declares an int4.
static WRONG_COLUMN_TYPE: TypedStatement =
    TypedStatement::new("wrong_column_type", "SELECT 'text'::text AS value", &[]);

/// The statement parameter list that these statements declare.
const NO_PARAMETERS: &[ParameterType] = &[];

fn statement_of(statement: &'static TypedStatement) -> CallerStatement {
    assert_eq!(statement.parameter_types(), NO_PARAMETERS);
    CallerStatement::new(statement, Vec::new(), &VALUE_COLUMN).unwrap()
}

fn code(text: &str) -> SqlStateOf {
    SqlStateOf::Database(SqlStateCode::parse(text).unwrap())
}

/// The classification of the failure of `statement` on `transaction`.
async fn failure_state<T: CallerTransaction>(
    transaction: &mut T,
    statement: &'static TypedStatement,
) -> SqlStateOf {
    match transaction.query_one(&statement_of(statement)).await {
        Ok(row) => panic!("`{}` must fail, it gave {row:?}", statement.name()),
        Err(error) => T::sql_state(&error),
    }
}

/// tokio-postgres: a missing function is 42883, a missing table 42P01; a
/// column that does not decode is no server reply.
#[tokio::test]
async fn a_tokio_postgres_driver_error_is_classified_by_sqlstate() {
    let database = TestDatabase::create().await;
    let mut client = database.connect().await;
    let cases = [
        (&MISSING_FUNCTION, code("42883")),
        (&MISSING_TABLE, code("42P01")),
        (&WRONG_COLUMN_TYPE, SqlStateOf::NotADatabaseError),
    ];
    for (statement, expected) in cases {
        let mut transaction = client.transaction().await.unwrap();
        let state = failure_state(&mut TokioPostgresCaller::new(&mut transaction), statement).await;
        assert_eq!(state, expected, "{}", statement.name());
        transaction.rollback().await.unwrap();
    }
    drop(client);
    database.drop().await;
}

/// sqlx: the same three cases.
#[tokio::test]
async fn a_sqlx_driver_error_is_classified_by_sqlstate() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let cases = [
        (&MISSING_FUNCTION, code("42883")),
        (&MISSING_TABLE, code("42P01")),
        (&WRONG_COLUMN_TYPE, SqlStateOf::NotADatabaseError),
    ];
    for (statement, expected) in cases {
        let mut transaction = pool.begin().await.unwrap();
        let state = failure_state(&mut SqlxCaller::new(&mut transaction), statement).await;
        assert_eq!(state, expected, "{}", statement.name());
        transaction.rollback().await.unwrap();
    }
    pool.close().await;
    database.drop().await;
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
/// failed migration of it, the fence refuses the read as not yet advanced
/// and the row of the statement carries the record:
/// `ReleaseLineMigrationFailed` with the record, not retryable, nothing
/// written, and the transaction stays usable.
#[tokio::test]
async fn a_recorded_failure_of_the_advance_to_this_line_is_release_line_migration_failed() {
    let database = TestDatabase::create().await;
    let pool = pool_of(database.url()).await;
    let source = seed_source(&pool).await;
    let (app, core) = app_on(database.url());
    let command = RerunCommand::new(source, None, None);
    let mut warm = pool.begin().await.unwrap();
    let _queued = rerun_sqlx(&app, &mut warm, &core, &command, &policy())
        .await
        .unwrap();
    warm.rollback().await.unwrap();
    let own = record_a_failed_advance_to_this_line(&pool, "rerun in test").await;
    let tasks_before = live_tasks(&pool).await;

    let mut transaction = pool.begin().await.unwrap();
    let refused = rerun_sqlx(&app, &mut transaction, &core, &command, &policy())
        .await
        .unwrap_err();
    match &refused {
        RerunInError::ReleaseLineMigrationFailed { failed } => {
            assert_eq!(i32::from(failed.from.get()), own - 1);
            assert_eq!(i32::from(failed.to.get()), own);
            assert_eq!(failed.version, 1024);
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
    assert_eq!(live_tasks(&pool).await, tasks_before);
    pool.close().await;
    database.drop().await;
}
