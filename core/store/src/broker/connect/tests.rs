//! The connect path: the plan of each process kind (pure), the retry rule
//! of its errors (pure), and the connect of a worker and of an app handle
//! on a database of their own.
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

use std::time::Duration;

use super::*;
use crate::broker::error::InstallLockFailure;
use crate::broker::migrations::stored_chain::store_versions_up_to;
use crate::broker::migrations::{
    expected_schema_version, install_lock_key, LiveWorkerBelow, LiveWorkersBelow, SchemaContent,
    SchemaRefusal, BASELINE_MIGRATION_VERSION,
};
use crate::broker::process_listener::{fixed_channel, CheckInterruption, ListenError};
use crate::test_support::TestDatabase;
use perennial_core_db::db::{PayloadFilter, PoolSizingError, StatementProtocol};
use perennial_core_model::catalog::DeployCode;

/// The loops of a worker parent, as the worker builder passes them.
const WORKER_LOOPS: LoopWork = LoopWork::WorkerParent {
    beat_interval: Duration::from_secs(5),
};

/// A config of `url` with small pools: four connections, two of them kept
/// for the reserved work of a worker profile pool.
fn small_config(url: &str) -> PostgresConfig {
    let mut config = PostgresConfig::from_database_url(url);
    config.pool_size = 4;
    config.max_overflow = 0;
    config
}

/// The settings of `config`, parsed for the pools of `profile`.
fn inputs_of(config: PostgresConfig, profile: PoolProfile) -> ConnectInputs {
    ConnectInputs::parse_config(config, profile).expect("the settings of the test parse")
}

/// The deploy code of the install refusal inside `error`: the installing
/// connect is a worker connect, so the app conversion does not apply to it.
pub fn install_deploy_code_of(error: &ProcessConnectError) -> Option<DeployCode> {
    let ProcessConnectError::SchemaInstall(install) = error else {
        panic!("not an install refusal: {error:?}");
    };
    match install {
        SchemaInstallError::Refused(refusal) => Some(refusal.deploy_code()),
        SchemaInstallError::OtherFamily { .. } => Some(DeployCode::DatabaseOfOtherClientFamily),
        SchemaInstallError::Lock(_)
        | SchemaInstallError::Statement(_)
        | SchemaInstallError::RowDecode(_)
        | SchemaInstallError::InMigration { .. }
        | SchemaInstallError::LockWaitExhausted { .. } => None,
    }
}

async fn connect_worker(url: &str) -> Result<ProcessConnection, ProcessConnectError> {
    connect_process(
        &inputs_of(small_config(url), PoolProfile::Worker),
        ClientFamily::Rust,
        ConnectingProcess::Worker {
            loops: WORKER_LOOPS,
        },
    )
    .await
}

async fn connect_app(url: &str) -> Result<ProcessConnection, ProcessConnectError> {
    connect_process(
        &inputs_of(small_config(url), PoolProfile::Producer),
        ClientFamily::Rust,
        ConnectingProcess::App,
    )
    .await
}

/// The stored installation id of `database`.
async fn stored_installation(database: &TestDatabase) -> InstallationId {
    let id: uuid::Uuid = database
        .client()
        .query_one(
            "SELECT installation_id FROM perennial.perennial_installation",
            &[],
        )
        .await
        .expect("read the installation row")
        .get(0);
    InstallationId::from_uuid(id)
}

/// The rows of the migration bookkeeping table of `database`: its count and
/// the install time of the baseline row.
pub async fn baseline_rows(database: &TestDatabase) -> (i64, chrono::DateTime<chrono::Utc>) {
    let row = database
        .client()
        .query_one(
            "SELECT count(*), max(installed_on) FILTER (WHERE version = $1) \
             FROM perennial.perennial_migrations",
            &[&BASELINE_MIGRATION_VERSION],
        )
        .await
        .expect("read the bookkeeping");
    (row.get(0), row.get(1))
}

/// The most reads of `pg_locks` while a test waits for a lock state.
const LOCK_STATE_READS: u32 = 500;

/// The pause between two reads of `pg_locks`.
const LOCK_STATE_PAUSE: Duration = Duration::from_millis(20);

/// Waits until `database` has an advisory lock on the install lock key in
/// `mode` whose grant is `granted`. An advisory lock belongs to its
/// database, and the tests of other databases take the same key, so the
/// read names the database of the test.
///
/// # Panics
///
/// When no such lock appears within [`LOCK_STATE_READS`] reads.
async fn wait_for_install_lock_state(database: &TestDatabase, mode: &str, granted: bool) {
    let key = install_lock_key();
    for _ in 0..LOCK_STATE_READS {
        let present: bool = database
            .client()
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_locks \
                     WHERE locktype = 'advisory' AND mode = $1 AND granted = $2 \
                       AND database = (SELECT oid FROM pg_database \
                                       WHERE datname = current_database()) \
                       AND classid::bigint = (($3::bigint >> 32) & 4294967295) \
                       AND objid::bigint = ($3::bigint & 4294967295))",
                &[&mode, &granted, &key],
            )
            .await
            .expect("read pg_locks")
            .get(0);
        if present {
            return;
        }
        tokio::time::sleep(LOCK_STATE_PAUSE).await;
    }
    panic!("no {mode} install lock with granted = {granted} appeared");
}

// ---------------------------------------------------------------------------
// Pure
// ---------------------------------------------------------------------------

/// A worker gets the worker pools with its loops, the install and a checked
/// listener; an app handle gets producer pools with no loops, no install and
/// a listener that the connect does not check.
#[test]
fn each_process_kind_plans_its_pools_schema_step_and_listener() {
    assert_eq!(
        ProcessPlan::of(ConnectingProcess::Worker {
            loops: WORKER_LOOPS
        }),
        ProcessPlan {
            profile: PoolProfile::Worker,
            loops: WORKER_LOOPS,
            schema: SchemaStep::Install,
            session: SessionUse::CheckedOnTheKeptListener,
        }
    );
    assert_eq!(
        ProcessPlan::of(ConnectingProcess::App),
        ProcessPlan {
            profile: PoolProfile::Producer,
            loops: LoopWork::NoLoops,
            schema: SchemaStep::NoInstall,
            session: SessionUse::CheckedOnItsOwnListener,
        }
    );
}

/// The settings and the chain refusals of an app never clear.
#[test]
fn an_unreadable_setting_and_each_chain_refusal_of_an_app_are_not_retryable() {
    let cases = [
        ProcessConnectError::ConnectionSettingsUnreadable {
            source: ConnectionSettingsSource::Environment(EnvironmentError::NotUnicode {
                name: "PGPASSWORD",
            }),
        },
        ProcessConnectError::SchemaOlder { stored: 1, own: 2 },
        ProcessConnectError::SchemaNewer {
            stored: 3,
            own: 2,
            minimum: 3,
        },
        ProcessConnectError::SchemaEdited { version: 1 },
        ProcessConnectError::SchemaHasNoUpgradePath { stored: 1, own: 2 },
        ProcessConnectError::SchemaNotOwnChain {
            content: SchemaContent::NoChainTable,
        },
    ];
    for error in cases {
        assert!(!error.is_retryable(), "{error}");
    }
}

/// Each step error keeps the retry rule of its cause: settings, a family
/// refusal and a missing installation never clear; a held install lock and
/// an interrupted check do; a newer chain and another family at the install
/// do not.
#[test]
fn each_step_error_keeps_the_retry_rule_of_its_cause() {
    let cases = [
        (
            ProcessConnectError::SchemaInstall(SchemaInstallError::Refused(
                SchemaRefusal::SchemaNewer {
                    stored: BASELINE_MIGRATION_VERSION + 1,
                    own: BASELINE_MIGRATION_VERSION,
                    minimum: BASELINE_MIGRATION_VERSION + 1,
                },
            )),
            false,
        ),
        (
            ProcessConnectError::SchemaInstall(SchemaInstallError::OtherFamily {
                stored: ClientFamily::Python,
                own: ClientFamily::Rust,
            }),
            false,
        ),
        (
            ProcessConnectError::SchemaInstall(SchemaInstallError::Lock(
                InstallLockFailure::WaitBoundReached {
                    waited: Duration::from_secs(1),
                },
            )),
            true,
        ),
        (
            ProcessConnectError::FamilyRefused(FamilyMismatch {
                stored: ClientFamily::Python,
                own: ClientFamily::Rust,
            }),
            false,
        ),
        (ProcessConnectError::NoClientFamily, false),
        (ProcessConnectError::SchemaMissing, false),
        (
            ProcessConnectError::InstallLockWaitExpired {
                waited: Duration::from_secs(1),
            },
            true,
        ),
        (ProcessConnectError::InstallationNotRecorded, false),
        (ProcessConnectError::NoInstallationTable, false),
        (
            ProcessConnectError::SessionCheck(SessionCheckFailure::Interrupted(
                CheckInterruption::Reconnected,
            )),
            true,
        ),
    ];
    for (error, retryable) in cases {
        assert_eq!(error.is_retryable(), retryable, "{error}");
    }
}

/// The refusals of the install of a worker connect have their deploy codes.
#[test]
fn the_install_refusals_of_a_worker_connect_have_their_deploy_codes() {
    let installs = [
        (
            ProcessConnectError::SchemaInstall(SchemaInstallError::Refused(
                SchemaRefusal::NotOwnChain {
                    content: SchemaContent::NoChainTable,
                },
            )),
            DeployCode::DatabaseSchemaNotOwnChain,
        ),
        (
            ProcessConnectError::SchemaInstall(SchemaInstallError::OtherFamily {
                stored: ClientFamily::Python,
                own: ClientFamily::Rust,
            }),
            DeployCode::DatabaseOfOtherClientFamily,
        ),
        (
            ProcessConnectError::SchemaInstall(SchemaInstallError::Refused(
                SchemaRefusal::LiveWorkersBelowMinimum {
                    stored: 1,
                    build: 2,
                    version: 2,
                    minimum: 2,
                    workers: LiveWorkersBelow {
                        total: 1,
                        named: vec![LiveWorkerBelow {
                            worker_id: 1,
                            hostname: "host".to_owned(),
                            pid: 7,
                            schema_version: 1,
                        }],
                    },
                },
            )),
            DeployCode::SchemaMigrationBlockedByOlderWorkers,
        ),
        (
            ProcessConnectError::SchemaInstall(SchemaInstallError::Refused(
                SchemaRefusal::ServerVersionUnsupported {
                    found: 150_000,
                    minimum: 160_000,
                },
            )),
            DeployCode::DatabaseServerVersionUnsupported,
        ),
    ];
    for (error, code) in installs {
        assert_eq!(install_deploy_code_of(&error), Some(code), "{error}");
    }
}

// ---------------------------------------------------------------------------
// Database
// ---------------------------------------------------------------------------

/// The connect of a worker, as the worker builder calls it, on a fresh
/// database: the baseline is installed, the family recorded, the
/// installation id read and the session check passed.
#[tokio::test]
async fn a_worker_connect_on_a_fresh_database_installs_admits_the_family_reads_the_installation_and_passes_the_session_check(
) {
    let database = TestDatabase::create_empty().await;

    let connection = connect_worker(database.url())
        .await
        .expect("the worker connects");

    assert_eq!(connection.schema(), SchemaStepOutcome::Installed);
    assert_eq!(
        connection.installation(),
        stored_installation(&database).await
    );
    let family: String = database
        .client()
        .query_one("SELECT family FROM perennial.perennial_client_family", &[])
        .await
        .expect("read the family row")
        .get(0);
    assert_eq!(family, "RUST");
    assert_eq!(baseline_rows(&database).await.0, 1);
    let _closed = connection.close().await;
    database.drop().await;
}

/// A second worker connect on the database that a first connect installed
/// finds the schema installed: it migrates nothing, keeps the baseline row
/// as the first install wrote it, and reads the same installation id.
#[tokio::test]
async fn a_second_worker_connect_finds_the_schema_installed_and_installs_nothing() {
    let database = TestDatabase::create_empty().await;
    let first = connect_worker(database.url())
        .await
        .expect("the first worker connects");
    let installed = baseline_rows(&database).await;
    let _closed = first.close().await;

    let second = connect_worker(database.url())
        .await
        .expect("the second worker connects");

    assert_eq!(second.schema(), SchemaStepOutcome::FoundInstalled);
    assert_eq!(baseline_rows(&database).await, installed);
    assert_eq!(second.installation(), stored_installation(&database).await);
    let _closed = second.close().await;
    database.drop().await;
}

/// A database whose chain holds a version above this build's newest
/// refuses the connect at the install as newer and not retryable; nothing
/// is written.
#[tokio::test]
async fn a_database_with_a_newer_chain_refuses_the_connect_at_the_install() {
    let database = crate::test_support::installed_database().await;
    let newer = expected_schema_version() + 1;
    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES ($1, 'a later version', now(), '\\x00'::bytea, 0, $1)",
            &[&newer],
        )
        .await
        .expect("record a later version of the chain");
    let before = baseline_rows(&database).await;

    let refused = connect_worker(database.url())
        .await
        .err()
        .expect("a newer chain refuses the worker");

    assert!(
        matches!(
            &refused,
            ProcessConnectError::SchemaInstall(SchemaInstallError::Refused(
                SchemaRefusal::SchemaNewer {
                    stored,
                    own,
                    minimum,
                }
            )) if *stored == newer
                && *own == expected_schema_version()
                && *minimum == newer
        ),
        "{refused:?}"
    );
    assert!(!refused.is_retryable());
    assert_eq!(baseline_rows(&database).await, before);
    database.drop().await;
}

/// A stored family that the table CHECK refuses cannot exist, so its read
/// is a defect: the installing connect and the connect that does not
/// install both fail loud (a panic), with no catalog error.
#[tokio::test]
async fn a_stored_family_that_its_check_refuses_fails_each_connect_loud() {
    let database = crate::test_support::installed_database().await;
    database
        .client()
        .batch_execute(
            "ALTER TABLE perennial.perennial_client_family \
                 DROP CONSTRAINT perennial_client_family_family_known; \
             UPDATE perennial.perennial_client_family SET family = 'COBOL'",
        )
        .await
        .expect("store a family that the CHECK refuses");
    let url = database.url().to_owned();
    let installing = tokio::spawn({
        let url = url.clone();
        async move { connect_worker(&url).await.map(|_connected| ()) }
    })
    .await;
    let reading = tokio::spawn(async move { connect_app(&url).await.map(|_connected| ()) }).await;
    for (connect, joined) in [("installing", installing), ("reading", reading)] {
        match joined {
            Err(failure) if failure.is_panic() => {}
            other => panic!("the {connect} connect did not fail loud: {other:?}"),
        }
    }
    database.drop().await;
}

/// An app handle that does not install, connecting while a worker installs,
/// waits for the install lock in share mode until the install commits, and
/// then admits the family of the installed database. The worker's install
/// is held in its baseline transaction by an uncommitted `CREATE SCHEMA` of
/// another session until the app handle waits.
#[tokio::test]
async fn an_app_that_does_not_install_waits_for_a_concurrent_install_and_then_connects() {
    let database = TestDatabase::create_empty().await;
    let blocker = crate::test_support::connect(database.url()).await;
    blocker
        .batch_execute("BEGIN; CREATE SCHEMA perennial")
        .await
        .expect("hold an uncommitted schema of the same name");
    let url = database.url().to_owned();
    let worker = tokio::spawn(async move { connect_worker(&url).await });
    wait_for_install_lock_state(&database, "ExclusiveLock", true).await;

    let url = database.url().to_owned();
    let app = tokio::spawn(async move { connect_app(&url).await });
    wait_for_install_lock_state(&database, "ShareLock", false).await;
    blocker
        .batch_execute("ROLLBACK")
        .await
        .expect("release the schema name");

    let worker = worker
        .await
        .expect("the worker task ends")
        .expect("the worker installs");
    let app = app
        .await
        .expect("the app task ends")
        .expect("the app connects after the install");
    assert_eq!(worker.schema(), SchemaStepOutcome::Installed);
    assert_eq!(app.schema(), SchemaStepOutcome::NotRun);
    assert_eq!(app.installation(), stored_installation(&database).await);
    let _closed = app.close().await;
    let _closed = worker.close().await;
    drop(blocker);
    database.drop().await;
}

/// An app handle that does not install waits for an install lock that is
/// held for longer than its caller work bound, and is refused as a lock
/// wait that expired: retryable, and nothing is written.
#[tokio::test]
async fn an_app_that_does_not_install_is_refused_when_the_install_lock_is_held_past_its_wait() {
    let database = crate::test_support::installed_database().await;
    let holder = crate::test_support::connect(database.url()).await;
    let _held = holder
        .query_one("SELECT pg_advisory_lock($1)", &[&install_lock_key()])
        .await
        .expect("hold the install lock");
    let before = baseline_rows(&database).await;
    let mut config = small_config(database.url());
    config.pool_timeout = perennial_core_model::manifest::WholeMicroseconds::from_secs(1);

    let refused = connect_process(
        &inputs_of(config, PoolProfile::Producer),
        ClientFamily::Rust,
        ConnectingProcess::App,
    )
    .await
    .err()
    .expect("a held install lock refuses the reader");

    assert!(
        matches!(
            &refused,
            ProcessConnectError::InstallLockWaitExpired { waited } if *waited == Duration::from_secs(1)
        ),
        "{refused:?}"
    );
    assert!(refused.is_retryable());
    assert_eq!(baseline_rows(&database).await, before);
    drop(holder);
    database.drop().await;
}

/// An app handle on an installed database runs no schema statement: the
/// bookkeeping is as the install wrote it, and the app reads the
/// installation id and holds a listener.
#[tokio::test]
async fn an_app_on_an_installed_database_runs_no_schema_statement_and_holds_a_listener() {
    let database = crate::test_support::installed_database().await;
    let before = baseline_rows(&database).await;

    let connection = connect_app(database.url()).await.expect("the app connects");

    assert_eq!(connection.schema(), SchemaStepOutcome::NotRun);
    assert_eq!(
        connection.installation(),
        stored_installation(&database).await
    );
    assert_eq!(baseline_rows(&database).await, before);
    let subscription = connection
        .listener()
        .subscribe_wake(
            fixed_channel("perennial_connect_test"),
            PayloadFilter::AnyPayload,
        )
        .await;
    assert!(subscription.is_ok(), "an app has a listener");
    drop(subscription);
    let _closed = connection.close().await;
    database.drop().await;
}

/// An app whose main database does not answer starts no listener for its session
/// check. The check proved nothing, so the connect fails, and the next one can work.
#[tokio::test]
async fn an_app_with_no_answer_of_its_main_database_starts_no_listener() {
    let config = small_config("postgresql://postgres@127.0.0.1:1/perennial");
    let plan = ProcessPlan::of(ConnectingProcess::App);
    let core = CoreHandle::open(&config, plan.profile, plan.loops).expect("the settings are valid");
    let open = core.pools().expect("the pools open no connection yet");
    let listener = listener_of(&config, plan);

    let refused = check_app_session_on(&open, &config, &listener)
        .await
        .expect_err("no server answers");

    assert!(
        matches!(
            refused,
            SessionCheckFailure::Notify(StatementFailure::NotSent {
                cause: NotSentCause::Checkout(_),
                ..
            })
        ),
        "{refused:?}"
    );
    assert!(refused.is_retryable());
    assert!(!listener.is_started(), "the listener started");
    let _closed = core.close().await;
}

/// How the session check of an app with `config` ends when the main database answers and the
/// listener of the check gets no connection.
async fn check_with_no_listener(
    config: &PostgresConfig,
) -> Result<SessionFound, SessionCheckFailure> {
    let plan = ProcessPlan::of(ConnectingProcess::App);
    let core = CoreHandle::open(config, plan.profile, plan.loops).expect("the settings are valid");
    let open = core.pools().expect("the pools open no connection yet");
    let nowhere = small_config("postgresql://postgres@127.0.0.1:1/perennial");
    let ended = check_app_session_on(&open, config, &listener_of(&nowhere, plan)).await;
    let _closed = core.close().await;
    ended
}

/// The main pool of an app with one URL prepares statements by name, and a transaction
/// pooler behind that URL can give the name to a statement of another client. So an app that
/// has no proof of its sessions does not go on: the failure may clear, and the next call
/// checks again.
#[tokio::test]
async fn an_app_with_one_url_does_not_go_on_after_a_session_check_that_did_not_finish() {
    let database = TestDatabase::create_empty().await;
    let refused = check_with_no_listener(&small_config(database.url()))
        .await
        .expect_err("the check proved nothing");
    assert!(
        matches!(refused, SessionCheckFailure::Subscribe(_)),
        "{refused:?}"
    );
    assert!(refused.is_retryable(), "{refused}");
    database.drop().await;
}

/// With a separate session URL the main pool uses no names, so nothing is at stake: the app
/// goes on, and its waits poll until their listener connects.
#[tokio::test]
async fn an_app_with_a_session_url_goes_on_after_a_session_check_that_did_not_finish() {
    let database = TestDatabase::create_empty().await;
    let mut config = PostgresConfig::from_pgbouncer_urls(
        database.url().to_owned(),
        "postgresql://postgres@127.0.0.1:1/perennial".to_owned(),
    );
    config.pool_size = 4;
    config.max_overflow = 0;
    let found = check_with_no_listener(&config)
        .await
        .expect("the app goes on");
    assert_eq!(found, SessionFound::AsConfigured);
    database.drop().await;
}

/// A standby refuses `LISTEN` with `25006`. An app with one URL then reads without statement
/// names; another refusal of the `LISTEN` refuses the app.
#[tokio::test]
async fn an_app_whose_check_meets_a_standby_uses_no_statement_names() {
    let database = TestDatabase::create_empty().await;
    let config = small_config(database.url());
    let refused_with = async |sqlstate: &str| {
        let error = database
            .client()
            .batch_execute(&format!(
                "DO $$ BEGIN RAISE EXCEPTION 'refused' USING ERRCODE = '{sqlstate}'; END $$"
            ))
            .await
            .expect_err("the block raises");
        SessionCheckFailure::Subscribe(ListenError::Subscribe(SubscribeError::StartFailed {
            cause: std::sync::Arc::new(ListenerStartFailure::Listen(error)),
        }))
    };
    let standby = end_of_unfinished_check(&config, refused_with("25006").await);
    assert!(
        matches!(standby, Ok(SessionFound::OnAStandby)),
        "{standby:?}"
    );
    let other = end_of_unfinished_check(&config, refused_with("57P03").await);
    assert!(
        matches!(other, Err(SessionCheckFailure::Subscribe(_))),
        "{other:?}"
    );

    let without = config.without_statement_names();
    let core = CoreHandle::open(&without, PoolProfile::Producer, LoopWork::NoLoops)
        .expect("the pools of the app");
    let open = core.pools().expect("the pools open");
    assert_eq!(open.main().protocol(), StatementProtocol::UnnamedOnly);
    assert!(matches!(open.pools().session(), SessionPool::SameAsMain));
    drop(open);
    let _closed = core.close().await;
    database.drop().await;
}

/// Every statement that an app connect runs is logged (the statement log
/// of the config), and none of them writes: the app runs reads and the lock
/// wait of its admission only.
#[tokio::test]
async fn an_app_connect_logs_no_statement_that_writes_the_schema() {
    let database = crate::test_support::installed_database().await;
    let capture = crate::test_support::LogCapture::new();
    let _guard = capture.set_default();
    let mut config = small_config(database.url());
    config.echo = true;

    let connection = connect_process(
        &inputs_of(config, PoolProfile::Producer),
        ClientFamily::Rust,
        ConnectingProcess::App,
    )
    .await
    .expect("the app connects");

    let statements: Vec<String> = capture
        .events()
        .into_iter()
        .filter(|event| event.target == "perennial.sql")
        .map(|event| event.message)
        .collect();
    assert!(!statements.is_empty(), "the statement log is on");
    for sql in &statements {
        let words = sql.to_ascii_uppercase();
        for writing in [
            "CREATE ", "INSERT ", "UPDATE ", "DELETE ", "ALTER ", "DROP ",
        ] {
            assert!(!words.contains(writing), "{sql}");
        }
    }
    let _closed = connection.close().await;
    database.drop().await;
}

/// The admission sees the minimum of the newest row of a chain with many rows.
#[tokio::test]
async fn an_app_connects_on_sixty_nine_versions_and_the_seventieth_refuses_it() {
    let database = crate::test_support::installed_database().await;
    store_versions_up_to(database.client(), 69, 1).await;
    let connection = connect_app(database.url())
        .await
        .expect("every newer version admits the app");
    let _closed = connection.close().await;

    store_versions_up_to(database.client(), 70, 70).await;
    let refused = connect_app(database.url())
        .await
        .err()
        .expect("the newest version refuses the app");
    assert!(
        matches!(
            &refused,
            ProcessConnectError::SchemaNewer {
                stored: 70,
                own,
                minimum: 70,
            } if *own == expected_schema_version()
        ),
        "{refused:?}"
    );
    database.drop().await;
}

/// Pool settings whose password variable or TLS file cannot be read are the
/// refusal of the caller's environment; a refused URL or size is a defect of
/// the check.
#[test]
fn a_pool_settings_error_is_unreadable_settings_a_refused_variable_or_a_defect_of_the_check() {
    let unreadable = settings_error(PoolSettingsError::Environment(
        EnvironmentError::NotUnicode { name: "PGPASSWORD" },
    ));
    assert!(
        matches!(
            unreadable,
            ProcessConnectError::ConnectionSettingsUnreadable {
                source: ConnectionSettingsSource::Environment(_)
            }
        ),
        "{unreadable:?}"
    );
    for cause in [
        UrlError::EnvironmentDefault {
            name: "PGSSLMODE",
            parameter: "sslmode",
        },
        UrlError::EnvironmentNotSupported { name: "PGSERVICE" },
        UrlError::EnvironmentPasswordFile { name: "PGPASSFILE" },
    ] {
        let variable = settings_error(PoolSettingsError::of_url(PoolRole::Main, cause));
        assert!(
            matches!(
                variable,
                ProcessConnectError::ConnectionVariableRefused {
                    role: PoolRole::Main,
                    ..
                }
            ),
            "{variable:?}"
        );
    }
    let refused = settings_error(PoolSettingsError::Sizing {
        role: PoolRole::Main,
        cause: PoolSizingError::SizeZero,
    });
    assert!(
        matches!(refused, ProcessConnectError::SettingsRefusedAfterCheck(_)),
        "{refused:?}"
    );
}

/// The handles that a process shares across tasks and threads are `Send`
/// and `Sync`: the core pool, the opened pools, the pool handle, the
/// process listener and the connection of a process. A field that is not
/// breaks this test at compile time.
#[test]
fn the_connection_handles_of_a_process_are_send_and_sync() {
    fn assert_send_and_sync<T: Send + Sync>() {}
    assert_send_and_sync::<perennial_core_db::db::CorePool>();
    assert_send_and_sync::<crate::broker::pools::OpenPools>();
    assert_send_and_sync::<crate::broker::pools::CoreHandle>();
    assert_send_and_sync::<crate::broker::process_listener::ProcessListener>();
    assert_send_and_sync::<ProcessConnection>();
    assert_send_and_sync::<std::sync::Arc<ProcessConnection>>();
}

/// The install of the schema does not start the listener: it opens its
/// connection at the first subscription only. A worker that installs the
/// schema starts it at its session check; an app handle that subscribes to
/// nothing leaves it unstarted.
#[tokio::test]
async fn the_schema_install_does_not_start_the_listener() {
    let database = TestDatabase::create_empty().await;
    let worker = connect_process(
        &inputs_of(small_config(database.url()), PoolProfile::Worker),
        ClientFamily::Rust,
        ConnectingProcess::Worker {
            loops: WORKER_LOOPS,
        },
    )
    .await
    .expect("the worker installs the schema into the empty database and checks its session");
    assert_eq!(worker.schema(), SchemaStepOutcome::Installed);
    assert!(
        worker.listener().is_started(),
        "the session check of the worker subscribed on the listener"
    );
    let _closed = worker.close().await;

    let app = connect_process(
        &inputs_of(small_config(database.url()), PoolProfile::Producer),
        ClientFamily::Rust,
        ConnectingProcess::App,
    )
    .await
    .expect("the app connects to the installed database");
    assert_eq!(app.schema(), SchemaStepOutcome::NotRun);
    assert!(
        !app.listener().is_started(),
        "an app that has subscribed to nothing has not started its listener"
    );
    let _closed = app.close().await;
    database.drop().await;
}
