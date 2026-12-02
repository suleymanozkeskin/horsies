//! The lazy core connection of a client process: a producer manifest, the
//! pool profile of the process and the client family, and the broker that
//! the first operation connects.
//!
//! Building a handle starts nothing: no runtime, no thread, no connection.
//! The first operation connects the broker; a failed connect is not kept,
//! so the next operation connects again. The schema is installed once per
//! handle, before its first operation that needs it, unless the manifest's
//! schema mode is `ObserveOnly` or `AssumeInitialized`. The install ends with
//! the startup coverage pass of the handle's coverage request
//! ([`CoreConnection::with_install_coverage`]). The broker checks the client
//! family of the database before its first write.
//!
//! The Python bridge (its classes `CoreHandle`, `CoreChildHandle`) and the
//! Rust client (`Horsies`) each hold one.

use std::sync::Arc;

use tokio::sync::OnceCell;

use crate::broker::client_family::ClientFamily;
use crate::broker::partition_maintenance::default_install_coverage;
use crate::broker::{
    expected_schema_version, BrokerError, DatabaseOperationError, PoolProfile, PostgresBroker,
    SchemaInitializationMode,
};
use crate::core::config::app_databases::{AppDatabaseNotDeclared, DeclaredAppDatabase};
use crate::core::history::maintenance::coverage::CoverageRequest;
use crate::manifest::{ProducerManifest, SchemaMode};

/// Whether a handle holds a connected broker.
pub enum HandleConnection {
    /// No connect succeeded: the handle holds no pool.
    NeverConnected,
    Connected(Arc<PostgresBroker>),
}

/// Whether the broker of a handle has a process listener. The schema mode of
/// the manifest decides it, so it is known before any connect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandleListener {
    /// The broker listens on its session connection, which opens at the
    /// first subscription.
    Process,
    /// The broker has no listener (`AssumeInitialized`, Python's
    /// `SchemaMode.ASSUME_INITIALIZED`): a result wait polls, and an operation that
    /// needs the listener answers `LISTENER_DISABLED`.
    Disabled,
}

impl HandleListener {
    /// The listener of a handle of schema mode `mode`. Pure.
    pub const fn of(mode: SchemaMode) -> Self {
        match mode {
            SchemaMode::AssumeInitialized => Self::Disabled,
            SchemaMode::MigrateAndValidate | SchemaMode::ObserveOnly => Self::Process,
        }
    }
}

/// How the schema step of a handle ended ([`CoreConnection::install_schema`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaInstall {
    /// The schema mode installs (`MigrateAndValidate`): the migrations of
    /// this build are applied and the coverage pass ran, so the database
    /// holds this build's chain up to `version`, this build's schema
    /// version. On a database at this build's release line (`SETTLED` at it,
    /// or an advance requested from it) it may also hold later migrations of
    /// a later build of that line, which the install leaves as they are.
    Installed { version: i64 },
    /// The schema mode runs no install (`ObserveOnly`, `AssumeInitialized`):
    /// no schema statement ran, and the stored release line admits this
    /// build.
    NotRun,
}

/// How [`CoreConnection::close`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandleClose {
    /// The handle never connected: nothing was started, nothing closed.
    NeverConnected,
    /// The broker's pools closed; writes in flight ran to their end within
    /// the broker's close bound.
    Closed,
}

/// The lazy core connection of one producer manifest, one pool profile and
/// one client family. One or more apps can share it.
pub struct CoreConnection {
    manifest: ProducerManifest,
    pool_profile: PoolProfile,
    family: ClientFamily,
    /// The coverage pass of the schema install of the handle's broker.
    install_coverage: CoverageRequest,
    broker: OnceCell<Arc<PostgresBroker>>,
}

impl CoreConnection {
    /// A connection of `manifest` with the pools of `pool_profile`, writing
    /// as `family`, whose install covers the classes of the default
    /// retention config. Starts nothing: no runtime, no connection.
    pub fn new(
        manifest: ProducerManifest,
        pool_profile: PoolProfile,
        family: ClientFamily,
    ) -> Self {
        Self {
            manifest,
            pool_profile,
            family,
            install_coverage: default_install_coverage(),
            broker: OnceCell::new(),
        }
    }

    /// The same handle, whose schema install ends with the coverage pass of
    /// `request` ([`PostgresBroker::with_install_coverage`]): the request of
    /// the client's retention config, so the install covers every class
    /// that the client's sends can stamp. Starts nothing.
    pub fn with_install_coverage(mut self, request: CoverageRequest) -> Self {
        self.install_coverage = request;
        self
    }

    /// The coverage request of the schema install of the handle.
    pub fn install_coverage(&self) -> &CoverageRequest {
        &self.install_coverage
    }

    /// The manifest the handle was built from.
    pub fn manifest(&self) -> &ProducerManifest {
        &self.manifest
    }

    /// The app database `name` that the manifest declares: the database
    /// whose transaction a send in the caller's transaction joins. Pure.
    ///
    /// Errors: [`AppDatabaseNotDeclared`] when the manifest declares no app
    /// database of that name.
    pub fn app_database(&self, name: &str) -> Result<DeclaredAppDatabase, AppDatabaseNotDeclared> {
        self.manifest.app_databases.app_databases().declared(name)
    }

    /// The pool profile of the handle's process.
    pub fn pool_profile(&self) -> PoolProfile {
        self.pool_profile
    }

    /// The client family the handle writes as.
    pub fn family(&self) -> ClientFamily {
        self.family
    }

    /// The schema mode of the handle's manifest.
    pub fn schema_mode(&self) -> SchemaMode {
        self.manifest.schema
    }

    /// Whether the handle's broker has a process listener. Starts nothing.
    pub fn listener(&self) -> HandleListener {
        HandleListener::of(self.manifest.schema)
    }

    /// The connected broker. Connects at the first call; a failure is
    /// returned and not kept, so the next call connects again.
    ///
    /// Errors: the [`BrokerError`] of the connect.
    pub async fn broker(&self) -> Result<Arc<PostgresBroker>, BrokerError> {
        self.broker
            .get_or_try_init(|| {
                connect(
                    &self.manifest,
                    self.pool_profile,
                    self.family,
                    &self.install_coverage,
                )
            })
            .await
            .map(Arc::clone)
    }

    /// The connected broker, with the schema installed once per handle
    /// first ([`PostgresBroker::ensure_schema_initialized`]: the migrations
    /// and the coverage pass of the handle's request; nothing in an
    /// `ObserveOnly` or `AssumeInitialized` handle), as Python's broker
    /// installs at its first enqueue or read. A failure of the connect or of
    /// the install is returned and not kept, so the next call runs it again.
    ///
    /// Errors: the [`BrokerError`] of the connect or of the install.
    pub async fn initialized_broker(&self) -> Result<Arc<PostgresBroker>, BrokerError> {
        let broker = self.broker().await?;
        broker.ensure_schema_initialized().await?;
        Ok(broker)
    }

    /// Run the schema step of the handle now: the step that the first send
    /// of the handle runs otherwise ([`PostgresBroker::ensure_schema_initialized`]).
    /// Connects first.
    ///
    /// - `MigrateAndValidate`: reads the stored release line, applies the
    ///   pending migrations of this build under the fleet install lock,
    ///   settles this build's line on a database with no line, records or
    ///   checks the client family, and runs the coverage pass of the
    ///   handle's request. Writes. Answers [`SchemaInstall::Installed`].
    /// - `ObserveOnly`, `AssumeInitialized`: reads the stored release line
    ///   and runs no schema statement. Answers [`SchemaInstall::NotRun`].
    ///
    /// In every mode, a reading with no settled line that refuses this build
    /// is read again under the install lock in share mode, after any install
    /// that holds the lock: at most `INSTALL_LOCK_WAIT` (300 s) for
    /// `MigrateAndValidate`, at most `pool_timeout_seconds` otherwise.
    ///
    /// It never advances the release line: only `horsies upgrade` does. The
    /// broker keeps a success, so a later call on the handle runs nothing
    /// and answers the same. A failure is not kept: the next call, or the
    /// next send, runs the step again.
    ///
    /// Errors (`DatabaseOperationError::schema_install_failed`):
    /// `RELEASE_LINE_NEWER`, `RELEASE_LINE_NOT_YET_ADVANCED` and
    /// `RELEASE_LINE_SUPERSEDED` when the stored release line refuses this
    /// build (nothing was written); `SCHEMA_INIT_FAILED` for every other
    /// failure of the connect or of the step, with the retry rule of its
    /// cause. After a failure the migrations that committed before it stay
    /// committed.
    pub async fn install_schema(&self) -> Result<SchemaInstall, DatabaseOperationError> {
        let installed = match self.broker().await {
            Ok(broker) => broker.ensure_schema_initialized().await,
            Err(error) => Err(error),
        };
        install_answer(installed, self.schema_mode())
    }

    /// Whether a connect succeeded on this handle. Starts nothing and waits
    /// for nothing: a connect still in flight is `NeverConnected`.
    pub fn connection(&self) -> HandleConnection {
        match self.broker.get() {
            Some(broker) => HandleConnection::Connected(Arc::clone(broker)),
            None => HandleConnection::NeverConnected,
        }
    }

    /// Close the broker's pools when the handle connected; starts nothing
    /// when it did not. No new operation takes the closed pools; writes in
    /// flight run to their end within the close bound, and the broker logs
    /// the count of those that did not. The next operation on the handle
    /// opens new pools.
    pub async fn close(&self) -> HandleClose {
        match self.connection() {
            HandleConnection::NeverConnected => HandleClose::NeverConnected,
            HandleConnection::Connected(broker) => {
                broker.close().await;
                HandleClose::Closed
            }
        }
    }
}

/// The answer of a schema step that ended with `installed`, on a handle of
/// schema mode `mode`. Pure.
///
/// - A failure: [`DatabaseOperationError::schema_install_failed`], in every
///   mode.
/// - A success of `ObserveOnly` or `AssumeInitialized`: not run.
/// - A success of `MigrateAndValidate`: installed at this build's schema
///   version.
fn install_answer(
    installed: Result<(), BrokerError>,
    mode: SchemaMode,
) -> Result<SchemaInstall, DatabaseOperationError> {
    match (installed, mode) {
        (Err(error), _) => Err(DatabaseOperationError::schema_install_failed(error)),
        (Ok(()), SchemaMode::ObserveOnly | SchemaMode::AssumeInitialized) => {
            Ok(SchemaInstall::NotRun)
        }
        (Ok(()), SchemaMode::MigrateAndValidate) => Ok(SchemaInstall::Installed {
            version: expected_schema_version(),
        }),
    }
}

/// Connect the broker of a manifest, whose install ends with the coverage
/// pass of `install_coverage`. `AssumeInitialized` runs no schema step, as
/// `ObserveOnly`, and has no listener (Python's `SchemaMode.ASSUME_INITIALIZED`):
/// a result wait polls.
///
/// Errors: the [`BrokerError`] of the connect.
async fn connect(
    manifest: &ProducerManifest,
    profile: PoolProfile,
    family: ClientFamily,
    install_coverage: &CoverageRequest,
) -> Result<Arc<PostgresBroker>, BrokerError> {
    let config = manifest
        .database
        .to_postgres_config(manifest.send.retain_rerun_input_default);
    let mode = match manifest.schema {
        SchemaMode::MigrateAndValidate => SchemaInitializationMode::MigrateAndValidate,
        SchemaMode::ObserveOnly | SchemaMode::AssumeInitialized => {
            SchemaInitializationMode::ObserveOnly
        }
    };
    let broker = PostgresBroker::connect_with_policies(&config, mode, profile, family)
        .await?
        .with_install_coverage(install_coverage.clone());
    Ok(Arc::new(match HandleListener::of(manifest.schema) {
        HandleListener::Disabled => broker.without_listener(),
        HandleListener::Process => broker,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::parse_producer_manifest;
    use crate::test_support::TestDatabase;

    const MANIFEST: &str = r#"{
        "manifest_version": 1,
        "database": {
            "database_url": "postgresql://user:secret@127.0.0.1:1/none",
            "session_database": {"kind": "SAME_AS_DATABASE_URL"},
            "pgbouncer_transaction_mode": false,
            "pool_pre_ping": true,
            "pool_size": 5,
            "max_overflow": 0,
            "pool_timeout_seconds": 30,
            "pool_recycle": {"kind": "AFTER_SECONDS", "seconds": 1800},
            "echo": false,
            "tcp_keepalives": {
                "kind": "ON",
                "idle_seconds": 30,
                "interval_seconds": 10,
                "probes": 3
            },
            "tcp_user_timeout": {"kind": "AFTER", "milliseconds": 30000}
        },
        "schema": "OBSERVE_ONLY",
        "send": {
            "retain_rerun_input_default": false
        },
        "app_databases": {}
    }"#;

    fn handle(family: ClientFamily) -> CoreConnection {
        let manifest = parse_producer_manifest(MANIFEST).expect("the manifest is complete");
        CoreConnection::new(manifest, PoolProfile::Producer, family)
    }

    /// Building a handle starts nothing; it keeps what it was built with.
    #[test]
    fn a_new_handle_keeps_its_inputs_and_starts_nothing() {
        let rust = handle(ClientFamily::Rust);
        assert_eq!(rust.pool_profile(), PoolProfile::Producer);
        assert_eq!(rust.family(), ClientFamily::Rust);
        assert_eq!(rust.schema_mode(), SchemaMode::ObserveOnly);
        assert_eq!(rust.manifest().manifest_version.get(), 1);
        assert!(matches!(
            rust.connection(),
            HandleConnection::NeverConnected
        ));
        assert_eq!(handle(ClientFamily::Python).family(), ClientFamily::Python);
    }

    /// A handle resolves only the app databases that its manifest declares.
    #[test]
    fn a_handle_resolves_only_its_declared_app_databases() {
        let none = handle(ClientFamily::Rust);
        assert!(matches!(
            none.app_database("core"),
            Err(AppDatabaseNotDeclared { declared, .. }) if declared.is_empty()
        ));
        let declared = MANIFEST.replacen(
            "\"app_databases\": {}",
            "\"app_databases\": {\"core\": {\"kind\": \"SAME_AS_HORSIES_DATABASE\"}}",
            1,
        );
        let manifest = parse_producer_manifest(&declared).expect("the manifest is complete");
        let core = CoreConnection::new(manifest, PoolProfile::Producer, ClientFamily::Rust);
        let resolved = core.app_database("core").expect("declared");
        assert_eq!(resolved.name().as_str(), "core");
        assert!(core.app_database("billing").is_err());
    }

    /// A new handle's install covers the classes of the default retention
    /// config; the client's request replaces it. Neither starts anything.
    #[test]
    fn the_install_coverage_is_the_default_until_the_client_sets_one() {
        let default = handle(ClientFamily::Rust);
        assert_eq!(default.install_coverage(), &default_install_coverage());

        let seven_days =
            crate::core::history::periods::RetentionDays::parse_period(chrono::Duration::days(7))
                .expect("seven days");
        let request = CoverageRequest::new(2, 2, &[seven_days]).expect("a request in bounds");
        let set = handle(ClientFamily::Python).with_install_coverage(request.clone());
        assert_eq!(set.install_coverage(), &request);
        assert_ne!(set.install_coverage(), default.install_coverage());
        assert!(matches!(set.connection(), HandleConnection::NeverConnected));
    }

    /// Only an `AssumeInitialized` handle has no listener; the rule needs no
    /// connect.
    #[test]
    fn only_an_assume_initialized_handle_has_no_listener() {
        assert_eq!(
            HandleListener::of(SchemaMode::AssumeInitialized),
            HandleListener::Disabled
        );
        assert_eq!(
            HandleListener::of(SchemaMode::ObserveOnly),
            HandleListener::Process
        );
        assert_eq!(
            HandleListener::of(SchemaMode::MigrateAndValidate),
            HandleListener::Process
        );
        assert_eq!(
            handle(ClientFamily::Python).listener(),
            HandleListener::Process
        );
    }

    /// A handle that never connected closes without a connect.
    #[tokio::test]
    async fn a_handle_that_never_connected_closes_without_a_connect() {
        let rust = handle(ClientFamily::Rust);
        assert_eq!(rust.close().await, HandleClose::NeverConnected);
        assert!(matches!(
            rust.connection(),
            HandleConnection::NeverConnected
        ));
    }

    /// The broker's pools open lazily, so the first call builds the broker
    /// with no database; the handle keeps it and gives the same broker to
    /// every later call.
    #[tokio::test]
    async fn the_first_connect_is_kept() {
        let rust = handle(ClientFamily::Rust);
        let first = rust.broker().await.expect("the pools open lazily");
        let second = rust.broker().await.expect("the kept broker");
        assert!(Arc::ptr_eq(&first, &second));
        assert!(matches!(
            rust.connection(),
            HandleConnection::Connected(kept) if Arc::ptr_eq(&kept, &first)
        ));
    }

    /// The manifest of [`MANIFEST`] on the database of `url`, whose handle
    /// installs the schema at its first operation.
    fn installing_manifest_on(url: &str) -> ProducerManifest {
        manifest_on(url, "MIGRATE_AND_VALIDATE")
    }

    /// The manifest of [`MANIFEST`] on the database of `url`, in the schema
    /// mode whose manifest text is `schema`.
    fn manifest_on(url: &str, schema: &str) -> ProducerManifest {
        let mut document: serde_json::Value =
            serde_json::from_str(MANIFEST).expect("the manifest is JSON");
        document["database"]["database_url"] = serde_json::Value::from(url);
        document["schema"] = serde_json::Value::from(schema);
        parse_producer_manifest(&document.to_string()).expect("the manifest is complete")
    }

    /// The answer of one schema step of a new Rust handle on the database of
    /// `url` in the schema mode `schema`; the handle is closed after it.
    async fn install_once(
        url: &str,
        schema: &str,
    ) -> Result<SchemaInstall, DatabaseOperationError> {
        let handle = CoreConnection::new(
            manifest_on(url, schema),
            PoolProfile::Producer,
            ClientFamily::Rust,
        );
        let answered = handle.install_schema().await;
        let _closed = handle.close().await;
        answered
    }

    /// The success of a schema step follows the schema mode; a failure is
    /// the class of its error in every mode.
    #[test]
    fn the_answer_of_a_schema_step_follows_its_mode_and_its_error() {
        for mode in [SchemaMode::ObserveOnly, SchemaMode::AssumeInitialized] {
            assert!(
                matches!(install_answer(Ok(()), mode), Ok(SchemaInstall::NotRun)),
                "{mode:?}"
            );
        }
        assert!(matches!(
            install_answer(Ok(()), SchemaMode::MigrateAndValidate),
            Ok(SchemaInstall::Installed { version }) if version == expected_schema_version()
        ));
        for mode in [
            SchemaMode::MigrateAndValidate,
            SchemaMode::ObserveOnly,
            SchemaMode::AssumeInitialized,
        ] {
            let refused = install_answer(
                Err(BrokerError::ConnectionFailed("refused".to_owned())),
                mode,
            )
            .expect_err("a failed step is a failure");
            assert_eq!(
                refused.code(),
                crate::DatabaseErrorCode::SchemaInitFailed,
                "{mode:?}"
            );
            assert!(refused.retryable(), "{mode:?}");
        }
    }

    /// The install call of an installing handle on an empty database
    /// installs the chain and settles this build's release line; a second
    /// call on the same handle answers the same.
    #[tokio::test]
    async fn an_install_on_an_empty_database_is_installed_at_the_build_line() {
        let database = TestDatabase::create_empty().await;
        let handle = CoreConnection::new(
            installing_manifest_on(database.url()),
            PoolProfile::Producer,
            ClientFamily::Rust,
        );
        let first = handle.install_schema().await;
        let second = handle.install_schema().await;
        let row = database
            .client()
            .query_one("SELECT state, settled_line FROM horsies_release_line", &[])
            .await
            .expect("the install wrote the release line row");
        let stored: (String, i32) = (row.get(0), row.get(1));
        assert_eq!(handle.close().await, HandleClose::Closed);
        database.drop().await;

        let installed = SchemaInstall::Installed {
            version: expected_schema_version(),
        };
        for answered in [first, second] {
            match answered {
                Ok(answer) => assert_eq!(answer, installed),
                Err(error) => panic!("the install on an empty database: {error}"),
            }
        }
        assert_eq!(
            stored,
            (
                "SETTLED".to_owned(),
                crate::broker::release_line::RELEASE_LINE.as_sql()
            )
        );
    }

    /// The install call of a handle that does not install answers not run
    /// on an installed database at this build's line.
    #[tokio::test]
    async fn an_observing_install_on_an_installed_database_is_not_run() {
        let url = crate::test_support::migrated_database_url().await;
        for schema in ["OBSERVE_ONLY", "ASSUME_INITIALIZED"] {
            let answered = install_once(&url, schema).await;
            assert!(
                matches!(answered, Ok(SchemaInstall::NotRun)),
                "{schema}: {answered:?}"
            );
        }
    }

    /// The install call of a handle that does not install runs no schema
    /// statement: on an empty database the release line read finds no
    /// schema, the call is not yet advanced, and the database stays empty.
    #[tokio::test]
    async fn an_observing_install_on_an_empty_database_is_not_yet_advanced() {
        let database = TestDatabase::create_empty().await;
        let answered = install_once(database.url(), "OBSERVE_ONLY").await;
        let tables: i64 = database
            .client()
            .query_one(
                "SELECT count(*) FROM pg_tables WHERE tablename LIKE 'horsies\\_%'",
                &[],
            )
            .await
            .expect("count the horsies tables")
            .get(0);
        database.drop().await;

        match answered {
            Err(DatabaseOperationError::ReleaseLineNotYetAdvanced {
                stored, own_line, ..
            }) => {
                assert_eq!(stored, crate::broker::release_line::StoredLine::NoSchema);
                assert_eq!(own_line, crate::broker::release_line::RELEASE_LINE);
            }
            other => panic!("expected RELEASE_LINE_NOT_YET_ADVANCED, got {other:?}"),
        }
        assert_eq!(tables, 0);
    }

    /// A failed install is not kept: a handle that the stored release line
    /// refused runs the step again at its next call, and installs once the
    /// line admits this build.
    #[tokio::test]
    async fn a_failed_install_is_not_kept_and_the_next_call_runs_the_step_again() {
        use crate::broker::release_line::RELEASE_LINE;
        use crate::test_support::sql;

        let pool = crate::test_support::migrated_pool().await;
        let own = RELEASE_LINE.as_sql();
        let settle_at = |value: i32| {
            sql::query("UPDATE horsies_release_line SET settled_line = $1")
                .bind(value)
                .execute(&pool)
        };
        let handle = CoreConnection::new(
            installing_manifest_on(pool.url()),
            PoolProfile::Producer,
            ClientFamily::Rust,
        );

        let _newer = settle_at(own + 1).await.expect("settle the line above");
        let refused = handle.install_schema().await;
        let _own = settle_at(own).await.expect("settle this build's line");
        let installed = handle.install_schema().await;
        let _closed = handle.close().await;

        assert!(
            matches!(
                refused,
                Err(DatabaseOperationError::ReleaseLineNewer { .. })
            ),
            "{refused:?}"
        );
        match installed {
            Ok(answer) => assert_eq!(
                answer,
                SchemaInstall::Installed {
                    version: expected_schema_version(),
                }
            ),
            Err(error) => panic!("the call after the line admits this build: {error}"),
        }
    }

    /// An installing handle on a horsies schema from before the release line
    /// (the migration bookkeeping table and no line table) is not yet
    /// advanced: only `horsies upgrade` installs into it, and the call
    /// writes nothing.
    #[tokio::test]
    async fn an_install_on_a_schema_before_the_release_line_is_not_yet_advanced() {
        let database = TestDatabase::create_empty().await;
        database
            .client()
            .batch_execute(
                "CREATE TABLE horsies_migrations \
                 (version bigint PRIMARY KEY, success boolean NOT NULL);
                 INSERT INTO horsies_migrations VALUES (1000, true);",
            )
            .await
            .expect("a bookkeeping table of a chain before the release line");
        let answered = install_once(database.url(), "MIGRATE_AND_VALIDATE").await;
        let written: (i64, i64) = {
            let row = database
                .client()
                .query_one(
                    "SELECT (SELECT count(*) FROM horsies_migrations), \
                     (SELECT count(*) FROM pg_tables WHERE tablename LIKE 'horsies\\_%')",
                    &[],
                )
                .await
                .expect("count the bookkeeping rows and the horsies tables");
            (row.get(0), row.get(1))
        };
        database.drop().await;

        match answered {
            Err(DatabaseOperationError::ReleaseLineNotYetAdvanced {
                stored, own_line, ..
            }) => {
                assert_eq!(
                    stored,
                    crate::broker::release_line::StoredLine::SchemaBeforeLine
                );
                assert_eq!(own_line, crate::broker::release_line::RELEASE_LINE);
            }
            other => panic!("expected RELEASE_LINE_NOT_YET_ADVANCED, got {other:?}"),
        }
        assert_eq!(written, (1, 1));
    }

    /// The install call of an installing handle that the stored release
    /// line refuses is the class of the refusal: an older stored line is not
    /// yet advanced, a newer one is newer, and an advance away from this
    /// build's line that migrates supersedes it.
    #[tokio::test]
    async fn an_install_that_the_release_line_refuses_is_the_class_of_the_refusal() {
        use crate::broker::release_line::{LineStage, ReleaseLine, StoredLine, RELEASE_LINE};
        use crate::test_support::sql;

        let pool = crate::test_support::migrated_pool().await;
        let own = RELEASE_LINE.as_sql();
        let line = |value: i32| ReleaseLine::from_stored(value).expect("a release line");
        let settle_at = |value: i32| {
            sql::query("UPDATE horsies_release_line SET settled_line = $1")
                .bind(value)
                .execute(&pool)
        };

        let _older = settle_at(own - 1).await.expect("settle the line below");
        let older = install_once(pool.url(), "MIGRATE_AND_VALIDATE").await;
        let _newer = settle_at(own + 1).await.expect("settle the line above");
        let newer = install_once(pool.url(), "MIGRATE_AND_VALIDATE").await;
        let _own = settle_at(own).await.expect("settle this build's line");
        crate::test_support::begin_advance_past_this_build(&pool).await;
        let superseded = install_once(pool.url(), "MIGRATE_AND_VALIDATE").await;

        match older {
            Err(DatabaseOperationError::ReleaseLineNotYetAdvanced {
                stored, own_line, ..
            }) => {
                assert_eq!(
                    stored,
                    StoredLine::Stage(LineStage::Settled {
                        line: line(own - 1)
                    })
                );
                assert_eq!(own_line, RELEASE_LINE);
            }
            other => panic!("expected RELEASE_LINE_NOT_YET_ADVANCED, got {other:?}"),
        }
        match newer {
            Err(DatabaseOperationError::ReleaseLineNewer {
                stored, own_line, ..
            }) => {
                assert_eq!(
                    stored,
                    StoredLine::Stage(LineStage::Settled {
                        line: line(own + 1)
                    })
                );
                assert_eq!(own_line, RELEASE_LINE);
            }
            other => panic!("expected RELEASE_LINE_NEWER, got {other:?}"),
        }
        match superseded {
            Err(DatabaseOperationError::ReleaseLineSuperseded {
                own_line, to_line, ..
            }) => {
                assert_eq!(own_line, RELEASE_LINE);
                assert_eq!(to_line, line(own + 1));
            }
            other => panic!("expected RELEASE_LINE_SUPERSEDED, got {other:?}"),
        }
    }

    /// The first install of a handle on an empty database records the family
    /// that its client gave: `PYTHON` for the Python bridge's handle, `RUST`
    /// for the Rust client's.
    #[tokio::test]
    async fn the_first_install_of_a_handle_records_the_family_of_its_client() {
        for family in [ClientFamily::Python, ClientFamily::Rust] {
            let database = TestDatabase::create_empty().await;
            let handle = CoreConnection::new(
                installing_manifest_on(database.url()),
                PoolProfile::Producer,
                family,
            );
            let broker = match handle.initialized_broker().await {
                Ok(broker) => broker,
                Err(error) => panic!("the first install on an empty database: {error}"),
            };
            assert_eq!(broker.client_family(), family);
            let recorded: String = database
                .client()
                .query_one("SELECT family FROM horsies_client_family", &[])
                .await
                .expect("the install wrote one family row")
                .get(0);
            assert_eq!(recorded, family.as_str());
            drop(broker);
            assert_eq!(handle.close().await, HandleClose::Closed);
            database.drop().await;
        }
    }
}
