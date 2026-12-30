//! Tests of the install of the outbox table on a separate app database: one
//! install, a second one, and two installs at one time.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use tokio_postgres::Client;

use super::{
    install_app_outbox, outbox_table_name, AppOutbox, OutboxInstallState, LOCK_OUTBOX_INSTALL,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::test_support::{connect, TestDatabase};
use perennial_core_db::db::CorePool;
use perennial_core_model::core::config::app_databases::AppDatabaseName;

/// The longest wait until the second install waits for the first one.
const BLOCKED_WAIT_LIMIT: Duration = Duration::from_secs(10);

/// The pause between two looks at the blocked sessions.
const BLOCKED_POLL: Duration = Duration::from_millis(10);

/// A Perennial database, an app database with no outbox, and a pool on each.
struct AppWithNoOutbox {
    perennial: TestDatabase,
    app: TestDatabase,
    perennial_pool: CorePool,
    app_pool: CorePool,
    outbox: AppOutbox,
}

impl AppWithNoOutbox {
    async fn new() -> Self {
        let perennial = crate::test_support::installed_database().await;
        let app = TestDatabase::create_empty().await;
        Self {
            perennial_pool: session_core_pool_for_test_url(perennial.url(), 1),
            app_pool: session_core_pool_for_test_url(app.url(), 1),
            outbox: AppOutbox::in_public_schema_without_notice(
                AppDatabaseName::parse("orders").expect("a name"),
            ),
            perennial,
            app,
        }
    }

    /// The state that an install answers, or the text of its error.
    async fn install(&self) -> Result<OutboxInstallState, String> {
        install_app_outbox(
            &self.perennial_pool,
            &self.app_pool,
            &self.outbox,
            StatementLog::Off,
        )
        .await
        .map_err(|error| error.to_string())
    }

    async fn drop(self) {
        self.perennial_pool.close();
        self.app_pool.close();
        self.app.drop().await;
        self.perennial.drop().await;
    }
}

/// Waits until a session of the database of `observer` waits for a lock of the
/// session `holder`.
async fn wait_until_blocked_by(observer: &Client, holder: i32) {
    let started = Instant::now();
    loop {
        let blocked: i64 = observer
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid))",
                &[&holder],
            )
            .await
            .expect("read the blocked sessions")
            .get(0);
        if blocked > 0 {
            return;
        }
        assert!(
            started.elapsed() < BLOCKED_WAIT_LIMIT,
            "no session waited for the session {holder} within {BLOCKED_WAIT_LIMIT:?}"
        );
        tokio::time::sleep(BLOCKED_POLL).await;
    }
}

#[tokio::test]
async fn an_install_creates_the_outbox_and_a_second_one_finds_it_current() {
    let fixture = AppWithNoOutbox::new().await;

    let first = fixture.install().await;
    let second = fixture.install().await;

    assert_eq!(first, Ok(OutboxInstallState::Installed));
    assert_eq!(second, Ok(OutboxInstallState::AlreadyCurrent));
    fixture.drop().await;
}

/// Two processes of an app install the outbox when they start. The first one
/// has run its statements and has not committed when the second one looks for
/// the table.
#[tokio::test]
async fn an_install_beside_an_open_install_waits_for_its_commit_and_finds_the_outbox_current() {
    let fixture = AppWithNoOutbox::new().await;
    let open_install = fixture.app.client();
    open_install
        .batch_execute("BEGIN")
        .await
        .expect("begin the first install");
    let _locked = open_install
        .query_one(
            LOCK_OUTBOX_INSTALL.sql(),
            &[&outbox_table_name(&fixture.outbox)],
        )
        .await
        .expect("lock the first install");
    open_install
        .batch_execute(&fixture.outbox.install_sql())
        .await
        .expect("create the outbox");
    let holder: i32 = open_install
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("read the session of the first install")
        .get(0);
    let observer = connect(fixture.app.url()).await;
    let commit_when_blocked = async {
        wait_until_blocked_by(&observer, holder).await;
        open_install
            .batch_execute("COMMIT")
            .await
            .expect("commit the first install");
    };

    let (second, ()) = tokio::join!(fixture.install(), commit_when_blocked);

    assert_eq!(second, Ok(OutboxInstallState::AlreadyCurrent));
    fixture.drop().await;
}
