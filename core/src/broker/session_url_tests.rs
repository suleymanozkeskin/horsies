//! The split of the main URL and the session URL against PostgreSQL, on the
//! connect path ([`crate::broker::connect::connect_process`]): the line
//! check and the schema install run on the session URL, the worker session
//! check LISTENs through the session URL and NOTIFYs through the main URL,
//! and the installation id is read through the main URL.
//!
//! The two URLs name two databases, or one database under two application
//! names, so each URL's use shows in the server's state. A NOTIFY reaches
//! only a LISTEN on its own database.

use std::time::Duration;

use uuid::Uuid;

use crate::broker::connect::{connect_process, ConnectingProcess, ProcessConnectError};
use crate::broker::PoolProfile;
use crate::broker::SessionCheckFailure;
use crate::client::ConnectInputs;
use crate::core::config::PostgresConfig;
use crate::db::LoopWork;
use crate::test_support::TestDatabase;
use crate::ClientFamily;

/// The loops of a worker parent, as the worker builder passes them.
const WORKER_LOOPS: LoopWork = LoopWork::WorkerParent {
    beat_interval: Duration::from_secs(5),
};

/// `url` with `application_name` added to its parameters.
fn with_application_name(url: &str, application_name: &str) -> String {
    let separator = if url.contains('?') { '&' } else { '?' };
    format!("{url}{separator}application_name={application_name}")
}

/// A PgBouncer transaction mode config (the main URL behind the pooler, the
/// session URL direct) with small pools: four connections, two of them kept
/// for the reserved work of a worker profile pool, parsed for that profile.
fn split_config(database_url: String, session_url: String) -> ConnectInputs {
    let mut config = PostgresConfig::from_pgbouncer_urls(database_url, session_url);
    config.pool_size = 4;
    config.max_overflow = 0;
    ConnectInputs::parse_config(config, PoolProfile::Worker).expect("the split settings are parsed")
}

/// Whether the database of `database` holds the migration bookkeeping table.
async fn holds_the_bookkeeping(database: &TestDatabase) -> bool {
    database
        .client()
        .query_one(
            "SELECT to_regclass('horsies.horsies_migrations') IS NOT NULL",
            &[],
        )
        .await
        .expect("read the catalog")
        .get(0)
}

/// The backends whose application name is `application_name`.
async fn backends_named(database: &TestDatabase, application_name: &str) -> i64 {
    database
        .client()
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1",
            &[&application_name],
        )
        .await
        .expect("count the backends")
        .get(0)
}

/// The worker connect LISTENs through the session URL and NOTIFYs through
/// the main URL. With the session URL on another database the NOTIFY never
/// reaches the LISTEN, so the connect fails at the session check as
/// `NotCapable`, which is not retryable. A listener on the main URL would
/// have received it.
#[tokio::test]
async fn a_session_url_on_another_database_fails_the_session_check_as_not_retryable() {
    let main = TestDatabase::create().await;
    let session = TestDatabase::create_empty().await;

    let refused = connect_process(
        &split_config(main.url().to_owned(), session.url().to_owned()),
        ClientFamily::Rust,
        ConnectingProcess::Worker {
            loops: WORKER_LOOPS,
        },
    )
    .await
    .err()
    .expect("the NOTIFY on the main URL cannot reach the session URL's LISTEN");

    assert!(
        matches!(
            &refused,
            ProcessConnectError::SessionCheck(SessionCheckFailure::NotCapable { .. })
        ),
        "{refused:?}"
    );
    assert!(!refused.is_retryable(), "{refused}");
    main.drop().await;
    session.drop().await;
}

/// With both URLs on one database, the worker connect passes the session
/// check, and each URL has a connection of its own.
#[tokio::test]
async fn a_split_session_url_passes_the_session_check_on_its_own_connection() {
    let database = TestDatabase::create().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let main_name = format!("split_main_{suffix}");
    let session_name = format!("split_session_{suffix}");

    let connection = connect_process(
        &split_config(
            with_application_name(database.url(), &main_name),
            with_application_name(database.url(), &session_name),
        ),
        ClientFamily::Rust,
        ConnectingProcess::Worker {
            loops: WORKER_LOOPS,
        },
    )
    .await
    .expect("the NOTIFY on the main URL reaches the session URL's LISTEN");

    assert!(backends_named(&database, &main_name).await >= 1);
    assert!(backends_named(&database, &session_name).await >= 1);
    let _closed = connection.close().await;
    database.drop().await;
}

/// The install runs through the session URL. With the two URLs on two empty
/// databases, the session URL's database is installed and the main URL's
/// database stays empty, so the installation id read through the main URL
/// finds no installation table and refuses the connect, not retryable.
#[tokio::test]
async fn a_split_config_installs_the_schema_through_the_session_url() {
    let main = TestDatabase::create_empty().await;
    let session = TestDatabase::create_empty().await;

    let refused = connect_process(
        &split_config(main.url().to_owned(), session.url().to_owned()),
        ClientFamily::Rust,
        ConnectingProcess::Worker {
            loops: WORKER_LOOPS,
        },
    )
    .await
    .err()
    .expect("the main URL's database holds no installation");

    assert!(
        matches!(refused, ProcessConnectError::NoInstallationTable),
        "{refused:?}"
    );
    assert!(!refused.is_retryable());
    assert!(holds_the_bookkeeping(&session).await);
    assert!(!holds_the_bookkeeping(&main).await);
    main.drop().await;
    session.drop().await;
}

/// A session URL that nothing listens on refuses the connect. The install
/// runs on the session URL, so the refusal is the install's: its statement
/// was not sent, and the refusal may clear.
#[tokio::test]
async fn an_unreachable_session_url_refuses_the_connect_and_the_refusal_may_clear() {
    const UNREACHABLE_URL: &str = "postgresql://postgres@127.0.0.1:1/horsies";
    let main = TestDatabase::create_empty().await;

    let refused = connect_process(
        &split_config(main.url().to_owned(), UNREACHABLE_URL.to_owned()),
        ClientFamily::Rust,
        ConnectingProcess::Worker {
            loops: WORKER_LOOPS,
        },
    )
    .await
    .err()
    .expect("nothing listens on the session URL's port");

    assert!(
        matches!(&refused, ProcessConnectError::SchemaInstall(_)),
        "{refused:?}"
    );
    assert!(refused.is_retryable(), "{refused}");
    assert!(
        !holds_the_bookkeeping(&main).await,
        "nothing was installed through the main URL"
    );
    main.drop().await;
}
