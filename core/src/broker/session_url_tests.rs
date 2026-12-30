//! The split of the main URL and the session URL against PostgreSQL, on the
//! connect path ([`crate::broker::connect::connect_process`]): the worker
//! session check LISTENs through the session URL and NOTIFYs through the main
//! URL, then the line check and the schema install run on the session URL,
//! and the installation id is read through the main URL.
//!
//! The two URLs name two databases, or one database under two application
//! names, so each URL's use shows in the server's state. A NOTIFY reaches
//! only a LISTEN on its own database.

use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::broker::connect::{connect_process, ConnectingProcess, ProcessConnectError};
use crate::broker::connect_inputs::ConnectInputs;
use crate::broker::process_listener::SESSION_CAPABILITY_TIMEOUT;
use crate::broker::PoolProfile;
use crate::broker::SessionCheckFailure;
use crate::test_support::TestDatabase;
use perennial_core_db::db::LoopWork;
use perennial_core_db::db_test_support::silent_server::LostHost;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::config::PostgresConfig;

/// The loops of a worker parent, as the worker builder passes them.
const WORKER_LOOPS: LoopWork = LoopWork::WorkerParent {
    beat_interval: Duration::from_secs(5),
};

/// The longest wait for the server to end the session of a listener that closed. A session
/// ends within milliseconds on an idle local server; the bound also covers a loaded one.
const LISTENER_CLOSE_BOUND: Duration = Duration::from_secs(10);

/// `url` with `application_name` added to its parameters.
fn with_application_name(url: &str, application_name: &str) -> String {
    let separator = if url.contains('?') { '&' } else { '?' };
    format!("{url}{separator}application_name={application_name}")
}

/// A PgBouncer transaction mode config (the main URL behind the pooler, the
/// session URL direct) with small pools: four connections, two of them kept
/// for the reserved work of a worker profile pool, parsed for that profile.
fn split_config(database_url: String, session_url: String) -> ConnectInputs {
    split_config_of(database_url, session_url, PoolProfile::Worker)
}

/// As [`split_config`], parsed for `profile`.
fn split_config_of(
    database_url: String,
    session_url: String,
    profile: PoolProfile,
) -> ConnectInputs {
    let mut config = PostgresConfig::from_pgbouncer_urls(database_url, session_url);
    config.pool_size = 4;
    config.max_overflow = 0;
    ConnectInputs::parse_config(config, profile).expect("the split settings are parsed")
}

/// Whether the database of `database` holds the migration bookkeeping table.
async fn holds_the_bookkeeping(database: &TestDatabase) -> bool {
    database
        .client()
        .query_one(
            "SELECT to_regclass('perennial.perennial_migrations') IS NOT NULL",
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
/// have received it. The check comes before the install, so the other
/// database gets no schema.
#[tokio::test]
async fn a_session_url_on_another_database_fails_the_session_check_as_not_retryable() {
    let main = crate::test_support::installed_database().await;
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
    let schema: Option<String> = session
        .client()
        .query_one("SELECT to_regnamespace('perennial')::text", &[])
        .await
        .expect("read the schemas of the other database")
        .get(0);
    assert_eq!(
        schema, None,
        "the refused start installed into another database"
    );
    main.drop().await;
    session.drop().await;
}

/// An app with no worker makes the same check at its connect: a session URL on another
/// database is refused with the same cause.
#[tokio::test]
async fn an_app_with_a_session_url_on_another_database_is_refused_as_a_worker_is() {
    let main = crate::test_support::installed_database().await;
    let session = TestDatabase::create_empty().await;

    let refused = connect_process(
        &split_config_of(
            main.url().to_owned(),
            session.url().to_owned(),
            PoolProfile::Producer,
        ),
        ClientFamily::Rust,
        ConnectingProcess::App,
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

/// An app goes on when its session URL proves nothing: nobody listens on the port, or a
/// server takes the connection and never answers. The app holds no listener after it.
#[tokio::test]
async fn an_app_connects_when_its_session_url_cannot_be_checked() {
    let main = crate::test_support::installed_database().await;
    // The system accepts connections for this socket, and no program answers them.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a free port");
    let silent_port = silent.local_addr().expect("the bound address").port();

    for session_url in [
        "postgresql://postgres@127.0.0.1:1/perennial".to_owned(),
        format!("postgresql://postgres@127.0.0.1:{silent_port}/perennial?connect_timeout=60"),
    ] {
        let connection = connect_process(
            &split_config_of(
                main.url().to_owned(),
                session_url.clone(),
                PoolProfile::Producer,
            ),
            ClientFamily::Rust,
            ConnectingProcess::App,
        )
        .await
        .unwrap_or_else(|refused| panic!("{session_url} refused the app: {refused}"));

        assert!(!connection.listener().is_started(), "{session_url}");
        let _closed = connection.close().await;
    }
    main.drop().await;
}

/// The check of an app runs on a listener of its own, which closes after it: an app that
/// only sends holds no connection on its session URL.
#[tokio::test]
async fn an_app_holds_no_listening_connection_after_its_session_check() {
    let database = crate::test_support::installed_database().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let main_name = format!("app_main_{suffix}");
    let session_name = format!("app_session_{suffix}");

    let connection = connect_process(
        &split_config_of(
            with_application_name(database.url(), &main_name),
            with_application_name(database.url(), &session_name),
            PoolProfile::Producer,
        ),
        ClientFamily::Rust,
        ConnectingProcess::App,
    )
    .await
    .expect("the NOTIFY on the main URL reaches the session URL's LISTEN");

    assert!(!connection.listener().is_started());
    assert!(backends_named(&database, &main_name).await >= 1);
    let closed_by = Instant::now() + LISTENER_CLOSE_BOUND;
    while backends_named(&database, &session_name).await > 0 {
        assert!(
            Instant::now() < closed_by,
            "the listener of the check is open {LISTENER_CLOSE_BOUND:?} after the connect"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _closed = connection.close().await;
    database.drop().await;
}

/// With both URLs on one database, the worker connect passes the session
/// check, and each URL has a connection of its own.
#[tokio::test]
async fn a_split_session_url_passes_the_session_check_on_its_own_connection() {
    let database = crate::test_support::installed_database().await;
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

/// The install runs through the session URL, not through the main URL. The two URLs name
/// one empty database under two application names, and an event trigger records the
/// application name of each session that makes a table.
#[tokio::test]
async fn a_split_config_installs_the_schema_through_the_session_url() {
    let database = TestDatabase::create_empty().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let main_name = format!("install_main_{suffix}");
    let session_name = format!("install_session_{suffix}");
    let client = database.client();
    client
        .batch_execute(
            "CREATE TABLE public.table_makers (application_name text NOT NULL);
             CREATE FUNCTION public.record_table_maker() RETURNS event_trigger
                 LANGUAGE plpgsql AS $$
             BEGIN
                 INSERT INTO public.table_makers VALUES (current_setting('application_name'));
             END $$;
             CREATE EVENT TRIGGER record_table_maker ON ddl_command_end
                 WHEN TAG IN ('CREATE TABLE')
                 EXECUTE FUNCTION public.record_table_maker();",
        )
        .await
        .expect("record the sessions that make tables");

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
    .expect("the worker installs the schema");

    assert!(holds_the_bookkeeping(&database).await);
    let makers: Vec<String> = client
        .query(
            "SELECT DISTINCT application_name FROM public.table_makers",
            &[],
        )
        .await
        .expect("read the sessions that made tables")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(makers, [session_name]);
    let _closed = connection.close().await;
    database.drop().await;
}

/// A session URL that nothing listens on refuses the connect at the session
/// check: its LISTEN found no server. Nothing is installed, and the refusal
/// may clear.
#[tokio::test]
async fn an_unreachable_session_url_refuses_the_connect_and_the_refusal_may_clear() {
    const UNREACHABLE_URL: &str = "postgresql://postgres@127.0.0.1:1/perennial";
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
        matches!(
            &refused,
            ProcessConnectError::SessionCheck(SessionCheckFailure::Subscribe(_))
        ),
        "{refused:?}"
    );
    assert!(refused.is_retryable(), "{refused}");
    assert!(
        !holds_the_bookkeeping(&main).await,
        "nothing was installed through the main URL"
    );
    main.drop().await;
}

/// The time that each host of a URL has to connect, in seconds: longer than
/// [`SESSION_CAPABILITY_TIMEOUT`], so a check that gives the whole connect only that
/// time never reaches the second host.
const CONNECT_TIMEOUT_SECONDS: u32 = 3;

/// The process `process` connects through a URL whose first host is lost without a
/// word: its session check waits for that host and goes on to the second one.
async fn assert_connects_past_a_lost_first_host(profile: PoolProfile, process: ConnectingProcess) {
    assert!(Duration::from_secs(u64::from(CONNECT_TIMEOUT_SECONDS)) > SESSION_CAPABILITY_TIMEOUT);
    let database = crate::test_support::installed_database().await;
    let lost = LostHost::start().await;
    let mut config = PostgresConfig::from_database_url(
        lost.before_the_host_of(database.url(), CONNECT_TIMEOUT_SECONDS),
    );
    config.pool_size = 4;
    config.max_overflow = 0;
    let inputs = ConnectInputs::parse_config(config, profile).expect("two hosts are parsed");

    let connected = connect_process(&inputs, ClientFamily::Rust, process)
        .await
        .expect("the second host answers");

    let _closed = connected.close().await;
    database.drop().await;
}

#[tokio::test]
async fn a_worker_connects_past_a_lost_first_host() {
    let worker = ConnectingProcess::Worker {
        loops: WORKER_LOOPS,
    };
    assert_connects_past_a_lost_first_host(PoolProfile::Worker, worker).await;
}

#[tokio::test]
async fn an_app_connects_past_a_lost_first_host() {
    assert_connects_past_a_lost_first_host(PoolProfile::Producer, ConnectingProcess::App).await;
}
