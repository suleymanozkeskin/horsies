//! PgBouncer contracts of the connect path
//! ([`crate::broker::connect::connect_process`]), against the fixture of
//! `clients/python/tests/fixtures/pgbouncer/` (PostgreSQL direct, and
//! PgBouncer in transaction, session and statement mode, each pool with
//! `max_prepared_statements = 0`).
//!
//! The tests are ignored unless the feature `pgbouncer-fixture-tests` is on.
//! Run them with the fixture up (the `rust-pgbouncer` job of
//! `.github/workflows/tests-full.yml` does):
//!
//! ```text
//! docker compose -f clients/python/tests/fixtures/pgbouncer/compose.yaml up -d --wait
//! cargo test -p perennial-core --features pgbouncer-fixture-tests --lib pgbouncer_contract_tests
//! ```
//!
//! The URLs come from the same variables as Python's
//! `clients/python/tests/pgbouncer_utils.py` (`PERENNIAL_TEST_DATABASE_URL`,
//! `PERENNIAL_TEST_DATABASE_URL_TRANSACTION`, `PERENNIAL_TEST_DATABASE_URL_SESSION`,
//! `PERENNIAL_TEST_DATABASE_URL_STATEMENT`), with no local fallback.
//! Each test creates a database of its own through the direct URL, named
//! like every core test database (`<prefix>rs_<32 hex>`,
//! `src/test_support/database.rs`); every PgBouncer pool routes any database
//! name to the server.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use crate::broker::connect::{
    check_worker_session, connect_process, ConnectingProcess, ProcessConnectError,
    ProcessConnection,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode, SEND_DOORBELL_PAYLOAD,
};
use crate::broker::partition_maintenance::ensure_partition_coverage;
use crate::broker::pools::{CoreHandle, PoolProfile};
use crate::broker::process_listener::{ProcessListener, SessionCheckFailure};
use crate::broker::registries::{
    register_worker, ClusterSettingsDeclaration, ExecutionMode, QueueDeclaration,
    RegistrationRequest, RetentionClassDeclaration, RetentionFamily, RetentionKind,
    TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement, WorkerIdentity, TEST_CLAIM_LEASE,
    TEST_DEATH_SPAN, TEST_SETTLE_SPAN,
};
use crate::broker::round_trip_ceilings::{RING_DOORBELL_STATEMENT, SEND_ONE_ITEM_STATEMENT};
use crate::broker::send_in_one_statement::{
    send_in_one_statement, OneStatementRequest, OneStatementSend, StatementForm,
};
use crate::core::config::PostgresConfig;
use crate::core::history::commands::CoverageOptions;
use crate::core::history::enqueue::{
    prepare_task_send, prepare_task_send_batch, PrepareSendConfig, TaskSendBatch, TaskSendItem,
};
use crate::db::{
    parse_connection_url, CheckoutClass, ConnectPlan, ConnectPurpose, ConnectionAge,
    ConnectionEnvironment, CorePool, IdlePing, IsolationLevel, LoopWork, ParameterType, PoolPlan,
    PoolRole, PoolSizing, PooledConnection, Reserve, StatementProtocol, TypedStatement,
    WorkDeadline, DEFAULT_SOCKET_SETTINGS,
};
use crate::test_support::owed_notices::send_every_owed_notice;
use crate::test_support::route_doorbells::RouteDoorbells;
use crate::test_support::sql::{self, TestConnection, TestPool, TestPoolOptions};
use crate::test_support::wire_recorder::{WireMessage, WireRecorder};
use crate::test_support::{new_test_database_name, proxied_url, server_address};
use crate::ClientFamily;

/// Sends of the transaction-pool test: enough statements to meet a
/// prepared-statement collision if the main pool used named statements.
const REPEATED_SENDS: usize = 30;

/// Statements on one session connection that must all run on one backend.
const SESSION_STATEMENTS: usize = 8;

/// The advisory lock key of the session test (Python's key).
const SESSION_LOCK_KEY: i64 = 918_273_645;

/// The task that the probe registration declares and the probes send.
const PROBE_TASK: &str = "pgbouncer_probe_task";

/// The loops of a worker parent, as the worker builder passes them.
const WORKER_LOOPS: LoopWork = LoopWork::WorkerParent {
    beat_interval: Duration::from_secs(5),
};

/// The backend of a core connection.
static BACKEND_PID: TypedStatement =
    TypedStatement::new("test_backend_pid", "SELECT pg_backend_pid()", &[]);

/// A session advisory lock on its key.
static SESSION_LOCK: TypedStatement = TypedStatement::new(
    "test_session_lock",
    "SELECT pg_advisory_lock($1)",
    &[ParameterType::Int8],
);

/// The release of the session advisory lock on its key.
static SESSION_UNLOCK: TypedStatement = TypedStatement::new(
    "test_session_unlock",
    "SELECT pg_advisory_unlock($1)",
    &[ParameterType::Int8],
);

/// The backend pid of the core connection `session`.
async fn backend_pid(session: &mut PooledConnection) -> i32 {
    let rows = session
        .query(
            &BACKEND_PID.bind().finish(),
            crate::test_support::test_deadline(),
        )
        .await
        .expect("read the backend");
    rows.first().expect("one row").get(0)
}

/// The URLs of one test database through each endpoint of the fixture.
struct PgbouncerUrls {
    database_name: String,
    admin: String,
    direct: String,
    transaction: String,
    session: String,
    statement: String,
}

const DIRECT_URL_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_URL";
const TRANSACTION_URL_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_URL_TRANSACTION";
const SESSION_URL_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_URL_SESSION";
const STATEMENT_URL_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_URL_STATEMENT";

/// Resolves a required PgBouncer endpoint URL from `lookup`. Never falls back
/// to `PERENNIAL_TEST_DATABASE_URL_DIRECT`, `DATABASE_URL`, `DB_PASSWORD`, or
/// `localhost`. A driver suffix in the scheme (`postgresql+psycopg://`) is
/// removed: the core takes `postgresql://` only.
fn resolve_required_url(
    variable: &str,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<String, String> {
    match lookup(variable) {
        Some(url) if !url.trim().is_empty() => {
            Ok(url.replacen("postgresql+psycopg://", "postgresql://", 1))
        }
        Some(_) | None => Err(format!(
            "{variable} is not set: set {variable} to the PgBouncer fixture endpoint URL; \
             the tests never fall back to PERENNIAL_TEST_DATABASE_URL_DIRECT, DATABASE_URL, \
             DB_PASSWORD, or localhost"
        )),
    }
}

/// The template URL of one endpoint from the environment. Panics when unset or
/// empty.
fn required_url(variable: &str) -> String {
    resolve_required_url(variable, |name| std::env::var(name).ok())
        .unwrap_or_else(|message| panic!("{message}"))
}

/// The same URL with another database name; the query is kept.
fn with_database(url: &str, database: &str) -> String {
    let (scheme, rest) = url.split_once("://").expect("the URL has a scheme");
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, remainder) = rest.split_at(authority_end);
    match remainder.split_once('?') {
        Some((_, query)) => format!("{scheme}://{authority}/{database}?{query}"),
        None => format!("{scheme}://{authority}/{database}"),
    }
}

/// The URL with one more query parameter.
fn with_query_parameter(url: &str, parameter: &str) -> String {
    let separator = if url.contains('?') { '&' } else { '?' };
    format!("{url}{separator}{parameter}")
}

impl PgbouncerUrls {
    async fn create() -> Self {
        let direct = required_url(DIRECT_URL_VARIABLE);
        let transaction = required_url(TRANSACTION_URL_VARIABLE);
        let session = required_url(SESSION_URL_VARIABLE);
        let statement = required_url(STATEMENT_URL_VARIABLE);
        let database_name = new_test_database_name();
        let admin = with_database(&direct, "postgres");
        let mut connection = TestConnection::connect(&admin)
            .await
            .expect("connect to the admin database");
        sql::query(&format!("CREATE DATABASE \"{database_name}\""))
            .execute(&mut connection)
            .await
            .expect("create the test database");
        connection.close().await;
        Self {
            admin,
            direct: with_database(&direct, &database_name),
            transaction: with_database(&transaction, &database_name),
            session: with_database(&session, &database_name),
            statement: with_database(&statement, &database_name),
            database_name,
        }
    }

    async fn drop(self) {
        let mut connection = TestConnection::connect(&self.admin)
            .await
            .expect("connect to the admin database");
        sql::query(&format!(
            "DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)",
            self.database_name
        ))
        .execute(&mut connection)
        .await
        .expect("drop the test database");
        connection.close().await;
    }
}

/// Python's pool settings of these tests, with the two connections of the
/// worker profile pool's reserve on top: four connections, no overflow.
fn sized(mut config: PostgresConfig) -> PostgresConfig {
    config.pool_size = 4;
    config.max_overflow = 0;
    config
}

/// The connect of a worker with `config`, as the worker builder calls it.
async fn connect_worker(config: &PostgresConfig) -> Result<ProcessConnection, ProcessConnectError> {
    let inputs = crate::client::ConnectInputs::parse_config(
        config.clone(),
        crate::broker::PoolProfile::Worker,
    )
    .expect("the settings of the contract test parse");
    connect_process(
        &inputs,
        ClientFamily::Rust,
        ConnectingProcess::Worker {
            loops: WORKER_LOOPS,
        },
    )
    .await
}

/// A registration of one queue, one task and one retention class (kept
/// forever): what a send of [`PROBE_TASK`] needs.
fn probe_registration() -> RegistrationRequest {
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: 1,
            hostname: "pgbouncer-contract".to_owned(),
            process_name: "pgbouncer-contract".to_owned(),
            capabilities: vec![1, 2, 3],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration: crate::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![forever_class()],
        error_codes: vec![],
        queues: vec![QueueDeclaration {
            name: "default".to_owned(),
            priority: 50,
            permit_limit: None,
            stripe_count: None,
        }],
        run_limits: vec![],
        tasks: vec![TaskDeclaration {
            name: PROBE_TASK.to_owned(),
            placement: TaskPlacement::Queued {
                queue_name: "default".to_owned(),
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
                retention: Some(RetentionKind::Forever),
            },
            options: TaskOptionsSpec::from_encoded(b"opts:pgbouncer_probe_task".to_vec()),
            published_value_names: vec![],
        }],
        workflows: vec![],
        workflow_versions: vec![],
        code_schedules: crate::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: 1_048_576,
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps: crate::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
        },
    }
}

fn forever_class() -> RetentionClassDeclaration {
    RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Forever,
    }
}

/// Registers [`probe_registration`] through `direct_url` and covers the
/// partitions on the session-work pool of `connection`, as the worker start
/// does. Returns the id of the retention class.
async fn register_and_cover(direct_url: &str, connection: &ProcessConnection) -> i16 {
    let mut client = crate::test_support::connect(direct_url).await;
    let ids = register_worker(&mut client, &probe_registration())
        .await
        .expect("register the probe task");
    let open = connection.core().pools().expect("the connect's pools");
    let _report = ensure_partition_coverage(
        open.pools().session_work(),
        StatementLog::Off,
        &CoverageOptions::default(),
    )
    .await
    .expect("cover the partitions");
    ids.retention_classes[&forever_class()]
}

/// One send of [`PROBE_TASK`] on the main pool of `connection`.
async fn send_probe(connection: &ProcessConnection, retention_class: i16) -> uuid::Uuid {
    let item = TaskSendItem::new(PROBE_TASK, retention_class, b"{}".to_vec());
    let prepared =
        prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare the send");
    let open = connection.core().pools().expect("the connect's pools");
    let answer = send_task(
        open.main(),
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("a send through the main pool");
    match answer.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("an unkeyed first send is sent, not {other:?}"),
    }
}

/// One send of [`PROBE_TASK`] with the statement for one item on the main pool of
/// `connection`.
async fn send_probe_with_one_statement(
    connection: &ProcessConnection,
    retention_class: i16,
) -> uuid::Uuid {
    let item = TaskSendItem::new(PROBE_TASK, retention_class, b"{}".to_vec());
    let batch = prepare_task_send_batch(
        &TaskSendBatch::new(vec![item]),
        &PrepareSendConfig::default(),
    )
    .expect("prepare the send");
    let request = OneStatementRequest {
        items: &batch.items,
        made_with: None,
        lineage: None,
        mode: SendMode::Fresh,
        form: StatementForm::ByCount,
    };
    let open = connection.core().pools().expect("the connect's pools");
    let drain = NoticeDrain::LeaveInOutbox;
    let answer = send_in_one_statement(open.main(), StatementLog::Off, drain, request)
        .await
        .expect("the statement answers through the main pool");
    let items = match answer {
        OneStatementSend::Sent(answer) => answer.items,
        OneStatementSend::NotWritten(why) => panic!("the statement writes a usual send: {why:?}"),
    };
    match items.as_slice() {
        [SendItemOutcome::Sent { task_run_id, .. }] => *task_run_id,
        other => panic!("one item is sent, got {other:?}"),
    }
}

async fn direct_pool(url: &str) -> TestPool {
    TestPoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect the direct pool")
}

/// Holds a session lock on a connection of the session-work pool of
/// `connection` across [`SESSION_STATEMENTS`] statements, which must all run
/// on one backend, then releases it.
async fn session_lock_holds_one_backend(connection: &ProcessConnection) {
    let open = connection.core().pools().expect("the connect's pools");
    let mut session = open
        .pools()
        .session_work()
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("check out a session connection");
    let backend = backend_pid(&mut session).await;
    let _locked = session
        .query(
            &SESSION_LOCK.bind().value(&SESSION_LOCK_KEY).finish(),
            crate::test_support::test_deadline(),
        )
        .await
        .expect("take the session lock");
    for _ in 0..SESSION_STATEMENTS {
        let current = backend_pid(&mut session).await;
        assert_eq!(current, backend, "the session connection changed backend");
    }
    let unlocked = session
        .query(
            &SESSION_UNLOCK.bind().value(&SESSION_LOCK_KEY).finish(),
            crate::test_support::test_deadline(),
        )
        .await
        .expect("release the session lock");
    let released: bool = unlocked.first().expect("the unlock returns one row").get(0);
    assert!(released, "the session lock was not held at the unlock");
}

/// Python `test_pgbouncer_contract.py::test_transaction_pool_uses_pooled_runtime_and_direct_session`
/// and `test_pgbouncer_prepared_statements.py::test_perennial_transaction_mode_disables_psycopg_prepared_statements`:
/// the worker connect with a transaction-pooled runtime URL and a direct
/// session URL installs the schema and passes the session check; a session
/// lock on the session pool keeps one backend; repeated sends go through a
/// pool that tracks no prepared statements.
#[tokio::test]
#[cfg_attr(
    not(feature = "pgbouncer-fixture-tests"),
    ignore = "needs the PgBouncer fixture of clients/python/tests/fixtures/pgbouncer and the feature pgbouncer-fixture-tests"
)]
async fn a_transaction_pool_with_a_direct_session_installs_checks_locks_and_sends() {
    let urls = PgbouncerUrls::create().await;
    let connection = connect_worker(&sized(PostgresConfig::from_pgbouncer_urls(
        urls.transaction.clone(),
        urls.direct.clone(),
    )))
    .await
    .expect("the worker connects: install, family, installation id, session check");
    session_lock_holds_one_backend(&connection).await;
    let retention_class = register_and_cover(&urls.direct, &connection).await;

    let mut task_run_ids = Vec::with_capacity(REPEATED_SENDS);
    for _ in 0..REPEATED_SENDS {
        task_run_ids.push(send_probe(&connection, retention_class).await);
    }

    let direct = direct_pool(&urls.direct).await;
    let stored: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = ANY($1::uuid[])",
    )
    .bind(&task_run_ids)
    .fetch_one(&direct)
    .await
    .expect("count the sent rows");
    assert_eq!(stored, REPEATED_SENDS as i64);
    direct.close().await;
    let _closed = connection.close().await;
    urls.drop().await;
}

/// A send of one item through the transaction pool is one statement, and no second
/// statement goes to PgBouncer with it: the count of the pool by statement name holds the
/// statement of the send once for each send, and no follower. Each of the sends is
/// written and owes the notice of its route in the outbox; a listener on the direct URL
/// hears no doorbell before a drain, and the doorbell of the route after it.
#[tokio::test]
#[cfg_attr(
    not(feature = "pgbouncer-fixture-tests"),
    ignore = "needs the PgBouncer fixture of clients/python/tests/fixtures/pgbouncer and the feature pgbouncer-fixture-tests"
)]
async fn a_send_of_one_item_through_the_transaction_pool_owes_its_notice() {
    let urls = PgbouncerUrls::create().await;
    let connection = connect_worker(&sized(PostgresConfig::from_pgbouncer_urls(
        urls.transaction.clone(),
        urls.direct.clone(),
    )))
    .await
    .expect("the worker connects through the transaction pool");
    let retention_class = register_and_cover(&urls.direct, &connection).await;
    // A send by the transaction: the pool then knows the retention class of the probe.
    let _knows_the_class = send_probe(&connection, retention_class).await;
    let direct = direct_pool(&urls.direct).await;
    let owed_doorbells = || async {
        let owed: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE payload = $1",
        )
        .bind(SEND_DOORBELL_PAYLOAD)
        .fetch_one(&direct)
        .await
        .expect("count the owed doorbells");
        owed
    };
    let owed_before = owed_doorbells().await;
    let mut doorbells = RouteDoorbells::listen(&urls.direct).await;
    let open = connection.core().pools().expect("the connect's pools");
    let sent_before = open.main().sent_by_name().so_far();

    let mut task_run_ids = Vec::with_capacity(REPEATED_SENDS);
    for _ in 0..REPEATED_SENDS {
        task_run_ids.push(send_probe_with_one_statement(&connection, retention_class).await);
    }

    let sent = open.main().sent_by_name().since(&sent_before);
    drop(open);
    assert_eq!(
        sent.get(SEND_ONE_ITEM_STATEMENT).copied(),
        Some(REPEATED_SENDS as u64),
        "each send is its one statement: {sent:?}"
    );
    assert_eq!(
        sent.get(RING_DOORBELL_STATEMENT),
        None,
        "no follower goes through the transaction pool: {sent:?}"
    );
    assert_eq!(doorbells.rung_with(SEND_DOORBELL_PAYLOAD).await, 0);
    assert_eq!(
        owed_doorbells().await - owed_before,
        REPEATED_SENDS as i64,
        "each send owes one row"
    );
    send_every_owed_notice(&direct).await;
    // One drain takes every owed row. The rows of one route are equal notices, and the
    // server gives one notice for the equal notices of one transaction.
    assert_eq!(doorbells.rung_with(SEND_DOORBELL_PAYLOAD).await, 1);
    let stored: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = ANY($1::uuid[])",
    )
    .bind(&task_run_ids)
    .fetch_one(&direct)
    .await
    .expect("count the sent rows");
    assert_eq!(stored, REPEATED_SENDS as i64);
    direct.close().await;
    let _closed = connection.close().await;
    urls.drop().await;
}

/// Python `test_pgbouncer_contract.py::test_transaction_pool_session_behavior_is_rejected`:
/// a session URL that reaches the transaction pool keeps no session, so
/// the worker session check of the connect path refuses it. The same URL is
/// refused again, so the refusal is not retryable.
#[tokio::test]
#[cfg_attr(
    not(feature = "pgbouncer-fixture-tests"),
    ignore = "needs the PgBouncer fixture of clients/python/tests/fixtures/pgbouncer and the feature pgbouncer-fixture-tests"
)]
async fn a_session_url_on_the_transaction_pool_fails_the_worker_session_check() {
    let urls = PgbouncerUrls::create().await;
    let session_url = with_query_parameter(
        &urls.transaction,
        "application_name=perennial_bad_session_probe",
    );
    let config = sized(PostgresConfig::from_pgbouncer_urls(
        urls.transaction.clone(),
        session_url.clone(),
    ));
    let core = CoreHandle::open(&config, PoolProfile::Worker, WORKER_LOOPS)
        .expect("the pools of the worker");
    let listener = ProcessListener::on_session_url(
        &session_url,
        config.socket_settings(),
        PoolProfile::Worker.connect_purpose(),
    );
    let open = core.pools().expect("the pools of the worker");

    let refused = check_worker_session(&open, &listener, StatementLog::Off)
        .await
        .expect_err("the transaction pool keeps no session");

    assert!(!refused.is_retryable(), "{refused}");
    drop(open);
    let _closed = core.close().await;
    urls.drop().await;
}

/// Python `test_pgbouncer_contract.py::test_session_pool_works_without_transaction_mode`:
/// the worker connect with a session-pooled URL and no transaction mode
/// installs the schema and passes the session check (its LISTEN receives
/// the NOTIFY), and a send goes through it.
#[tokio::test]
#[cfg_attr(
    not(feature = "pgbouncer-fixture-tests"),
    ignore = "needs the PgBouncer fixture of clients/python/tests/fixtures/pgbouncer and the feature pgbouncer-fixture-tests"
)]
async fn a_session_pooled_url_installs_delivers_a_notify_and_sends() {
    let urls = PgbouncerUrls::create().await;
    let connection = connect_worker(&sized(PostgresConfig::from_database_url(
        urls.session.clone(),
    )))
    .await
    .expect("the worker connects through the session pool");
    let retention_class = register_and_cover(&urls.direct, &connection).await;

    let task_run_id = send_probe(&connection, retention_class).await;

    let direct = direct_pool(&urls.direct).await;
    let stored: i64 =
        sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1")
            .bind(task_run_id)
            .fetch_one(&direct)
            .await
            .expect("count the sent row");
    assert_eq!(stored, 1);
    direct.close().await;
    let _closed = connection.close().await;
    urls.drop().await;
}

/// The bound of an idle transaction of the present transaction or session.
static IDLE_BOUND: TypedStatement = TypedStatement::new(
    "test_idle_bound",
    "SELECT current_setting('idle_in_transaction_session_timeout') AS bound",
    &[],
);

/// A pool of one connection through the transaction pooler at `url`.
fn transaction_pool(url: &str) -> CorePool {
    let environment = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(url, &environment).expect("the fixture URL parses");
    let connect = ConnectPlan::load(
        &settings,
        &environment,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("the connection plan loads");
    let plan = PoolPlan {
        role: PoolRole::Main,
        sizing: PoolSizing::new(1, Reserve::NoReserve).expect("a valid size"),
        checkout_wait: Duration::from_secs(30),
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        protocol: StatementProtocol::UnnamedOnly,
    };
    CorePool::new(plan, Arc::new(connect))
}

/// A `BEGIN` that sets the bound of an idle transaction goes to the pooler as one
/// message of the simple query protocol, and the pooler says once that it is ready. So
/// a transaction with one statement is three round trips: `begin`, the statement and
/// `commit`. The bound holds inside the transaction, and the server session that the
/// pooler gives to the next client has its own value again.
#[tokio::test]
#[cfg_attr(
    not(feature = "pgbouncer-fixture-tests"),
    ignore = "needs the PgBouncer fixture of clients/python/tests/fixtures/pgbouncer and the feature pgbouncer-fixture-tests"
)]
async fn a_begin_with_the_idle_bound_is_one_message_to_the_transaction_pool() {
    let urls = PgbouncerUrls::create().await;
    let recorder = WireRecorder::start(server_address(&urls.transaction).await).await;
    let pool = transaction_pool(&proxied_url(&urls.transaction, recorder.address()));
    let deadline = WorkDeadline::caller_work(Duration::from_secs(20));
    let read_bound = IDLE_BOUND.bind().finish();
    let bound_of =
        |rows: &[tokio_postgres::Row]| -> String { rows.first().expect("one row").get("bound") };
    let mut connection = pool
        .checkout(CheckoutClass::Batch)
        .await
        .expect("a checkout through the pooler");
    let sent_before = pool.sent_by_name().so_far();
    let _of_the_connect = recorder.take();

    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let begin = recorder.take();
    let inside = transaction
        .query(&read_bound, deadline)
        .await
        .expect("read the bound inside the transaction");
    let statement = recorder.take();
    transaction.commit(deadline).await.expect("commit");
    let commit = recorder.take();

    let [WireMessage::SimpleQuery(text), WireMessage::ReadyForQuery] = begin.as_slice() else {
        panic!("the begin is one message with one answer, not {begin:?}");
    };
    assert!(
        text.starts_with(
            "BEGIN ISOLATION LEVEL READ COMMITTED; \
             SET LOCAL idle_in_transaction_session_timeout = '"
        ),
        "{text}"
    );
    assert_eq!(statement, [WireMessage::Sync, WireMessage::ReadyForQuery]);
    assert_eq!(
        commit,
        [
            WireMessage::SimpleQuery("COMMIT".to_owned()),
            WireMessage::ReadyForQuery
        ]
    );
    assert_eq!(
        pool.sent_by_name().since(&sent_before),
        BTreeMap::from([("begin", 1), ("commit", 1), ("test_idle_bound", 1)])
    );
    assert_ne!(bound_of(&inside), "0", "the bound holds in the transaction");
    let after = connection
        .query(&read_bound, deadline)
        .await
        .expect("read the bound after the commit");
    assert_eq!(bound_of(&after), "0", "the value of the server");
    drop(connection);
    drop(pool);
    urls.drop().await;
}

/// Python `test_pgbouncer_contract.py::test_statement_pool_fails_loudly_for_runtime_transactions`,
/// with the decided flag: a statement-pooled runtime URL cannot keep a
/// transaction. The first statement of the worker connect on the main URL is
/// the NOTIFY of the session check. The statement-pooling check of the main
/// pool refuses it, not retryable, and nothing is installed.
#[tokio::test]
#[cfg_attr(
    not(feature = "pgbouncer-fixture-tests"),
    ignore = "needs the PgBouncer fixture of clients/python/tests/fixtures/pgbouncer and the feature pgbouncer-fixture-tests"
)]
async fn a_statement_pooled_runtime_url_fails_the_connect_as_not_retryable() {
    let urls = PgbouncerUrls::create().await;

    let refused = connect_worker(&sized(PostgresConfig::from_pgbouncer_urls(
        urls.statement.clone(),
        urls.direct.clone(),
    )))
    .await
    .err()
    .expect("a statement pool keeps no transaction");

    assert!(
        matches!(
            refused,
            ProcessConnectError::SessionCheck(SessionCheckFailure::Notify(_))
        ),
        "{refused:?}"
    );
    assert!(!refused.is_retryable(), "{refused}");
    urls.drop().await;
}

#[test]
fn pgbouncer_urls_require_explicit_variables_and_ignore_legacy_direct_name() {
    let only_legacy = |name: &str| match name {
        "PERENNIAL_TEST_DATABASE_URL_DIRECT" => {
            Some("postgresql://postgres:pw@localhost:15432/perennial".to_owned())
        }
        "PERENNIAL_STMT_PGBOUNCER_TRANSACTION_URL" => {
            Some("postgresql://postgres:pw@localhost:16432/perennial".to_owned())
        }
        "PERENNIAL_STMT_PGBOUNCER_STATEMENT_URL" => {
            Some("postgresql://postgres:pw@localhost:16434/perennial".to_owned())
        }
        "DATABASE_URL" => Some("postgresql://postgres:pw@localhost:5432/perennial".to_owned()),
        "DB_PASSWORD" => Some("testpassword".to_owned()),
        _ => None,
    };

    for variable in [
        DIRECT_URL_VARIABLE,
        TRANSACTION_URL_VARIABLE,
        SESSION_URL_VARIABLE,
        STATEMENT_URL_VARIABLE,
    ] {
        let Err(missing) = resolve_required_url(variable, only_legacy) else {
            panic!("legacy variables must not satisfy {variable}");
        };
        assert!(
            missing.contains(variable),
            "error should name {variable}: {missing}"
        );

        let blank = |name: &str| {
            if name == variable {
                Some("   ".to_owned())
            } else {
                only_legacy(name)
            }
        };
        let Err(empty) = resolve_required_url(variable, blank) else {
            panic!("blank {variable} must fail closed");
        };
        assert!(
            empty.contains(variable),
            "blank error should name {variable}: {empty}"
        );
    }

    let configured = |name: &str| match name {
        "PERENNIAL_TEST_DATABASE_URL" => {
            Some("postgresql+psycopg://postgres:pw@pg:15432/perennial".to_owned())
        }
        "PERENNIAL_TEST_DATABASE_URL_DIRECT" => {
            Some("postgresql://postgres:pw@legacy:15432/perennial".to_owned())
        }
        "PERENNIAL_TEST_DATABASE_URL_TRANSACTION" => {
            Some("postgresql://postgres:pw@pg:16432/perennial".to_owned())
        }
        "PERENNIAL_TEST_DATABASE_URL_SESSION" => {
            Some("postgresql://postgres:pw@pg:16433/perennial".to_owned())
        }
        "PERENNIAL_TEST_DATABASE_URL_STATEMENT" => {
            Some("postgresql://postgres:pw@pg:16434/perennial".to_owned())
        }
        _ => None,
    };
    assert_eq!(
        resolve_required_url(DIRECT_URL_VARIABLE, configured),
        Ok("postgresql://postgres:pw@pg:15432/perennial".to_owned())
    );
    assert_eq!(
        resolve_required_url(TRANSACTION_URL_VARIABLE, configured),
        Ok("postgresql://postgres:pw@pg:16432/perennial".to_owned())
    );
    assert_eq!(
        resolve_required_url(SESSION_URL_VARIABLE, configured),
        Ok("postgresql://postgres:pw@pg:16433/perennial".to_owned())
    );
    assert_eq!(
        resolve_required_url(STATEMENT_URL_VARIABLE, configured),
        Ok("postgresql://postgres:pw@pg:16434/perennial".to_owned())
    );
}
