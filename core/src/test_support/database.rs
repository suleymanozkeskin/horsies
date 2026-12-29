//! Test databases on the statement layer (tokio-postgres), the same way for
//! every core test.
//!
//! - One database per test. [`TestDatabase::create`] copies the template of
//!   this process, which holds the installed schema (the whole migration
//!   chain, Rust family); [`TestDatabase::create_empty`] creates an empty one
//!   (install tests). [`database_of_this_test`] gives the tests of the
//!   shared-pool helpers one copied database per test runtime.
//! - The template is built once per process, by `super::install_template`,
//!   which the including module supplies: the library's tests install on the
//!   core pools; an integration test installs through its public API.
//! - A fixture whose setup never changes prepares one database per process
//!   ([`PreparedDatabase`]): its tests copy that one in place of the template.
//! - Every name starts with one prefix, `PERENNIAL_TEST_DATABASE_PREFIX`
//!   (default `perennial_test_`), the variable of the Python suites
//!   (`clients/python/tests/session_database.py`): `<prefix>rs_<32 hex>` for a test
//!   database and `<prefix>rstpl_<32 hex>` for a template. Runs that share
//!   one server set different prefixes.
//! - A test database is dropped (`DROP DATABASE ... WITH (FORCE)`) when the
//!   runtime of its test shuts down, after a panic too. Before its first
//!   creation, a process drops the inactive databases and templates of this
//!   prefix that an earlier process left. The sweep runs once and before any
//!   database of the process exists, so it never meets one of them.
//! - The server URL comes from `PERENNIAL_TEST_DATABASE_URL` only: there is no
//!   fallback to `DATABASE_URL`, `.env`, `DB_PASSWORD`, or `localhost`.
//!
//! The library compiles this file into its tests; an integration test
//! includes it with `#[path]`. So it names the library `perennial_core` and
//! uses only its public API.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use perennial_core::db::{
    open_connection, parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionEnvironment,
    DEFAULT_SOCKET_SETTINGS,
};
use tokio::runtime::{Handle, Id as RuntimeId};
use tokio::sync::OnceCell;
use tokio_postgres::error::SqlState;
use tokio_postgres::Client;
use uuid::Uuid;

/// The variable that names the test PostgreSQL server (shared with the
/// Rust client, Python, and TypeScript suites).
pub(crate) const SERVER_URL_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_URL";

/// The variable of the name prefix, shared with the Python suites.
pub(crate) const DATABASE_PREFIX_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_PREFIX";

/// The prefix when the variable is unset or empty.
pub(crate) const DEFAULT_DATABASE_PREFIX: &str = "perennial_test_";

/// The longest prefix: `<prefix>rstpl_<32 hex>` then stays inside
/// PostgreSQL's 63-byte identifier limit (Python's bound too).
const MAX_PREFIX_BYTES: usize = 24;

/// The kind part of a test database name.
const TEST_DATABASE_KIND: &str = "rs_";

/// The kind part of a template name.
const TEMPLATE_KIND: &str = "rstpl_";

/// The database the admin connections use.
const ADMIN_DATABASE: &str = "postgres";

/// A sweep is alone on the server among the core test processes. Copies hold the
/// lock together ([`COPY_LOCK_SQL`]): PostgreSQL copies one template several times
/// at once.
const SETUP_LOCK_SQL: &str =
    "SELECT pg_advisory_lock(hashtextextended('perennial_core_test_database_setup', 0))";
const SETUP_UNLOCK_SQL: &str =
    "SELECT pg_advisory_unlock(hashtextextended('perennial_core_test_database_setup', 0))";

/// The shared form of the setup lock, held while a database is created.
const COPY_LOCK_SQL: &str =
    "SELECT pg_advisory_lock_shared(hashtextextended('perennial_core_test_database_setup', 0))";
const COPY_UNLOCK_SQL: &str =
    "SELECT pg_advisory_unlock_shared(hashtextextended('perennial_core_test_database_setup', 0))";

/// Whether the default collation of the connected database ignores
/// punctuation at the first level: `_b` sorts as `b`, between `a` and `ok`.
/// Code-point order sorts `_b` first.
const IGNORES_PUNCTUATION_SQL: &str =
    "SELECT ARRAY(SELECT k FROM unnest(ARRAY['ok', '_b', 'a']) AS k ORDER BY k) = ARRAY['a', '_b', 'ok']";

/// The inactive databases whose name starts with `$1`.
const INACTIVE_DATABASES_SQL: &str = "SELECT d.datname::text
     FROM pg_database AS d
     WHERE starts_with(d.datname::text, $1)
       AND NOT EXISTS (SELECT 1 FROM pg_stat_activity AS a WHERE a.datname = d.datname)
     ORDER BY 1";

/// Set once this process swept the leftovers of earlier processes.
static SWEPT: OnceCell<()> = OnceCell::const_new();

/// The template of this process: its name.
static TEMPLATE: OnceCell<String> = OnceCell::const_new();

/// The database of one test runtime, set once by its first test.
type RuntimeDatabaseCell = Arc<OnceCell<Arc<RuntimeDatabase>>>;

/// The database of each live test runtime ([`database_of_this_test`]).
static RUNTIME_DATABASES: LazyLock<Mutex<HashMap<RuntimeId, RuntimeDatabaseCell>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// The prefix of every test database name.
///
/// # Panics
///
/// When `PERENNIAL_TEST_DATABASE_PREFIX` is not a lowercase identifier of at
/// most 24 bytes that ends in `_` (`[a-z][a-z0-9_]{0,22}_`), or is not
/// Unicode: the run is set up wrongly.
pub(crate) fn database_name_prefix() -> String {
    match std::env::var(DATABASE_PREFIX_VARIABLE) {
        Err(std::env::VarError::NotPresent) => DEFAULT_DATABASE_PREFIX.to_owned(),
        Ok(value) if value.is_empty() => DEFAULT_DATABASE_PREFIX.to_owned(),
        Ok(value) if is_valid_prefix(&value) => value,
        Ok(value) => panic!(
            "{DATABASE_PREFIX_VARIABLE}={value:?} is not a lowercase identifier of at most \
             {MAX_PREFIX_BYTES} bytes that ends in '_'"
        ),
        Err(std::env::VarError::NotUnicode(value)) => {
            panic!("{DATABASE_PREFIX_VARIABLE}={value:?} is not Unicode")
        }
    }
}

/// Whether `value` matches `[a-z][a-z0-9_]{0,22}_`.
pub(crate) fn is_valid_prefix(value: &str) -> bool {
    let bytes = value.as_bytes();
    (2..=MAX_PREFIX_BYTES).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes.ends_with(b"_")
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_')
}

/// Whether `name` is a test database or template name that this support
/// generated under `prefix`: the prefix, a kind, then 32 lowercase hex
/// digits. A sweep drops no other name.
pub(crate) fn is_generated_name(name: &str, prefix: &str) -> bool {
    let Some(rest) = name.strip_prefix(prefix) else {
        return false;
    };
    let ((Some(suffix), _) | (None, Some(suffix))) = (
        rest.strip_prefix(TEMPLATE_KIND),
        rest.strip_prefix(TEST_DATABASE_KIND),
    ) else {
        return false;
    };
    suffix.len() == 32
        && suffix
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// A new name of a test database: `<prefix>rs_<32 hex>`. A process sweeps
/// the inactive databases of such names that earlier processes left. Private: a
/// test that creates a database by itself skips the sweep, and the sweep of
/// another test of the process can then drop that database.
fn new_test_database_name() -> String {
    format!(
        "{}{TEST_DATABASE_KIND}{}",
        database_name_prefix(),
        Uuid::new_v4().simple()
    )
}

/// Resolves the test server URL from `lookup`. Reads [`SERVER_URL_VARIABLE`]
/// only — never `DATABASE_URL`, `.env`, `DB_PASSWORD`, or `localhost`.
pub(crate) fn resolve_server_url(
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<String, String> {
    match lookup(SERVER_URL_VARIABLE) {
        Some(url) if !url.trim().is_empty() => Ok(url),
        Some(_) | None => Err(format!(
            "{SERVER_URL_VARIABLE} is not set: set {SERVER_URL_VARIABLE} to a disposable \
             PostgreSQL server URL; the core test suite never falls back to DATABASE_URL, \
             .env, DB_PASSWORD, or localhost"
        )),
    }
}

/// The URL of the test server. Panics when `PERENNIAL_TEST_DATABASE_URL` is
/// unset or empty.
pub(crate) fn server_url() -> String {
    resolve_server_url(|name| std::env::var(name).ok())
        .unwrap_or_else(|message| panic!("{message}"))
}

/// `url` with its database replaced by `database`; the query is kept.
pub(crate) fn with_database(url: &str, database: &str) -> String {
    let (scheme, rest) = url.split_once("://").expect("the test URL has a scheme");
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, remainder) = rest.split_at(authority_end);
    match remainder.split_once('?') {
        Some((_, query)) => format!("{scheme}://{authority}/{database}?{query}"),
        None => format!("{scheme}://{authority}/{database}"),
    }
}

/// `url` with its host and port replaced by `proxy_addr` and `sslmode=disable`
/// set, for a byte-level proxy between the client and PostgreSQL: the proxy
/// reads plaintext protocol frames whatever the server's TLS setting. Other
/// query parameters stay.
pub(crate) fn proxied_url(url: &str, proxy_addr: SocketAddr) -> String {
    let (scheme, rest) = url.split_once("://").expect("the test URL has a scheme");
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, remainder) = rest.split_at(authority_end);
    let host = match authority.rsplit_once('@') {
        Some((userinfo, _)) => format!("{userinfo}@{proxy_addr}"),
        None => proxy_addr.to_string(),
    };
    let (path, query) = match remainder.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (remainder, None),
    };
    let mut parameters: Vec<&str> = query
        .map(|query| {
            query
                .split('&')
                .filter(|parameter| !parameter.is_empty() && !parameter.starts_with("sslmode="))
                .collect()
        })
        .unwrap_or_default();
    parameters.push("sslmode=disable");
    format!("{scheme}://{host}{path}?{}", parameters.join("&"))
}

/// The first socket address of the server of `db_url`, for a relay between a client and
/// that server.
pub(crate) async fn server_address(db_url: &str) -> SocketAddr {
    let (_, rest) = db_url.split_once("://").expect("URL has scheme");
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let host_port = match authority.rsplit_once('@') {
        Some((_, hp)) => hp,
        None => authority,
    };
    let (host, port) = if let Some(after_open) = host_port.strip_prefix('[') {
        let (ipv6, remainder) = after_open.split_once(']').expect("closing IPv6 bracket");
        let port = remainder
            .strip_prefix(':')
            .map(|p| p.parse::<u16>().expect("valid port"))
            .unwrap_or(5432);
        (ipv6, port)
    } else if let Some((h, p)) = host_port.rsplit_once(':') {
        (h, p.parse::<u16>().expect("valid port"))
    } else {
        (host_port, 5432)
    };

    tokio::net::lookup_host((host, port))
        .await
        .expect("resolve PostgreSQL host:port")
        .next()
        .expect("at least one PostgreSQL socket address")
}

/// Gives every registered worker of the database at `url` the death span
/// `span`, for a test whose reaper judges after a short time.
pub(crate) async fn set_death_spans(url: &str, span: std::time::Duration) {
    let change = "UPDATE perennial.perennial_workers \
                  SET death_span = $1::bigint * interval '1 microsecond'";
    set_a_span_of_every_worker(url, change, span).await;
}

/// Gives every registered worker of the database at `url` the settle span
/// `span`, for a test whose reaper settles begun work after a short time.
pub(crate) async fn set_settle_spans(url: &str, span: std::time::Duration) {
    let change = "UPDATE perennial.perennial_workers \
                  SET settle_span = $1::bigint * interval '1 microsecond'";
    set_a_span_of_every_worker(url, change, span).await;
}

/// Runs `change` with `span` in microseconds.
async fn set_a_span_of_every_worker(url: &str, change: &str, span: std::time::Duration) {
    let micros = i64::try_from(span.as_micros()).expect("a short span");
    let changed = connect(url)
        .await
        .execute(change, &[&micros])
        .await
        .expect("set the spans");
    assert!(changed > 0, "a worker is registered");
}

/// Opens one direct connection to `url`. Its driver runs as a task of the
/// current runtime and ends with it.
///
/// # Panics
///
/// When the URL is refused or the server cannot be reached: the test cannot
/// run.
pub(crate) async fn connect(url: &str) -> Client {
    let environment =
        ConnectionEnvironment::capture().expect("read the connection environment of the test");
    let settings = parse_connection_url(url, &environment)
        .unwrap_or_else(|error| panic!("the test database URL is refused: {error}"));
    let plan = ConnectPlan::load(
        &settings,
        &environment,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .unwrap_or_else(|error| panic!("the test connection plan does not load: {error}"));
    let (client, connection) = open_connection(&plan)
        .await
        .unwrap_or_else(|error| panic!("connecting to the test server failed: {error}"));
    drop(tokio::spawn(async move {
        let _ended = connection.await;
    }));
    client
}

async fn admin_connection() -> Client {
    connect(&with_database(&server_url(), ADMIN_DATABASE)).await
}

async fn run(client: &Client, sql: &str) {
    client
        .batch_execute(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// The template of this process, built at the first call.
async fn template_name() -> &'static str {
    TEMPLATE.get_or_init(build_template).await.as_str()
}

/// Creates the template and installs the schema into it. The installer's
/// connections are closed when it returns, so the template can be copied.
async fn build_template() -> String {
    sweep_once().await;
    let name = format!(
        "{}{TEMPLATE_KIND}{}",
        database_name_prefix(),
        Uuid::new_v4().simple()
    );
    let admin = admin_connection().await;
    run(&admin, COPY_LOCK_SQL).await;
    run(&admin, &format!("CREATE DATABASE \"{name}\"")).await;
    run(&admin, COPY_UNLOCK_SQL).await;
    super::install_template(&with_database(&server_url(), &name)).await;
    name
}

/// Drops, once per process and before its first creation, what earlier
/// processes of this prefix left.
async fn sweep_once() {
    SWEPT
        .get_or_init(|| async {
            let admin = admin_connection().await;
            run(&admin, SETUP_LOCK_SQL).await;
            drop_inactive_leftovers(&admin, &database_name_prefix()).await;
            run(&admin, SETUP_UNLOCK_SQL).await;
        })
        .await;
}

/// Drops every inactive database of `prefix` with a generated name. The
/// caller holds the setup lock.
async fn drop_inactive_leftovers(admin: &Client, prefix: &str) {
    let rows = admin
        .query(INACTIVE_DATABASES_SQL, &[&prefix])
        .await
        .unwrap_or_else(|error| panic!("list the inactive test databases: {error}"));
    for row in rows {
        let name: String = row.get(0);
        if is_generated_name(&name, prefix) {
            run(admin, &drop_sql(&name)).await;
        }
    }
}

fn drop_sql(name: &str) -> String {
    format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)")
}

/// The longest wait for the sessions of a database to end after
/// `pg_terminate_backend`, in milliseconds (the function's own wait
/// argument). A backend ends at its next check for interrupts, within
/// milliseconds on an idle local server; 10 s also covers a loaded one.
pub(crate) const TERMINATE_WAIT_MS: i64 = 10_000;

/// A new database that copies the database `template` (`CREATE DATABASE ...
/// TEMPLATE`), with a new test database name of this process's prefix: a
/// later sweep of the prefix drops it when its process died. The template
/// must have no session ([`close_sessions_of`]). Returns the new name; the
/// caller drops it with [`drop_database_now`].
///
/// # Panics
///
/// When the server refuses the copy (for example a session on the
/// template): the test cannot run.
pub(crate) async fn copy_database(template: &str) -> String {
    sweep_once().await;
    let name = new_test_database_name();
    let admin = admin_connection().await;
    run(&admin, COPY_LOCK_SQL).await;
    run(
        &admin,
        &format!("CREATE DATABASE \"{name}\" TEMPLATE \"{template}\""),
    )
    .await;
    run(&admin, COPY_UNLOCK_SQL).await;
    name
}

/// Ends every session of the database `name` and waits until each one has
/// ended, so the database can be a template.
///
/// # Panics
///
/// When a session does not end within [`TERMINATE_WAIT_MS`], or the server
/// refuses the read: the test cannot run.
pub(crate) async fn close_sessions_of(name: &str) {
    let admin = admin_connection().await;
    // `pg_terminate_backend` answers false for a session that did not end in time, and
    // also for one that had ended by itself before the call.
    let not_ended_by_the_call: Vec<i32> = admin
        .query(
            "SELECT asked.pid FROM (SELECT pid, pg_terminate_backend(pid, $2) AS ended \
                 FROM pg_stat_activity WHERE datname = $1) AS asked \
             WHERE NOT asked.ended",
            &[&name, &TERMINATE_WAIT_MS],
        )
        .await
        .unwrap_or_else(|error| panic!("end the sessions of {name}: {error}"))
        .iter()
        .map(|row| row.get(0))
        .collect();
    let left: i64 = admin
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND pid = ANY($2)",
            &[&name, &not_ended_by_the_call],
        )
        .await
        .unwrap_or_else(|error| panic!("read the sessions of {name}: {error}"))
        .get(0);
    assert_eq!(
        left, 0,
        "{left} sessions of {name} did not end within {TERMINATE_WAIT_MS} ms"
    );
}

/// Drops the database `name` now, ending its sessions (`WITH (FORCE)`).
///
/// # Panics
///
/// When the server refuses the drop: the test cannot run.
pub(crate) async fn drop_database_now(name: &str) {
    let admin = admin_connection().await;
    run(&admin, &drop_sql(name)).await;
}

/// A database that a fixture sets up once per process, with no session on
/// it: each test of the fixture copies it. `Found` is what the setup returned,
/// for example the registered ids, which are the same in every copy.
///
/// The rows keep the time of the setup: a fixture sets again what a test
/// compares with the present time. The partitions of a coverage pass reach
/// `LEAF_LEAD_TIME_LEAVES` leaves of at least one day ahead, which is longer than
/// a test process lives.
pub(crate) struct PreparedDatabase<Found> {
    prepared: OnceCell<Prepared<Found>>,
}

struct Prepared<Found> {
    name: String,
    found: Found,
}

impl<Found: Clone> PreparedDatabase<Found> {
    pub(crate) const fn new() -> Self {
        Self {
            prepared: OnceCell::const_new(),
        }
    }

    /// The prepared database. The first call of the process copies the
    /// template and runs `set_up` with the URL of the copy.
    async fn get<SetUp>(&'static self, set_up: fn(String) -> SetUp) -> &'static Prepared<Found>
    where
        SetUp: std::future::Future<Output = Found>,
    {
        self.prepared
            .get_or_init(|| async move {
                let name = copy_database(template_name().await).await;
                let found = set_up(with_database(&server_url(), &name)).await;
                close_sessions_of(&name).await;
                Prepared { name, found }
            })
            .await
    }

    /// A database of the calling test: a copy of the prepared one.
    pub(crate) async fn copy<SetUp>(
        &'static self,
        set_up: fn(String) -> SetUp,
    ) -> (TestDatabase, Found)
    where
        SetUp: std::future::Future<Output = Found>,
    {
        let prepared = self.get(set_up).await;
        let source = Source::Prepared(&prepared.name);
        let name = create_database(source, RuntimeEntry::NoEntry).await;
        (TestDatabase::open(name).await, prepared.found.clone())
    }

    /// The database of the running test ([`database_of_this_test`]), made as a
    /// copy of the prepared one. When an earlier call in the test made it from
    /// the template, `set_up` runs on it now.
    pub(crate) async fn database_of_this_test<SetUp>(
        &'static self,
        set_up: fn(String) -> SetUp,
    ) -> (Arc<RuntimeDatabase>, Found)
    where
        SetUp: std::future::Future<Output = Found>,
    {
        let prepared = self.get(set_up).await;
        let database = runtime_database_from(Source::Prepared(&prepared.name)).await;
        let found = match database.source {
            Source::Prepared(_) => prepared.found.clone(),
            Source::Template | Source::Empty | Source::EmptyIgnoringPunctuation => {
                set_up(database.url.clone()).await
            }
        };
        (database, found)
    }
}

/// What a new test database starts from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Source {
    /// A copy of the template of this process: the installed schema.
    Template,
    /// A copy of the prepared database with this name.
    Prepared(&'static str),
    /// An empty database.
    Empty,
    /// An empty database whose default collation ignores punctuation at the
    /// first level ([`punctuation_blind_options`]).
    EmptyIgnoringPunctuation,
}

/// The `CREATE DATABASE` options of a default collation that ignores
/// punctuation at the first level, as glibc's `en_US.UTF-8` does: ICU
/// `und-u-ka-shifted`.
fn punctuation_blind_options() -> String {
    "TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER icu \
     ICU_LOCALE 'und-u-ka-shifted' LOCALE 'C'"
        .to_owned()
}

/// Creates a test database and schedules its drop at the shutdown of the
/// current runtime. Returns its name.
async fn create_database(source: Source, entry: RuntimeEntry) -> String {
    let create = match source {
        Source::Template => format!("TEMPLATE \"{}\"", template_name().await),
        Source::Prepared(name) => format!("TEMPLATE \"{name}\""),
        Source::Empty => {
            sweep_once().await;
            String::new()
        }
        Source::EmptyIgnoringPunctuation => {
            sweep_once().await;
            punctuation_blind_options()
        }
    };
    let name = new_test_database_name();
    let admin = admin_connection().await;
    run(&admin, COPY_LOCK_SQL).await;
    run(&admin, &format!("CREATE DATABASE \"{name}\" {create}")).await;
    run(&admin, COPY_UNLOCK_SQL).await;
    let guard = DropAtShutdown {
        name: name.clone(),
        entry,
    };
    drop(tokio::spawn(async move {
        let _guard = guard;
        std::future::pending::<()>().await;
    }));
    name
}

/// Which entry of [`RUNTIME_DATABASES`] a dropped database leaves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RuntimeEntry {
    /// The database of a test runtime.
    Of(RuntimeId),
    /// A database the test owns.
    NoEntry,
}

/// Held by a task that never ends: the shutdown of the test runtime drops
/// the task, and this drops the database.
struct DropAtShutdown {
    name: String,
    entry: RuntimeEntry,
}

impl Drop for DropAtShutdown {
    /// Drops the database on a thread of its own, with a runtime of its own:
    /// the test runtime is shutting down. A failure is printed, not raised (a
    /// drop may run during a panic); the next template build of this prefix
    /// drops what is left.
    ///
    /// The shutdown waits for the drop, for at most [`DROP_AT_SHUTDOWN_BOUND`]. The
    /// runtime still holds the sockets of its other tasks: a server process that waits
    /// in a login for one of them holds back every `DROP DATABASE`, and the socket
    /// closes only when the shutdown goes on. The drop is then sent again on a thread
    /// that nothing waits for.
    fn drop(&mut self) {
        match self.entry {
            RuntimeEntry::Of(runtime) => {
                let _left = RUNTIME_DATABASES
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&runtime);
            }
            RuntimeEntry::NoEntry => {}
        }
        let name = std::mem::take(&mut self.name);
        match drop_on_a_thread(name.clone(), Some(DROP_AT_SHUTDOWN_BOUND)).join() {
            Ok(DropEnd::Ended) => {}
            Ok(DropEnd::BoundReached) => drop(drop_on_a_thread(name, None)),
            Err(_panic) => eprintln!("dropping test database {name} failed: the drop panicked"),
        }
    }
}

/// The longest wait of a runtime shutdown for the drop of its database. Test tuning: a
/// drop takes well under a second, and a drop that reaches the bound is sent again, so no
/// result depends on it.
const DROP_AT_SHUTDOWN_BOUND: std::time::Duration = std::time::Duration::from_secs(2);

/// How a drop on a thread of its own ended.
enum DropEnd {
    /// The database is gone, or the drop failed and its cause is printed.
    Ended,
    /// The server ended the drop at its bound: the database is still there.
    BoundReached,
}

/// Drops the database `name` on a new thread. The server ends the statement after
/// `bound`, or never.
fn drop_on_a_thread(
    name: String,
    bound: Option<std::time::Duration>,
) -> std::thread::JoinHandle<DropEnd> {
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime for the test database drop");
        runtime.block_on(async {
            let admin = admin_connection().await;
            if let Some(bound) = bound {
                let set_bound = format!("SET statement_timeout = {}", bound.as_millis());
                run(&admin, &set_bound).await;
            }
            match admin.batch_execute(&drop_sql(&name)).await {
                Ok(()) => DropEnd::Ended,
                Err(error) if error.code() == Some(&SqlState::QUERY_CANCELED) => {
                    DropEnd::BoundReached
                }
                Err(error) => {
                    eprintln!("dropping test database {name} failed: {error}");
                    DropEnd::Ended
                }
            }
        })
    })
}

/// A database of one test. Dropped at the shutdown of the test runtime, or
/// earlier by [`TestDatabase::drop`].
pub(crate) struct TestDatabase {
    name: String,
    url: String,
    client: Client,
}

impl TestDatabase {
    /// A copy of the template: the installed schema, Rust family.
    pub(crate) async fn create() -> TestDatabase {
        TestDatabase::open(create_database(Source::Template, RuntimeEntry::NoEntry).await).await
    }

    /// An empty database.
    pub(crate) async fn create_empty() -> TestDatabase {
        TestDatabase::open(create_database(Source::Empty, RuntimeEntry::NoEntry).await).await
    }

    /// An empty database whose default collation ignores punctuation at the
    /// first level, as glibc's `en_US.UTF-8` does.
    ///
    /// # Panics
    ///
    /// When the server cannot create such a database, or creates one whose
    /// collation sorts `_b` before `a`: the test cannot run.
    pub(crate) async fn create_empty_ignoring_punctuation() -> TestDatabase {
        let name = create_database(Source::EmptyIgnoringPunctuation, RuntimeEntry::NoEntry).await;
        let database = TestDatabase::open(name).await;
        let ignores: bool = database
            .client
            .query_one(IGNORES_PUNCTUATION_SQL, &[])
            .await
            .unwrap_or_else(|error| panic!("read the collation order: {error}"))
            .get(0);
        assert!(
            ignores,
            "database {} sorts '_b' before 'a': the test needs a default collation that ignores punctuation",
            database.name
        );
        database
    }

    async fn open(name: String) -> TestDatabase {
        let url = with_database(&server_url(), &name);
        let client = connect(&url).await;
        TestDatabase { name, url, client }
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    /// A connection to this database for setup statements and reads.
    pub(crate) fn client(&self) -> &Client {
        &self.client
    }

    /// Another connection to this database (a second session).
    pub(crate) async fn connect(&self) -> Client {
        connect(&self.url).await
    }

    /// Drops the database now, with the sessions still open on it.
    pub(crate) async fn drop(self) {
        let TestDatabase { name, client, .. } = self;
        drop(client);
        let admin = admin_connection().await;
        run(&admin, &drop_sql(&name)).await;
    }
}

/// The copied database of one test runtime, shared by every caller in it.
pub(crate) struct RuntimeDatabase {
    url: String,
    source: Source,
    setup: OnceCell<()>,
}

impl RuntimeDatabase {
    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    /// A setup that the first caller in the test runs once on this database
    /// (the coverage pass of the shared-pool helpers).
    pub(crate) fn setup(&self) -> &OnceCell<()> {
        &self.setup
    }
}

/// The database of the running test: a copy of the template, created at the
/// first call in this test runtime and shared by every later call in it
/// (spawned tasks included), dropped when the runtime shuts down.
pub(crate) async fn database_of_this_test() -> Arc<RuntimeDatabase> {
    runtime_database_from(Source::Template).await
}

/// The database of the running test, made from `source` when this is the
/// first call in the test.
async fn runtime_database_from(source: Source) -> Arc<RuntimeDatabase> {
    let runtime = Handle::current().id();
    let cell = Arc::clone(
        RUNTIME_DATABASES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(runtime)
            .or_default(),
    );
    let database = cell
        .get_or_init(|| async move {
            let name = create_database(source, RuntimeEntry::Of(runtime)).await;
            Arc::new(RuntimeDatabase {
                url: with_database(&server_url(), &name),
                source,
                setup: OnceCell::new(),
            })
        })
        .await;
    Arc::clone(database)
}
