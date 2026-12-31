//! Test databases with the installed schema (the whole migration chain, Rust family), on top of
//! the module `database`.
//!
//! - [`installed_database()`] copies the template of this process. [`database_of_this_test`]
//!   gives the tests of the shared-pool helpers one copied database per test runtime.
//! - The template is built once per process, by `super::install_template`,
//!   which the including module supplies: the library's tests install on the
//!   core pools; an integration test installs through its public API.
//! - A fixture whose setup never changes prepares one database per process
//!   ([`PreparedDatabase`]): its tests copy that one in place of the template.
//!
//! The library compiles this file into its tests; an integration test
//! includes it with `#[path]`.

use std::sync::Arc;

use tokio::sync::OnceCell;

use perennial_core_db::db_test_support::databases::{
    close_sessions_of, connect, copy_database, copy_for_this_test, create_empty_template,
    server_url, with_database, RuntimeDatabase, TestDatabase,
};

/// The template of this process: its name.
static TEMPLATE: OnceCell<String> = OnceCell::const_new();

/// The template of this process, built at the first call.
async fn template_name() -> &'static str {
    TEMPLATE.get_or_init(build_template).await.as_str()
}

/// Creates the template and installs the schema into it. The installer's
/// connections are closed when it returns, so the template can be copied.
async fn build_template() -> String {
    let name = create_empty_template().await;
    super::install_template(&with_database(&server_url(), &name)).await;
    name
}

/// A copy of the template: the installed schema, Rust family.
pub async fn installed_database() -> TestDatabase {
    TestDatabase::copy_of(template_name().await).await
}

/// A database that a fixture sets up once per process, with no session on
/// it: each test of the fixture copies it. `Found` is what the setup returned,
/// for example the registered ids, which are the same in every copy.
///
/// The rows keep the time of the setup: a fixture sets again what a test
/// compares with the present time. The partitions of a coverage pass reach
/// `LEAF_LEAD_TIME_LEAVES` leaves of at least one day ahead, which is longer than
/// a test process lives.
pub struct PreparedDatabase<Found> {
    prepared: OnceCell<Prepared<Found>>,
}

struct Prepared<Found> {
    name: String,
    found: Found,
}

impl<Found: Clone> PreparedDatabase<Found> {
    #[allow(
        clippy::new_without_default,
        reason = "a static needs a const function, and `Default` has none"
    )]
    pub const fn new() -> Self {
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
    pub async fn copy<SetUp>(&'static self, set_up: fn(String) -> SetUp) -> (TestDatabase, Found)
    where
        SetUp: std::future::Future<Output = Found>,
    {
        let prepared = self.get(set_up).await;
        (
            TestDatabase::copy_of(&prepared.name).await,
            prepared.found.clone(),
        )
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
        let database = copy_for_this_test(&prepared.name).await;
        let found = if database.copy_of() == template_name().await {
            set_up(database.url().to_owned()).await
        } else {
            prepared.found.clone()
        };
        (database, found)
    }
}

/// The database of the running test: a copy of the template, created at the
/// first call in this test runtime and shared by every later call in it
/// (spawned tasks included), dropped when the runtime shuts down.
pub async fn database_of_this_test() -> Arc<RuntimeDatabase> {
    copy_for_this_test(template_name().await).await
}

/// Gives every registered worker of the database at `url` the death span
/// `span`, for a test whose reaper judges after a short time.
pub async fn set_death_spans(url: &str, span: std::time::Duration) {
    let change = "UPDATE perennial.perennial_workers \
                  SET death_span = $1::bigint * interval '1 microsecond'";
    set_a_span_of_every_worker(url, change, span).await;
}

/// Gives every registered worker of the database at `url` the settle span
/// `span`, for a test whose reaper settles begun work after a short time.
pub async fn set_settle_spans(url: &str, span: std::time::Duration) {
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
