//! Whether the commit of one call waits for synchronous replication, read
//! with no standby.
//!
//! PostgreSQL waits for the synchronous standbys at a commit only when the
//! transaction took a transaction id and wrote WAL before its commit record.
//! [`call_writes`] reads both facts of one call: the transaction id after
//! the call, and the WAL records of the call under
//! `EXPLAIN (ANALYZE, WAL)`, each in a transaction that is rolled back.

use serde_json::Value;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Row};

/// Whether the open transaction took a transaction id.
const TRANSACTION_ID_TAKEN_SQL: &str = "SELECT pg_current_xact_id_if_assigned() IS NOT NULL";

/// What one call did in a transaction that is rolled back.
pub(crate) struct CallWrites {
    /// The rows of the call.
    pub(crate) rows: Vec<Row>,
    /// Whether the transaction took a transaction id by the end of the call.
    pub(crate) transaction_id_taken: bool,
    /// The WAL records that the call writes at each run ([`own_wal_records`]).
    pub(crate) wal_records: i64,
}

impl CallWrites {
    /// Whether the commit of the call waits for synchronous replication: it
    /// took a transaction id and wrote WAL.
    pub(crate) fn commit_waits(&self) -> bool {
        self.transaction_id_taken && self.wal_records >= 1
    }
}

/// The most measured runs of a call. Test tuning: a page that is cleaned once is
/// clean at the next run, so the second run nearly always decides.
const MEASURED_RUNS: usize = 5;

/// Runs `statement` with `parameters` on `client`, which is in autocommit,
/// in a transaction that is rolled back: once for its rows and its
/// transaction id, then under `EXPLAIN (ANALYZE, WAL, FORMAT JSON)` for its
/// WAL records. The database is the same at each run, so all take the
/// same path.
///
/// # Panics
///
/// When a statement fails, with `name` and the server error, or when the
/// plan holds no WAL count.
pub(crate) async fn call_writes(
    client: &Client,
    name: &str,
    statement: &str,
    parameters: &[&(dyn ToSql + Sync)],
) -> CallWrites {
    let fail = |step: &str, error: tokio_postgres::Error| -> ! {
        panic!("{name}: {step}: {}", describe(&error))
    };
    client
        .batch_execute("BEGIN")
        .await
        .unwrap_or_else(|error| fail("begin", error));
    let rows = client
        .query(statement, parameters)
        .await
        .unwrap_or_else(|error| fail("the call", error));
    let transaction_id_taken: bool = client
        .query_one(TRANSACTION_ID_TAKEN_SQL, &[])
        .await
        .unwrap_or_else(|error| fail("read the transaction id", error))
        .get(0);
    client
        .batch_execute("ROLLBACK")
        .await
        .unwrap_or_else(|error| fail("roll back", error));
    let wal_records = own_wal_records(client, name, statement, parameters).await;
    CallWrites {
        rows,
        transaction_id_taken,
        wal_records,
    }
}

/// The WAL records that `statement` with `parameters` writes at each run: the least of
/// [`MEASURED_RUNS`] runs, each in a transaction of `client` that is rolled back.
///
/// The count of one run also holds the housekeeping of the server in this session. A
/// session that reads a page with dead rows can clean the page, and that is a WAL record
/// of the session. Autovacuum leaves such pages in the catalog when it writes the statistics
/// of a new database, at any time. A clean page is not cleaned again, but a write of the
/// statement comes at each run.
///
/// # Panics
///
/// When a statement fails, with `name` and the server error, or when a plan holds no WAL
/// count.
async fn own_wal_records(
    client: &Client,
    name: &str,
    statement: &str,
    parameters: &[&(dyn ToSql + Sync)],
) -> i64 {
    let control = async |step: &str| {
        client
            .batch_execute(step)
            .await
            .unwrap_or_else(|error| panic!("{name}: {step}: {}", describe(&error)));
    };
    let mut least = i64::MAX;
    for _run in 0..MEASURED_RUNS {
        control("BEGIN").await;
        let records = explained_wal_records(client, name, statement, parameters).await;
        control("ROLLBACK").await;
        least = least.min(records);
        if least == 0 {
            break;
        }
    }
    least
}

/// The WAL records of `statement` with `parameters`, run once on `client`
/// under `EXPLAIN (ANALYZE, WAL, FORMAT JSON)` in the transaction that
/// `client` has open (or in autocommit): `WAL Records` of the top plan node.
/// The count is of this statement only, not of the transaction before it.
///
/// # Panics
///
/// When the statement fails, with `name` and the server error, or when the
/// plan holds no WAL count.
pub(crate) async fn explained_wal_records(
    client: &Client,
    name: &str,
    statement: &str,
    parameters: &[&(dyn ToSql + Sync)],
) -> i64 {
    let plan: Value = client
        .query_one(
            &format!("EXPLAIN (ANALYZE, WAL, FORMAT JSON) {statement}"),
            parameters,
        )
        .await
        .unwrap_or_else(|error| panic!("{name}: explain the call: {}", describe(&error)))
        .get(0);
    plan[0]["Plan"]["WAL Records"]
        .as_i64()
        .unwrap_or_else(|| panic!("{name}: the plan holds no WAL count: {plan}"))
}

/// The SQLSTATE, message and detail of a server error, or the driver text.
fn describe(error: &tokio_postgres::Error) -> String {
    match error.as_db_error() {
        Some(server) => format!(
            "{} {}; detail: {}",
            server.code().code(),
            server.message(),
            server.detail().unwrap_or("-"),
        ),
        None => error.to_string(),
    }
}
