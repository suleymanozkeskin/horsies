//! The windows, the reads and the printed lines that the measures share.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio_postgres::Client;

use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::test_support::LogCapture;

/// `bench_wal_work(from, to)` and the extension it reads.
const WAL_WORK_SQL: &str = include_str!("wal_work.sql");

/// The census table, its trigger function and its readout.
const LOCK_CENSUS_SQL: &str = include_str!("lock_census.sql");

/// The sessions of a harness database that stay open through a window: the
/// test database's own connection and the observer.
pub(super) const HARNESS_KEPT_SESSIONS: i64 = 2;

/// The reads of `pg_stat_activity` that [`counters_when_alone`] makes at
/// most before it fails.
const ALONE_READS: u32 = 400;

/// The pause between two of those reads.
const ALONE_PAUSE: Duration = Duration::from_millis(25);

/// The update counters that a window reads, by table and its leaves.
const UPDATED_TABLES: [&str; 4] = [
    "perennial_workflow_runs",
    "perennial_workflow_run_steps",
    "perennial_wake_up_queue",
    "perennial_attempt_queue",
];

/// Installs `bench_wal_work` (and `pg_walinspect`) in the observer's
/// database, and holds the WAL from here on ([`hold_the_wal`]). A window of the
/// observer starts after this.
pub(super) async fn install_window_reads(observer: &Client) {
    observer
        .batch_execute(WAL_WORK_SQL)
        .await
        .expect("install bench_wal_work");
    hold_the_wal(observer).await;
}

/// Makes the server keep every WAL segment from now until the session of the
/// observer ends: a temporary replication slot of that session. Without it, a
/// checkpoint removes the segments before it, and each test that drops its
/// database forces one.
///
/// Panics when the server has no free slot (`max_replication_slots`).
async fn hold_the_wal(observer: &Client) {
    observer
        .batch_execute(
            "SELECT pg_create_physical_replication_slot( \
                 ('wal_window_' || pg_backend_pid())::name, true, true)",
        )
        .await
        .expect("a free replication slot, which holds the WAL of the window");
}

/// A WAL position as text: every record written before the call is flushed, and
/// the window between two positions is never empty (`bench_wal_mark`).
pub(super) async fn wal_position(observer: &Client) -> String {
    observer
        .query_one("SELECT bench_wal_mark()", &[])
        .await
        .expect("mark the WAL position");
    observer
        .query_one("SELECT pg_current_wal_flush_lsn()::text", &[])
        .await
        .expect("read the WAL position")
        .get(0)
}

/// The WAL that the database of the observer wrote in one window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WalWork {
    pub(super) records: i64,
    pub(super) bytes_no_fpi: i64,
    pub(super) fpi_bytes: i64,
    pub(super) commits: i64,
    pub(super) btree_entries: i64,
}

impl WalWork {
    /// Each count divided by `units`, and the totals.
    pub(super) fn per_unit(&self, units: f64) -> Value {
        json!({
            "units": units,
            "bytes_no_fpi": self.bytes_no_fpi as f64 / units,
            "records": self.records as f64 / units,
            "commits": self.commits as f64 / units,
            "btree_entries": self.btree_entries as f64 / units,
            "fpi_bytes_total": self.fpi_bytes,
            "bytes_no_fpi_total": self.bytes_no_fpi,
        })
    }
}

/// The WAL work of the window from `from` to `to` (WAL positions as text).
pub(super) async fn wal_work(observer: &Client, from: &str, to: &str) -> WalWork {
    let row = observer
        .query_one(
            "SELECT records, bytes_no_fpi, fpi_bytes, commits, btree_entries \
             FROM bench_wal_work($1::text::pg_lsn, $2::text::pg_lsn)",
            &[&from, &to],
        )
        .await
        .expect("read the WAL work of the window");
    WalWork {
        records: row.get(0),
        bytes_no_fpi: row.get(1),
        fpi_bytes: row.get(2),
        commits: row.get(3),
        btree_entries: row.get(4),
    }
}

/// The WAL of the window from `from` to `to` by part (a table or an index,
/// its leaves added up, and the record type): `[part, records, bytes]`.
pub(super) async fn wal_parts(observer: &Client, from: &str, to: &str) -> Value {
    let parts: Vec<Value> = observer
        .query(
            "SELECT part, records, bytes_no_fpi \
             FROM bench_wal_by_part($1::text::pg_lsn, $2::text::pg_lsn)",
            &[&from, &to],
        )
        .await
        .expect("read the WAL of the window by part")
        .iter()
        .map(|row| {
            json!([
                row.get::<_, String>(0),
                row.get::<_, i64>(1),
                row.get::<_, i64>(2)
            ])
        })
        .collect();
    Value::Array(parts)
}

/// The statistics of one database at one moment.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct DatabaseCounters {
    /// `pg_stat_database.active_time` (ms).
    pub(super) active_ms: f64,
    /// `(updates, HOT updates)` of each of [`UPDATED_TABLES`] with its leaves.
    pub(super) updates: Vec<(i64, i64)>,
}

impl DatabaseCounters {
    /// The SQL time and the updates from `self` to `later`.
    pub(super) fn until(&self, later: &DatabaseCounters) -> Value {
        let updates: serde_json::Map<String, Value> = UPDATED_TABLES
            .iter()
            .zip(self.updates.iter().zip(later.updates.iter()))
            .map(|(table, (before, after))| {
                let all = after.0 - before.0;
                let hot = after.1 - before.1;
                ((*table).to_owned(), json!({ "updates": all, "hot": hot }))
            })
            .collect();
        json!({ "sql_ms": later.active_ms - self.active_ms, "updates": updates })
    }
}

/// Waits until at most `kept` sessions other than its own are open on the
/// database of `url`, then reads its counters. Every backend that closed
/// before has reported its statistics.
///
/// Panics when other sessions stay open through [`ALONE_READS`] reads.
pub(super) async fn counters_when_alone(url: &str, kept: i64) -> DatabaseCounters {
    let reader = perennial_core_store::test_support::connect(url).await;
    for _ in 0..ALONE_READS {
        let open: i64 = reader
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND pid <> pg_backend_pid()",
                &[],
            )
            .await
            .expect("count the sessions of the database")
            .get(0);
        if open <= kept {
            return read_counters(&reader).await;
        }
        tokio::time::sleep(ALONE_PAUSE).await;
    }
    panic!("sessions other than the {kept} kept ones stayed open on the measured database");
}

async fn read_counters(reader: &Client) -> DatabaseCounters {
    reader
        .batch_execute("SELECT pg_stat_clear_snapshot()")
        .await
        .expect("clear the statistics snapshot");
    let active_ms: f64 = reader
        .query_one(
            "SELECT active_time FROM pg_stat_database WHERE datname = current_database()",
            &[],
        )
        .await
        .expect("read the active time")
        .get(0);
    let mut updates = Vec::with_capacity(UPDATED_TABLES.len());
    for table in UPDATED_TABLES {
        let row = reader
            .query_one(
                "SELECT coalesce(sum(n_tup_upd), 0)::int8, coalesce(sum(n_tup_hot_upd), 0)::int8 \
                 FROM pg_stat_user_tables WHERE relname = $1 OR relname LIKE $1 || '\\_%'",
                &[&table],
            )
            .await
            .expect("read the update counters");
        updates.push((row.get(0), row.get(1)));
    }
    DatabaseCounters { active_ms, updates }
}

/// Closes the pool that set up a window and gives the harness a new one, so
/// the setup's backends close (and report their statistics) before the
/// window opens.
pub(super) fn close_setup_pool(h: &mut GraphTestHarness) {
    h.pool.close();
    h.pool = Arc::new(core_pool_for_test_url(h.db.url()));
}

/// The database clock now, as seconds since the epoch.
pub(super) async fn database_clock(observer: &Client) -> f64 {
    observer
        .query_one("SELECT extract(epoch FROM clock_timestamp())::float8", &[])
        .await
        .expect("read the database clock")
        .get(0)
}

/// Installs the lock census and its trigger on each of `tables`.
pub(super) async fn install_lock_census(observer: &Client, tables: &[&str]) {
    observer
        .batch_execute(LOCK_CENSUS_SQL)
        .await
        .expect("install the lock census");
    for table in tables {
        observer
            .batch_execute(&format!(
                "CREATE CONSTRAINT TRIGGER bench_note_locks \
                 AFTER INSERT OR UPDATE OR DELETE ON perennial.{table} \
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION bench_note_locks()"
            ))
            .await
            .unwrap_or_else(|error| panic!("note the locks of {table}: {error}"));
    }
}

/// One transaction of the lock census.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct NotedTransaction {
    pub(super) xid: String,
    pub(super) noted_at: f64,
    pub(super) entries: Value,
}

/// Every noted transaction, in commit order.
pub(super) async fn noted_transactions(observer: &Client) -> Vec<NotedTransaction> {
    observer
        .query(
            "SELECT noted_at, advisory, relation_fast_path, relation_shared, tuple, transaction_id, \
                    other_shared, written, xid \
             FROM bench_lock_census_by_transaction()",
            &[],
        )
        .await
        .expect("read the lock census")
        .iter()
        .map(|row| {
            let shared: i64 = row.get::<_, i64>(1)
                + row.get::<_, i64>(3)
                + row.get::<_, i64>(4)
                + row.get::<_, i64>(5)
                + row.get::<_, i64>(6);
            NotedTransaction {
                xid: row.get(8),
                noted_at: row.get(0),
                entries: json!({
                    "advisory": row.get::<_, i64>(1),
                    "relation_fast_path": row.get::<_, i64>(2),
                    "relation_shared": row.get::<_, i64>(3),
                    "tuple": row.get::<_, i64>(4),
                    "transaction_id": row.get::<_, i64>(5),
                    "other_shared": row.get::<_, i64>(6),
                    "shared_table_entries": shared,
                    "written": row.get::<_, Vec<String>>(7),
                }),
            }
        })
        .collect()
}

/// One named part of a measured run and the database time at its start.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Phase {
    pub(super) label: String,
    pub(super) began_at: f64,
}

/// Prints the noted transactions of each phase: a transaction belongs to the
/// last phase that began before its commit.
pub(super) fn print_census_by_phase(measure: &str, phases: &[Phase], noted: &[NotedTransaction]) {
    for (index, phase) in phases.iter().enumerate() {
        let ends_at = phases
            .get(index + 1)
            .map_or(f64::INFINITY, |next| next.began_at);
        let transactions: Vec<&Value> = noted
            .iter()
            .filter(|tx| tx.noted_at >= phase.began_at && tx.noted_at < ends_at)
            .map(|tx| &tx.entries)
            .collect();
        print_measure(&json!({
            "measure": measure,
            "phase": phase.label,
            "transactions": transactions,
        }));
    }
}

/// The `perennial.sql` events of `capture` counted by statement name, and
/// their total.
pub(super) fn statement_counts(capture: &LogCapture) -> Value {
    let mut counts: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
    for event in capture.events() {
        if event.target == "perennial.sql" {
            let name = event.field("statement").unwrap_or_default().to_owned();
            *counts.entry(name).or_insert(0) += 1;
        }
    }
    let total: u64 = counts.values().sum();
    json!({ "total": total, "past_bound": capture.events_past_bound(), "by_name": counts })
}

/// Prints one measured unit.
pub(super) fn print_measure(value: &Value) {
    println!("MEASURE {value}");
}
