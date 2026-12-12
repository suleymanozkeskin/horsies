//! The checks of the live check that read the servers: the separate app
//! databases, the connection budget and the shared lock table.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{CheckLiveError, LiveCheckInputs, LiveFinding};
use crate::broker::core_rows::{checkout_batch, column, one_row, query_on, StatementLog};
use crate::broker::ops::worker_facts::{read_worker_facts, WorkerFacts, WorkerStateOfRow};
use crate::broker::outbox::{verify_separate_app_database, OutboxError};
use crate::core::config::worker_profile::checked_worker_profiles;
use crate::core::defaults::{BATCH_ITEM_MAXIMUM, FRONTIER_TARGETS_MAXIMUM, GROW_BATCH};
use crate::db::{CorePool, TypedStatement};
use crate::worker::connection_fit::{
    connections_by_server, server_connection_fit_on, worker_connection_need_for_workload,
    ServerAddress, ServerConnectionFit,
};
use crate::worker::recovery::DEFAULT_TASK_MAINTENANCE_BATCH;

/// The lock entries of one live worker's end batch: 64 workflow run locks and
/// 64 limit key locks, and 2 more.
pub const LOCK_ENTRIES_PER_WORKER_BASE: u64 = 130;

/// The lock entries of one seat that runs a wake-up: a frontier takes at most
/// `FRONTIER_TARGETS_MAXIMUM` locks and 8 more.
pub const LOCK_ENTRIES_PER_WAKE_UP_SEAT: u64 = (FRONTIER_TARGETS_MAXIMUM + 8) as u64;

/// The lock entries that one batch call reserves: two per item and 16 more.
const LOCK_ENTRIES_PER_BATCH: u64 = (2 * BATCH_ITEM_MAXIMUM + 16) as u64;

static LOCK_TABLE_SIZE: TypedStatement = TypedStatement::new(
    "check_live_lock_table_size",
    "SELECT (current_setting('max_locks_per_transaction')::bigint \
             * (current_setting('max_connections')::bigint \
                + current_setting('max_prepared_transactions')::bigint)) AS entries",
    &[],
);

/// The findings of the checks that read the servers.
pub(super) async fn database_findings(
    pool: &CorePool,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
) -> Result<Vec<LiveFinding>, CheckLiveError> {
    let mut findings = outbox_findings(pool, log, inputs).await;
    findings.extend(connection_findings(pool, log, inputs).await);
    findings.extend(lock_table_findings(pool, log, inputs).await?);
    Ok(findings)
}

/// One finding for each separate app database that is the horsies database,
/// has no outbox table, or cannot be read.
async fn outbox_findings(
    pool: &CorePool,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
) -> Vec<LiveFinding> {
    let mut findings = Vec::new();
    for connected in inputs.separate_databases {
        let verified =
            verify_separate_app_database(pool, &connected.pool, &connected.outbox, log).await;
        let database = connected.database.clone();
        match verified {
            Ok(()) => {}
            Err(OutboxError::SeparateDatabaseIsHorsiesDatabase { .. }) => {
                findings.push(LiveFinding::SeparateDatabaseIsHorsiesDatabase { database });
            }
            Err(OutboxError::AppOutboxTableMissing) => {
                findings.push(LiveFinding::AppOutboxTableMissing { database });
            }
            Err(other) => findings.push(LiveFinding::AppDatabaseUnreadable {
                database,
                cause: other.to_string(),
            }),
        }
    }
    findings
}

/// The connection budget of each profile on each server that it reaches: the
/// worker's own connections (by workload) and the relay connections of the
/// separate app databases, per server.
async fn connection_findings(
    pool: &CorePool,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
) -> Vec<LiveFinding> {
    if inputs.config.database.pgbouncer_transaction_mode {
        // Pooled client connections do not map 1:1 to server backends.
        return Vec::new();
    }
    let unreadable = |cause: String| {
        vec![LiveFinding::ConnectionLimitUnreadable {
            server: "the horsies database".to_owned(),
            cause,
        }]
    };
    let environment = match crate::db::ConnectionEnvironment::capture() {
        Ok(environment) => environment,
        Err(cause) => return unreadable(cause.to_string()),
    };
    let horsies_server =
        match ServerAddress::of_url(&inputs.config.database.database_url, &environment) {
            Ok(server) => server,
            Err(cause) => return unreadable(cause.to_string()),
        };
    let profiles = match checked_worker_profiles(&inputs.config.worker_profiles) {
        Ok(profiles) => profiles,
        Err(refusals) => {
            return refusals
                .iter()
                .map(|refusal| LiveFinding::WorkerProfileRefused {
                    cause: refusal.to_string(),
                })
                .collect()
        }
    };
    let mut findings = Vec::new();
    for (name, profile) in &profiles {
        let need =
            worker_connection_need_for_workload(profile, &inputs.config.database, inputs.workload);
        let counts = connections_by_server(
            (horsies_server.clone(), need),
            inputs
                .separate_databases
                .iter()
                .map(|connected| (connected.server.clone(), connected.relay.clone()))
                .collect(),
        );
        for count in counts {
            let server_pool = match count.server == horsies_server {
                true => Some(pool),
                false => inputs
                    .separate_databases
                    .iter()
                    .find(|connected| connected.server == count.server)
                    .map(|connected| &connected.pool),
            };
            if let Some(server_pool) = server_pool {
                let fit = server_connection_fit_on(count, server_pool, log).await;
                findings.extend(finding_of_fit(name, fit));
            }
        }
    }
    findings
}

/// The finding of one server's fit; none when the connections fit.
fn finding_of_fit(profile: &str, fit: ServerConnectionFit) -> Option<LiveFinding> {
    match fit {
        ServerConnectionFit::Fits { .. } => None,
        ServerConnectionFit::ExceedsServer { count, limit } => {
            Some(LiveFinding::ConnectionBudgetExceeded {
                profile: profile.to_owned(),
                server: count.server.to_string(),
                needed: count.total(),
                usable: limit.usable(),
                formula: count.formula(),
            })
        }
        ServerConnectionFit::LimitUnreadable { count, cause } => {
            Some(LiveFinding::ConnectionLimitUnreadable {
                server: count.server.to_string(),
                cause: cause.to_string(),
            })
        }
    }
}

/// The lock entries that the live workers need: each worker's end batch, its
/// wake-up seats and its passes (the largest pass of a recovery turn plus the
/// transaction id entry).
fn worker_lock_entries(worker: &WorkerFacts) -> u64 {
    let pass = DEFAULT_TASK_MAINTENANCE_BATCH.max(i32::try_from(GROW_BATCH).unwrap_or(i32::MAX));
    let pass_entries = u64::try_from(pass).unwrap_or(0) + 1;
    LOCK_ENTRIES_PER_WORKER_BASE
        + worker.snapshot.seats.total() * LOCK_ENTRIES_PER_WAKE_UP_SEAT
        + pass_entries
}

/// The lock entries needed: the live workers, and `batches_at_once` batches.
/// Pure.
pub fn needed_lock_entries(live_workers: &[WorkerFacts], batches_at_once: u32) -> u64 {
    let workers: u64 = live_workers.iter().map(worker_lock_entries).sum();
    workers + u64::from(batches_at_once) * LOCK_ENTRIES_PER_BATCH
}

async fn lock_table_findings(
    pool: &CorePool,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
) -> Result<Vec<LiveFinding>, CheckLiveError> {
    let facts = read_worker_facts(pool, log).await?;
    let live: Vec<WorkerFacts> = facts
        .reported
        .into_iter()
        .filter(|worker| match worker.state {
            WorkerStateOfRow::Live | WorkerStateOfRow::DrainRequested { .. } => true,
            WorkerStateOfRow::DeclaredDead { .. } => false,
        })
        .collect();
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_TABLE_SIZE, deadline).await?;
    let rows = query_on(&mut conn, log, &LOCK_TABLE_SIZE.bind().finish(), deadline)
        .await
        .map_err(crate::broker::error::BrokerError::from)?;
    let row = one_row(rows, &LOCK_TABLE_SIZE).map_err(crate::broker::error::BrokerError::from)?;
    let entries: i64 = column(&row, &LOCK_TABLE_SIZE, "entries")
        .map_err(crate::broker::error::BrokerError::from)?;
    let table_entries = u64::try_from(entries).unwrap_or(0);
    let margin = inputs.config.lock_entries_for_other_apps;
    let needed = needed_lock_entries(&live, inputs.config.batches_at_once);
    Ok(
        match needed > table_entries.saturating_sub(u64::from(margin)) {
            true => vec![LiveFinding::SharedLockTableSmallForBatches {
                needed,
                table_entries,
                other_apps_margin: margin,
            }],
            false => Vec::new(),
        },
    )
}
