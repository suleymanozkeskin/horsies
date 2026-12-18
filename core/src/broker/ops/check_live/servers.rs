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

use super::{CheckLiveError, LiveCheckInputs, LiveFinding, SeparateAppDatabaseConnection};
use crate::broker::core_rows::{checkout_batch, column, one_row, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::ops::worker_facts::{
    read_worker_facts, WorkerEntry, WorkerFacts, WorkerStateOfRow,
};
use crate::broker::outbox::{verify_separate_app_database, OutboxError};
use crate::core::config::worker_profile::checked_worker_profiles;
use crate::core::defaults::{BATCH_ITEM_MAXIMUM, FRONTIER_TARGETS_MAXIMUM, GROW_BATCH};
use crate::db::{CorePool, ParameterType, TypedStatement};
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
            Ok(()) => findings.extend(outbox_schema_finding(connected, log).await),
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

/// The columns of the outbox table of this build, in order.
const OUTBOX_COLUMNS: &str = "command_id,queued_at,kind,payload";

/// The definition of the check of the call kinds, as the server prints it.
const OUTBOX_KIND_CHECK: &str = "CHECK (((kind >= 1) AND (kind <= 8)))";

/// The definition of the check of the payload size, as the server prints it.
const OUTBOX_PAYLOAD_CHECK: &str =
    "CHECK (((octet_length(payload) >= 1) AND (octet_length(payload) <= 269484032)))";

/// What an outbox table of this build must be, read in one statement.
fn outbox_schema_statement() -> TypedStatement {
    TypedStatement::with_text(
        "check_live_outbox_schema",
        "SELECT (SELECT string_agg(a.attname, ',' ORDER BY a.attnum) FROM pg_attribute a \
                 WHERE a.attrelid = to_regclass($1::text) AND a.attnum > 0 \
                   AND NOT a.attisdropped) AS columns, \
                (SELECT pg_get_constraintdef(c.oid) FROM pg_constraint c \
                 WHERE c.conrelid = to_regclass($1::text) \
                   AND c.conname = 'horsies_app_outbox_kind_known') AS kind_check, \
                (SELECT pg_get_constraintdef(c.oid) FROM pg_constraint c \
                 WHERE c.conrelid = to_regclass($1::text) \
                   AND c.conname = 'horsies_app_outbox_payload_length') AS payload_check"
            .to_owned(),
        &[ParameterType::Text],
    )
}

/// What differs between the stored outbox table and the table of this build,
/// in the order: columns, call kinds, payload size. Pure.
fn outbox_schema_difference(
    columns: Option<&str>,
    kind_check: Option<&str>,
    payload_check: Option<&str>,
) -> Option<String> {
    let differences: Vec<String> = [
        ("columns", OUTBOX_COLUMNS, columns),
        ("call kind check", OUTBOX_KIND_CHECK, kind_check),
        ("payload size check", OUTBOX_PAYLOAD_CHECK, payload_check),
    ]
    .into_iter()
    .filter(|(_, expected, found)| *found != Some(*expected))
    .map(|(what, expected, found)| format!("{what}: expected {expected}, found {found:?}"))
    .collect();
    match differences.is_empty() {
        true => None,
        false => Some(differences.join("; ")),
    }
}

/// The columns and the two checks of the outbox table, as the server holds them.
type OutboxSchemaFacts = (Option<String>, Option<String>, Option<String>);

async fn read_outbox_schema(
    connected: &SeparateAppDatabaseConnection,
    log: StatementLog,
) -> Result<OutboxSchemaFacts, BrokerError> {
    let statement = outbox_schema_statement();
    let table = format!("{}.horsies_app_outbox", connected.outbox.schema().quoted());
    let deadline = connected.pool.caller_work_deadline();
    let mut conn = checkout_batch(&connected.pool, &statement, deadline).await?;
    let rows = query_on(
        &mut conn,
        log,
        &statement.bind().value(&table).finish(),
        deadline,
    )
    .await?;
    let row = one_row(rows, &statement)?;
    Ok((
        column(&row, &statement, "columns")?,
        column(&row, &statement, "kind_check")?,
        column(&row, &statement, "payload_check")?,
    ))
}

/// The finding for a separate app database whose outbox table is not the table
/// of this build; a failed read is an unreadable database.
async fn outbox_schema_finding(
    connected: &SeparateAppDatabaseConnection,
    log: StatementLog,
) -> Option<LiveFinding> {
    let database = connected.database.clone();
    match read_outbox_schema(connected, log).await {
        Ok((columns, kind_check, payload_check)) => outbox_schema_difference(
            columns.as_deref(),
            kind_check.as_deref(),
            payload_check.as_deref(),
        )
        .map(|detail| LiveFinding::AppOutboxSchemaOld { database, detail }),
        Err(cause) => Some(LiveFinding::AppDatabaseUnreadable {
            database,
            cause: cause.to_string(),
        }),
    }
}

/// The connection budget of each profile on each server that it reaches: the
/// worker's own connections (by workload) and the relay connections of the
/// separate app databases, per server.
async fn connection_findings(
    pool: &CorePool,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
) -> Vec<LiveFinding> {
    if inputs.config.database.pgbouncer_transaction_mode() {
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
        Err(refusals) => panic!(
            "the worker profiles passed the check of the client and the live check refuses them: \
             {refusals:?}"
        ),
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
        .workers
        .into_iter()
        .filter_map(|entry| match entry {
            WorkerEntry::Reported(worker) => Some(worker),
            WorkerEntry::NotYetReported(_) => None,
        })
        .filter(|worker| match worker.state {
            WorkerStateOfRow::Live | WorkerStateOfRow::DrainRequested { .. } => true,
            WorkerStateOfRow::DeclaredDead { .. } | WorkerStateOfRow::Stopped { .. } => false,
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::broker::ops::check_live::{DecodeSample, WakeUpTimeLimit};
    use crate::broker::registries::{
        ClusterSettingsDeclaration, RegistrationRequest, WorkerIdentity,
    };
    use crate::core::config::bounded::BoundedU32;
    use crate::core::config::worker_profile::{
        input, IsolatedChildren, IsolatedSetting, WorkerProfile,
    };
    use crate::core::config::{AppConfig, SessionDatabase};
    use crate::db::{
        parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionAge, ConnectionEnvironment,
        IdlePing, PoolPlan, PoolRole, PoolSizing, Reserve, StatementProtocol,
    };
    use crate::host::{AppCode, AppCodeParts, WorkflowCode};
    use crate::test_support::TEST_KEY_HORIZON;
    use crate::worker::connection_fit::WorkerWorkloadKind;
    use crate::worker::executor::child_host::ChildStartHook;
    use crate::worker::from_manifest::AppCodec;

    fn unreachable_pool(url: &str) -> CorePool {
        let timeout = Duration::from_millis(250);
        let env = ConnectionEnvironment::isolated();
        let settings = parse_connection_url(url, &env)
            .expect("valid url")
            .with_connect_timeout(timeout);
        let connect = ConnectPlan::load(
            &settings,
            &env,
            &crate::db::DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        )
        .expect("connect plan");
        let plan = PoolPlan {
            role: PoolRole::WorkerProfile,
            sizing: PoolSizing::new(2, Reserve::NoReserve).expect("pool sizing"),
            checkout_wait: timeout,
            idle_ping: IdlePing::Off,
            max_age: ConnectionAge::Unlimited,
            protocol: StatementProtocol::PreparedPerConnection,
        };
        CorePool::on_checkout_runtime(plan, Arc::new(connect))
    }

    fn empty_declared() -> RegistrationRequest {
        RegistrationRequest {
            worker: WorkerIdentity {
                pid: 1,
                hostname: "check".to_owned(),
                process_name: "check".to_owned(),
                capabilities: vec![1],
            },
            prefetch_buffer: 0,
            retention_classes: Vec::new(),
            error_codes: Vec::new(),
            queues: Vec::new(),
            run_limits: Vec::new(),
            tasks: Vec::new(),
            workflows: Vec::new(),
            workflow_versions: Vec::new(),
            code_schedules: Vec::new(),
            cluster_settings: ClusterSettingsDeclaration {
                stored_value_limit: 8_388_608,
                cluster_cap: None,
                worker_snapshot_days: 7,
                incident_record_days: 30,
                request_record_days: 1,
                batches_at_once: 4,
                lock_entries_for_other_apps:
                    crate::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            },
        }
    }

    fn empty_host() -> AppCode {
        AppCode::new(AppCodeParts {
            tasks: crate::core::TaskRegistry::new(),
            database_steps: BTreeMap::new(),
            workflows: WorkflowCode::new(),
            value_types: BTreeMap::new(),
            child_start: ChildStartHook::NoHook,
            codec: AppCodec::PlainValues,
        })
    }

    fn isolated_one() -> input::WorkerProfile {
        let profile = WorkerProfile {
            isolated: IsolatedSetting::IsolatedChildren(IsolatedChildren::new(
                BoundedU32::try_from(1).expect("one child"),
            )),
            ..WorkerProfile::default()
        };
        input::WorkerProfile::from(profile)
    }

    fn inputs_for<'a>(
        declared: &'a RegistrationRequest,
        config: &'a AppConfig,
        host: &'a AppCode,
    ) -> LiveCheckInputs<'a> {
        LiveCheckInputs {
            declared,
            config,
            workload: WorkerWorkloadKind::TasksOnly,
            codec: None,
            sample: DecodeSample::new(1).expect("sample"),
            separate_databases: &[],
            host,
            wake_up_time_limit: WakeUpTimeLimit::NoWorker,
        }
    }

    #[tokio::test]
    async fn no_profile_or_transaction_pooler_mode_reads_no_connection_limit() {
        let url = "postgresql://postgres:none@127.0.0.1:1/none";
        let pool = unreachable_pool(url);
        let declared = empty_declared();
        let host = empty_host();
        let mut config = AppConfig::from_database_url(url, TEST_KEY_HORIZON);

        let no_profile = connection_findings(
            &pool,
            StatementLog::Off,
            &inputs_for(&declared, &config, &host),
        )
        .await;
        assert!(no_profile.is_empty(), "{no_profile:?}");

        let _replaced = config
            .worker_profiles
            .insert("default".to_owned(), isolated_one());
        config.database.session_database = SessionDatabase::Separate {
            url: "postgresql://postgres:none@127.0.0.1:2/none".to_owned(),
        };
        let pooled = connection_findings(
            &pool,
            StatementLog::Off,
            &inputs_for(&declared, &config, &host),
        )
        .await;
        assert!(pooled.is_empty(), "{pooled:?}");
    }

    #[tokio::test]
    async fn an_unreadable_server_limit_reports_one_unreadable_finding_and_no_budget_finding() {
        let url = "postgresql://postgres:none@127.0.0.1:1/none";
        let pool = unreachable_pool(url);
        let declared = empty_declared();
        let host = empty_host();
        let mut config = AppConfig::from_database_url(url, TEST_KEY_HORIZON);
        let _replaced = config
            .worker_profiles
            .insert("default".to_owned(), isolated_one());

        let findings = connection_findings(
            &pool,
            StatementLog::Off,
            &inputs_for(&declared, &config, &host),
        )
        .await;

        let [LiveFinding::ConnectionLimitUnreadable { server, cause }] = findings.as_slice() else {
            panic!("expected one ConnectionLimitUnreadable finding, got {findings:?}");
        };
        assert_eq!(server, "127.0.0.1:1");
        assert!(
            cause.starts_with("reading the server connection limit failed"),
            "{cause}"
        );
    }
}
