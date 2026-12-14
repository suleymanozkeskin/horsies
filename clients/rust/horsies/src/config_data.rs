//! The v9 `Config` as the core's `ClientConfigData`, and the worker manifest of the v9 `Worker`.
//!
//! The worker manifest is the one place where this client writes JSON for the core: `worker_manifest_json` holds every
//! field of it. A typed constructor in the core replaces that function and nothing else.

use std::collections::BTreeMap;
use std::time::Duration;

use horsies_core::client::{
    AppDatabasesManifest, ClientConfigData, DatabaseSettings, LogFormat as CoreLogFormat,
    MetricsPort, OtlpEndpoint, OtlpEndpointText, SendsAndStarts, SessionConnection,
    TelemetrySettings, WorkerChoice,
};
use horsies_core::host::{AppCodec, ChildCommand};
use horsies_core::manifest::core_database_url;
use horsies_core::worker_manifest::{parse_worker_manifest, SchedulerChoice};
use serde_json::{json, Value as Json};

use crate::app::{Config, Database, LogFormat, Worker};
use crate::registry::{Registry, RetentionPeriods};

/// Why a config value is refused: the text that names the field and the cause.
#[derive(Debug, Clone)]
pub(crate) struct ConfigRefusal {
    pub(crate) subject: String,
    pub(crate) detail: String,
}

impl ConfigRefusal {
    pub(crate) fn new(subject: &str, detail: impl Into<String>) -> ConfigRefusal {
        ConfigRefusal {
            subject: subject.to_owned(),
            detail: detail.into(),
        }
    }
}

fn milliseconds(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// The database settings of `database`: the v9 defaults where the call set nothing.
fn database_settings(database: &Database) -> Result<DatabaseSettings, ConfigRefusal> {
    let mut settings = DatabaseSettings::with_defaults(core_database_url(&database.url));
    if let Some(size) = database.pool_size {
        settings.pool_size = size;
    }
    if let Some(timeout) = database.acquire_timeout {
        settings.acquire_timeout = timeout;
    }
    if let Some(age) = database.recycle_after {
        settings.recycle_after = age;
    }
    if let Some(timeout) = database.tcp_user_timeout {
        settings.tcp_user_timeout = timeout;
    }
    if let Some(url) = &database.pooler_session_url {
        settings.session = SessionConnection::PoolerSessionUrl(core_database_url(url));
    }
    Ok(settings)
}

fn telemetry_settings(config: &Config) -> Result<TelemetrySettings, ConfigRefusal> {
    let telemetry = &config.telemetry;
    let metrics = match telemetry.metrics_port.and_then(std::num::NonZeroU16::new) {
        Some(port) => MetricsPort::Port(port),
        None => MetricsPort::Off,
    };
    let otlp_trace = match &telemetry.otlp_trace_endpoint {
        None => OtlpEndpoint::Off,
        Some(text) => match OtlpEndpointText::new(text.clone()) {
            Ok(endpoint) => OtlpEndpoint::Endpoint(endpoint),
            Err(refused) => {
                return Err(ConfigRefusal::new(
                    "telemetry.otlp_trace_endpoint",
                    refused.to_string(),
                ))
            }
        },
    };
    Ok(TelemetrySettings {
        logs: match telemetry.logs {
            LogFormat::Text => CoreLogFormat::Text,
            LogFormat::Json => CoreLogFormat::Json,
        },
        metrics,
        otlp_trace,
    })
}

/// The core config of `config`. `codec` is the codec of the app (the v9 value codec, or plain values).
pub(crate) fn client_config_data(
    config: &Config,
    registry: &Registry,
    codec: AppCodec,
    child: &ChildCommand,
) -> Result<ClientConfigData, ConfigRefusal> {
    let worker = match &config.worker {
        None => WorkerChoice::NoWorker,
        Some(worker) => {
            WorkerChoice::Worker(Box::new(worker_manifest(config, worker, registry, child)?))
        }
    };
    let app_databases = AppDatabasesManifest::try_from(BTreeMap::new())
        .map_err(|refused| ConfigRefusal::new("app_database", refused.to_string()))?;
    Ok(ClientConfigData {
        database: database_settings(&config.database)?,
        app_databases,
        worker,
        scheduler: match &config.scheduler {
            None => SchedulerChoice::NoScheduler,
            Some(_) => SchedulerChoice::NoScheduler,
        },
        telemetry: telemetry_settings(config)?,
        codec,
        sends_and_starts: match config.sends_and_starts_allowed {
            true => SendsAndStarts::Allowed,
            false => SendsAndStarts::TurnedOff,
        },
    })
}

fn whole_days(subject: &str, duration: Duration) -> Result<u32, ConfigRefusal> {
    const DAY: u64 = 24 * 60 * 60;
    match duration.subsec_nanos() == 0 && duration.as_secs() % DAY == 0 {
        true => u32::try_from(duration.as_secs() / DAY)
            .map_err(|_| ConfigRefusal::new(subject, "above 32 bits of days")),
        false => Err(ConfigRefusal::new(
            subject,
            "a whole number of days is required",
        )),
    }
}

fn recycle_memory(bytes: Option<u64>) -> Json {
    const MEGABYTE: u64 = 1_048_576;
    match bytes {
        None => json!({"kind": "NO_LIMIT"}),
        Some(bytes) => json!({"kind": "MEGABYTES", "mb": bytes.div_ceil(MEGABYTE)}),
    }
}

fn recycle_tasks(attempts: Option<u32>) -> Json {
    match attempts {
        None => json!({"kind": "NO_LIMIT"}),
        Some(attempts) => json!({"kind": "TASKS", "tasks": attempts}),
    }
}

/// The profile of the worker: its three groups of child processes.
fn profile_json(worker: &Worker) -> Json {
    let isolated = match &worker.isolated {
        None => json!({"kind": "NO_CHILDREN"}),
        Some(group) => json!({
            "kind": "CHILDREN",
            "count": group.count,
            "recycle": {"after": recycle_tasks(group.recycle_after_count), "above": recycle_memory(group.recycle_above_memory_bytes)},
            "pool": {"min_size": 0, "max_size": 1, "pre_ping": false},
        }),
    };
    let shared_async = match &worker.shared_async {
        None => json!({"kind": "NO_CHILDREN"}),
        Some(group) => json!({
            "kind": "CHILDREN",
            "count": group.spec.count,
            "seats": group.spec.seats_per_process,
            "recycle": {"after_per_seat": recycle_tasks(group.recycle_after_count), "above": recycle_memory(group.recycle_above_memory_bytes)},
            "pool": {"min_size": 0, "max_size": {"kind": "FROM_SEATS"}, "pre_ping": false},
            "executor": {"kind": "FROM_SEATS"},
            "max_drain_time_ms": milliseconds(group.spec.max_drain_time),
            "database_step_connections": group.database_step_connections,
        }),
    };
    let shared_thread = match &worker.shared_thread {
        None => json!({"kind": "NO_CHILDREN"}),
        Some(group) => json!({
            "kind": "CHILDREN",
            "count": group.spec.count,
            "seats": group.spec.seats_per_process,
            "recycle": {"after_per_seat": recycle_tasks(group.recycle_after_count), "above": recycle_memory(group.recycle_above_memory_bytes)},
            "pool": {"min_size": 0, "max_size": {"kind": "FROM_SEATS"}, "pre_ping": false},
            "max_drain_time_ms": milliseconds(group.spec.max_drain_time),
            "database_step_connections": group.database_step_connections,
        }),
    };
    let seats = worker.isolated.as_ref().map_or(0, |group| group.count)
        + worker
            .shared_async
            .as_ref()
            .map_or(0, |group| group.spec.count * group.spec.seats_per_process)
        + worker
            .shared_thread
            .as_ref()
            .map_or(0, |group| group.spec.count * group.spec.seats_per_process);
    json!({
        "isolated": isolated,
        "shared_async": shared_async,
        "shared_thread": shared_thread,
        "pool": {"max_size": {"kind": "FROM_SEATS"}},
        "claim": {
            "per_queue_per_pass": {"kind": "TASKS", "tasks": seats.max(1)},
            "claimed_per_worker": {"kind": "NO_LIMIT"},
        },
        "drain_timeout_ms": 5000,
        "preload": "NO_PRELOAD",
        "parent_cpu": "SHARED",
    })
}

fn queues_json(registry: &Registry) -> Json {
    let queues = registry.queues();
    match queues.is_empty() {
        true => json!({"kind": "DEFAULT"}),
        false => json!({
            "kind": "CUSTOM",
            "queues": queues.iter().map(|queue| {
                json!({
                    "name": queue.name(),
                    "priority": queue.priority(),
                    "max_concurrency": match queue.cap_limit() {
                        None => json!({"kind": "NO_LIMIT"}),
                        Some(limit) => json!({"kind": "TASKS", "tasks": limit}),
                    },
                })
            }).collect::<Vec<Json>>(),
        }),
    }
}

fn retention_json(worker: &Worker, periods: &RetentionPeriods) -> Result<Json, ConfigRefusal> {
    let cluster = &worker.cluster;
    Ok(json!({
        "worker_snapshot_days": whole_days("cluster.worker_snapshots", cluster.worker_snapshots)?,
        "incident_record_days": whole_days("cluster.incident_records", cluster.incident_records)?,
        "request_record_days": whole_days("cluster.repeat_records", cluster.repeat_records)?,
        "retention_periods": periods.days(),
        "queue_retention": {},
        "partition_maintenance_interval_seconds": 900,
        "retention_sweep_interval_seconds": 300,
        "retention_delete_batch_size": 500,
    }))
}

/// The worker manifest document of `worker`, as the text that `parse_worker_manifest` reads.
fn worker_manifest_json(
    config: &Config,
    worker: &Worker,
    registry: &Registry,
    child: &ChildCommand,
) -> Result<Json, ConfigRefusal> {
    let database = &config.database;
    let periods = registry.retention_periods();
    let crash_limit = worker
        .workflows
        .as_ref()
        .map(|policy| policy.wake_up_crash_limit);
    let policy = worker.workflows.as_ref();
    Ok(json!({
        "manifest_version": 1,
        "database": {
            "database_url": database.url,
            "session_database": match &database.pooler_session_url {
                None => json!({"kind": "SAME_AS_DATABASE_URL"}),
                Some(url) => json!({"kind": "PGBOUNCER_SESSION", "url": url}),
            },
            "pool_pre_ping": true,
            "worker_pool_pre_ping": false,
            "pool_timeout_seconds": database.acquire_timeout.unwrap_or(Duration::from_secs(30)).as_secs(),
            "pool_recycle": {"kind": "AFTER_SECONDS", "seconds": database.recycle_after.unwrap_or(Duration::from_secs(1800)).as_secs()},
            "echo": false,
            "tcp_keepalives": {"kind": "ON", "idle_seconds": 30, "interval_seconds": 10, "probes": 3},
            "tcp_user_timeout": {"kind": "AFTER", "milliseconds": milliseconds(database.tcp_user_timeout.unwrap_or(Duration::from_secs(30)))},
        },
        "send": {"retain_rerun_input_default": false},
        "profiles": {"worker": profile_json(worker)},
        "profile": {"kind": "NAMED", "name": "worker"},
        "metrics_endpoint": {"kind": "NO_METRICS_ENDPOINT"},
        "claim": {
            "queues": queues_json(registry),
            "prefetch_buffer": worker.prefetch_buffer,
            "claim_lease": {"kind": "WORKER_DEFAULT"},
            "max_claim_renew_age_ms": 180_000,
            "cluster_wide_cap": match worker.cluster.cluster_cap {
                crate::definitions::Cap::Unlimited => json!({"kind": "NO_LIMIT"}),
                crate::definitions::Cap::AtMost(limit) => json!({"kind": "TASKS", "tasks": limit}),
            },
        },
        "recovery": {
            "beat_interval_ms": milliseconds(worker.beat_interval),
            "self_stop_after_ms": milliseconds(worker.self_stop_after),
            "liveness_margin_ms": milliseconds(worker.liveness_margin),
            "claim_lease_ms": milliseconds(worker.claim_lease),
            "shutdown_wait_limit_ms": milliseconds(worker.shutdown_wait_limit),
            "wake_up_crash_limit": match crash_limit {
                Some(limit) => json!({"kind": "LIMIT", "limit": limit}),
                None => json!({"kind": "LIMIT", "limit": 1}),
            },
            "wake_up_time_limit_ms": milliseconds(policy.map_or(Duration::from_secs(60), |p| p.wake_up_time_limit)),
            "wake_up_time_slice_ms": milliseconds(policy.map_or(Duration::from_secs(10), |p| p.wake_up_time_slice)),
            "wake_up_linger_ms": milliseconds(policy.map_or(Duration::from_secs(2), |p| p.linger)),
            "check_interval_ms": 30_000,
            "worker_state_snapshot_interval_ms": 15_000,
        },
        "retention": retention_json(worker, &periods)?,
        "payload": {
            "warn_bytes": {"kind": "BYTES", "bytes": 1_048_576},
            "reject_bytes": {"kind": "NO_LIMIT"},
        },
        "idempotency_key_horizon": 86_400_000_000_u64,
        "handlers": {"kind": "NO_HANDLERS"},
        "worker_ended_spans": "NO_SPANS",
        "child_launch": {
            "command": {
                "program": child.program.to_string_lossy(),
                "args": child.args.iter().map(|arg| arg.to_string_lossy()).collect::<Vec<_>>(),
            },
            "preload": {"kind": "NO_PRELOAD_PROGRAM"},
            "program": {"kind": "HOST"},
            "log_level": "INFO",
            "start_hook": {"kind": "NO_START_HOOK"},
        },
        "app_databases": {},
        "scheduler": {"kind": "NO_SCHEDULER"},
    }))
}

fn worker_manifest(
    config: &Config,
    worker: &Worker,
    registry: &Registry,
    child: &ChildCommand,
) -> Result<horsies_core::worker_manifest::WorkerManifest, ConfigRefusal> {
    let document = worker_manifest_json(config, worker, registry, child)?;
    parse_worker_manifest(&document.to_string())
        .map_err(|refused| ConfigRefusal::new("worker", refused.to_string()))
}
