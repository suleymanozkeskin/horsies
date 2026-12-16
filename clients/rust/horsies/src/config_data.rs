//! The v9 `Config` as the core's typed `ClientConfigData` and `WorkerSettings`.

use std::collections::BTreeMap;

use horsies_core::client::{
    AppDatabaseManifest, AppDatabasesManifest, ChildLaunchSettings, ChildProcessStartSettings,
    ClientConfigData, DatabaseSettings, IsolatedProcessesSettings, LogFormat as CoreLogFormat,
    MetricsPort, OtlpEndpoint, OtlpEndpointText, OutboxSchema, ParentCpu as CoreParentCpu,
    PreloadSettings, ProcessExit, QueueCapSettings, QueueSettings, RecycleAboveMemory,
    RecycleAfterCount, RecycleSettings, RelayPollEveryMicros, RelayWakeManifest, SchedulerSettings,
    SendsAndStarts, SessionConnection, SharedProcessSettings, SharedProcessesSettings,
    TelemetrySettings, WorkerChoice, WorkerSettings, WorkflowPolicySettings,
};
use horsies_core::host::{AppCodec, ChildCommand};
use horsies_core::manifest::core_database_url;
use horsies_core::worker_manifest::{ChildProgram, WorkerLogLevel};

use crate::app::{AppDatabase, Config, Database, LogFormat, ParentCpu, RelayWake, Worker};
use crate::registry::Registry;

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

/// The database settings of `database`: the v9 defaults where the call set nothing.
fn database_settings(database: &Database) -> DatabaseSettings {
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
    settings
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

fn app_databases_manifest(
    databases: &[AppDatabase],
) -> Result<AppDatabasesManifest, ConfigRefusal> {
    let mut entries: BTreeMap<String, AppDatabaseManifest> = BTreeMap::new();
    for db in databases {
        let subject = format!("app_database.{}", db.name);
        if entries.contains_key(&db.name) {
            return Err(ConfigRefusal::new(
                &subject,
                format!("app database '{}' is declared twice", db.name),
            ));
        }
        let schema = match &db.schema {
            None => OutboxSchema::public(),
            Some(name) => OutboxSchema::parse(name)
                .map_err(|refused| ConfigRefusal::new(&subject, refused.to_string()))?,
        };
        let relay_wake = match &db.relay_wake {
            RelayWake::ListenOnDatabaseUrl => RelayWakeManifest::ListenOnDatabaseUrl,
            RelayWake::ListenOnSessionUrl(url) => RelayWakeManifest::ListenOnSessionUrl {
                session_url: core_database_url(url),
            },
            RelayWake::Poll(interval) => {
                if interval.subsec_nanos() % 1_000 != 0 {
                    return Err(ConfigRefusal::new(
                        &subject,
                        "relay poll interval has a part below one microsecond",
                    ));
                }
                let micros = u64::try_from(interval.as_micros()).map_err(|_| {
                    ConfigRefusal::new(&subject, "relay poll interval is above bound")
                })?;
                let every_micros = RelayPollEveryMicros::try_from(micros)
                    .map_err(|refused| ConfigRefusal::new(&subject, refused.to_string()))?;
                RelayWakeManifest::Poll { every_micros }
            }
        };
        entries.insert(
            db.name.clone(),
            AppDatabaseManifest::Separate {
                database_url: core_database_url(&db.url),
                schema,
                relay_wake,
            },
        );
    }
    AppDatabasesManifest::try_from(entries)
        .map_err(|refused| ConfigRefusal::new("app_database", refused.to_string()))
}

fn recycle_settings(after_count: Option<u32>, above_memory: Option<u64>) -> RecycleSettings {
    RecycleSettings {
        after_count: match after_count {
            None => RecycleAfterCount::NoLimit,
            Some(attempts) => RecycleAfterCount::Attempts(attempts),
        },
        above_memory: match above_memory {
            None => RecycleAboveMemory::NoLimit,
            Some(bytes) => RecycleAboveMemory::Bytes(bytes),
        },
    }
}

fn worker_settings(worker: &Worker, registry: &Registry, child: &ChildCommand) -> WorkerSettings {
    let queues = registry
        .queues()
        .iter()
        .map(|queue| QueueSettings {
            name: queue.name().to_owned(),
            priority: u32::from(queue.priority()),
            cap: match queue.cap_limit() {
                None => QueueCapSettings::Unlimited,
                Some(limit) => QueueCapSettings::AtMost(limit),
            },
        })
        .collect();
    let launch = ChildLaunchSettings {
        command: child.clone(),
        program: ChildProgram::Host,
        preload: PreloadSettings::NoPreload,
        log_level: WorkerLogLevel::Info,
    };
    let mut settings = WorkerSettings::with_defaults(worker.name.clone(), queues, launch);
    settings.isolated = match &worker.isolated {
        None => IsolatedProcessesSettings::NoProcesses,
        Some(group) => IsolatedProcessesSettings::Processes {
            count: group.count,
            recycle: recycle_settings(group.recycle_after_count, group.recycle_above_memory_bytes),
        },
    };
    settings.shared_async = match &worker.shared_async {
        None => SharedProcessesSettings::NoProcesses,
        Some(group) => SharedProcessesSettings::Processes(SharedProcessSettings {
            count: group.spec.count,
            seats_per_process: group.spec.seats_per_process,
            max_drain_time: group.spec.max_drain_time,
            database_step_connections: group.database_step_connections,
            recycle: recycle_settings(group.recycle_after_count, group.recycle_above_memory_bytes),
        }),
    };
    settings.shared_thread = match &worker.shared_thread {
        None => SharedProcessesSettings::NoProcesses,
        Some(group) => SharedProcessesSettings::Processes(SharedProcessSettings {
            count: group.spec.count,
            seats_per_process: group.spec.seats_per_process,
            max_drain_time: group.spec.max_drain_time,
            database_step_connections: group.database_step_connections,
            recycle: recycle_settings(group.recycle_after_count, group.recycle_above_memory_bytes),
        }),
    };
    settings.workflows = match &worker.workflows {
        None => WorkflowPolicySettings::NoPolicy,
        Some(policy) => WorkflowPolicySettings::Policy {
            wake_up_crash_limit: policy.wake_up_crash_limit,
            wake_up_time_limit: policy.wake_up_time_limit,
            wake_up_time_slice: policy.wake_up_time_slice,
            linger: policy.linger,
        },
    };
    settings.prefetch_buffer = worker.prefetch_buffer;
    settings.child_process_start = match &worker.child_process_start {
        None => ChildProcessStartSettings::NoStart,
        Some(start) => ChildProcessStartSettings::Within(start.max_duration),
    };
    settings.claim_lease = worker.claim_lease;
    settings.beat_interval = worker.beat_interval;
    settings.self_stop_after = worker.self_stop_after;
    settings.liveness_margin = worker.liveness_margin;
    settings.shutdown_wait_limit = worker.shutdown_wait_limit;
    settings.parent_cpu = match worker.parent_cpu {
        ParentCpu::Shared => CoreParentCpu::Shared,
        ParentCpu::OwnCore => CoreParentCpu::OwnCore,
    };
    settings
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
        Some(worker) => WorkerChoice::Worker(Box::new(worker_settings(worker, registry, child))),
    };
    let scheduler = match &config.scheduler {
        None => SchedulerSettings::NoScheduler,
        Some(scheduler) => SchedulerSettings::RunScheduler {
            check_interval: scheduler.check_interval,
        },
    };
    Ok(ClientConfigData {
        database: database_settings(&config.database),
        app_databases: app_databases_manifest(&config.app_databases)?,
        worker,
        scheduler,
        telemetry: telemetry_settings(config)?,
        codec,
        sends_and_starts: match config.sends_and_starts_allowed {
            true => SendsAndStarts::Allowed,
            false => SendsAndStarts::TurnedOff,
        },
        process_exit: ProcessExit::Standard,
        give_up_after: horsies_core::client::GiveUpAfter::default(),
    })
}
