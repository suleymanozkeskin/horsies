//! Parse JSON client configuration from TypeScript into `perennial_core::client`
//! boundary structs.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use perennial_core::client::{
    AppDatabaseManifest, ChildLaunchSettings, ChildProcessStartSettings, ClientConfigData,
    DatabaseSettings, DatabaseStepConnectionsSetting, IsolatedProcessesSettings, LogFormat,
    MetricsEndpoint, OtlpEndpoint, OtlpEndpointText, OutboxSchema, ParentCpu, PreloadImports,
    PreloadSettings, RecycleAboveMemory, RecycleAfterCount, RecycleSettings, RelayPollEveryMicros,
    RelayWakeManifest, SchedulerSettings, SendsAndStarts, SessionConnection, SharedProcessSettings,
    SharedProcessesSettings, TelemetrySettings, WorkerChoice, WorkerSettings,
    WorkflowPolicySettings,
};
use perennial_core::db::IdleClose;
use perennial_core::host::{AppCodec, ChildCommand};
use perennial_core::manifest::{core_database_url, DatabaseUrl};
use perennial_core::telemetry::listen::{ListenHost, ListenPort};
use perennial_core::worker_manifest::{ChildProgram, WorkerLogLevel};
use serde::Deserialize;

use crate::process_core::worker_end::self_stop_exit;

#[derive(Debug, Deserialize)]
pub struct ClientConfigDto {
    pub database: DatabaseDto,
    #[serde(default)]
    pub app_databases: BTreeMap<String, AppDatabaseDto>,
    pub worker: Option<WorkerDto>,
    pub scheduler: Option<SchedulerDto>,
    pub telemetry: TelemetryDto,
    pub sends_and_starts_allowed: bool,
    /// The bound of one app call in whole microseconds (`giveUpAfter` of the app); `null`: the app names none, so the
    /// core's default holds. A bound of 0 is one try.
    pub give_up_after_micros: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub struct DatabaseDto {
    pub url: DatabaseUrl,
    pub pooler_session_url: Option<DatabaseUrl>,
    pub pool_size: u32,
    pub acquire_timeout_us: u64,
    pub recycle_after_us: u64,
    pub close_idle_after: IdleCloseDto,
    pub tcp_user_timeout_us: u64,
    #[serde(default)]
    pub log_statements: bool,
}

/// When a pool closes an idle connection.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IdleCloseDto {
    Never,
    After { wait_us: u64 },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind")]
pub enum AppDatabaseDto {
    #[serde(rename = "SAME_AS_ENGINE_DATABASE")]
    SameAsEngineDatabase,
    #[serde(rename = "SEPARATE")]
    Separate {
        url: DatabaseUrl,
        schema: String,
        relay_wake: RelayWakeDto,
    },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind")]
pub enum RelayWakeDto {
    #[serde(rename = "LISTEN_ON_DATABASE_URL")]
    ListenOnDatabaseUrl,
    #[serde(rename = "LISTEN_ON_SESSION_URL")]
    ListenOnSessionUrl { session_url: DatabaseUrl },
    #[serde(rename = "POLL")]
    Poll { every_micros: u64 },
}

/// The worker of the config. It serves every queue of the definitions: the
/// queues are part of the definitions bundle, never of the worker.
#[derive(Debug, Deserialize)]
pub struct WorkerDto {
    pub name: String,
    pub launch: ChildLaunchDto,
    pub isolated: Option<IsolatedDto>,
    pub shared_async: Option<SharedDto>,
    pub shared_thread: Option<SharedDto>,
    pub workflows: Option<WorkflowPolicyDto>,
    pub prefetch_buffer: u32,
    pub child_process_start_timeout_us: Option<u64>,
    pub claim_lease_us: u64,
    pub beat_interval_us: u64,
    pub self_stop_after_us: u64,
    pub liveness_margin_us: u64,
    pub shutdown_wait_limit_us: u64,
    pub parent_cpu: String,
}

#[derive(Debug, Deserialize)]
pub struct IsolatedDto {
    pub count: u32,
    pub recycle_after_count: Option<u32>,
    pub recycle_above_memory_bytes: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub struct SharedDto {
    pub count: u32,
    pub seats_per_process: u32,
    pub max_drain_time_us: u64,
    pub database_step_connections: Option<u32>,
    pub recycle_after_count: Option<u32>,
    pub recycle_above_memory_bytes: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub struct WorkflowPolicyDto {
    pub wake_up_crash_limit: u32,
    pub wake_up_time_limit_us: u64,
    pub wake_up_time_slice_us: u64,
    pub linger_us: u64,
}

#[derive(Debug, Deserialize)]
pub struct ChildLaunchDto {
    pub command: ChildCommandDto,
    pub preload: Option<PreloadDto>,
    pub log_level: String,
}

#[derive(Debug, Deserialize)]
pub struct ChildCommandDto {
    pub program: String,
    pub args: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct PreloadDto {
    pub imports: String,
    pub command: ChildCommandDto,
}

#[derive(Debug, Deserialize)]
pub struct SchedulerDto {
    pub check_interval_us: u64,
}

#[derive(Debug, Deserialize)]
pub struct TelemetryDto {
    pub logs: String,
    pub metrics: Option<MetricsEndpointDto>,
    pub otlp_trace: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct MetricsEndpointDto {
    pub host: ListenHost,
    pub port: ListenPort,
}

/// Parse a JSON client configuration string into `ClientConfigData`.
pub fn parse_client_config_json(json: &str, codec: AppCodec) -> Result<ClientConfigData, String> {
    let dto: ClientConfigDto =
        serde_json::from_str(json).map_err(|err| format!("invalid client config JSON: {err}"))?;
    convert_client_config(dto, codec)
}

/// Parse a JSON database configuration string into `DatabaseSettings`.
pub fn parse_database_settings_json(json: &str) -> Result<DatabaseSettings, String> {
    let dto: DatabaseDto = serde_json::from_str(json)
        .map_err(|err| format!("invalid database settings JSON: {err}"))?;
    Ok(convert_database_settings(dto))
}

fn convert_client_config(
    dto: ClientConfigDto,
    codec: AppCodec,
) -> Result<ClientConfigData, String> {
    let database = convert_database_settings(dto.database);
    let app_databases = convert_app_databases(dto.app_databases)?;
    let worker = match dto.worker {
        Some(w) => WorkerChoice::Worker(Box::new(convert_worker_settings(w)?)),
        None => WorkerChoice::NoWorker,
    };
    let scheduler = match dto.scheduler {
        Some(s) => SchedulerSettings::RunScheduler {
            check_interval: Duration::from_micros(s.check_interval_us),
        },
        None => SchedulerSettings::NoScheduler,
    };
    let telemetry = convert_telemetry_settings(dto.telemetry)?;
    let sends_and_starts = match dto.sends_and_starts_allowed {
        true => SendsAndStarts::Allowed,
        false => SendsAndStarts::TurnedOff,
    };
    Ok(ClientConfigData {
        database,
        app_databases,
        worker,
        scheduler,
        telemetry,
        codec,
        sends_and_starts,
        process_exit: self_stop_exit(),
        give_up_after: match dto.give_up_after_micros {
            Some(micros) => perennial_core::client::GiveUpAfter::from_micros(micros),
            None => perennial_core::client::GiveUpAfter::default(),
        },
        sites: perennial_core::client::ConfigSites::not_captured(),
    })
}

fn convert_database_settings(dto: DatabaseDto) -> DatabaseSettings {
    let url = core_database_url(dto.url.expose());
    let session = match dto.pooler_session_url {
        Some(session_url) => {
            SessionConnection::PoolerSessionUrl(core_database_url(session_url.expose()))
        }
        None => SessionConnection::SameAsDatabaseUrl,
    };
    DatabaseSettings {
        url,
        session,
        pool_size: dto.pool_size,
        acquire_timeout: Duration::from_micros(dto.acquire_timeout_us),
        recycle_after: Duration::from_micros(dto.recycle_after_us),
        close_idle_after: match dto.close_idle_after {
            IdleCloseDto::Never => IdleClose::Never,
            IdleCloseDto::After { wait_us } => IdleClose::After(Duration::from_micros(wait_us)),
        },
        tcp_user_timeout: Duration::from_micros(dto.tcp_user_timeout_us),
        log_statements: dto.log_statements,
    }
}

/// The app databases as the app declares them. The check of the core refuses
/// a name, a URL or a count outside its rule.
fn convert_app_databases(
    raw: BTreeMap<String, AppDatabaseDto>,
) -> Result<BTreeMap<String, AppDatabaseManifest>, String> {
    let mut entries = BTreeMap::new();
    for (name, dto) in raw {
        let manifest = match dto {
            AppDatabaseDto::SameAsEngineDatabase => AppDatabaseManifest::SameAsEngineDatabase,
            AppDatabaseDto::Separate {
                url,
                schema,
                relay_wake,
            } => {
                let parsed_schema = OutboxSchema::parse(&schema)
                    .map_err(|err| format!("app_databases[{name}].schema: {err}"))?;
                let wake = match relay_wake {
                    RelayWakeDto::ListenOnDatabaseUrl => RelayWakeManifest::ListenOnDatabaseUrl,
                    RelayWakeDto::ListenOnSessionUrl { session_url } => {
                        RelayWakeManifest::ListenOnSessionUrl {
                            session_url: core_database_url(session_url.expose()),
                        }
                    }
                    RelayWakeDto::Poll { every_micros } => {
                        let parsed = RelayPollEveryMicros::try_from(every_micros)
                            .map_err(|err| format!("relay poll every_micros: {err}"))?;
                        RelayWakeManifest::Poll {
                            every_micros: parsed,
                        }
                    }
                };
                AppDatabaseManifest::Separate {
                    database_url: core_database_url(url.expose()),
                    schema: parsed_schema,
                    relay_wake: wake,
                }
            }
        };
        let _prev = entries.insert(name, manifest);
    }
    Ok(entries)
}

fn convert_worker_settings(dto: WorkerDto) -> Result<WorkerSettings, String> {
    let launch = convert_child_launch(dto.launch)?;
    let mut settings = WorkerSettings::with_defaults(dto.name, launch);
    settings.isolated = match dto.isolated {
        Some(iso) => IsolatedProcessesSettings::Processes {
            count: iso.count,
            recycle: convert_recycle(iso.recycle_after_count, iso.recycle_above_memory_bytes),
        },
        None => IsolatedProcessesSettings::NoProcesses,
    };
    settings.shared_async = convert_shared(dto.shared_async);
    settings.shared_thread = convert_shared(dto.shared_thread);
    settings.workflows = match dto.workflows {
        Some(wp) => WorkflowPolicySettings::Policy {
            wake_up_crash_limit: wp.wake_up_crash_limit,
            wake_up_time_limit: Duration::from_micros(wp.wake_up_time_limit_us),
            wake_up_time_slice: Duration::from_micros(wp.wake_up_time_slice_us),
            linger: Duration::from_micros(wp.linger_us),
        },
        None => WorkflowPolicySettings::NoPolicy,
    };
    settings.prefetch_buffer = dto.prefetch_buffer;
    settings.child_process_start = match dto.child_process_start_timeout_us {
        Some(us) => ChildProcessStartSettings::Within(Duration::from_micros(us)),
        None => ChildProcessStartSettings::NoStart,
    };
    settings.claim_lease = Duration::from_micros(dto.claim_lease_us);
    settings.beat_interval = Duration::from_micros(dto.beat_interval_us);
    settings.self_stop_after = Duration::from_micros(dto.self_stop_after_us);
    settings.liveness_margin = Duration::from_micros(dto.liveness_margin_us);
    settings.shutdown_wait_limit = Duration::from_micros(dto.shutdown_wait_limit_us);
    settings.parent_cpu = match dto.parent_cpu.as_str() {
        "SHARED" => ParentCpu::Shared,
        "OWN_CORE" => ParentCpu::OwnCore,
        other => {
            return Err(format!(
                "invalid parent_cpu {other:?}: expected 'SHARED' or 'OWN_CORE'"
            ));
        }
    };
    Ok(settings)
}

fn convert_shared(dto: Option<SharedDto>) -> SharedProcessesSettings {
    match dto {
        Some(s) => SharedProcessesSettings::Processes(SharedProcessSettings {
            count: s.count,
            seats_per_process: s.seats_per_process,
            max_drain_time: Duration::from_micros(s.max_drain_time_us),
            database_step_connections: s.database_step_connections.map_or(
                DatabaseStepConnectionsSetting::FromDefinitions,
                DatabaseStepConnectionsSetting::PerProcess,
            ),
            recycle: convert_recycle(s.recycle_after_count, s.recycle_above_memory_bytes),
        }),
        None => SharedProcessesSettings::NoProcesses,
    }
}

fn convert_recycle(after_count: Option<u32>, above_memory_bytes: Option<u64>) -> RecycleSettings {
    RecycleSettings {
        after_count: match after_count {
            Some(n) => RecycleAfterCount::Attempts(n),
            None => RecycleAfterCount::NoLimit,
        },
        above_memory: match above_memory_bytes {
            Some(bytes) => RecycleAboveMemory::Bytes(bytes),
            None => RecycleAboveMemory::NoLimit,
        },
    }
}

fn convert_child_launch(dto: ChildLaunchDto) -> Result<ChildLaunchSettings, String> {
    let command = convert_command(dto.command);
    let preload = match dto.preload {
        None => PreloadSettings::NoPreload,
        Some(p) => {
            let imports = match p.imports.as_str() {
                "LIBRARY" => PreloadImports::Library,
                "APP" => PreloadImports::App,
                other => return Err(format!("unknown preload imports {other:?}")),
            };
            PreloadSettings::Preload {
                imports,
                command: convert_command(p.command),
            }
        }
    };
    let log_level = match dto.log_level.as_str() {
        "DEBUG" => WorkerLogLevel::Debug,
        "INFO" => WorkerLogLevel::Info,
        "WARNING" => WorkerLogLevel::Warning,
        "ERROR" => WorkerLogLevel::Error,
        "CRITICAL" => WorkerLogLevel::Critical,
        other => return Err(format!("unknown worker log_level {other:?}")),
    };
    Ok(ChildLaunchSettings {
        command,
        program: ChildProgram::Host,
        preload,
        log_level,
    })
}

fn convert_command(dto: ChildCommandDto) -> ChildCommand {
    ChildCommand {
        program: PathBuf::from(dto.program),
        args: dto.args.into_iter().map(Into::into).collect(),
    }
}

fn convert_telemetry_settings(dto: TelemetryDto) -> Result<TelemetrySettings, String> {
    let logs = match dto.logs.as_str() {
        "TEXT" => LogFormat::Text,
        "JSON" => LogFormat::Json,
        other => return Err(format!("unknown logs format {other:?}")),
    };
    let metrics = match dto.metrics {
        None => MetricsEndpoint::NoMetricsEndpoint,
        Some(endpoint) => MetricsEndpoint::ListenAddress {
            host: endpoint.host,
            port: endpoint.port,
        },
    };
    let otlp_trace = match dto.otlp_trace {
        None => OtlpEndpoint::Off,
        Some(text) => OtlpEndpoint::Endpoint(
            OtlpEndpointText::new(text).map_err(|err| format!("otlp_trace: {err}"))?,
        ),
    };
    Ok(TelemetrySettings {
        logs,
        metrics,
        otlp_trace,
    })
}

#[cfg(test)]
mod tests {
    use perennial_core::client::{ExitDrain, ProcessExit};

    use super::*;

    #[test]
    fn parses_minimal_producer_config() {
        let json = r#"{
            "database": {
                "url": "postgresql://postgres@127.0.0.1:55433/postgres",
                "pooler_session_url": null,
                "pool_size": 10,
                "acquire_timeout_us": 5000000,
                "recycle_after_us": 1800000000,
                "close_idle_after": { "kind": "NEVER" },
                "tcp_user_timeout_us": 30000000
            },
            "app_databases": {},
            "worker": null,
            "scheduler": null,
            "telemetry": { "logs": "TEXT", "metrics": null, "otlp_trace": null },
            "sends_and_starts_allowed": true,
            "give_up_after_micros": null
        }"#;
        let parsed =
            parse_client_config_json(json, AppCodec::PlainValues).expect("minimal config parses");
        assert!(matches!(parsed.worker, WorkerChoice::NoWorker));
        assert_eq!(parsed.database.close_idle_after, IdleClose::Never);
        assert!(matches!(parsed.scheduler, SchedulerSettings::NoScheduler));
        assert!(matches!(parsed.sends_and_starts, SendsAndStarts::Allowed));
        assert_eq!(
            parsed.give_up_after,
            perennial_core::client::GiveUpAfter::default()
        );
        // A worker that stops itself writes its log, then ends its process.
        assert!(matches!(
            parsed.process_exit,
            ProcessExit::Immediate(ExitDrain::WithHost(_))
        ));
    }

    /// A later print of the config can show no password: each URL masks itself.
    #[test]
    fn the_debug_form_of_the_config_shows_no_password_of_any_url() {
        let json = r#"{
            "database": {
                "url": "postgresql://u:SECRET1@h/d",
                "pooler_session_url": "postgresql://u:p@SECRET2@h/d",
                "pool_size": 10,
                "acquire_timeout_us": 5000000,
                "recycle_after_us": 1800000000,
                "close_idle_after": { "kind": "NEVER" },
                "tcp_user_timeout_us": 30000000
            },
            "app_databases": {
                "orders": {
                    "kind": "SEPARATE",
                    "url": "postgresql://h/orders?password=SECRET3",
                    "schema": "public",
                    "relay_wake": {
                        "kind": "LISTEN_ON_SESSION_URL",
                        "session_url": "host=h password=SECRET4"
                    }
                }
            },
            "worker": null,
            "scheduler": null,
            "telemetry": { "logs": "TEXT", "metrics": null, "otlp_trace": null },
            "sends_and_starts_allowed": true,
            "give_up_after_micros": null
        }"#;
        let config: ClientConfigDto = serde_json::from_str(json).expect("the config parses");
        let shown = format!("{config:?}");
        assert!(!shown.contains("SECRET"), "{shown}");
        assert_eq!(shown.matches("***").count(), 4, "{shown}");
    }

    #[test]
    fn the_give_up_after_of_the_app_reaches_the_client_config_and_zero_is_one_try() {
        for micros in [0_u64, 2_500_000] {
            let json = format!(
                r#"{{
                "database": {{
                    "url": "postgresql://postgres@127.0.0.1:55433/postgres",
                    "pooler_session_url": null,
                    "pool_size": 10,
                    "acquire_timeout_us": 5000000,
                    "recycle_after_us": 1800000000,
                    "close_idle_after": {{ "kind": "AFTER", "wait_us": 600000000 }},
                    "tcp_user_timeout_us": 30000000
                }},
                "app_databases": {{}},
                "worker": null,
                "scheduler": null,
                "telemetry": {{ "logs": "TEXT", "metrics": null, "otlp_trace": null }},
                "sends_and_starts_allowed": true,
                "give_up_after_micros": {micros}
            }}"#
            );
            let parsed = parse_client_config_json(&json, AppCodec::PlainValues)
                .expect("a config with a give_up_after parses");
            assert_eq!(
                parsed.give_up_after,
                perennial_core::client::GiveUpAfter::from_micros(micros)
            );
        }
    }
}
