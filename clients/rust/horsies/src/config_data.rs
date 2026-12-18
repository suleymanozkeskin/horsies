//! The `Config` as the core's typed `ClientConfigData` and `WorkerSettings`.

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

use crate::client::{AppDatabase, Config, Database, LogFormat, ParentCpu, RelayWake, Worker};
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

/// The database settings of `database`: the defaults where the call set nothing.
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
    let metrics = match telemetry.metrics_port {
        None => MetricsPort::Off,
        Some(port) => match std::num::NonZeroU16::new(port) {
            Some(port) => MetricsPort::Port(port),
            None => {
                return Err(ConfigRefusal::new(
                    "telemetry.metrics_port",
                    "metrics_port is 0; it is 1 to 65535",
                ));
            }
        },
    };
    let otlp_trace = match &telemetry.otlp_trace_endpoint {
        None => OtlpEndpoint::Off,
        Some(text) => match OtlpEndpointText::new(text.clone()) {
            Ok(endpoint) => OtlpEndpoint::Endpoint(endpoint),
            Err(refused) => {
                return Err(ConfigRefusal::new(
                    "telemetry.otlp_trace_endpoint",
                    refused.to_string(),
                ));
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

/// The core config of `config`. `codec` is the codec of the app (the value codec, or plain values).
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
        give_up_after: give_up_after_of(config)?,
    })
}

/// The `give_up_after` of the config in whole microseconds, or the default of the core when the config sets none.
fn give_up_after_of(config: &Config) -> Result<horsies_core::client::GiveUpAfter, ConfigRefusal> {
    match config.give_up_after {
        None => Ok(horsies_core::client::GiveUpAfter::default()),
        Some(bound) => horsies_core::client::GiveUpAfter::new(bound)
            .map_err(|refused| ConfigRefusal::new("give_up_after", refused.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use horsies_core::host::RegisteredTask;

    use super::*;
    use crate::client::{
        ChildProcessStart, IsolatedProcesses, Scheduler, SharedAsyncProcesses, SharedProcessSpec,
        Telemetry, WorkflowPolicy,
    };
    use crate::definitions::{ExecutionKind, OnStopRequest, Queue, Retention};
    use crate::registry::{ExecutionData, RetryData, RetryPolicy, TaskEntry, TaskSpecData};

    const URL: &str = "postgresql://postgres@127.0.0.1:55433/unused_config_data_test";

    fn child() -> ChildCommand {
        ChildCommand {
            program: "/bin/true".into(),
            args: Vec::new(),
        }
    }

    fn convert(config: &Config) -> Result<ClientConfigData, ConfigRefusal> {
        client_config_data(config, &Registry::new(), AppCodec::PlainValues, &child())
    }

    fn accepted(config: &Config) -> ClientConfigData {
        convert(config).expect("the config converts")
    }

    fn refusal(config: &Config) -> ConfigRefusal {
        match convert(config) {
            Err(refused) => refused,
            Ok(_) => panic!("the config was accepted"),
        }
    }

    fn base() -> Config {
        Config::new(Database::new(URL))
    }

    fn registry_with_queues(queues: &[Queue]) -> Registry {
        let mut registry = Registry::new();
        for (index, queue) in queues.iter().enumerate() {
            registry.tasks.push(TaskEntry {
                name: ["first", "second", "third"][index],
                blocking: false,
                spec: TaskSpecData {
                    execution: ExecutionData {
                        queue: *queue,
                        kind: ExecutionKind::SharedAsync,
                        cancel_grace: Some(Duration::from_secs(5)),
                        on_stop_request: OnStopRequest::KillAfterGrace,
                    },
                    timeout: Duration::from_secs(30),
                    retry: RetryData {
                        policy: RetryPolicy::NoRetry,
                        on_errors: Vec::new(),
                        on_built_in: Vec::new(),
                    },
                    retention: Retention::days(7),
                    published: Vec::new(),
                    run_limit: None,
                },
                error_codes: &[],
                body: Arc::new(|_specs| -> RegisteredTask {
                    unimplemented!("a body is not run in this test")
                }),
                input_type_check: crate::bodies::json_type_check::<String>(),
                outcome_type_check: crate::bodies::json_type_check::<String>(),
            });
        }
        registry
    }

    #[test]
    fn a_config_with_only_a_database_has_no_worker_no_scheduler_and_allows_sends() {
        let data = accepted(&base());
        assert!(matches!(data.worker, WorkerChoice::NoWorker));
        assert!(matches!(data.scheduler, SchedulerSettings::NoScheduler));
        assert!(matches!(data.sends_and_starts, SendsAndStarts::Allowed));
        assert!(matches!(data.process_exit, ProcessExit::Standard));
        assert!(matches!(data.codec, AppCodec::PlainValues));
    }

    #[test]
    fn a_database_call_changes_only_the_setting_it_names() {
        let default = DatabaseSettings::with_defaults(core_database_url(URL));
        let data = accepted(&Config::new(
            Database::new(URL)
                .pool_size(11)
                .acquire_timeout(Duration::from_secs(3))
                .recycle_after(Duration::from_secs(600))
                .tcp_user_timeout(Duration::from_secs(9)),
        ))
        .database;
        assert_ne!(
            format!("{:?}", data.pool_size),
            format!("{:?}", default.pool_size)
        );
        assert!(format!("{:?}", data.pool_size).contains("11"));
        assert_ne!(
            format!("{:?}", data.acquire_timeout),
            format!("{:?}", default.acquire_timeout)
        );
        assert_ne!(
            format!("{:?}", data.recycle_after),
            format!("{:?}", default.recycle_after)
        );
        assert_ne!(
            format!("{:?}", data.tcp_user_timeout),
            format!("{:?}", default.tcp_user_timeout)
        );
        let untouched = accepted(&base()).database;
        assert_eq!(
            format!("{:?}", untouched.pool_size),
            format!("{:?}", default.pool_size)
        );
    }

    #[test]
    fn a_pooler_session_url_makes_a_pooler_session() {
        let data = accepted(&Config::new(
            Database::new(URL).pooler_session_url("postgresql://postgres@127.0.0.1:55434/x"),
        ));
        assert!(matches!(
            data.database.session,
            SessionConnection::PoolerSessionUrl(_)
        ));
    }

    #[test]
    fn refusing_sends_and_starts_turns_them_off() {
        let data = accepted(&base().refuse_sends_and_starts());
        assert!(matches!(data.sends_and_starts, SendsAndStarts::TurnedOff));
    }

    #[test]
    fn telemetry_port_zero_is_refused_and_another_port_is_an_endpoint() {
        let refused = refusal(&base().telemetry(Telemetry::new().metrics_port(0)));
        assert_eq!(refused.subject, "telemetry.metrics_port");
        let off = accepted(&base());
        assert!(matches!(off.telemetry.metrics, MetricsPort::Off));
        let on = accepted(&base().telemetry(Telemetry::new().metrics_port(9100)));
        assert!(matches!(on.telemetry.metrics, MetricsPort::Port(port) if port.get() == 9100));
        let json = accepted(&base().telemetry(Telemetry::new().logs(LogFormat::Json)));
        assert!(matches!(json.telemetry.logs, CoreLogFormat::Json));
        assert!(matches!(
            accepted(&base()).telemetry.otlp_trace,
            OtlpEndpoint::Off
        ));
    }

    #[test]
    fn a_trace_endpoint_that_is_not_an_endpoint_is_refused_with_its_setting() {
        let refused = refusal(&base().telemetry(Telemetry::new().otlp_trace_endpoint("")));
        assert_eq!(refused.subject, "telemetry.otlp_trace_endpoint");
        let accepted_endpoint = accepted(
            &base()
                .telemetry(Telemetry::new().otlp_trace_endpoint("http://127.0.0.1:4318/v1/traces")),
        );
        assert!(matches!(
            accepted_endpoint.telemetry.otlp_trace,
            OtlpEndpoint::Endpoint(_)
        ));
    }

    #[test]
    fn an_app_database_is_kept_by_its_name_and_a_name_twice_is_refused() {
        let reports =
            AppDatabase::new("reports", URL, RelayWake::ListenOnDatabaseUrl).schema("outbox");
        let data = accepted(&base().app_database(reports.clone()));
        assert!(format!("{:?}", data.app_databases).contains("reports"));
        let refused = refusal(&base().app_database(reports.clone()).app_database(reports));
        assert_eq!(refused.subject, "app_database.reports");
        assert!(refused.detail.contains("declared twice"));
    }

    #[test]
    fn a_relay_poll_below_a_microsecond_or_below_the_floor_is_refused() {
        let sub_micro = AppDatabase::new("reports", URL, RelayWake::Poll(Duration::new(1, 1_500)));
        assert!(
            refusal(&base().app_database(sub_micro))
                .detail
                .contains("below one microsecond")
        );
        let whole_micros =
            AppDatabase::new("reports", URL, RelayWake::Poll(Duration::new(1, 1_500_000)));
        accepted(&base().app_database(whole_micros));
        let below_floor =
            AppDatabase::new("reports", URL, RelayWake::Poll(Duration::from_millis(50)));
        assert_eq!(
            refusal(&base().app_database(below_floor)).subject,
            "app_database.reports"
        );
        let fine = AppDatabase::new("reports", URL, RelayWake::Poll(Duration::from_millis(250)));
        accepted(&base().app_database(fine));
        let session = AppDatabase::new(
            "reports",
            URL,
            RelayWake::ListenOnSessionUrl(URL.to_owned()),
        );
        accepted(&base().app_database(session));
    }

    #[test]
    fn the_give_up_after_of_the_config_reaches_the_data_of_the_core_in_whole_microseconds() {
        let data = accepted(&base().give_up_after(Duration::from_micros(1_500)));
        assert_eq!(data.give_up_after.length(), Duration::from_micros(1_500));
        let zero = accepted(&base().give_up_after(Duration::ZERO));
        assert_eq!(zero.give_up_after.length(), Duration::ZERO);
        let refused = refusal(&base().give_up_after(Duration::new(1, 1_500)));
        assert_eq!(refused.subject, "give_up_after");
    }

    #[test]
    fn an_app_database_schema_that_is_not_a_name_is_refused() {
        let bad =
            AppDatabase::new("reports", URL, RelayWake::ListenOnDatabaseUrl).schema("s".repeat(64));
        assert_eq!(
            refusal(&base().app_database(bad)).subject,
            "app_database.reports"
        );
    }

    #[test]
    fn a_scheduler_gives_its_check_interval() {
        let data =
            accepted(&base().scheduler(Scheduler::new().check_interval(Duration::from_secs(5))));
        assert!(matches!(
            data.scheduler,
            SchedulerSettings::RunScheduler { check_interval } if check_interval == Duration::from_secs(5)
        ));
    }

    fn full_worker() -> Worker {
        Worker::new("worker-a")
            .isolated(
                IsolatedProcesses::new(2)
                    .recycle_after_count(500)
                    .recycle_above_memory_bytes(1 << 30),
            )
            .shared_async(
                SharedAsyncProcesses::new(SharedProcessSpec {
                    count: 3,
                    seats_per_process: 8,
                    max_drain_time: Duration::from_secs(20),
                })
                .database_step_connections(2),
            )
            .workflows(WorkflowPolicy::new(5).linger(Duration::from_secs(1)))
            .prefetch_buffer(4)
            .child_process_start(ChildProcessStart::new(|| {}, Duration::from_secs(10)))
            .claim_lease(Duration::from_secs(90))
            .parent_cpu(ParentCpu::OwnCore)
    }

    #[test]
    fn a_worker_gives_its_groups_its_queues_and_its_settings() {
        let registry = registry_with_queues(&[
            Queue::new("fast", 1),
            Queue::new("slow", 9).cap(crate::definitions::Cap::AtMost(4)),
        ]);
        let config = base().worker(full_worker());
        let data = client_config_data(&config, &registry, AppCodec::PlainValues, &child())
            .expect("converts");
        let WorkerChoice::Worker(worker) = data.worker else {
            panic!("expected a worker")
        };
        assert_eq!(worker.name, "worker-a");
        assert_eq!(worker.queues.len(), 2);
        assert_eq!(
            (worker.queues[0].name.as_str(), worker.queues[0].priority),
            ("fast", 1)
        );
        assert!(matches!(worker.queues[0].cap, QueueCapSettings::Unlimited));
        assert!(matches!(worker.queues[1].cap, QueueCapSettings::AtMost(4)));
        assert!(matches!(
            worker.isolated,
            IsolatedProcessesSettings::Processes {
                count: 2,
                recycle: RecycleSettings {
                    after_count: RecycleAfterCount::Attempts(500),
                    above_memory: RecycleAboveMemory::Bytes(_),
                }
            }
        ));
        assert!(matches!(
            worker.shared_async,
            SharedProcessesSettings::Processes(SharedProcessSettings {
                count: 3,
                seats_per_process: 8,
                database_step_connections: 2,
                ..
            })
        ));
        assert!(matches!(
            worker.shared_thread,
            SharedProcessesSettings::NoProcesses
        ));
        assert!(matches!(
            worker.workflows,
            WorkflowPolicySettings::Policy {
                wake_up_crash_limit: 5,
                ..
            }
        ));
        assert_eq!(worker.prefetch_buffer, 4);
        assert!(
            matches!(worker.child_process_start, ChildProcessStartSettings::Within(d) if d == Duration::from_secs(10))
        );
        assert_eq!(worker.claim_lease, Duration::from_secs(90));
        assert!(matches!(worker.parent_cpu, CoreParentCpu::OwnCore));
    }

    #[test]
    fn a_worker_with_no_group_has_no_processes() {
        let config = base().worker(Worker::new("bare"));
        let data = client_config_data(&config, &Registry::new(), AppCodec::PlainValues, &child())
            .expect("converts");
        let WorkerChoice::Worker(worker) = data.worker else {
            panic!("expected a worker")
        };
        assert!(matches!(
            worker.isolated,
            IsolatedProcessesSettings::NoProcesses
        ));
        assert!(matches!(worker.workflows, WorkflowPolicySettings::NoPolicy));
        assert!(matches!(
            worker.child_process_start,
            ChildProcessStartSettings::NoStart
        ));
        assert!(matches!(worker.parent_cpu, CoreParentCpu::Shared));
    }
}
