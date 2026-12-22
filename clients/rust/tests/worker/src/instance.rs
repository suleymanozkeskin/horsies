//! The app instances and worker profiles of the Rust E2E suite (v0.9.0).

use std::time::Duration;

use horsies::{
    AppDatabase, Cap, Cluster, Config, Database, IsolatedProcesses, Queue, RelayWake, Scheduler,
    SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses, Telemetry, Worker,
    WorkflowPolicy,
};
use horsies_test_support::database::url_with_query_parameter;

/// The database URL of the worker binary.
pub const DATABASE_URL_ENV: &str = "HORSIES_RUST_E2E_DATABASE_URL";

/// The session database URL of the worker binary (optional).
pub const SESSION_DATABASE_URL_ENV: &str = "HORSIES_RUST_E2E_SESSION_DATABASE_URL";

/// The URL of the app database whose outbox the worker relays (optional). The relay listens.
pub const APP_DATABASE_URL_ENV: &str = "HORSIES_RUST_E2E_APP_DATABASE_URL";

/// The URL that the relay of the app database listens on (optional; unset: the URL of the app database).
pub const APP_SESSION_DATABASE_URL_ENV: &str = "HORSIES_RUST_E2E_APP_SESSION_DATABASE_URL";

/// The name of the app database of [`APP_DATABASE_URL_ENV`].
pub const APP_DATABASE_NAME: &str = "e2e_app";

/// The instance of the worker binary: [`Instance::name`].
pub const INSTANCE_ENV: &str = "HORSIES_RUST_E2E_INSTANCE";

/// The metrics port of the worker binary (optional).
pub const METRICS_PORT_ENV: &str = "HORSIES_RUST_E2E_METRICS_PORT";

/// The OTLP trace endpoint of the worker binary (optional).
pub const OTLP_ENDPOINT_ENV: &str = "HORSIES_RUST_E2E_OTLP_ENDPOINT";

const POOL_SIZE: u32 = 5;

/// The cluster-wide cap of [`Instance::ClusterCap`].
pub const CLUSTER_WIDE_CAP: u32 = 2;

/// The prefetch buffer and claim lease of [`Instance::SoftCap`].
pub const SOFT_CAP_PREFETCH: u32 = 2;
pub const SOFT_CAP_CLAIM_LEASE: Duration = Duration::from_secs(2);

/// Queues shared across instances.
/// The priority of the default queue of the test app.
pub const DEFAULT_QUEUE_PRIORITY: u8 = 1;
pub const DEFAULT_QUEUE: Queue = Queue::new("default", DEFAULT_QUEUE_PRIORITY);
pub const HIGH_QUEUE: Queue = Queue::new("high", 1).cap(Cap::AtMost(5));
pub const NORMAL_QUEUE: Queue = Queue::new("normal", 50).cap(Cap::AtMost(10));
pub const LOW_QUEUE: Queue = Queue::new("low", 100).cap(Cap::AtMost(20));
pub const RECOVERY_DEFAULT_QUEUE: Queue = Queue::new("default", 1).cap(Cap::AtMost(5));
pub const RECOVERY_QUEUE: Queue = Queue::new("recovery", 1).cap(Cap::AtMost(1));
/// A queue whose priority is outside the bound of a priority (1 to 100): the check refuses
/// [`Instance::QueuePriorityOutOfBound`].
pub const PRIORITY_ZERO_QUEUE: Queue = Queue::new("priority_zero", 0);

/// How long a stopping worker of a test profile waits for its tasks.
pub const TEST_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Schedule names of [`Instance::Scheduler`].
pub const SCHEDULE_SIMPLE_INTERVAL: &str = "e2e_scheduled_simple_interval";
pub const SCHEDULE_WITH_ARGS: &str = "e2e_schedule_with_args";
pub const SCHEDULE_CATCH_UP: &str = "e2e_schedule_catch_up";
pub const SCHEDULE_CRON_EVERY_MINUTE: &str = "e2e_schedule_cron_every_minute";
pub const SCHEDULE_INTERVAL_SECONDS: u64 = 2;
pub const SCHEDULED_VALUE: i64 = 42;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Instance {
    Default,
    CustomQueues,
    ClusterCap,
    Recovery,
    SoftCap,
    RecoveryQueues,
    Scheduler,
    Handlers,
    /// Definitions that `create` refuses: a task on [`PRIORITY_ZERO_QUEUE`].
    QueuePriorityOutOfBound,
    /// Definitions that `create` refuses with three problems of the core, each once
    /// ([`crate::tasks::problems`]).
    DefinitionProblems,
}

impl Instance {
    pub const ALL: [Instance; 10] = [
        Instance::Default,
        Instance::CustomQueues,
        Instance::ClusterCap,
        Instance::Recovery,
        Instance::SoftCap,
        Instance::RecoveryQueues,
        Instance::Scheduler,
        Instance::Handlers,
        Instance::QueuePriorityOutOfBound,
        Instance::DefinitionProblems,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::CustomQueues => "custom_queues",
            Self::ClusterCap => "cluster_cap",
            Self::Recovery => "recovery",
            Self::SoftCap => "soft_cap",
            Self::RecoveryQueues => "recovery_queues",
            Self::Scheduler => "scheduler",
            Self::Handlers => "handlers",
            Self::QueuePriorityOutOfBound => "queue_priority_out_of_bound",
            Self::DefinitionProblems => "definition_problems",
        }
    }

    pub fn parse(name: &str) -> Result<Instance, String> {
        Self::ALL
            .into_iter()
            .find(|instance| instance.name() == name)
            .ok_or_else(|| {
                let names: Vec<&str> = Self::ALL.iter().map(|i| i.name()).collect();
                format!("{INSTANCE_ENV}={name:?} is not one of {names:?}")
            })
    }

    pub fn from_env() -> Result<Instance, String> {
        let name = std::env::var(INSTANCE_ENV).map_err(|_| format!("{INSTANCE_ENV} is not set"))?;
        Self::parse(&name)
    }

    fn base_database(connection: &Connection) -> Database {
        let mut db = Database::new(with_short_connect_timeout(&connection.database_url))
            .pool_size(POOL_SIZE);
        if let Some(session) = &connection.session_database_url {
            db = db.pooler_session_url(with_short_connect_timeout(session));
        }
        db
    }

    pub fn sender_config(self, connection: &Connection) -> Config {
        Config::new(Self::base_database(connection))
    }

    pub fn worker_config(self, profile: Profile, connection: &Connection) -> Config {
        let mut worker = profile.build_worker(self);
        match self {
            Self::ClusterCap => {
                worker = worker.cluster(Cluster::new().cluster_cap(Cap::AtMost(CLUSTER_WIDE_CAP)));
            }
            Self::Recovery | Self::RecoveryQueues => {
                worker = worker
                    .claim_lease(Duration::from_secs(4))
                    .beat_interval(Duration::from_secs(1))
                    .self_stop_after(Duration::from_secs(6))
                    .liveness_margin(Duration::from_secs(2));
            }
            Self::SoftCap => {
                worker = worker
                    .prefetch_buffer(SOFT_CAP_PREFETCH)
                    .claim_lease(SOFT_CAP_CLAIM_LEASE)
                    .beat_interval(Duration::from_secs(1))
                    .self_stop_after(Duration::from_secs(6));
            }
            Self::Default
            | Self::CustomQueues
            | Self::Scheduler
            | Self::Handlers
            | Self::QueuePriorityOutOfBound
            | Self::DefinitionProblems => {}
        }
        let config = Config::new(Self::base_database(connection))
            .worker(worker)
            .telemetry(telemetry_from_env());
        match app_database_from_env() {
            Some(app_database) => config.app_database(app_database),
            None => config,
        }
    }

    pub fn scheduler_config(self, connection: &Connection) -> Config {
        let worker = Profile::Isolated1.build_worker(self);
        Config::new(Self::base_database(connection))
            .worker(worker)
            .scheduler(Scheduler::new().check_interval(Duration::from_secs(1)))
    }
}

/// The app database of the worker from the environment of the test process, or none.
fn app_database_from_env() -> Option<AppDatabase> {
    let read = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
    let url = read(APP_DATABASE_URL_ENV)?;
    let relay_wake = match read(APP_SESSION_DATABASE_URL_ENV) {
        Some(session_url) => RelayWake::ListenOnSessionUrl(session_url),
        None => RelayWake::ListenOnDatabaseUrl,
    };
    Some(AppDatabase::new(APP_DATABASE_NAME, url, relay_wake))
}

/// The telemetry of the worker from the environment of the test process.
fn telemetry_from_env() -> Telemetry {
    let mut telemetry = Telemetry::new();
    if let Ok(port) = std::env::var(METRICS_PORT_ENV)
        && let Ok(port) = port.parse::<u16>()
    {
        telemetry = telemetry.metrics_port(port);
    }
    if let Ok(endpoint) = std::env::var(OTLP_ENDPOINT_ENV)
        && !endpoint.is_empty()
    {
        telemetry = telemetry.otlp_trace_endpoint(endpoint);
    }
    telemetry
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connection {
    pub database_url: String,
    pub session_database_url: Option<String>,
}

impl Connection {
    pub fn from_env() -> Result<Connection, String> {
        let database_url = std::env::var(DATABASE_URL_ENV)
            .ok()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| format!("{DATABASE_URL_ENV} is not set"))?;
        let session_database_url = std::env::var(SESSION_DATABASE_URL_ENV)
            .ok()
            .filter(|value| !value.is_empty());
        Ok(Connection {
            database_url,
            session_database_url,
        })
    }

    pub fn env(&self) -> Vec<(&'static str, String)> {
        let mut env = vec![(DATABASE_URL_ENV, self.database_url.clone())];
        if let Some(session) = &self.session_database_url {
            env.push((SESSION_DATABASE_URL_ENV, session.clone()));
        }
        env
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadyClass {
    Isolated,
    SharedAsync,
    SharedThread,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Profile {
    Isolated1,
    Isolated2,
    Isolated4,
    Isolated8,
    RecycleAfter2,
    SharedOnly1x4,
    ThreadOnly1x4,
    SplitShared1x4,
    SplitThread1x4,
    SplitAll1x4,
}

impl Profile {
    pub const ALL: [Profile; 10] = [
        Profile::Isolated1,
        Profile::Isolated2,
        Profile::Isolated4,
        Profile::Isolated8,
        Profile::RecycleAfter2,
        Profile::SharedOnly1x4,
        Profile::ThreadOnly1x4,
        Profile::SplitShared1x4,
        Profile::SplitThread1x4,
        Profile::SplitAll1x4,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::Isolated1 => "isolated-1",
            Self::Isolated2 => "isolated-2",
            Self::Isolated4 => "isolated-4",
            Self::Isolated8 => "isolated-8",
            Self::RecycleAfter2 => "recycle-after-2-tasks",
            Self::SharedOnly1x4 => "shared-only-1x4",
            Self::ThreadOnly1x4 => "thread-only-1x4",
            Self::SplitShared1x4 => "split-isolated-1-shared-1x4",
            Self::SplitThread1x4 => "split-isolated-1-thread-1x4",
            Self::SplitAll1x4 => "split-isolated-1-shared-1x4-thread-1x4",
        }
    }

    pub fn parse(name: &str) -> Result<Profile, String> {
        Self::ALL
            .into_iter()
            .find(|p| p.name() == name)
            .ok_or_else(|| format!("unknown profile {name:?}"))
    }

    pub const fn ready_class(self) -> ReadyClass {
        match self {
            Self::SharedOnly1x4 => ReadyClass::SharedAsync,
            Self::ThreadOnly1x4 => ReadyClass::SharedThread,
            Self::Isolated1
            | Self::Isolated2
            | Self::Isolated4
            | Self::Isolated8
            | Self::RecycleAfter2
            | Self::SplitShared1x4
            | Self::SplitThread1x4
            | Self::SplitAll1x4 => ReadyClass::Isolated,
        }
    }

    pub fn build_worker(self, instance: Instance) -> Worker {
        let shutdown_wait = match self {
            Self::SplitAll1x4 => Duration::from_secs(10),
            _ => Duration::from_secs(15),
        };
        let mut worker = Worker::new(format!("e2e-{}-{}", instance.name(), self.name()))
            .shutdown_wait_limit(shutdown_wait);
        let shared_spec = SharedProcessSpec {
            count: 1,
            seats_per_process: 4,
            max_drain_time: TEST_DRAIN_TIMEOUT,
        };
        worker = match self {
            Self::Isolated1 => worker.isolated(IsolatedProcesses::new(1)),
            Self::Isolated2 => worker.isolated(IsolatedProcesses::new(2)),
            Self::Isolated4 => worker.isolated(IsolatedProcesses::new(4)),
            Self::Isolated8 => worker.isolated(IsolatedProcesses::new(8)),
            Self::RecycleAfter2 => {
                worker.isolated(IsolatedProcesses::new(2).recycle_after_count(2))
            }
            Self::SharedOnly1x4 => worker.shared_async(SharedAsyncProcesses::new(shared_spec)),
            Self::ThreadOnly1x4 => worker.shared_thread(SharedThreadProcesses::new(shared_spec)),
            Self::SplitShared1x4 => worker
                .isolated(IsolatedProcesses::new(1))
                .shared_async(SharedAsyncProcesses::new(shared_spec)),
            Self::SplitThread1x4 => worker
                .isolated(IsolatedProcesses::new(1))
                .shared_thread(SharedThreadProcesses::new(shared_spec)),
            Self::SplitAll1x4 => worker
                .isolated(IsolatedProcesses::new(1))
                .shared_async(SharedAsyncProcesses::new(shared_spec))
                .shared_thread(SharedThreadProcesses::new(shared_spec)),
        };
        if matches!(
            instance,
            Instance::Default
                | Instance::ClusterCap
                | Instance::Recovery
                | Instance::SoftCap
                | Instance::Scheduler
                | Instance::Handlers
                | Instance::DefinitionProblems
        ) {
            worker = worker.workflows(WorkflowPolicy::new(3));
        }
        worker
    }
}

const CONNECT_TIMEOUT_SECS: u32 = 1;

fn with_short_connect_timeout(url: &str) -> String {
    match url.contains("connect_timeout=") {
        true => url.to_owned(),
        false => {
            url_with_query_parameter(url, "connect_timeout", &CONNECT_TIMEOUT_SECS.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_url_without_a_query_gets_the_connect_timeout() {
        assert_eq!(
            with_short_connect_timeout("postgresql://postgres@127.0.0.1:55433/app"),
            "postgresql://postgres@127.0.0.1:55433/app?connect_timeout=1"
        );
    }

    #[test]
    fn a_url_with_a_query_gets_the_connect_timeout_after_it() {
        assert_eq!(
            with_short_connect_timeout("postgresql://postgres@127.0.0.1:55433/app?sslmode=disable"),
            "postgresql://postgres@127.0.0.1:55433/app?sslmode=disable&connect_timeout=1"
        );
    }

    #[test]
    fn a_url_with_an_empty_query_gets_the_connect_timeout_as_its_only_parameter() {
        assert_eq!(
            with_short_connect_timeout("postgresql://postgres@127.0.0.1:55433/app?"),
            "postgresql://postgres@127.0.0.1:55433/app?connect_timeout=1"
        );
    }

    #[test]
    fn a_url_that_has_a_connect_timeout_keeps_it() {
        let url = "postgresql://postgres@127.0.0.1:55433/app?connect_timeout=7";
        assert_eq!(with_short_connect_timeout(url), url);
    }
}
