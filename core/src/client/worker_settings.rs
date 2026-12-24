//! The v9 `Worker` of a client, as boundary data: its child processes and
//! how they start.
//!
//! A client gives [`WorkerSettings`] in its config
//! ([`ClientConfigData`](crate::client::ClientConfigData)); the check builds
//! the worker manifest of it once, as it parses the database settings. A
//! client holds no rule of a worker setting and never writes manifest text.
//!
//! v9 `Worker.cluster` and the queues are not here: they are part of the
//! definitions (`AppDefinitions::cluster_settings`, `AppDefinitions::queues`),
//! which every process of an app shares. A worker serves every queue of its
//! app.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::check::DeclaredCodeSchedule;
use crate::client::defaults::CLIENT_DEFAULTS;
pub use crate::core::config::worker_profile::ParentCpu;
use crate::worker::executor::supervisor::spawner::ChildCommand;
use crate::worker_manifest::{ChildProgram, WorkerLogLevel};

/// When a child process is replaced by a new one: v9 `recycle_after_count`
/// and `recycle_above_memory_bytes`. The v9 default is no recycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecycleSettings {
    pub after_count: RecycleAfterCount,
    pub above_memory: RecycleAboveMemory,
}

impl RecycleSettings {
    /// No recycle: the v9 default.
    pub const NO_RECYCLE: RecycleSettings = RecycleSettings {
        after_count: RecycleAfterCount::NoLimit,
        above_memory: RecycleAboveMemory::NoLimit,
    };
}

/// After how many ended attempts and wake-ups a child process is replaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecycleAfterCount {
    /// The count never replaces a child process.
    NoLimit,
    /// The child process is replaced after this many ended attempts and
    /// wake-ups.
    Attempts(u32),
}

/// At which resident memory a child process is replaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecycleAboveMemory {
    /// The memory never replaces a child process.
    NoLimit,
    /// The child process is replaced when its resident memory reaches this
    /// many bytes. The worker measures memory in whole MiB, so a limit that
    /// is not a whole MiB counts as the next whole MiB.
    Bytes(u64),
}

/// The isolated child processes of a worker (v9 `IsolatedProcesses`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolatedProcessesSettings {
    /// The worker starts no isolated child process.
    NoProcesses,
    /// `count` child processes; each runs one attempt or wake-up at a time.
    Processes {
        count: u32,
        recycle: RecycleSettings,
    },
}

/// The shared child processes of one execution mode (v9
/// `SharedAsyncProcesses`, `SharedThreadProcesses`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SharedProcessesSettings {
    /// The worker starts no shared child process of this mode.
    NoProcesses,
    /// The shared child processes of this mode.
    Processes(SharedProcessSettings),
}

/// The connections that each shared child process of a mode opens for its
/// database steps, beside the pool of its wake-ups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatabaseStepConnectionsSetting {
    /// As many as the pool of the wake-ups of the child process when a workflow
    /// version of the mode lists a database step task, and none otherwise.
    FromDefinitions,
    /// This many. 0 disables database steps: the check refuses it when a
    /// workflow version of the mode lists a database step task
    /// (`WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS`).
    PerProcess(u32),
}

/// The shared child processes of one mode: v9 `SharedProcessSpec` and the
/// settings of `SharedAsyncProcesses` (`SharedThreadProcesses`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedProcessSettings {
    pub count: u32,
    pub seats_per_process: u32,
    /// The longest time a draining child process runs before the worker
    /// kills it: whole microseconds.
    pub max_drain_time: Duration,
    pub database_step_connections: DatabaseStepConnectionsSetting,
    /// The v9 count is of the child process. The worker counts the attempts
    /// of each seat, so the count is divided by `seats_per_process` and
    /// rounded up: the child process is replaced after at least this many.
    pub recycle: RecycleSettings,
}

impl SharedProcessSettings {
    /// The settings of v9 `SharedProcessSpec`: database step connections from
    /// the definitions and no recycle, the v9 defaults.
    pub const fn of_spec(count: u32, seats_per_process: u32, max_drain_time: Duration) -> Self {
        Self {
            count,
            seats_per_process,
            max_drain_time,
            database_step_connections: DatabaseStepConnectionsSetting::FromDefinitions,
            recycle: RecycleSettings::NO_RECYCLE,
        }
    }
}

/// The workflow policy of a worker (v9 `Worker.workflows`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowPolicySettings {
    /// The worker has no workflow policy: an app with workflows is refused
    /// by the check (`WORKFLOW_POLICY_MISSING`).
    NoPolicy,
    /// v9 `WorkflowPolicy`. Each length is whole microseconds.
    Policy {
        wake_up_crash_limit: u32,
        wake_up_time_limit: Duration,
        wake_up_time_slice: Duration,
        linger: Duration,
    },
}

impl WorkflowPolicySettings {
    /// v9 `WorkflowPolicy(wake_up_crash_limit)`: every other value is its
    /// default ([`CLIENT_DEFAULTS`]).
    pub const fn with_defaults(wake_up_crash_limit: u32) -> Self {
        let defaults = CLIENT_DEFAULTS.workflow_policy;
        Self::Policy {
            wake_up_crash_limit,
            wake_up_time_limit: defaults.wake_up_time_limit,
            wake_up_time_slice: defaults.wake_up_time_slice,
            linger: defaults.linger,
        }
    }
}

/// Whether each new child process runs the start hook of the app before it
/// takes work (v9 `Worker.child_process_start`). The hook itself is
/// [`AppCodeParts::child_start`](crate::host::AppCodeParts).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildProcessStartSettings {
    /// No child process runs a start hook.
    NoStart,
    /// Each child process runs the hook within this time: whole
    /// milliseconds.
    Within(Duration),
}

/// The scheduler option of an app (v9 `Scheduler`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchedulerSettings {
    /// The app gives no scheduler option. A worker of an app with a code
    /// schedule runs the scheduler with the default interval; a worker of any
    /// other app runs no scheduler.
    NotDeclared,
    /// The process runs the scheduler: one tick, then one every
    /// `check_interval` while no schedule is left due. The worker manifest
    /// holds whole seconds, 1 to 60: a length with a part below a second,
    /// or outside the range, is refused at the check
    /// (`VALUE_OUT_OF_BOUND`), never rounded.
    RunScheduler { check_interval: Duration },
}

impl SchedulerSettings {
    /// v9 `Scheduler()`: the default check interval ([`CLIENT_DEFAULTS`]).
    pub const fn with_defaults() -> SchedulerSettings {
        SchedulerSettings::RunScheduler {
            check_interval: CLIENT_DEFAULTS.scheduler.check_interval,
        }
    }

    /// The scheduler of a worker of an app that lists `code_schedules`. Pure.
    pub(crate) const fn of_app(self, code_schedules: &[DeclaredCodeSchedule]) -> Self {
        match self {
            Self::NotDeclared if !code_schedules.is_empty() => Self::with_defaults(),
            Self::NotDeclared | Self::RunScheduler { .. } => self,
        }
    }
}

/// What a preload parent imports before it forks child processes (Linux).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreloadImports {
    /// Library code only: each child process imports the app itself.
    Library,
    /// Library and app: the child processes share the app's module state.
    App,
}

/// Whether the child processes start from a preload parent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreloadSettings {
    /// Every child process starts with `exec`.
    NoPreload,
    /// A preload parent started with `command` imports `imports` and forks
    /// the child processes.
    Preload {
        imports: PreloadImports,
        command: ChildCommand,
    },
}

/// How each child process of this client starts: its program, its preload
/// parent and its log level. Not a v9 setting: each client knows its own
/// program (the Rust client: `host::child_command` and
/// [`ChildProgram::Host`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildLaunchSettings {
    /// The program and its first arguments. Each part is UTF-8 text.
    pub command: ChildCommand,
    pub program: ChildProgram,
    pub preload: PreloadSettings,
    pub log_level: WorkerLogLevel,
}

/// The v9 `Worker` of a client: its child processes and how they start.
/// Each length of time is whole microseconds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerSettings {
    /// The name of the worker profile (v9 `Worker(name)`): a free text. The
    /// check refuses a text that is not 1 to 255 bytes, or that holds U+0000.
    pub name: String,
    pub isolated: IsolatedProcessesSettings,
    pub shared_async: SharedProcessesSettings,
    pub shared_thread: SharedProcessesSettings,
    pub workflows: WorkflowPolicySettings,
    /// Attempts claimed ahead of the free seats (v9 `prefetch_buffer`; 0:
    /// none ahead).
    pub prefetch_buffer: u32,
    pub child_process_start: ChildProcessStartSettings,
    pub claim_lease: Duration,
    pub beat_interval: Duration,
    pub self_stop_after: Duration,
    pub liveness_margin: Duration,
    pub shutdown_wait_limit: Duration,
    /// Where the parent process of the worker runs (v9 `parent_cpu`):
    /// [`ParentCpu::Shared`] is the default; [`ParentCpu::OwnCore`] gives the
    /// parent process a CPU core of its own on Linux. The worker start
    /// refuses a platform or a CPU set that cannot carry it
    /// (`WORKER_PLACEMENT_NOT_ON_LINUX` and the sibling codes).
    pub parent_cpu: ParentCpu,
    pub launch: ChildLaunchSettings,
}

impl WorkerSettings {
    /// The settings of v9 `Worker(name)` with child processes that start as
    /// `launch`: no child process group, no workflow policy, no prefetch, no
    /// start hook, and the v9 defaults of every length ([`CLIENT_DEFAULTS`]).
    /// The worker serves every queue of the definitions of its app.
    pub fn with_defaults(name: String, launch: ChildLaunchSettings) -> WorkerSettings {
        let defaults = CLIENT_DEFAULTS.worker;
        WorkerSettings {
            name,
            isolated: IsolatedProcessesSettings::NoProcesses,
            shared_async: SharedProcessesSettings::NoProcesses,
            shared_thread: SharedProcessesSettings::NoProcesses,
            workflows: WorkflowPolicySettings::NoPolicy,
            prefetch_buffer: 0,
            child_process_start: ChildProcessStartSettings::NoStart,
            claim_lease: defaults.claim_lease,
            beat_interval: defaults.beat_interval,
            self_stop_after: defaults.self_stop_after,
            liveness_margin: defaults.liveness_margin,
            shutdown_wait_limit: defaults.shutdown_wait_limit,
            parent_cpu: ParentCpu::Shared,
            launch,
        }
    }
}
