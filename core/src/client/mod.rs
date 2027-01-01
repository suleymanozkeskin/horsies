//! The handle types of a client: what an operation runs on, the
//! configuration of a client, its fault seam and the attempt of a body.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub(crate) mod app_code;
pub use perennial_core_operations::client_calls::attempt;

pub mod client_core;
pub use perennial_core_operations::client_calls::config;
pub use perennial_core_operations::client_calls::connect_stage;
pub mod connected;
pub use perennial_core_model::client_settings::defaults;
pub use perennial_core_model::core::fault_seam as faults;
pub use perennial_core_operations::client_calls::creating;
pub use perennial_core_operations::client_calls::give_up;

pub use perennial_core_operations::client_calls::guards;
pub mod serve;

pub(crate) mod wire_calls;
pub use perennial_core_model::client_settings::worker_settings;

pub use app_code::AppCodeOperation;
pub use client_core::ClientCore;
pub use perennial_core_model::core::sql_state::{SqlStateCode, SqlStateCodeRefused, SqlStateOf};
pub use perennial_core_operations::client_calls::attempt::{
    AttemptApp, AttemptAppFacts, AttemptHandle, AttemptTransport, HeldFence, RelayCalls,
    RelayFuture, RelayLink, RelayOutcome,
};
pub use perennial_core_operations::client_calls::call_form::{CallForm, HostLoopOnThread};
pub use perennial_core_operations::client_calls::config::{
    ClientConfig, ClientConfigData, ConnectInputs, ConnectInputsRefused, DatabaseDurationField,
    DatabaseSettings, DurationSettingRefused, LogFormat, OtlpEndpoint, OtlpEndpointRefused,
    OtlpEndpointText, SendsAndStarts, SessionConnection, TelemetrySettings, WorkerChoice,
    OTLP_ENDPOINT_MAXIMUM_BYTES,
};
pub use perennial_core_store::history::rerun::{
    BoundedRows, CallerColumn, CallerResult, CallerRow, CallerStatement, CallerTransaction,
    CallerType, RowBound, RowShape, StatementValue,
};
// The metrics endpoint of the telemetry settings: the worker manifest holds the
// same value.
pub use perennial_core_model::worker_manifest::MetricsEndpoint;
// The v9 `Worker` of a client, with the queues it serves and how its child
// processes start: the check builds the worker manifest of it.
pub use perennial_core_model::client_settings::worker_settings::{
    ChildLaunchSettings, ChildProcessStartSettings, DatabaseStepConnectionsSetting,
    IsolatedProcessesSettings, ParentCpu, PreloadImports, PreloadSettings, RecycleAboveMemory,
    RecycleAfterCount, RecycleSettings, SchedulerSettings, SharedProcessSettings,
    SharedProcessesSettings, WorkerSettings, WorkflowPolicySettings,
};
// The family of a client, the pool profile of its settings and the causes
// of a refused database config.
pub use perennial_core_model::core::client_family::ClientFamily;
pub use perennial_core_model::core::config::socket::input::SocketValueRefused;
pub use perennial_core_model::core::PostgresConfigError;
pub use perennial_core_operations::client_calls::config::{ConfigSites, NamedSite};
pub use perennial_core_store::broker::PoolProfile;

// The app databases of a client (v9 `AppDatabase`), as boundary data.
pub use perennial_core_model::core::config::app_databases::{
    AppDatabaseManifest, AppDatabaseName, AppDatabaseNameRefused, AppDatabasesManifest,
    AppDatabasesRefused, OutboxSchema, OutboxSchemaRefused, RelayPollEveryMicros,
    RelayWakeManifest, APP_DATABASE_NAME_MAX_BYTES,
};
// The process-exit choice of a self-stopping worker on `ClientConfigData`.
pub use perennial_core_model::process_exit::{ExitDrain, ProcessExit};
// The stop signal of `serve`.
pub use connected::Connected;
pub use perennial_core_model::client_settings::defaults::{
    CallDefaults, ClientDefaults, ClusterDefaults, DatabaseDefaults, QueueDefaults,
    SchedulerDefaults, WorkerDefaults, WorkflowDefaults, WorkflowPolicyDefaults, CLIENT_DEFAULTS,
};
pub use perennial_core_model::core::fault_seam::{
    CrashOr, FaultSeam, IdClock, LostReplyArm, RecoveryFailure, RecoveryFuture, TestFaultHooks,
};
pub use perennial_core_operations::client_calls::connect_stage::ConnectWait;
pub use perennial_core_operations::client_calls::creating::{run_creation_of, RunCreation};
pub use perennial_core_operations::client_calls::give_up::{
    CallGiveUp, GiveUpAfter, GiveUpAfterRefused, RepairCounts, RepairCountsSnapshot, RepairEvent,
};
pub use perennial_core_operations::client_calls::guards::{
    check_call_guards, GuardFacts, HostCallbackOnThread, RuntimeOnThread,
};
use perennial_core_store::broker::connected::{ConnectedScope, ListenerAccess};
pub use perennial_core_worker::worker::executor::child_host::{ProcessRole, ThreadRole};
pub use perennial_core_worker::worker::run_end::WorkerExitCode;
pub use serve::{ServeStopped, WorkerStopCause};
pub use tokio_util::sync::CancellationToken;
pub use wire_calls::refuse_app_call;

/// What a close of a client found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseOutcome {
    /// The client never connected: the close opened nothing.
    NeverConnected,
    /// The client was closed already.
    AlreadyClosed,
    /// The client closed its connections. Every call in flight that writes
    /// ended before.
    Closed,
    /// The client closed its connections. `unfinished` calls that write did not
    /// end within the bound of the close; their outcome is unknown.
    ClosedWithWritesUnfinished { unfinished: usize },
}

impl From<perennial_core_store::broker::pools::CloseOutcome> for CloseOutcome {
    fn from(pools: perennial_core_store::broker::pools::CloseOutcome) -> Self {
        use perennial_core_store::broker::pools::CloseOutcome as Pools;
        match pools {
            Pools::AlreadyIdle | Pools::Closed => Self::Closed,
            Pools::ClosedWithWritesUnfinished { unfinished } => {
                Self::ClosedWithWritesUnfinished { unfinished }
            }
        }
    }
}

#[cfg(test)]
mod close_tests;
#[cfg(test)]
mod durable_tests;
pub mod operation_list;
#[cfg(test)]
pub(crate) mod operation_tests;
#[cfg(test)]
mod panic_hook_tests;
#[cfg(test)]
mod store_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod worker_tests;
