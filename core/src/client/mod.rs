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
pub mod attempt;
pub(crate) mod call_form;
pub(crate) mod checked_settings;
pub(crate) mod client_calls;
pub mod client_core;
pub mod config;
pub mod connect_stage;
pub mod connected;
pub mod creating;
pub mod defaults;
pub mod faults;
pub mod give_up;
pub(crate) mod guarded_call;
pub mod guards;
pub mod serve;
pub(crate) mod settings;
pub(crate) mod wire_calls;
pub mod worker_settings;

pub use crate::core::history::rerun::{
    BoundedRows, CallerColumn, CallerResult, CallerRow, CallerStatement, CallerTransaction,
    CallerType, RowBound, RowShape, SqlStateCode, SqlStateOf, StatementValue,
};
pub use app_code::{AppCodeOperation, ReplayTestRequest};
pub use attempt::{
    AttemptApp, AttemptAppFacts, AttemptHandle, AttemptTransport, HeldFence, RelayCalls,
    RelayFuture, RelayLink, RelayOutcome,
};
pub use call_form::{CallForm, HostLoopOnThread};
pub use client_core::ClientCore;
pub use config::{
    ClientConfig, ClientConfigData, ConnectInputs, ConnectInputsRefused, DatabaseDurationField,
    DatabaseSettings, DurationSettingRefused, LogFormat, OtlpEndpoint, OtlpEndpointRefused,
    OtlpEndpointText, SendsAndStarts, SessionConnection, TelemetrySettings, WorkerChoice,
    OTLP_ENDPOINT_MAXIMUM_BYTES,
};
// The metrics endpoint of the telemetry settings: the worker manifest holds the
// same value.
pub use crate::worker_manifest::MetricsEndpoint;
// The v9 `Worker` of a client, with the queues it serves and how its child
// processes start: the check builds the worker manifest of it.
pub use worker_settings::{
    ChildLaunchSettings, ChildProcessStartSettings, DatabaseStepConnectionsSetting,
    IsolatedProcessesSettings, ParentCpu, PreloadImports, PreloadSettings, RecycleAboveMemory,
    RecycleAfterCount, RecycleSettings, SchedulerSettings, SharedProcessSettings,
    SharedProcessesSettings, WorkerSettings, WorkflowPolicySettings,
};
// The family of a client, the pool profile of its settings and the causes
// of a refused database config.
pub use self::config::{ConfigSites, NamedSite};
pub use crate::broker::client_family::ClientFamily;
pub use crate::broker::PoolProfile;
pub use crate::core::config::socket::input::SocketValueRefused;
pub use crate::core::PostgresConfigError;

// The app databases of a client (v9 `AppDatabase`), as boundary data.
pub use crate::core::config::app_databases::{
    AppDatabaseManifest, AppDatabaseName, AppDatabaseNameRefused, AppDatabasesManifest,
    AppDatabasesRefused, OutboxSchema, OutboxSchemaRefused, RelayPollEveryMicros,
    RelayWakeManifest, APP_DATABASE_NAME_MAX_BYTES,
};
// What the close of the pools of a client found.
pub use crate::broker::pools::CloseOutcome as PoolsCloseOutcome;
// The process-exit choice of a self-stopping worker on `ClientConfigData`.
pub use crate::process_exit::{ExitDrain, ProcessExit};
// The stop signal of `serve`.
pub use crate::worker::executor::child_host::{ProcessRole, ThreadRole};
pub use connect_stage::ConnectWait;
pub use connected::{Connected, RegisteredNameCache, RegistryId, Remembered};
pub(crate) use connected::{ConnectedScope, ListenerAccess};
pub use creating::{run_creation_of, RunCreation};
pub use defaults::{
    CallDefaults, ClientDefaults, ClusterDefaults, DatabaseDefaults, QueueDefaults,
    SchedulerDefaults, WorkerDefaults, WorkflowDefaults, WorkflowPolicyDefaults, CLIENT_DEFAULTS,
};
pub use faults::{
    AnyAnswer, CrashOr, FaultSeam, IdClock, LostReplyArm, RecoveryFailure, RecoveryFuture,
    TestFaultHooks,
};
pub use give_up::{
    CallGiveUp, GiveUpAfter, GiveUpAfterRefused, RepairCounts, RepairCountsSnapshot, RepairEvent,
};
pub use guards::{check_call_guards, GuardFacts, HostCallbackOnThread, RuntimeOnThread};
pub use serve::{ServeStopped, WorkerStopCause};
pub use tokio_util::sync::CancellationToken;
pub use wire_calls::AppCall;

/// What a close of a client found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseOutcome {
    /// The client never connected: the close opened nothing.
    NeverConnected,
    /// The client was closed already.
    AlreadyClosed,
    /// The client closed its connection; `pools` says what the pools found.
    Closed {
        pools: crate::broker::pools::CloseOutcome,
    },
}

#[cfg(test)]
mod close_tests;
#[cfg(test)]
mod tests;
