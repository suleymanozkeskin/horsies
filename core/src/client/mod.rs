//! The handle types of a client: what an operation runs on, the
//! configuration of a client, its fault seam and the attempt of a body.
//!
//! The handle itself (`ClientCore`: create, connect, close, run, serve)
//! is built on these types in a later package.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod attempt;
pub mod config;
pub mod connected;
pub mod defaults;
pub mod faults;

pub use crate::core::history::rerun::{
    BoundedRows, CallerColumn, CallerResult, CallerRow, CallerStatement, CallerTransaction,
    CallerType, RowBound, RowShape, SqlStateCode, SqlStateOf, StatementValue,
};
pub use attempt::{AttemptHandle, AttemptTransport};
pub use config::{
    ClientConfig, ClientConfigData, ConnectInputs, ConnectInputsRefused, LogFormat, MetricsPort,
    OtlpEndpoint, OtlpEndpointRefused, OtlpEndpointText, SendsAndStarts, TelemetrySettings,
    WorkerChoice, OTLP_ENDPOINT_MAXIMUM_BYTES,
};
pub use connected::{Connected, RegisteredNameCache, RegistryId, Remembered};
pub(crate) use connected::{ConnectedScope, ListenerAccess};
pub use defaults::{
    ClientDefaults, ClusterDefaults, DatabaseDefaults, SchedulerDefaults, WorkerDefaults,
    WorkflowDefaults, WorkflowPolicyDefaults, CLIENT_DEFAULTS,
};
pub use faults::{
    AnyAnswer, CrashOr, FaultSeam, IdClock, LostReplyArm, RecoveryFailure, RecoveryFuture,
    TestFaultHooks,
};

/// Whether the host event loop runs on the thread of a blocking call. The
/// host gives this one fact; the core decides what it means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostLoopOnThread {
    /// No event loop of the host runs on the calling thread.
    NoLoop,
    /// An event loop of the host runs on the calling thread.
    LoopRuns,
}

/// The form of a call of a client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallForm {
    /// The call is awaited.
    Async,
    /// The calling thread blocks until the call ends.
    Blocking(HostLoopOnThread),
}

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
mod tests;
