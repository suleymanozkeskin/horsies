//! The configuration of a client, as the core holds it.
//!
//! A client gives its v9 `Config` as boundary data ([`ClientConfigData`]).
//! The check ([`crate::check`]) turns it into a [`ClientConfig`]: the database
//! settings parsed once ([`ConnectInputs`]), so a refused URL or pool size never
//! reaches a connect.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use crate::client_calls::give_up::GiveUpAfter;
pub use perennial_core_model::client_settings::app_settings::{
    ConfigSites, DatabaseSettings, LogFormat, NamedSite, OtlpEndpoint, OtlpEndpointRefused,
    OtlpEndpointText, SendsAndStarts, SessionConnection, TelemetrySettings,
    OTLP_ENDPOINT_MAXIMUM_BYTES,
};
use perennial_core_model::client_settings::worker_settings::{SchedulerSettings, WorkerSettings};
use perennial_core_model::core::config::app_databases::{
    AppDatabaseManifest, AppDatabasesManifest,
};
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::process_exit::ProcessExit;
use perennial_core_model::worker_manifest::WorkerManifest;
pub use perennial_core_store::broker::connect_inputs::{
    ConnectInputs, ConnectInputsRefused, DatabaseDurationField, DurationSettingRefused,
};

/// Whether the client has a worker (v9 `Config.worker`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerChoice {
    /// `serve` answers `InvalidCall(WORKER_CONFIG_MISSING)`.
    NoWorker,
    /// The worker that `serve` runs. The check builds its manifest.
    Worker(Box<WorkerSettings>),
}

/// The worker of a checked client: the manifest that the check built of
/// its settings, once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CheckedWorker {
    /// `serve` answers `InvalidCall(WORKER_CONFIG_MISSING)`.
    NoWorker,
    /// The manifest of the worker that `serve` runs.
    Worker(Box<WorkerManifest>),
}

/// The v9 `Config` of a client, as boundary data. A client builds it; the
/// check parses it.
pub struct ClientConfigData {
    pub database: DatabaseSettings,
    /// The app databases by name, as the client declares them: a name of any
    /// text, a URL of any text and any number of entries. The check parses
    /// them.
    pub app_databases: BTreeMap<String, AppDatabaseManifest>,
    pub worker: WorkerChoice,
    /// Read when the config has a worker: a process with no worker runs no
    /// scheduler.
    pub scheduler: SchedulerSettings,
    pub telemetry: TelemetrySettings,
    pub codec: AppCodec,
    pub sends_and_starts: SendsAndStarts,
    /// How a self-stopping worker of this client ends its process. Default:
    /// [`ProcessExit::Standard`].
    pub process_exit: ProcessExit,
    /// How long one app call works on its retries and repairs before it
    /// answers with what it has. Default: [`GiveUpAfter::default`] (5 s).
    pub give_up_after: GiveUpAfter,
    /// The sites of the configuration parts.
    pub sites: ConfigSites,
}

/// The configuration of a client after the check: frozen after create.
pub struct ClientConfig {
    pub(crate) connect: ConnectInputs,
    pub(crate) app_databases: AppDatabasesManifest,
    pub(crate) worker: CheckedWorker,
    pub(crate) telemetry: TelemetrySettings,
    pub(crate) codec: AppCodec,
    pub(crate) sends_and_starts: SendsAndStarts,
    pub(crate) process_exit: ProcessExit,
    pub(crate) give_up_after: GiveUpAfter,
}

impl ClientConfig {
    /// The configuration of `data` with its database settings parsed as
    /// `connect`, its app databases parsed as `app_databases` and its worker
    /// built as `worker`.
    pub(crate) fn of_checked(
        data: ClientConfigData,
        connect: ConnectInputs,
        app_databases: AppDatabasesManifest,
        worker: CheckedWorker,
    ) -> ClientConfig {
        ClientConfig {
            connect,
            app_databases,
            worker,
            telemetry: data.telemetry,
            codec: data.codec,
            sends_and_starts: data.sends_and_starts,
            process_exit: data.process_exit,
            give_up_after: data.give_up_after,
        }
    }

    /// How long one app call works on its retries and repairs.
    pub fn give_up_after(&self) -> GiveUpAfter {
        self.give_up_after
    }

    /// The parsed database settings.
    pub fn connect(&self) -> &ConnectInputs {
        &self.connect
    }

    /// Whether the creating calls run.
    pub fn sends_and_starts(&self) -> SendsAndStarts {
        self.sends_and_starts
    }

    /// How a self-stopping worker of this client ends its process.
    pub fn process_exit(&self) -> &ProcessExit {
        &self.process_exit
    }

    /// Whether the client has a worker, with the manifest of its worker.
    pub(crate) fn worker(&self) -> &CheckedWorker {
        &self.worker
    }
}
