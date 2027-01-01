//! The operation `InstallOutbox` (v10 `ops.install_outbox`): installs the
//! outbox table and its queue index in a declared separate app database.
//!
//! - The call names the app database by its configured name. It uses the
//!   entry's URL and schema.
//! - The install is idempotent: a missing table is created with its queue
//!   index and its owner table in one transaction (`OutboxInstalled`); a current table and index
//!   are left alone (`OutboxAlreadyCurrent`). An existing table that is not
//!   this build's table is refused (`APP_DATABASE_OUTBOX_SCHEMA_OLD`) without
//!   a write, with a detail that tells the user what to do.
//! - The outbox belongs to the installation that installed it. The install of
//!   another installation is refused
//!   (`APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION`).
//! - A lost connection is `TransientError(DATABASE_CONNECTION_LOST)`: the same
//!   install again finds what the first one wrote, or writes it.
//! - A name that the app does not declare is `InvalidCall(APP_DATABASE_NOT_IN_CONFIG)`.
//!   An entry that shares the Perennial database, or an app database whose
//!   installation id is the Perennial database's, is
//!   `DeployError(APP_DATABASE_IS_ENGINE_DATABASE)`. The schema must exist;
//!   the install does not create it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::checked_settings::CheckedSettings;
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::commands::support::{open_pools, read_site};
use crate::operations::{CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture};
use perennial_core_db::db::{ConnectionEnvironment, LoopWork};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::core::config::app_databases::{
    AppDatabaseLocation, AppDatabaseName, SeparateAppDatabase,
};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::core::PostgresConfig;
use perennial_core_model::refusal::{CallField, Failure, RefusalCode, RefusalKind, SubjectTarget};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::outbox::{
    install_app_outbox, AppOutbox, OutboxError, OutboxInstallState,
};
use perennial_core_store::broker::pools::{app_outbox_relay_pool, PoolSettingsError};

/// What the install did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxInstallAnswer {
    /// The call created the outbox table and its queue index.
    Installed,
    /// The outbox table and its queue index were already those of this build.
    AlreadyCurrent,
}

/// The settings and the declared app database of one install.
#[derive(Debug, Clone)]
pub struct InstallOutbox {
    database: AppDatabaseName,
    declared: SeparateAppDatabase,
    database_config: PostgresConfig,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for InstallOutbox {}

impl InstallOutbox {
    /// The install of the declared app database `name` of the client of
    /// `settings`. Pure: reads no file and opens no connection.
    ///
    /// Errors: `InvalidCall(APP_DATABASE_NOT_IN_CONFIG)` for a name that the
    /// app does not declare, and `DeployError(APP_DATABASE_IS_ENGINE_DATABASE)`
    /// for an entry that is the Perennial database itself.
    pub fn of_client(settings: &CheckedSettings, name: &str) -> Result<Self, Failure> {
        let databases = settings.config().app_databases.app_databases();
        let declared = databases.declared(name).map_err(|error| {
            Failure::refused(
                RefusalKind::InvalidCall {
                    code: InvalidCallCode::AppDatabaseNotInConfig,
                    field: CallField::Database,
                },
                &error.to_string(),
            )
        })?;
        match declared.location() {
            AppDatabaseLocation::SameAsEngineDatabase => Err(Failure::refused(
                RefusalKind::Deploy(DeployCode::AppDatabaseIsEngineDatabase),
                &format!(
                    "app database {:?} shares the Perennial database; it has no outbox table to install",
                    declared.name().as_str()
                ),
            )),
            AppDatabaseLocation::Separate(separate) => Ok(Self {
                database: declared.name().clone(),
                declared: separate.clone(),
                database_config: settings.config().connect().config().clone(),
            }),
        }
    }

    async fn install(self, on: &Connected) -> Result<OutboxInstallAnswer, Failure> {
        // The install is idempotent, so a lost reply is a lost connection, as
        // of a read, and never an unknown outcome.
        let site = read_site(CallName::InstallOutbox);
        let pools = open_pools(on, &site)?;
        let environment = ConnectionEnvironment::capture()
            .map_err(|cause| PoolSettingsError::Environment(cause).failure(&site))?;
        let outbox = AppOutbox::of_declaration(self.database.clone(), &self.declared);
        let app_pool = app_outbox_relay_pool(
            self.declared.database_url(),
            &self.database_config,
            LoopWork::NoLoops,
            &environment,
        )
        .map_err(|cause| cause.failure(&site))?;
        let installed =
            install_app_outbox(pools.main(), &app_pool, &outbox, on.statement_log()).await;
        app_pool.close();
        let state = installed.map_err(|error| install_failure(error, &site))?;
        Ok(match state {
            OutboxInstallState::Installed => OutboxInstallAnswer::Installed,
            OutboxInstallState::AlreadyCurrent => OutboxInstallAnswer::AlreadyCurrent,
        })
    }
}

/// The failure of an install.
///
/// Errors: the code sets of the call's refusal set.
fn install_failure(error: OutboxError, site: &crate::operations::CallSite) -> Failure {
    match error {
        OutboxError::SeparateDatabaseIsEngineDatabase { .. } => Failure::refused(
            RefusalKind::Deploy(DeployCode::AppDatabaseIsEngineDatabase),
            &error.to_string(),
        ),
        OutboxError::AppOutboxSchemaOld { detail } => Failure::refused(
            RefusalKind::Deploy(DeployCode::AppDatabaseOutboxSchemaOld),
            &detail,
        ),
        OutboxError::OutboxOfAnotherInstallation { .. } => Failure::refused(
            RefusalKind::Deploy(DeployCode::AppDatabaseOutboxOfAnotherInstallation),
            &error.to_string(),
        ),
        error @ (OutboxError::Send(_)
        | OutboxError::Start(_)
        | OutboxError::HeldSignal(_)
        | OutboxError::Validation(_)
        | OutboxError::Broker(_)
        | OutboxError::StatementBuild(_)
        | OutboxError::Installation(_)
        | OutboxError::InvalidCommandId { .. }
        | OutboxError::PayloadOverMaximum { .. }
        | OutboxError::AnswerDetailOverMaximum { .. }
        | OutboxError::AppOutboxTableMissing
        | OutboxError::CallOfAnotherDatabase { .. }
        | OutboxError::CallStorageMismatch { .. }
        | OutboxError::MalformedPayload { .. }
        | OutboxError::UnsupportedPayloadVersion { .. }
        | OutboxError::CorruptCommandRecord { .. }) => error.failure(site),
    }
}

/// The exact refusal set of `ops.install_outbox` (profile `outbox_install`
/// of the v10 model, without the client-only `TEXT_NOT_UTF8`).
const REFUSALS: &[RefusalCode] = &[
    RefusalCode::DatabaseUnreachable,
    RefusalCode::DatabaseConnectionLost,
    RefusalCode::DatabasePoolWaitTimedOut,
    RefusalCode::DatabaseConnectionLimitReached,
    RefusalCode::DatabaseServerResourcesExhausted,
    RefusalCode::DatabaseServerOutOfMemory,
    RefusalCode::DatabaseTransactionConflict,
    RefusalCode::DatabaseTransactionRolledBack,
    RefusalCode::DatabaseLockWaitTimedOut,
    RefusalCode::DatabaseStatementTimedOut,
    RefusalCode::DatabaseServerUnavailable,
    RefusalCode::DatabaseServerInternalError,
    RefusalCode::DatabaseConnectionException,
    RefusalCode::DatabaseConnectionRejected,
    RefusalCode::DatabaseConnectionClosed,
    RefusalCode::DatabaseConnectionDiscarded,
    RefusalCode::DatabaseProtocolViolation,
    RefusalCode::DatabaseIdleInTransactionSessionTimeout,
    RefusalCode::DatabaseTransactionResolutionUnknown,
    RefusalCode::DatabaseDeadlockDetected,
    RefusalCode::DatabaseTransactionIntegrityViolation,
    RefusalCode::DatabaseServerAdminShutdown,
    RefusalCode::DatabaseServerCrashShutdown,
    RefusalCode::DatabaseObjectNotInPrerequisiteState,
    RefusalCode::DatabaseObjectInUse,
    RefusalCode::DatabaseStorageFailed,
    RefusalCode::ClientCallsInFlightLimitReached,
    RefusalCode::AppDatabaseUnreachable,
    RefusalCode::DatabaseServerDiskFull,
    RefusalCode::DatabasePermissionDenied,
    RefusalCode::DatabaseSchemaObjectMissing,
    RefusalCode::DatabaseConfigurationLimitReached,
    RefusalCode::DatabaseDropped,
    RefusalCode::DatabaseDataCorrupted,
    RefusalCode::DatabaseReadOnly,
    RefusalCode::DatabaseAuthenticationRefused,
    RefusalCode::DatabaseConnectionSettingsUnreadable,
    RefusalCode::DatabaseConnectionVariableRefused,
    RefusalCode::DatabasePasswordMissing,
    RefusalCode::DatabaseAuthenticationFailedInClient,
    RefusalCode::DatabaseServerCertificateRefused,
    RefusalCode::DatabaseSchemaNewerThanClient,
    RefusalCode::DatabaseSchemaOlderThanClient,
    RefusalCode::DatabaseSchemaNotOwnChain,
    RefusalCode::DatabaseSchemaHasNoUpgradePath,
    RefusalCode::DatabaseSchemaVersionDiffersFromClient,
    RefusalCode::DatabaseOfOtherClientFamily,
    RefusalCode::DatabaseAuthorizationSpecificationInvalid,
    RefusalCode::DatabaseTableMissing,
    RefusalCode::DatabaseColumnMissing,
    RefusalCode::DatabaseFunctionMissing,
    RefusalCode::DatabaseSchemaMissing,
    RefusalCode::DatabasePartitionMissing,
    RefusalCode::DatabaseInstallationNotRecorded,
    RefusalCode::DatabaseInstallationTableMissing,
    RefusalCode::SessionUrlKeepsNoSessionState,
    RefusalCode::AppDatabaseReadRefused,
    RefusalCode::AppDatabaseIsEngineDatabase,
    RefusalCode::AppDatabaseOutboxSchemaOld,
    RefusalCode::AppDatabaseOutboxOfAnotherInstallation,
    RefusalCode::TextSizeOutOfRange,
    RefusalCode::TextHasNul,
    RefusalCode::AppDatabaseNotInConfig,
];

impl CoreOperation for InstallOutbox {
    const CALL: CallName = CallName::InstallOutbox;
    const REFUSALS: &'static [RefusalCode] = REFUSALS;
    type Answer = OutboxInstallAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        _mode: CallMode,
    ) -> OperationFuture<'a, OutboxInstallAnswer> {
        Box::pin(self.install(on))
    }
}
