//! Sending a task: the typed send with its options (the delay among them),
//! the read-back of the input before any statement, the resend of a failed
//! send, the send in a transaction that the caller owns and the read of its
//! command's answer, the typed functions of each app, and the closed
//! catalogs of send errors.

mod catalog;
mod function;
mod options;
pub(crate) mod send_in;

pub use catalog::TaskFunctionNotFound;
pub use function::{TaskFunction, TaskFunctionWithOptions};
pub use options::{IdempotencyKey, IdempotencyKeyInvalid, SendRetention, TaskSendOptions};
pub use send_in::{
    AppDatabase, AppTransaction, CommandAnswer, CommandId, DeclaredAppDatabase, Queued,
    TaskSendApplied, TaskSendInFailure,
};

#[cfg(feature = "sqlx")]
pub use crate::rerun::SqlxCaller;
#[cfg(feature = "tokio-postgres")]
pub use crate::rerun::TokioPostgresCaller;
/// The app databases of an app (`AppConfig::app_databases`), its names, and
/// the refusals of a name; the catalogs of a send in the caller's
/// transaction and of the read of a command's answer, defined once in the
/// core for every client. `TaskSendInError` names the caller's transaction
/// after each error (`CallerTransactionAfter`) and its retry rule
/// (`SendInRetry`).
pub use horsies_core::{
    AppDatabaseName, AppDatabaseNameRefused, AppDatabaseNotDeclared, AppDatabases,
    AppDatabasesRefused, CallerTransactionAfter, CommandIdInvalid, CommandReadError,
    CommandReadHandleError, CommandResult, FoundInstallation, InstallationId, LineAdvanceSeen,
    LineReadFailure, LineStage, ReleaseLine, SendInHandleError, SendInRetry, TaskSendInError,
    TaskSendRefused, TransactionNotUsableReason,
};
/// The caller's transaction and its adapters, shared with the rerun in the
/// caller's transaction (`horsies::rerun`).
pub use horsies_core::{CallerTransaction, SqlStateCode, SqlStateOf};

pub(crate) use catalog::TaskFunctions;
#[cfg(test)]
pub(crate) use function::send_options_text;

/// A whole number of seconds: the delay of a send
/// (`TaskSendOptions::delay`).
pub use horsies_core::manifest::WholeSeconds;
/// A retention period of whole days, for `SendRetention::Period`.
pub use horsies_core::RetentionDays;
/// The send catalog of the core: one variant per send code, each with the
/// facts of its state. `resend` accepts the three that are sent again
/// (`resend_target`): `AsyncContext`, `EnqueueFailed` and
/// `ReleaseLineNotYetAdvanced` (after the advance settles). It refuses
/// `IdempotencyKeyConflict`: a repeat of the same send does not complete it;
/// `ReleaseLineNewer` and `ReleaseLineSuperseded`: the database moved past
/// this build's line; and `ReleaseLineMigrationFailed`: a migration of the
/// advance failed for good, until an operator runs `upgrade` again.
pub use horsies_core::{
    BrokerRefusalCause, EnqueueFailureCause, TaskSendError, TaskSendErrorCode, TaskSendPayload,
};
