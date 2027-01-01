//! Failure outcomes of the statement layer and their SQLSTATE classification.
//!
//! A failed statement has exactly one of three outcomes:
//! - [`StatementFailure::NotSent`]: nothing reached the server.
//! - [`StatementFailure::StatementRefused`]: the server refused the statement
//!   with an ERROR. Nothing of the statement committed.
//! - [`StatementFailure::OutcomeUnknown`]: the statement went to the server and
//!   the reply was lost. The statement may have committed.
//!
//! Each failure also reports a [`Transience`]. `Transient` means the condition
//! may clear. It does not mean that a replay is safe: after `OutcomeUnknown`
//! the operation's own catalog decides the replay.

use std::error::Error as _;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use tokio_postgres::error::{DbError, Severity, SqlState};

use super::claim_of_call::CLAIM_OF_CALL_LOCKED_SQLSTATE;
use super::listener::SubscribeError;
use super::pool::PoolRole;
use super::url::MaskedUrl;
use crate::process_runtime::ProcessRuntimeRefusal;
use perennial_core_model::catalog::{DeployCausePasses, DeployCode, TransientCode};
use perennial_core_model::core::sql_state::SqlStateOf;

/// SQLSTATE classes whose errors may clear without a change by the user:
/// connection exception (08), transaction rollback (40), insufficient
/// resources (53), object not in prerequisite state (55) and operator
/// intervention (57). They decide for a SQLSTATE that has no code of its own
/// ([`sqlstate_code_transience`]).
pub const TRANSIENT_SQLSTATE_CLASSES: [&str; 5] = ["08", "40", "53", "55", "57"];

/// The SQLSTATE `internal_error` (`XX000`): the server failed inside, and the
/// same request may succeed later. The other codes of class XX (`XX001`
/// `data_corrupted`, `XX002` `index_corrupted`) stay until an operator
/// repairs the data.
pub(crate) const INTERNAL_ERROR_SQLSTATE: &str = "XX000";

/// The SQLSTATE of a statement that the server refuses because its
/// transaction is aborted (`in_failed_sql_transaction`). Only a transaction
/// whose statements a caller writes reaches it: the transaction of the
/// caller, and the transaction of a database step. Every other transaction of
/// the core ends at its first failed statement.
pub const IN_FAILED_SQL_TRANSACTION: &str = "25P02";

/// The SQLSTATE `read_only_sql_transaction`: the server takes no writes. A
/// standby, or a primary whose transactions are read-only, that a pooler, a
/// DNS name or a URL of several hosts still leads to during a failover. Every
/// later write on the same session meets it again, so a pool discards the
/// connection.
pub(crate) const READ_ONLY_SQL_TRANSACTION: &str = "25006";

/// The deepest `source()` chain walked to find a TLS certificate error.
const MAX_ERROR_CHAIN_DEPTH: usize = 8;

/// Whether the cause of a failure may clear on its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transience {
    /// The condition may clear; a later attempt may succeed.
    Transient,
    /// The condition stays until the configuration, the schema or the input
    /// changes.
    Permanent,
}

impl Transience {
    /// The transience that the `retryable` flag of an error records: the
    /// error catalogs set the flag from this classification, `true` exactly
    /// when the cause is transient. Pure.
    pub const fn of_retryable(retryable: bool) -> Self {
        match retryable {
            true => Self::Transient,
            false => Self::Permanent,
        }
    }

    /// The transience of a cause that a call answers with the deployment code
    /// `code`: transient exactly when the cause can pass with no change of the
    /// deployment ([`DeployCode::cause_passes`]). Pure.
    pub const fn of_deploy_code(code: DeployCode) -> Self {
        match code.cause_passes() {
            DeployCausePasses::WithNoChange => Self::Transient,
            DeployCausePasses::AfterAChange => Self::Permanent,
        }
    }
}

/// Whether a PostgreSQL SQLSTATE maps to a transient failure, a deployment
/// failure, an unknown commit outcome, or an unrecognized application/domain code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlStateClassification {
    Transient(TransientCode),
    Deploy(DeployCode),
    OutcomeUnknown,
    Unrecognized,
}

/// Whether `sqlstate` is PostgreSQL `undefined_table` (`42P01`), used to detect
/// a leaf partition dropped concurrently with a read.
pub fn is_undefined_table(sqlstate: Option<&str>) -> bool {
    matches!(sqlstate, Some("42P01"))
}

/// Classify a PostgreSQL SQLSTATE (or absence of one on transport loss) into
/// [`TransientCode`], [`DeployCode`], [`SqlStateClassification::OutcomeUnknown`],
/// or [`SqlStateClassification::Unrecognized`].
///
/// - `40003` (`statement_completion_unknown`) maps to
///   [`TransientCode::DatabaseStatementCompletionUnknown`] on read-only calls
///   and [`SqlStateClassification::OutcomeUnknown`] on writes.
/// - `08007` (`transaction_resolution_unknown`) maps to
///   [`TransientCode::DatabaseTransactionResolutionUnknown`] on reads and
///   [`SqlStateClassification::OutcomeUnknown`] on writes.
/// - `None` (transport lost without a SQLSTATE) maps to
///   [`TransientCode::DatabaseConnectionLost`] on reads and
///   [`SqlStateClassification::OutcomeUnknown`] on writes.
/// - An unknown SQLSTATE is [`SqlStateClassification::Unrecognized`]; its
///   class does not choose a known cause.
pub fn classify_transient_or_deploy(
    sqlstate: Option<&str>,
    is_read_only: bool,
) -> SqlStateClassification {
    let Some(code) = sqlstate else {
        return match is_read_only {
            true => SqlStateClassification::Transient(TransientCode::DatabaseConnectionLost),
            false => SqlStateClassification::OutcomeUnknown,
        };
    };

    match code {
        "40003" => match is_read_only {
            true => {
                SqlStateClassification::Transient(TransientCode::DatabaseStatementCompletionUnknown)
            }
            false => SqlStateClassification::OutcomeUnknown,
        },
        "08007" => match is_read_only {
            true => SqlStateClassification::Transient(
                TransientCode::DatabaseTransactionResolutionUnknown,
            ),
            false => SqlStateClassification::OutcomeUnknown,
        },
        "40001" | CLAIM_OF_CALL_LOCKED_SQLSTATE => {
            SqlStateClassification::Transient(TransientCode::DatabaseTransactionConflict)
        }
        "40P01" => SqlStateClassification::Transient(TransientCode::DatabaseDeadlockDetected),
        "40000" => SqlStateClassification::Transient(TransientCode::DatabaseTransactionRolledBack),
        "40002" => {
            SqlStateClassification::Transient(TransientCode::DatabaseTransactionIntegrityViolation)
        }
        "55P03" => SqlStateClassification::Transient(TransientCode::DatabaseLockWaitTimedOut),
        "57014" => SqlStateClassification::Transient(TransientCode::DatabaseStatementTimedOut),
        "57P01" => SqlStateClassification::Transient(TransientCode::DatabaseServerAdminShutdown),
        "57P02" => SqlStateClassification::Transient(TransientCode::DatabaseServerCrashShutdown),
        "57P03" => SqlStateClassification::Transient(TransientCode::DatabaseServerUnavailable),
        "55000" => {
            SqlStateClassification::Transient(TransientCode::DatabaseObjectNotInPrerequisiteState)
        }
        "55006" => SqlStateClassification::Transient(TransientCode::DatabaseObjectInUse),
        "53300" => SqlStateClassification::Transient(TransientCode::DatabaseConnectionLimitReached),
        "53200" => SqlStateClassification::Transient(TransientCode::DatabaseServerOutOfMemory),
        "53100" => SqlStateClassification::Deploy(DeployCode::DatabaseServerDiskFull),
        "53400" => SqlStateClassification::Deploy(DeployCode::DatabaseConfigurationLimitReached),
        "53000" => {
            SqlStateClassification::Transient(TransientCode::DatabaseServerResourcesExhausted)
        }
        "58030" => SqlStateClassification::Transient(TransientCode::DatabaseStorageFailed),
        "08000" => SqlStateClassification::Transient(TransientCode::DatabaseConnectionException),
        "08001" => SqlStateClassification::Transient(TransientCode::DatabaseUnreachable),
        "08003" => SqlStateClassification::Transient(TransientCode::DatabaseConnectionClosed),
        "08004" => SqlStateClassification::Transient(TransientCode::DatabaseConnectionRejected),
        "08006" => SqlStateClassification::Transient(TransientCode::DatabaseConnectionLost),
        "08P01" => SqlStateClassification::Transient(TransientCode::DatabaseProtocolViolation),
        "25P03" => SqlStateClassification::Transient(
            TransientCode::DatabaseIdleInTransactionSessionTimeout,
        ),
        READ_ONLY_SQL_TRANSACTION => SqlStateClassification::Deploy(DeployCode::DatabaseReadOnly),
        "28000" => {
            SqlStateClassification::Deploy(DeployCode::DatabaseAuthorizationSpecificationInvalid)
        }
        "28P01" => SqlStateClassification::Deploy(DeployCode::DatabaseAuthenticationRefused),
        "42501" => SqlStateClassification::Deploy(DeployCode::DatabasePermissionDenied),
        "42P01" => SqlStateClassification::Deploy(DeployCode::DatabaseTableMissing),
        "42703" => SqlStateClassification::Deploy(DeployCode::DatabaseColumnMissing),
        "42883" => SqlStateClassification::Deploy(DeployCode::DatabaseFunctionMissing),
        "3F000" => SqlStateClassification::Deploy(DeployCode::DatabaseSchemaMissing),
        "3D000" => SqlStateClassification::Deploy(DeployCode::DatabaseDropped),
        INTERNAL_ERROR_SQLSTATE => {
            SqlStateClassification::Transient(TransientCode::DatabaseServerInternalError)
        }
        "XX001" | "XX002" => SqlStateClassification::Deploy(DeployCode::DatabaseDataCorrupted),
        _ => SqlStateClassification::Unrecognized,
    }
}

/// The transience of a server error, by its SQLSTATE
/// ([`sqlstate_code_transience`]).
pub fn sqlstate_transience(code: &SqlState) -> Transience {
    sqlstate_code_transience(code.code())
}

/// The transience of a five-character SQLSTATE code. The code that a call
/// answers for it decides ([`classify_transient_or_deploy`]): a transient code
/// is transient, and a deployment code is as [`Transience::of_deploy_code`]
/// says. So the engine never repeats what a call answers as lasting, and never
/// gives up what a call answers as passing. A SQLSTATE with no code of its own
/// follows its class ([`TRANSIENT_SQLSTATE_CLASSES`]); one shorter than its
/// class is permanent. Pure.
///
/// A refused login (`28000`, `28P01`) is permanent: the connection plan reads
/// the password and the TLS files once, when the process starts, so a retry in
/// the process cannot pick up a rotated secret. The process ends, and its
/// supervisor starts it again with the new secret.
pub fn sqlstate_code_transience(code: &str) -> Transience {
    match classify_transient_or_deploy(Some(code), true) {
        // The server does not know what it did: it can answer a later call.
        SqlStateClassification::Transient(_) | SqlStateClassification::OutcomeUnknown => {
            Transience::Transient
        }
        SqlStateClassification::Deploy(code) => Transience::of_deploy_code(code),
        SqlStateClassification::Unrecognized => match code.get(..2) {
            Some(class) if TRANSIENT_SQLSTATE_CLASSES.contains(&class) => Transience::Transient,
            Some(_) | None => Transience::Permanent,
        },
    }
}

/// What a server error ends: the statement only, or the whole session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorScope {
    /// ERROR and lower: the statement's transaction ended; the session lives.
    Statement,
    /// FATAL or PANIC: the server closes the session after this message.
    Session,
}

/// The scope of a server error, from its non-localized severity. A server
/// older than 9.6 sends no such field; then the localized severity text is
/// read.
pub fn error_scope(error: &DbError) -> ErrorScope {
    match error.parsed_severity() {
        Some(Severity::Fatal | Severity::Panic) => ErrorScope::Session,
        Some(
            Severity::Error
            | Severity::Warning
            | Severity::Notice
            | Severity::Debug
            | Severity::Info
            | Severity::Log,
        ) => ErrorScope::Statement,
        None => match error.severity() {
            "FATAL" | "PANIC" => ErrorScope::Session,
            _ => ErrorScope::Statement,
        },
    }
}

/// Display of a server error: severity, SQLSTATE and message.
pub struct DbErrorText<'a>(pub &'a DbError);

impl fmt::Display for DbErrorText<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} {}: {}",
            self.0.severity(),
            self.0.code().code(),
            self.0.message(),
        )
    }
}

/// Display of a driver error and its causes. tokio-postgres writes only the
/// kind of an error (`error connecting to server`, `connection closed`) and
/// keeps its cause, such as the refused socket, as the `source()`. Each cause
/// follows after `: `, at most [`MAX_ERROR_CHAIN_DEPTH`] of them; a longer
/// chain ends with a note that more causes follow.
pub struct DriverErrorText<'a>(pub &'a tokio_postgres::Error);

impl fmt::Display for DriverErrorText<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_with_causes(formatter, self.0)
    }
}

/// Writes `error`, then each cause of its `source()` chain after `: `, at
/// most [`MAX_ERROR_CHAIN_DEPTH`] causes; a longer chain ends with a note
/// that more causes follow.
fn write_with_causes(
    formatter: &mut fmt::Formatter<'_>,
    error: &(dyn std::error::Error + 'static),
) -> fmt::Result {
    write!(formatter, "{error}")?;
    let mut current = error.source();
    for _ in 0..MAX_ERROR_CHAIN_DEPTH {
        let Some(cause) = current else {
            return Ok(());
        };
        write!(formatter, ": {cause}")?;
        current = cause.source();
    }
    match current {
        Some(_) => write!(
            formatter,
            " (more causes after the first {MAX_ERROR_CHAIN_DEPTH} are not shown)"
        ),
        None => Ok(()),
    }
}

/// A connection attempt failed.
#[derive(Debug, thiserror::Error)]
#[error("connecting to {masked_url} failed: {cause}")]
pub struct ConnectError {
    /// The URL of the attempt, with the password masked.
    pub masked_url: MaskedUrl,
    /// Why the attempt failed.
    pub cause: ConnectFailure,
}

/// Why a connection attempt failed.
#[derive(Debug, thiserror::Error)]
pub enum ConnectFailure {
    /// The whole attempt (socket, TLS, startup and authentication) did not end
    /// within its bound.
    #[error("no connection within {bound:?}")]
    TimedOut { bound: Duration },
    /// The server answered the startup with an error (for example a failed
    /// authentication, or too many connections).
    #[error("the server refused the connection: {}", DbErrorText(.0))]
    ServerRefused(Box<DbError>),
    /// The server asked for a password, and the connection plan has none. The
    /// driver stopped before the server answered, so there is no SQLSTATE.
    /// The text holds the kind of the driver error only.
    #[error(
        "the server asks for a password and the connection has none ({0}); set the password \
         in the URL, in PGPASSWORD or in ~/.pgpass"
    )]
    PasswordMissing(tokio_postgres::Error),
    /// The client could not complete the login exchange the server asked for:
    /// a login method that the driver does not have, a channel binding that
    /// the URL requires and the server does not use, or a wrong SCRAM proof
    /// of the server. The text holds the kind of the driver error only.
    #[error(
        "the client could not complete the login exchange the server asked for ({0}); check \
         the login method of the server and the channel_binding of the URL, and check the \
         identity of the server and the password"
    )]
    AuthenticationFailedInClient(tokio_postgres::Error),
    /// The TLS client refused the certificate of the server: an unknown
    /// authority, a certificate for another host name, or a time outside its
    /// validity. The same settings meet the same certificate again.
    #[error(
        "the certificate of the server is refused: {}; check the sslrootcert and the host name \
         of the URL, and the certificate of the server",
        DriverErrorText(.0)
    )]
    ServerCertificateRefused(tokio_postgres::Error),
    /// The driver refused its connection configuration for another reason
    /// than a missing password.
    #[error("the driver refused the connection settings ({0})")]
    SettingsRefusedByDriver(tokio_postgres::Error),
    /// The socket, the TLS handshake or the protocol failed, or the driver
    /// refused a server that takes no writes for a connection that asks for
    /// one (`target_session_attrs=read-write`: "database does not allow
    /// writes").
    #[error("the connection could not be made: {}", DriverErrorText(.0))]
    TransportFailed(tokio_postgres::Error),
    /// The connection opened, and its session setting statement failed. The
    /// connection is closed.
    #[error("the session setup `{statement}` failed: {}", DriverErrorText(.error))]
    SessionSetupFailed {
        statement: &'static str,
        error: tokio_postgres::Error,
    },
    /// The runtime of the process, which opens and drives every connection,
    /// cannot be used: nothing was connected.
    #[error("{0}")]
    RuntimeUnavailable(ProcessRuntimeRefusal),
}

/// Whether the driver configuration of an attempt holds a password.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConfiguredPassword {
    Present,
    Absent,
}

/// The kinds of a driver error that have their own cause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DriverErrorKind {
    Authentication,
    InvalidConfiguration,
    Other,
}

/// The kind of `error`. tokio-postgres keeps its kind private, and its
/// `Display` writes one fixed text for each kind, never the cause. This is the
/// one place that reads that text; the driver version is pinned, and the tests
/// of each cause fail when a text changes. The cause of the error is not read.
/// Pure.
fn driver_error_kind(error: &tokio_postgres::Error) -> DriverErrorKind {
    match error.to_string().as_str() {
        "authentication error" => DriverErrorKind::Authentication,
        "invalid configuration" => DriverErrorKind::InvalidConfiguration,
        _ => DriverErrorKind::Other,
    }
}

/// The cause of a driver error that carries no server error. With no password,
/// "invalid configuration" is the missing password: the driver gives it also for
/// host and port lists of unequal length, and the connection plan sets one host
/// and one port. Pure.
fn client_side_cause(password: ConfiguredPassword, error: tokio_postgres::Error) -> ConnectFailure {
    match (driver_error_kind(&error), password) {
        (DriverErrorKind::Authentication, _) => ConnectFailure::AuthenticationFailedInClient(error),
        (DriverErrorKind::InvalidConfiguration, ConfiguredPassword::Absent) => {
            ConnectFailure::PasswordMissing(error)
        }
        (DriverErrorKind::InvalidConfiguration, ConfiguredPassword::Present) => {
            ConnectFailure::SettingsRefusedByDriver(error)
        }
        (DriverErrorKind::Other, _) => match tls_failure(&error) {
            TlsFailure::CertificateRefused => ConnectFailure::ServerCertificateRefused(error),
            TlsFailure::OtherTls | TlsFailure::NotTls => ConnectFailure::TransportFailed(error),
        },
    }
}

impl ConnectError {
    /// Classifies a driver error of a connection attempt whose configuration
    /// holds `password`.
    pub(crate) fn from_driver(
        masked_url: MaskedUrl,
        password: ConfiguredPassword,
        error: tokio_postgres::Error,
    ) -> Self {
        let server_error = error.as_db_error().cloned();
        let cause = match server_error {
            Some(server_error) => ConnectFailure::ServerRefused(Box::new(server_error)),
            None => client_side_cause(password, error),
        };
        ConnectError { masked_url, cause }
    }

    /// Whether the failure may clear. A refused server certificate follows the
    /// code that a call answers for it, `DATABASE_SERVER_CERTIFICATE_REFUSED`
    /// ([`Transience::of_deploy_code`]). Permanent are a missing password, a
    /// login that the client cannot complete and settings that the driver
    /// refuses; other transport failures are transient; a server refusal and a
    /// failed session setup follow the SQLSTATE class (a setup failure with no
    /// server error is transient).
    pub fn transience(&self) -> Transience {
        match &self.cause {
            ConnectFailure::TimedOut { .. } => Transience::Transient,
            ConnectFailure::ServerRefused(error) => sqlstate_transience(error.code()),
            ConnectFailure::ServerCertificateRefused(_) => {
                Transience::of_deploy_code(DeployCode::DatabaseServerCertificateRefused)
            }
            ConnectFailure::PasswordMissing(_)
            | ConnectFailure::AuthenticationFailedInClient(_)
            | ConnectFailure::SettingsRefusedByDriver(_) => Transience::Permanent,
            ConnectFailure::TransportFailed(_) => Transience::Transient,
            ConnectFailure::SessionSetupFailed { error, .. } => driver_error_transience(error),
            ConnectFailure::RuntimeUnavailable(refusal) => match refusal {
                ProcessRuntimeRefusal::ForkedAfterStart { .. } => Transience::Permanent,
                ProcessRuntimeRefusal::StartFailed { .. } => Transience::Transient,
            },
        }
    }

    /// Whether `sslmode=prefer` tries again without TLS after this failure,
    /// as libpq does: after a failed TLS handshake, or after a server refusal
    /// of the session. A timeout and a socket failure are not tried again.
    pub(crate) fn plain_retry(&self) -> PlainRetry {
        match &self.cause {
            ConnectFailure::ServerRefused(_) | ConnectFailure::ServerCertificateRefused(_) => {
                PlainRetry::Allowed
            }
            ConnectFailure::TransportFailed(error) => match tls_failure(error) {
                TlsFailure::CertificateRefused | TlsFailure::OtherTls => PlainRetry::Allowed,
                TlsFailure::NotTls => PlainRetry::NotAllowed,
            },
            ConnectFailure::TimedOut { .. }
            | ConnectFailure::PasswordMissing(_)
            | ConnectFailure::AuthenticationFailedInClient(_)
            | ConnectFailure::SettingsRefusedByDriver(_)
            | ConnectFailure::SessionSetupFailed { .. }
            | ConnectFailure::RuntimeUnavailable(_) => PlainRetry::NotAllowed,
        }
    }
}

/// Whether a failed `sslmode=prefer` attempt is followed by a plain attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PlainRetry {
    Allowed,
    NotAllowed,
}

/// The TLS part of a transport failure.
enum TlsFailure {
    /// rustls refused the server certificate.
    CertificateRefused,
    /// Another rustls error: the handshake failed.
    OtherTls,
    /// No rustls error in the chain.
    NotTls,
}

/// Walks the error's source chain (at most [`MAX_ERROR_CHAIN_DEPTH`] links)
/// for a rustls error. tokio-rustls wraps rustls errors in an `io::Error`,
/// whose `source()` skips the wrapped error, so each `io::Error` is opened
/// with `get_ref`.
fn tls_failure(error: &tokio_postgres::Error) -> TlsFailure {
    let mut current = error.source();
    for _ in 0..MAX_ERROR_CHAIN_DEPTH {
        let Some(link) = current else {
            return TlsFailure::NotTls;
        };
        let wrapped = link
            .downcast_ref::<std::io::Error>()
            .and_then(|io_error| io_error.get_ref())
            .and_then(|inner| inner.downcast_ref::<rustls::Error>());
        match link.downcast_ref::<rustls::Error>().or(wrapped) {
            Some(rustls::Error::InvalidCertificate(_)) => return TlsFailure::CertificateRefused,
            Some(_) => return TlsFailure::OtherTls,
            None => current = link.source(),
        }
    }
    TlsFailure::NotTls
}

/// A checkout from a core pool failed. Nothing was sent.
#[derive(Debug, thiserror::Error)]
pub enum CheckoutFailure {
    /// No connection became free within the checkout wait.
    #[error("the {role} pool had no free connection within {waited:?}")]
    TimedOut { role: PoolRole, waited: Duration },
    /// The pool had room, and opening a new connection failed.
    #[error("the {role} pool could not open a connection: {cause}")]
    ConnectFailed {
        role: PoolRole,
        cause: Box<ConnectError>,
    },
    /// The pool was closed on purpose. Not retryable.
    #[error("the {role} pool is closed")]
    PoolClosed { role: PoolRole },
    /// The URL does not keep a transaction (PgBouncer statement pooling).
    /// Not retryable until the URL or the PgBouncer pool mode changes.
    #[error(
        "{masked_url} does not keep a transaction (PgBouncer statement pooling); use a direct \
         URL, or PgBouncer session or transaction pooling"
    )]
    StatementPooledUrl { masked_url: MaskedUrl },
    /// A prepared statement was lost, and a new check shows why: the URL keeps no session
    /// state. A connection behind it can run a statement of another client under its own
    /// name, so the pool gives none out. Not retryable: the same URL fails again.
    #[error(
        "LISTEN on {masked_url} received no NOTIFY within {} ms: the session URL does not keep \
         session state (for example PgBouncer transaction pooling), or it leads to another \
         database than the database URL; give a direct or session-pooled URL of the same database",
        .waited.as_millis()
    )]
    UrlKeepsNoSession {
        masked_url: MaskedUrl,
        waited: Duration,
    },
    /// A prepared statement was lost, and the new check of the URL could not finish. The next
    /// checkout checks again.
    #[error(
        "a server session lost a prepared statement, and the new session check of the {role} \
         pool could not finish: {cause}"
    )]
    SessionCheckUnfinished {
        role: PoolRole,
        cause: Arc<SessionCheckUnfinished>,
    },
    /// The statement-pooling check could not finish; the URL was not judged.
    #[error("the statement-pooling check on the {role} pool could not finish: {cause}")]
    PoolingCheckFailed {
        role: PoolRole,
        cause: PoolingCheckFailure,
    },
}

impl CheckoutFailure {
    /// Whether the failure may clear.
    pub fn transience(&self) -> Transience {
        match self {
            CheckoutFailure::TimedOut { .. } => Transience::Transient,
            CheckoutFailure::ConnectFailed { cause, .. } => cause.transience(),
            CheckoutFailure::PoolClosed { .. } => Transience::Permanent,
            CheckoutFailure::StatementPooledUrl { .. } => Transience::Permanent,
            CheckoutFailure::PoolingCheckFailed { cause, .. } => cause.transience(),
            CheckoutFailure::UrlKeepsNoSession { .. } => Transience::Permanent,
            CheckoutFailure::SessionCheckUnfinished { cause, .. } => cause.transience(),
        }
    }
}

/// The transience of a driver error: by its SQLSTATE when the server answered
/// ([`sqlstate_transience`]), else transient (no answer came). The one reading
/// of a driver error for every error of this layer that holds one. Pure.
pub(super) fn driver_error_transience(error: &tokio_postgres::Error) -> Transience {
    match error.as_db_error() {
        Some(server_error) => sqlstate_transience(server_error.code()),
        None => Transience::Transient,
    }
}

/// Why the session check of a pool in doubt could not finish.
#[derive(Debug, thiserror::Error)]
pub enum SessionCheckUnfinished {
    #[error("it could not listen: {0}")]
    Listen(SubscribeError),
    #[error("{0}")]
    Connect(ConnectError),
    #[error("it could not send its NOTIFY: {}", DriverErrorText(.0))]
    Notify(tokio_postgres::Error),
    #[error("its NOTIFY did not end within {bound:?}")]
    NotifyTimedOut { bound: Duration },
    #[error("its listener lost the connection")]
    ListenerInterrupted,
}

impl SessionCheckUnfinished {
    /// Whether the cause may clear: as the refusal of the call reads it. Pure.
    pub fn transience(&self) -> Transience {
        match self {
            SessionCheckUnfinished::Listen(error) => error.transience(),
            SessionCheckUnfinished::Connect(error) => error.transience(),
            SessionCheckUnfinished::Notify(error) => driver_error_transience(error),
            SessionCheckUnfinished::NotifyTimedOut { .. }
            | SessionCheckUnfinished::ListenerInterrupted => Transience::Transient,
        }
    }
}

/// Why the statement-pooling check could not finish.
#[derive(Debug, thiserror::Error)]
pub enum PoolingCheckFailure {
    /// `SELECT 1` failed, so the check could not judge the URL.
    #[error("SELECT 1 failed: {}", DriverErrorText(.0))]
    SelectFailed(tokio_postgres::Error),
    /// The connection broke during the two-statement transaction.
    #[error("the connection broke during the check: {}", DriverErrorText(.0))]
    ConnectionLost(tokio_postgres::Error),
    /// The check did not end within its bound.
    #[error("the check did not end within {bound:?}")]
    TimedOut { bound: Duration },
}

impl PoolingCheckFailure {
    /// Whether the cause may clear: as the refusal of the call reads it. Pure.
    pub fn transience(&self) -> Transience {
        match self {
            PoolingCheckFailure::SelectFailed(error) => driver_error_transience(error),
            PoolingCheckFailure::ConnectionLost(_) | PoolingCheckFailure::TimedOut { .. } => {
                Transience::Transient
            }
        }
    }
}

/// A statement failed. The variant is the outcome; `statement` names the
/// statement.
#[derive(Debug, thiserror::Error)]
pub enum StatementFailure {
    /// Nothing reached the server. Nothing changed.
    #[error("statement `{statement}` was not sent: {cause}")]
    NotSent {
        statement: &'static str,
        cause: NotSentCause,
    },
    /// The server refused the statement with an ERROR. Nothing of the
    /// statement committed. The connection stays usable, except after
    /// `read_only_sql_transaction` (25006): its server takes no writes, so
    /// the pool discards it.
    #[error("statement `{statement}` was refused: {cause}")]
    StatementRefused {
        statement: &'static str,
        cause: RefusalCause,
    },
    /// The statement went to the server and its reply was lost. It may have
    /// committed. The connection was discarded.
    #[error("statement `{statement}` has an unknown outcome: {cause}")]
    OutcomeUnknown {
        statement: &'static str,
        cause: UnknownOutcomeCause,
    },
}

/// Whether `code` says that PostgreSQL rolled a transaction back so that others go on: a
/// deadlock or a serialization failure. Pure.
fn is_rolled_back(code: &SqlState) -> bool {
    *code == SqlState::T_R_DEADLOCK_DETECTED || *code == SqlState::T_R_SERIALIZATION_FAILURE
}

impl StatementFailure {
    /// The name of the statement that failed.
    pub fn statement(&self) -> &'static str {
        match self {
            StatementFailure::NotSent { statement, .. }
            | StatementFailure::StatementRefused { statement, .. }
            | StatementFailure::OutcomeUnknown { statement, .. } => statement,
        }
    }

    /// Whether the cause may clear. For `OutcomeUnknown` this says nothing
    /// about whether a replay is safe.
    pub fn transience(&self) -> Transience {
        match self {
            StatementFailure::NotSent { cause, .. } => cause.transience(),
            StatementFailure::StatementRefused { cause, .. } => cause.transience(),
            StatementFailure::OutcomeUnknown { .. } => Transience::Transient,
        }
    }

    /// Whether the statement was not sent because the pool was closed on
    /// purpose: the worker or the handle stops, and no later statement of
    /// that pool can run. Pure.
    pub fn pool_is_closed(&self) -> bool {
        matches!(
            self,
            StatementFailure::NotSent {
                cause: NotSentCause::Checkout(CheckoutFailure::PoolClosed { .. }),
                ..
            }
        )
    }

    /// Whether the server said that the statement waited: it answered
    /// `query_canceled` after the bound of the statement, or gave up its wait
    /// for a lock (`55P03`). The server works, and the statement did not end.
    /// Pure.
    pub fn waited_in_the_server(&self) -> bool {
        match self {
            StatementFailure::StatementRefused { cause, .. } => match cause {
                RefusalCause::CancelledAfterBound { .. } => true,
                RefusalCause::Server(error) => *error.code() == SqlState::LOCK_NOT_AVAILABLE,
            },
            StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => false,
        }
    }

    /// Whether the database answered and the same send can work: the statement
    /// waited in the server ([`Self::waited_in_the_server`]), or PostgreSQL
    /// ended its transaction to break a deadlock (`40P01`) or for a
    /// serialization failure (`40001`). No other code of class 40 is in the
    /// answer: after `40003` the outcome of the statement is unknown. Pure.
    pub fn database_answered_and_same_send_can_work(&self) -> bool {
        match self {
            StatementFailure::StatementRefused { cause, .. } => {
                self.waited_in_the_server() || is_rolled_back(cause.server_error().code())
            }
            StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => false,
        }
    }

    /// Whether PostgreSQL ended the transaction of the statement to break a deadlock (`40P01`)
    /// or for a serialization failure (`40001`), also as the answer to its commit: nothing of
    /// the transaction is in the database. Pure.
    pub fn server_rolled_the_transaction_back(&self) -> bool {
        match self {
            StatementFailure::StatementRefused { cause, .. } => {
                is_rolled_back(cause.server_error().code())
            }
            StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => false,
        }
    }

    /// Whether the server refused the statement because it names a function
    /// or a table that the database does not have (SQLSTATE `42883` or
    /// `42P01`), or names it in a schema that the database does not have
    /// (`3F000`). Pure.
    pub fn names_a_missing_object(&self) -> bool {
        match self {
            StatementFailure::StatementRefused { cause, .. } => {
                MISSING_OBJECT_SQLSTATES.contains(&cause.server_error().code().code())
            }
            StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => false,
        }
    }

    /// Whether the statement was not sent because the deadline of its unit of
    /// work had passed before it: the steps before it used up the time. (A
    /// checkout that found no free connection waited for a time above zero.)
    /// Pure.
    pub fn deadline_had_passed(&self) -> bool {
        matches!(
            self,
            StatementFailure::NotSent {
                cause: NotSentCause::Checkout(CheckoutFailure::TimedOut { waited, .. }),
                ..
            } if waited.is_zero()
        )
    }
}

/// SQLSTATEs of a statement that names a function or a table that the
/// database does not have: `undefined_function`, `undefined_table`, and
/// `invalid_schema_name` for a name in a schema that does not exist.
const MISSING_OBJECT_SQLSTATES: [&str; 3] = ["42883", "42P01", "3F000"];

/// Why nothing reached the server.
#[derive(Debug, thiserror::Error)]
pub enum NotSentCause {
    /// The checkout failed.
    #[error("{0}")]
    Checkout(CheckoutFailure),
    /// The checked-out connection was already closed.
    #[error("the connection was closed before the statement was sent")]
    ConnectionClosed,
    /// The prepare round trip failed. The statement itself did not run.
    #[error("preparing the statement failed before it ran: {}", DriverErrorText(.0))]
    PrepareFailed(tokio_postgres::Error),
    /// An earlier failure discarded this connection (or dropped its open
    /// transaction); nothing more runs on it. Check out another connection.
    #[error("the connection was discarded after an earlier failure; check out another one")]
    ConnectionDiscarded,
    /// The server does not have the statement under the name that this connection gave it.
    /// The statement did not run. The connection was discarded, and its pool checks again
    /// that its URL keeps a session.
    #[error(
        "the server session does not have the prepared statement of its connection: {}",
        DbErrorText(.0)
    )]
    StatementNameLost(Box<DbError>),
    /// The transaction can only roll back. Nothing of it committed.
    #[error("the transaction is aborted: {by}")]
    TransactionAborted { by: AbortedBy },
}

/// What made a transaction able only to roll back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AbortedBy {
    /// The server refused the statement `name` of the transaction, with the
    /// SQLSTATE `state`.
    Statement {
        name: &'static str,
        state: SqlStateOf,
    },
    /// A call of Perennial in the transaction was refused, so the writes of the
    /// transaction must not commit without the call.
    RefusedCall,
}

/// The SQLSTATE class `transaction_rollback`: the server rolled the transaction
/// back for a conflict with another one (a deadlock, a serialization failure).
const TRANSACTION_ROLLBACK_CLASS: &str = "40";

impl AbortedBy {
    /// Whether the server aborted the transaction for a conflict with another
    /// one: the same transaction can commit when it runs again. Pure.
    pub fn is_a_conflict(self) -> bool {
        match self {
            Self::Statement {
                state: SqlStateOf::Database(code),
                ..
            } => code.as_str().starts_with(TRANSACTION_ROLLBACK_CLASS),
            Self::Statement {
                state:
                    SqlStateOf::DatabaseCodeAbsent
                    | SqlStateOf::DatabaseCodeMalformed
                    | SqlStateOf::ConnectionLost
                    | SqlStateOf::NotADatabaseError,
                ..
            }
            | Self::RefusedCall => false,
        }
    }
}

impl fmt::Display for AbortedBy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Statement {
                name,
                state: SqlStateOf::Database(code),
            } => write!(
                f,
                "the server refused its statement `{name}` with the SQLSTATE {code}"
            ),
            Self::Statement {
                name,
                state:
                    SqlStateOf::DatabaseCodeAbsent
                    | SqlStateOf::DatabaseCodeMalformed
                    | SqlStateOf::ConnectionLost
                    | SqlStateOf::NotADatabaseError,
            } => write!(f, "the server refused its statement `{name}`"),
            Self::RefusedCall => f.write_str("a call of Perennial was refused in it"),
        }
    }
}

impl NotSentCause {
    /// Whether the cause may clear.
    pub fn transience(&self) -> Transience {
        match self {
            NotSentCause::Checkout(failure) => failure.transience(),
            NotSentCause::ConnectionClosed => Transience::Transient,
            NotSentCause::PrepareFailed(error) => driver_error_transience(error),
            NotSentCause::ConnectionDiscarded | NotSentCause::StatementNameLost(_) => {
                Transience::Transient
            }
            NotSentCause::TransactionAborted { by } => match by.is_a_conflict() {
                true => Transience::Transient,
                false => Transience::Permanent,
            },
        }
    }
}

/// Why the server refused the statement.
#[derive(Debug, thiserror::Error)]
pub enum RefusalCause {
    /// The server answered with an ERROR.
    #[error("{}", DbErrorText(.0))]
    Server(Box<DbError>),
    /// The statement ran past its bound; the core sent a cancel request and
    /// the server answered with `query_canceled` (57014).
    #[error("cancelled after the bound of {bound:?}: {}", DbErrorText(.error))]
    CancelledAfterBound {
        bound: Duration,
        error: Box<DbError>,
    },
}

impl RefusalCause {
    /// Whether the cause may clear, by the SQLSTATE class.
    pub fn transience(&self) -> Transience {
        match self {
            RefusalCause::Server(error) => sqlstate_transience(error.code()),
            RefusalCause::CancelledAfterBound { error, .. } => sqlstate_transience(error.code()),
        }
    }

    /// The server error behind the refusal.
    pub fn server_error(&self) -> &DbError {
        match self {
            RefusalCause::Server(error) | RefusalCause::CancelledAfterBound { error, .. } => error,
        }
    }
}

/// Why the outcome of a sent statement is unknown.
#[derive(Debug, thiserror::Error)]
pub enum UnknownOutcomeCause {
    /// The connection closed after the statement was sent.
    #[error("the connection was lost after the statement was sent: {}", DriverErrorText(.0))]
    ConnectionLost(tokio_postgres::Error),
    /// The server ended the session (FATAL or PANIC) after the statement was
    /// sent; it may have committed before the session ended.
    #[error("the server ended the session after the statement was sent: {}", DbErrorText(.0))]
    SessionTerminated(Box<DbError>),
    /// The driver failed with an error that is not a server error while the
    /// connection stayed open (a parameter value that does not encode, or a
    /// protocol message the driver did not expect).
    #[error("the driver failed after the statement was handed to it: {}", DriverErrorText(.0))]
    DriverFailed(tokio_postgres::Error),
    /// No reply came within the statement bound and the cancel grace after it.
    #[error(
        "no reply within the bound of {bound:?} and the cancel grace of {grace:?}; \
         cancel request: {cancel}"
    )]
    NoReplyWithinBound {
        bound: Duration,
        grace: Duration,
        cancel: CancelRequestOutcome,
    },
    /// No reply to a commit came within its bound. The core did not cancel it,
    /// so the server can still commit it, and nobody reads it before that. The
    /// commit waits for a synchronous standby, or work inside it still runs.
    ///
    /// One statement that writes with no transaction around it has this outcome too:
    /// it can still wait for a lock then. The server ends such a statement at the
    /// `statement_timeout` that the core sets for the session, 10 s after
    /// the longest unit of work of the pool.
    #[error(
        "no answer to the commit within {bound:?}; it was not cancelled and can still be \
         committed"
    )]
    CommitNotAnswered { bound: Duration },
    /// The reply was success, and before it the server warned that it
    /// cancelled the wait for synchronous replication (a cancel request
    /// of an operator reached it during that wait). The statement committed on
    /// the primary and may not be on a standby; a failover can lose it.
    #[error(
        "the server cancelled the wait for synchronous replication: the statement committed \
         on the primary and may not be on a standby"
    )]
    ReplicationWaitCancelled,
    /// The part of the core that ran the statement ended with no answer: it panicked, and the
    /// log has the text of the panic. The statement may have committed before.
    #[error(
        "the core ended its work on the statement before it gave the answer; the log has the cause"
    )]
    WorkEndedWithNoAnswer,
}

/// What happened to the cancel request sent after a statement bound.
#[derive(Debug)]
pub enum CancelRequestOutcome {
    /// The server accepted the cancel request. PostgreSQL does not report
    /// whether a statement was cancelled by it.
    Sent,
    /// The cancel connection failed.
    Failed(tokio_postgres::Error),
    /// The cancel connection did not end within its bound.
    TimedOut { bound: Duration },
}

impl fmt::Display for CancelRequestOutcome {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CancelRequestOutcome::Sent => formatter.write_str("sent"),
            CancelRequestOutcome::Failed(error) => {
                write!(formatter, "failed: {}", DriverErrorText(error))
            }
            CancelRequestOutcome::TimedOut { bound } => {
                write!(formatter, "no answer within {bound:?}")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A link of an error chain of `depth` more links, for the chain tests.
    #[derive(Debug)]
    struct Link {
        depth: usize,
        next: Option<Box<Link>>,
    }

    fn chain(links: usize) -> Link {
        (0..links).rev().fold(
            Link {
                depth: links,
                next: None,
            },
            |next, depth| Link {
                depth,
                next: Some(Box::new(next)),
            },
        )
    }

    impl fmt::Display for Link {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "link {}", self.depth)
        }
    }

    impl std::error::Error for Link {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.next
                .as_deref()
                .map(|next| next as &(dyn std::error::Error + 'static))
        }
    }

    struct ChainText<'a>(&'a Link);

    impl fmt::Display for ChainText<'_> {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write_with_causes(formatter, self.0)
        }
    }

    #[tokio::test]
    async fn a_transport_failure_names_the_cause_of_the_driver_error() {
        let error = tokio_postgres::connect(
            "host=127.0.0.1 port=1 user=nobody connect_timeout=5",
            tokio_postgres::NoTls,
        )
        .await
        .err()
        .expect("nothing listens on port 1");
        let cause = error
            .source()
            .expect("a refused connect keeps its socket error as the source")
            .to_string();

        let text = ConnectFailure::TransportFailed(error).to_string();

        assert_eq!(
            text,
            format!("the connection could not be made: error connecting to server: {cause}")
        );
    }

    #[test]
    fn an_error_without_a_cause_is_its_own_text() {
        assert_eq!(ChainText(&chain(0)).to_string(), "link 0");
    }

    #[test]
    fn each_cause_within_the_bound_follows_its_error() {
        assert_eq!(
            ChainText(&chain(3)).to_string(),
            "link 0: link 1: link 2: link 3"
        );
    }

    #[test]
    fn a_chain_past_the_bound_ends_with_a_note() {
        let text = ChainText(&chain(MAX_ERROR_CHAIN_DEPTH + 2)).to_string();

        assert_eq!(
            text,
            format!(
                "link 0: link 1: link 2: link 3: link 4: link 5: link 6: link 7: link 8 \
                 (more causes after the first {MAX_ERROR_CHAIN_DEPTH} are not shown)"
            )
        );
    }

    #[test]
    fn transient_classes_are_the_five_named_classes() {
        for code in [
            "08006", "08P01", "40001", "40P01", "53300", "55P03", "57014", "57P01",
        ] {
            assert_eq!(
                sqlstate_code_transience(code),
                Transience::Transient,
                "{code}"
            );
        }
    }

    #[test]
    fn other_classes_are_permanent() {
        for code in [
            "23505", "42P01", "42883", "28P01", "3D000", "0A000", "22P02", "XX001", "XX002",
        ] {
            assert_eq!(
                sqlstate_code_transience(code),
                Transience::Permanent,
                "{code}"
            );
        }
    }

    /// The rule of the two answers: what a call answers for a SQLSTATE and what
    /// the engine does with it come from one table. Each SQLSTATE that has a code
    /// is here with the engine's side of it.
    #[test]
    fn the_transience_of_a_sqlstate_is_the_one_of_its_code() {
        let mut deploy = Vec::new();
        for state in all_sqlstates() {
            let transience = sqlstate_code_transience(&state);
            match classify_transient_or_deploy(Some(&state), true) {
                SqlStateClassification::Transient(code) => {
                    assert_eq!(transience, Transience::Transient, "{state} {code:?}");
                }
                SqlStateClassification::Deploy(code) => {
                    assert_eq!(transience, Transience::of_deploy_code(code), "{state}");
                    deploy.push((state, transience));
                }
                SqlStateClassification::OutcomeUnknown => {
                    panic!("{state}: a read has no unknown outcome")
                }
                SqlStateClassification::Unrecognized => {}
            }
        }
        let passes: Vec<&str> = deploy
            .iter()
            .filter(|(_, transience)| *transience == Transience::Transient)
            .map(|(state, _)| state.as_str())
            .collect();
        assert_eq!(passes, ["25006", "53100"], "a failover, and a full disk");
        assert!(deploy.contains(&("53400".to_owned(), Transience::Permanent)));
    }

    /// Every SQLSTATE of the classes that PostgreSQL has, in the letters and
    /// digits that its codes use.
    fn all_sqlstates() -> impl Iterator<Item = String> {
        const SIGNS: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
        let classes = [
            "08", "22", "25", "28", "3D", "3F", "40", "42", "53", "55", "57", "58", "XX",
        ];
        classes.into_iter().flat_map(|class| {
            (0..SIGNS.len().pow(3)).map(move |number| {
                let sign =
                    |place: u32| char::from(SIGNS[number / SIGNS.len().pow(place) % SIGNS.len()]);
                format!("{class}{}{}{}", sign(2), sign(1), sign(0))
            })
        })
    }

    #[test]
    fn a_sqlstate_with_no_code_follows_its_class() {
        for (state, transience) in [
            ("55P02", Transience::Transient),
            ("57P05", Transience::Transient),
            ("25001", Transience::Permanent),
            ("25P02", Transience::Permanent),
            ("58000", Transience::Permanent),
            ("58P01", Transience::Permanent),
        ] {
            assert_eq!(
                classify_transient_or_deploy(Some(state), true),
                SqlStateClassification::Unrecognized,
                "{state}"
            );
            assert_eq!(sqlstate_code_transience(state), transience, "{state}");
        }
    }

    /// A refused login stays permanent: the connection plan reads the
    /// password and the TLS files once, when the process starts, so a retry
    /// in the process sends the same secret. The process ends, and its
    /// supervisor starts it again with the rotated secret.
    #[test]
    fn a_refused_login_stays_permanent() {
        for code in ["28000", "28P01"] {
            assert_eq!(
                sqlstate_code_transience(code),
                Transience::Permanent,
                "{code}"
            );
        }
        assert_eq!(
            sqlstate_transience(&SqlState::INVALID_PASSWORD),
            Transience::Permanent
        );
        assert_eq!(
            sqlstate_transience(&SqlState::INVALID_AUTHORIZATION_SPECIFICATION),
            Transience::Permanent
        );
    }

    #[test]
    fn the_retryable_flag_records_the_transience() {
        assert_eq!(Transience::of_retryable(true), Transience::Transient);
        assert_eq!(Transience::of_retryable(false), Transience::Permanent);
    }

    #[test]
    fn a_code_shorter_than_its_class_is_permanent() {
        assert_eq!(sqlstate_code_transience(""), Transience::Permanent);
        assert_eq!(sqlstate_code_transience("5"), Transience::Permanent);
    }

    #[test]
    fn typed_sqlstate_follows_its_class() {
        assert_eq!(
            sqlstate_transience(&SqlState::T_R_SERIALIZATION_FAILURE),
            Transience::Transient
        );
        assert_eq!(
            sqlstate_transience(&SqlState::QUERY_CANCELED),
            Transience::Transient
        );
        assert_eq!(
            sqlstate_transience(&SqlState::ADMIN_SHUTDOWN),
            Transience::Transient
        );
        assert_eq!(
            sqlstate_transience(&SqlState::UNIQUE_VIOLATION),
            Transience::Permanent
        );
        assert_eq!(
            sqlstate_transience(&SqlState::UNDEFINED_FUNCTION),
            Transience::Permanent
        );
    }

    #[test]
    fn pool_closed_is_permanent_and_a_wait_timeout_is_transient() {
        let closed = CheckoutFailure::PoolClosed {
            role: PoolRole::Main,
        };
        let waited = CheckoutFailure::TimedOut {
            role: PoolRole::Main,
            waited: Duration::from_secs(1),
        };
        assert_eq!(closed.transience(), Transience::Permanent);
        assert_eq!(waited.transience(), Transience::Transient);
    }

    #[test]
    fn a_statement_pooled_url_is_permanent() {
        let failure = CheckoutFailure::StatementPooledUrl {
            masked_url: MaskedUrl::for_tests("postgresql://u:***@h:6432/d"),
        };
        assert_eq!(failure.transience(), Transience::Permanent);
    }

    #[test]
    fn an_unknown_outcome_is_transient() {
        let failure = StatementFailure::OutcomeUnknown {
            statement: "probe",
            cause: UnknownOutcomeCause::NoReplyWithinBound {
                bound: Duration::from_secs(1),
                grace: Duration::from_secs(1),
                cancel: CancelRequestOutcome::TimedOut {
                    bound: Duration::from_secs(1),
                },
            },
        };
        assert_eq!(failure.transience(), Transience::Transient);
        assert_eq!(failure.statement(), "probe");
    }

    /// A statement that the server refused with the SQLSTATE `code`.
    async fn refused_with(code: &str) -> StatementFailure {
        let error = crate::db_test_support::errors::raised_server_error(code, "test refusal").await;
        StatementFailure::StatementRefused {
            statement: "probe",
            cause: RefusalCause::Server(Box::new(error)),
        }
    }

    #[tokio::test]
    async fn the_same_send_can_work_after_a_wait_in_the_server_or_a_conflict() {
        let canceled =
            crate::db_test_support::errors::raised_server_error("57014", "canceled").await;
        let cancelled_after_bound = StatementFailure::StatementRefused {
            statement: "probe",
            cause: RefusalCause::CancelledAfterBound {
                bound: Duration::from_secs(1),
                error: Box::new(canceled),
            },
        };
        assert!(cancelled_after_bound.database_answered_and_same_send_can_work());
        for (code, can_work) in [
            ("55P03", true),
            ("40P01", true),
            ("40001", true),
            ("40003", false),
            ("23505", false),
        ] {
            assert_eq!(
                refused_with(code)
                    .await
                    .database_answered_and_same_send_can_work(),
                can_work,
                "{code}"
            );
        }
        let not_sent = StatementFailure::NotSent {
            statement: "probe",
            cause: NotSentCause::ConnectionClosed,
        };
        assert!(!not_sent.database_answered_and_same_send_can_work());
        let outcome_unknown = StatementFailure::OutcomeUnknown {
            statement: "probe",
            cause: UnknownOutcomeCause::ReplicationWaitCancelled,
        };
        assert!(!outcome_unknown.database_answered_and_same_send_can_work());
    }

    /// The begin of a wake-up chooses its give-back by this question: a
    /// deadlock is not a wait.
    #[tokio::test]
    async fn a_deadlock_is_not_a_wait_in_the_server() {
        assert!(!refused_with("40P01").await.waited_in_the_server());
    }

    #[test]
    fn classify_transient_or_deploy_maps_key_sqlstates() {
        assert_eq!(
            classify_transient_or_deploy(Some("40003"), true),
            SqlStateClassification::Transient(TransientCode::DatabaseStatementCompletionUnknown)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("40003"), false),
            SqlStateClassification::OutcomeUnknown
        );
        assert_eq!(
            classify_transient_or_deploy(None, true),
            SqlStateClassification::Transient(TransientCode::DatabaseConnectionLost)
        );
        assert_eq!(
            classify_transient_or_deploy(None, false),
            SqlStateClassification::OutcomeUnknown
        );
        assert_eq!(
            classify_transient_or_deploy(Some("53200"), false),
            SqlStateClassification::Transient(TransientCode::DatabaseServerOutOfMemory)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("53100"), false),
            SqlStateClassification::Deploy(DeployCode::DatabaseServerDiskFull)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("53300"), false),
            SqlStateClassification::Transient(TransientCode::DatabaseConnectionLimitReached)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("53400"), false),
            SqlStateClassification::Deploy(DeployCode::DatabaseConfigurationLimitReached)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("55P03"), false),
            SqlStateClassification::Transient(TransientCode::DatabaseLockWaitTimedOut)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("57014"), false),
            SqlStateClassification::Transient(TransientCode::DatabaseStatementTimedOut)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("40001"), false),
            SqlStateClassification::Transient(TransientCode::DatabaseTransactionConflict)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("40P01"), false),
            SqlStateClassification::Transient(TransientCode::DatabaseDeadlockDetected)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("25006"), false),
            SqlStateClassification::Deploy(DeployCode::DatabaseReadOnly)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("28P01"), true),
            SqlStateClassification::Deploy(DeployCode::DatabaseAuthenticationRefused)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("42501"), true),
            SqlStateClassification::Deploy(DeployCode::DatabasePermissionDenied)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("42P01"), true),
            SqlStateClassification::Deploy(DeployCode::DatabaseTableMissing)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("3D000"), true),
            SqlStateClassification::Deploy(DeployCode::DatabaseDropped)
        );
        assert_eq!(
            classify_transient_or_deploy(Some("23505"), false),
            SqlStateClassification::Unrecognized
        );
        assert!(is_undefined_table(Some("42P01")));
        assert!(!is_undefined_table(Some("42P02")));
        assert!(!is_undefined_table(None));
    }

    #[test]
    fn class_xx_is_an_internal_error_that_may_clear_or_corrupted_data_that_does_not() {
        for is_read_only in [true, false] {
            assert_eq!(
                classify_transient_or_deploy(Some("XX000"), is_read_only),
                SqlStateClassification::Transient(TransientCode::DatabaseServerInternalError)
            );
            for corrupted in ["XX001", "XX002"] {
                assert_eq!(
                    classify_transient_or_deploy(Some(corrupted), is_read_only),
                    SqlStateClassification::Deploy(DeployCode::DatabaseDataCorrupted),
                    "{corrupted}"
                );
            }
        }
        assert_eq!(sqlstate_code_transience("XX000"), Transience::Transient);
        assert_eq!(sqlstate_code_transience("XX001"), Transience::Permanent);
        assert_eq!(sqlstate_code_transience("XX002"), Transience::Permanent);
    }

    /// A session check that could not finish is as lasting as its cause, as the
    /// refusal of the call reads it: the subscription limit of the listener is a
    /// deploy code, and a wait that passed its bound may clear. Before, each was
    /// transient.
    #[test]
    fn an_unfinished_check_is_as_transient_as_its_cause() {
        let unfinished = |cause: SessionCheckUnfinished| CheckoutFailure::SessionCheckUnfinished {
            role: PoolRole::Main,
            cause: Arc::new(cause),
        };
        let limit = SessionCheckUnfinished::Listen(SubscribeError::SubscriptionLimit { limit: 1 });
        assert_eq!(unfinished(limit).transience(), Transience::Permanent);
        let bound = Duration::from_secs(1);
        assert_eq!(
            unfinished(SessionCheckUnfinished::NotifyTimedOut { bound }).transience(),
            Transience::Transient
        );
        let pooling = CheckoutFailure::PoolingCheckFailed {
            role: PoolRole::Main,
            cause: PoolingCheckFailure::TimedOut { bound },
        };
        assert_eq!(pooling.transience(), Transience::Transient);
    }

    /// The `SELECT 1` of the statement-pooling check and the NOTIFY of the
    /// session check keep the transience of the SQLSTATE that refused them:
    /// `42501` (permission denied) is a deploy code, `40001` may clear.
    #[tokio::test]
    async fn a_check_that_the_server_refused_is_as_transient_as_its_sqlstate() {
        let database = crate::db_test_support::databases::TestDatabase::create_empty().await;
        for (code, expected) in [
            ("42501", Transience::Permanent),
            ("40001", Transience::Transient),
        ] {
            let raise =
                format!("DO $$ BEGIN RAISE EXCEPTION 'refused' USING ERRCODE = '{code}'; END $$");
            let select = database.client().batch_execute(&raise).await;
            let pooling = CheckoutFailure::PoolingCheckFailed {
                role: PoolRole::Main,
                cause: PoolingCheckFailure::SelectFailed(
                    select.expect_err("the server raises the SQLSTATE"),
                ),
            };
            assert_eq!(pooling.transience(), expected, "{code}: SELECT 1");
            let notify = database.client().batch_execute(&raise).await;
            let session = CheckoutFailure::SessionCheckUnfinished {
                role: PoolRole::Session,
                cause: Arc::new(SessionCheckUnfinished::Notify(
                    notify.expect_err("the server raises the SQLSTATE"),
                )),
            };
            assert_eq!(session.transience(), expected, "{code}: NOTIFY");
        }
        database.drop().await;
    }

    /// The SQLSTATEs of the reading tests of a driver error: a deploy code that
    /// does not clear (`42501`, permission denied) and a conflict that may
    /// (`40001`).
    const DRIVER_ERROR_CASES: [(&str, Transience); 2] = [
        ("42501", Transience::Permanent),
        ("40001", Transience::Transient),
    ];

    /// The driver error of a statement that the server refused with `code`, on
    /// `database`.
    async fn driver_error_refused_with(
        database: &crate::db_test_support::databases::TestDatabase,
        code: &str,
    ) -> tokio_postgres::Error {
        database
            .client()
            .batch_execute(&format!(
                "DO $$ BEGIN RAISE EXCEPTION 'refused' USING ERRCODE = '{code}'; END $$"
            ))
            .await
            .expect_err("the server raises the SQLSTATE")
    }

    /// Each error of this layer that holds a driver error reads it as
    /// `driver_error_transience` does: `reading` gives the transience of the
    /// error that holds `error`.
    async fn reads_as_the_driver_error(
        place: &str,
        reading: impl Fn(tokio_postgres::Error) -> Transience,
    ) {
        let database = crate::db_test_support::databases::TestDatabase::create_empty().await;
        for (code, expected) in DRIVER_ERROR_CASES {
            let one = driver_error_refused_with(&database, code).await;
            assert_eq!(driver_error_transience(&one), expected, "{code}: the table");
            let held = driver_error_refused_with(&database, code).await;
            assert_eq!(reading(held), expected, "{code}: {place}");
        }
        database.drop().await;
    }

    #[tokio::test]
    async fn a_failed_prepare_reads_its_driver_error_as_the_one_table_does() {
        reads_as_the_driver_error("a failed prepare", |error| {
            NotSentCause::PrepareFailed(error).transience()
        })
        .await;
    }

    #[tokio::test]
    async fn a_failed_session_setup_reads_its_driver_error_as_the_one_table_does() {
        reads_as_the_driver_error("a failed session setup", |error| {
            ConnectError {
                masked_url: MaskedUrl::for_tests("postgresql://u:***@h:5432/d"),
                cause: ConnectFailure::SessionSetupFailed {
                    statement: "SET",
                    error,
                },
            }
            .transience()
        })
        .await;
    }

    #[tokio::test]
    async fn a_failed_listen_reads_its_driver_error_as_the_one_table_does() {
        reads_as_the_driver_error("a failed LISTEN", |error| {
            crate::db::listener::ListenerStartFailure::Listen(error).transience()
        })
        .await;
    }

    #[tokio::test]
    async fn a_failed_session_lock_statement_reads_its_driver_error_as_the_one_table_does() {
        reads_as_the_driver_error("a failed session lock statement", |error| {
            crate::db::session_lock::SessionLockFailure::Statement {
                statement: "lock",
                error,
            }
            .transience()
        })
        .await;
    }
}
