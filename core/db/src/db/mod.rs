//! The statement layer of the core: tokio-postgres with deadpool, behind one
//! module.
//!
//! Path of a statement:
//! 1. [`parse_connection_url`] turns the URL text into [`ConnectionSettings`]
//!    (pure). It behaves as libpq, or refuses a setting by name; it never
//!    drops a setting that libpq would apply.
//! 2. [`ConnectPlan::load`] reads the TLS files (named, or libpq's defaults
//!    under `~/.postgresql/`), `~/.pgpass` and the process user name once,
//!    and applies the core's [`SocketSettings`].
//! 3. [`CorePool::new`] builds one pool per [`PoolRole`], with its reserve,
//!    idle ping and [`StatementProtocol`].
//! 4. A [`TypedStatement`] is bound with [`TypedStatement::bind`] and run with
//!    [`CorePool::query`] / [`CorePool::execute`], or on a checked-out
//!    [`PooledConnection`]. Each run takes a [`WorkDeadline`], built by the
//!    constructor of its class.
//! 5. A failure is one of the three outcomes of [`StatementFailure`], each
//!    with a [`Transience`]. A success reply after which the server warned
//!    that it cancelled the wait for synchronous replication is
//!    `OutcomeUnknown` ([`UnknownOutcomeCause::ReplicationWaitCancelled`]).
//! 6. [`PooledConnection::begin`] opens a [`Transaction`]; its `COMMIT` has
//!    the same three outcomes. A [`SqlScript`] (a migration text: several
//!    statements, no parameters) runs in a transaction with
//!    [`Transaction::run_script`]. A transaction whose statements can return
//!    a permit of a claim begins with `begin_owing_permit_returns`, and its
//!    commit command returns the permits.
//! 7. A [`PartitionDdl`] (a leaf detach, built only from checked
//!    [`SqlIdentifier`]s) runs in autocommit with
//!    [`PooledConnection::run_partition_ddl`].
//! 8. A connection on which one statement sent more than 8 MiB of
//!    parameters, or read a row of more than 8 MiB, leaves its pool when its
//!    [`PooledConnection`] drops, so the driver's buffers do not stay at that
//!    size on a pooled connection (`payload`).
//!
//! The listener ([`Listener`]) holds one dedicated connection on the session
//! URL for every LISTEN of the process. A lock session ([`LockSession`])
//! holds one dedicated connection with a session advisory lock.

pub mod claim_of_call;
mod connect;
#[cfg(any(test, feature = "test-support"))]
pub use connect::connections_opened_in_this_process;
pub(crate) mod commit_spans;
mod ddl;
mod deadline;
mod environment;
mod failure;
pub mod failure_cause;
mod feed_tap;
#[cfg(test)]
mod feed_tap_tests;
mod idle_transaction;
mod install_lock;
mod leaf_statements;
pub mod listener;
mod notice;
pub mod payload;
mod pool;
mod pooling_check;
pub mod read_ahead;
pub mod retention_class_cache;
pub mod row_decode;
mod schema;
pub mod send_defaults_cache;
mod server_identity;
mod server_writes;
mod session_lock;
mod session_settings;
mod sized_value;
mod statement;
#[cfg(any(test, feature = "test-support"))]
pub mod statement_sites;
#[cfg(any(test, feature = "test-support"))]
pub mod step_gate;
mod tls;
mod transaction;
mod url;

pub use connect::{
    open_connection, ConnectPlan, ConnectPlanError, ConnectPurpose, DriverConnection,
};
pub use ddl::{
    LeafStorageProfile, PartitionDdl, SqlIdentifier, SqlIdentifierError, MAX_IDENTIFIER_BYTES,
};
pub use deadline::WorkDeadline;
pub use deadline::{PartitionDdlBound, WORST_END_AFTER_DEADLINE};
pub use environment::{
    lookup_password, parse_password_file, read_password_file, variable_rule, ConnectionEnvironment,
    EnvironmentError, EnvironmentPassword, HomeDirectory, PasswordFileEntry, PasswordFileError,
    PasswordFileMatch, PasswordFileRead, PasswordLookup, VariableRule, LIBPQ_VARIABLES,
    PASSWORD_VARIABLE,
};
pub use idle_transaction::body_limits_sql;
pub use install_lock::{InstallLockHeld, InstallLockTry, InstallLockTryFailure, TRY_INSTALL_LOCK};
pub use perennial_core_model::core::config::socket::{
    Keepalives, SocketSettings, TcpUserTimeout, DEFAULT_KEEPALIVES_IDLE,
    DEFAULT_KEEPALIVES_INTERVAL, DEFAULT_KEEPALIVES_PROBES, DEFAULT_SOCKET_SETTINGS,
    DEFAULT_TCP_USER_TIMEOUT,
};
pub use schema::PERENNIAL_SCHEMA;
pub use schema::{perennial_schema, perennial_search_path, PERENNIAL_SEARCH_PATH};
// The name of the password file in the home directory, for the tests of a
// plan that no longer loads.
#[cfg(any(test, feature = "test-support"))]
pub(crate) use environment::PASSWORD_FILE_NAME;
pub use failure::IN_FAILED_SQL_TRANSACTION;
pub use failure::{
    classify_transient_or_deploy, error_scope, is_undefined_table, sqlstate_code_transience,
    sqlstate_transience, AbortedBy, CancelRequestOutcome, CheckoutFailure, ConnectError,
    ConnectFailure, DbErrorText, ErrorScope, NotSentCause, PoolingCheckFailure, RefusalCause,
    SessionCheckUnfinished, SqlStateClassification, StatementFailure, Transience,
    UnknownOutcomeCause, TRANSIENT_SQLSTATE_CLASSES,
};
pub use feed_tap::{FeedTap, TappedGroup, TAP_BYTES_MAXIMUM, TAP_GROUPS_MAXIMUM};
pub use leaf_statements::LEAVES_IN_DROP_ORDER;
pub use listener::{
    ChannelName, ChannelNameError, Listener, ListenerClose, ListenerLink, ListenerStartFailure,
    PayloadEvent, PayloadFilter, PayloadSubscription, PendingWake, QueueCapacity,
    QueueCapacityError, SubscribeError, WakeEvent, WakeSubscription,
    DEFAULT_PAYLOAD_QUEUE_CAPACITY, MAX_CHANNEL_NAME_BYTES, MAX_SUBSCRIPTIONS,
};
pub use payload::OversizedEvictions;
pub use perennial_core_model::core::config::child_sizing::WORKER_RESERVED_CONNECTIONS;
pub use perennial_core_model::core::config::idle_close::IdleClose;
#[cfg(any(test, feature = "test-support"))]
#[cfg(any(test, feature = "test-support"))]
pub use pool::sent_statements;
pub(crate) use pool::SCHEMA_CHANGE_STATEMENT_TIMEOUT_SQL;
pub use pool::{core_statement_settings, runs_at_read_committed, server_statement_settings};
pub use pool::{
    AutocommitWrite, CheckoutClass, ConnectionAge, CorePool, IdlePing, KeptOpen, PoolPlan,
    PoolRole, PoolSizing, PoolSizingError, PoolStatus, PooledConnection, Reserve, TapFeedOutcome,
    DEFAULT_IDLE_PING_AFTER, IDLE_PING_BOUND, KEPT_OPEN_CHECK_INTERVAL, KEPT_SESSION_SETUP_SQL,
    POSTGRES_MAX_BACKENDS,
};
pub use pool::{CancelTarget, LateCancel, LoopWork, PoolDeadlines, SessionSetup};
pub use pool::{Followed, FollowerEnd, Growth, IntervalShare, NeedRule};
#[cfg(any(test, feature = "test-support"))]
pub use pool::{ReadOnlyProof, PING_SQL};
pub use pool::{SESSION_CAPABILITY_TIMEOUT, SESSION_CHECK_CHANNEL_PREFIX};
pub use pooling_check::STATEMENT_POOLING_CHECK_BOUND;
pub use server_identity::{ServerIdentity, UnverifiedSslMode};
pub use session_lock::{
    LockSession, LockStatement, SessionEnd, SessionLockFailure, SESSION_LOCK_RECONNECT_FIRST,
    SESSION_LOCK_RECONNECT_LIMIT, SESSION_LOCK_STATEMENT_BOUND,
};
pub use session_settings::{connect_query_of_a_pooler_entry, CoreSettings, OtherSetting};
pub use sized_value::SizedValue;
pub use statement::{
    starts_with_words, CommitOfRun, CountedFirstRows, FirstRows, SchemaChangeText,
};
pub use statement::{
    BoundStatement, CommandCount, CountedRows, ParameterBinder, ParameterType, SqlScript,
    StatementProtocol, TypedStatement, CANCEL_GRACE, CANCEL_REQUEST_BOUND,
};
pub use tls::{
    plan_tls, probe_default_tls_files, AttemptOrder, ClientFile, ClientIdentity, DefaultFile,
    DefaultTlsFiles, FileRoots, RootCertificates, RootSource, ServerVerification, SslMode,
    SslModeSource, StrictRoots, TlsFile, TlsLoadError, TlsMode, TlsNegotiation, TlsPlan, TlsPolicy,
    TlsPolicyError, TlsSettings, DEFAULT_CLIENT_CERTIFICATE_FILE, DEFAULT_CLIENT_KEY_FILE,
    DEFAULT_ROOT_CERTIFICATE_FILE, DEFAULT_ROOT_CRL_FILE,
};
pub use transaction::{owe_permit_returns, reset_all_but_owed_returns, return_owed_permits};
pub use transaction::{
    DiscardReason, FailedTransactionOutcome, IsolationLevel, RollbackOutcome, Transaction,
    COMMIT_STATEMENT_NAME,
};
#[cfg(any(test, feature = "test-support"))]
pub use transaction::{
    PermitReturns, SessionLocks, TransactionCommand, BEGIN_STATEMENT_NAME, ROLLBACK_STATEMENT_NAME,
};
pub use url::{
    parse_connection_url, ChannelBindingPolicy, ConnectionSettings, DatabaseName, DatabasePassword,
    Endpoint, HostAddress, HostOrder, MaskedUrl, TargetSession, TargetSessionParameter,
    UnsupportedReason, UrlComponent, UrlError, UrlPassword, UserName, DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_PORT, MAX_HOSTS,
};

/// Re-exported driver types that statement callers read.
pub use tokio_postgres::types::{FromSql, ToSql};
pub use tokio_postgres::Row;
