/// Errors produced by broker operations.
///
/// Only infrastructure-level errors. Task-level outcomes (success, failure,
/// timeout, not-found, cancelled) are represented via `TaskResult<T>`.
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::RowDecodeError;
use crate::broker::pools::PoolSettingsError;
use crate::core::codec::JsonReadError;
use crate::core::config::RetentionClassKeyRefused;
use crate::core::history::enqueue::{EnqueuePreparationError, SendPart};
use crate::core::history::errors::HistoryError;
use crate::core::history::identity::fingerprint::FingerprintError;
use crate::core::value_codec::ValueCodecError;
use crate::db::{StatementFailure, Transience};

/// Why the core refused a send before any statement (Python's
/// `DatabaseInvalidInput` and `DatabaseInvalidTaskOptions`). Nothing was
/// written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct EnqueueRefusal {
    /// The part of the send that the rule refused.
    pub part: SendPart,
    /// What was refused and why.
    pub message: String,
    pub cause: EnqueueRefusalCause,
}

/// What a send refusal carries besides its message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnqueueRefusalCause {
    /// The refused text does not read as JSON: the reader's error text
    /// (Python passes its `StrictJsonError` as the `exception`).
    JsonUnreadable(String),
    /// A rule refused a value that reads (Python passes `NoCause()`).
    RuleRefused,
    /// A rule of the version-1 command refused a value: the rule's text
    /// (Python's `EnqueueCommandV1` raises it as a `ValueError`, which the
    /// broker passes as the `exception`).
    CommandRuleRefused(String),
    /// A rule of the scoped idempotency key refused the key or the task
    /// name: the rule's text (Python's `ScopedIdempotencyKey` raises it as a
    /// `ValueError`, which the broker passes as the `exception`).
    KeyRuleRefused(String),
}

impl EnqueueRefusal {
    /// A refusal of `part` by a rule, with no cause besides `message`.
    pub fn by_rule(part: SendPart, message: String) -> Self {
        Self {
            part,
            message,
            cause: EnqueueRefusalCause::RuleRefused,
        }
    }

    /// A refusal of `part` whose text does not read as strict JSON.
    pub fn unreadable_json(part: SendPart, message: String, error: &JsonReadError) -> Self {
        Self {
            part,
            message,
            cause: EnqueueRefusalCause::JsonUnreadable(error.to_string()),
        }
    }

    /// The refusal of an empty retention class key: the rule of the
    /// version-1 command, as the command refuses it. A client that takes the
    /// class key as text checks it with this before it reads the key as a
    /// class ([`crate::EnqueueRetention::from_class_key`]); a key that is not
    /// empty and that no class derives is not this refusal. Pure.
    pub fn empty_retention_class_key() -> Self {
        Self::from(EnqueuePreparationError::Fingerprint(
            FingerprintError::EmptyRetentionClass,
        ))
    }
}

impl From<EnqueuePreparationError> for EnqueueRefusal {
    /// The part and the cause of a preparation error: a JSON text that does
    /// not read keeps the reader's error; the options' shape and execution
    /// class are the task options; the fingerprint and the idempotency key
    /// are the input, and each keeps the text of the rule that refused it.
    fn from(error: EnqueuePreparationError) -> Self {
        let message = error.to_string();
        let (part, cause) = match &error {
            EnqueuePreparationError::StrictJson { field, source } => (
                *field,
                EnqueueRefusalCause::JsonUnreadable(source.to_string()),
            ),
            EnqueuePreparationError::Json { field, source } => (
                *field,
                EnqueueRefusalCause::JsonUnreadable(source.to_string()),
            ),
            EnqueuePreparationError::OptionsIntegerOutOfRange
            | EnqueuePreparationError::InvalidTaskOptions
            | EnqueuePreparationError::InvalidExecution(_) => {
                (SendPart::TaskOptions, EnqueueRefusalCause::RuleRefused)
            }
            EnqueuePreparationError::Fingerprint(rule) => (
                SendPart::Input,
                EnqueueRefusalCause::CommandRuleRefused(rule.to_string()),
            ),
            EnqueuePreparationError::Idempotency(rule) => (
                SendPart::Input,
                EnqueueRefusalCause::KeyRuleRefused(rule.to_string()),
            ),
        };
        Self {
            part,
            message,
            cause,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BrokerError {
    /// Existing workflow nodes contain a status outside the typed node enum.
    #[error("migration refused: workflow nodes contain an unsupported status; repair these rows before retrying")]
    InvalidWorkflowNodeStatus,

    /// JSON serialization/deserialization error.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Unrecognized task status string from the database.
    #[error("invalid task status: {0}")]
    InvalidStatus(String),

    /// A live task row's `execution` column holds a value outside
    /// `ISOLATED`, `SHARED_ASYNC` and `SHARED_THREAD`.
    #[error("invalid execution class: {0}")]
    InvalidExecutionClass(String),

    /// A connection or delivery check failed in a way that can clear.
    #[error("connection failed: {0}")]
    ConnectionFailed(String),

    /// The connection settings were refused before any connection was
    /// opened: a URL scheme other than `postgresql://` or `postgres://`, a
    /// URL the driver cannot parse, or a config rule. The same settings are
    /// refused again, so it is not retryable.
    #[error("invalid connection settings: {0}")]
    InvalidConnectionSettings(#[from] crate::core::config::PostgresConfigError),

    /// The database records another client family. Nothing was written.
    /// Not retryable: the database stays of its family.
    #[error(
        "this database was installed by {stored}; this is the {} client, which writes only \
         into a database of its own family",
        own.as_str()
    )]
    ClientFamilyMismatch {
        stored: crate::broker::client_family::RecordedFamily,
        own: crate::broker::client_family::ClientFamily,
    },

    /// The schema install refused the database: its migration chain is not
    /// one this build installs into (a newer, foreign, failed or changed
    /// migration). Nothing was changed. Not retryable: the same database is
    /// refused again.
    #[error("schema install refused: {0}")]
    SchemaRefused(crate::broker::migrations::SchemaRefusal),

    /// The schema install lock could not be used: by an install, or by the
    /// release line check of a first operation, whose read under the lock
    /// in share mode waits at most `INSTALL_LOCK_WAIT` when the handle
    /// installs and its `pool_timeout_seconds` when it does not.
    #[error("schema install lock: {0}")]
    InstallLock(InstallLockFailure),

    /// The broker's listener stopped while a wait used it.
    #[error("the broker's listener stopped")]
    ListenerClosed,

    /// A statement that ends a task run or a workflow run, or its caller, broke
    /// the contract of the statement: an outcome row that does not decode, an
    /// answer that the function never gives, an item that it cannot take. Never
    /// a task outcome. Not retryable: the same call meets it again.
    #[error("{0}")]
    TerminalizationContract(ContractBreach),

    /// A stored row, or an answer of the database, breaks the contract of its
    /// reader: the breach names the row and what is wrong with it. Not
    /// retryable: the same read meets it again.
    #[error("{0}")]
    ReadContract(#[from] ContractBreach),

    /// A wake-up and its claim do not fit: the run is in a state that no holder
    /// of its claim meets, the release gave an answer that a clean release never
    /// gets, or a caller gave a wake-up end that cannot be. Not retryable: the
    /// same call meets it again.
    #[error("{0}")]
    ClaimContract(ContractBreach),

    /// A call ended a workflow run to cancelled or expired, named no ending
    /// cause, and the run is not ending, so the run has no cause to store.
    /// The call is a defect of the caller: the same call meets it again.
    /// Nothing was written (SQLSTATE `22H01` of `perennial_end_workflow_run`).
    #[error(
        "workflow run {workflow_run_id} cannot end in state {end_state:?} with no ending cause: \
         it is not ending and the call named none"
    )]
    EndingCauseMissing {
        workflow_run_id: Uuid,
        end_state: crate::catalog::WorkflowRunState,
    },

    /// A statement on a core pool failed with one of the statement layer's
    /// three outcomes. Retryable when its cause may clear
    /// ([`Transience::Transient`]); a closed pool and a statement-pooled URL
    /// are not.
    #[error("database error: {0}")]
    Statement(#[from] StatementFailure),

    /// The connection settings of a core pool were refused before any
    /// connection opened. Not retryable.
    #[error("connection settings refused: {0}")]
    PoolSettings(#[from] PoolSettingsError),

    /// A row of a core statement does not have the shape its reader
    /// requires. Not retryable.
    #[error("{0}")]
    RowDecode(#[from] RowDecodeError),

    /// The value codec of the app failed on the value that ends a workflow run:
    /// its output, or the data of its error. Nothing was written, and the run is
    /// open. Retryable: the codec does not say whether its cause can clear (a key
    /// service that is away) or stays.
    #[error("the end of the workflow run is not stored: {0}")]
    EndNotEncoded(ValueCodecError),

    /// The client did not run the operation: the core's process runtime
    /// refused it. Nothing ran. Retryable when the OS refused the runtime's
    /// threads (a later use starts the runtime again); a fork of the
    /// process that started the runtime is not. A client's blocking form
    /// produces it before it calls the core.
    #[error("{0}")]
    ProcessRuntime(crate::process_runtime::ProcessRuntimeRefusal),
}

impl BrokerError {
    /// Whether this error is a statement that waited in the server and did not
    /// end ([`StatementFailure::waited_in_the_server`]). Pure.
    pub fn waited_in_the_server(&self) -> bool {
        matches!(self, Self::Statement(failure) if failure.waited_in_the_server())
    }

    /// Whether this error is a statement that was not sent because its pool
    /// is closed. Pure.
    pub fn pool_is_closed(&self) -> bool {
        matches!(self, Self::Statement(failure) if failure.pool_is_closed())
    }

    /// Whether this error is PostgreSQL's nonblocking lock refusal.
    pub fn is_lock_not_available(&self) -> bool {
        match self {
            Self::Statement(StatementFailure::StatementRefused { cause, .. }) => {
                cause.server_error().code().code() == "55P03"
            }
            Self::Statement(
                StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. },
            )
            | Self::InvalidWorkflowNodeStatus
            | Self::Serialization(_)
            | Self::InvalidStatus(_)
            | Self::InvalidExecutionClass(_)
            | Self::ConnectionFailed(_)
            | Self::InvalidConnectionSettings(_)
            | Self::ClientFamilyMismatch { .. }
            | Self::SchemaRefused(_)
            | Self::InstallLock(_)
            | Self::ListenerClosed
            | Self::TerminalizationContract(_)
            | Self::ReadContract(_)
            | Self::ClaimContract(_)
            | Self::EndingCauseMissing { .. }
            | Self::PoolSettings(_)
            | Self::RowDecode(_)
            | Self::EndNotEncoded(_)
            | Self::ProcessRuntime(_) => false,
        }
    }

    /// Whether this error is transient and the operation can be retried.
    ///
    /// Retryable: `Statement` when its cause is transient (see
    /// [`is_retryable_statement_failure`]), `ConnectionFailed`,
    /// `ListenerClosed`, `EndNotEncoded`, and `ProcessRuntime` and `InstallLock`
    /// by their own rules. Every other variant is a refusal
    /// or a broken contract, which the same call meets again.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Statement(failure) => is_retryable_statement_failure(failure),
            Self::ConnectionFailed(_) | Self::ListenerClosed | Self::EndNotEncoded(_) => true,
            Self::ProcessRuntime(refusal) => match refusal {
                crate::process_runtime::ProcessRuntimeRefusal::StartFailed { .. } => true,
                crate::process_runtime::ProcessRuntimeRefusal::ForkedAfterStart { .. } => false,
            },
            Self::InstallLock(failure) => failure.is_retryable(),
            Self::SchemaRefused(_)
            | Self::InvalidWorkflowNodeStatus
            | Self::InvalidConnectionSettings(_)
            | Self::ClientFamilyMismatch { .. }
            | Self::Serialization(_)
            | Self::InvalidStatus(_)
            | Self::InvalidExecutionClass(_)
            | Self::TerminalizationContract(_)
            | Self::ReadContract(_)
            | Self::ClaimContract(_)
            | Self::EndingCauseMissing { .. }
            | Self::PoolSettings(_)
            | Self::RowDecode(_) => false,
        }
    }
}

/// Whether a failed core statement can be retried: its cause may clear.
///
/// The rule is the statement layer's [`Transience`]: SQLSTATE classes 08,
/// 40, 53, 55 and 57 ([`crate::db::TRANSIENT_SQLSTATE_CLASSES`]), the
/// answers of a server for its own state (25006, 25P03, 58030;
/// [`crate::db::sqlstate_code_transience`]) and lost connections are
/// transient; a closed pool and a statement-pooled URL are not. For
/// `OutcomeUnknown` the flag says nothing about whether a replay is safe.
pub fn is_retryable_statement_failure(failure: &StatementFailure) -> bool {
    match failure.transience() {
        Transience::Transient => true,
        Transience::Permanent => false,
    }
}

/// Why the schema install lock could not be used (Python
/// `clients/python/perennial/core/brokers/postgres.py:1466-1525`).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InstallLockFailure {
    /// Another installer held the lock for the whole wait bound `waited`.
    /// Nothing was installed by this call. Retryable: the other install
    /// ends.
    #[error("another installer held the lock for {} s", waited.as_secs())]
    WaitBoundReached { waited: std::time::Duration },
    /// The unlock did not release a lock that this connection held: the
    /// session lost the lock during the install. The install may or may not
    /// have completed. Retryable: each migration commits with its
    /// bookkeeping row, so a later install reads the state again under the
    /// lock and runs only what did not commit.
    #[error("the lock was no longer held at the unlock; ownership was lost")]
    OwnershipLost,
}

impl InstallLockFailure {
    /// Whether a later install can succeed: both causes can clear. The
    /// other installer ends; a lost session is replaced by a new one, whose
    /// install reads the committed state again.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::WaitBoundReached { .. } => true,
            Self::OwnershipLost => true,
        }
    }
}

impl BrokerError {
    /// Classify this broker error's underlying PostgreSQL SQLSTATE (or
    /// transport failure) into [`crate::db::SqlStateClassification`].
    pub fn classify_sqlstate(&self, is_read_only: bool) -> crate::db::SqlStateClassification {
        self.failure_cause().classify_sqlstate(is_read_only)
    }
}

#[cfg(test)]
mod tests {
    use tokio_postgres::error::DbError;

    use super::*;
    use crate::db::{CheckoutFailure, NotSentCause, PoolRole, RefusalCause};

    /// The server error of a statement that raises SQLSTATE `code`.
    async fn server_error(code: &str) -> DbError {
        crate::test_support::raised_server_error(code, "test refusal").await
    }

    fn refused(error: DbError) -> BrokerError {
        BrokerError::Statement(StatementFailure::StatementRefused {
            statement: "test_statement",
            cause: RefusalCause::Server(Box::new(error)),
        })
    }

    /// Python `test_broker_error_variants.py::TestProcessBoundaries::test_reaper_sqlstate_reads_the_driver_cause`
    /// and `::test_reaper_sqlstate_of_an_error_without_a_cause_is_none`: the
    /// reaper reads the SQLSTATE of the server error behind a refused
    /// statement; 55P03 is the lock refusal (the orphan audit reports it as
    /// `refused`, `worker::recovery`). Another SQLSTATE, and an error with no
    /// server cause, are not.
    #[tokio::test]
    async fn the_lock_refusal_is_read_from_the_server_cause() {
        assert!(refused(server_error("55P03").await).is_lock_not_available());
        assert!(!refused(server_error("40001").await).is_lock_not_available());
        assert!(
            !not_sent(NotSentCause::Checkout(CheckoutFailure::PoolClosed {
                role: PoolRole::Main,
            }))
            .is_lock_not_available()
        );
        assert!(!BrokerError::ListenerClosed.is_lock_not_available());
    }

    /// Python's rule: the `OperationalError` family of psycopg is retryable.
    /// It holds serialization failure, too many connections and a statement
    /// timeout. A statement that the server refuses with one of them is
    /// retryable.
    #[tokio::test]
    async fn every_sqlstate_of_the_five_classes_is_retryable() {
        for code in [
            "08000", "08006", "08P01", "40001", "40P01", "53000", "53300", "55P03", "55006",
            "55H01", "57014", "57P01", "57P02", "57P03",
        ] {
            assert!(
                refused(server_error(code).await).is_retryable(),
                "{code} must be retryable"
            );
        }
    }

    #[tokio::test]
    async fn an_internal_error_of_the_server_is_retryable() {
        assert!(
            refused(server_error("XX000").await).is_retryable(),
            "XX000 must be retryable"
        );
    }

    /// A server that takes no writes (25006, a standby or a demoted primary
    /// during a failover), a session ended for an idle transaction (25P03)
    /// and a failed storage (58030) are answers of the server for its own
    /// state: a statement refused with one of them is retryable, and so is
    /// every consumer that reads the flag (an end write sends again, the
    /// claim loop backs off, a schedule stays due, workflow recovery does
    /// not count it).
    #[tokio::test]
    async fn every_server_state_sqlstate_is_retryable() {
        for code in ["25006", "25P03", "58030"] {
            assert!(
                refused(server_error(code).await).is_retryable(),
                "{code} must be retryable"
            );
        }
    }

    #[tokio::test]
    async fn a_sqlstate_outside_the_five_classes_is_not_retryable() {
        for code in [
            "23505", "23514", "22P02", "42P01", "42883", "P0001", "XX001", "XX002", "58000",
            "54000",
        ] {
            assert!(
                !refused(server_error(code).await).is_retryable(),
                "{code} must not be retryable"
            );
        }
    }

    fn not_sent(cause: NotSentCause) -> BrokerError {
        BrokerError::Statement(StatementFailure::NotSent {
            statement: "test_statement",
            cause,
        })
    }

    #[test]
    fn a_core_statement_that_may_clear_is_retryable() {
        assert!(not_sent(NotSentCause::Checkout(CheckoutFailure::TimedOut {
            role: PoolRole::Main,
            waited: std::time::Duration::from_secs(30),
        }))
        .is_retryable());
        assert!(not_sent(NotSentCause::ConnectionClosed).is_retryable());
    }

    /// A closed pool and a statement-pooled URL meet the same refusal again.
    #[test]
    fn a_closed_core_pool_and_a_statement_pooled_url_are_not_retryable() {
        use crate::db::MaskedUrl;
        assert!(
            !not_sent(NotSentCause::Checkout(CheckoutFailure::PoolClosed {
                role: PoolRole::Main,
            }))
            .is_retryable()
        );
        assert!(!not_sent(NotSentCause::Checkout(
            CheckoutFailure::StatementPooledUrl {
                masked_url: MaskedUrl::for_tests("postgresql://perennial:***@pgbouncer:6432/app"),
            }
        ))
        .is_retryable());
    }

    #[test]
    fn a_row_of_the_wrong_shape_is_not_retryable() {
        let error = BrokerError::RowDecode(RowDecodeError::NoRow {
            statement: "test_statement",
        });
        assert!(!error.is_retryable());
    }

    #[test]
    fn refused_connection_settings_are_not_retryable() {
        let error = BrokerError::InvalidConnectionSettings(
            crate::core::config::PostgresConfigError::InvalidUrlScheme("mysql".to_owned()),
        );
        assert!(!error.is_retryable());
    }

    /// The refusal of a send keeps the text of the rule that refused it, and
    /// which kind of rule it was: a rule of the idempotency key (an empty
    /// key, a key of 256 bytes) or a rule of the version-1 command (priority
    /// 0). The part is the input in each case.
    #[test]
    fn a_key_rule_and_a_command_rule_keep_the_rule_text() {
        use crate::core::history::enqueue::prepare_enqueue_facts;

        let over = "k".repeat(256);
        let prepare = |priority: i32, key: Option<&str>| {
            prepare_enqueue_facts(
                "task",
                "default",
                priority,
                "{}",
                None,
                None,
                None,
                Some("forever"),
                false,
                key,
            )
            .expect_err("the rule refuses the send")
        };
        for (case, error, expected) in [
            (
                "empty key",
                prepare(50, Some("")),
                EnqueueRefusalCause::KeyRuleRefused("idempotency key must be non-empty".to_owned()),
            ),
            (
                "key over the bound",
                prepare(50, Some(&over)),
                EnqueueRefusalCause::KeyRuleRefused(
                    "idempotency key must be at most 255 UTF-8 bytes".to_owned(),
                ),
            ),
            (
                "priority 0",
                prepare(0, None),
                EnqueueRefusalCause::CommandRuleRefused(
                    "priority must be between 1 and 100".to_owned(),
                ),
            ),
        ] {
            let refusal = EnqueueRefusal::from(error);
            assert_eq!(refusal.part, SendPart::Input, "{case}");
            assert_eq!(refusal.cause, expected, "{case}");
        }
    }
}
