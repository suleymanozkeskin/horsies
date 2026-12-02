//! Rerun of a retained terminal task: in the app's own transaction, or in
//! the caller's transaction as a command of the `_in` family.
//!
//! - [`Horsies::rerun_task`] reads the source and writes the new task in a
//!   transaction of the app's handle, commits it, and answers at once
//!   ([`RerunOutcome`]).
//! - [`rerun_task_in`] runs in a transaction that the caller owns
//!   ([`AppTransaction`]), so the rerun commits or rolls back with the
//!   caller's own writes. It returns [`Queued`] with the [`RerunCommandId`]
//!   of the command, the id of the new task. The answer of the command
//!   ([`RerunApplied`] or [`RerunRefused`]) is read with
//!   [`Horsies::command_result`] after the caller's commit. A refusal that
//!   the statements know returns at the call ([`RerunInError::Refused`]),
//!   and its answer is recorded.
//!
//! [`rerun_task_in`] runs two statements on the caller's transaction: the
//! read (`horsies_rerun_in_read`: the write fence, the installation check,
//! the source read), then the new task (`horsies_rerun_in`) or the recorded
//! refusal of the source (`horsies_rerun_in_refusal`). Nothing commits
//! inside. Adapters: `TokioPostgresCaller` (feature `tokio-postgres`) and
//! `SqlxCaller` (feature `sqlx`).
//!
//! With the feature `otel`, both hand the core the trace carrier that the
//! global propagator injects for the caller's current OpenTelemetry context
//! (`horsies::otel`), as a send does, and the new task stores it: the
//! attempt spans of the rerun are children of the caller's span. A rerun
//! opens no span of its own. Without the feature, or with no valid span in
//! the current context, the new task stores no carrier. The carrier of the
//! source task is never copied.
//!
//! Both check the stored retry list of the source against the declared
//! custom codes of the app's tasks ([`Horsies::registered_task_codes`]): a
//! built-in code passes; a custom code passes when the app registers the
//! task and the task declares the code. Otherwise the rerun is refused and
//! writes nothing.

#[cfg(feature = "sqlx")]
mod sqlx_adapter;
#[cfg(feature = "tokio-postgres")]
mod tokio_postgres_adapter;

use std::sync::Arc;

use chrono::Utc;
use horsies_core::core::config::app_databases::AppDatabaseName;
use horsies_core::handle::CoreConnection;
use horsies_core::{
    rerun_command_result, rerun_in_read, BrokerError, ClientFamily, CommandIdInvalid,
    CommandReadError, CommandResult, PostgresBroker, RerunInRead, RerunInWrite,
};

use crate::config::declared_codes;
use crate::process_state::refuse_in_a_fork;
use crate::send::send_in::{declared_on, sealed};
use crate::send::{AppTransaction, CommandAnswer, CommandId, Queued};
use crate::telemetry::rerun_trace;
use crate::Horsies;

pub use horsies_core::{
    CallerColumn, CallerRow, CallerStatement, CallerTransaction, CallerType, EnqueueRetention,
    IdempotencyKeyError, InputDisposition, NotEligibleReason, RecordedFamily, RefusalDetail,
    RegisteredTaskCodes, RerunApplied, RerunCommand, RerunEnqueuePolicy, RerunError, RerunInError,
    RerunInErrorCode, RerunOutcome, RerunRefused, SqlStateCode, SqlStateCodeRefused, SqlStateOf,
    StatementValue, TaskAbsenceReason, UnknownStoredFamily, Uuid7Error, REFUSAL_DETAIL_MAX_BYTES,
};
#[cfg(feature = "sqlx")]
pub use sqlx_adapter::SqlxCaller;
#[cfg(feature = "tokio-postgres")]
pub use tokio_postgres_adapter::TokioPostgresCaller;

/// The id of one rerun command: a UUIDv7, the id of the task that the rerun
/// creates. Its applied answer is [`RerunApplied`] and its refused answer
/// [`RerunRefused`], so [`Horsies::command_result`] reads it as a rerun.
/// The command id of a task send has other answer types: the two cannot be
/// passed for each other.
///
/// ```compile_fail,E0308
/// use horsies::rerun::RerunCommandId;
/// use horsies::{CommandId, TaskSendApplied, TaskSendRefused};
///
/// fn rerun_only(_: RerunCommandId) {}
///
/// fn a_send_id_is_not_a_rerun_id(sent: CommandId<TaskSendApplied<u32, ()>, TaskSendRefused>) {
///     rerun_only(sent);
/// }
/// ```
pub type RerunCommandId = CommandId<RerunApplied, RerunRefused>;

/// The error of a rerun in the caller's transaction on a caller's driver
/// with the error `D`: a refusal carries the [`RerunCommandId`]. Public, as
/// the send's `TaskSendInFailure` is.
pub type RerunInFailure<D> = RerunInError<D, RerunCommandId>;

impl CommandAnswer<RerunRefused> for RerunApplied {}

impl sealed::Sealed<RerunRefused> for RerunApplied {
    async fn read<'a>(
        broker: &'a PostgresBroker,
        command_id: horsies_core::CommandId,
        _reads: &'a Arc<CoreConnection>,
    ) -> Result<CommandResult<Self, RerunRefused>, CommandReadError> {
        let recorded = broker.read_rerun_command(command_id).await?;
        rerun_command_result(command_id, recorded)
    }
}

/// The command id of a rerun, from its text form ([`RerunCommandId`]'s
/// `Display`), for a read with [`Horsies::command_result`]. Pure.
///
/// Errors: [`CommandIdInvalid`] for a text that is not the canonical text
/// of a UUIDv7.
pub fn parse_rerun_command_id(text: &str) -> Result<RerunCommandId, CommandIdInvalid> {
    horsies_core::CommandId::parse(text).map(CommandId::of)
}

/// Rerun `command` with `policy` in `transaction`, a transaction that the
/// caller owns, on the app's handle (in a worker child, the child's producer
/// handle). The rerun commits or rolls back with the caller's own writes;
/// the call commits nothing, rolls back nothing and changes no setting.
///
/// In order: the app database of `transaction` on the handle, the mint of
/// the command id, the connect of the handle with its schema install by its
/// schema mode and its installation id (on the handle's own connections,
/// never in `transaction`), then two statements on `transaction`: the read
/// (the write fence, the installation check, the source read), and the new
/// task of an eligible source or the recorded refusal of the source. The
/// stored retry list of the source is checked against
/// [`Horsies::registered_task_codes`] between them. The new task is sent at
/// the time of the decision and stores the trace carrier of the caller's
/// current context (feature `otel`), in place of a carrier that `command`
/// holds.
///
/// Errors: [`RerunInError`]. Each error states the transaction after it
/// ([`RerunInError::transaction_after`]) and its retry rule
/// ([`RerunInError::retry`]). A refusal as not yet advanced while the
/// advance to this build's line migrates reads the failure record of the
/// advance once on the app's handle: a recorded failed migration is
/// [`RerunInError::ReleaseLineMigrationFailed`]. A refusal
/// ([`RerunInError::Refused`]) carries
/// the [`RerunCommandId`], for [`Horsies::command_result`] after the
/// caller's commit, and leaves the transaction usable. `AsyncContext` and
/// `TransactionNotUsable` do not occur here: the adapter types prove an
/// open transaction.
///
/// # Panics
///
/// In a process that was forked without `exec` after the core's process
/// runtime started. Nothing ran.
pub async fn rerun_task_in<C: CallerTransaction>(
    app: &Horsies,
    transaction: &mut AppTransaction<'_, C>,
    command: &RerunCommand,
    policy: &RerunEnqueuePolicy,
) -> Result<Queued<RerunApplied, RerunRefused>, RerunInFailure<C::Error>> {
    refuse_in_a_fork(format_args!(
        "rerun in the caller's transaction of task {}",
        command.source_task_id()
    ));
    let command = traced(command.clone());
    match rerun_command_in(app, transaction, &command, policy).await {
        Ok(command_id) => Ok(Queued::of(CommandId::of(command_id))),
        Err(error) => Err(error.map_command_id(CommandId::of)),
    }
}

/// `command` with the trace carrier of the caller's current context
/// ([`rerun_trace`]): none without the feature `otel`.
fn traced(command: RerunCommand) -> RerunCommand {
    command.with_trace(rerun_trace())
}

/// The steps of [`rerun_task_in`] for `command` as it is: its trace is the
/// one that the new task stores.
///
/// Errors: [`RerunInError`] with the core's command id.
async fn rerun_command_in<C: CallerTransaction>(
    app: &Horsies,
    transaction: &mut AppTransaction<'_, C>,
    command: &RerunCommand,
    policy: &RerunEnqueuePolicy,
) -> Result<horsies_core::CommandId, RerunInError<C::Error>> {
    let handle = app.reads_handle();
    let (caller, database) = transaction.parts();
    let database = database.name().clone();
    declared_on(&handle, &database).map_err(RerunInError::AppDatabaseNotDeclared)?;
    let command_id = horsies_core::CommandId::mint()
        .map_err(|refused| RerunInError::of_mint_refused(&refused))?;
    let broker = handle.broker().await.map_err(|error| {
        RerunInError::HandleConnectFailed(horsies_core::SendInHandleError::Connect(error))
    })?;
    let installation = broker
        .send_in_installation()
        .await
        .map_err(RerunInError::HandleConnectFailed)?;
    let read = rerun_in_read(command, policy, command_id, installation);
    let statements = RerunStatements {
        app,
        broker: &broker,
        database,
        command_id,
    };
    match statements.run(caller, &read).await {
        Ok(command_id) => Ok(command_id),
        Err(error) => Err(broker.rerun_in_error_with_line_record(error).await),
    }
}

/// The statements of one rerun in the caller's transaction on `database`,
/// with the app `app`, the app's handle `broker` and the minted command id
/// `command_id`.
struct RerunStatements<'a> {
    app: &'a Horsies,
    broker: &'a PostgresBroker,
    database: AppDatabaseName,
    command_id: horsies_core::CommandId,
}

impl RerunStatements<'_> {
    /// Run `read` on `caller`, decide the write from its row, and run the
    /// write: the command id when the rerun is queued.
    ///
    /// Errors: the refusal of a row, or the classified driver error.
    async fn run<C: CallerTransaction>(
        &self,
        caller: &mut C,
        read: &RerunInRead,
    ) -> Result<horsies_core::CommandId, RerunInError<C::Error>> {
        let row = run(self.broker, &mut *caller, &self.database, read.statement()).await?;
        let write = read
            .decide(
                &row,
                &self.app.registered_task_codes(),
                ClientFamily::Rust,
                Utc::now(),
            )
            .map_err(|stop| stop.into_error(self.database.clone(), self.command_id))?;
        answer_of(self.broker, caller, self.database.clone(), &write).await
    }
}

/// Run `write` on `caller` and read its answer: the command id when the
/// rerun is queued.
///
/// Errors: the refusal of the row, or the classified driver error.
async fn answer_of<C: CallerTransaction>(
    broker: &PostgresBroker,
    caller: &mut C,
    database: AppDatabaseName,
    write: &RerunInWrite,
) -> Result<horsies_core::CommandId, RerunInError<C::Error>> {
    let row = run(broker, caller, &database, write.statement()).await?;
    match write.answer(&row) {
        Ok(_applied) => Ok(write.command_id()),
        Err(stop) => Err(stop.into_error(database, write.command_id())),
    }
}

/// Run `statement` on `caller`, the caller's transaction on `database`, and
/// read its one row. A driver error is classified on the app's handle
/// `broker` ([`PostgresBroker::caller_statement_failure`]: a missing
/// function or table reads the stored line there, never in the caller's
/// transaction).
///
/// Errors: the classified driver error.
async fn run<C: CallerTransaction>(
    broker: &PostgresBroker,
    caller: &mut C,
    database: &AppDatabaseName,
    statement: &CallerStatement,
) -> Result<CallerRow, RerunInError<C::Error>> {
    match caller.query_one(statement).await {
        Ok(row) => Ok(row),
        Err(driver_error) => {
            let sql_state = C::sql_state(&driver_error);
            Err(broker
                .caller_statement_failure(database.clone(), sql_state, driver_error)
                .await
                .into())
        }
    }
}

/// Why a rerun in the app's own transaction failed.
#[derive(Debug, thiserror::Error)]
pub enum AppRerunError {
    /// The app's handle could not connect, or could not install the
    /// schema. Nothing ran. The retry rule is the cause's.
    #[error("the rerun could not connect: {0}")]
    ConnectFailed(BrokerError),
    /// The rerun failed ([`RerunError`]). Nothing committed, except after
    /// an outcome-unknown failure at `COMMIT`.
    #[error("{0}")]
    Rerun(RerunError),
}

impl Horsies {
    /// The declared custom codes of every task that the app registers, by
    /// task name: the input of [`rerun_task_in`]. [`Horsies::rerun_task`]
    /// takes them itself. Pure.
    ///
    /// # Panics
    ///
    /// When a registered task holds a code set that the registration
    /// refuses: a defect, because the registration checked every set.
    pub fn registered_task_codes(&self) -> RegisteredTaskCodes {
        RegisteredTaskCodes::new(
            self.tasks()
                .iter()
                .map(|(name, task)| (name.to_owned(), declared_codes(name, task)))
                .collect(),
        )
    }

    /// Rerun `command` in a transaction of the app's handle, and commit it
    /// (in a worker child, the child's producer handle). The handle checks
    /// the client family of the database before the transaction, and
    /// installs the schema once per handle, as a send does. The new task
    /// stores the trace carrier of the caller's current context (feature
    /// `otel`), as with [`rerun_task_in`]. The stored retry list of the
    /// source is checked against [`Horsies::registered_task_codes`].
    ///
    /// Outcomes: as [`rerun_task_in`].
    ///
    /// Errors: [`AppRerunError`].
    ///
    /// # Panics
    ///
    /// In a process that was forked without `exec` after the core's
    /// process runtime started. Nothing ran.
    pub async fn rerun_task(
        &self,
        command: RerunCommand,
        policy: RerunEnqueuePolicy,
    ) -> Result<RerunOutcome, AppRerunError> {
        refuse_in_a_fork(format_args!("Horsies::rerun_task"));
        let command = traced(command);
        let broker = self
            .reads_handle()
            .initialized_broker()
            .await
            .map_err(AppRerunError::ConnectFailed)?;
        broker
            .rerun_task(command, policy, &self.registered_task_codes())
            .await
            .map_err(AppRerunError::Rerun)
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;

    use super::*;
    use crate::send::DeclaredAppDatabase;
    use uuid::Uuid;

    /// A transaction that records the statements it was given and answers
    /// none of them.
    struct RecordingTransaction {
        ran: Vec<&'static str>,
    }

    #[derive(Debug, thiserror::Error)]
    #[error("recording driver failure")]
    struct RecordingFailure;

    impl CallerTransaction for RecordingTransaction {
        type Error = RecordingFailure;

        fn query_one(
            &mut self,
            statement: &CallerStatement,
        ) -> impl Future<Output = Result<CallerRow, RecordingFailure>> + Send {
            self.ran.push(statement.name());
            async move { Err(RecordingFailure) }
        }

        fn sql_state(_error: &RecordingFailure) -> SqlStateOf {
            SqlStateOf::NotADatabaseError
        }
    }

    /// An app that declares the app databases `names`, on an address with
    /// no server: no test here reaches it.
    fn app_declaring(names: &[&'static str]) -> Horsies {
        let databases = crate::AppDatabases::new(
            names
                .iter()
                .map(|name| (*name, crate::AppDatabase::same_as_horsies_database())),
        )
        .expect("valid app database names");
        Horsies::new(crate::AppConfig {
            app_databases: databases,
            ..crate::AppConfig::from_database_url(
                "postgresql://127.0.0.1:1/nothing",
                crate::OutageTolerance::none(),
                crate::TEST_KEY_HORIZON,
            )
        })
        .expect("an app")
    }

    /// The app database `core` of an app that declares it.
    fn core_of(app: &Horsies) -> DeclaredAppDatabase {
        app.app_database("core").expect("a declared app database")
    }

    /// A rerun through an app that does not declare the app database of the
    /// transaction (resolved by another app) is refused by the handle that
    /// reruns, before any statement and before any connect.
    #[tokio::test]
    async fn a_database_that_the_rerunning_app_does_not_declare_is_refused_first() {
        let declaring = app_declaring(&["core"]);
        let other = app_declaring(&["billing"]);
        let core = core_of(&declaring);
        let mut caller = RecordingTransaction { ran: Vec::new() };
        let command = RerunCommand::new(Uuid::new_v4(), None, None);
        let refused = rerun_task_in(
            &other,
            &mut AppTransaction::new(&mut caller, &core),
            &command,
            &RerunEnqueuePolicy::standard(true),
        )
        .await
        .expect_err("the app does not declare core");
        assert!(
            matches!(&refused, RerunInError::AppDatabaseNotDeclared(_)),
            "{refused:?}"
        );
        assert_eq!(
            refused.transaction_after(),
            horsies_core::CallerTransactionAfter::Unchanged
        );
        assert!(caller.ran.is_empty(), "{:?}", caller.ran);
    }

    /// The text form of a rerun command id reads back as the same id, and a
    /// text that is not a UUIDv7 is refused.
    #[test]
    fn a_rerun_command_id_reads_back_from_its_text() {
        let id = horsies_core::CommandId::mint().expect("a command id");
        let typed: RerunCommandId = CommandId::of(id);
        assert_eq!(parse_rerun_command_id(&typed.to_string()), Ok(typed));
        assert_eq!(
            parse_rerun_command_id(&Uuid::new_v4().to_string()),
            Err(CommandIdInvalid::NotVersion7 { version: 4 })
        );
    }
}
