//! Sending a task in a transaction that the caller owns: the app databases
//! of an app, the caller's transaction on one of them ([`AppTransaction`]),
//! the send ([`TaskFunction::send_in`]), its queued command ([`Queued`],
//! [`CommandId`]) and the read of the command's answer
//! ([`Horsies::command_result`]).
//!
//! - The send writes its task in the caller's transaction with one
//!   statement. It never commits, rolls back or changes a setting: the task
//!   commits or rolls back with the caller's own writes.
//! - The statement checks the release line and the installation of the
//!   app's handle before it writes. A refusal that the statement knows
//!   returns at the call; each error states the caller's transaction after
//!   it ([`TaskSendInError::transaction_after`]) and its retry rule
//!   ([`TaskSendInError::retry`]). After an installation reset, the send
//!   runs its statement once more on the new id (see
//!   [`TaskFunction::send_in_with_options`]). A refusal as not yet advanced
//!   while the advance to this build's line migrates reads the failure
//!   record of the advance once on the app's handle: a recorded failed
//!   migration is [`TaskSendInError::ReleaseLineMigrationFailed`].
//! - The answer of a command is read after the caller's commit. Before the
//!   commit, and after a rollback, it is [`CommandResult::NotRecorded`].
//! - In this build an app database is the horsies database itself
//!   ([`AppDatabase::same_as_horsies_database`]).
//!
//! The task stores the trace carrier of the caller's current context
//! (feature `otel`), as a rerun in the caller's transaction does; the send
//! opens no span of its own.

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use horsies_core::core::config::app_databases::{
    AppDatabaseLocation, AppDatabaseName, AppDatabaseNotDeclared,
};
use horsies_core::core::task::send_in::{task_send_result, RecordedCommand};
use horsies_core::core::task::send_types::send_error_from_enqueue;
use horsies_core::handle::CoreConnection;
use horsies_core::CommandReadHandleError;
use horsies_core::{
    CallerTransaction, CheckedSend, CommandIdInvalid, CommandReadError, CommandResult,
    FoundInstallation, InstallationId, InstallationRecheck, PostgresBroker, SendInHandleError,
    SendInRefusal, SendInStatement, TaskSendError, TaskSendInError, TaskSendPayload,
    TaskSendRefused,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use uuid::Uuid;

use super::function::TaskFunction;
use super::options::TaskSendOptions;
use crate::process_state::refuse_in_a_fork;
use crate::telemetry::rerun_trace;
use crate::{CustomErrorCode, Horsies, TaskHandle};

#[cfg(test)]
mod tests;

/// Where an app database is: the value of one entry of
/// `AppConfig::app_databases`. Opaque: a later build adds a location as
/// one more constructor, and no caller matches on it. Frozen.
///
/// ```ignore
/// let config = AppConfig {
///     app_databases: AppDatabases::new([("core", AppDatabase::same_as_horsies_database())])?,
///     ..AppConfig::from_database_url(url, OutageTolerance::none(), horizon)
/// };
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AppDatabase {
    location: AppDatabaseLocation,
}

impl AppDatabase {
    /// The app's tables are in the horsies database: a send in the caller's
    /// transaction runs its statement in that transaction.
    pub const fn same_as_horsies_database() -> Self {
        Self {
            location: AppDatabaseLocation::SameAsHorsiesDatabase,
        }
    }
}

impl From<AppDatabase> for AppDatabaseLocation {
    fn from(database: AppDatabase) -> Self {
        database.location
    }
}

/// An app database that the app declares, with its name, resolved once by
/// [`Horsies::app_database`]. A send in the caller's transaction takes it
/// through [`AppTransaction::new`]. Frozen.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DeclaredAppDatabase {
    declared: horsies_core::DeclaredAppDatabase,
}

impl DeclaredAppDatabase {
    /// The name of the entry in `AppConfig::app_databases`.
    pub fn name(&self) -> &AppDatabaseName {
        self.declared.name()
    }
}

/// A transaction that the caller owns (`caller`, any
/// [`CallerTransaction`]: `SqlxCaller`, `TokioPostgresCaller`, or the
/// caller's own adapter), on the declared app database `database`.
pub struct AppTransaction<'a, C: CallerTransaction> {
    caller: &'a mut C,
    database: &'a DeclaredAppDatabase,
}

impl<'a, C: CallerTransaction> AppTransaction<'a, C> {
    /// The transaction `caller` on the app database `database`. Runs
    /// nothing.
    pub fn new(caller: &'a mut C, database: &'a DeclaredAppDatabase) -> Self {
        Self { caller, database }
    }

    /// The app database of the transaction.
    pub fn database(&self) -> &DeclaredAppDatabase {
        self.database
    }

    /// The caller's transaction and its app database, for a statement of
    /// the `_in` family.
    pub(crate) fn parts(&mut self) -> (&mut C, &DeclaredAppDatabase) {
        (&mut *self.caller, self.database)
    }
}

impl<C: CallerTransaction> fmt::Debug for AppTransaction<'_, C> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AppTransaction")
            .field("database", &self.database)
            .finish_non_exhaustive()
    }
}

/// The id of one command whose applied answer is `A` and whose refused
/// answer is `R`: a UUIDv7. For a task send it is the id of the task that
/// the command creates. Its text form ([`fmt::Display`]) is the canonical
/// UUID text, which `TaskFunction::parse_command_id` reads back. Frozen.
pub struct CommandId<A, R> {
    id: horsies_core::CommandId,
    answers: PhantomData<fn() -> (A, R)>,
}

impl<A, R> CommandId<A, R> {
    /// The typed id of the core's command id `id`.
    pub(crate) fn of(id: horsies_core::CommandId) -> Self {
        Self {
            id,
            answers: PhantomData,
        }
    }

    /// The command id as a UUID.
    pub fn as_uuid(&self) -> Uuid {
        self.id.as_uuid()
    }
}

impl<A, R> Clone for CommandId<A, R> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<A, R> Copy for CommandId<A, R> {}

impl<A, R> PartialEq for CommandId<A, R> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl<A, R> Eq for CommandId<A, R> {}

impl<A, R> std::hash::Hash for CommandId<A, R> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl<A, R> fmt::Debug for CommandId<A, R> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_tuple("CommandId").field(&self.id).finish()
    }
}

impl<A, R> fmt::Display for CommandId<A, R> {
    /// The canonical UUID text.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.id, formatter)
    }
}

/// A command that the caller's transaction holds: the only `Ok` value of a
/// send in the caller's transaction. Its answer is read with
/// [`Horsies::command_result`] after the caller's commit. Frozen.
pub struct Queued<A, R> {
    command_id: CommandId<A, R>,
}

impl<A, R> Queued<A, R> {
    /// The queued command `command_id`.
    pub(crate) fn of(command_id: CommandId<A, R>) -> Self {
        Self { command_id }
    }

    /// The id of the queued command.
    pub fn command_id(&self) -> CommandId<A, R> {
        self.command_id
    }
}

impl<A, R> Clone for Queued<A, R> {
    fn clone(&self) -> Self {
        Self {
            command_id: self.command_id,
        }
    }
}

impl<A, R> PartialEq for Queued<A, R> {
    fn eq(&self, other: &Self) -> bool {
        self.command_id == other.command_id
    }
}

impl<A, R> Eq for Queued<A, R> {}

impl<A, R> fmt::Debug for Queued<A, R> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Queued")
            .field("command_id", &self.command_id)
            .finish()
    }
}

/// The applied answer of a task send, with output `T` and code type `E`.
pub enum TaskSendApplied<T, E> {
    /// The send created the task: its id is the command id.
    Enqueued(TaskHandle<T, E>),
    /// The idempotency key held a task with the same command: the send
    /// created no task, and the handle names the first task of the key.
    KeyReplayed(TaskHandle<T, E>),
}

impl<T, E> Clone for TaskSendApplied<T, E> {
    fn clone(&self) -> Self {
        match self {
            Self::Enqueued(handle) => Self::Enqueued(handle.clone()),
            Self::KeyReplayed(handle) => Self::KeyReplayed(handle.clone()),
        }
    }
}

impl<T, E> fmt::Debug for TaskSendApplied<T, E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Enqueued(handle) => formatter.debug_tuple("Enqueued").field(handle).finish(),
            Self::KeyReplayed(handle) => {
                formatter.debug_tuple("KeyReplayed").field(handle).finish()
            }
        }
    }
}

pub(crate) mod sealed {
    use std::future::Future;
    use std::sync::Arc;

    use horsies_core::handle::CoreConnection;
    use horsies_core::{CommandReadError, CommandResult, PostgresBroker};

    /// The read of a command kind's answer. Only the command kinds of
    /// horsies implement it, and no caller outside this crate can name it,
    /// so `CommandAnswer` is a marker bound with no callable method.
    pub trait Sealed<R>: Sized {
        /// The answer of the command `command_id`, read on `broker` with the
        /// reader of this command kind (one statement); a task handle of the
        /// answer reads through `reads`.
        ///
        /// Errors: [`CommandReadError`]; `AnswerUnreadable` for a record
        /// that is no answer of this kind.
        fn read<'a>(
            broker: &'a PostgresBroker,
            command_id: horsies_core::CommandId,
            reads: &'a Arc<CoreConnection>,
        ) -> impl Future<Output = Result<CommandResult<Self, R>, CommandReadError>> + Send;
    }
}

/// The applied answer of one command kind, whose refused answer is `R`.
/// [`Horsies::command_result`] reads a command id of each kind that
/// implements it. Sealed: horsies implements it for each command kind
/// ([`TaskSendApplied`] with [`TaskSendRefused`], and
/// [`crate::rerun::RerunApplied`] with [`crate::rerun::RerunRefused`]).
pub trait CommandAnswer<R>: sealed::Sealed<R> {}

impl<T, E> CommandAnswer<TaskSendRefused> for TaskSendApplied<T, E> {}

impl<T, E> sealed::Sealed<TaskSendRefused> for TaskSendApplied<T, E> {
    async fn read<'a>(
        broker: &'a PostgresBroker,
        command_id: horsies_core::CommandId,
        reads: &'a Arc<CoreConnection>,
    ) -> Result<CommandResult<Self, TaskSendRefused>, CommandReadError> {
        let recorded = broker.read_command(command_id).await?;
        task_send_answer(command_id, recorded, reads)
    }
}

/// The task-send answer of what the read found for `command_id`; a task
/// handle of the answer reads through `reads`. Pure.
///
/// Errors: [`CommandReadError::AnswerUnreadable`] for a record that is no
/// task-send answer.
fn task_send_answer<T, E>(
    command_id: horsies_core::CommandId,
    recorded: RecordedCommand,
    reads: &Arc<CoreConnection>,
) -> Result<CommandResult<TaskSendApplied<T, E>, TaskSendRefused>, CommandReadError> {
    let handle = |task_id: Uuid| TaskHandle::new(task_id, Arc::clone(reads));
    Ok(match task_send_result(command_id, recorded)? {
        CommandResult::Applied(horsies_core::TaskSendApplied::Enqueued { task_id }) => {
            CommandResult::Applied(TaskSendApplied::Enqueued(handle(task_id)))
        }
        CommandResult::Applied(horsies_core::TaskSendApplied::KeyReplayed { task_id }) => {
            CommandResult::Applied(TaskSendApplied::KeyReplayed(handle(task_id)))
        }
        CommandResult::Refused(refused) => CommandResult::Refused(refused),
        CommandResult::Pending => CommandResult::Pending,
        CommandResult::NotRecorded => CommandResult::NotRecorded,
    })
}

impl Horsies {
    /// The app database `name` that the app declares
    /// (`AppConfig::app_databases`; for an app built with
    /// [`Horsies::with_core_connection`], the declarations of that
    /// connection). Resolve it once, at startup, and give it to each
    /// [`AppTransaction`]. Pure.
    ///
    /// Errors: [`AppDatabaseNotDeclared`], with the declared names, when
    /// the app declares no app database of that name.
    pub fn app_database(&self, name: &str) -> Result<DeclaredAppDatabase, AppDatabaseNotDeclared> {
        self.handle()
            .app_database(name)
            .map(|declared| DeclaredAppDatabase { declared })
    }

    /// The answer of the command `command_id`, read on the app's handle (in
    /// a worker child, the child's producer handle). One statement; reads
    /// only, installs nothing.
    ///
    /// - After the caller's commit: the command's answer
    ///   ([`CommandResult::Applied`] or [`CommandResult::Refused`]).
    /// - Before the commit, after a rollback, or past the retention of the
    ///   answer: [`CommandResult::NotRecorded`]. It is final only after the
    ///   caller's session has ended on the server.
    /// - A command whose statement ran in the horsies database is never
    ///   [`CommandResult::Pending`].
    ///
    /// Errors: [`CommandReadError`]; `HandleConnectFailed` and `ReadFailed`
    /// retry by [`CommandReadError::transience`].
    ///
    /// # Panics
    ///
    /// In a process that was forked without `exec` after the core's process
    /// runtime started. Nothing ran.
    pub async fn command_result<A, R>(
        &self,
        command_id: &CommandId<A, R>,
    ) -> Result<CommandResult<A, R>, CommandReadError>
    where
        A: CommandAnswer<R>,
    {
        refuse_in_a_fork(format_args!(
            "Horsies::command_result for command {command_id}"
        ));
        let reads = self.reads_handle();
        let broker = reads.broker().await.map_err(|error| {
            CommandReadError::HandleConnectFailed(CommandReadHandleError::Open(error))
        })?;
        <A as sealed::Sealed<R>>::read(&broker, command_id.id, &reads).await
    }
}

/// The command id of a send of a task with output `T` and code type `E`.
type TaskSendCommandId<T, E> = CommandId<TaskSendApplied<T, E>, TaskSendRefused>;

/// The error of a send in the caller's transaction of a task with output
/// `T` and code type `E`, on a caller's driver with the error `D`: a
/// refusal carries the typed command id. Public, as the rerun's
/// `RerunInFailure` is.
pub type TaskSendInFailure<T, E, D> =
    TaskSendInError<D, CommandId<TaskSendApplied<T, E>, TaskSendRefused>>;

impl<A, T, E> TaskFunction<A, T, E>
where
    A: Serialize + DeserializeOwned + 'static,
    T: Serialize + DeserializeOwned + 'static,
    E: CustomErrorCode,
{
    /// Send the task now, in `transaction`, a transaction that the caller
    /// owns ([`Self::send_in_with_options`]).
    ///
    /// Errors: as [`Self::send_in_with_options`].
    pub async fn send_in<C: CallerTransaction>(
        &self,
        transaction: &mut AppTransaction<'_, C>,
        input: A,
    ) -> Result<Queued<TaskSendApplied<T, E>, TaskSendRefused>, TaskSendInFailure<T, E, C::Error>>
    {
        self.send_in_with_options(transaction, TaskSendOptions::new(), input)
            .await
    }

    /// Send the task with `options` in `transaction`, a transaction that the
    /// caller owns. The task commits or rolls back with the caller's own
    /// writes; the call commits nothing, rolls back nothing and changes no
    /// setting. A delay counts from the statement, not from the commit.
    ///
    /// In order: the suppression check, the checks of a send (as
    /// [`Self::send_with_options`]), the app database of `transaction` on
    /// the handle that sends (in a worker child, the child's producer
    /// handle), the connect of that handle and its schema install by its
    /// schema mode (on the handle's own connections, never in
    /// `transaction`), then one statement on `transaction`. A statement that
    /// finds another installation id wrote nothing: the handle reads its own
    /// id again, and when its database holds the found id (an installation
    /// reset after the handle read its id), the same send runs once more on
    /// that id in `transaction`. The answer of that second statement is
    /// final.
    ///
    /// Errors: [`TaskSendInError`]. Each error states the transaction after
    /// it ([`TaskSendInError::transaction_after`]) and its retry rule
    /// ([`TaskSendInError::retry`]). A refusal of the statement
    /// ([`TaskSendInError::Refused`]) carries the [`CommandId`] of the send,
    /// for [`Horsies::command_result`] after the caller's commit, and leaves
    /// the transaction usable. The blocking form `AsyncContext` and
    /// `TransactionNotUsable` do not occur here: the adapter types prove an
    /// open transaction.
    ///
    /// # Panics
    ///
    /// In a process that was forked without `exec` after the core's process
    /// runtime started. Nothing ran.
    pub async fn send_in_with_options<C: CallerTransaction>(
        &self,
        transaction: &mut AppTransaction<'_, C>,
        options: TaskSendOptions,
        input: A,
    ) -> Result<Queued<TaskSendApplied<T, E>, TaskSendRefused>, TaskSendInFailure<T, E, C::Error>>
    {
        refuse_in_a_fork(format_args!(
            "send in the caller's transaction of task '{}'",
            self.task_name()
        ));
        let sent = match self.prepare(&options, &input) {
            Ok((task_id, payload)) => self.send_prepared(transaction, task_id, &payload).await,
            Err(refused) => Err(prepared_refusal(refused)),
        };
        match sent {
            Ok(command_id) => Ok(Queued {
                command_id: CommandId::of(command_id),
            }),
            Err(error) => Err(error.map_command_id(CommandId::of)),
        }
    }

    /// The send of the checked `payload` as the task `task_id` in
    /// `transaction`, after the checks of [`Self::prepare`] (the order of
    /// [`Self::send_in_with_options`]): the command id of the queued send.
    /// A statement that finds another installation id runs once more after
    /// the handle's recheck ([`send_after_other_installation`]). A refusal
    /// as not yet advanced reads the failure record of the advance once on
    /// the handle ([`PostgresBroker::send_in_error_with_line_record`]).
    ///
    /// Errors: [`TaskSendInError`] with the core's command id.
    async fn send_prepared<C: CallerTransaction>(
        &self,
        transaction: &mut AppTransaction<'_, C>,
        task_id: Uuid,
        payload: &TaskSendPayload,
    ) -> Result<horsies_core::CommandId, TaskSendInError<C::Error>> {
        let handle = self.send_handle();
        let database = transaction.database.name().clone();
        declared_on(&handle, &database).map_err(TaskSendInError::AppDatabaseNotDeclared)?;
        let checked = checked_send(&handle, task_id, payload)?;
        let broker = handle.broker().await.map_err(|error| {
            TaskSendInError::HandleConnectFailed(SendInHandleError::Connect(error))
        })?;
        let installation = broker
            .send_in_installation()
            .await
            .map_err(TaskSendInError::HandleConnectFailed)?;
        let statement = statement_on(&checked, installation);
        let caller = &mut *transaction.caller;
        match send_statement(&broker, &checked, caller, database, &statement).await {
            Ok(command_id) => Ok(command_id),
            Err(error) => Err(broker.send_in_error_with_line_record(error).await),
        }
    }

    /// The command id of a send of this task, from its text form
    /// ([`CommandId`]'s `Display`), for a read with
    /// [`Horsies::command_result`]. Pure.
    ///
    /// Errors: [`CommandIdInvalid`] for a text that is not the canonical
    /// text of a UUIDv7.
    pub fn parse_command_id(
        &self,
        text: &str,
    ) -> Result<TaskSendCommandId<T, E>, CommandIdInvalid> {
        horsies_core::CommandId::parse(text).map(CommandId::of)
    }
}

/// The send error of a refusal of [`TaskFunction::prepare`]: the
/// suppression, a refused input or option, or a payload over its limit.
/// Pure.
///
/// # Panics
///
/// For a send error that a check before any statement never gives: a
/// defect of the check.
fn prepared_refusal<D>(refused: TaskSendError) -> TaskSendInError<D> {
    match refused {
        TaskSendError::Suppressed { .. } => TaskSendInError::Suppressed,
        TaskSendError::ValidationFailed { message, cause } => {
            TaskSendInError::ValidationFailed { message, cause }
        }
        TaskSendError::PayloadTooLarge {
            size_bytes,
            limit_bytes,
            ..
        } => TaskSendInError::PayloadTooLarge {
            size_bytes,
            limit_bytes,
        },
        other @ (TaskSendError::AsyncContext { .. }
        | TaskSendError::EnqueueFailed { .. }
        | TaskSendError::PayloadMismatch { .. }
        | TaskSendError::IdempotencyKeyConflict { .. }
        | TaskSendError::ReleaseLineNewer { .. }
        | TaskSendError::ReleaseLineSuperseded { .. }
        | TaskSendError::ReleaseLineNotYetAdvanced { .. }
        | TaskSendError::ReleaseLineMigrationFailed { .. }) => panic!(
            "the check of a send before any statement refused with {}: a defect of the check",
            other.code()
        ),
    }
}

/// The app database `database` as `handle` declares it: a declared
/// database of another app is refused by the handle that sends. Pure.
///
/// Errors: [`AppDatabaseNotDeclared`]. Nothing ran.
pub(crate) fn declared_on(
    handle: &CoreConnection,
    database: &AppDatabaseName,
) -> Result<(), AppDatabaseNotDeclared> {
    let declared = handle.app_database(database.as_str())?;
    match declared.location() {
        // The statement joins the caller's transaction directly.
        AppDatabaseLocation::SameAsHorsiesDatabase => Ok(()),
    }
}

/// The core's check of the send `payload` as the task `task_id`, with the
/// rerun-input default of `handle` and the trace carrier of the caller's
/// current context. Touches no database.
///
/// Errors: [`TaskSendInError::ValidationFailed`] with the refusal of the
/// check (the core's one mapping of a send refusal). Nothing ran.
fn checked_send<'a, D>(
    handle: &CoreConnection,
    task_id: Uuid,
    payload: &'a TaskSendPayload,
) -> Result<CheckedSend<'a>, TaskSendInError<D>> {
    let checked = CheckedSend::check(
        &payload.task_name,
        &payload.input_json,
        &payload.queue,
        payload.priority,
        Some(payload.sent_at),
        None,
        payload.good_until,
        payload.task_options.as_deref(),
        Some(task_id),
        payload.enqueue_delay_seconds,
        payload.send_key(),
        payload.retention,
        handle.manifest().send.retain_rerun_input_default,
    )
    .map_err(|error| prepared_refusal(send_error_from_enqueue(task_id, payload.clone(), &error)))?;
    Ok(checked.with_trace(rerun_trace()))
}

/// The statement of the checked send `checked` on the installation
/// `installation`. Touches no database.
///
/// # Panics
///
/// When the core refuses the task id of a checked send: the check mints a
/// UUIDv7, so a refusal is a defect.
fn statement_on(checked: &CheckedSend<'_>, installation: InstallationId) -> SendInStatement {
    checked
        .send_in_statement(installation)
        .unwrap_or_else(|refused| {
            panic!("the task id of a checked send is a UUIDv7, and this one is refused: {refused}")
        })
}

/// Run `statement`, the statement of the checked send `checked`, on
/// `caller`, the caller's transaction on `database`, and give its answer. A
/// statement that finds another installation id runs once more after the
/// handle's recheck ([`send_after_other_installation`]).
///
/// Errors: [`TaskSendInError`] with the core's command id, as the row or
/// the classified driver error gives it.
async fn send_statement<C: CallerTransaction>(
    broker: &PostgresBroker,
    checked: &CheckedSend<'_>,
    caller: &mut C,
    database: AppDatabaseName,
    statement: &SendInStatement,
) -> Result<horsies_core::CommandId, TaskSendInError<C::Error>> {
    match run_statement(broker, caller, database.clone(), statement).await? {
        RowAnswer::Queued(command_id) => Ok(command_id),
        RowAnswer::Refused(SendInRefusal::OtherInstallation { expected, found }) => {
            let sent = SentOnOtherInstallation {
                database,
                statement,
                expected,
                found,
            };
            send_after_other_installation(broker, checked, caller, sent).await
        }
        RowAnswer::Refused(refusal) => Err(refusal.into_error(database, statement.command_id())),
    }
}

/// The answer of the one row of a send statement.
enum RowAnswer {
    /// The send is queued: its command id.
    Queued(horsies_core::CommandId),
    /// The statement refused the send; it wrote at most its answer.
    Refused(SendInRefusal),
}

/// A statement that found another installation id than `expected`, the id
/// that it carried: `found`. It wrote nothing.
struct SentOnOtherInstallation<'s> {
    database: AppDatabaseName,
    statement: &'s SendInStatement,
    expected: InstallationId,
    found: FoundInstallation,
}

/// The send after `sent` found another installation id: the app's handle
/// reads its own id again ([`PostgresBroker::recheck_installation`]).
///
/// - The handle's database holds the found id (the id was reset after the
///   handle read it): the same send runs once more on that id, in the same
///   caller's transaction, and its answer is final.
/// - The handle's database does not hold it: the refusal of `sent` stands
///   ([`TaskSendInError::TransactionOnOtherDatabase`]).
///
/// Errors: [`TaskSendInError`]; a failed read is
/// [`TaskSendInError::HandleConnectFailed`] with
/// [`SendInHandleError::InstallationRead`] (`sent` wrote nothing).
async fn send_after_other_installation<C: CallerTransaction>(
    broker: &PostgresBroker,
    checked: &CheckedSend<'_>,
    caller: &mut C,
    sent: SentOnOtherInstallation<'_>,
) -> Result<horsies_core::CommandId, TaskSendInError<C::Error>> {
    let SentOnOtherInstallation {
        database,
        statement,
        expected,
        found,
    } = sent;
    match broker.recheck_installation(found).await {
        Ok(InstallationRecheck::Reset { current }) => {
            let again = statement_on(checked, current);
            match run_statement(broker, caller, database.clone(), &again).await? {
                RowAnswer::Queued(command_id) => Ok(command_id),
                RowAnswer::Refused(refusal) => {
                    Err(refusal.into_error(database, again.command_id()))
                }
            }
        }
        Ok(InstallationRecheck::Differs) => {
            Err(SendInRefusal::OtherInstallation { expected, found }
                .into_error(database, statement.command_id()))
        }
        Err(failure) => Err(TaskSendInError::HandleConnectFailed(
            SendInHandleError::InstallationRead(failure),
        )),
    }
}

/// Run `statement` on `caller`, the caller's transaction on `database`, and
/// read its one row. A driver error is classified on the app's handle
/// `broker` ([`PostgresBroker::send_in_failure`]: a missing function or
/// table reads the stored line there, never in the caller's transaction).
///
/// Errors: the classified driver error. A refusal of the row is
/// [`RowAnswer::Refused`].
async fn run_statement<C: CallerTransaction>(
    broker: &PostgresBroker,
    caller: &mut C,
    database: AppDatabaseName,
    statement: &SendInStatement,
) -> Result<RowAnswer, TaskSendInError<C::Error>> {
    match caller.query_one(statement.statement()).await {
        Ok(row) => Ok(match statement.answer(&row) {
            Ok(command_id) => RowAnswer::Queued(command_id),
            Err(refusal) => RowAnswer::Refused(refusal),
        }),
        Err(driver_error) => {
            let sql_state = C::sql_state(&driver_error);
            Err(broker
                .send_in_failure(database, sql_state, driver_error)
                .await)
        }
    }
}
