//! The broker side of a send in the caller's transaction
//! (`crate::core::task::send_in`): the statement of one checked send, what
//! the app's handle gives the send (the client family check and the
//! installation id), the line read after a missing function, and the read
//! of a command's answer.

use uuid::Uuid;

use crate::broker::core_rows::{column, RowDecodeError};
use crate::broker::installation::{InstallationId, RecordedInstallation};
use crate::broker::release_line::{
    missing_function_verdict, read_line_stage, MissingFunctionVerdict, StageReadError, RELEASE_LINE,
};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::rerun::caller::{
    CallerRow, CallerStatement, CallerType, SqlStateOf, StatementValue,
};
use crate::core::task::send_in::{
    classify_send_in_failure, send_in_answer, task_send_result, CommandId, CommandIdInvalid,
    CommandReadError, CommandReadHandleError, CommandResult, LineAdvanceSeen, LineReadFailure,
    RecordedCommand, SendInFailure, SendInHandleError, SendInRefusal, TaskSendApplied,
    TaskSendInError, TaskSendRefused, SEND_IN, SEND_IN_COLUMNS,
};
use crate::db::{CheckoutClass, ParameterType, Row, TypedStatement};

use super::{CheckedSend, PostgresBroker};

#[cfg(test)]
mod tests;

/// The statement of one send in the caller's transaction, with the command
/// id and the installation id that it carries. Frozen once built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendInStatement {
    command_id: CommandId,
    installation: InstallationId,
    statement: CallerStatement,
}

impl SendInStatement {
    /// The command id: the id of the task that the send creates.
    pub fn command_id(&self) -> CommandId {
        self.command_id
    }

    /// The statement that the caller's driver runs.
    pub fn statement(&self) -> &CallerStatement {
        &self.statement
    }

    /// The answer of `row`, the one row that the caller's driver gave for
    /// [`SendInStatement::statement`]: the command id when the send is
    /// queued, else the [`SendInRefusal`]. Pure.
    pub fn answer(&self, row: &CallerRow) -> Result<CommandId, SendInRefusal> {
        send_in_answer(&self.statement, row, self.installation).map(|()| self.command_id)
    }
}

/// The cause of a failed read of the stored line. Pure.
fn line_read_failure(read: StageReadError) -> LineReadFailure {
    match read {
        StageReadError::Statement(failure) => LineReadFailure::ReadFailed(failure),
        StageReadError::RowDecode(decode) => LineReadFailure::LineUnreadable {
            detail: decode.to_string(),
        },
    }
}

/// The value of an optional text column.
fn optional_text(value: Option<&str>) -> StatementValue {
    value.map_or(StatementValue::Null(CallerType::Text), |text| {
        StatementValue::Text(text.to_owned())
    })
}

/// The value of an optional byte column.
fn optional_bytes(value: Option<&[u8]>) -> StatementValue {
    value.map_or(StatementValue::Null(CallerType::Bytea), |bytes| {
        StatementValue::Bytea(bytes.to_vec())
    })
}

impl CheckedSend<'_> {
    /// The statement of this send in the caller's transaction
    /// (`horsies_send_in`), as the command of this send's task id, on the
    /// installation `installation` (the id that the app's handle read). The
    /// release line is this build's. Touches no database.
    ///
    /// Errors: [`CommandIdInvalid::NotVersion7`] when the task id of the
    /// send is not a UUIDv7 (a send whose id the check minted always is).
    ///
    /// Panics: when the values do not fit [`SEND_IN`]: a defect of this
    /// builder.
    pub fn send_in_statement(
        &self,
        installation: InstallationId,
    ) -> Result<SendInStatement, CommandIdInvalid> {
        let command_id = CommandId::of_uuid(self.task_id)?;
        let (start_kind, start_at, start_delay_seconds) = self.start.columns();
        let (key_kind, key_scope_version, key_window_micros) = self.key.columns();
        let (trace_kind, trace_carrier, trace_id) = self.trace.columns();
        let parameters = vec![
            StatementValue::Int4(RELEASE_LINE.as_sql()),
            StatementValue::Uuid(installation.as_uuid()),
            StatementValue::Uuid(command_id.as_uuid()),
            StatementValue::Text(self.task_name.to_owned()),
            StatementValue::Text(self.queue_name.to_owned()),
            StatementValue::Int4(self.priority),
            StatementValue::Text(self.input.to_owned()),
            optional_text(self.task_options),
            StatementValue::Text(self.facts.execution.as_str().to_owned()),
            StatementValue::Text(self.facts.retention_class_key.clone()),
            StatementValue::Bool(self.facts.retain_rerun_input),
            StatementValue::Int4(self.max_retries),
            self.good_until.map_or(
                StatementValue::Null(CallerType::Timestamptz),
                StatementValue::Timestamptz,
            ),
            StatementValue::Timestamptz(self.sent_at),
            StatementValue::Text(start_kind.to_owned()),
            start_at.map_or(
                StatementValue::Null(CallerType::Timestamptz),
                StatementValue::Timestamptz,
            ),
            start_delay_seconds
                .map_or(StatementValue::Null(CallerType::Int8), StatementValue::Int8),
            StatementValue::Int2(self.facts.command_fingerprint_version),
            StatementValue::Bytea(self.facts.command_fingerprint.to_vec()),
            StatementValue::Text(key_kind.to_owned()),
            optional_bytes(self.key.digest()),
            key_scope_version.map_or(StatementValue::Null(CallerType::Int2), StatementValue::Int2),
            key_window_micros.map_or(StatementValue::Null(CallerType::Int8), StatementValue::Int8),
            StatementValue::Text(trace_kind.to_owned()),
            optional_text(trace_carrier),
            optional_bytes(trace_id),
        ];
        let statement = CallerStatement::new(&SEND_IN, parameters, &SEND_IN_COLUMNS)
            .unwrap_or_else(|refused| panic!("the send-in statement does not build: {refused}"));
        Ok(SendInStatement {
            command_id,
            installation,
            statement,
        })
    }
}

/// `horsies_command_result($1)`: the recorded answer of the command `$1`.
/// One row: `source`, `command_kind`, `answer`, `subject_task_id`.
static COMMAND_RESULT: TypedStatement = TypedStatement::new(
    "command_result",
    "SELECT source, command_kind, answer, subject_task_id \
     FROM horsies_command_result($1)",
    &[ParameterType::Uuid],
);

/// What one row of [`COMMAND_RESULT`] records. Pure.
///
/// Errors: [`RowDecodeError`] for more or less than one row, a column that
/// does not decode, an unknown source, or a source with columns that it
/// does not set.
fn recorded_command(rows: &[Row]) -> Result<RecordedCommand, RowDecodeError> {
    let statement = &COMMAND_RESULT;
    let shape = |reason: String| RowDecodeError::Shape {
        statement: statement.name(),
        reason,
    };
    let [row] = rows else {
        return Err(shape(format!(
            "{} rows; the function returns one",
            rows.len()
        )));
    };
    let source: String = column(row, statement, "source")?;
    let command_kind: Option<String> = column(row, statement, "command_kind")?;
    let answer: Option<String> = column(row, statement, "answer")?;
    let subject_task_id: Option<Uuid> = column(row, statement, "subject_task_id")?;
    match (source.as_str(), command_kind, answer, subject_task_id) {
        ("ANSWER", Some(command_kind), Some(answer), subject_task_id) => {
            Ok(RecordedCommand::Answer {
                command_kind,
                answer,
                subject_task_id,
            })
        }
        ("TASK", None, None, None) => Ok(RecordedCommand::Task),
        ("NOT_RECORDED", None, None, None) => Ok(RecordedCommand::NotRecorded),
        (other, _, _, _) => Err(shape(format!(
            "source {other:?} with columns that the function does not set for it"
        ))),
    }
}

impl PostgresBroker {
    /// What a send in the caller's transaction needs from the app's handle,
    /// as a plain send's handle does it: the schema install by the handle's
    /// schema mode ([`Self::ensure_schema_initialized`]: the migrations and
    /// the coverage pass once per handle under `MIGRATE_AND_VALIDATE`,
    /// nothing under `OBSERVE_ONLY`), the client family check of a write
    /// ([`Self::ensure_client_family_for_write`]; a handle whose install ran
    /// has passed it), then the installation id ([`Self::installation`],
    /// kept for the life of the handle once read). The install writes on the
    /// handle's own connections, never in the caller's transaction, so the
    /// classes of the app's config are registered before the caller's
    /// transaction sends.
    ///
    /// Errors: [`SendInHandleError`]. Nothing was sent.
    pub async fn send_in_installation(&self) -> Result<InstallationId, SendInHandleError> {
        self.ensure_schema_initialized()
            .await
            .map_err(SendInHandleError::SchemaInstall)?;
        self.ensure_client_family_for_write()
            .await
            .map_err(SendInHandleError::ClientFamily)?;
        match self
            .installation()
            .await
            .map_err(SendInHandleError::InstallationRead)?
        {
            RecordedInstallation::Recorded(id) => Ok(id),
            RecordedInstallation::NotRecorded => Err(SendInHandleError::InstallationNotRecorded),
            RecordedInstallation::NoInstallationTable => {
                Err(SendInHandleError::NoInstallationTable)
            }
        }
    }

    /// The send error of a driver error of the statement on the app
    /// database `database`: `sql_state` is the driver's classification of
    /// `driver_error`.
    ///
    /// - A missing function or table (`42883`, `42P01`) reads the stored
    ///   line once on the app's handle, within the caller deadline of the
    ///   main core pool: [`TaskSendInError::ReleaseLineAdvanced`] when the
    ///   database moved past this build's line, else
    ///   [`TaskSendInError::HorsiesSchemaMissing`]. A line read that fails
    ///   or runs past that deadline is
    ///   [`TaskSendInError::ReleaseLineNotRead`] with its cause. The driver
    ///   error is not kept: its SQLSTATE names it.
    /// - Every other driver error is [`TaskSendInError::StatementFailed`].
    ///
    /// The caller's transaction is aborted in every case; the line read
    /// runs on a connection of the handle, never in it.
    pub async fn send_in_failure<E>(
        &self,
        database: AppDatabaseName,
        sql_state: SqlStateOf,
        driver_error: E,
    ) -> TaskSendInError<E> {
        let missing = match classify_send_in_failure(sql_state) {
            SendInFailure::Statement { sql_state } => {
                return TaskSendInError::StatementFailed {
                    database,
                    sql_state,
                    driver_error,
                };
            }
            SendInFailure::MissingSchemaObject { sql_state } => sql_state,
        };
        let open = match self.core.pools() {
            Ok(open) => open,
            Err(refused) => {
                return TaskSendInError::ReleaseLineNotRead {
                    database,
                    sql_state: missing,
                    cause: LineReadFailure::PoolsNotReopened(refused),
                };
            }
        };
        let deadline = open.main().caller_work_deadline();
        match read_line_stage(open.main(), deadline).await {
            Ok(stage) => match missing_function_verdict(stage, RELEASE_LINE) {
                MissingFunctionVerdict::LineAdvanced { .. } => {
                    TaskSendInError::ReleaseLineAdvanced {
                        stored: stage,
                        own: RELEASE_LINE,
                        seen: LineAdvanceSeen::MissingFunction { sql_state: missing },
                    }
                }
                MissingFunctionVerdict::NotAdvanced => TaskSendInError::HorsiesSchemaMissing {
                    database,
                    sql_state: missing,
                },
            },
            Err(read) => TaskSendInError::ReleaseLineNotRead {
                database,
                sql_state: missing,
                cause: line_read_failure(read),
            },
        }
    }

    /// What the database records for the command `command_id`
    /// (`horsies_command_result`): one statement on the main core pool,
    /// checked out as batch work, within its caller deadline. Reads only;
    /// installs no schema.
    ///
    /// Errors: [`CommandReadError::HandleConnectFailed`] with
    /// [`CommandReadHandleError::PoolsNotReopened`] (the pools could not be
    /// opened again), [`CommandReadError::ReadFailed`],
    /// [`CommandReadError::AnswerUnreadable`] (a row outside the function's
    /// contract).
    pub async fn read_command(
        &self,
        command_id: CommandId,
    ) -> Result<RecordedCommand, CommandReadError> {
        let open = self.core.pools().map_err(|refused| {
            CommandReadError::HandleConnectFailed(CommandReadHandleError::PoolsNotReopened(refused))
        })?;
        let statement = &COMMAND_RESULT;
        let id = command_id.as_uuid();
        let bound = statement.bind().value(&id).finish();
        self.log_statement(statement);
        let rows = open
            .main()
            .query(
                CheckoutClass::Batch,
                &bound,
                open.main().caller_work_deadline(),
            )
            .await
            .map_err(CommandReadError::ReadFailed)?;
        recorded_command(&rows).map_err(|decode| CommandReadError::AnswerUnreadable {
            command_id,
            detail: decode.to_string(),
        })
    }

    /// The answer of the task send `command_id`: its recorded answer
    /// ([`Self::read_command`]) as a task-send answer
    /// ([`task_send_result`]). A task send whose statement ran in the
    /// horsies database is never [`CommandResult::Pending`].
    ///
    /// Errors: those of [`Self::read_command`]; an answer row of another
    /// kind is [`CommandReadError::AnswerUnreadable`].
    pub async fn task_send_command_result(
        &self,
        command_id: CommandId,
    ) -> Result<CommandResult<TaskSendApplied, TaskSendRefused>, CommandReadError> {
        let recorded = self.read_command(command_id).await?;
        task_send_result(command_id, recorded)
    }
}
