//! The relay pass over one source of caller commands, and the one rule for
//! the end of each command of every kind (1 to 8).
//!
//! Each command runs in its own engine transaction, on its own checkout, with
//! the deadline of one unit of the worker parent:
//! - an answer (applied, key replayed, refused at apply) commits the command
//!   row in state 2 in that transaction;
//! - a transient stop rolls back: a key moved in every try, or a retryable
//!   database failure (a lost connection, a lock or statement timeout, a
//!   serialization failure, an exhausted server resource). The command stays
//!   queued and the pass stops, so the next pass takes it first again;
//! - a signal whose receiving run does not exist, while a queued command can
//!   still make that run, rolls back too: the signal stays queued, the pass
//!   records it in [`RelayPassReport::waiting_for_start`] and goes on;
//! - a command with a run whose id no id range holds rolls back too. For an
//!   outbox row the pass then makes the range, when its time began, and applies
//!   the row once more. A command that still has no range stays queued, the pass
//!   records it in [`RelayPassReport::waiting_for_range`] and goes on;
//! - any other failure rolls back too: the command stays queued, and the pass
//!   records it with its command id, its step and its cause in
//!   [`RelayPassReport::failed`] and goes on with the next command. Every later
//!   pass tries it again and records it again, so a command never waits
//!   unseen and never blocks the commands after it.
//!
//! A pass walks its queue once, oldest first (by `queued_at`, then
//! `command_id`): each read takes the commands after the last command the
//! pass read, among the commands queued at or before the database time of
//! its first read. So a pass reads each command at most once and ends: when
//! `RELAY_BATCH` commands are answered (the bound counts answers only, so
//! commands that stay queued never use it), at the end of the commands
//! queued when it began, or at the first transient stop.
//!
//! The held commands of one caller's transaction are applied in the order of
//! their calls, also with several relays. A pass passes over a transaction
//! while another relay holds its oldest queued command: that relay goes on
//! with the transaction after its commit. When it stops before the end of the
//! transaction, the rest waits for the next pass of any relay.
//!
//! A separate app database commits the command row on the horsies database
//! first and deletes the outbox row after. A failed delete leaves the outbox
//! row; the next pass finds the applied command and deletes the row without
//! applying it again.
//!
//! The transaction that applies an outbox row tries the relay lock of its app
//! database first, in the statement of its slot claim. A relay that does not
//! get it ends its pass over that app database at once: another relay applies
//! a row of the same outbox, oldest first, and the skipped relay waits for its
//! next wake. No relay waits for another relay's command row.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use tokio_postgres::Row;
use uuid::Uuid;

use super::run_ranges::{apply_in_open_ranges, CommandToApply, RunsWithoutRange};
use super::start_of_run::StartQueues;
use super::{
    delete_app_outbox_row, AppOutboxRow, InnerTxApplyResult, OutboxApplyOutcome, RelayError,
    RelayLockMeeting, RelayPassReport, CLAIM_OUTBOX_COMMAND_SLOT, COMPLETE_CALLER_COMMAND,
    LOCK_FIRST_QUEUED_CALLER_COMMAND, LOCK_NEXT_QUEUED_CALLER_COMMAND, READ_EXISTING_COMMAND_STATE,
};
use crate::broker::core_rows::{
    checkout_batch, checkout_reserved, column, execute_in, first_row, one_row, query_in, query_on,
    RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::outbox::{
    encode_refused_answer, AppOutbox, CallerCommandAnswerCode, OutboxError,
};
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::defaults::{LOCK_NS_APP_OUTBOX_RELAY, RELAY_BATCH};
use crate::core::history::partitions::call_ranges::{make_ranges_of_runs, RangesOfRuns};
use crate::core::value_codec::ValueCodec;
use crate::db::{
    BoundStatement, CorePool, DiscardReason, IsolationLevel, RollbackOutcome, Transaction,
    TypedStatement, WorkDeadline,
};

/// The order of a relay queue: a pass reads the commands by `queued_at`,
/// then by `command_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QueueKey {
    pub(crate) queued_at: DateTime<Utc>,
    pub(crate) command_id: Uuid,
}

/// How far a relay pass has read its queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PassCursor {
    /// The database time of the pass's first read: the pass reads no command
    /// queued after it.
    pub(crate) began_at: DateTime<Utc>,
    /// The key of the last command the pass read.
    pub(crate) last_read: QueueKey,
}

/// Where the next read of a relay pass starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PassPosition {
    /// The pass has read nothing: the next read takes the oldest commands.
    Start,
    /// The next read takes the commands after the cursor.
    After(PassCursor),
}

/// The cursor of a pass at `position` after it read `row`, a row of
/// `statement` with the columns `queued_at` and `command_id`, and `read_at`
/// when the pass is at its start. Pure.
///
/// Errors: a column that does not decode.
fn cursor_after(
    position: PassPosition,
    row: &Row,
    statement: &TypedStatement,
) -> Result<PassCursor, RowDecodeError> {
    let last_read = QueueKey {
        queued_at: column(row, statement, "queued_at")?,
        command_id: column(row, statement, "command_id")?,
    };
    let began_at = match position {
        PassPosition::Start => column(row, statement, "read_at")?,
        PassPosition::After(cursor) => cursor.began_at,
    };
    Ok(PassCursor {
        began_at,
        last_read,
    })
}

/// A relayed command whose step failed. The command stays queued.
#[derive(Debug)]
pub struct RelayFailure {
    /// The caller command id (for a separate app database, also the id of
    /// its outbox row).
    pub command_id: Uuid,
    /// The step that failed, and what it left.
    pub step: RelayFailedStep,
    pub cause: RelayError,
}

/// A relayed signal whose receiving run does not exist, while a queued command
/// can still make it. The signal stays queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitingSignal {
    /// The caller command id of the signal.
    pub command_id: Uuid,
    /// The receiving run, which the queued command makes.
    pub workflow_run_id: Uuid,
}

/// A relayed command with a run whose id no id range holds. The command stays
/// queued. The time of the run is ahead of the ranges (the clock of the caller
/// was ahead), or another worker makes the range now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallWithoutRange {
    /// The caller command id.
    pub command_id: Uuid,
    /// The retention class of the run.
    pub retention_class_id: i16,
    /// The first run of the command whose id no range holds.
    pub run_id: Uuid,
}

/// The step of a relayed command that failed, and what it left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayFailedStep {
    /// The apply transaction on the horsies database did not commit: the
    /// command stays queued (its held row in state 1, or its outbox row), and
    /// the next pass applies it again.
    Apply,
    /// The apply committed on the horsies database and the delete of the
    /// outbox row on the app database failed: the outbox row stays, and the
    /// next pass finds the applied command and deletes the row without
    /// applying it again.
    OutboxRowDelete,
}

impl RelayFailedStep {
    /// What the failed step left, for a log line. Pure.
    pub const fn what_is_left(self) -> &'static str {
        match self {
            Self::Apply => "the command stays queued and the next pass applies it again",
            Self::OutboxRowDelete => {
                "the command is applied; its outbox row stays and the next pass deletes it \
                 without applying it again"
            }
        }
    }
}

impl fmt::Display for RelayFailedStep {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Apply => "apply",
            Self::OutboxRowDelete => "outbox row delete",
        })
    }
}

impl RelayError {
    /// Whether the failure is one of the database layer that can clear when
    /// the relay tries again at once, so that the next command would meet it
    /// too. The relay's other failures concern their command only (an answer
    /// that does not encode, a refusal type, a codec that fails on a value).
    /// Pure.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Broker(error) | Self::Outbox(OutboxError::Broker(error)) => error.is_retryable(),
            Self::IdRange(error) => error.is_retryable(),
            Self::ValueCodec(_) | Self::RerunNotPrepared { .. } => false,
            Self::Outbox(
                OutboxError::Send(_)
                | OutboxError::Start(_)
                | OutboxError::HeldSignal(_)
                | OutboxError::Validation(_)
                | OutboxError::StatementBuild(_)
                | OutboxError::Installation(_)
                | OutboxError::InvalidCommandId { .. }
                | OutboxError::PayloadOverMaximum { .. }
                | OutboxError::AnswerDetailOverMaximum { .. }
                | OutboxError::SeparateDatabaseIsHorsiesDatabase { .. }
                | OutboxError::AppOutboxTableMissing
                | OutboxError::AppOutboxSchemaOld { .. }
                | OutboxError::CallOfAnotherDatabase { .. }
                | OutboxError::CallStorageMismatch { .. }
                | OutboxError::MalformedPayload { .. }
                | OutboxError::UnsupportedPayloadVersion { .. }
                | OutboxError::CorruptCommandRecord { .. },
            ) => false,
        }
    }
}

/// What the relay of one source uses besides its pools.
#[derive(Clone, Copy)]
struct RelayInputs<'a> {
    log: StatementLog,
    notice_pump: Option<&'a Arc<OpenPools>>,
    /// The app's value codec, for the values of held signals.
    codec: Option<&'a dyn ValueCodec>,
}

/// What one command of a pass came to.
enum CommandEnd {
    /// The command row committed in state 2 with this answer.
    Answered(CallerCommandAnswerCode),
    /// An outbox row whose command row was already in state 2: the outbox
    /// row was deleted; nothing was applied again.
    AlreadyApplied,
    /// The command stays queued with no failure.
    Deferred,
    /// The command is a signal that waits for the start of its run.
    WaitsForStart(WaitingSignal),
    /// The command has a run whose id no id range holds.
    WaitsForRange(CallWithoutRange),
    /// The command stays queued after a failure.
    Failed(RelayFailure),
    /// Another relay holds the relay lock of the outbox's app database: the
    /// outbox row `command_id` stays for it, and the pass ends.
    RelayLockHeld { command_id: Uuid },
}

/// Whether a pass goes on after a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PassStep {
    Continue,
    Stop,
}

impl RelayPassReport {
    /// Counts `end` and says whether the pass goes on: the one rule of the
    /// relay for every caller command kind.
    fn record(&mut self, end: CommandEnd) -> PassStep {
        match end {
            CommandEnd::Answered(CallerCommandAnswerCode::Applied) => self.applied += 1,
            CommandEnd::Answered(CallerCommandAnswerCode::KeyReplayed) => self.replayed += 1,
            CommandEnd::Answered(CallerCommandAnswerCode::Refused) => self.refused += 1,
            CommandEnd::AlreadyApplied => self.already_applied_cleaned += 1,
            CommandEnd::Deferred => {
                self.transient_deferred += 1;
                return PassStep::Stop;
            }
            CommandEnd::WaitsForStart(signal) => self.waiting_for_start.push(signal),
            CommandEnd::WaitsForRange(call) => self.waiting_for_range.push(call),
            CommandEnd::RelayLockHeld { command_id } => {
                self.relay_lock = RelayLockMeeting::HeldByAnotherRelay { command_id };
                return PassStep::Stop;
            }
            CommandEnd::Failed(failure) => match failure.cause.is_retryable() {
                true => {
                    self.transient_deferred += 1;
                    self.stopped_by_retryable_failure = Some(failure);
                    return PassStep::Stop;
                }
                false => self.failed.push(failure),
            },
        }
        PassStep::Continue
    }
}

// ---------------------------------------------------------------------------
// Same database: the held commands
// ---------------------------------------------------------------------------

/// Relays the queued held commands of the horsies database
/// (`horsies_caller_commands` with `applied_at IS NULL` and
/// `kind IN (1, 2, 3, 4, 5, 6, 7, 8)`), oldest first, one command per engine
/// transaction, until `batch_limit` (at most [`RELAY_BATCH`]) commands are
/// answered. A command that fails for good, and a signal that waits for its
/// start, are reported and passed over; the pass reads each command at most
/// once, only the commands queued when it began, and leaves a caller's
/// transaction that another relay works on to that relay (the module's walk).
/// `codec`: the app's value codec, for the values of held signals.
///
/// Errors: a failure before a command row is locked (the checkout, `BEGIN`,
/// the lock statement or the columns of the locked row); the pass ends there.
/// Each command that ended before it is committed or still queued; their
/// counts and failures are not in the error, and the next pass meets each
/// queued command again.
pub(crate) async fn relay_same_db_commands(
    horsies_pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    batch_limit: usize,
) -> Result<RelayPassReport, RelayError> {
    let inputs = RelayInputs {
        log,
        notice_pump,
        codec,
    };
    let answer_bound = batch_limit.min(RELAY_BATCH);
    let mut report = RelayPassReport::default();
    let mut position = PassPosition::Start;
    while report.total_processed() < answer_bound {
        let Some(read) = Box::pin(relay_next_held_command(horsies_pool, inputs, position)).await?
        else {
            break;
        };
        position = PassPosition::After(read.cursor);
        match report.record(read.end) {
            PassStep::Continue => {}
            PassStep::Stop => break,
        }
    }
    Ok(report)
}

/// One queued held command, locked in the relay's transaction, and the
/// cursor of the pass after it.
struct LockedCommand {
    cursor: PassCursor,
    kind: i16,
    payload: Option<Vec<u8>>,
}

/// One held command that a pass read: how it ended, and the cursor of the
/// pass after it.
struct HeldCommandRead {
    cursor: PassCursor,
    end: CommandEnd,
}

/// Locks the next queued held command of the pass at `position` and relays
/// it. `None`: the pass read every command queued when it began.
///
/// Errors: as [`relay_same_db_commands`]; nothing of the command was written.
async fn relay_next_held_command(
    pool: &CorePool,
    inputs: RelayInputs<'_>,
    position: PassPosition,
) -> Result<Option<HeldCommandRead>, RelayError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_reserved(pool, &LOCK_NEXT_QUEUED_CALLER_COMMAND, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let locked = match lock_next_held_command(&mut tx, inputs.log, position, deadline).await {
        Ok(locked) => locked,
        Err(error) => {
            end_without_commit(tx, deadline).await;
            return Err(error);
        }
    };
    let Some(command) = locked else {
        end_without_commit(tx, deadline).await;
        return Ok(None);
    };
    let command_id = command.cursor.last_read.command_id;
    let to_apply = CommandToApply {
        pool,
        log: inputs.log,
        codec: inputs.codec,
        start_queues: StartQueues::HeldCommands,
        command_id,
        kind: command.kind,
        payload: command.payload.as_deref(),
        deadline,
    };
    let applied = Box::pin(apply_in_open_ranges(&mut tx, &to_apply)).await;
    let finished = finish_command(tx, inputs, command_id, applied, deadline).await;
    Ok(Some(HeldCommandRead {
        cursor: command.cursor,
        end: held_command_end(command_id, finished),
    }))
}

/// Runs the lock statement of `position` and reads the locked row's columns.
async fn lock_next_held_command(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    position: PassPosition,
    deadline: WorkDeadline,
) -> Result<Option<LockedCommand>, RelayError> {
    let (statement, rows) = match position {
        PassPosition::Start => {
            let statement = &LOCK_FIRST_QUEUED_CALLER_COMMAND;
            let rows = query_in(tx, log, &statement.bind().finish(), deadline).await;
            (statement, rows)
        }
        PassPosition::After(cursor) => {
            let statement = &LOCK_NEXT_QUEUED_CALLER_COMMAND;
            let last = cursor.last_read;
            let bound = statement
                .bind()
                .value(&last.queued_at)
                .value(&last.command_id)
                .value(&cursor.began_at)
                .finish();
            (statement, query_in(tx, log, &bound, deadline).await)
        }
    };
    let Some(row) = first_row(rows.map_err(BrokerError::from)?) else {
        return Ok(None);
    };
    Ok(Some(LockedCommand {
        cursor: cursor_after(position, &row, statement).map_err(BrokerError::from)?,
        kind: column(&row, statement, "kind").map_err(BrokerError::from)?,
        payload: column(&row, statement, "payload").map_err(BrokerError::from)?,
    }))
}

/// The end of a held command from its finish. The call of a held command
/// checked the range of its runs, so its range is missing only while a worker
/// makes the partitions of its class. Pure.
fn held_command_end(command_id: Uuid, finished: Result<Finish, RelayError>) -> CommandEnd {
    match finished {
        Ok(Finish::Answered(code)) => CommandEnd::Answered(code),
        Ok(Finish::Deferred) => CommandEnd::Deferred,
        Ok(Finish::WaitsForStart { workflow_run_id }) => CommandEnd::WaitsForStart(WaitingSignal {
            command_id,
            workflow_run_id,
        }),
        Ok(Finish::NoRange(RunsWithoutRange { first_missing, .. })) => {
            CommandEnd::WaitsForRange(CallWithoutRange {
                command_id,
                retention_class_id: first_missing.retention_class_id,
                run_id: first_missing.run_id,
            })
        }
        Err(cause) => CommandEnd::Failed(RelayFailure {
            command_id,
            step: RelayFailedStep::Apply,
            cause,
        }),
    }
}

// ---------------------------------------------------------------------------
// Both sources: the end of one command's transaction
// ---------------------------------------------------------------------------

/// How the transaction of one command ended without a failure.
enum Finish {
    /// The command row committed in state 2 with this answer.
    Answered(CallerCommandAnswerCode),
    /// Nothing committed: the command stays queued (a key moved in every try).
    Deferred,
    /// Nothing committed: the command is a signal to a run that a queued
    /// command can still make.
    WaitsForStart { workflow_run_id: Uuid },
    /// Nothing committed: no id range holds the id of a run of the command.
    NoRange(RunsWithoutRange),
}

/// Commits the answer of the apply with the command row in state 2, or ends
/// the transaction without a commit. Pokes the notice pump after a commit
/// that owes route notices.
///
/// Errors: the apply's failure, or a failure of the row update or the
/// commit. Nothing committed, except after a commit failure whose outcome is
/// unknown: then the next pass finds the command applied or still queued.
async fn finish_command(
    tx: Transaction<'_>,
    inputs: RelayInputs<'_>,
    command_id: Uuid,
    applied: Result<InnerTxApplyResult, RelayError>,
    deadline: WorkDeadline,
) -> Result<Finish, RelayError> {
    let answer = AnsweredCommand {
        command_id,
        log: inputs.log,
        deadline,
    };
    match applied {
        Ok(InnerTxApplyResult::Applied {
            answer_code,
            answer_detail,
            poke_notices,
        }) => {
            answer.commit(tx, answer_code, &answer_detail).await?;
            match (poke_notices, inputs.notice_pump) {
                (true, Some(open_pools)) => NoticePump::poke(open_pools),
                (true, None) | (false, Some(_) | None) => {}
            }
            Ok(Finish::Answered(answer_code))
        }
        Ok(InnerTxApplyResult::Refused {
            answer_code,
            answer_detail,
        }) => {
            answer.commit(tx, answer_code, &answer_detail).await?;
            Ok(Finish::Answered(answer_code))
        }
        // The range did not open again: its refusal is the answer.
        Ok(InnerTxApplyResult::RangeClosed { runs: _, refusal }) => {
            let (answer_code, answer_detail) = match encode_refused_answer(&refusal) {
                Ok(encoded) => encoded,
                Err(error) => {
                    end_without_commit(tx, deadline).await;
                    return Err(error.into());
                }
            };
            answer.commit(tx, answer_code, &answer_detail).await?;
            Ok(Finish::Answered(answer_code))
        }
        Ok(InnerTxApplyResult::NoRange(missing)) => {
            end_without_commit(tx, deadline).await;
            Ok(Finish::NoRange(missing))
        }
        Ok(InnerTxApplyResult::Transient) => {
            end_without_commit(tx, deadline).await;
            Ok(Finish::Deferred)
        }
        Ok(InnerTxApplyResult::WaitsForStart { workflow_run_id }) => {
            end_without_commit(tx, deadline).await;
            Ok(Finish::WaitsForStart { workflow_run_id })
        }
        Err(error) => {
            end_without_commit(tx, deadline).await;
            Err(error)
        }
    }
}

/// The command row of an answered command and the unit it commits in.
struct AnsweredCommand {
    command_id: Uuid,
    log: StatementLog,
    deadline: WorkDeadline,
}

impl AnsweredCommand {
    /// Moves the command row to state 2 with its answer and commits.
    ///
    /// Errors: the update or the commit failed; see [`finish_command`].
    async fn commit(
        &self,
        mut tx: Transaction<'_>,
        answer_code: CallerCommandAnswerCode,
        answer_detail: &[u8],
    ) -> Result<(), RelayError> {
        let code = answer_code.to_db_code();
        let completed = execute_in(
            &mut tx,
            self.log,
            &COMPLETE_CALLER_COMMAND
                .bind()
                .value(&self.command_id)
                .value(&code)
                .value(&answer_detail)
                .finish(),
            self.deadline,
        )
        .await;
        if let Err(failure) = completed {
            end_without_commit(tx, self.deadline).await;
            return Err(BrokerError::from(failure).into());
        }
        tx.commit(self.deadline).await.map_err(BrokerError::from)?;
        Ok(())
    }
}

/// Ends `tx` without a commit. Nothing of it committed in any outcome: the
/// server rolled it back, or the connection was discarded (by an earlier
/// failure of the transaction, or by a failed `ROLLBACK`) and the server
/// rolls it back when the socket closes. Each command has its own checkout,
/// so a discarded connection ends with this command.
async fn end_without_commit(tx: Transaction<'_>, deadline: WorkDeadline) {
    match tx.rollback(deadline).await {
        RollbackOutcome::RolledBack
        | RollbackOutcome::ConnectionDiscarded(
            DiscardReason::EarlierFailure | DiscardReason::RollbackFailed(_),
        ) => {}
    }
}

// ---------------------------------------------------------------------------
// Separate app database: the outbox rows
// ---------------------------------------------------------------------------

/// Relays the rows of `outbox` on a separate app database (through
/// `app_pool`), oldest first, until `batch_limit` (at most [`RELAY_BATCH`])
/// commands are answered: each command commits on the horsies database
/// before its outbox row is deleted. A row that fails for good, and a signal
/// that waits for its start, are reported and passed over; the pass reads the
/// outbox in pages of [`RELAY_BATCH`] rows, each row at most once, only the
/// rows queued when it began (the module's walk).
///
/// Errors: a page read failed. Every row not answered stays in the outbox;
/// the counts and failures of the rows before the failed read are not in
/// the error, and the next pass meets each queued row again.
pub(crate) async fn relay_app_outbox(
    horsies_pool: &CorePool,
    app_pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    batch_limit: usize,
) -> Result<RelayPassReport, RelayError> {
    let inputs = RelayInputs {
        log,
        notice_pump,
        codec,
    };
    let page_relay = OutboxPageRelay {
        horsies_pool,
        app_pool,
        outbox,
        inputs,
        answer_bound: batch_limit.min(RELAY_BATCH),
    };
    let mut report = RelayPassReport::default();
    let mut position = PassPosition::Start;
    while report.total_processed() < page_relay.answer_bound {
        let page = fetch_app_outbox_page(app_pool, outbox, log, position, RELAY_BATCH).await?;
        let OutboxPage::Rows { rows, cursor } = page else {
            break;
        };
        let more_after_page = rows.len() >= RELAY_BATCH;
        match (
            Box::pin(page_relay.relay(&rows, &mut report)).await,
            more_after_page,
        ) {
            (PassStep::Continue, true) => position = PassPosition::After(cursor),
            (PassStep::Continue, false) | (PassStep::Stop, _) => break,
        }
    }
    Ok(report)
}

/// What the relay of one outbox page uses.
struct OutboxPageRelay<'a> {
    horsies_pool: &'a CorePool,
    app_pool: &'a CorePool,
    outbox: &'a AppOutbox,
    inputs: RelayInputs<'a>,
    /// The answers that end the pass.
    answer_bound: usize,
}

impl OutboxPageRelay<'_> {
    /// Relays `rows` in order into `report`. `Stop`: the pass ends (an answer
    /// reached the bound, or a command stopped the pass).
    async fn relay(&self, rows: &[AppOutboxRow], report: &mut RelayPassReport) -> PassStep {
        for row in rows {
            if report.total_processed() >= self.answer_bound {
                return PassStep::Stop;
            }
            let source = (self.app_pool, self.outbox);
            let end = Box::pin(relay_outbox_row(
                self.horsies_pool,
                source,
                self.inputs,
                row,
            ))
            .await;
            match report.record(end) {
                PassStep::Continue => {}
                PassStep::Stop => return PassStep::Stop,
            }
        }
        PassStep::Continue
    }
}

/// One page of the outbox of a separate app database, oldest first.
#[derive(Debug)]
pub(crate) enum OutboxPage {
    /// No row after the position: the pass read every row queued when it
    /// began.
    Empty,
    /// The rows after the position, and the cursor after the last of them.
    Rows {
        rows: Vec<AppOutboxRow>,
        cursor: PassCursor,
    },
}

#[cfg(test)]
impl OutboxPage {
    /// The rows of the page; none when it is empty.
    pub(crate) fn into_rows(self) -> Vec<AppOutboxRow> {
        match self {
            Self::Empty => Vec::new(),
            Self::Rows { rows, .. } => rows,
        }
    }
}

/// Reads the page of `outbox` at `position`: at most `limit` (at most
/// [`RELAY_BATCH`]) rows of caller command kinds 1 to 8, oldest first. Reads
/// only.
///
/// Errors: the checkout, the statement, or a column of a row failed.
pub(crate) async fn fetch_app_outbox_page(
    app_pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
    position: PassPosition,
    limit: usize,
) -> Result<OutboxPage, RelayError> {
    let limit = i64::try_from(limit.min(RELAY_BATCH)).unwrap_or(RELAY_BATCH as i64);
    let statements = outbox.statements();
    let deadline = app_pool.worker_parent_work_deadline();
    let (statement, rows) = match position {
        PassPosition::Start => {
            let statement = &statements.fetch_first_page;
            let bound = statement.bind().value(&limit).finish();
            (
                statement,
                query_page(app_pool, log, &bound, deadline).await?,
            )
        }
        PassPosition::After(cursor) => {
            let statement = &statements.fetch_page_after;
            let last = cursor.last_read;
            let bound = statement
                .bind()
                .value(&limit)
                .value(&last.queued_at)
                .value(&last.command_id)
                .value(&cursor.began_at)
                .finish();
            (
                statement,
                query_page(app_pool, log, &bound, deadline).await?,
            )
        }
    };
    decode_outbox_page(&rows, statement, position)
        .map_err(|decode| BrokerError::from(decode).into())
}

/// Runs one page read on a checkout of `pool`.
async fn query_page(
    pool: &CorePool,
    log: StatementLog,
    bound: &BoundStatement<'_>,
    deadline: WorkDeadline,
) -> Result<Vec<Row>, RelayError> {
    let mut conn = checkout_batch(pool, bound.statement(), deadline).await?;
    let rows = query_on(&mut conn, log, bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(rows)
}

/// The page of `rows` (rows of `statement`) read at `position`. Pure.
///
/// Errors: a column that does not decode.
fn decode_outbox_page(
    rows: &[Row],
    statement: &TypedStatement,
    position: PassPosition,
) -> Result<OutboxPage, RowDecodeError> {
    let Some(last) = rows.last() else {
        return Ok(OutboxPage::Empty);
    };
    let cursor = cursor_after(position, last, statement)?;
    let rows = rows
        .iter()
        .map(|row| {
            Ok(AppOutboxRow {
                command_id: column(row, statement, "command_id")?,
                queued_at: column(row, statement, "queued_at")?,
                kind: column(row, statement, "kind")?,
                payload: column(row, statement, "payload")?,
            })
        })
        .collect::<Result<Vec<AppOutboxRow>, RowDecodeError>>()?;
    Ok(OutboxPage::Rows { rows, cursor })
}

/// Applies one outbox row on the horsies database, then deletes it on the
/// app database when the horsies database holds its command in state 2.
async fn relay_outbox_row(
    horsies_pool: &CorePool,
    source: (&CorePool, &AppOutbox),
    inputs: RelayInputs<'_>,
    row: &AppOutboxRow,
) -> CommandEnd {
    let (app_pool, outbox) = source;
    let failed = |step: RelayFailedStep, cause: RelayError| {
        CommandEnd::Failed(RelayFailure {
            command_id: row.command_id,
            step,
            cause,
        })
    };
    let applied = apply_outbox_row_to_horsies(
        horsies_pool,
        source,
        inputs.log,
        inputs.notice_pump,
        inputs.codec,
        row,
    )
    .await;
    let end = match applied {
        Ok(OutboxApplyOutcome::Applied) => CommandEnd::Answered(CallerCommandAnswerCode::Applied),
        Ok(OutboxApplyOutcome::KeyReplayed) => {
            CommandEnd::Answered(CallerCommandAnswerCode::KeyReplayed)
        }
        Ok(OutboxApplyOutcome::Refused) => CommandEnd::Answered(CallerCommandAnswerCode::Refused),
        Ok(OutboxApplyOutcome::AlreadyApplied) => CommandEnd::AlreadyApplied,
        Ok(OutboxApplyOutcome::TransientDeferred) => return CommandEnd::Deferred,
        Ok(OutboxApplyOutcome::WaitsForStart { workflow_run_id }) => {
            return CommandEnd::WaitsForStart(WaitingSignal {
                command_id: row.command_id,
                workflow_run_id,
            })
        }
        Ok(OutboxApplyOutcome::WaitsForRange {
            retention_class_id,
            run_id,
        }) => {
            return CommandEnd::WaitsForRange(CallWithoutRange {
                command_id: row.command_id,
                retention_class_id,
                run_id,
            })
        }
        Ok(OutboxApplyOutcome::RelayLockHeldByAnotherRelay) => {
            return CommandEnd::RelayLockHeld {
                command_id: row.command_id,
            }
        }
        Err(cause) => return failed(RelayFailedStep::Apply, cause),
    };
    match delete_app_outbox_row(app_pool, outbox, inputs.log, row.command_id).await {
        // `false`: another relay deleted the row first.
        Ok(_deleted_by_this_call) => end,
        Err(cause) => failed(RelayFailedStep::OutboxRowDelete, cause),
    }
}

/// Whether the command slot of an outbox row was free.
enum SlotClaim {
    /// This transaction holds the relay lock and inserted the placeholder
    /// command row: apply.
    Claimed,
    /// This transaction holds the relay lock; a command row with this id
    /// exists.
    Taken(ExistingCommand),
    /// Another relay holds the relay lock of the app database: nothing was
    /// inserted.
    RelayLockHeld,
}

/// The answer of the slot claim statement before the read of an existing
/// command row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimAnswer {
    Claimed,
    /// The lock is held by this transaction and the insert met a row.
    SlotTaken,
    RelayLockHeld,
}

/// The claim answer of the statement's two columns. Pure.
///
/// Errors: an inserted placeholder without the relay lock, which the
/// statement's `WHERE relay_lock.held` excludes.
fn claim_answer_of(relay_lock_held: bool, slot_claimed: bool) -> Result<ClaimAnswer, BrokerError> {
    match (relay_lock_held, slot_claimed) {
        (true, true) => Ok(ClaimAnswer::Claimed),
        (true, false) => Ok(ClaimAnswer::SlotTaken),
        (false, false) => Ok(ClaimAnswer::RelayLockHeld),
        (false, true) => Err(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: CLAIM_OUTBOX_COMMAND_SLOT.name(),
            reason: "the slot was claimed without the relay lock".to_owned(),
        })),
    }
}

/// The committed command row that holds the id of an outbox row.
enum ExistingCommand {
    /// State 2: an earlier relay applied the command; delete the outbox row.
    Applied,
    /// State 1: a held command of the horsies database with the same id.
    Queued,
    /// The row was swept between the insert and the read.
    Absent,
}

/// What one transaction for an outbox row gave.
enum OutboxRowTry {
    Ended(OutboxApplyOutcome),
    /// Nothing committed: no id range holds the id of a run of the row.
    NoRange(RunsWithoutRange),
}

/// The outcome of an outbox row that still has no range for `missing`. Pure.
const fn waits_for_range(missing: &RunsWithoutRange) -> OutboxApplyOutcome {
    OutboxApplyOutcome::WaitsForRange {
        retention_class_id: missing.first_missing.retention_class_id,
        run_id: missing.first_missing.run_id,
    }
}

/// Applies one separate app-DB [`AppOutboxRow`] to the horsies database in a
/// single engine transaction, committing `horsies_caller_commands`
/// (`state = 2`) BEFORE the caller deletes the app-DB outbox row.
///
/// The transaction of an outbox caller reads no id range, so a row can name a
/// time for which no range was made. When no range holds the id of a run of the
/// row, the transaction ends without a commit; then the missing ranges whose
/// time began are made, each part committed on its own, and a second
/// transaction applies the row. A row that still has no range gives
/// [`OutboxApplyOutcome::WaitsForRange`].
///
/// If `horsies_caller_commands` already holds a committed `state = 2` record
/// for `row.command_id` (crash replay after the horsies commit and before
/// the app-DB delete, or another worker that applied the row), nothing is
/// applied again and [`OutboxApplyOutcome::AlreadyApplied`] is returned.
///
/// The transaction first tries the relay lock of the app database of the
/// outbox (in the slot claim's statement); when another relay holds it,
/// nothing is written, the transaction ends at once, and
/// [`OutboxApplyOutcome::RelayLockHeldByAnotherRelay`] is returned.
///
/// A signal whose run does not exist reads the outbox (through `app_pool`)
/// for a queued command that makes the run; with one, nothing is written, and
/// [`OutboxApplyOutcome::WaitsForStart`] is returned.
///
/// Errors: every failure, retryable or not; the relay pass applies its one
/// rule. Nothing of the command committed, except after a commit failure whose
/// outcome is unknown: then the next pass finds the command applied
/// ([`OutboxApplyOutcome::AlreadyApplied`]) or applies it.
pub(crate) async fn apply_outbox_row_to_horsies(
    horsies_pool: &CorePool,
    source: (&CorePool, &AppOutbox),
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    row: &AppOutboxRow,
) -> Result<OutboxApplyOutcome, RelayError> {
    let inputs = RelayInputs {
        log,
        notice_pump,
        codec,
    };
    let first = Box::pin(try_outbox_row(horsies_pool, source, inputs, row)).await?;
    let missing = match first {
        OutboxRowTry::Ended(outcome) => return Ok(outcome),
        OutboxRowTry::NoRange(missing) => missing,
    };
    // The first transaction ended and gave its connection back.
    let made = Box::pin(make_ranges_of_runs(horsies_pool, log, &missing.runs))
        .await
        .map_err(RelayError::IdRange)?;
    match made {
        RangesOfRuns::NoneBegan => return Ok(waits_for_range(&missing)),
        RangesOfRuns::Made => {}
    }
    match Box::pin(try_outbox_row(horsies_pool, source, inputs, row)).await? {
        OutboxRowTry::Ended(outcome) => Ok(outcome),
        OutboxRowTry::NoRange(still_missing) => Ok(waits_for_range(&still_missing)),
    }
}

/// One transaction of [`apply_outbox_row_to_horsies`].
///
/// Errors: as [`apply_outbox_row_to_horsies`].
async fn try_outbox_row(
    horsies_pool: &CorePool,
    (app_pool, outbox): (&CorePool, &AppOutbox),
    inputs: RelayInputs<'_>,
    row: &AppOutboxRow,
) -> Result<OutboxRowTry, RelayError> {
    let log = inputs.log;
    let deadline = horsies_pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(horsies_pool, &CLAIM_OUTBOX_COMMAND_SLOT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    // The tried relay lock, then the command row: the first locks of the
    // transaction.
    let claim = match claim_command_slot(&mut tx, log, outbox.database(), row, deadline).await {
        Ok(claim) => claim,
        Err(error) => {
            end_without_commit(tx, deadline).await;
            return Err(error);
        }
    };
    let not_claimed = match claim {
        SlotClaim::Claimed => None,
        SlotClaim::Taken(ExistingCommand::Applied) => Some(OutboxApplyOutcome::AlreadyApplied),
        SlotClaim::Taken(ExistingCommand::Queued | ExistingCommand::Absent) => {
            Some(OutboxApplyOutcome::TransientDeferred)
        }
        SlotClaim::RelayLockHeld => Some(OutboxApplyOutcome::RelayLockHeldByAnotherRelay),
    };
    if let Some(outcome) = not_claimed {
        end_without_commit(tx, deadline).await;
        return Ok(OutboxRowTry::Ended(outcome));
    }
    let to_apply = CommandToApply {
        pool: horsies_pool,
        log,
        codec: inputs.codec,
        start_queues: StartQueues::HeldCommandsAndOutbox { app_pool, outbox },
        command_id: row.command_id,
        kind: row.kind,
        payload: Some(row.payload.as_slice()),
        deadline,
    };
    let applied = Box::pin(apply_in_open_ranges(&mut tx, &to_apply)).await;
    let finished = finish_command(tx, inputs, row.command_id, applied, deadline).await?;
    Ok(outbox_row_try(finished))
}

/// What the finish of an outbox row's transaction is for the row. Pure.
fn outbox_row_try(finished: Finish) -> OutboxRowTry {
    OutboxRowTry::Ended(match finished {
        Finish::Answered(CallerCommandAnswerCode::Applied) => OutboxApplyOutcome::Applied,
        Finish::Answered(CallerCommandAnswerCode::KeyReplayed) => OutboxApplyOutcome::KeyReplayed,
        Finish::Answered(CallerCommandAnswerCode::Refused) => OutboxApplyOutcome::Refused,
        Finish::Deferred => OutboxApplyOutcome::TransientDeferred,
        Finish::WaitsForStart { workflow_run_id } => {
            OutboxApplyOutcome::WaitsForStart { workflow_run_id }
        }
        Finish::NoRange(missing) => return OutboxRowTry::NoRange(missing),
    })
}

/// Tries the relay lock of `database`, then inserts the placeholder command
/// row of `row` (its primary key is the transaction's first row lock), or
/// reads the committed row that holds its id.
async fn claim_command_slot(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    database: &AppDatabaseName,
    row: &AppOutboxRow,
    deadline: WorkDeadline,
) -> Result<SlotClaim, RelayError> {
    let database_name = database.as_str();
    let claim = CLAIM_OUTBOX_COMMAND_SLOT
        .bind()
        .value(&row.command_id)
        .value(&row.kind)
        .value(&LOCK_NS_APP_OUTBOX_RELAY)
        .value(&database_name)
        .finish();
    let rows = query_in(tx, log, &claim, deadline)
        .await
        .map_err(BrokerError::from)?;
    let answer = one_row(rows, &CLAIM_OUTBOX_COMMAND_SLOT).map_err(BrokerError::from)?;
    let held: bool = column(&answer, &CLAIM_OUTBOX_COMMAND_SLOT, "relay_lock_held")
        .map_err(BrokerError::from)?;
    let claimed: bool =
        column(&answer, &CLAIM_OUTBOX_COMMAND_SLOT, "slot_claimed").map_err(BrokerError::from)?;
    match claim_answer_of(held, claimed)? {
        ClaimAnswer::Claimed => return Ok(SlotClaim::Claimed),
        ClaimAnswer::RelayLockHeld => return Ok(SlotClaim::RelayLockHeld),
        ClaimAnswer::SlotTaken => {}
    }
    let read = READ_EXISTING_COMMAND_STATE
        .bind()
        .value(&row.command_id)
        .finish();
    let rows = query_in(tx, log, &read, deadline)
        .await
        .map_err(BrokerError::from)?;
    let existing = match first_row(rows) {
        None => ExistingCommand::Absent,
        Some(state_row) => {
            let state: i16 = column(&state_row, &READ_EXISTING_COMMAND_STATE, "state")
                .map_err(BrokerError::from)?;
            existing_command_of(state)?
        }
    };
    Ok(SlotClaim::Taken(existing))
}

/// The state code of a command row, read at the boundary. Pure.
///
/// Errors: a code outside the table's CHECK (1 queued, 2 applied).
fn existing_command_of(state: i16) -> Result<ExistingCommand, BrokerError> {
    match state {
        1 => Ok(ExistingCommand::Queued),
        2 => Ok(ExistingCommand::Applied),
        other => Err(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: READ_EXISTING_COMMAND_STATE.name(),
            reason: format!("caller command state {other} is neither 1 (queued) nor 2 (applied)"),
        })),
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    fn failure(cause: RelayError) -> CommandEnd {
        CommandEnd::Failed(RelayFailure {
            command_id: Uuid::from_u128(7),
            step: RelayFailedStep::Apply,
            cause,
        })
    }

    #[test]
    fn a_failure_that_retrying_does_not_clear_is_reported_and_the_pass_goes_on() {
        let mut report = RelayPassReport::default();
        let cause = RelayError::Outbox(OutboxError::AppOutboxTableMissing);
        assert_eq!(report.record(failure(cause)), PassStep::Continue);
        let failed: Vec<Uuid> = report.failed.iter().map(|f| f.command_id).collect();
        assert_eq!(failed, vec![Uuid::from_u128(7)]);
        assert_eq!(report.transient_deferred, 0);
        assert!(report.stopped_by_retryable_failure.is_none());
    }

    #[test]
    fn a_retryable_failure_stops_the_pass_and_is_kept_as_its_stop() {
        let mut report = RelayPassReport::default();
        let cause = RelayError::Broker(BrokerError::ConnectionFailed("lost".to_owned()));
        assert_eq!(report.record(failure(cause)), PassStep::Stop);
        assert!(report.failed.is_empty());
        assert_eq!(report.transient_deferred, 1);
        assert!(report.stopped_by_retryable_failure.is_some());
    }

    #[test]
    fn a_deferred_command_stops_the_pass_without_a_failure() {
        let mut report = RelayPassReport::default();
        assert_eq!(report.record(CommandEnd::Deferred), PassStep::Stop);
        assert_eq!(report.transient_deferred, 1);
        assert!(report.failed.is_empty() && report.stopped_by_retryable_failure.is_none());
    }

    #[test]
    fn a_command_without_an_id_range_is_reported_and_the_pass_goes_on() {
        let mut report = RelayPassReport::default();
        let call = CallWithoutRange {
            command_id: Uuid::from_u128(7),
            retention_class_id: 3,
            run_id: Uuid::from_u128(7),
        };
        assert_eq!(
            report.record(CommandEnd::WaitsForRange(call)),
            PassStep::Continue
        );
        assert_eq!(report.waiting_for_range, vec![call]);
        assert_eq!(report.transient_deferred, 0);
        assert!(!report.asks_for_another_pass());
    }

    #[test]
    fn each_answer_is_counted_under_its_own_name_and_the_pass_goes_on() {
        let mut report = RelayPassReport::default();
        for end in [
            CommandEnd::Answered(CallerCommandAnswerCode::Applied),
            CommandEnd::Answered(CallerCommandAnswerCode::KeyReplayed),
            CommandEnd::Answered(CallerCommandAnswerCode::Refused),
            CommandEnd::AlreadyApplied,
        ] {
            assert_eq!(report.record(end), PassStep::Continue);
        }
        let counts = (
            report.applied,
            report.replayed,
            report.refused,
            report.already_applied_cleaned,
        );
        assert_eq!(counts, (1, 1, 1, 1));
    }

    #[test]
    fn a_relay_lock_held_by_another_relay_ends_the_pass_and_names_its_row() {
        let mut report = RelayPassReport::default();
        assert_eq!(report.relay_lock, RelayLockMeeting::NotMet);
        let command_id = Uuid::from_u128(9);
        assert_eq!(
            report.record(CommandEnd::RelayLockHeld { command_id }),
            PassStep::Stop
        );
        assert_eq!(
            report.relay_lock,
            RelayLockMeeting::HeldByAnotherRelay { command_id }
        );
        assert_eq!(report.total_processed(), 0);
        assert_eq!(report.transient_deferred, 0);
        assert!(report.failed.is_empty() && report.stopped_by_retryable_failure.is_none());
    }

    #[test]
    fn the_slot_claim_reads_its_answer_from_the_lock_and_the_insert() {
        assert!(matches!(
            claim_answer_of(true, true),
            Ok(ClaimAnswer::Claimed)
        ));
        assert!(matches!(
            claim_answer_of(true, false),
            Ok(ClaimAnswer::SlotTaken)
        ));
        assert!(matches!(
            claim_answer_of(false, false),
            Ok(ClaimAnswer::RelayLockHeld)
        ));
        assert!(matches!(
            claim_answer_of(false, true),
            Err(BrokerError::RowDecode(RowDecodeError::Shape { .. }))
        ));
    }

    #[test]
    fn a_command_state_outside_the_check_is_a_decode_failure() {
        assert!(matches!(
            existing_command_of(2),
            Ok(ExistingCommand::Applied)
        ));
        assert!(matches!(
            existing_command_of(1),
            Ok(ExistingCommand::Queued)
        ));
        assert!(matches!(
            existing_command_of(3),
            Err(BrokerError::RowDecode(RowDecodeError::Shape { .. }))
        ));
    }
}
