//! The relay pass over one source of caller commands, and the one rule for
//! the end of each command of every kind (1 to 8).
//!
//! Each command runs in its own engine transaction, on its own checkout, with
//! the deadline of one unit of the worker parent, and waits at most
//! [`RELAY_LOCK_WAIT`] for one lock. An answer (applied, key replayed, refused
//! at apply) commits the command row in state 2 in that transaction. Every
//! other end rolls back, the command stays queued, and the pass reports it:
//! - a key that moved in every try;
//! - a signal whose receiving run does not exist, while a queued command can
//!   still make that run ([`RelayPassReport::waiting_for_start`]);
//! - a command with a run whose id no id range holds. For an outbox row the
//!   pass first makes the range, when its time began, and applies the row once
//!   more ([`RelayPassReport::waiting_for_range`]);
//! - a command that ran out of its own time: the deadline of its transaction
//!   passed, or another session held a lock for too long
//!   ([`RelayPassReport::ran_out_of_time`]);
//! - any other failure of that command ([`RelayPassReport::failed`]).
//!
//! After each of these the pass goes on behind the caller's transaction of the
//! command, whose later calls wait for it (the `walk` module). A failure that
//! the next command would meet too (a lost connection, an exhausted server
//! resource) ends the pass
//! ([`RelayPassReport::stopped_by_retryable_failure`]). The next pass goes on
//! behind that command as well, so no command keeps the others from the relay,
//! whatever its failure. Each walk tries and reports each queued command again,
//! so a command never waits unseen.
//!
//! Neighbouring task sends of an outbox page are applied as a group in one
//! transaction (the `send_group` module). A group that does not commit leaves its
//! commands to the rule above, one by one.
//!
//! A pass tries at most [`RELAY_BATCH`] commands, and it reads the stop of its
//! relay before each command or group. So the stop waits for one transaction at
//! most.
//!
//! The held commands of one caller's transaction are applied in the order of
//! their calls, also with several relays. A pass passes over a transaction
//! while another relay holds its oldest queued command: that relay goes on
//! with the transaction after its commit. When it stops before the end of the
//! transaction, the rest waits for the next walk of any relay.
//!
//! A separate app database commits the command row on the Perennial database
//! first and deletes the outbox row after. A failed delete leaves the outbox
//! row; the next walk finds the applied command and deletes the row without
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
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use tokio_postgres::error::SqlState;
use tokio_postgres::Row;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::refused_call::{refused_call_event, REFUSE_CALLER_COMMAND};
use super::run_ranges::{apply_in_open_ranges, CommandToApply, RunsWithoutRange};
use super::send_group::{GroupAnswer, GroupEnd, SendGroup};
use super::start_of_run::StartQueues;
use super::walk::{PassCursor, PassPosition, QueueKey, RelayWalk, TriedCommand, WalkPassEnd};
use super::{
    delete_app_outbox_row, delete_app_outbox_rows, AppOutboxRow, InnerTxApplyResult,
    OutboxApplyOutcome, RefusedCall, RelayError, RelayLockMeeting, RelayPassReport,
    CLAIM_OUTBOX_COMMAND_SLOT, COMPLETE_CALLER_COMMAND, LOCK_FIRST_QUEUED_CALLER_COMMAND,
    LOCK_NEXT_QUEUED_CALLER_COMMAND, READ_EXISTING_COMMAND_STATE,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    BoundStatement, CorePool, DiscardReason, IsolationLevel, RollbackOutcome, StatementFailure,
    Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::{LOCK_NS_APP_OUTBOX_RELAY, RELAY_BATCH};
use perennial_core_model::core::length::postgres_millis_setting;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_store::broker::core_rows::{
    checkout_batch, checkout_reserved, column, execute_in, first_row, one_row, query_in, read_on,
    StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::installation::InstallationId;
use perennial_core_store::broker::outbox::{
    encode_refused_answer, take_outbox, AppOutbox, CallRefusedAtApply, CallerCommandAnswerCode,
    CallerCommandKind, OutboxError, OutboxOwner,
};
use perennial_core_store::broker::owed_notices::NoticePump;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::feed::held_call_refused::{notice_of, verb_of};
use perennial_core_store::history::errors::HistoryError;
use perennial_core_store::history::partitions::call_ranges::{make_ranges_of_runs, RangesOfRuns};

/// The longest wait for one lock (`lock_timeout`) in the transaction that
/// applies a relayed command: the lock of a workflow run whose database step is
/// open, a limit key, a key row. Engine tuning: a longer wait holds up the
/// commands of the other callers behind one locked run, and with a shorter one
/// a command waits more often for the next wake of the relay. A command that
/// meets the bound stays queued and a later walk applies it, so no value loses
/// a call or applies it twice.
pub(super) const RELAY_LOCK_WAIT: Duration = Duration::from_secs(2);

/// The cursor of a walk at `position` after it read `row`, a row of
/// `statement` with the columns `queued_at` and `command_id`, and `read_at`
/// when the walk is at its start. Pure.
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

/// A command whose payload has a version that is newer than this build: a newer
/// client wrote it. The command stays queued for a worker that knows the version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallOfNewerVersion {
    /// The caller command id.
    pub command_id: Uuid,
    pub payload_version: u8,
}

/// The step of a relayed command that failed, and what it left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayFailedStep {
    /// The apply transaction on the Perennial database did not commit: the
    /// command stays queued (its held row in state 1, or its outbox row) with
    /// the later calls of its caller's transaction, and the next walk applies
    /// them.
    Apply,
    /// The apply committed on the Perennial database and the delete of the
    /// outbox row on the app database failed: the outbox row stays, and the
    /// next walk finds the applied command and deletes the row without
    /// applying it again.
    OutboxRowDelete,
}

impl RelayFailedStep {
    /// What the failed step left, for a log line. Pure.
    pub const fn what_is_left(self) -> &'static str {
        match self {
            Self::Apply => {
                "the command and the later calls of its transaction stay queued, and a later \
                 pass applies them"
            }
            Self::OutboxRowDelete => {
                "the command is applied; its outbox row stays, and a later pass deletes it \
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
    /// Whether the command ran out of its own time: a statement waited in the
    /// server until the deadline of its transaction or for a lock that another
    /// session holds, the statements before it had used up the time, or the
    /// server cancelled it (`57014`: a `statement_timeout` of the role, an
    /// operator). The server works, so the next command does not meet this
    /// failure. Pure.
    pub fn ran_out_of_time(&self) -> bool {
        match self {
            Self::Broker(BrokerError::Statement(failure))
            | Self::Outbox(OutboxError::Broker(BrokerError::Statement(failure)))
            | Self::IdRange(HistoryError::Statement(failure)) => {
                failure.waited_in_the_server()
                    || failure.deadline_had_passed()
                    || was_cancelled(failure)
            }
            Self::Broker(_)
            | Self::Outbox(_)
            | Self::IdRange(_)
            | Self::ValueCodec(_)
            | Self::RerunNotPrepared { .. } => false,
        }
    }

    /// Whether the failure is one of the database layer that can clear when
    /// the relay tries again. When the command did not run out of its own time
    /// ([`Self::ran_out_of_time`]), the next command would meet the failure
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
                | OutboxError::SeparateDatabaseIsEngineDatabase { .. }
                | OutboxError::AppOutboxTableMissing
                | OutboxError::AppOutboxSchemaOld { .. }
                | OutboxError::OutboxOfAnotherInstallation { .. }
                | OutboxError::CallOfAnotherDatabase { .. }
                | OutboxError::CallStorageMismatch { .. }
                | OutboxError::MalformedPayload { .. }
                | OutboxError::UnsupportedPayloadVersion { .. }
                | OutboxError::CorruptCommandRecord { .. },
            ) => false,
        }
    }
}

/// Whether the server cancelled the statement. Pure.
fn was_cancelled(failure: &StatementFailure) -> bool {
    match failure {
        StatementFailure::StatementRefused { cause, .. } => {
            *cause.server_error().code() == SqlState::QUERY_CANCELED
        }
        StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => false,
    }
}

/// What the relay of one source uses besides its pools.
#[derive(Clone, Copy)]
pub(crate) struct RelayInputs<'a> {
    pub log: StatementLog,
    /// Sends the notices that the applied commands owe. With none another drain
    /// sends them.
    pub notice_pump: Option<&'a Arc<OpenPools>>,
    /// The app's value codec, for the values of held signals.
    pub codec: Option<&'a dyn ValueCodec>,
}

/// What bounds one pass of a relay.
#[derive(Clone, Copy)]
pub(crate) struct PassLimits<'a> {
    /// The stop of the relay. The pass reads it before each command and ends
    /// when it is cancelled.
    pub stop: &'a CancellationToken,
    /// The most commands that the pass tries; more than [`RELAY_BATCH`] counts
    /// as [`RELAY_BATCH`].
    pub(crate) most_tries: usize,
}

/// What one command of a pass came to.
enum CommandEnd {
    /// The command row committed in state 2: the call is applied.
    Applied,
    /// The command row committed in state 2: the key of the call has a run.
    KeyReplayed,
    /// The command row committed in state 2 with a refusal.
    Refused(RefusedCall),
    /// An outbox row whose command row was already in state 2: the outbox
    /// row was deleted; nothing was applied again.
    AlreadyApplied,
    /// The command stays queued with no failure: a key moved in every try.
    Deferred,
    /// The command is a signal that waits for the start of its run.
    WaitsForStart(WaitingSignal),
    /// The command has a run whose id no id range holds.
    WaitsForRange(CallWithoutRange),
    /// A newer client wrote the command.
    WaitsForNewerWorker(CallOfNewerVersion),
    /// A step of the command failed.
    Failed(RelayFailure),
    /// Another relay holds the relay lock of the outbox's app database: the
    /// outbox row `command_id` stays for it, and the pass ends.
    RelayLockHeld { command_id: Uuid },
}

/// What a pass does after a command that it read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PassStep {
    /// The pass goes on behind the command.
    GoOnBehind(TriedCommand),
    /// The pass ends, and the next pass goes on behind the command.
    EndBehind(TriedCommand),
    /// The pass ends at the command, which it did not try: the next pass
    /// begins with it.
    EndBefore,
}

/// Moves `walk` as `step` says after the command that the pass read at `read`.
/// `Break`: the pass ends there.
fn walk_on(walk: &mut RelayWalk, read: PassCursor, step: PassStep) -> ControlFlow<WalkPassEnd> {
    match step {
        PassStep::GoOnBehind(tried) => {
            walk.go_behind(read, tried);
            ControlFlow::Continue(())
        }
        PassStep::EndBehind(tried) => {
            walk.go_behind(read, tried);
            ControlFlow::Break(WalkPassEnd::Cut)
        }
        PassStep::EndBefore => ControlFlow::Break(WalkPassEnd::Cut),
    }
}

impl RelayPassReport {
    /// Counts `end` and says what the pass does next: the one rule of the relay
    /// for every caller command kind.
    fn record(&mut self, end: CommandEnd) -> PassStep {
        let tried = match end {
            CommandEnd::Applied => {
                self.applied += 1;
                TriedCommand::Applied
            }
            CommandEnd::KeyReplayed => {
                self.replayed += 1;
                TriedCommand::Applied
            }
            CommandEnd::Refused(refused) => {
                self.refused.push(refused);
                TriedCommand::Applied
            }
            CommandEnd::AlreadyApplied => {
                self.already_applied_cleaned += 1;
                TriedCommand::Applied
            }
            CommandEnd::Deferred => {
                self.transient_deferred += 1;
                TriedCommand::StaysQueued
            }
            CommandEnd::WaitsForStart(signal) => {
                self.waiting_for_start.push(signal);
                TriedCommand::WaitsForItsRun
            }
            CommandEnd::WaitsForRange(call) => {
                self.waiting_for_range.push(call);
                TriedCommand::StaysQueued
            }
            CommandEnd::WaitsForNewerWorker(call) => {
                self.waiting_for_newer_worker.push(call);
                TriedCommand::StaysQueued
            }
            CommandEnd::RelayLockHeld { command_id } => {
                self.relay_lock = RelayLockMeeting::HeldByAnotherRelay { command_id };
                return PassStep::EndBefore;
            }
            CommandEnd::Failed(failure) => return self.record_failure(failure),
        };
        PassStep::GoOnBehind(tried)
    }

    /// Keeps `failure` under its cause and says what the pass does next. Only a
    /// failure that the next command would meet too ends the pass.
    fn record_failure(&mut self, failure: RelayFailure) -> PassStep {
        let tried = match failure.step {
            RelayFailedStep::Apply => TriedCommand::StaysQueued,
            RelayFailedStep::OutboxRowDelete => TriedCommand::Applied,
        };
        if failure.cause.ran_out_of_time() {
            self.ran_out_of_time.push(failure);
            return PassStep::GoOnBehind(tried);
        }
        if failure.cause.is_retryable() {
            self.transient_deferred += 1;
            self.stopped_by_retryable_failure = Some(failure);
            return PassStep::EndBehind(tried);
        }
        self.failed.push(failure);
        PassStep::GoOnBehind(tried)
    }
}

// ---------------------------------------------------------------------------
// Same database: the held commands
// ---------------------------------------------------------------------------

/// Runs one pass of `walk` over the queued held commands of the Perennial
/// database (`perennial_caller_commands` with `applied_at IS NULL` and
/// `kind IN (1, 2, 3, 4, 5, 6, 7, 8)`), oldest first, one command per engine
/// transaction, within `limits`. A command that stays queued is reported, and
/// the pass goes on behind its caller's transaction; a transaction that
/// another relay works on is left to that relay (the module's rule). The next
/// pass of `walk` goes on where this one ended.
///
/// Errors: a failure before a command row is locked (the checkout, `BEGIN`,
/// the lock statement or the columns of the locked row); the pass ends there.
/// Each command that ended before it is committed or still queued; their
/// counts and failures are not in the error, and the next walk meets each
/// queued command again.
pub(crate) async fn relay_held_commands(
    perennial_pool: &CorePool,
    inputs: RelayInputs<'_>,
    limits: PassLimits<'_>,
    walk: &mut RelayWalk,
) -> Result<RelayPassReport, RelayError> {
    let mut report = RelayPassReport::default();
    let mut end = WalkPassEnd::AtItsBound;
    for _try in 0..limits.most_tries.min(RELAY_BATCH) {
        if limits.stop.is_cancelled() {
            end = WalkPassEnd::Cut;
            break;
        }
        let position = walk.position();
        let Some(read) =
            Box::pin(relay_next_held_command(perennial_pool, inputs, position)).await?
        else {
            end = WalkPassEnd::AtTheLastCommand;
            break;
        };
        let step = report.record(read.end);
        if let ControlFlow::Break(cut) = walk_on(walk, read.cursor, step) {
            end = cut;
            break;
        }
    }
    report.next_pass = walk.end_pass(end);
    Ok(report)
}

/// The first pass of a new walk over the held commands, which tries at most
/// `batch_limit` commands and has no stop: the relay of the tests that read the
/// report of one pass. Errors: as [`relay_held_commands`].
#[cfg(any(test, feature = "test-support"))]
pub async fn relay_same_db_commands(
    perennial_pool: &CorePool,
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
    let limits = PassLimits {
        stop: &CancellationToken::new(),
        most_tries: batch_limit,
    };
    relay_held_commands(perennial_pool, inputs, limits, &mut RelayWalk::default()).await
}

/// One queued held command, locked in the relay's transaction, and the
/// cursor of the walk at it.
struct LockedCommand {
    cursor: PassCursor,
    kind: i16,
    payload: Option<Vec<u8>>,
}

/// One held command that a pass read: how it ended, and the cursor of the
/// walk at it.
struct HeldCommandRead {
    cursor: PassCursor,
    end: CommandEnd,
}

/// Locks the next queued held command of the walk at `position` and relays
/// it. `None`: the walk read every command queued when it began.
///
/// Errors: as [`relay_held_commands`]; nothing of the command was written.
async fn relay_next_held_command(
    pool: &CorePool,
    inputs: RelayInputs<'_>,
    position: PassPosition,
) -> Result<Option<HeldCommandRead>, RelayError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_reserved(pool, &LOCK_NEXT_QUEUED_CALLER_COMMAND, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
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
        log: inputs.log,
        codec: inputs.codec,
        start_queues: StartQueues::HeldCommands,
        command_id,
        kind: command.kind,
        payload: command.payload.as_deref(),
        deadline,
    };
    let applied = Box::pin(apply_in_open_ranges(&mut tx, &to_apply)).await;
    let finished = finish_command(tx, inputs, &to_apply, applied).await;
    Ok(Some(HeldCommandRead {
        cursor: command.cursor,
        end: held_command_end(command_id, finished),
    }))
}

/// Runs the lock statement of `position` and reads the locked row's columns.
/// The rest of the transaction waits at most [`RELAY_LOCK_WAIT`] for a lock.
async fn lock_next_held_command(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    position: PassPosition,
    deadline: WorkDeadline,
) -> Result<Option<LockedCommand>, RelayError> {
    let lock_wait = postgres_millis_setting(RELAY_LOCK_WAIT);
    let (statement, rows) = match position {
        PassPosition::Start => {
            let statement = &LOCK_FIRST_QUEUED_CALLER_COMMAND;
            let bound = statement.bind().value(&lock_wait).finish();
            (statement, query_in(tx, log, &bound, deadline).await)
        }
        PassPosition::After(cursor) => {
            let statement = &LOCK_NEXT_QUEUED_CALLER_COMMAND;
            let last = cursor.last_read;
            let bound = statement
                .bind()
                .value(&last.queued_at)
                .value(&last.command_id)
                .value(&cursor.began_at)
                .value(&lock_wait)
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
        Ok(Finish::Applied) => CommandEnd::Applied,
        Ok(Finish::KeyReplayed) => CommandEnd::KeyReplayed,
        Ok(Finish::Refused(refused)) => CommandEnd::Refused(refused),
        Ok(Finish::Deferred) => CommandEnd::Deferred,
        Ok(Finish::WaitsForStart { workflow_run_id }) => CommandEnd::WaitsForStart(WaitingSignal {
            command_id,
            workflow_run_id,
        }),
        Ok(Finish::OfNewerVersion { payload_version }) => {
            CommandEnd::WaitsForNewerWorker(CallOfNewerVersion {
                command_id,
                payload_version,
            })
        }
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
    /// The command row committed in state 2: the call is applied.
    Applied,
    /// The command row committed in state 2: the key of the call has a run.
    KeyReplayed,
    /// The command row committed in state 2 with a refusal.
    Refused(RefusedCall),
    /// Nothing committed: the command stays queued (a key moved in every try).
    Deferred,
    /// Nothing committed: the command is a signal to a run that a queued
    /// command can still make.
    WaitsForStart { workflow_run_id: Uuid },
    /// Nothing committed: the payload has a version newer than this build.
    OfNewerVersion { payload_version: u8 },
    /// Nothing committed: no id range holds the id of a run of the command.
    NoRange(RunsWithoutRange),
}

/// The finish of a command that its apply did not refuse. Pure.
fn applied_finish(answer_code: CallerCommandAnswerCode) -> Finish {
    match answer_code {
        CallerCommandAnswerCode::Applied => Finish::Applied,
        CallerCommandAnswerCode::KeyReplayed => Finish::KeyReplayed,
        CallerCommandAnswerCode::Refused => {
            panic!("an apply that gave no refusal has the answer code of a refused command")
        }
    }
}

/// Commits the answer of the apply with the command row in state 2, or ends
/// the transaction without a commit. A refusal commits with its feed event.
/// Pokes the notice pump after a commit
/// that owes route notices.
///
/// Errors: the apply's failure, or a failure of the row update or the
/// commit. Nothing committed, except after a commit failure whose outcome is
/// unknown: then the next pass finds the command applied or still queued.
async fn finish_command(
    tx: Transaction<'_>,
    inputs: RelayInputs<'_>,
    command: &CommandToApply<'_>,
    applied: Result<InnerTxApplyResult, RelayError>,
) -> Result<Finish, RelayError> {
    let answer = AnsweredCommand {
        command,
        log: inputs.log,
    };
    let deadline = command.deadline;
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
            Ok(applied_finish(answer_code))
        }
        // A range that did not open again: its refusal is the answer.
        Ok(
            InnerTxApplyResult::Refused(refusal)
            | InnerTxApplyResult::RangeClosed { runs: _, refusal },
        ) => answer
            .commit_refused(tx, &refusal)
            .await
            .map(Finish::Refused),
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
        Ok(InnerTxApplyResult::OfNewerVersion { payload_version }) => {
            end_without_commit(tx, deadline).await;
            Ok(Finish::OfNewerVersion { payload_version })
        }
        Err(error) => {
            end_without_commit(tx, deadline).await;
            Err(error)
        }
    }
}

/// The command row of an answered command and the unit it commits in.
struct AnsweredCommand<'a> {
    command: &'a CommandToApply<'a>,
    log: StatementLog,
}

impl AnsweredCommand<'_> {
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
                .value(&self.command.command_id)
                .value(&code)
                .value(&answer_detail)
                .finish(),
            self.command.deadline,
        )
        .await;
        self.commit_after(tx, completed).await
    }

    /// Moves the command row to state 2 with `refusal`, writes the feed event of
    /// the refused call in the same statement, and commits.
    ///
    /// Errors: as [`AnsweredCommand::commit`], or a refusal or a command kind
    /// that has no stored form. Nothing committed then.
    async fn commit_refused(
        &self,
        mut tx: Transaction<'_>,
        refusal: &CallRefusedAtApply,
    ) -> Result<RefusedCall, RelayError> {
        let encoded = encode_refused_answer(refusal).and_then(|encoded| {
            CallerCommandKind::from_db_code(self.command.kind)
                .map(|kind| (kind, encoded))
                .ok_or_else(|| OutboxError::CorruptCommandRecord {
                    reason: format!("unknown caller command kind {}", self.command.kind),
                })
        });
        let (kind, (answer_code, answer_detail)) = match encoded {
            Ok(encoded) => encoded,
            Err(error) => {
                end_without_commit(tx, self.command.deadline).await;
                return Err(error.into());
            }
        };
        let command_id = self.command.command_id;
        let event = refused_call_event(command_id, kind, self.command.payload, refusal);
        let code = answer_code.to_db_code();
        let refused = execute_in(
            &mut tx,
            self.log,
            &REFUSE_CALLER_COMMAND
                .bind()
                .value(&command_id)
                .value(&code)
                .value(&answer_detail)
                .value(&event.run)
                .value(&event.refusal_tag)
                .value(&event.item)
                .value(&event.task_name)
                .value(&event.workflow_name)
                .value(&event.workflow_version)
                .value(&event.definition_without_row)
                .value(&event.code_text)
                .finish(),
            self.command.deadline,
        )
        .await;
        self.commit_after(tx, refused).await?;
        Ok(RefusedCall {
            verb: verb_of(kind),
            refusal: notice_of(refusal),
        })
    }

    /// Commits `tx` after its last statement, whose end is `written`.
    async fn commit_after(
        &self,
        tx: Transaction<'_>,
        written: Result<u64, StatementFailure>,
    ) -> Result<(), RelayError> {
        if let Err(failure) = written {
            end_without_commit(tx, self.command.deadline).await;
            return Err(BrokerError::from(failure).into());
        }
        tx.commit(self.command.deadline)
            .await
            .map_err(BrokerError::from)?;
        Ok(())
    }
}

/// Ends `tx` without a commit. Nothing of it committed in any outcome: the
/// server rolled it back, or the connection was discarded (by an earlier
/// failure of the transaction, or by a failed `ROLLBACK`) and the server
/// rolls it back when the socket closes. Each command has its own checkout,
/// so a discarded connection ends with this command.
pub(super) async fn end_without_commit(tx: Transaction<'_>, deadline: WorkDeadline) {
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

/// Runs one pass of `walk` over the outbox `source` of a separate app database
/// (its pool and its table), oldest first, within `limits`: each command
/// commits on the Perennial database before its outbox row is deleted. A row
/// that stays queued is reported, and the pass goes on behind its caller's
/// transaction (the module's rule). The pass reads one page of the outbox, and
/// the next pass of `walk` goes on behind it.
///
/// The first page of a walk also reads the owner of the outbox. A relay of
/// another installation takes no call: it would refuse and delete the calls of
/// the owner.
///
/// Errors: the page read failed, or the outbox belongs to another installation
/// ([`OutboxError::OutboxOfAnotherInstallation`]). Every row not answered stays in the outbox,
/// and the next pass reads the page again.
pub(crate) async fn relay_outbox(
    perennial_pool: &CorePool,
    source: (&CorePool, &AppOutbox),
    inputs: RelayInputs<'_>,
    limits: PassLimits<'_>,
    walk: &mut RelayWalk,
) -> Result<RelayPassReport, RelayError> {
    let (app_pool, outbox) = source;
    let page_relay = OutboxPageRelay {
        perennial_pool,
        source,
        inputs,
        limits,
        page_rows: limits.most_tries.min(RELAY_BATCH),
    };
    let (position, page_rows) = (walk.position(), page_relay.page_rows);
    let page = fetch_app_outbox_page(app_pool, outbox, inputs.log, position, page_rows).await?;
    if let OutboxPage::Rows {
        owner: PageOwner::Read(owner),
        ..
    } = &page
    {
        take_outbox(perennial_pool, app_pool, outbox, *owner, inputs.log).await?;
    }
    let mut report = RelayPassReport::default();
    let end = match &page {
        OutboxPage::Empty => WalkPassEnd::AtTheLastCommand,
        OutboxPage::Rows { rows, cursor, .. } => {
            Box::pin(page_relay.relay(rows, *cursor, walk, &mut report)).await
        }
    };
    report.next_pass = walk.end_pass(end);
    Ok(report)
}

/// The first pass of a new walk over the outbox, which tries at most
/// `batch_limit` commands and has no stop: the relay of the tests that read the
/// report of one pass. Errors: as [`relay_outbox`].
#[cfg(any(test, feature = "test-support"))]
pub async fn relay_app_outbox(
    perennial_pool: &CorePool,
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
    let limits = PassLimits {
        stop: &CancellationToken::new(),
        most_tries: batch_limit,
    };
    let source = (app_pool, outbox);
    relay_outbox(
        perennial_pool,
        source,
        inputs,
        limits,
        &mut RelayWalk::default(),
    )
    .await
}

/// What the relay of one outbox page uses.
struct OutboxPageRelay<'a> {
    perennial_pool: &'a CorePool,
    source: (&'a CorePool, &'a AppOutbox),
    inputs: RelayInputs<'a>,
    limits: PassLimits<'a>,
    /// The most rows of one page: a page with fewer rows is the last one.
    page_rows: usize,
}

impl OutboxPageRelay<'_> {
    /// Relays `rows`, a page whose last row is at `cursor`, in order into
    /// `report`, and moves `walk` behind each row that it tried. Gives how the
    /// pass ended.
    async fn relay(
        &self,
        rows: &[AppOutboxRow],
        cursor: PassCursor,
        walk: &mut RelayWalk,
        report: &mut RelayPassReport,
    ) -> WalkPassEnd {
        let mut index = 0_usize;
        let mut next = NextRows::Grouped { before: rows.len() };
        while let Some(row) = rows.get(index) {
            if walk.passes_over(key_of(row)) {
                index += 1;
                continue;
            }
            if self.limits.stop.is_cancelled() {
                return WalkPassEnd::Cut;
            }
            next = next.at(index, rows.len());
            let ends = match next {
                NextRows::Alone { before: _ } => vec![Box::pin(self.relay_alone(row)).await],
                NextRows::Grouped { before } => {
                    match Box::pin(self.relay_group(&rows[index..before])).await {
                        GroupTry::Ended(ends) => ends,
                        GroupTry::StopsAt(position) => {
                            next = NextRows::around(index, position);
                            continue;
                        }
                        GroupTry::OneByOne { commands } => {
                            next = NextRows::Alone {
                                before: index + commands,
                            };
                            continue;
                        }
                    }
                }
            };
            for (row, end) in rows[index..].iter().zip(ends) {
                let read = PassCursor {
                    began_at: cursor.began_at,
                    last_read: key_of(row),
                };
                if let ControlFlow::Break(cut) = walk_on(walk, read, report.record(end)) {
                    return cut;
                }
                index += 1;
            }
        }
        match rows.len() < self.page_rows {
            true => WalkPassEnd::AtTheLastCommand,
            false => WalkPassEnd::AtItsBound,
        }
    }

    /// Relays `row` in a transaction of its own.
    async fn relay_alone(&self, row: &AppOutboxRow) -> CommandEnd {
        relay_outbox_row(self.perennial_pool, self.source, self.inputs, row).await
    }

    /// Relays the group of task sends at the start of `rows` in one transaction,
    /// then deletes its outbox rows.
    ///
    /// A failure is logged and gives [`GroupTry::OneByOne`]: the path of one
    /// command then finds what is left to do, also after a lost answer of the commit
    /// or a failed delete, and it reports what fails again.
    async fn relay_group(&self, rows: &[AppOutboxRow]) -> GroupTry {
        let Some(group) = SendGroup::at_the_start_of(rows) else {
            return GroupTry::OneByOne { commands: 1 };
        };
        let (app_pool, outbox) = self.source;
        let commands = group.len();
        let ids = group.command_ids();
        let one_by_one = |cause: &dyn fmt::Display| {
            let database = outbox.database();
            tracing::info!(
                %database,
                commands,
                %cause,
                "the relay of {database} applies {commands} calls one by one: their common \
                 transaction failed: {cause}"
            );
            GroupTry::OneByOne { commands }
        };
        let ends = match group.apply(self.perennial_pool, outbox, self.inputs).await {
            Ok(GroupEnd::Answered(answer)) => ends_of_group(answer, commands),
            Ok(GroupEnd::StopsAt(position)) => return GroupTry::StopsAt(position),
            Ok(GroupEnd::RelayLockHeld) => {
                let first = ids.first().copied();
                return GroupTry::Ended(
                    first
                        .map(|command_id| CommandEnd::RelayLockHeld { command_id })
                        .into_iter()
                        .collect(),
                );
            }
            Err(failure) => return one_by_one(&failure),
        };
        match delete_app_outbox_rows(app_pool, outbox, self.inputs.log, &ids).await {
            Ok(()) => GroupTry::Ended(ends),
            Err(failure) => one_by_one(&failure),
        }
    }
}

/// How the page relays its rows from the present one on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextRows {
    /// In groups of the rows before the position `before`.
    Grouped { before: usize },
    /// Each row before the position `before` in a transaction of its own.
    Alone { before: usize },
}

impl NextRows {
    /// After a group from the row `index` on that stopped at its command `position`:
    /// the commands before it are a group, and it goes alone behind them. One command
    /// before it is no group. Pure.
    const fn around(index: usize, position: usize) -> Self {
        let stopped_at = index + position;
        match position {
            0 | 1 => Self::Alone {
                before: stopped_at + 1,
            },
            _ => Self::Grouped { before: stopped_at },
        }
    }

    /// What holds at the row `index` of a page of `rows` rows: the row behind a
    /// group that ended before a stop goes alone, and groups begin again behind the
    /// rows that went alone. Pure.
    const fn at(self, index: usize, rows: usize) -> Self {
        match self {
            Self::Grouped { before } if index >= before => Self::Alone { before: index + 1 },
            Self::Alone { before } if index >= before => Self::Grouped { before: rows },
            Self::Grouped { .. } | Self::Alone { .. } => self,
        }
    }
}

/// What the relay of a group came to.
enum GroupTry {
    /// The end of each command from the first one on.
    Ended(Vec<CommandEnd>),
    /// Nothing committed: the commands before this position can be a group.
    StopsAt(usize),
    /// The next `commands` rows go one by one.
    OneByOne { commands: usize },
}

/// The end of each of the `commands` commands of an answered group. Pure.
///
/// Panics (a defect of the group): the answer of an applied command is a refusal.
fn ends_of_group(answer: GroupAnswer, commands: usize) -> Vec<CommandEnd> {
    match answer {
        GroupAnswer::AlreadyApplied => (0..commands).map(|_| CommandEnd::AlreadyApplied).collect(),
        GroupAnswer::Applied(codes) => codes
            .into_iter()
            .map(|code| match code {
                CallerCommandAnswerCode::Applied => CommandEnd::Applied,
                CallerCommandAnswerCode::KeyReplayed => CommandEnd::KeyReplayed,
                CallerCommandAnswerCode::Refused => {
                    panic!("a group that applied its commands has the answer code of a refused one")
                }
            })
            .collect(),
    }
}

/// The place of `row` in the queue. Pure.
fn key_of(row: &AppOutboxRow) -> QueueKey {
    QueueKey {
        queued_at: row.queued_at,
        command_id: row.command_id,
    }
}

/// One page of the outbox of a separate app database, oldest first.
#[derive(Debug)]
pub enum OutboxPage {
    /// No row after the position: the walk read every row queued when it
    /// began.
    Empty,
    /// The rows after the position, and the cursor at the last of them.
    Rows {
        rows: Vec<AppOutboxRow>,
        cursor: PassCursor,
        owner: PageOwner,
    },
}

/// Whether a page read the owner of its outbox: the first page of a walk does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageOwner {
    Read(OutboxOwner),
    NotRead,
}

#[cfg(any(test, feature = "test-support"))]
impl OutboxPage {
    /// The rows of the page; none when it is empty.
    pub fn into_rows(self) -> Vec<AppOutboxRow> {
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
pub async fn fetch_app_outbox_page(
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
    let rows = read_on(&mut conn, log, bound, deadline)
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
    let owner = match position {
        PassPosition::Start => PageOwner::Read(
            match column::<Option<Uuid>>(last, statement, "owner_installation_id")? {
                Some(id) => OutboxOwner::Installation(InstallationId::from_uuid(id)),
                None => OutboxOwner::NotRecorded,
            },
        ),
        PassPosition::After(_) => PageOwner::NotRead,
    };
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
    Ok(OutboxPage::Rows {
        rows,
        cursor,
        owner,
    })
}

/// Applies one outbox row on the Perennial database, then deletes it on the
/// app database when the Perennial database holds its command in state 2.
async fn relay_outbox_row(
    perennial_pool: &CorePool,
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
    let applied = apply_outbox_row_to_perennial(
        perennial_pool,
        source,
        inputs.log,
        inputs.notice_pump,
        inputs.codec,
        row,
    )
    .await;
    let end = match applied {
        Ok(OutboxApplyOutcome::Applied) => CommandEnd::Applied,
        Ok(OutboxApplyOutcome::KeyReplayed) => CommandEnd::KeyReplayed,
        Ok(OutboxApplyOutcome::Refused(refused)) => CommandEnd::Refused(refused),
        Ok(OutboxApplyOutcome::AlreadyApplied) => CommandEnd::AlreadyApplied,
        Ok(OutboxApplyOutcome::TransientDeferred) => return CommandEnd::Deferred,
        Ok(OutboxApplyOutcome::WaitsForStart { workflow_run_id }) => {
            return CommandEnd::WaitsForStart(WaitingSignal {
                command_id: row.command_id,
                workflow_run_id,
            })
        }
        Ok(OutboxApplyOutcome::WaitsForNewerWorker { payload_version }) => {
            return CommandEnd::WaitsForNewerWorker(CallOfNewerVersion {
                command_id: row.command_id,
                payload_version,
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
    /// State 1: a held command of the Perennial database with the same id.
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

/// Applies one separate app-DB [`AppOutboxRow`] to the Perennial database in a
/// single engine transaction, committing `perennial_caller_commands`
/// (`state = 2`) BEFORE the caller deletes the app-DB outbox row.
///
/// The transaction of an outbox caller reads no id range, so a row can name a
/// time for which no range was made. When no range holds the id of a run of the
/// row, the transaction ends without a commit; then the missing ranges whose
/// time began are made, each part committed on its own, and a second
/// transaction applies the row. A row that still has no range gives
/// [`OutboxApplyOutcome::WaitsForRange`].
///
/// If `perennial_caller_commands` already holds a committed `state = 2` record
/// for `row.command_id` (crash replay after the Perennial commit and before
/// the app-DB delete, or another worker that applied the row), nothing is
/// applied again and [`OutboxApplyOutcome::AlreadyApplied`] is returned.
///
/// The transaction first tries the relay lock of the app database of the
/// outbox (in the slot claim's statement); when another relay holds it,
/// nothing is written, the transaction ends at once, and
/// [`OutboxApplyOutcome::RelayLockHeldByAnotherRelay`] is returned.
///
/// A row of a newer client ends the transaction without a commit, and
/// [`OutboxApplyOutcome::WaitsForNewerWorker`] is returned.
///
/// A signal whose run does not exist reads the outbox (through `app_pool`)
/// for a queued command that makes the run; with one, nothing is written, and
/// [`OutboxApplyOutcome::WaitsForStart`] is returned.
///
/// Errors: every failure, retryable or not; the relay pass applies its one
/// rule. Nothing of the command committed, except after a commit failure whose
/// outcome is unknown: then the next pass finds the command applied
/// ([`OutboxApplyOutcome::AlreadyApplied`]) or applies it.
pub async fn apply_outbox_row_to_perennial(
    perennial_pool: &CorePool,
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
    let first = Box::pin(try_outbox_row(perennial_pool, source, inputs, row)).await?;
    let missing = match first {
        OutboxRowTry::Ended(outcome) => return Ok(outcome),
        OutboxRowTry::NoRange(missing) => missing,
    };
    // The first transaction ended and gave its connection back.
    let made = Box::pin(make_ranges_of_runs(perennial_pool, log, &missing.runs))
        .await
        .map_err(RelayError::IdRange)?;
    match made {
        RangesOfRuns::NoneBegan => return Ok(waits_for_range(&missing)),
        RangesOfRuns::Made => {}
    }
    match Box::pin(try_outbox_row(perennial_pool, source, inputs, row)).await? {
        OutboxRowTry::Ended(outcome) => Ok(outcome),
        OutboxRowTry::NoRange(still_missing) => Ok(waits_for_range(&still_missing)),
    }
}

/// One transaction of [`apply_outbox_row_to_perennial`].
///
/// Errors: as [`apply_outbox_row_to_perennial`].
async fn try_outbox_row(
    perennial_pool: &CorePool,
    (app_pool, outbox): (&CorePool, &AppOutbox),
    inputs: RelayInputs<'_>,
    row: &AppOutboxRow,
) -> Result<OutboxRowTry, RelayError> {
    let log = inputs.log;
    let deadline = perennial_pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(perennial_pool, &CLAIM_OUTBOX_COMMAND_SLOT, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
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
        log,
        codec: inputs.codec,
        start_queues: StartQueues::HeldCommandsAndOutbox { app_pool, outbox },
        command_id: row.command_id,
        kind: row.kind,
        payload: Some(row.payload.as_slice()),
        deadline,
    };
    let applied = Box::pin(apply_in_open_ranges(&mut tx, &to_apply)).await;
    let finished = finish_command(tx, inputs, &to_apply, applied).await?;
    Ok(outbox_row_try(finished))
}

/// What the finish of an outbox row's transaction is for the row. Pure.
fn outbox_row_try(finished: Finish) -> OutboxRowTry {
    OutboxRowTry::Ended(match finished {
        Finish::Applied => OutboxApplyOutcome::Applied,
        Finish::KeyReplayed => OutboxApplyOutcome::KeyReplayed,
        Finish::Refused(refused) => OutboxApplyOutcome::Refused(refused),
        Finish::Deferred => OutboxApplyOutcome::TransientDeferred,
        Finish::WaitsForStart { workflow_run_id } => {
            OutboxApplyOutcome::WaitsForStart { workflow_run_id }
        }
        Finish::OfNewerVersion { payload_version } => {
            OutboxApplyOutcome::WaitsForNewerWorker { payload_version }
        }
        Finish::NoRange(missing) => return OutboxRowTry::NoRange(missing),
    })
}

/// Tries the relay lock of `database`, then inserts the placeholder command
/// row of `row` (its primary key is the transaction's first row lock), or
/// reads the committed row that holds its id. The rest of the transaction
/// waits at most [`RELAY_LOCK_WAIT`] for a lock.
async fn claim_command_slot(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    database: &AppDatabaseName,
    row: &AppOutboxRow,
    deadline: WorkDeadline,
) -> Result<SlotClaim, RelayError> {
    let database_name = database.as_str();
    let lock_wait = postgres_millis_setting(RELAY_LOCK_WAIT);
    let claim = CLAIM_OUTBOX_COMMAND_SLOT
        .bind()
        .value(&row.command_id)
        .value(&row.kind)
        .value(&LOCK_NS_APP_OUTBOX_RELAY)
        .value(&database_name)
        .value(&lock_wait)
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
    use perennial_core_db::db::{CheckoutFailure, NotSentCause, PoolRole, RefusalCause};
    use perennial_core_model::events::{
        HeldCallReasonNotice, HeldCallRefusalNotice, HeldCallVerbNotice,
    };

    /// The failure of the command 7 at `step`.
    fn failure_at(step: RelayFailedStep, cause: RelayError) -> CommandEnd {
        CommandEnd::Failed(RelayFailure {
            command_id: Uuid::from_u128(7),
            step,
            cause,
        })
    }

    fn failure(cause: RelayError) -> CommandEnd {
        failure_at(RelayFailedStep::Apply, cause)
    }

    fn command_ids(failures: &[RelayFailure]) -> Vec<Uuid> {
        failures.iter().map(|failed| failed.command_id).collect()
    }

    /// A refusal of the server with SQLSTATE `code`.
    async fn server_refused(code: &str) -> RelayError {
        let error =
            perennial_core_db::db_test_support::errors::raised_server_error(code, "test refusal")
                .await;
        RelayError::Broker(BrokerError::Statement(StatementFailure::StatementRefused {
            statement: "relay_test_statement",
            cause: RefusalCause::Server(Box::new(error)),
        }))
    }

    /// A statement that was not sent: its checkout gave up after `waited`. Zero:
    /// the deadline of its transaction had passed before it.
    fn not_sent_after(waited: Duration) -> RelayError {
        RelayError::Broker(BrokerError::Statement(StatementFailure::NotSent {
            statement: "relay_test_statement",
            cause: NotSentCause::Checkout(CheckoutFailure::TimedOut {
                role: PoolRole::WorkerProfile,
                waited,
            }),
        }))
    }

    #[test]
    fn a_failure_that_retrying_does_not_clear_is_reported_and_the_pass_goes_on() {
        let mut report = RelayPassReport::default();
        let cause = RelayError::Outbox(OutboxError::AppOutboxTableMissing);
        assert_eq!(
            report.record(failure(cause)),
            PassStep::GoOnBehind(TriedCommand::StaysQueued)
        );
        assert_eq!(command_ids(&report.failed), vec![Uuid::from_u128(7)]);
        assert_eq!(report.transient_deferred, 0);
        assert!(report.stopped_by_retryable_failure.is_none());
    }

    #[test]
    fn a_failure_that_the_next_command_would_meet_ends_the_pass_behind_its_command() {
        for cause in [
            RelayError::Broker(BrokerError::ConnectionFailed("lost".to_owned())),
            not_sent_after(Duration::from_secs(30)),
        ] {
            let text = cause.to_string();
            let mut report = RelayPassReport::default();
            assert_eq!(
                report.record(failure(cause)),
                PassStep::EndBehind(TriedCommand::StaysQueued),
                "{text}"
            );
            assert!(report.failed.is_empty(), "{text}");
            assert!(report.ran_out_of_time.is_empty(), "{text}");
            assert_eq!(report.transient_deferred, 1, "{text}");
            assert!(report.stopped_by_retryable_failure.is_some(), "{text}");
        }
    }

    #[tokio::test]
    async fn a_command_that_ran_out_of_its_own_time_is_reported_and_the_pass_goes_on() {
        for cause in [
            server_refused("55P03").await,
            server_refused("57014").await,
            not_sent_after(Duration::ZERO),
        ] {
            let text = cause.to_string();
            let mut report = RelayPassReport::default();
            assert_eq!(
                report.record(failure(cause)),
                PassStep::GoOnBehind(TriedCommand::StaysQueued),
                "{text}"
            );
            let reported = command_ids(&report.ran_out_of_time);
            assert_eq!(reported, vec![Uuid::from_u128(7)], "{text}");
            assert_eq!(report.transient_deferred, 0, "{text}");
            assert!(report.stopped_by_retryable_failure.is_none(), "{text}");
        }
    }

    /// A server that stops, and a server without memory.
    #[tokio::test]
    async fn a_refusal_that_the_next_command_would_meet_ends_the_pass_behind_its_command() {
        for code in ["57P01", "53200"] {
            let mut report = RelayPassReport::default();
            let step = report.record(failure(server_refused(code).await));
            let behind = PassStep::EndBehind(TriedCommand::StaysQueued);
            assert_eq!(step, behind, "{code}");
        }
    }

    #[test]
    fn a_failed_delete_of_an_outbox_row_leaves_an_applied_command() {
        let mut report = RelayPassReport::default();
        let missing = RelayError::Outbox(OutboxError::AppOutboxTableMissing);
        let lost = RelayError::Broker(BrokerError::ConnectionFailed("lost".to_owned()));
        let delete = RelayFailedStep::OutboxRowDelete;
        assert_eq!(
            report.record(failure_at(delete, missing)),
            PassStep::GoOnBehind(TriedCommand::Applied)
        );
        assert_eq!(
            report.record(failure_at(delete, lost)),
            PassStep::EndBehind(TriedCommand::Applied)
        );
    }

    #[test]
    fn a_deferred_command_stays_queued_without_a_failure_and_the_pass_goes_on() {
        let mut report = RelayPassReport::default();
        assert_eq!(
            report.record(CommandEnd::Deferred),
            PassStep::GoOnBehind(TriedCommand::StaysQueued)
        );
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
            PassStep::GoOnBehind(TriedCommand::StaysQueued)
        );
        assert_eq!(report.waiting_for_range, vec![call]);
        assert_eq!(report.transient_deferred, 0);
    }

    #[test]
    fn a_command_of_a_newer_client_is_reported_and_the_pass_goes_on() {
        let mut report = RelayPassReport::default();
        let call = CallOfNewerVersion {
            command_id: Uuid::from_u128(7),
            payload_version: 5,
        };
        assert_eq!(
            report.record(CommandEnd::WaitsForNewerWorker(call)),
            PassStep::GoOnBehind(TriedCommand::StaysQueued)
        );
        assert_eq!(report.waiting_for_newer_worker, vec![call]);
        assert_eq!((report.refused.len(), report.transient_deferred), (0, 0));
    }

    #[test]
    fn a_signal_without_its_run_is_reported_and_the_pass_goes_on() {
        let mut report = RelayPassReport::default();
        let signal = WaitingSignal {
            command_id: Uuid::from_u128(7),
            workflow_run_id: Uuid::from_u128(8),
        };
        assert_eq!(
            report.record(CommandEnd::WaitsForStart(signal)),
            PassStep::GoOnBehind(TriedCommand::WaitsForItsRun)
        );
        assert_eq!(report.waiting_for_start, vec![signal]);
    }

    #[test]
    fn each_answer_is_counted_under_its_own_name_and_the_pass_goes_on() {
        let mut report = RelayPassReport::default();
        for end in [
            CommandEnd::Applied,
            CommandEnd::KeyReplayed,
            CommandEnd::Refused(RefusedCall {
                verb: HeldCallVerbNotice::Send,
                refusal: HeldCallRefusalNotice::Reason {
                    code: HeldCallReasonNotice::RunLimitFull,
                },
            }),
            CommandEnd::AlreadyApplied,
        ] {
            assert_eq!(
                report.record(end),
                PassStep::GoOnBehind(TriedCommand::Applied)
            );
        }
        let counts = (
            report.applied,
            report.replayed,
            report.refused.len(),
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
            PassStep::EndBefore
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
