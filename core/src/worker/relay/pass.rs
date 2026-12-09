//! The relay pass over one source of caller commands, and the one rule for
//! the end of each command of every kind (1 to 7).
//!
//! Each command runs in its own engine transaction, on its own checkout, with
//! the deadline of one unit of the worker parent:
//! - an answer (applied, key replayed, refused at apply) commits the command
//!   row in state 2 in that transaction;
//! - a transient stop rolls back: no partition range covers an id yet, a key
//!   moved in every try, or a retryable database failure (a lost connection,
//!   a lock or statement timeout, a serialization failure, an exhausted
//!   server resource). The command stays queued and the pass stops, so the
//!   next pass takes it first again;
//! - any other failure rolls back too: the command stays queued, and the pass
//!   records it with its command id, its step and its cause in
//!   [`RelayPassReport::failed`] and goes on with the next command. Every later
//!   pass tries it again and records it again, so a command never waits
//!   unseen and never blocks the commands after it.
//!
//! A separate app database commits the command row on the horsies database
//! first and deletes the outbox row after. A failed delete leaves the outbox
//! row; the next pass finds the applied command and deletes the row without
//! applying it again.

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

use uuid::Uuid;

use super::{
    apply_command_inside_locked_tx, delete_app_outbox_row, fetch_app_outbox_batch, AppOutboxRow,
    InnerTxApplyResult, OutboxApplyOutcome, RelayError, RelayPassReport, CLAIM_OUTBOX_COMMAND_SLOT,
    COMPLETE_CALLER_COMMAND, LOCK_NEXT_QUEUED_CALLER_COMMAND, READ_EXISTING_COMMAND_STATE,
};
use crate::broker::core_rows::{
    checkout_batch, column, execute_in, first_row, query_in, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::outbox::{AppOutbox, CallerCommandAnswerCode, OutboxError};
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::core::defaults::RELAY_BATCH;
use crate::core::value_codec::ValueCodec;
use crate::db::{
    CorePool, DiscardReason, IsolationLevel, RollbackOutcome, Transaction, WorkDeadline,
};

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
    /// Whether the failure can clear when the relay tries again: a retryable
    /// failure of the database layer. The relay's other failures (an answer
    /// that does not encode, a refusal type) do not clear by retrying. Pure.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Broker(error) | Self::Outbox(OutboxError::Broker(error)) => error.is_retryable(),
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
                | OutboxError::CallOfAnotherDatabase { .. }
                | OutboxError::CallStorageMismatch { .. }
                | OutboxError::MalformedPayload { .. }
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
    /// The command stays queued after a failure.
    Failed(RelayFailure),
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

    /// The commands of this pass that failed with an error that retrying
    /// does not clear.
    fn failed_command_ids(&self) -> Vec<Uuid> {
        self.failed
            .iter()
            .map(|failure| failure.command_id)
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Same database: the held commands
// ---------------------------------------------------------------------------

/// Relays up to `batch_limit` (at most [`RELAY_BATCH`]) queued held commands
/// of the horsies database (`horsies_caller_commands` with
/// `applied_at IS NULL` and `kind IN (1, 2, 3, 4, 5, 6, 7)`), oldest first,
/// one command per engine transaction. `codec`: the app's value codec, for
/// the values of held signals.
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
    let mut report = RelayPassReport::default();
    for _ in 0..batch_limit.min(RELAY_BATCH) {
        let skipped = report.failed_command_ids();
        let Some(end) = relay_next_held_command(horsies_pool, inputs, &skipped).await? else {
            break;
        };
        match report.record(end) {
            PassStep::Continue => {}
            PassStep::Stop => break,
        }
    }
    Ok(report)
}

/// One queued held command, locked in the relay's transaction.
struct LockedCommand {
    command_id: Uuid,
    kind: i16,
    payload: Option<Vec<u8>>,
}

/// Locks the oldest queued held command that is not in `skipped` and relays
/// it. `None`: no such command.
///
/// Errors: as [`relay_same_db_commands`]; nothing of the command was written.
async fn relay_next_held_command(
    pool: &CorePool,
    inputs: RelayInputs<'_>,
    skipped: &[Uuid],
) -> Result<Option<CommandEnd>, RelayError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_NEXT_QUEUED_CALLER_COMMAND, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let locked = match lock_next_held_command(&mut tx, inputs.log, skipped, deadline).await {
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
    let applied = apply_command_inside_locked_tx(
        &mut tx,
        inputs.log,
        inputs.codec,
        command.command_id,
        command.kind,
        command.payload.as_deref(),
        deadline,
    )
    .await;
    let finished = finish_command(tx, inputs, command.command_id, applied, deadline).await;
    Ok(Some(held_command_end(command.command_id, finished)))
}

/// Runs the lock statement and reads the locked row's columns.
async fn lock_next_held_command(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    skipped: &[Uuid],
    deadline: WorkDeadline,
) -> Result<Option<LockedCommand>, RelayError> {
    let skipped_ids = skipped.to_vec();
    let rows = query_in(
        tx,
        log,
        &LOCK_NEXT_QUEUED_CALLER_COMMAND
            .bind()
            .value(&skipped_ids)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let statement = &LOCK_NEXT_QUEUED_CALLER_COMMAND;
    Ok(Some(LockedCommand {
        command_id: column(&row, statement, "command_id").map_err(BrokerError::from)?,
        kind: column(&row, statement, "kind").map_err(BrokerError::from)?,
        payload: column(&row, statement, "payload").map_err(BrokerError::from)?,
    }))
}

/// The end of a held command from its finish. Pure.
fn held_command_end(command_id: Uuid, finished: Result<Finish, RelayError>) -> CommandEnd {
    match finished {
        Ok(Finish::Answered(code)) => CommandEnd::Answered(code),
        Ok(Finish::Deferred) => CommandEnd::Deferred,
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
    /// Nothing committed: the command stays queued (no partition range covers
    /// an id yet, or a key moved in every try).
    Deferred,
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
        Ok(InnerTxApplyResult::Transient) => {
            end_without_commit(tx, deadline).await;
            Ok(Finish::Deferred)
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

/// Relays up to `batch_limit` (at most [`RELAY_BATCH`]) rows of `outbox` on
/// a separate app database (through `app_pool`), oldest first: each command
/// commits on the horsies database before its outbox row is deleted.
///
/// Errors: the read of the outbox batch failed; every row stays in the
/// outbox.
pub(crate) async fn relay_app_outbox(
    horsies_pool: &CorePool,
    app_pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    batch_limit: usize,
) -> Result<RelayPassReport, RelayError> {
    let rows = fetch_app_outbox_batch(app_pool, outbox, log, batch_limit).await?;
    let inputs = RelayInputs {
        log,
        notice_pump,
        codec,
    };
    let mut report = RelayPassReport::default();
    for row in &rows {
        let end = relay_outbox_row(horsies_pool, (app_pool, outbox), inputs, row).await;
        match report.record(end) {
            PassStep::Continue => {}
            PassStep::Stop => break,
        }
    }
    Ok(report)
}

/// Applies one outbox row on the horsies database, then deletes it on the
/// app database when the horsies database holds its command in state 2.
async fn relay_outbox_row(
    horsies_pool: &CorePool,
    (app_pool, outbox): (&CorePool, &AppOutbox),
    inputs: RelayInputs<'_>,
    row: &AppOutboxRow,
) -> CommandEnd {
    let failed = |step: RelayFailedStep, cause: RelayError| {
        CommandEnd::Failed(RelayFailure {
            command_id: row.command_id,
            step,
            cause,
        })
    };
    let applied = apply_outbox_row_to_horsies(
        horsies_pool,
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
    /// This transaction inserted the placeholder command row: apply.
    Claimed,
    /// A command row with this id exists (the insert waited for its writer).
    Taken(ExistingCommand),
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

/// Applies one separate app-DB [`AppOutboxRow`] to the horsies database in a
/// single engine transaction, committing `horsies_caller_commands`
/// (`state = 2`) BEFORE the caller deletes the app-DB outbox row.
///
/// If `horsies_caller_commands` already holds a committed `state = 2` record
/// for `row.command_id` (crash replay after the horsies commit and before
/// the app-DB delete, or a concurrent worker on the same outbox row), nothing
/// is applied again and [`OutboxApplyOutcome::AlreadyApplied`] is returned.
///
/// Errors: every failure, retryable or not; the relay pass applies its one
/// rule. Nothing committed, except after a commit failure whose outcome is
/// unknown: then the next pass finds the command applied
/// ([`OutboxApplyOutcome::AlreadyApplied`]) or applies it.
pub(crate) async fn apply_outbox_row_to_horsies(
    horsies_pool: &CorePool,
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
    let deadline = horsies_pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(horsies_pool, &CLAIM_OUTBOX_COMMAND_SLOT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    // The command row is the first lock of the transaction.
    let claim = match claim_command_slot(&mut tx, log, row, deadline).await {
        Ok(claim) => claim,
        Err(error) => {
            end_without_commit(tx, deadline).await;
            return Err(error);
        }
    };
    if let SlotClaim::Taken(existing) = claim {
        end_without_commit(tx, deadline).await;
        return Ok(match existing {
            ExistingCommand::Applied => OutboxApplyOutcome::AlreadyApplied,
            ExistingCommand::Queued | ExistingCommand::Absent => {
                OutboxApplyOutcome::TransientDeferred
            }
        });
    }
    let payload = Some(row.payload.as_slice());
    let applied = apply_command_inside_locked_tx(
        &mut tx,
        log,
        codec,
        row.command_id,
        row.kind,
        payload,
        deadline,
    )
    .await;
    Ok(
        match finish_command(tx, inputs, row.command_id, applied, deadline).await? {
            Finish::Answered(CallerCommandAnswerCode::Applied) => OutboxApplyOutcome::Applied,
            Finish::Answered(CallerCommandAnswerCode::KeyReplayed) => {
                OutboxApplyOutcome::KeyReplayed
            }
            Finish::Answered(CallerCommandAnswerCode::Refused) => OutboxApplyOutcome::Refused,
            Finish::Deferred => OutboxApplyOutcome::TransientDeferred,
        },
    )
}

/// Inserts the placeholder command row of `row` (its primary key is the
/// transaction's first lock), or reads the committed row that holds its id.
async fn claim_command_slot(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    row: &AppOutboxRow,
    deadline: WorkDeadline,
) -> Result<SlotClaim, RelayError> {
    let claim = CLAIM_OUTBOX_COMMAND_SLOT
        .bind()
        .value(&row.command_id)
        .value(&row.kind)
        .finish();
    let inserted = query_in(tx, log, &claim, deadline)
        .await
        .map_err(BrokerError::from)?;
    if !inserted.is_empty() {
        return Ok(SlotClaim::Claimed);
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
        assert_eq!(report.failed_command_ids(), vec![Uuid::from_u128(7)]);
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
