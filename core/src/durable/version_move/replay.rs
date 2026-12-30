//! The replay of a pending version move by a durable function's wake-up.
//!
//! The begin of the wake-up read `pending_version_id`, and the host runs the
//! code of that version: the wake-up replays the current segment with it.
//! - Every call matches and the code reaches the end of the recorded steps
//!   (its first call that starts work, its first refused `new_segment` that
//!   the journal does not hold, or its end): one transaction under the
//!   wake-up's fence moves the run (`workflow_version_id` set, the pending
//!   move cleared by a compare-and-swap on the replayed version) and writes
//!   the event "version moved"; the frontier goes on with the new code. That
//!   transaction first checks the buffered signals under lock X(R): the
//!   oldest one whose name the replayed version does not accept (a signal
//!   that arrived after the move was recorded) refuses the move as a
//!   difference, and nothing of the replay is written.
//! - The first difference (a journal mismatch, a changed step input, new work
//!   at a step number that has no record while later steps have one, or the
//!   code's end before the recorded steps end): the body unwinds with nothing
//!   of the replay written; one transaction clears the pending move by the
//!   same compare-and-swap and writes the event "version move refused" with
//!   the step and the difference; the wake-up yields, and the release gives
//!   the entry the route of the run's own version, whose code the next
//!   wake-up runs.
//! - A second move that committed during the replay makes the compare-and-swap
//!   change no row: the wake-up writes nothing of either move and yields; its
//!   code is the code of neither the run's version nor its pending version.
//! - A body that suspends before the end of the recorded steps, or a wake-up
//!   that ends by its time limit or a lost claim, decides nothing: the move
//!   stays pending and the next wake-up replays it again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::durable::context_database::RunWrite;
use crate::durable::frontier::{
    settle_run_not_active, turn_outcome_of_release, DurableContext, VersionMeta,
};
use crate::durable::replay::{ReplayCursor, ReplayDecision, ReplayMismatch};
use crate::durable::wake_up::{yield_wake_up, YieldWakeUpRequest};
use crate::durable::{DurableBodyError, DurableBodyResult, DurableTurnOutcome};
use crate::host::running_body::wake_up_report::WakeUpPhase;
use perennial_core_db::db::{
    IsolationLevel, ParameterType, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{column, first_row, query_in};
use perennial_core_store::broker::core_rows::{query_unnamed_in, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::engine_clock::read_run_locked_clock_in;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;
use perennial_core_store::workflow_engine::version_move::{
    insert_version_move_event_in, read_signal_not_accepted_in, BufferedSignals, MoveDifference,
    VersionMoveEvent,
};

static VERSION_MOVE_CHECKOUT: TypedStatement =
    TypedStatement::new("version_move_replay_checkout", "SELECT 1", &[]);

static READ_VERSION_META: TypedStatement = TypedStatement::new(
    "version_move_read_version_meta",
    "SELECT wf.workflow_id, wf.name AS workflow_name \
     FROM perennial.perennial_workflow_versions wv \
     JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
     WHERE wv.workflow_version_id = $1",
    &[ParameterType::Int4],
);

/// The two versions of a move that a wake-up replays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VersionPair {
    /// The run's version when the wake-up began.
    pub from_version_id: i32,
    /// The pending version, whose code the wake-up runs.
    pub to_version_id: i32,
}

/// The version move that a wake-up replays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MoveReplay {
    /// The wake-up runs the code of the run's own version.
    OwnVersion,
    /// The wake-up runs the code of the pending version; the replay decides.
    Replaying(VersionPair),
    /// The replay matched in this wake-up: the run moved.
    Moved,
}

impl MoveReplay {
    /// The move of a begun wake-up: the host runs the code of the version of
    /// the route that it claimed on, and the begin answers `BEGUN` only when
    /// that is the pending version that it read, or the run's own version when
    /// no move is pending. So a pending version there is the one replayed. A
    /// move that commits after the begin is replayed by a later wake-up. Pure.
    pub(crate) const fn of_begun(begun: &BegunWakeUp) -> Self {
        match begun.pending_version_id {
            Some(to_version_id) if to_version_id != begun.workflow_version_id => {
                Self::Replaying(VersionPair {
                    from_version_id: begun.workflow_version_id,
                    to_version_id,
                })
            }
            Some(_) | None => Self::OwnVersion,
        }
    }
}

/// How a replay mismatch meets a move under replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MismatchInReplay {
    /// The replay differs here: the move is refused.
    Differs(MoveDifference),
    /// Every recorded step was replayed: the move holds, and the mismatch is
    /// the new version's own (its quarantine follows the move).
    AfterReplay,
}

/// Classifies a cursor mismatch while a move replays. Pure.
pub(crate) const fn mismatch_in_replay(
    mismatch: &ReplayMismatch,
    journal_replayed: bool,
) -> MismatchInReplay {
    let step_seq = mismatch.step_seq;
    match mismatch.reason() {
        QuarantineReason::JournalMismatch => {
            MismatchInReplay::Differs(MoveDifference::JournalMismatch { step_seq })
        }
        QuarantineReason::StepInputChanged => {
            MismatchInReplay::Differs(MoveDifference::StepInputChanged { step_seq })
        }
        QuarantineReason::WorkflowCodeRaised
        | QuarantineReason::WakeUpCrashLimitReached
        | QuarantineReason::StepNotInDefinitions
        | QuarantineReason::SegmentFull
        | QuarantineReason::RecordUnreadable
        | QuarantineReason::WakeUpEndNotRecorded
        | QuarantineReason::NewSegmentVersionNotRegistered
        | QuarantineReason::NewSegmentDropsBufferedSignal
        | QuarantineReason::NewSegmentChangesRunLimit
        | QuarantineReason::ReturnTypeMismatch
        | QuarantineReason::ReturnNotATaskResult
        | QuarantineReason::ReturnValueNotStorable
        | QuarantineReason::ReturnTextNotJson
        | QuarantineReason::ResultDoesNotReadBack
        | QuarantineReason::ResultRefusedByValueCodec
        | QuarantineReason::GraphBuildRefused
        | QuarantineReason::DurableSuspendSwallowed
        | QuarantineReason::EndHookTargetNotInDefinitions
        | QuarantineReason::StepStartDeploymentProblem
        | QuarantineReason::ObservedRunNotInDefinitions
        | QuarantineReason::SentRunNotInDefinitions
        | QuarantineReason::DatabaseStatementRefused => {
            if journal_replayed {
                MismatchInReplay::AfterReplay
            } else {
                MismatchInReplay::Differs(MoveDifference::JournalMismatch { step_seq })
            }
        }
    }
}

/// How the body of a wake-up that replays a move ended, for the move.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplayEnd {
    /// The code reached the end of the recorded steps with every call matched.
    Matched,
    /// The code differs from the recorded steps here.
    Differs(MoveDifference),
    /// The wake-up ends before the replay reached the end of the recorded
    /// steps, or the move is already settled: nothing of the move is written.
    Undecided,
}

/// The end of a move's replay from the body's result. A body that returns
/// (completed, failed, a new segment, a yield) must have replayed every
/// recorded step; a body that raised or broke a rule ends the replay where it
/// stopped; a suspension decides only at the end of the recorded steps. Pure.
pub(crate) fn replay_end_of(
    body: &Result<DurableBodyResult, DurableBodyError>,
    cursor: &ReplayCursor,
) -> ReplayEnd {
    let stopped_here = || match cursor.journal_replayed() {
        true => ReplayEnd::Matched,
        false => ReplayEnd::Differs(MoveDifference::JournalMismatch {
            step_seq: cursor.next_seq(),
        }),
    };
    match body {
        Ok(_) | Err(DurableBodyError::WorkflowFailed { .. }) => {
            match cursor.verify_body_return_complete() {
                Ok(()) => ReplayEnd::Matched,
                Err(mismatch) => match mismatch_in_replay(&mismatch, cursor.journal_replayed()) {
                    MismatchInReplay::Differs(difference) => ReplayEnd::Differs(difference),
                    MismatchInReplay::AfterReplay => ReplayEnd::Matched,
                },
            }
        }
        Err(DurableBodyError::Suspend(_) | DurableBodyError::CallDeferred { .. }) => {
            match cursor.journal_replayed() {
                true => ReplayEnd::Matched,
                false => ReplayEnd::Undecided,
            }
        }
        Err(
            DurableBodyError::Quarantine(_)
            | DurableBodyError::InvalidCall(_)
            | DurableBodyError::NewSegment(_),
        ) => stopped_here(),
        Err(
            DurableBodyError::VersionMoveRefused(_)
            | DurableBodyError::VersionMoveSuperseded
            | DurableBodyError::WakeUpTimeLimit { .. }
            | DurableBodyError::LostClaim
            | DurableBodyError::RunNotActive { .. }
            | DurableBodyError::RunAbsent
            | DurableBodyError::Broker(_)
            | DurableBodyError::DatabaseFailureOfCall { .. },
        ) => ReplayEnd::Undecided,
    }
}

/// Settles the move that a wake-up replays when its body ended without a new
/// call: a matched replay moves the run before the wake-up's end; a difference
/// becomes the body's end. Another wake-up's move, or none, passes through.
pub(crate) async fn settle_move_replay(
    ctx: &mut DurableContext,
    body: Result<DurableBodyResult, DurableBodyError>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let pair = match ctx.version_move {
        MoveReplay::Replaying(pair) => pair,
        MoveReplay::OwnVersion | MoveReplay::Moved => return body,
    };
    match replay_end_of(&body, &ctx.cursor) {
        ReplayEnd::Matched => {
            ctx.commit_version_move(pair).await?;
            body
        }
        ReplayEnd::Differs(difference) => Err(DurableBodyError::VersionMoveRefused(difference)),
        ReplayEnd::Undecided => body,
    }
}

impl DurableContext {
    /// The cursor's answer while the wake-up replays a pending version: a call
    /// that only reads its record passes; the first call that starts work (a
    /// new step, or the next attempt of an open inline or database step) moves
    /// the run first; a mismatch inside the recorded steps refuses the move.
    pub(in crate::durable) async fn advance_move_replay(
        &mut self,
        advanced: Result<ReplayDecision, ReplayMismatch>,
        pair: VersionPair,
    ) -> Result<ReplayDecision, DurableBodyError> {
        match advanced {
            Ok(decision) => {
                if let Some(step_seq) = decision.starts_work_at() {
                    self.move_before_work(pair, step_seq).await?;
                }
                Ok(decision)
            }
            Err(mismatch) => match mismatch_in_replay(&mismatch, self.cursor.journal_replayed()) {
                MismatchInReplay::Differs(difference) => {
                    Err(DurableBodyError::VersionMoveRefused(difference))
                }
                MismatchInReplay::AfterReplay => {
                    self.commit_version_move(pair).await?;
                    Err(self.replay_mismatch_error(mismatch))
                }
            },
        }
    }

    /// The body error of a mismatch that `new_segment` met: the call is
    /// synchronous, so it moves no run itself. While the wake-up replays a
    /// pending version, a mismatch inside the recorded steps refuses the move,
    /// and one after them is the new version's own: the body's end moves the
    /// run before its quarantine. Pure.
    pub(in crate::durable) fn new_segment_mismatch_error(
        &self,
        mismatch: ReplayMismatch,
    ) -> DurableBodyError {
        match self.version_move {
            MoveReplay::Replaying(_) => {}
            MoveReplay::OwnVersion | MoveReplay::Moved => {
                return self.replay_mismatch_error(mismatch)
            }
        }
        match mismatch_in_replay(&mismatch, self.cursor.journal_replayed()) {
            MismatchInReplay::Differs(difference) => {
                DurableBodyError::VersionMoveRefused(difference)
            }
            MismatchInReplay::AfterReplay => self.replay_mismatch_error(mismatch),
        }
    }

    /// Moves the run to the replayed version before its code writes at the
    /// step `step_seq`: what the code writes there belongs to the version that
    /// the run then has.
    ///
    /// Errors: recorded steps after `step_seq` that the code did not replay
    /// ([`DurableBodyError::VersionMoveRefused`] with
    /// [`MoveDifference::JournalMismatch`], nothing written; the wake-up's end
    /// refuses the move); those of [`Self::commit_version_move`].
    pub(in crate::durable) async fn move_before_work(
        &mut self,
        pair: VersionPair,
        step_seq: i32,
    ) -> Result<(), DurableBodyError> {
        match self.cursor.journal_replayed() {
            true => self.commit_version_move(pair).await,
            false => Err(DurableBodyError::VersionMoveRefused(
                MoveDifference::JournalMismatch { step_seq },
            )),
        }
    }

    /// Moves the run to the replayed version: one transaction under the
    /// wake-up's fence and lock X(R), the check of the buffered signals
    /// against the replayed version, the compare-and-swap on the pending
    /// version and the event "version moved". The frontier then checks its
    /// calls against the new version.
    ///
    /// Errors: a buffered signal whose name the replayed version does not
    /// accept ([`DurableBodyError::VersionMoveRefused`] with
    /// [`MoveDifference::BufferedSignalNotAccepted`], nothing written; the
    /// wake-up's end refuses the move); another move committed during the
    /// replay ([`DurableBodyError::VersionMoveSuperseded`], nothing written);
    /// a lost fence; a failed statement.
    async fn commit_version_move(&mut self, pair: VersionPair) -> Result<(), DurableBodyError> {
        let _phase = self.phase.enter(WakeUpPhase::PerennialDbCall);
        let deadline = self.database.work_deadline();
        let mut conn = self
            .database
            .for_a_transaction(&VERSION_MOVE_CHECKOUT, deadline)
            .await?;
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        let _fenced_run = self
            .lock_and_fence_resolving_in_tx(&mut tx, deadline)
            .await?;
        let buffered = read_signal_not_accepted_in(
            &mut tx,
            self.log,
            &self.leaves.signals_leaf,
            self.own_location(),
            pair.to_version_id,
            deadline,
        )
        .await?;
        match buffered {
            BufferedSignals::AllAccepted => {}
            BufferedSignals::NotAccepted { signal_name_id, .. } => {
                tx.roll_back(deadline).await?;
                let difference = MoveDifference::BufferedSignalNotAccepted { signal_name_id };
                return Err(DurableBodyError::VersionMoveRefused(difference));
            }
        }
        match self
            .swap_move_in(&mut tx, pair, MoveSwap::Move, deadline)
            .await?
        {
            Swap::Changed => {}
            Swap::PendingVersionChanged => {
                tx.roll_back(deadline).await?;
                return Err(DurableBodyError::VersionMoveSuperseded);
            }
        }
        let event = VersionMoveEvent::Moved {
            from_version_id: pair.from_version_id,
            to_version_id: pair.to_version_id,
        };
        let location = self.own_location();
        let moved_at = read_run_locked_clock_in(&mut tx, self.log, deadline).await?;
        insert_version_move_event_in(
            &mut tx,
            self.log,
            &self.leaves.events_leaf,
            location,
            &event,
            moved_at,
            deadline,
        )
        .await?;
        let meta = read_version_meta_in(&mut tx, self.log, pair.to_version_id, deadline).await?;
        tx.commit(deadline).await.map_err(BrokerError::from)?;
        self.version_meta = meta;
        self.version_move = MoveReplay::Moved;
        Ok(())
    }

    /// The compare-and-swap of a move's end on the fenced run row.
    async fn swap_move_in(
        &self,
        tx: &mut Transaction<'_>,
        pair: VersionPair,
        swap: MoveSwap,
        deadline: WorkDeadline,
    ) -> Result<Swap, BrokerError> {
        let set = match swap {
            MoveSwap::Move => "workflow_version_id = $3, pending_version_id = NULL",
            MoveSwap::Refuse => "pending_version_id = NULL",
        };
        let sql = format!(
            "UPDATE perennial.{} SET {set} \
             WHERE id = $1 AND retention_class_id = $2 AND pending_version_id = $3 \
             RETURNING id",
            self.leaves.run_leaf
        );
        let location = self.own_location();
        let rows = query_unnamed_in(
            tx,
            self.log,
            "version_move_swap_end",
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int4,
            ],
            &[
                &location.workflow_run_id,
                &location.retention_class_id,
                &pair.to_version_id,
            ],
            deadline,
        )
        .await?;
        Ok(match rows.len() {
            0 => Swap::PendingVersionChanged,
            _ => Swap::Changed,
        })
    }
}

/// What a move's end writes on the run row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MoveSwap {
    /// The run takes the replayed version.
    Move,
    /// The run keeps its version.
    Refuse,
}

/// Whether the compare-and-swap of a move's end changed the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Swap {
    Changed,
    /// Another move committed during the replay: nothing of this one is written.
    PendingVersionChanged,
}

/// Reads the facts of the version that the run moved to.
///
/// Errors: a failed statement; no row of a version that the run's row names
/// ([`BrokerError::ReadContract`]).
async fn read_version_meta_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_version_id: i32,
    deadline: WorkDeadline,
) -> Result<VersionMeta, BrokerError> {
    let statement = READ_VERSION_META
        .bind()
        .value(&workflow_version_id)
        .finish();
    let row = first_row(query_in(tx, log, &statement, deadline).await?).ok_or_else(|| {
        let subject = format!("workflow version {workflow_version_id}, which a run moved to,");
        ContractBreach::row_missing(subject, "perennial_workflow_versions")
    })?;
    Ok(VersionMeta {
        workflow_id: column(&row, &READ_VERSION_META, "workflow_id")?,
        workflow_version_id,
        workflow_name: column(&row, &READ_VERSION_META, "workflow_name")?,
    })
}

/// A move whose replay did not end with the run moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::durable) enum UnsettledMove {
    /// The replay differs: clear the move, yield to the run's own version.
    Refused(MoveDifference),
    /// Another move committed during the replay: nothing to write.
    Superseded,
}

/// Ends the wake-up of a refused or superseded move: the refusal's
/// transaction (the fence, the compare-and-swap, the event), then the yield,
/// whose release takes the entry to the route of the run's version. Errors: a
/// failed statement.
pub(in crate::durable) async fn end_wake_up_of_unsettled_move(
    ctx: &DurableContext,
    unsettled: UnsettledMove,
    steps_recorded: i32,
) -> Result<DurableTurnOutcome, BrokerError> {
    let outcome = match unsettled {
        UnsettledMove::Superseded => DurableTurnOutcome::VersionMoveSuperseded { steps_recorded },
        UnsettledMove::Refused(difference) => {
            let pair = match ctx.version_move {
                MoveReplay::Replaying(pair) => pair,
                MoveReplay::OwnVersion | MoveReplay::Moved => panic!(
                    "workflow run {}: a version move refused in a wake-up that replays no move",
                    ctx.workflow_run_id()
                ),
            };
            match refuse_move(ctx, pair, difference, steps_recorded).await? {
                RefusalWrite::Refused => DurableTurnOutcome::VersionMoveRefused {
                    difference,
                    steps_recorded,
                },
                RefusalWrite::Superseded => {
                    DurableTurnOutcome::VersionMoveSuperseded { steps_recorded }
                }
                RefusalWrite::Fenced(outcome) => return Ok(outcome),
            }
        }
    };
    let claim = ctx.wake_up.claimed_facts("yield an unsettled version move");
    let request = YieldWakeUpRequest {
        workflow_run_id: ctx.wake_up.workflow_run_id(),
        retention_class_id: ctx.wake_up.retention_class_id(),
        worker_id: claim.begun.worker_id,
        claim_generation: claim.begun.claim_generation,
        steps_recorded,
        next_route_id: None,
    };
    let pool = match ctx.database.pool_to_write(RunWrite::EndOfWakeUp).await {
        Ok(pool) => pool,
        Err(not_begun) => return not_begun.into_turn_end(),
    };
    let released = yield_wake_up(pool, ctx.log, &request).await?;
    turn_outcome_of_release(claim.begun, released, outcome)
}

/// What the refusal's transaction wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RefusalWrite {
    /// The move is cleared; the wake-up yields.
    Refused,
    /// Another move committed during the replay: nothing written.
    Superseded,
    /// The fence failed: the wake-up ends with this outcome, nothing written.
    Fenced(DurableTurnOutcome),
}

/// The refusal's transaction: under the fence, the compare-and-swap that
/// clears the replayed move and the event "version move refused".
async fn refuse_move(
    ctx: &DurableContext,
    pair: VersionPair,
    difference: MoveDifference,
    steps_recorded: i32,
) -> Result<RefusalWrite, BrokerError> {
    let deadline = ctx.database.work_deadline();
    let checkout = &VERSION_MOVE_CHECKOUT;
    let mut conn = match ctx.database.for_a_transaction(checkout, deadline).await {
        Ok(conn) => conn,
        Err(not_begun) => return not_begun.into_turn_end().map(RefusalWrite::Fenced),
    };
    let mut tx = match conn.begin(IsolationLevel::ReadCommitted, deadline).await {
        Ok(tx) => tx,
        Err(not_begun) => return not_begun.into_turn_end().map(RefusalWrite::Fenced),
    };
    match ctx.lock_and_fence_in_tx(&mut tx, deadline).await {
        Ok(_fenced_run) => {}
        Err(DurableBodyError::Broker(err)) => return Err(err),
        Err(DurableBodyError::RunAbsent) => {
            // A leaf that is gone aborted the transaction.
            let _rolled_back: Result<(), BrokerError> = tx.roll_back(deadline).await;
            return Ok(RefusalWrite::Fenced(DurableTurnOutcome::RunAbsent));
        }
        Err(DurableBodyError::RunNotActive { state }) => {
            tx.roll_back(deadline).await?;
            let outcome = settle_run_not_active(ctx, state, steps_recorded).await?;
            return Ok(RefusalWrite::Fenced(outcome));
        }
        Err(DurableBodyError::LostClaim) => {
            tx.roll_back(deadline).await?;
            return Ok(RefusalWrite::Fenced(DurableTurnOutcome::LostClaim));
        }
        Err(
            unexpected @ (DurableBodyError::Suspend(_)
            | DurableBodyError::Quarantine(_)
            | DurableBodyError::NewSegment(_)
            | DurableBodyError::WorkflowFailed { .. }
            | DurableBodyError::InvalidCall(_)
            | DurableBodyError::WakeUpTimeLimit { .. }
            | DurableBodyError::CallDeferred { .. }
            | DurableBodyError::VersionMoveRefused(_)
            | DurableBodyError::VersionMoveSuperseded
            | DurableBodyError::DatabaseFailureOfCall { .. }),
        ) => panic!(
            "workflow run {}: the fence of a version move refusal gave {unexpected}, which a \
             fence never gives",
            ctx.workflow_run_id()
        ),
    }
    match write_refusal_in_tx(ctx, &mut tx, pair, difference, deadline).await? {
        Swap::PendingVersionChanged => {
            tx.roll_back(deadline).await?;
            Ok(RefusalWrite::Superseded)
        }
        Swap::Changed => {
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            Ok(RefusalWrite::Refused)
        }
    }
}

/// In the refusal's transaction: the compare-and-swap that clears the move,
/// and the refused event when it changed the run.
async fn write_refusal_in_tx(
    ctx: &DurableContext,
    tx: &mut Transaction<'_>,
    pair: VersionPair,
    difference: MoveDifference,
    deadline: WorkDeadline,
) -> Result<Swap, BrokerError> {
    match ctx
        .swap_move_in(tx, pair, MoveSwap::Refuse, deadline)
        .await?
    {
        Swap::Changed => {}
        Swap::PendingVersionChanged => return Ok(Swap::PendingVersionChanged),
    }
    let event = VersionMoveEvent::Refused {
        from_version_id: pair.from_version_id,
        to_version_id: pair.to_version_id,
        difference,
    };
    let location = ctx.own_location();
    let refused_at = read_run_locked_clock_in(tx, ctx.log, deadline).await?;
    insert_version_move_event_in(
        tx,
        ctx.log,
        &ctx.leaves.events_leaf,
        location,
        &event,
        refused_at,
        deadline,
    )
    .await?;
    Ok(Swap::Changed)
}

#[cfg(test)]
mod work_tests;
