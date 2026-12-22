//! The end of a wake-up that does not run the body after phase 1.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::deferred_call::yield_at_once;
use super::*;

/// How a wake-up ends that does not run the body after phase 1.
#[derive(Debug)]
pub(super) enum EndAfterPhase1 {
    /// It quarantines the run.
    Quarantine(Box<QuarantineDetail>),
    /// It yields: phase 1 left items in the inbox for want of room. An item that it
    /// left can change a due time, the drain and the body, so the next wake-up, due
    /// at once, goes on with the items first.
    ItemsLeft,
    /// It suspends: the run is paused.
    Paused,
    /// It drains the run, which is in its ending.
    Ending,
    /// It suspends at the open wait of the step `step_seq`, at which the body stands.
    /// The items of this wake-up gave that wait no answer: the body would replay up
    /// to the wait and suspend there again.
    StaysAtItsWait {
        step_seq: i32,
        reason: DurableSuspendReason,
        due_at: Option<DateTime<Utc>>,
    },
}

/// The wake-up that ends, and the run as phase 1 left it.
pub(super) struct TurnAfterPhase1<'a> {
    pub(super) pool: &'a CorePool,
    pub(super) log: StatementLog,
    pub(super) leaves: &'a LeafNames,
    pub(super) begun: &'a BegunWakeUp,
    pub(super) options: &'a DurableRunOptions,
    pub(super) run: &'a DurableRunRow,
    pub(super) steps: &'a [RecordedStepRow],
    /// The steps that the whole wake-up recorded.
    pub(super) steps_recorded: i32,
}

/// Ends the wake-up of `turn` as `end` says, in a transaction of its own after the
/// commit of phase 1.
///
/// Errors: a statement failed; the outcome of its transaction can be unknown.
pub(super) async fn end_after_phase1(
    turn: &TurnAfterPhase1<'_>,
    end: EndAfterPhase1,
) -> Result<DurableTurnOutcome, BrokerError> {
    let _db_phase = turn.options.phase.enter(WakeUpPhase::HorsiesDbCall);
    match end {
        EndAfterPhase1::Quarantine(detail) => quarantine_after_phase1(turn, &detail).await,
        EndAfterPhase1::ItemsLeft => {
            yield_at_once(turn.pool, turn.log, turn.begun, turn.steps_recorded).await
        }
        EndAfterPhase1::Paused => suspend_paused_run(turn).await,
        EndAfterPhase1::Ending => {
            let drain = drive_ending_drain(
                turn.pool,
                turn.log,
                turn.leaves,
                turn.begun,
                turn.steps,
                turn.options.codec.as_ref(),
                turn.steps_recorded,
                Some(&turn.options.notice_pump),
            );
            Box::pin(drain).await
        }
        EndAfterPhase1::StaysAtItsWait {
            step_seq,
            reason,
            due_at,
        } => {
            let suspended = DurableSuspendSignal {
                step_seq,
                wake_up_generation: Some(turn.begun.claim_generation),
                reason,
                next_due_at: due_at,
            };
            suspend_at_the_wait(turn, &suspended).await
        }
    }
}

/// Quarantines the run with the defect `detail`, which phase 1 found.
///
/// Panics (a defect): the quarantine kept the state of the run. Phase 1 read it under
/// the claim of this wake-up in a state that a quarantine takes.
async fn quarantine_after_phase1(
    turn: &TurnAfterPhase1<'_>,
    detail: &QuarantineDetail,
) -> Result<DurableTurnOutcome, BrokerError> {
    let written = quarantine_durable_run(
        turn.pool,
        turn.log,
        turn.begun,
        detail,
        turn.steps_recorded,
        Some(&turn.options.notice_pump),
    )
    .await?;
    if let QuarantineWrite::StateKept(state) = written {
        panic!(
            "phase-1 quarantine of {:?} kept state {state:?}",
            detail.reason()
        );
    }
    Ok(DurableTurnOutcome::Quarantined {
        reason: detail.reason(),
        steps_recorded: turn.steps_recorded,
    })
}

/// Suspends the wake-up of a paused run until its next timer: the due time of an open
/// step, or the end window of the run.
async fn suspend_paused_run(turn: &TurnAfterPhase1<'_>) -> Result<DurableTurnOutcome, BrokerError> {
    let open_step_due = turn
        .steps
        .iter()
        .filter(|step| !step.state.is_ended())
        .filter_map(|step| step.due_at)
        .min();
    let next_due_at = earliest_due(open_step_due, turn.run.end_window_ends_at);
    let request = SuspendWakeUpRequest {
        workflow_run_id: turn.begun.workflow_run_id,
        retention_class_id: turn.begun.retention_class_id,
        worker_id: turn.begun.worker_id,
        claim_generation: turn.begun.claim_generation,
        steps_recorded: turn.steps_recorded,
        next_due_at,
        next_route_id: None,
    };
    let released = suspend_wake_up(turn.pool, turn.log, &request).await?;
    let suspended = DurableTurnOutcome::Suspend {
        steps_recorded: turn.steps_recorded,
        next_due_at,
    };
    turn_outcome_of_release(turn.begun, released, suspended)
}

/// Ends the wake-up as the body would end it at its open wait `suspended`.
async fn suspend_at_the_wait(
    turn: &TurnAfterPhase1<'_>,
    suspended: &DurableSuspendSignal,
) -> Result<DurableTurnOutcome, BrokerError> {
    let facts = SuspendFacts {
        steps_recorded: turn.steps_recorded,
        next_due_at: earliest_due(suspended.next_due_at, turn.run.end_window_ends_at),
        before_inline_retry: false,
    };
    suspend_or_linger(
        turn.pool,
        turn.log,
        &turn.leaves.steps_leaf,
        turn.begun,
        turn.options.linger,
        suspended,
        facts,
    )
    .await
}
