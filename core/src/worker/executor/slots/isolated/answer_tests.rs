//! The end of a task of an isolated slot whose child was lost, before and
//! after its body returned with work left on its loop.

use tokio::sync::oneshot;

use super::{
    Answer, AttemptEnd, BodyReturn, CancelledEnd, ChildExit, ChildLost, IsolatedOccupant,
    LossCause, ProcessId, TaskAnswer,
};
use crate::events::LostClaimEnd;
use crate::worker::cancel_router::StopCause;
use crate::worker::executor::protocol::BodyEnd;
use crate::worker::executor::slots::scripted::{ok_envelope, started_at};
use crate::worker::executor::supervisor::{PartialFrame, ReapedExit};

fn lost(cause: LossCause, exit: ChildExit) -> ChildLost {
    ChildLost {
        cause,
        exit,
        partial: PartialFrame::NoneAtHand,
        pid: ProcessId::new(4242).unwrap(),
    }
}

/// The answer of a task in flight, not answered yet.
fn open_answer() -> TaskAnswer {
    let (sender, _receiver) = oneshot::channel();
    TaskAnswer::new(
        Answer::new(sender),
        IsolatedOccupant {
            task_id: uuid::Uuid::from_u128(7),
            occupants_done: 2,
        },
    )
}

/// A child lost before the body returned ends the task with the exit of
/// its child: one report with the task as its one occupant, the child's
/// finished tasks, and the trigger of the loss.
#[test]
fn a_loss_before_the_return_ends_the_task_with_the_exit_of_its_child() {
    let died = lost(
        LossCause::ChildDied,
        ChildExit::Reaped(ReapedExit::KilledBySignal(11)),
    );

    let (_answer, end) = open_answer()
        .open_at_loss(&died)
        .expect("the answer is still open");

    let AttemptEnd::LostWithChild(share) = end else {
        panic!("the end of a lost child is its exit: {end:?}");
    };
    let exit = share.exit();
    assert_eq!(share.task_run_id(), uuid::Uuid::from_u128(7));
    assert_eq!(
        exit.execution_mode,
        crate::broker::registries::ExecutionMode::Isolated
    );
    assert_eq!(exit.occupants_done, 2);
    assert_eq!(
        exit.trigger,
        crate::worker::probation::ChildExitTrigger::UnexpectedDeath {
            exit_facts: crate::core::lifecycle::ExitFacts {
                kind: crate::catalog::ChildProcessExitKind::OsSignal,
                value: Some(11),
            },
        }
    );
    assert_eq!(exit.occupants.len(), 1);
}

/// Python `TestHandle::test_a_loss_after_the_return_keeps_what_the_body_returned`
/// (a slot defect, exit 3) and `TestDeadline::test_an_answered_loss_after_the_return_is_never_timed_out`:
/// after the body returned with work left, every loss of the child whose
/// exit is seen ends the task with what the body returned, never with the
/// crash path or a timeout.
#[test]
fn a_loss_after_the_return_keeps_what_the_body_returned() {
    let returned = AttemptEnd::returned(BodyReturn {
        end: BodyEnd::Result(ok_envelope(7)),
        started_at: started_at(),
    })
    .into_attempt();
    for loss in [
        lost(
            LossCause::SlotDefect,
            ChildExit::Reaped(ReapedExit::ExitedWith(3)),
        ),
        lost(
            LossCause::KilledByParent,
            ChildExit::Reaped(ReapedExit::KilledBySignal(9)),
        ),
        lost(
            LossCause::ChildDied,
            ChildExit::Reaped(ReapedExit::ExitedWith(3)),
        ),
        lost(
            LossCause::ProtocolViolation,
            ChildExit::Reaped(ReapedExit::ExitedWith(0)),
        ),
    ] {
        let mut answer = open_answer();
        answer.body_returned(returned.clone());

        let (_answer, end) = answer
            .open_at_loss(&loss)
            .expect("the answer is still open");

        assert_eq!(end, returned, "{loss}");
    }
}

/// After the slot sent the cancel of a stop request, a defect or a loss
/// before the body returned ends the task as the stop-requested occupant of
/// the exit of its child, with the trigger of the loss (the end of its row
/// then cancels it with the code of the loss, never with seat end 20); a
/// return that came first keeps what the body returned.
#[test]
fn a_loss_after_the_cancel_is_the_stop_requested_occupant_of_the_exit_unless_the_body_returned_first(
) {
    let killed = lost(
        LossCause::SlotDefect,
        ChildExit::Reaped(ReapedExit::KilledBySignal(9)),
    );
    let mut cancelled = open_answer();
    cancelled.cancel_sent(StopCause::OperatorCancel);
    let (_answer, end) = cancelled
        .open_at_loss(&killed)
        .expect("the answer is still open");
    let AttemptEnd::LostWithChild(share) = end else {
        panic!("a stopped run of a lost child is an occupant of its exit: {end:?}");
    };
    let exit = share.exit();
    assert!(exit.occupants[0].is_stop_requested);
    assert!(matches!(
        exit.trigger,
        crate::worker::probation::ChildExitTrigger::SeatDefect { .. }
    ));

    let returned = AttemptEnd::returned(BodyReturn {
        end: BodyEnd::Result(ok_envelope(7)),
        started_at: started_at(),
    })
    .into_attempt();
    let mut returned_first = open_answer();
    returned_first.body_returned(returned.clone());
    returned_first.cancel_sent(StopCause::OperatorCancel);
    let (_answer, end) = returned_first
        .open_at_loss(&killed)
        .expect("the answer is still open");
    assert_eq!(end, returned);
}

/// A stopped run whose child died before the child reported the end is the
/// stop-requested occupant of the exit with the trigger of the death (an
/// unexplained death of a reused child: code 16, cancelled by its row's
/// end); with the exit not seen it ends cancelled at once; the stop of a
/// lost claim ends as a lost claim whatever the exit.
#[test]
fn a_stopped_run_whose_child_died_ends_with_the_code_of_the_death() {
    let occupant = IsolatedOccupant {
        task_id: uuid::Uuid::from_u128(7),
        occupants_done: 2,
    };
    let died = lost(
        LossCause::ChildDied,
        ChildExit::Reaped(ReapedExit::KilledBySignal(11)),
    );
    let end = super::stopped_run_at_loss(
        occupant,
        StopCause::OperatorCancel,
        super::trigger_of_loss(&died),
        &died,
        LostClaimEnd::ChildLost,
    );
    let AttemptEnd::LostWithChild(share) = end else {
        panic!("a stopped run of a dead child is an occupant of its exit: {end:?}");
    };
    let exit = share.exit();
    assert_eq!(exit.occupants_done, 2);
    assert!(exit.occupants[0].is_stop_requested);
    assert!(matches!(
        exit.trigger,
        crate::worker::probation::ChildExitTrigger::UnexpectedDeath { .. }
    ));
    let classified = crate::worker::probation::classify_child_exit(
        exit.execution_mode,
        exit.occupants_done,
        exit.trigger,
        &[crate::worker::probation::ChildOccupantFacts {
            task_run_id: occupant.task_id,
            task_name_id: 1,
            task_name: "app.tasks.stopped".to_owned(),
            attempt: 1,
            max_attempts: 3,
            current_suspect_count: 0,
            is_stuck: false,
            is_stop_requested: true,
            own_timeout_passed: false,
        }],
    );
    let verdict = &classified.verdicts[0];
    assert_eq!(
        verdict.seat_end,
        crate::catalog::SeatEndCode::LostInReusedChildProcess
    );
    assert!(
        !verdict.retry_eligible_by_state,
        "a stopped run never retries"
    );

    let unseen = lost(LossCause::ChildDied, ChildExit::ExitUnknown);
    assert_eq!(
        super::stopped_run_at_loss(
            occupant,
            StopCause::RunCancel,
            super::trigger_of_loss(&unseen),
            &unseen,
            LostClaimEnd::ChildLost,
        ),
        AttemptEnd::Cancelled(CancelledEnd::ChildLost)
    );
    assert_eq!(
        super::stopped_run_at_loss(
            occupant,
            StopCause::ClaimLost,
            super::trigger_of_loss(&died),
            &died,
            LostClaimEnd::ChildLost,
        ),
        AttemptEnd::ClaimLost(LostClaimEnd::ChildLost)
    );
}

/// After the slot sent the stop of a lost claim, a defect or a loss before
/// the body returned ends the task as a lost claim whose child was killed:
/// the claim is lost, so nothing is written for it.
#[test]
fn a_loss_after_the_stop_of_a_lost_claim_is_a_lost_claim_end() {
    let killed = lost(
        LossCause::SlotDefect,
        ChildExit::Reaped(ReapedExit::KilledBySignal(9)),
    );
    let mut stopped = open_answer();
    stopped.cancel_sent(StopCause::ClaimLost);

    let (_answer, end) = stopped
        .open_at_loss(&killed)
        .expect("the answer is still open");

    assert_eq!(end, AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled));
}

/// A child that said it ends itself is replaced by its exit code: the
/// core-stopped code is `CoreStopped`, the memory-limit code is
/// `MemoryLimit`; the exit code 1 of an isolated child after a start
/// refused for good, and an exit not seen, are a child that died.
#[test]
fn a_child_that_ends_itself_is_replaced_by_its_exit_code() {
    use super::own_end_reason;
    use crate::telemetry::labels::ReplaceReason;
    use crate::worker::executor::protocol::{CORE_STOPPED_EXIT_CODE, MEMORY_LIMIT_EXIT_CODE};
    for (exit, reason) in [
        (
            ChildExit::Reaped(ReapedExit::ExitedWith(CORE_STOPPED_EXIT_CODE)),
            ReplaceReason::CoreStopped,
        ),
        (
            ChildExit::Reaped(ReapedExit::ExitedWith(MEMORY_LIMIT_EXIT_CODE)),
            ReplaceReason::MemoryLimit,
        ),
        (
            ChildExit::Reaped(ReapedExit::ExitedWith(1)),
            ReplaceReason::ChildDied,
        ),
        (ChildExit::ExitUnknown, ReplaceReason::ChildDied),
    ] {
        assert_eq!(own_end_reason(exit), reason, "{exit:?}");
    }
}

/// A child killed at the end of the grace of the stop of a lost claim is
/// replaced for the lost claim, and at the end of the grace of an operator
/// cancel as killed by the worker; a deadline that came first is the
/// deadline for either stop.
#[test]
fn a_kill_at_the_grace_of_a_lost_claim_is_replaced_for_the_lost_claim() {
    use super::CancelBound;
    use crate::telemetry::labels::ReplaceReason;
    let now = tokio::time::Instant::now();
    let lost = StopCause::ClaimLost;
    for (bound, cause, reason) in [
        (CancelBound::GraceEnd(now), lost, ReplaceReason::ClaimLost),
        (
            CancelBound::GraceEnd(now),
            StopCause::OperatorCancel,
            ReplaceReason::KilledByParent,
        ),
        (CancelBound::Deadline(now), lost, ReplaceReason::AtDeadline),
        (
            CancelBound::Deadline(now),
            StopCause::OperatorCancel,
            ReplaceReason::AtDeadline,
        ),
    ] {
        assert_eq!(bound.replace_reason(cause), reason, "{bound:?} {cause:?}");
    }
}
