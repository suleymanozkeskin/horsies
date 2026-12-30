//! The end of a task of an isolated slot whose child was lost, before and
//! after its body returned with work left on its loop.

use std::sync::Arc;

use tokio::sync::oneshot;

use super::{
    Answer, AttemptEnd, BodyReturn, CancelledEnd, ChildExit, ChildLost, IsolatedOccupant,
    LossCause, LossTrigger, PoolBoard, ProcessId, TaskAnswer, TaskTimeoutMicros, TimeoutSeen,
};
use crate::worker::cancel_router::StopCause;
use crate::worker::executor::protocol::BodyEnd;
use crate::worker::executor::slots::scripted::{layout, ok_envelope, started_at};
use crate::worker::executor::supervisor::{PartialFrame, ReapedExit};
use perennial_core_model::catalog::ChildProcessExitKind;
use perennial_core_model::core::lifecycle::ExitFacts;
use perennial_core_model::events::LostClaimEnd;

fn lost(cause: LossCause, exit: ChildExit) -> ChildLost {
    ChildLost {
        cause,
        exit,
        partial: PartialFrame::NoneAtHand,
        pid: ProcessId::new(4242).unwrap(),
    }
}

/// The task of these tests on its child, which finished two before it.
fn occupant() -> IsolatedOccupant {
    IsolatedOccupant {
        task_id: uuid::Uuid::from_u128(7),
        occupants_done: 2,
    }
}

/// The answer of a task in flight, not answered yet.
fn open_answer() -> TaskAnswer {
    let (sender, _receiver) = oneshot::channel();
    TaskAnswer::new(
        Answer::new(sender),
        occupant(),
        Arc::new(PoolBoard::new(layout(1, 0, 0))),
    )
}

/// The end of the task of `answer` when a slot defect lost its child, whose
/// final loss is `lost`.
fn end_at(answer: &TaskAnswer, lost: &ChildLost) -> AttemptEnd {
    answer.end_at_slot_defect().of(answer.occupant, lost)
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

    let end = end_at(&open_answer(), &died);

    let AttemptEnd::LostWithChild(share) = end else {
        panic!("the end of a lost child is its exit: {end:?}");
    };
    let exit = share.exit();
    assert_eq!(share.task_run_id(), uuid::Uuid::from_u128(7));
    assert_eq!(
        exit.execution_mode,
        perennial_core_model::core::task::execution::ExecutionMode::Isolated
    );
    assert_eq!(exit.occupants_done, 2);
    assert_eq!(
        exit.trigger,
        crate::worker::probation::ChildExitTrigger::UnexpectedDeath {
            exit_facts: ExitFacts {
                kind: ChildProcessExitKind::OsSignal,
                value: Some(11),
            },
        }
    );
    assert_eq!(exit.occupants.len(), 1);
}

/// Python `TestHandle::test_a_loss_after_the_return_keeps_what_the_body_returned`
/// (a slot defect, exit 3) and `TestDeadline::test_an_answered_loss_after_the_return_is_never_timed_out`:
/// after the body returned with work left, every loss of the child ends the
/// task with what the body returned, never with the crash path or a timeout.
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
        lost(LossCause::KilledByParent, ChildExit::ExitUnknown),
    ] {
        let mut answer = open_answer();
        answer.body_returned(returned.clone());

        assert_eq!(end_at(&answer, &loss), returned, "{loss}");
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
    let AttemptEnd::LostWithChild(share) = end_at(&cancelled, &killed) else {
        panic!("a stopped run of a lost child is an occupant of its exit");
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
    assert_eq!(end_at(&returned_first, &killed), returned);
}

/// The end of the task when its child is lost after the slot sent the stop
/// for `cause`, whose final loss is `lost`.
fn stopped_end(cause: StopCause, lost: &ChildLost) -> AttemptEnd {
    super::stopped_run_at_loss(cause, LossTrigger::OfCause, LostClaimEnd::ChildLost)
        .of(occupant(), lost)
}

/// A stopped run whose child died before the child reported the end is the
/// stop-requested occupant of the exit with the trigger of the death (an
/// unexplained death of a reused child: code 16, cancelled by its row's
/// end), also when the exit was never seen; the stop of a lost claim ends as
/// a lost claim whatever the exit.
#[test]
fn a_stopped_run_whose_child_died_ends_with_the_code_of_the_death() {
    let died = lost(
        LossCause::ChildDied,
        ChildExit::Reaped(ReapedExit::KilledBySignal(11)),
    );
    let end = stopped_end(StopCause::OperatorCancel, &died);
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
            task_run_id: occupant().task_id,
            task_name_id: 1,
            task_name: "app.tasks.stopped".to_owned(),
            attempt: 1,
            max_attempts: 3,
            current_suspect_count: 0,
            stuck: crate::worker::probation::AttemptStuck::NotStuck,
            is_stop_requested: true,
            own_timeout_passed: false,
        }],
    );
    let verdict = &classified.verdicts[0];
    assert_eq!(
        verdict.seat_end,
        perennial_core_model::catalog::SeatEndCode::LostInReusedChildProcess
    );
    assert!(
        !verdict.retry_eligible_by_state,
        "a stopped run never retries"
    );

    let unseen = lost(LossCause::ChildDied, ChildExit::ExitUnknown);
    let AttemptEnd::LostWithChild(share) = stopped_end(StopCause::RunCancel, &unseen) else {
        panic!("a stopped run of a dead child is an occupant of its exit");
    };
    assert!(share.exit().occupants[0].is_stop_requested);
    assert_eq!(
        share.exit().trigger,
        crate::worker::probation::ChildExitTrigger::UnexpectedDeath {
            exit_facts: ExitFacts {
                kind: ChildProcessExitKind::NotSeen,
                value: None,
            },
        }
    );
    assert_eq!(
        stopped_end(StopCause::ClaimLost, &died),
        AttemptEnd::ClaimLost(LostClaimEnd::ChildLost)
    );
}

/// The end of a task whose deadline passed is its timeout. It names an exit
/// of the killed child that was not seen until its seat lease ended; an end
/// after a stop whose child the worker killed is the same with both exits.
#[test]
fn a_timeout_names_the_exit_that_was_not_seen() {
    let timeout = TaskTimeoutMicros::new(1_000_000).expect("a timeout");
    let killed = ChildExit::Reaped(ReapedExit::KilledBySignal(9));
    for (exit, expected) in [
        (killed, TimeoutSeen::AtKill),
        (ChildExit::ReapedElsewhere, TimeoutSeen::AtKill),
        (ChildExit::ExitUnknown, TimeoutSeen::AtKillExitNotSeen),
    ] {
        let lost = lost(LossCause::KilledByParent, exit);
        let AttemptEnd::TimedOut { seen, .. } =
            super::timeout_end(Some(timeout)).of(occupant(), &lost)
        else {
            panic!("a passed deadline is a timeout");
        };
        assert_eq!(seen, expected, "{exit:?}");
        assert_eq!(
            super::killed_after_stop(StopCause::OperatorCancel).of(occupant(), &lost),
            AttemptEnd::Cancelled(CancelledEnd::ChildKilled)
        );
    }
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

    assert_eq!(
        end_at(&stopped, &killed),
        AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled)
    );
}

/// A child that said it ends itself is replaced by its exit code: the
/// core-stopped code is `CoreStopped`, the memory-limit code is
/// `MemoryLimit`; the exit code 1 of an isolated child after a start
/// refused for good, and an exit not seen, are a child that died.
#[test]
fn a_child_that_ends_itself_is_replaced_by_its_exit_code() {
    use super::own_end_reason;
    use crate::worker::executor::protocol::{CORE_STOPPED_EXIT_CODE, MEMORY_LIMIT_EXIT_CODE};
    use perennial_core_telemetry::telemetry::labels::ReplaceReason;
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
    use perennial_core_telemetry::telemetry::labels::ReplaceReason;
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
