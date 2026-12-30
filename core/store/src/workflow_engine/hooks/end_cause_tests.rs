//! Pure tests of the end cause: every state change cause of a run's ending
//! event, a run's direct end, and each end of a task step's task run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::end_cause::{
    ending_event_cause, run_end_cause, task_run_end_cause, EndingEventCause, FailCommandIssuer,
    ResolvedEndCause, RunEndingEvent,
};
use perennial_core_model::catalog::{
    AttemptEndedBy, CancelCause, DeadlineCause, RunEndKind, WorkflowStateChangeCause,
};

fn run() -> Uuid {
    Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0009)
}

/// The end kind and the cause that a run gets when its ending event names
/// `cause`; `None` for a cause that ends nothing. A return ends a run
/// completed or failed: the table gives the completed end, and the test
/// checks the failed one.
fn expected_end(cause: WorkflowStateChangeCause) -> Option<(RunEndKind, ResolvedEndCause)> {
    use ResolvedEndCause as R;
    use WorkflowStateChangeCause as S;
    let failed_by = |issuer| R::FailedByCommand {
        issuer,
        reason: "why".to_owned(),
    };
    match cause {
        S::PausedByOperator
        | S::PausedByParent
        | S::PausedByRun
        | S::ResumedByOperator
        | S::ResumedByParent
        | S::ResumedByRun
        | S::UnblockedByOperator
        | S::UnblockedByRun
        | S::QuarantineLiftedByOperatorCancel
        | S::QuarantineLiftedByRunCancel
        | S::Ended => None,
        S::EndingByReturn => Some((RunEndKind::Completed, R::NoCause)),
        S::EndingByOperatorFail => {
            Some((RunEndKind::Failed, failed_by(FailCommandIssuer::Operator)))
        }
        S::EndingByRunFail => Some((RunEndKind::Failed, failed_by(FailCommandIssuer::Run))),
        S::EndingByOperatorCancel => Some(cancelled(CancelCause::CancelledByOperator)),
        S::EndingByParentCancel => Some(cancelled(CancelCause::CancelledByParent)),
        S::EndingByRunCancel => Some(cancelled(CancelCause::CancelledByRun)),
        S::EndingByCodeAfterEndRequest => Some(cancelled(CancelCause::EndRequestAcceptedByCode)),
        S::EndingByEndWindow => Some(cancelled(CancelCause::EndWindowPassed)),
        S::EndingByEndWindowWhileQueuePaused => {
            Some(cancelled(CancelCause::EndWindowPassedWhileQueuePaused))
        }
        S::EndingByEndWindowWaitingForLimitPlace => {
            Some(cancelled(CancelCause::EndWindowPassedWaitingForLimitPlace))
        }
        S::RefusedByRunLimit => Some(cancelled(CancelCause::RefusedByRunLimit)),
        S::EndingByDeadline => Some(expired(DeadlineCause::WorkflowRunDeadlinePassed)),
        S::EndingByDeadlineWhileQueuePaused => Some(expired(
            DeadlineCause::WorkflowRunDeadlinePassedWhileQueuePaused,
        )),
        S::EndingByDeadlineWaitingForLimitPlace => Some(expired(
            DeadlineCause::WorkflowRunDeadlinePassedWaitingForLimitPlace,
        )),
    }
}

const fn cancelled(cause: CancelCause) -> (RunEndKind, ResolvedEndCause) {
    (RunEndKind::Cancelled, ResolvedEndCause::Cancel(cause))
}

const fn expired(cause: DeadlineCause) -> (RunEndKind, ResolvedEndCause) {
    (
        RunEndKind::DeadlinePassed,
        ResolvedEndCause::Deadline(cause),
    )
}

fn recorded(cause: EndingEventCause) -> RunEndingEvent {
    RunEndingEvent::Recorded {
        cause,
        reason: Some("why".to_owned()),
    }
}

#[test]
fn every_state_change_cause_names_an_end_or_nothing_and_each_ending_gives_the_api_cause_of_its_end()
{
    let mut endings = 0;
    for cause in WorkflowStateChangeCause::ALL {
        let expected = expected_end(cause);
        let ending = ending_event_cause(cause);
        assert_eq!(ending.is_some(), expected.is_some(), "{cause:?}");
        let (Some(ending), Some((end, resolved))) = (ending, expected) else {
            continue;
        };
        endings += 1;
        assert_eq!(
            run_end_cause(run(), end, recorded(ending)),
            Ok(resolved),
            "{cause:?}"
        );
    }
    assert_eq!(endings, 14, "the causes that move a run toward its end");
    let returned = recorded(EndingEventCause::RunsOwnEnd);
    assert_eq!(
        run_end_cause(run(), RunEndKind::Failed, returned),
        Ok(ResolvedEndCause::StoredError),
        "a return that ends the run failed: its stored error"
    );
}

#[test]
fn a_direct_end_is_completed_with_no_cause_failed_by_its_stored_error_or_cancelled_by_an_accepted_end_request(
) {
    let direct = |end| run_end_cause(run(), end, RunEndingEvent::DirectEnd);
    assert_eq!(direct(RunEndKind::Completed), Ok(ResolvedEndCause::NoCause));
    assert_eq!(
        direct(RunEndKind::Failed),
        Ok(ResolvedEndCause::StoredError)
    );
    assert_eq!(
        direct(RunEndKind::Cancelled),
        Ok(ResolvedEndCause::Cancel(
            CancelCause::EndRequestAcceptedByCode
        ))
    );
}

/// An end that no end path writes (a direct expired end, an ending cause of
/// another end kind, a fail command with no reason) is refused with its run.
#[test]
fn a_run_end_that_no_end_path_writes_is_refused_with_its_run() {
    let no_reason = RunEndingEvent::Recorded {
        cause: EndingEventCause::FailCommand(FailCommandIssuer::Operator),
        reason: None,
    };
    for (end, event, what) in [
        (
            RunEndKind::DeadlinePassed,
            RunEndingEvent::DirectEnd,
            "breaks its contract: it ended DEADLINE_PASSED with the ending cause RunsOwnEnd, \
             which no end path writes",
        ),
        (
            RunEndKind::Completed,
            recorded(EndingEventCause::Cancel(CancelCause::CancelledByOperator)),
            "breaks its contract: it ended COMPLETED with the ending cause \
             Cancel(CancelledByOperator), which no end path writes",
        ),
        (
            RunEndKind::Failed,
            no_reason,
            "has no reason in the event of the command that failed it",
        ),
    ] {
        let refused = run_end_cause(run(), end, event).expect_err("no end path writes it");
        assert_eq!(
            refused.to_string(),
            format!("workflow run {} {what}", run())
        );
    }
}

#[test]
fn a_task_run_end_names_its_stopper_its_stored_error_or_where_its_deadline_passed() {
    let task = run();
    let cause = |outcome, ended_by, code| task_run_end_cause(task, outcome, ended_by, code);
    assert_eq!(
        cause(RunEndKind::Completed, AttemptEndedBy::Worker, None),
        Ok(ResolvedEndCause::NoCause)
    );
    for ended_by in [AttemptEndedBy::Worker, AttemptEndedBy::Recovery] {
        assert_eq!(
            cause(RunEndKind::Failed, ended_by, Some("BOOM")),
            Ok(ResolvedEndCause::StoredError)
        );
    }
    let stoppers = [
        (
            AttemptEndedBy::TaskRunCancel,
            CancelCause::TaskRunCancelledByOperator,
        ),
        (
            AttemptEndedBy::WorkflowRunEnding,
            CancelCause::CancelledByWorkflowEnding,
        ),
        (
            AttemptEndedBy::StoppedByWorkflowCode,
            CancelCause::StoppedByWorkflowCode,
        ),
        (
            AttemptEndedBy::TaskRunCancelByRun,
            CancelCause::CancelledByRun,
        ),
        (
            AttemptEndedBy::RefusedByRunLimit,
            CancelCause::RefusedByRunLimit,
        ),
    ];
    for (ended_by, cancel) in stoppers {
        assert_eq!(
            cause(RunEndKind::Cancelled, ended_by, Some("TASK_CANCELLED")),
            Ok(ResolvedEndCause::Cancel(cancel)),
            "{ended_by:?}"
        );
    }
    for deadline in [
        DeadlineCause::DeadlinePassedBeforeAttempt,
        DeadlineCause::DeadlinePassedWaitingForLimitPlace,
        DeadlineCause::DeadlinePassedWhileQueuePaused,
    ] {
        let code = Some(deadline.as_str());
        assert_eq!(
            cause(
                RunEndKind::DeadlinePassed,
                AttemptEndedBy::DeadlineExpiry,
                code
            ),
            Ok(ResolvedEndCause::Deadline(deadline))
        );
    }
}

/// A cancelled task run end that names no stopper, and an expired one whose code
/// is no deadline cause, are refused with their task run.
#[test]
fn a_task_run_end_that_no_writer_writes_is_refused_with_its_task_run() {
    for (outcome, ended_by, code, what) in [
        (
            RunEndKind::Cancelled,
            AttemptEndedBy::Worker,
            "TASK_CANCELLED",
            format!(
                "it ended cancelled by {}, which writes no cancelled end",
                AttemptEndedBy::Worker.as_str()
            ),
        ),
        (
            RunEndKind::DeadlinePassed,
            AttemptEndedBy::DeadlineExpiry,
            "BOOM",
            "it expired with the error code Some(\"BOOM\"), no deadline cause".to_owned(),
        ),
    ] {
        let refused = task_run_end_cause(run(), outcome, ended_by, Some(code))
            .expect_err("no writer writes it");
        assert_eq!(
            refused.to_string(),
            format!("task run {} breaks its contract: {what}", run())
        );
    }
}
