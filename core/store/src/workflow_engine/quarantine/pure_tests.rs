//! Pure tests of the quarantine transitions and of the quarantine answer.

use chrono::{DateTime, TimeZone, Utc};
use uuid::Uuid;

use super::*;
use crate::test_support::quarantine_detail::sample_detail;

fn request(reason: QuarantineReason) -> QuarantineRequest<'static> {
    QuarantineRequest {
        run: WorkflowRunLocation {
            workflow_run_id: Uuid::from_u128(11),
            retention_class_id: 1,
        },
        detail: Box::leak(Box::new(sample_detail(reason))),
        fence: WakeUpFence {
            worker_id: 1,
            claim_generation: 2,
        },
        steps_recorded: StepsRecorded::Known(0),
    }
}

fn answer(
    status: &str,
    run_state: Option<i16>,
    seq: Option<i64>,
    at: Option<DateTime<Utc>>,
) -> QuarantineAnswerRow {
    QuarantineAnswerRow {
        status: status.to_owned(),
        run_state,
        event_seq: seq,
        quarantined_at: at,
    }
}

fn quarantine_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 9, 10, 0, 0)
        .single()
        .expect("a valid time")
}

#[test]
fn every_reason_quarantines_an_active_run_and_only_the_four_wake_up_reasons_stop_a_paused_or_ending_run(
) {
    let wake_up_reasons = [
        QuarantineReason::WakeUpCrashLimitReached,
        QuarantineReason::RecordUnreadable,
        QuarantineReason::WakeUpEndNotRecorded,
        QuarantineReason::DatabaseStatementRefused,
    ];
    for reason in QuarantineReason::ALL {
        assert_eq!(
            quarantine_entry(WorkflowRunState::Active, reason),
            QuarantineEntry::Enters(QuarantinedState::Quarantined)
        );
        let stops_paused_and_ending = wake_up_reasons.contains(&reason);
        assert_eq!(
            reach_of(reason) == QuarantineReach::AnyRunThatRunsWakeUps,
            stops_paused_and_ending,
            "{reason:?}"
        );
        let (paused, ending) = if stops_paused_and_ending {
            (
                QuarantineEntry::Enters(QuarantinedState::QuarantinedWhilePaused),
                QuarantineEntry::Enters(QuarantinedState::QuarantinedWhileEnding),
            )
        } else {
            (
                QuarantineEntry::ReasonStopsOnlyAnActiveRun(RunningState::Paused),
                QuarantineEntry::ReasonStopsOnlyAnActiveRun(RunningState::Ending),
            )
        };
        assert_eq!(quarantine_entry(WorkflowRunState::Paused, reason), paused);
        assert_eq!(quarantine_entry(WorkflowRunState::Ending, reason), ending);
    }
}

#[test]
fn a_quarantined_or_ended_run_takes_no_second_quarantine() {
    for reason in QuarantineReason::ALL {
        assert_eq!(
            quarantine_entry(WorkflowRunState::QuarantinedWhilePaused, reason),
            QuarantineEntry::AlreadyQuarantined(QuarantinedState::QuarantinedWhilePaused)
        );
        assert_eq!(
            quarantine_entry(WorkflowRunState::Expired, reason),
            QuarantineEntry::AlreadyEnded(WorkflowRunState::Expired)
        );
    }
    for state in WorkflowRunState::ALL {
        let standing = QuarantineStanding::of(state);
        let quarantined =
            matches!(standing, QuarantineStanding::Quarantined(q) if q.run_state() == state);
        assert_eq!(
            quarantined,
            matches!(
                state,
                WorkflowRunState::Quarantined
                    | WorkflowRunState::QuarantinedWhilePaused
                    | WorkflowRunState::QuarantinedWhileEnding
            ),
            "{state:?}"
        );
    }
}

#[test]
fn the_quarantine_answer_decodes_each_status_of_the_function() {
    let req = request(QuarantineReason::RecordUnreadable);
    let current = CurrentQuarantine {
        state: QuarantinedState::QuarantinedWhilePaused,
        quarantine: QuarantineId::from_event_seq(40),
        quarantined_at: quarantine_time(),
    };
    assert_eq!(
        decode_quarantine_answer(
            req.run,
            req.detail,
            &answer("QUARANTINED", Some(6), Some(40), Some(quarantine_time()))
        ),
        Ok(QuarantineWrite::Quarantined(current))
    );
    assert_eq!(
        decode_quarantine_answer(
            req.run,
            req.detail,
            &answer(
                "ALREADY_QUARANTINED",
                Some(6),
                Some(40),
                Some(quarantine_time())
            )
        ),
        Ok(QuarantineWrite::AlreadyQuarantined(current))
    );
    assert_eq!(
        decode_quarantine_answer(
            req.run,
            req.detail,
            &answer("ALREADY_ENDED", Some(9), None, None)
        ),
        Ok(QuarantineWrite::AlreadyEnded(WorkflowRunState::Cancelled))
    );
    assert_eq!(
        decode_quarantine_answer(req.run, req.detail, &answer("LOST_CLAIM", None, None, None)),
        Ok(QuarantineWrite::LostClaim)
    );
    assert_eq!(
        decode_quarantine_answer(req.run, req.detail, &answer("RUN_ABSENT", None, None, None)),
        Ok(QuarantineWrite::RunAbsent)
    );
}

#[test]
fn a_reason_of_an_active_run_that_meets_a_paused_or_ending_run_keeps_the_state() {
    for (state, state_code) in [(WorkflowRunState::Paused, 2), (WorkflowRunState::Ending, 4)] {
        let req = request(QuarantineReason::JournalMismatch);
        assert_eq!(
            decode_quarantine_answer(
                req.run,
                req.detail,
                &answer("REASON_NOT_ALLOWED_IN_STATE", Some(state_code), None, None),
            ),
            Ok(QuarantineWrite::StateKept(state))
        );
    }
}

/// An answer that `perennial_quarantine_workflow_run` never gives is refused with
/// its run and what is wrong with it.
#[test]
fn an_answer_outside_the_contract_of_the_quarantine_function_is_refused_with_its_run() {
    let run = Uuid::from_u128(11);
    for (reason, broken, what) in [
        (
            QuarantineReason::JournalMismatch,
            answer("REASON_NOT_ALLOWED_IN_STATE", Some(1), None, None),
            "the reason JournalMismatch was refused in the state Active, and only a paused or an \
             ending run refuses one",
        ),
        (
            QuarantineReason::SegmentFull,
            answer("QUARANTINED", Some(5), Some(1), Some(quarantine_time())),
            "the reason SegmentFull, which stops only an active run, entered \
             QuarantinedWhileEnding",
        ),
        (
            QuarantineReason::SegmentFull,
            answer("QUARANTINED_SOMEHOW", None, None, None),
            "perennial_quarantine_workflow_run answered the unknown status \"QUARANTINED_SOMEHOW\"",
        ),
        // Only a call with a crash limit gets this answer, and it reads it before.
        (
            QuarantineReason::RecordUnreadable,
            answer(BELOW_THE_CRASH_LIMIT, Some(1), None, None),
            "perennial_quarantine_workflow_run answered the unknown status \"BELOW_THE_CRASH_LIMIT\"",
        ),
    ] {
        let req = request(reason);
        let refused = decode_quarantine_answer(req.run, req.detail, &broken)
            .expect_err("an answer outside the contract");
        assert_eq!(
            refused.to_string(),
            format!("the quarantine of workflow run {run} breaks its contract: {what}")
        );
    }
}
