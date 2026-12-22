//! Pure tests of the quarantine transitions and of the quarantine answer.

use chrono::{DateTime, TimeZone, Utc};
use uuid::Uuid;

use super::detail::tests::sample_detail;
use super::*;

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
        steps_recorded: 0,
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
fn every_reason_quarantines_an_active_run_and_only_the_three_wake_up_reasons_stop_a_paused_or_ending_run(
) {
    let wake_up_reasons = [
        QuarantineReason::WakeUpCrashLimitReached,
        QuarantineReason::RecordUnreadable,
        QuarantineReason::WakeUpEndNotRecorded,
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
            &req,
            &answer("QUARANTINED", Some(6), Some(40), Some(quarantine_time()))
        ),
        QuarantineWrite::Quarantined(current)
    );
    assert_eq!(
        decode_quarantine_answer(
            &req,
            &answer(
                "ALREADY_QUARANTINED",
                Some(6),
                Some(40),
                Some(quarantine_time())
            )
        ),
        QuarantineWrite::AlreadyQuarantined(current)
    );
    assert_eq!(
        decode_quarantine_answer(&req, &answer("ALREADY_ENDED", Some(9), None, None)),
        QuarantineWrite::AlreadyEnded(WorkflowRunState::Cancelled)
    );
    assert_eq!(
        decode_quarantine_answer(&req, &answer("LOST_CLAIM", None, None, None)),
        QuarantineWrite::LostClaim
    );
    assert_eq!(
        decode_quarantine_answer(&req, &answer("RUN_ABSENT", None, None, None)),
        QuarantineWrite::RunAbsent
    );
}

#[test]
fn a_reason_of_an_active_run_that_meets_a_paused_or_ending_run_keeps_the_state() {
    for (state, state_code) in [(WorkflowRunState::Paused, 2), (WorkflowRunState::Ending, 4)] {
        let req = request(QuarantineReason::JournalMismatch);
        assert_eq!(
            decode_quarantine_answer(
                &req,
                &answer("REASON_NOT_ALLOWED_IN_STATE", Some(state_code), None, None),
            ),
            QuarantineWrite::StateKept(state)
        );
    }
}

#[test]
#[should_panic(expected = "only a paused or an ending run refuses a reason of an active run")]
fn a_reason_not_allowed_in_an_active_run_fails_loud() {
    let req = request(QuarantineReason::JournalMismatch);
    let _write = decode_quarantine_answer(
        &req,
        &answer("REASON_NOT_ALLOWED_IN_STATE", Some(1), None, None),
    );
}

#[test]
#[should_panic(expected = "which only the crash limit")]
fn a_reason_of_an_active_run_written_into_quarantined_while_ending_fails_loud() {
    let req = request(QuarantineReason::SegmentFull);
    let _write = decode_quarantine_answer(
        &req,
        &answer("QUARANTINED", Some(5), Some(1), Some(quarantine_time())),
    );
}

#[test]
#[should_panic(expected = "unknown answer status")]
fn an_unknown_status_of_the_quarantine_function_fails_loud() {
    let req = request(QuarantineReason::SegmentFull);
    let _write = decode_quarantine_answer(&req, &answer("QUARANTINED_SOMEHOW", None, None, None));
}
