//! Pure tests of the version move: the decision from the static facts, the
//! event data, and the end of a move's replay.

use chrono::{TimeZone, Utc};
use uuid::Uuid;

use super::replay::{mismatch_in_replay, replay_end_of, MismatchInReplay, ReplayEnd};
use super::*;
use crate::durable::replay::{RecordedStepRow, ReplayCursor, ReplayDecision, ReplayMismatch};
use crate::durable::{
    DurableBodyError, DurableBodyResult, DurableReplayOp, DurableSuspendReason,
    DurableSuspendSignal,
};
use perennial_core_model::catalog::{QuarantineReason, WorkflowRunState};
use perennial_core_store::workflow_engine::lifecycle::CommandRefusal;
use perennial_core_store::workflow_engine::stored_run::{
    DurableRecordSubtype, DurableStepKind, DurableStepMetadata, DurableStepState,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

const LIMITED: VersionRunLimit = VersionRunLimit::Limited {
    run_limit_id: 4,
    scope: 1,
};

fn versions(pending: PendingMove, current_run_limit: VersionRunLimit) -> RunVersions {
    RunVersions {
        current_version_id: 10,
        current_run_limit,
        pending,
    }
}

fn registered(workflow_version_id: i32, run_limit: VersionRunLimit) -> TargetVersion {
    TargetVersion::Registered {
        workflow_version_id,
        run_limit,
    }
}

#[test]
fn a_move_records_a_new_version_and_refuses_an_unregistered_version_and_other_limit_facts() {
    let unlimited = versions(PendingMove::NoMove, VersionRunLimit::Unlimited);
    assert_eq!(
        decide_version_move(2, &unlimited, registered(20, VersionRunLimit::Unlimited)),
        MoveDecision::Apply(MoveTransition::Record { to_version_id: 20 })
    );
    assert_eq!(
        decide_version_move(9, &unlimited, TargetVersion::NotRegistered),
        MoveDecision::Refuse(CommandRefusal::VersionNotRegistered { version: 9 })
    );
    assert_eq!(
        decide_version_move(3, &unlimited, registered(30, LIMITED)),
        MoveDecision::Refuse(CommandRefusal::VersionMoveChangesRunLimit { version: 3 })
    );
    let limited = versions(PendingMove::NoMove, LIMITED);
    let other_scope = VersionRunLimit::Limited {
        run_limit_id: 4,
        scope: 2,
    };
    assert_eq!(
        decide_version_move(3, &limited, registered(30, other_scope)),
        MoveDecision::Refuse(CommandRefusal::VersionMoveChangesRunLimit { version: 3 })
    );
    assert_eq!(
        decide_version_move(3, &limited, registered(30, LIMITED)),
        MoveDecision::Apply(MoveTransition::Record { to_version_id: 30 })
    );
}

#[test]
fn a_move_to_the_pending_or_the_current_version_writes_nothing_and_one_to_the_current_clears_a_pending_move(
) {
    let pending = versions(
        PendingMove::ToVersion {
            workflow_version_id: 20,
        },
        VersionRunLimit::Unlimited,
    );
    assert_eq!(
        decide_version_move(2, &pending, registered(20, VersionRunLimit::Unlimited)),
        MoveDecision::AlreadyInTargetState
    );
    assert_eq!(
        decide_version_move(1, &pending, registered(10, VersionRunLimit::Unlimited)),
        MoveDecision::Apply(MoveTransition::ClearPending)
    );
    assert_eq!(
        decide_version_move(3, &pending, registered(30, VersionRunLimit::Unlimited)),
        MoveDecision::Apply(MoveTransition::Record { to_version_id: 30 })
    );
    let none = versions(PendingMove::NoMove, VersionRunLimit::Unlimited);
    assert_eq!(
        decide_version_move(1, &none, registered(10, VersionRunLimit::Unlimited)),
        MoveDecision::AlreadyInTargetState
    );
}

#[test]
fn the_event_data_holds_both_versions_and_the_step_of_a_difference_and_the_code_its_kind() {
    let moved = VersionMoveEvent::Moved {
        from_version_id: 10,
        to_version_id: 20,
    };
    assert_eq!(
        encode_version_move_event_data(&moved),
        [10_i32.to_be_bytes(), 20_i32.to_be_bytes()].concat()
    );
    let at_step = VersionMoveEvent::Refused {
        from_version_id: 10,
        to_version_id: 20,
        difference: MoveDifference::StepInputChanged { step_seq: 3 },
    };
    assert_eq!(
        encode_version_move_event_data(&at_step),
        [
            10_i32.to_be_bytes(),
            20_i32.to_be_bytes(),
            3_i32.to_be_bytes()
        ]
        .concat()
    );
    let ending = VersionMoveEvent::Refused {
        from_version_id: 10,
        to_version_id: 20,
        difference: MoveDifference::EnteredEnding,
    };
    assert_eq!(encode_version_move_event_data(&ending).len(), 8);
    let signal = VersionMoveEvent::Refused {
        from_version_id: 10,
        to_version_id: 20,
        difference: MoveDifference::BufferedSignalNotAccepted { signal_name_id: 7 },
    };
    assert_eq!(
        encode_version_move_event_data(&signal),
        [
            10_i32.to_be_bytes(),
            20_i32.to_be_bytes(),
            7_i32.to_be_bytes()
        ]
        .concat(),
        "a refusal for a buffered signal adds the signal's name id"
    );
    let codes = [
        MoveDifference::JournalMismatch { step_seq: 1 }.code(),
        MoveDifference::StepInputChanged { step_seq: 1 }.code(),
        MoveDifference::EnteredEnding.code(),
        MoveDifference::BufferedSignalNotAccepted { signal_name_id: 7 }.code(),
    ];
    assert_eq!(codes, [1, 2, 3, 4]);
    assert_eq!(
        MoveDifference::BufferedSignalNotAccepted { signal_name_id: 7 }.step_seq(),
        None
    );
}

fn begun(workflow_version_id: i32, pending_version_id: Option<i32>) -> BegunWakeUp {
    BegunWakeUp {
        workflow_run_id: Uuid::nil(),
        retention_class_id: 1,
        worker_id: 1,
        claim_generation: 1,
        began_at: Utc.with_ymd_and_hms(2026, 12, 9, 12, 0, 0).unwrap(),
        run_state: WorkflowRunState::Active,
        workflow_version_id,
        pending_version_id,
        form: perennial_core_model::core::declarations::WorkflowForm::DurableFunction,
        wake_up_placement: 1,
        wake_up_crash_count: 0,
        wake_up_suspect_count: 0,
        deadline: None,
        end_window_ends_at: None,
        had_older_running_defect: false,
        run_trace_id: Uuid::from_u128(1),
        run_span_id: 1,
        wake_up_span_id: 2,
    }
}

#[test]
fn a_wake_up_replays_the_pending_version_that_its_begin_read() {
    assert_eq!(
        MoveReplay::of_begun(&begun(10, Some(20))),
        MoveReplay::Replaying(VersionPair {
            from_version_id: 10,
            to_version_id: 20,
        })
    );
    assert_eq!(
        MoveReplay::of_begun(&begun(10, None)),
        MoveReplay::OwnVersion
    );
}

fn mismatch(reason: QuarantineReason, step_seq: i32) -> ReplayMismatch {
    ReplayMismatch::of(
        step_seq,
        perennial_core_store::test_support::quarantine_detail::sample_detail(reason),
    )
}

#[test]
fn a_mismatch_inside_the_recorded_steps_refuses_the_move_and_one_after_them_keeps_it() {
    assert_eq!(
        mismatch_in_replay(&mismatch(QuarantineReason::JournalMismatch, 2), false),
        MismatchInReplay::Differs(MoveDifference::JournalMismatch { step_seq: 2 })
    );
    assert_eq!(
        mismatch_in_replay(&mismatch(QuarantineReason::StepInputChanged, 3), false),
        MismatchInReplay::Differs(MoveDifference::StepInputChanged { step_seq: 3 })
    );
    assert_eq!(
        mismatch_in_replay(
            &mismatch(QuarantineReason::DurableSuspendSwallowed, 4),
            false
        ),
        MismatchInReplay::Differs(MoveDifference::JournalMismatch { step_seq: 4 })
    );
    assert_eq!(
        mismatch_in_replay(&mismatch(QuarantineReason::SegmentFull, 5), true),
        MismatchInReplay::AfterReplay
    );
}

fn recorded_value_step(step_seq: i32) -> RecordedStepRow {
    RecordedStepRow {
        step_seq,
        kind: DurableStepKind::RecordedValue,
        state: DurableStepState::Succeeded,
        segment: 1,
        task_run_id: None,
        child_workflow_run_id: None,
        input_digest: None,
        due_at: None,
        started_at: None,
        ended_at: None,
        ended_rank: None,
        wait_member_step_seqs: None,
        remaining_members: None,
        inline_attempt_claimed_at: None,
        inline_attempt_began_at: None,
        inline_attempt_claim_generation: None,
        metadata: Some(DurableStepMetadata {
            record_subtype: DurableRecordSubtype::Now,
            ..DurableStepMetadata::for_target("now")
        }),
    }
}

/// A cursor over two recorded steps whose first `replayed` steps the code
/// replayed (`now()` calls; their kind matches without a stored identity).
fn cursor_after(replayed: usize) -> ReplayCursor {
    let mut cursor = ReplayCursor::new(
        1,
        0,
        None,
        vec![recorded_value_step(1), recorded_value_step(2)],
        Vec::new(),
    );
    for _ in 0..replayed {
        match cursor.advance(&DurableReplayOp::Now) {
            Ok(ReplayDecision::Replayed(_)) => {}
            other => panic!("expected a replayed step, got {other:?}"),
        }
    }
    cursor
}

fn suspend() -> DurableBodyError {
    DurableBodyError::Suspend(DurableSuspendSignal {
        step_seq: 1,
        wake_up_generation: Some(1),
        reason: DurableSuspendReason::WaitingOnStep,
        next_due_at: None,
    })
}

#[test]
fn a_body_end_decides_the_move_only_at_the_end_of_the_recorded_steps() {
    let done: Result<DurableBodyResult, DurableBodyError> = Ok(DurableBodyResult::Yield);
    assert_eq!(replay_end_of(&done, &cursor_after(2)), ReplayEnd::Matched);
    assert_eq!(
        replay_end_of(&done, &cursor_after(1)),
        ReplayEnd::Differs(MoveDifference::JournalMismatch { step_seq: 2 })
    );
    let raised: Result<DurableBodyResult, DurableBodyError> = Err(DurableBodyError::Quarantine(
        perennial_core_store::workflow_engine::quarantine::QuarantineDetail::code_raised(
            perennial_core_store::workflow_engine::quarantine::CodePlace::DurableFunctionBody,
            "raised",
        ),
    ));
    assert_eq!(
        replay_end_of(&raised, &cursor_after(0)),
        ReplayEnd::Differs(MoveDifference::JournalMismatch { step_seq: 1 })
    );
    assert_eq!(replay_end_of(&raised, &cursor_after(2)), ReplayEnd::Matched);
    assert_eq!(
        replay_end_of(&Err(suspend()), &cursor_after(1)),
        ReplayEnd::Undecided
    );
    assert_eq!(
        replay_end_of(&Err(suspend()), &cursor_after(2)),
        ReplayEnd::Matched
    );
    assert_eq!(
        replay_end_of(&Err(DurableBodyError::LostClaim), &cursor_after(2)),
        ReplayEnd::Undecided
    );
}

#[test]
fn a_move_that_would_drop_a_buffered_signal_is_refused_with_its_name_and_one_that_drops_none_is_recorded(
) {
    assert_eq!(
        refuse_dropped_signal(2, 11, BufferedSignals::AllAccepted),
        MoveDecision::Apply(MoveTransition::Record { to_version_id: 11 })
    );
    assert_eq!(
        refuse_dropped_signal(
            2,
            11,
            BufferedSignals::NotAccepted {
                signal_name_id: 5,
                signal: "reject".to_owned()
            }
        ),
        MoveDecision::Refuse(CommandRefusal::VersionMoveDropsBufferedSignal {
            version: 2,
            signal: "reject".to_owned(),
        })
    );
}
