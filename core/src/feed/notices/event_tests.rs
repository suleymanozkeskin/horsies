//! The conversion of the feed events to their notices.

#![expect(
    clippy::wildcard_enum_match_arm,
    reason = "a test names the one variant that it expects"
)]

use crate::feed::event::{
    AttemptFailureCode, ChildProcessIncident, CommandFacts, CommandIssuerFacts, DeclaredErrorCode,
    FeedEvent, FireRefusalCode, IncidentExecutionMode, IncidentSuspects, RunOrigin,
    ScheduleFireRefused, TaskRunEndCause, TaskRunEvent, WorkflowRunEvent,
};
use crate::feed::notices::{notice_of, NoticeRefusal};
use chrono::{DateTime, TimeZone, Utc};
use perennial_core_model::catalog::{
    BuiltInCode, ChildProcessExitKind, QuarantineReason, RunEndKind, SeatEndCode, WorkflowCommand,
};
use perennial_core_model::core::bounded_values::BoundedText;
use perennial_core_model::core::config::bounded::BoundedU32;
use perennial_core_model::events::feed_codes::HookNotStartedCause;
use perennial_core_model::events::feed_values::{
    CommandIssuerNotice, CommandNotice, FeedEventNotice, HookNumber, OriginNotice, StepNumber,
    StepStateNotice, TaskEndCauseNotice, TaskRunNotice, WorkflowRunNotice, MAX_EVENT_NAME_CHARS,
};
use perennial_core_model::events::records::FeedNotice;
use perennial_core_model::events::{
    encode_event, AnyEvent, OptionalCount, OptionalReason, OptionalStep,
};
use uuid::Uuid;

// ---------------------------------------------------------------------------
// The vectors
// ---------------------------------------------------------------------------

const VECTOR_AT: i64 = 1_700_000_000_123_456_789;

fn time(nanos: i64) -> DateTime<Utc> {
    Utc.timestamp_nanos(nanos)
}

fn text<const MAX_CHARS: usize>(value: &str) -> BoundedText<MAX_CHARS> {
    BoundedText::new(value.to_owned()).unwrap()
}

fn number<const MIN: u32, const MAX: u32>(value: u32) -> BoundedU32<MIN, MAX> {
    BoundedU32::try_from(value).unwrap()
}

fn vector_run() -> Uuid {
    Uuid::parse_str("0192f6a1-7b3c-7d4e-8f00-0123456789ab").unwrap()
}

fn other_run() -> Uuid {
    Uuid::parse_str("0192f6a1-7b3c-7d4e-8f00-0123456789cd").unwrap()
}

fn notice(event: FeedEventNotice) -> AnyEvent {
    FeedNotice { event }.into()
}

// ---------------------------------------------------------------------------
// The conversion from the decoded feed event
// ---------------------------------------------------------------------------

fn converted(event: &FeedEvent) -> FeedEventNotice {
    notice_of(event).expect("the feed event converts").event
}

fn task_ended(cause: TaskRunEndCause) -> FeedEvent {
    FeedEvent::TaskRun(TaskRunEvent::Ended {
        run: vector_run(),
        end: RunEndKind::Failed,
        cause,
    })
}

#[test]
fn a_declared_error_is_its_code_and_nothing_else_on_the_wire() {
    let event = task_ended(TaskRunEndCause::DeclaredError(DeclaredErrorCode::of(
        "QUOTA_EXHAUSTED",
    )));
    let wire = encode_event(&AnyEvent::from(notice_of(&event).unwrap())).unwrap();
    let text = wire.to_string();
    assert!(text.contains("QUOTA_EXHAUSTED"));
    assert_eq!(
        converted(&event),
        FeedEventNotice::TaskRun {
            event: TaskRunNotice::Ended {
                run: vector_run(),
                end: RunEndKind::Failed,
                cause: TaskEndCauseNotice::DeclaredError {
                    code: text_of("QUOTA_EXHAUSTED"),
                },
            },
        }
    );
}

fn text_of<const MAX: usize>(value: &str) -> BoundedText<MAX> {
    text(value)
}

#[test]
fn a_refused_version_move_carries_its_detail_in_words_and_a_quarantine_carries_none() {
    let quarantined = FeedEvent::WorkflowRun(WorkflowRunEvent::Quarantined {
        run: vector_run(),
        quarantine_seq: 4,
        reason: QuarantineReason::ALL[0],
        since: time(VECTOR_AT),
    });
    let refused = FeedEvent::WorkflowRun(WorkflowRunEvent::VersionMoveRefused {
        run: vector_run(),
        event_seq: 5,
        version: 2,
        detail: "the call at step 3 has another input".to_owned(),
    });
    let wire_of = |event: &FeedEvent| {
        encode_event(&AnyEvent::from(notice_of(event).unwrap()))
            .unwrap()
            .to_string()
    };
    assert!(wire_of(&refused).contains("the call at step 3 has another input"));
    match converted(&quarantined) {
        FeedEventNotice::WorkflowRun {
            event: WorkflowRunNotice::Quarantined { quarantine_seq, .. },
        } => assert_eq!(quarantine_seq, 4),
        other => panic!("{other:?}"),
    }
}

#[test]
fn an_incident_converts_its_plain_facts_and_a_missing_exit_value_is_absent() {
    let incident = |exit_value: Option<i32>| {
        FeedEvent::ChildProcessIncident(ChildProcessIncident {
            incident_id: 9,
            at: time(VECTOR_AT),
            execution_mode: IncidentExecutionMode::SharedAsync,
            exit_kind: ChildProcessExitKind::ALL[0],
            worker_id: 4,
            exit_value,
            suspect_count: 2,
            suspects: IncidentSuspects::DroppedByRetention,
        })
    };
    for (given, expected) in [
        (None, OptionalCount::Absent),
        (Some(9), OptionalCount::Present { value: 9 }),
    ] {
        match converted(&incident(given)) {
            FeedEventNotice::ChildProcessIncident {
                worker_id,
                exit_value,
                suspect_count,
                ..
            } => {
                assert_eq!(worker_id, 4);
                assert_eq!(exit_value, expected);
                assert_eq!(suspect_count, number(2));
            }
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn the_command_facts_and_the_origin_convert_with_their_ids() {
    let event = FeedEvent::WorkflowRun(WorkflowRunEvent::CommandApplied {
        run: vector_run(),
        event_seq: 3,
        action: WorkflowCommand::Cancel,
        command: Some(CommandFacts {
            command_id: other_run(),
            issued_by: CommandIssuerFacts::TaskRun {
                task_run: vector_run(),
            },
        }),
        reason: Some("operator".to_owned()),
    });
    assert_eq!(
        converted(&event),
        FeedEventNotice::WorkflowRun {
            event: WorkflowRunNotice::CommandApplied {
                run: vector_run(),
                event_seq: 3,
                action: WorkflowCommand::Cancel,
                command: CommandNotice::Command {
                    command_id: other_run(),
                    issued_by: CommandIssuerNotice::TaskRun {
                        task_run: vector_run()
                    },
                },
                reason: OptionalReason::Present {
                    value: text("operator")
                },
            }
        }
    );
    let sent = FeedEvent::TaskRun(TaskRunEvent::Sent {
        run: vector_run(),
        task_name: "send_email".to_owned(),
        origin: RunOrigin::SentByRun {
            run: perennial_core_model::refusal::RunId::Workflow(
                perennial_core_model::refusal::WorkflowRunId::new(other_run()),
            ),
            step: Some(2),
        },
    });
    assert!(matches!(
        converted(&sent),
        FeedEventNotice::TaskRun {
            event: TaskRunNotice::Sent {
                origin: OriginNotice::SentByRun { .. },
                ..
            }
        }
    ));
}

#[test]
fn the_longest_error_code_text_has_a_wire_form_in_every_place_that_carries_a_declared_code() {
    let longest = "C".repeat(perennial_core_model::core::task::error::ERROR_CODE_TEXT_MAX_BYTES);
    let declared = || DeclaredErrorCode::of(&longest);
    let events = [
        task_ended(TaskRunEndCause::DeclaredError(declared())),
        FeedEvent::TaskRun(TaskRunEvent::AttemptSuperseded {
            run: vector_run(),
            attempt: 1,
            ended_how: SeatEndCode::ALL[0],
            code: AttemptFailureCode::DeclaredError(declared()),
        }),
    ];
    for event in &events {
        let notice = notice_of(event).expect("the longest declared code has a wire form");
        let wire = encode_event(&AnyEvent::from(notice)).expect("the notice encodes");
        assert!(wire.to_string().contains(&longest));
    }
}

#[test]
fn a_name_over_its_bound_refuses_the_conversion_with_its_field() {
    let event = FeedEvent::ScheduleFireRefused(ScheduleFireRefused {
        schedule: "s".repeat(MAX_EVENT_NAME_CHARS + 1),
        fire_time: time(VECTOR_AT),
        code: FireRefusalCode::RunLimitFull,
        refused_at: time(VECTOR_AT),
        skipped_before: 0,
    });
    match notice_of(&event) {
        Err(NoticeRefusal::TextOverBound {
            field,
            chars,
            bound,
        }) => {
            assert_eq!(
                (field, chars, bound),
                ("schedule", MAX_EVENT_NAME_CHARS + 1, MAX_EVENT_NAME_CHARS)
            );
        }
        other => panic!("{other:?}"),
    }
    let attempt = FeedEvent::TaskRun(TaskRunEvent::AttemptSuperseded {
        run: vector_run(),
        attempt: 70_000,
        ended_how: SeatEndCode::ALL[0],
        code: AttemptFailureCode::BuiltIn(BuiltInCode::TaskStuck),
    });
    assert!(matches!(
        notice_of(&attempt),
        Err(NoticeRefusal::NumberOutOfBound {
            field: "attempt",
            ..
        })
    ));
}

// ---------------------------------------------------------------------------
// Hook numbers count from 1, as the store counts them
// ---------------------------------------------------------------------------

#[test]
fn the_notice_of_a_step_event_gives_the_step_and_the_hook_as_stored() {
    use crate::broker::workflow_reads::{WorkflowStepKind, WorkflowStepState};
    let zero_step = FeedEvent::WorkflowRun(WorkflowRunEvent::StepRecorded {
        run: vector_run(),
        event_seq: 1,
        step: 0,
        kind: WorkflowStepKind::Sleep,
        state: WorkflowStepState::Cancelled,
    });
    assert!(
        notice_of(&zero_step).is_err(),
        "step 0 is refused once all steps count from 1"
    );
    let recorded = FeedEvent::WorkflowRun(WorkflowRunEvent::StepRecorded {
        run: vector_run(),
        event_seq: 1,
        step: 1,
        kind: WorkflowStepKind::Sleep,
        state: WorkflowStepState::Cancelled,
    });
    let FeedEventNotice::WorkflowRun {
        event: WorkflowRunNotice::StepRecorded { step, state, .. },
    } = converted(&recorded)
    else {
        panic!("a step recorded notice");
    };
    assert_eq!(step, StepNumber::try_from(1).expect("a step number"));
    assert_eq!(state, StepStateNotice::Cancelled);
    let not_started = FeedEvent::WorkflowRun(WorkflowRunEvent::EndHookNotStarted {
        run: vector_run(),
        step: Some(2),
        hook: 2,
        cause: HookNotStartedCause::RunLimitFull,
    });
    let FeedEventNotice::WorkflowRun {
        event: WorkflowRunNotice::EndHookNotStarted { step, hook, .. },
    } = converted(&not_started)
    else {
        panic!("an end hook not started notice");
    };
    assert_eq!(
        step,
        OptionalStep::Present {
            value: StepNumber::try_from(2).expect("a step number")
        }
    );
    assert_eq!(hook, HookNumber::try_from(2).expect("a hook number"));
}
