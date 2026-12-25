//! The typed entry of `attempt.app`: the list of its operations, and the
//! reader of each answer as the inverse of its writer.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt::Debug;

use chrono::{DateTime, Utc};
use serde_json::json;
use uuid::Uuid;

use super::ATTEMPT_APP_NAMES;
use crate::broker::enqueue_task::{
    ReplayedRunEnd, SendItemOutcome, SendLimitDisposition, SendTaskAnswer, SendTaskBatchAnswer,
};
use crate::catalog::RunEndKind;
use crate::operations::commands::types::{CommandApplied, CommandEffect, VersionNumber};
use crate::operations::list::OPERATION_SCHEMAS;
use crate::operations::reads::{PlainValue, PublishedFact, PublishedRead};
use crate::operations::repeat::{FirstCall, RepeatAnswer, RepeatedAnswer};
use crate::operations::sends::workflow_start::{Answered, CopyOutcome};
use crate::operations::wire::families::attempts::relayed::read_reply;
use crate::operations::wire::operation::ReachedFrom;
use crate::operations::wire::read::ReadWire;
use crate::operations::wire::run::encode_answer;
use crate::operations::wire::schema::WireEntry;
use crate::operations::wire::write::WriteWire;
use crate::operations::wire::WireReply;
use crate::workflow_engine::start_statement::{
    StartLimitDisposition, StartWorkflowAnswer, StartWorkflowBatchAnswer, StartWorkflowItemOutcome,
};

/// The wire names of the operations of the attempt itself.
const OWN_OPERATIONS: [&str; 3] = [
    "write_output",
    "publish_from_attempt",
    "read_published_from_attempt",
];

/// Each operation that `attempt.app` reaches has a typed entry, except the
/// operations of the attempt itself. A new operation with `AppAndAttempt` fails
/// this test until it is added to the list or to the operations of the attempt.
#[test]
fn every_operation_that_attempt_app_reaches_has_a_typed_entry_or_is_an_operation_of_the_attempt() {
    let mut reached: Vec<&str> = OPERATION_SCHEMAS
        .iter()
        .filter(|schema| {
            matches!(schema.reached_from, ReachedFrom::AppAndAttempt)
                && matches!(schema.entry, WireEntry::Client)
                && !OWN_OPERATIONS.contains(&schema.name)
        })
        .map(|schema| schema.name)
        .collect();
    reached.sort_unstable();
    let mut offered: Vec<&str> = ATTEMPT_APP_NAMES.to_vec();
    offered.sort_unstable();
    assert_eq!(reached, offered);
}

fn at() -> DateTime<Utc> {
    DateTime::<Utc>::UNIX_EPOCH
}

/// The answer written, read back through the reply of the parent.
fn round_trip<A: WriteWire + ReadWire + PartialEq + Debug>(answer: &A) {
    let written = encode_answer(answer);
    let reply = WireReply::Answered {
        meta: serde_json::to_vec(&json!({ "answer": written.json })).expect("writes"),
        values: written.values,
    };
    let read = read_reply::<A>(reply);
    let Ok(read) = read else {
        panic!("the answer {answer:?} reads back: {read:?}");
    };
    assert_eq!(&read, answer);
}

fn limits() -> [SendLimitDisposition; 4] {
    [
        SendLimitDisposition::Unlimited,
        SendLimitDisposition::HoldsPlace {
            run_limit_id: 7,
            may_run_from: at(),
        },
        SendLimitDisposition::WaitingForPlace {
            run_limit_id: 8,
            wait_seq: i64::MAX,
        },
        SendLimitDisposition::ArrivesWhenDue {
            run_limit_id: 9,
            arrives_at: at(),
        },
    ]
}

#[test]
fn the_answer_of_a_send_reads_back_for_each_item_and_each_limit() {
    for limit in limits() {
        round_trip(&SendTaskAnswer {
            item: SendItemOutcome::Sent {
                task_run_id: Uuid::from_u128(1),
                due_at: at(),
                deadline: Some(at()),
                route_id: 3,
                limit,
            },
        });
    }
    for end_kind in [
        ReplayedRunEnd::NotEnded,
        ReplayedRunEnd::Ended(RunEndKind::Completed),
    ] {
        round_trip(&SendTaskAnswer {
            item: SendItemOutcome::Replayed {
                task_run_id: Uuid::from_u128(2),
                end_kind,
                kept_until: Some(at()),
            },
        });
    }
}

#[test]
fn the_answer_of_a_start_reads_back_for_each_item_each_limit_and_each_copy() {
    let limits = [
        StartLimitDisposition::Unlimited,
        StartLimitDisposition::HoldsPlace {
            run_limit_id: 7,
            may_run_from: at(),
        },
        StartLimitDisposition::WaitingForPlace {
            run_limit_id: 8,
            wait_seq: 5,
        },
        StartLimitDisposition::ArrivesWhenDue {
            run_limit_id: 9,
            arrives_at: at(),
        },
    ];
    let copies = [
        CopyOutcome::FirstCopy,
        CopyOutcome::FirstCallHadCommitted,
        CopyOutcome::RepeatCommittedIt,
    ];
    for (limit, copy) in limits.into_iter().zip(copies.into_iter().cycle()) {
        for form in [
            crate::broker::registries::WorkflowForm::Graph,
            crate::broker::registries::WorkflowForm::DurableFunction,
        ] {
            round_trip(&Answered {
                answer: StartWorkflowAnswer {
                    item: StartWorkflowItemOutcome::Started {
                        workflow_run_id: Uuid::from_u128(3),
                        workflow_version_id: 11,
                        version: 2,
                        form,
                        due_at: at(),
                        deadline: None,
                        route_id: 4,
                        limit,
                    },
                },
                copy,
            });
        }
    }
    round_trip(&Answered::first_copy(StartWorkflowAnswer {
        item: StartWorkflowItemOutcome::Replayed {
            workflow_run_id: Uuid::from_u128(4),
            end_kind: ReplayedRunEnd::NotEnded,
            kept_until: None,
        },
    }));
}

#[test]
fn the_answer_of_a_published_read_reads_back_for_each_case() {
    round_trip(&PublishedRead::NotPublishedYet);
    round_trip(&PublishedRead::Published(PublishedFact {
        value: PlainValue::new(br#"{"pct":40}"#.to_vec()),
        publish_count: 3,
    }));
}

#[test]
fn the_answer_of_a_command_reads_back_for_each_effect() {
    for effect in [
        CommandEffect::Applied,
        CommandEffect::AlreadyApplied,
        CommandEffect::AlreadyInTargetState,
    ] {
        round_trip(&CommandApplied::of_effect(effect, at()));
        round_trip(
            &crate::operations::commands::run_commands::VersionMoveRecorded {
                version: VersionNumber::new(2).expect("a version"),
                effect,
            },
        );
        round_trip(
            &crate::operations::commands::run_commands::EndRequestRecorded {
                window_ends_at: at(),
                earlier_request_kept: true,
                effect,
            },
        );
    }
}

/// A reply that is not the reply of the call is the defect
/// `RelayedReplyUnreadable`, raised.
#[test]
fn a_reply_that_has_no_answer_member_raises_the_unreadable_reply_defect() {
    use crate::refusal::{ContractDefect, DefectCause, HorsiesDefect};
    let reply = WireReply::Answered {
        meta: b"{}".to_vec(),
        values: Vec::new(),
    };
    let unwound = std::panic::catch_unwind(|| read_reply::<CommandApplied>(reply));
    let defect = unwound
        .expect_err("the reader raises")
        .downcast::<HorsiesDefect>()
        .expect("the payload is the defect");
    assert_eq!(
        defect.cause,
        DefectCause::ContractBroken {
            what: ContractDefect::RelayedReplyUnreadable
        }
    );
}

/// The answer written, read back, and written again: the two written forms
/// are the same. For an answer type that has no equality.
fn round_trip_written<A: WriteWire + ReadWire + Debug>(answer: &A) {
    let written = encode_answer(answer);
    let reply = WireReply::Answered {
        meta: serde_json::to_vec(&json!({ "answer": written.json })).expect("writes"),
        values: written.values.clone(),
    };
    let Ok(read) = read_reply::<A>(reply) else {
        panic!("the answer {answer:?} reads back");
    };
    let again = encode_answer(&read);
    assert_eq!(again.json, written.json);
    assert_eq!(again.values, written.values);
}

fn sent_signal() -> crate::operations::reads::SentSignalRef {
    crate::operations::reads::SentSignalRef {
        receiver: crate::broker::workflow_reads::WorkflowRunLocation {
            workflow_run_id: Uuid::from_u128(30),
            retention_class_id: 2,
        },
        dedup_digest: Uuid::from_u128(31),
    }
}

fn task_sent() -> SendItemOutcome {
    SendItemOutcome::Sent {
        task_run_id: Uuid::from_u128(1),
        due_at: at(),
        deadline: None,
        route_id: 3,
        limit: SendLimitDisposition::Unlimited,
    }
}

fn workflow_started() -> StartWorkflowItemOutcome {
    StartWorkflowItemOutcome::Started {
        workflow_run_id: Uuid::from_u128(3),
        workflow_version_id: 11,
        version: 2,
        form: crate::broker::registries::WorkflowForm::Graph,
        due_at: at(),
        deadline: None,
        route_id: 4,
        limit: StartLimitDisposition::Unlimited,
    }
}

/// One first answer for each call that a repeat repairs.
fn repeated_answers() -> Vec<RepeatedAnswer> {
    let mut answers = repeated_run_answers();
    answers.extend(repeated_command_answers());
    answers
}

/// The first answers of the sends, the starts, the signals and the reruns.
fn repeated_run_answers() -> Vec<RepeatedAnswer> {
    use crate::core::history::rerun::{TaskRerunAnswer, WorkflowRerunAnswer};
    use crate::workflow_engine::signals::{SignalDelivery, SignalOrStartAnswer, SignalSendAnswer};
    use crate::workflow_engine::start_statement::StartWorkflowBatchAnswer;

    vec![
        RepeatedAnswer::TaskSend(SendTaskAnswer { item: task_sent() }),
        RepeatedAnswer::TaskSendBatch(SendTaskBatchAnswer {
            items: vec![task_sent(), task_sent()],
        }),
        RepeatedAnswer::WorkflowStart(Answered::first_copy(StartWorkflowAnswer {
            item: workflow_started(),
        })),
        RepeatedAnswer::WorkflowStartBatch(Answered {
            answer: StartWorkflowBatchAnswer {
                items: vec![workflow_started()],
            },
            copy: CopyOutcome::FirstCallHadCommitted,
        }),
        RepeatedAnswer::Signal(SignalSendAnswer::Accepted {
            signal_seq: 5,
            delivery: SignalDelivery::Buffered,
            buffered: 2,
            sent: sent_signal(),
        }),
        RepeatedAnswer::SignalOrStart(SignalOrStartAnswer::StartedByEarlierCopy {
            workflow_run_id: Uuid::from_u128(31),
            signal_seq: 7,
            delivery: SignalDelivery::Buffered,
            buffered: Some(1),
            sent: sent_signal(),
        }),
        RepeatedAnswer::SignalOrStart(SignalOrStartAnswer::SignaledOpenRun {
            workflow_run_id: Uuid::from_u128(30),
            retention_class_id: 2,
            signal: SignalSendAnswer::Duplicate {
                signal_seq: 6,
                sent: sent_signal(),
            },
        }),
        RepeatedAnswer::TaskRerun(TaskRerunAnswer::Enqueued {
            command_id: Uuid::from_u128(40),
            new_task_run_id: Uuid::from_u128(41),
            source_task_run_id: Uuid::from_u128(42),
            rerun_root_task_run_id: Uuid::from_u128(43),
            due_at: at(),
            deadline: Some(at()),
            route_id: 3,
            limit: SendLimitDisposition::Unlimited,
        }),
        RepeatedAnswer::WorkflowRerun(Answered {
            answer: WorkflowRerunAnswer::AlreadyApplied {
                workflow_run_id: Uuid::from_u128(44),
                replayed: true,
            },
            copy: CopyOutcome::RepeatCommittedIt,
        }),
    ]
}

/// The first answers of the commands on runs, schedules, queues, limits and
/// workers.
fn repeated_command_answers() -> Vec<RepeatedAnswer> {
    use crate::operations::commands::{
        EndRequestRecorded, MaxOpenChanged, ScheduleCreated, ScheduleFired,
    };

    let applied = || CommandApplied::committed(at());
    vec![
        RepeatedAnswer::CancelTaskRun(applied()),
        RepeatedAnswer::CancelWorkflowRun(applied()),
        RepeatedAnswer::PauseWorkflowRun(applied()),
        RepeatedAnswer::ResumeWorkflowRun(applied()),
        RepeatedAnswer::UnblockWorkflowRun(applied()),
        RepeatedAnswer::FailWorkflowRun(applied()),
        RepeatedAnswer::RequestWorkflowEnd(EndRequestRecorded {
            window_ends_at: at(),
            earlier_request_kept: false,
            effect: CommandEffect::Applied,
        }),
        RepeatedAnswer::MoveWorkflowToVersion(
            crate::operations::commands::run_commands::VersionMoveRecorded {
                version: VersionNumber::new(2).expect("a version"),
                effect: CommandEffect::AlreadyApplied,
            },
        ),
        RepeatedAnswer::CreateSchedule(ScheduleCreated {
            first_fire_at: at(),
            effect: CommandEffect::Applied,
        }),
        RepeatedAnswer::ChangeSchedule(applied()),
        RepeatedAnswer::RemoveSchedule(applied()),
        RepeatedAnswer::PauseSchedule(applied()),
        RepeatedAnswer::ResumeSchedule(applied()),
        RepeatedAnswer::FireSchedule(ScheduleFired {
            fire_time: at(),
            run: crate::refusal::RunId::Task(crate::refusal::TaskRunId::new(Uuid::from_u128(50))),
            target: crate::broker::schedules::FiredRunTarget::Task {
                task_name: "repeated_fire_target".to_owned(),
            },
            skipped_before: 3,
            already_fired: false,
            effect: CommandEffect::Applied,
        }),
        RepeatedAnswer::PauseQueue(applied()),
        RepeatedAnswer::ResumeQueue(applied()),
        RepeatedAnswer::SetMaxOpen(MaxOpenChanged {
            max_open: crate::operations::commands::types::MaxOpen::new(4).expect("a bound"),
            holders_above: 7,
            effect: CommandEffect::Applied,
        }),
        RepeatedAnswer::DrainWorker(applied()),
    ]
}

#[test]
fn the_answer_of_a_repeat_reads_back_for_each_call_that_a_repeat_repairs() {
    use crate::operations::wire::shape::{WireShape, WireType};

    let answers = repeated_answers();
    let WireType::Tagged { variants, .. } = RepeatedAnswer::SHAPE else {
        panic!("a repeated answer is a tagged union");
    };
    assert_eq!(
        answers.len(),
        variants.len(),
        "one sample for each call that a repeat repairs"
    );
    for first_call in [FirstCall::Committed, FirstCall::AppliedByRepeat] {
        for answer in &answers {
            round_trip_written(&RepeatAnswer {
                answer: answer.clone(),
                first_call,
            });
        }
    }
}

#[test]
fn the_answers_of_a_rerun_and_of_a_batch_read_back_for_each_case() {
    use crate::core::history::rerun::{TaskRerunAnswer, WorkflowRerunAnswer};

    for end_kind in [
        ReplayedRunEnd::NotEnded,
        ReplayedRunEnd::Ended(RunEndKind::Completed),
    ] {
        round_trip_written(&TaskRerunAnswer::KeyReplayed {
            command_id: Uuid::from_u128(1),
            existing_task_run_id: Uuid::from_u128(2),
            source_task_run_id: Uuid::from_u128(3),
            rerun_root_task_run_id: Uuid::from_u128(4),
            end_kind,
            kept_until: Some(at()),
        });
        round_trip_written(&WorkflowRerunAnswer::KeyReplayed {
            workflow_run_id: Uuid::from_u128(5),
            end_kind,
            kept_until: None,
        });
    }
    round_trip_written(&TaskRerunAnswer::AlreadyApplied {
        command_id: Uuid::from_u128(1),
        new_task_run_id: Uuid::from_u128(2),
        source_task_run_id: Uuid::from_u128(3),
        rerun_root_task_run_id: Uuid::from_u128(4),
        replayed: false,
    });
    round_trip_written(&WorkflowRerunAnswer::Started {
        workflow_run_id: Uuid::from_u128(6),
        rerun_root_workflow_run_id: Uuid::from_u128(7),
        due_at: at(),
        limit: StartLimitDisposition::Unlimited,
    });
}

/// The relay reads a repeat the way the app reads it: `repeat` is a call of an
/// attempt, and its first answer is the answer of the repaired call.
#[test]
fn repeat_is_reached_from_an_attempt_and_has_a_typed_entry() {
    assert!(ATTEMPT_APP_NAMES.contains(&"repeat"));
    let schema = OPERATION_SCHEMAS
        .iter()
        .find(|schema| schema.name == "repeat")
        .expect("repeat has a schema");
    assert!(matches!(schema.reached_from, ReachedFrom::AppAndAttempt));
}

#[test]
fn the_answer_of_a_send_batch_reads_back_for_each_item() {
    round_trip(&SendTaskBatchAnswer {
        items: vec![
            SendItemOutcome::Sent {
                task_run_id: Uuid::from_u128(1),
                due_at: at(),
                deadline: None,
                route_id: 3,
                limit: SendLimitDisposition::Unlimited,
            },
            SendItemOutcome::Replayed {
                task_run_id: Uuid::from_u128(2),
                end_kind: ReplayedRunEnd::NotEnded,
                kept_until: None,
            },
        ],
    });
}

#[test]
fn the_answer_of_a_start_batch_reads_back_for_each_item() {
    round_trip(&Answered::first_copy(StartWorkflowBatchAnswer {
        items: vec![
            StartWorkflowItemOutcome::Started {
                workflow_run_id: Uuid::from_u128(3),
                workflow_version_id: 11,
                version: 2,
                form: crate::broker::registries::WorkflowForm::Graph,
                due_at: at(),
                deadline: None,
                route_id: 4,
                limit: StartLimitDisposition::Unlimited,
            },
            StartWorkflowItemOutcome::Replayed {
                workflow_run_id: Uuid::from_u128(4),
                end_kind: ReplayedRunEnd::NotEnded,
                kept_until: None,
            },
        ],
    }));
}
