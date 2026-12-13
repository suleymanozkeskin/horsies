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
use crate::broker::enqueue_task::{SendItemOutcome, SendLimitDisposition, SendTaskAnswer};
use crate::catalog::RunEndKind;
use crate::operations::commands::types::{CommandApplied, CommandEffect, VersionNumber};
use crate::operations::list::OPERATION_SCHEMAS;
use crate::operations::reads::{PlainValue, PublishedFact, PublishedRead};
use crate::operations::sends::workflow_start::{Answered, CopyOutcome};
use crate::operations::wire::families::attempts::relayed::read_reply;
use crate::operations::wire::operation::ReachedFrom;
use crate::operations::wire::read::ReadWire;
use crate::operations::wire::run::encode_answer;
use crate::operations::wire::schema::WireEntry;
use crate::operations::wire::write::WriteWire;
use crate::operations::wire::WireReply;
use crate::workflow_engine::start_statement::{
    StartLimitDisposition, StartWorkflowAnswer, StartWorkflowItemOutcome,
};

/// The reads of a state: the one operations of `attempt.app` that have no
/// typed entry. Their answers hold facts that exist only inside the database,
/// which the wire answer does not carry.
const STATE_READS: [&str; 2] = ["read_task_state", "read_workflow_state"];

/// The wire names of the operations of the attempt itself.
const OWN_OPERATIONS: [&str; 3] = [
    "write_output",
    "publish_from_attempt",
    "read_published_from_attempt",
];

/// Each operation that `attempt.app` reaches has a typed entry, except the
/// two reads of a state. A new operation with `AppAndAttempt` fails this test
/// until it is added to the list or to the exceptions.
#[test]
fn every_operation_that_attempt_app_reaches_has_a_typed_entry_or_is_a_state_read() {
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
    let mut offered: Vec<&str> = [ATTEMPT_APP_NAMES, &STATE_READS].concat();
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
    for end_kind in [None, Some(RunEndKind::Completed.to_db_code())] {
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
            end_kind: None,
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
        round_trip(&CommandApplied {
            applied_at: at(),
            effect,
        });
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
