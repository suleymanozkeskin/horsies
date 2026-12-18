//! The public answers of the attempts, the steps, the waits and the run
//! lists: each record and each union reads back from the wire form that its
//! writer gives, and a reader refuses a member that its type does not hold.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::json;
use uuid::Uuid;

use super::tests::{
    any, at, erased, id, quarantine, read_failure_of, round_trip, shape_cause_of, task_end,
    workflow_state,
};
use super::{PublicStepOutcome, PublicTaskAttempt, PublicTaskAttempts, PublicWorkflowStep};
use crate::broker::ops::limits::{LimitRunsCursor, LimitStanding};
use crate::broker::ops::list_runs::{RunForm, RunListCursor, RunPageScan, RunState, RunSubject};
use crate::broker::output_chunks::{OutputChunkData, OutputChunkKind, OutputChunkRow};
use crate::broker::repeat::FeedPositionText;
use crate::broker::workflow_reads::StepFailureCode;
use crate::broker::workflow_waits::ChangeToken;
use crate::catalog::{BuiltInCode, CancelCause, DeadlineCause, PauseReason, TaskRunStateCode};
use crate::core::history::reads::detail::{DecodedValue, TaskAttemptEntryStatus};
use crate::feed::event::TaskRunEndCause;
use crate::operations::ops::public_runs::{
    PublicLimitRunsPage, PublicLimitedRun, PublicRunPage, PublicRunSummary,
};
use crate::operations::reads::answers::Page;
use crate::operations::reads::{
    OutputWaitAnswer, Seen, StateChangeAnswer, TaskWaitAnswer, WorkflowWaitAnswer,
};
use crate::operations::wire::read::ShapeCause;
use crate::operations::wire::run::encode_answer;

fn attempt(status: TaskAttemptEntryStatus, populated: bool) -> PublicTaskAttempt {
    let some = |seconds: i64| populated.then(|| at(seconds));
    PublicTaskAttempt {
        attempt: 2,
        status,
        claims: 1,
        worker_id: populated.then_some(12),
        claimed_at: some(1),
        began_at: some(2),
        ended_at: some(3),
        retry_due_at: some(4),
        ended_by: populated.then(|| any(1)),
        ended_how: populated.then_some(BuiltInCode::AttemptCrashedItsChildProcess),
        exit_kind: populated.then(|| any(1)),
        exit_value: populated.then_some(-9),
        cause: match populated {
            true => TaskRunEndCause::BuiltIn(BuiltInCode::TaskTimeout),
            false => TaskRunEndCause::NoCause,
        },
        error_code: populated.then(|| "CARD_DECLINED".to_owned()),
        error_message: populated.then(|| "declined".to_owned()),
        error_data: populated.then(|| DecodedValue::Erased(erased())),
    }
}

#[test]
fn the_attempts_of_a_task_run_read_back_as_written_for_each_status() {
    let statuses = [
        TaskAttemptEntryStatus::Live(any(2)),
        TaskAttemptEntryStatus::ReleasedAtDrain,
        TaskAttemptEntryStatus::Superseded,
        TaskAttemptEntryStatus::Final(any(1)),
    ];
    for populated in [true, false] {
        let attempts = PublicTaskAttempts {
            task_run_id: id(1),
            attempts: statuses
                .iter()
                .map(|status| attempt(*status, populated))
                .collect(),
        };
        round_trip(&attempts);
    }
}

#[test]
fn an_attempt_member_that_the_attempt_does_not_have_is_a_shape_failure() {
    let attempts = PublicTaskAttempts {
        task_run_id: id(1),
        attempts: vec![attempt(TaskAttemptEntryStatus::Superseded, true)],
    };
    let mut document = encode_answer(&attempts).json;
    document["attempts"][0]["claim_generation"] = json!("7");
    let cause = shape_cause_of(read_failure_of::<PublicTaskAttempts>(&document));
    assert_eq!(cause, ShapeCause::MemberUnknown);
}

fn step(outcome: Option<PublicStepOutcome>) -> PublicWorkflowStep {
    PublicWorkflowStep {
        workflow_run_id: id(1),
        step_seq: 3,
        node_id: Some("charge".to_owned()),
        kind: any(1),
        state: any(2),
        task_run_id: Some(id(2)),
        child_workflow_run_id: Some(id(3)),
        target_workflow_run_id: Some(id(4)),
        due_at: Some(at(1)),
        started_at: Some(at(2)),
        ended_at: Some(at(3)),
        recorded_at: at(0),
        end: Some(any(1)),
        ended_rank: Some(4),
        remaining_dependencies: Some(0),
        succeeded_dependencies: Some(1),
        failed_dependencies: Some(2),
        outcome,
    }
}

#[test]
fn a_step_reads_back_as_written_for_each_outcome() {
    let outcomes = [
        None,
        Some(PublicStepOutcome::Succeeded {
            value: DecodedValue::Decoded(b"{\"n\":1}".to_vec()),
        }),
        Some(PublicStepOutcome::Failed {
            code: "BOOM".to_owned(),
            message: Some("it broke".to_owned()),
            data: Some(DecodedValue::Erased(erased())),
        }),
        Some(PublicStepOutcome::Failed {
            code: "BOOM".to_owned(),
            message: None,
            data: None,
        }),
        Some(PublicStepOutcome::SignalConsumed {
            signal_seq: i64::MAX,
            payload: Some(DecodedValue::Decoded(b"1".to_vec())),
        }),
        Some(PublicStepOutcome::SystemFailure {
            code: StepFailureCode::BuiltIn(BuiltInCode::TaskTimeout),
            message: Some("late".to_owned()),
        }),
        Some(PublicStepOutcome::SystemFailure {
            code: StepFailureCode::Workflow(any(0)),
            message: None,
        }),
        Some(PublicStepOutcome::Cancelled {
            cause: any::<CancelCause>(0),
        }),
        Some(PublicStepOutcome::DeadlinePassed {
            cause: any::<DeadlineCause>(0),
        }),
        Some(PublicStepOutcome::EndJoinNotMet {
            not_completed: vec!["a".to_owned(), "b".to_owned()],
            total: 5,
        }),
        Some(PublicStepOutcome::EndJoinNotMetErased {
            erased: crate::core::value_codec::ValueErased {
                role: crate::core::value_codec::CodecRole::ErrorData,
                root: crate::core::value_codec::CodecRoot::workflow_run(id(8)),
            },
        }),
        Some(PublicStepOutcome::NodeSkipped {
            node: "after".to_owned(),
        }),
        Some(PublicStepOutcome::ChildStepReleased {
            child: id(9),
            released_at: at(7),
        }),
    ];
    for outcome in outcomes {
        round_trip(&step(outcome));
    }
}

#[test]
fn a_page_of_steps_reads_back_as_written() {
    let page = Page {
        items: vec![
            step(None),
            step(Some(PublicStepOutcome::NodeSkipped {
                node: "n".to_owned(),
            })),
        ],
        next: None,
    };
    round_trip(&page);
}

#[test]
fn a_failed_step_member_that_the_outcome_does_not_have_is_a_shape_failure() {
    let mut document = encode_answer(&step(Some(PublicStepOutcome::Failed {
        code: "BOOM".to_owned(),
        message: None,
        data: None,
    })))
    .json;
    document["outcome"]["error_code_id"] = json!(5);
    let cause = shape_cause_of(read_failure_of::<PublicWorkflowStep>(&document));
    assert_eq!(cause, ShapeCause::MemberUnknown);
}

fn output_row(seq: i32, data: OutputChunkData, kind: OutputChunkKind) -> OutputChunkRow {
    OutputChunkRow {
        seq,
        written_at: at(i64::from(seq)),
        bytes_through: i64::from(seq) * 100,
        kind,
        data,
    }
}

#[test]
fn the_waits_of_a_task_run_read_back_as_written_for_each_answer() {
    let end = Box::new(task_end(true, TaskRunEndCause::NoCause));
    round_trip(&TaskWaitAnswer::Ended(end.clone()));
    round_trip(&TaskWaitAnswer::TimedOut {
        last_state: any::<TaskRunStateCode>(1),
    });
    round_trip(&OutputWaitAnswer::Done(end));
    round_trip(&OutputWaitAnswer::TimedOut {
        last_state: any::<TaskRunStateCode>(2),
    });
    for end_marker in [None, Some(3)] {
        round_trip(&OutputWaitAnswer::Chunks {
            attempt: 2,
            chunks: vec![
                output_row(
                    1,
                    OutputChunkData::Decoded(b"chunk".to_vec()),
                    OutputChunkKind::Chunk,
                ),
                output_row(2, OutputChunkData::Erased(erased()), OutputChunkKind::Chunk),
                output_row(3, OutputChunkData::EndMarker, OutputChunkKind::EndMarker),
            ],
            end_marker,
            has_more: end_marker.is_none(),
            attempt_ended: true,
        });
    }
}

#[test]
fn the_waits_of_a_workflow_run_read_back_as_written_for_each_answer() {
    for populated in [true, false] {
        let state = Box::new(workflow_state(populated));
        round_trip(&WorkflowWaitAnswer::Ended(state.clone()));
        round_trip(&StateChangeAnswer::Changed(Seen {
            value: state,
            token: ChangeToken::of_state_change_seq(Uuid::from_u128(7), 4),
            skipped: 2,
        }));
    }
    round_trip(&WorkflowWaitAnswer::TimedOut { state: any(1) });
    round_trip(&StateChangeAnswer::TimedOut { state: any(2) });
}

fn run_summary(task: bool, quarantined: bool) -> PublicRunSummary {
    PublicRunSummary {
        subject: match task {
            true => RunSubject::TaskRun(id(1)),
            false => RunSubject::WorkflowRun(id(2)),
        },
        form: match task {
            true => RunForm::Task,
            false => RunForm::Graph,
        },
        pause_reason: (!task).then_some(PauseReason::Operator),
        retention_class_id: 3,
        name: "orders.charge".to_owned(),
        workflow_version: (!task).then_some(2),
        state: match task {
            true => RunState::Task(any(1)),
            false => RunState::Workflow(any(2)),
        },
        sent_at: at(0),
        end: task.then(|| any(1)),
        quarantine: quarantined.then(quarantine),
    }
}

#[test]
fn a_page_of_runs_reads_back_as_written() {
    for next_after in [
        None,
        Some(RunListCursor::RunId {
            run_id: id(5),
            class: 3,
        }),
    ] {
        let page = PublicRunPage {
            items: vec![
                run_summary(true, false),
                run_summary(false, true),
                run_summary(false, false),
            ],
            next_after,
            position: FeedPositionText::end_of_group(42),
            scan: RunPageScan::ScanLimitReached,
        };
        round_trip(&page);
    }
}

#[test]
fn a_page_of_limited_runs_reads_back_as_written() {
    let standings = [
        LimitStanding::HoldsPlace { place: 2 },
        LimitStanding::WaitsForPlace { arrival_seq: 9 },
    ];
    for next in [None, Some(LimitRunsCursor::sample())] {
        let page = PublicLimitRunsPage {
            runs: standings
                .iter()
                .map(|standing| PublicLimitedRun {
                    summary: run_summary(true, false),
                    key_digest: id(8),
                    standing: *standing,
                })
                .collect(),
            next,
            position: FeedPositionText::end_of_group(7),
        };
        round_trip(&page);
    }
}

#[test]
fn a_run_summary_with_a_stored_quarantine_member_is_a_shape_failure() {
    let mut document = encode_answer(&run_summary(false, true)).json;
    document["quarantine"]["quarantine_event_seq"] = json!("41");
    let cause = shape_cause_of(read_failure_of::<PublicRunSummary>(&document));
    assert_eq!(cause, ShapeCause::MemberUnknown);
}
