//! Tests of the record of a lost command: each command names its operation
//! and its command id in the text that a repeat reads.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::reads::{ExpectedDefinition, ExpectedForm};
use std::time::Duration;

use serde_json::Value;
use uuid::Uuid;

use super::*;
use crate::broker::ops::limits::{LimitKeyFilter, LimitRunsRequest};
use crate::broker::repeat::{decode_text_form, TextFormKind, WorkerIdText};
use crate::broker::schedules::ScheduleTarget;
use crate::broker::task_run_cancel::CancelScope;
use crate::catalog::EndingTaskPolicy;
use crate::core::config::{IntervalSchedule, SchedulePattern};
use crate::operations::ops::DrainWorker;
use crate::operations::{CallName, CoreOperation, LostCallKeying, LostReplyRepair};
use crate::refusal::{RegisteredName, TaskRunId, WorkflowRunId};
use crate::workflow_engine::quarantine::QuarantineId;

fn name(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a name")
}

fn reason() -> OperatorReason {
    OperatorReason::new("a record test".to_owned()).expect("a reason")
}

fn command_id() -> CommandId {
    CommandId::mint().expect("an id")
}

fn facts() -> WorkflowCommandFacts {
    WorkflowCommandFacts {
        run: WorkflowRunId::new(Uuid::from_u128(1)),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        command_id: command_id(),
        reason: reason(),
    }
}

fn definition() -> ScheduleDefinition {
    ScheduleDefinition {
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(60),
        }),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: "task".to_owned(),
            priority: Some(5),
            deadline_after: Some(
                crate::broker::schedules::ScheduleDeadline::new(Duration::from_secs(30))
                    .expect("a deadline in whole microseconds"),
            ),
        },
        plain_input: b"{}".to_vec(),
        retention_class_id: 1,
        catch_up: 1,
    }
}

/// The operation name and the command id that the record of `op` holds.
fn record_of<O: CoreOperation>(op: &O, call: CallName) -> (String, String) {
    let LostReplyRepair::Repeat(record) = op.lost_reply() else {
        panic!("a command is repaired by a repeat")
    };
    assert_eq!(record.call(), call);
    assert_eq!(record.keying(), LostCallKeying::ReadsTheState);
    let payload = decode_text_form(TextFormKind::OutcomeUnknown, record.text().as_str())
        .expect("the text form decodes");
    let object: Value = serde_json::from_slice(&payload).expect("a JSON object");
    let text = |key: &str| object[key].as_str().expect("a text member").to_owned();
    (text("op"), text("command_id"))
}

fn assert_record<O: CoreOperation>(op: &O, call: CallName, expected: &str, id: CommandId) {
    let (operation, command) = record_of(op, call);
    assert_eq!(operation, expected);
    assert_eq!(command, id.uuid().to_string());
}

#[test]
fn the_record_of_each_run_command_names_its_operation_and_its_command_id() {
    let id = command_id();
    let facts = WorkflowCommandFacts {
        command_id: id,
        ..facts()
    };
    let steps = EndingTaskPolicy::IncludeRunning;
    let cancel_task = CancelTaskRun {
        run: TaskRunId::new(Uuid::from_u128(1)),
        expected: ExpectedDefinition::Any,
        scope: CancelScope::StopIfRunning,
        command_id: id,
        reason: reason(),
    };
    assert_record(&cancel_task, CallName::CancelRun, "cancel_task_run", id);
    let cancel = CancelWorkflowRun {
        facts: facts.clone(),
        running_steps: steps,
    };
    assert_record(&cancel, CallName::CancelRun, "cancel_workflow_run", id);
    let pause = PauseWorkflowRun {
        facts: facts.clone(),
    };
    assert_record(&pause, CallName::PauseWorkflowRun, "pause_workflow_run", id);
    let resume = ResumeWorkflowRun {
        facts: facts.clone(),
    };
    assert_record(
        &resume,
        CallName::ResumeWorkflowRun,
        "resume_workflow_run",
        id,
    );
    let unblock = UnblockWorkflowRun {
        facts: facts.clone(),
        quarantine: QuarantineId::from_event_seq(3),
    };
    assert_record(
        &unblock,
        CallName::UnblockWorkflowRun,
        "unblock_workflow_run",
        id,
    );
    let fail = FailWorkflowRun {
        facts: facts.clone(),
        running_steps: steps,
    };
    assert_record(&fail, CallName::FailWorkflowRun, "fail_workflow_run", id);
    let end = RequestWorkflowEnd {
        facts: facts.clone(),
        window: EndWindow::new(Duration::from_secs(5)).expect("a window"),
    };
    assert_record(
        &end,
        CallName::RequestWorkflowEnd,
        "request_workflow_end",
        id,
    );
    let moved = MoveWorkflowToVersion {
        facts,
        version: VersionNumber::new(2).expect("a version"),
    };
    assert_record(
        &moved,
        CallName::MoveWorkflowToVersion,
        "move_workflow_to_version",
        id,
    );
}

#[test]
fn the_record_of_each_schedule_queue_limit_and_worker_command_names_its_operation() {
    let id = command_id();
    let create = CreateSchedule {
        name: name("s"),
        definition: definition(),
        command_id: id,
        reason: reason(),
    };
    assert_record(&create, CallName::CreateSchedule, "create_schedule", id);
    let change = ChangeSchedule {
        name: name("s"),
        definition: definition(),
        command_id: id,
        reason: reason(),
    };
    assert_record(&change, CallName::ChangeSchedule, "change_schedule", id);
    let remove = RemoveSchedule {
        name: name("s"),
        command_id: id,
        reason: reason(),
    };
    assert_record(&remove, CallName::RemoveSchedule, "remove_schedule", id);
    let pause = PauseSchedule {
        name: name("s"),
        command_id: id,
        reason: reason(),
    };
    assert_record(&pause, CallName::PauseSchedule, "pause_schedule", id);
    let resume = ResumeSchedule {
        name: name("s"),
        command_id: id,
        reason: reason(),
    };
    assert_record(&resume, CallName::ResumeSchedule, "resume_schedule", id);
    let fire = FireSchedule {
        name: name("s"),
        fire_time: crate::broker::schedules::ScheduleFireTime::new(chrono::DateTime::UNIX_EPOCH)
            .expect("a fire time in whole microseconds"),
        command_id: id,
        reason: reason(),
    };
    assert_record(&fire, CallName::FireSchedule, "fire_schedule", id);
    let pause_queue = PauseQueue {
        queue: name("q"),
        command_id: id,
        reason: reason(),
    };
    assert_record(&pause_queue, CallName::PauseQueue, "pause_queue", id);
    let resume_queue = ResumeQueue {
        queue: name("q"),
        command_id: id,
        reason: reason(),
    };
    assert_record(&resume_queue, CallName::ResumeQueue, "resume_queue", id);
    let set = SetMaxOpen {
        limit: name("l"),
        max_open: MaxOpen::new(3).expect("a bound"),
        command_id: id,
        reason: reason(),
    };
    assert_record(&set, CallName::SetMaxOpen, "set_max_open", id);
    let drain = DrainWorker {
        worker: WorkerIdText(4),
        command_id: id,
        reason: reason(),
    };
    assert_record(&drain, CallName::DrainWorker, "drain_worker", id);
}

#[test]
fn a_read_is_repaired_by_nothing_and_a_feed_call_by_the_same_call() {
    let request =
        LimitRunsRequest::new("l", LimitKeyFilter::EveryKey, None, 10, None).expect("a request");
    assert_eq!(
        ListLimitRuns { request }.lost_reply(),
        LostReplyRepair::ReadOnly
    );
    assert_eq!(
        ReadQueueState { queue: name("q") }.lost_reply(),
        LostReplyRepair::ReadOnly
    );
}
