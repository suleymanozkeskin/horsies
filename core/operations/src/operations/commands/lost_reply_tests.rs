//! Tests of the repair of a lost command: the same call again reads the state,
//! and no record of a command exists for a repeat.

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

use uuid::Uuid;

use super::*;
use crate::operations::ops::DrainWorker;
use crate::operations::{CallName, CoreOperation, LostReplyRepair};
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::id_texts::WorkerIdText;
use perennial_core_model::refusal::{RefusalCode, RegisteredName, TaskRunId, WorkflowRunId};
use perennial_core_store::broker::ops::limits::{LimitKeyFilter, LimitRunsRequest};
use perennial_core_store::broker::schedules::ScheduleTarget;
use perennial_core_store::broker::task_run_cancel::CancelScope;

fn name(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a name")
}

fn reason() -> OperatorReason {
    OperatorReason::new("a lost reply test".to_owned()).expect("a reason")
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
                perennial_core_store::broker::schedules::ScheduleDeadline::new(
                    Duration::from_secs(30),
                )
                .expect("a deadline in whole microseconds"),
            ),
        },
        plain_input: b"{}".to_vec(),
        retention_class_id: 1,
        catch_up: 1,
    }
}

/// The lost reply of `op` of `call` has no record: the same call again repairs it.
fn assert_reads_the_state<O: CoreOperation>(op: &O, call: CallName) {
    assert_eq!(O::CALL, call);
    assert_eq!(op.lost_reply(), LostReplyRepair::ReadsTheState);
    assert!(O::REFUSALS.contains(&RefusalCode::OutcomeUnknownReadsTheState));
    assert!(!O::REFUSALS.contains(&RefusalCode::OutcomeUnknown));
}

#[test]
fn the_same_call_again_repairs_a_lost_command_on_a_run() {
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
    assert_reads_the_state(&cancel_task, CallName::CancelRun);
    let cancel = CancelWorkflowRun {
        facts: facts.clone(),
        running_steps: steps,
    };
    assert_reads_the_state(&cancel, CallName::CancelRun);
    let pause = PauseWorkflowRun {
        facts: facts.clone(),
    };
    assert_reads_the_state(&pause, CallName::PauseWorkflowRun);
    let resume = ResumeWorkflowRun {
        facts: facts.clone(),
    };
    assert_reads_the_state(&resume, CallName::ResumeWorkflowRun);
    let unblock = UnblockWorkflowRun {
        facts: facts.clone(),
        quarantine: QuarantineId::from_event_seq(3),
    };
    assert_reads_the_state(&unblock, CallName::UnblockWorkflowRun);
    let fail = FailWorkflowRun {
        facts: facts.clone(),
        running_steps: steps,
    };
    assert_reads_the_state(&fail, CallName::FailWorkflowRun);
    let end = RequestWorkflowEnd {
        facts: facts.clone(),
        window: EndWindow::new(Duration::from_secs(5)).expect("a window"),
    };
    assert_reads_the_state(&end, CallName::RequestWorkflowEnd);
    let moved = MoveWorkflowToVersion {
        facts,
        version: VersionNumber::new(2).expect("a version"),
    };
    assert_reads_the_state(&moved, CallName::MoveWorkflowToVersion);
}

#[test]
fn the_same_call_again_repairs_a_lost_schedule_queue_limit_or_worker_command() {
    let id = command_id();
    let create = CreateSchedule {
        name: name("s"),
        definition: definition(),
        command_id: id,
        reason: reason(),
    };
    assert_reads_the_state(&create, CallName::CreateSchedule);
    let change = ChangeSchedule {
        name: name("s"),
        definition: definition(),
        command_id: id,
        reason: reason(),
    };
    assert_reads_the_state(&change, CallName::ChangeSchedule);
    let remove = RemoveSchedule {
        name: name("s"),
        command_id: id,
        reason: reason(),
    };
    assert_reads_the_state(&remove, CallName::RemoveSchedule);
    let pause = PauseSchedule {
        name: name("s"),
        command_id: id,
        reason: reason(),
    };
    assert_reads_the_state(&pause, CallName::PauseSchedule);
    let resume = ResumeSchedule {
        name: name("s"),
        command_id: id,
        reason: reason(),
    };
    assert_reads_the_state(&resume, CallName::ResumeSchedule);
    let fire = FireSchedule {
        name: name("s"),
        fire_time: perennial_core_store::broker::schedules::ScheduleFireTime::new(
            chrono::DateTime::UNIX_EPOCH,
        )
        .expect("a fire time in whole microseconds"),
        command_id: id,
        reason: reason(),
    };
    assert_reads_the_state(&fire, CallName::FireSchedule);
    let pause_queue = PauseQueue {
        queue: name("q"),
        command_id: id,
        reason: reason(),
    };
    assert_reads_the_state(&pause_queue, CallName::PauseQueue);
    let resume_queue = ResumeQueue {
        queue: name("q"),
        command_id: id,
        reason: reason(),
    };
    assert_reads_the_state(&resume_queue, CallName::ResumeQueue);
    let set = SetMaxOpen {
        limit: name("l"),
        max_open: MaxOpen::new(3).expect("a bound"),
        command_id: id,
        reason: reason(),
    };
    assert_reads_the_state(&set, CallName::SetMaxOpen);
    let drain = DrainWorker {
        worker: WorkerIdText(4),
        command_id: id,
        reason: reason(),
    };
    assert_reads_the_state(&drain, CallName::DrainWorker);
}

#[test]
fn a_read_of_a_limit_or_a_queue_writes_nothing_that_a_lost_reply_leaves_unknown() {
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
