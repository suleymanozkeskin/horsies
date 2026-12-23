//! Tests of the reader of the lost command records: each command reads back
//! as the value of its first call, each record keeps its stored bytes, and a
//! payload that no writer wrote is refused by its cause.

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

use chrono::NaiveTime;
use serde_json::{json, Map};
use uuid::Uuid;

use super::*;
use crate::broker::repeat::{decode_text_form, TextFormKind};
use crate::core::config::{DailySchedule, IntervalSchedule};
use crate::operations::commands::support::named_text;
use crate::operations::{CoreOperation, LostReplyRepair};

/// A fixed client UUIDv7, so that the pinned records hold the same bytes on
/// every run.
const COMMAND: u128 = 0x0193_b3c4_0000_7000_8000_0000_0000_0001;

fn command_id() -> CommandId {
    CommandId::new(Uuid::from_u128(COMMAND)).expect("a client UUIDv7")
}

fn reason() -> OperatorReason {
    OperatorReason::new("a lost record".to_owned()).expect("a reason")
}

fn name(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a registered name")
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

fn cancel_task_run() -> CancelTaskRun {
    CancelTaskRun {
        run: TaskRunId::new(Uuid::from_u128(2)),
        expected: ExpectedDefinition::Any,
        scope: CancelScope::StopIfRunning,
        command_id: command_id(),
        reason: reason(),
    }
}

fn cancel_workflow_run() -> CancelWorkflowRun {
    CancelWorkflowRun {
        facts: facts(),
        running_steps: EndingTaskPolicy::IncludeRunning,
    }
}

fn unblock_workflow_run() -> UnblockWorkflowRun {
    UnblockWorkflowRun {
        facts: facts(),
        quarantine: QuarantineId::from_event_seq(3),
    }
}

fn fail_workflow_run() -> FailWorkflowRun {
    FailWorkflowRun {
        facts: facts(),
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    }
}

fn request_workflow_end() -> RequestWorkflowEnd {
    RequestWorkflowEnd {
        facts: facts(),
        window: EndWindow::new(Duration::from_micros(5_000_007)).expect("a window"),
    }
}

fn move_workflow_to_version() -> MoveWorkflowToVersion {
    MoveWorkflowToVersion {
        facts: facts(),
        version: VersionNumber::new(2).expect("a version"),
    }
}

fn task_definition() -> ScheduleDefinition {
    ScheduleDefinition {
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(60),
        }),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: "report".to_owned(),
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

fn workflow_definition() -> ScheduleDefinition {
    ScheduleDefinition {
        pattern: SchedulePattern::Daily(DailySchedule {
            time: NaiveTime::from_hms_opt(9, 30, 0).expect("a time of day"),
        }),
        timezone: "Europe/Istanbul".to_owned(),
        target: ScheduleTarget::Workflow {
            workflow_name: "flow".to_owned(),
            version: 2,
        },
        plain_input: b"[]".to_vec(),
        retention_class_id: 2,
        catch_up: 3,
    }
}

fn create_schedule() -> CreateSchedule {
    CreateSchedule {
        name: name("nightly"),
        definition: task_definition(),
        command_id: command_id(),
        reason: reason(),
    }
}

fn change_schedule() -> ChangeSchedule {
    ChangeSchedule {
        name: name("nightly"),
        definition: workflow_definition(),
        command_id: command_id(),
        reason: reason(),
    }
}

fn remove_schedule() -> RemoveSchedule {
    RemoveSchedule {
        name: name("nightly"),
        command_id: command_id(),
        reason: reason(),
    }
}

fn pause_schedule() -> PauseSchedule {
    PauseSchedule {
        name: name("nightly"),
        command_id: command_id(),
        reason: reason(),
    }
}

fn resume_schedule() -> ResumeSchedule {
    ResumeSchedule {
        name: name("nightly"),
        command_id: command_id(),
        reason: reason(),
    }
}

fn fire_schedule() -> FireSchedule {
    FireSchedule {
        name: name("nightly"),
        fire_time: crate::broker::schedules::ScheduleFireTime::new(
            DateTime::<Utc>::from_timestamp_micros(1_700_000_000_123_456).expect("an instant"),
        )
        .expect("a fire time in whole microseconds"),
        command_id: command_id(),
        reason: reason(),
    }
}

fn pause_queue() -> PauseQueue {
    PauseQueue {
        queue: name("default"),
        command_id: command_id(),
        reason: reason(),
    }
}

fn resume_queue() -> ResumeQueue {
    ResumeQueue {
        queue: name("default"),
        command_id: command_id(),
        reason: reason(),
    }
}

fn set_max_open() -> SetMaxOpen {
    SetMaxOpen {
        limit: name("exports"),
        max_open: MaxOpen::new(3).expect("a bound"),
        command_id: command_id(),
        reason: reason(),
    }
}

fn drain_worker() -> DrainWorker {
    DrainWorker {
        worker: WorkerIdText(4),
        command_id: command_id(),
        reason: reason(),
    }
}

/// The payload of the record that `op` gives for a lost reply.
fn payload_of<O: CoreOperation>(op: &O) -> Vec<u8> {
    let LostReplyRepair::Repeat(record) = op.lost_reply() else {
        panic!("a command is repaired by a repeat");
    };
    decode_text_form(TextFormKind::OutcomeUnknown, record.text().as_str())
        .expect("the text form decodes")
}

/// The command that the record of `op` reads back as.
fn read_back<O: CoreOperation>(op: &O) -> LostCommand {
    LostCommand::parse(&payload_of(op)).expect("the record of a command reads back")
}

/// The refusal of `payload`.
fn refusal_of(payload: &[u8]) -> LostCommandRefused {
    match LostCommand::parse(payload) {
        Ok(command) => panic!("the payload reads as {command:?}"),
        Err(refused) => refused,
    }
}

/// The members of the record of `op`, to change one member in a test.
fn members_of<O: CoreOperation>(op: &O) -> Map<String, Value> {
    match serde_json::from_slice(&payload_of(op)).expect("a JSON record") {
        Value::Object(members) => members,
        other @ (Value::Null
        | Value::Bool(_)
        | Value::Number(_)
        | Value::String(_)
        | Value::Array(_)) => panic!("a record is an object, not {other}"),
    }
}

/// The payload of `members`.
fn payload_from(members: &Map<String, Value>) -> Vec<u8> {
    serde_json::to_vec(members).expect("a JSON text")
}

fn top(name: &'static str) -> MemberPath {
    MemberPath {
        object: RecordObject::Record,
        member: name,
    }
}

fn in_target(name: &'static str) -> MemberPath {
    MemberPath {
        object: RecordObject::Member(member::TARGET),
        member: name,
    }
}

/// The name and the record payload of each of the 18 commands.
fn every_record() -> Vec<(LostCommandName, Vec<u8>)> {
    use LostCommandName as Name;
    vec![
        (Name::CancelTaskRun, payload_of(&cancel_task_run())),
        (Name::CancelWorkflowRun, payload_of(&cancel_workflow_run())),
        (
            Name::PauseWorkflowRun,
            payload_of(&PauseWorkflowRun { facts: facts() }),
        ),
        (
            Name::ResumeWorkflowRun,
            payload_of(&ResumeWorkflowRun { facts: facts() }),
        ),
        (
            Name::UnblockWorkflowRun,
            payload_of(&unblock_workflow_run()),
        ),
        (Name::FailWorkflowRun, payload_of(&fail_workflow_run())),
        (
            Name::RequestWorkflowEnd,
            payload_of(&request_workflow_end()),
        ),
        (
            Name::MoveWorkflowToVersion,
            payload_of(&move_workflow_to_version()),
        ),
        (Name::CreateSchedule, payload_of(&create_schedule())),
        (Name::ChangeSchedule, payload_of(&change_schedule())),
        (Name::RemoveSchedule, payload_of(&remove_schedule())),
        (Name::PauseSchedule, payload_of(&pause_schedule())),
        (Name::ResumeSchedule, payload_of(&resume_schedule())),
        (Name::FireSchedule, payload_of(&fire_schedule())),
        (Name::PauseQueue, payload_of(&pause_queue())),
        (Name::ResumeQueue, payload_of(&resume_queue())),
        (Name::SetMaxOpen, payload_of(&set_max_open())),
        (Name::DrainWorker, payload_of(&drain_worker())),
    ]
}

/// The stored bytes of the record of each command, as the writers of the
/// commands wrote them before the reader existed. A change of a writer that
/// changes a record fails here.
const STORED_RECORDS: [(LostCommandName, &str); 18] = [
    (
        LostCommandName::CancelTaskRun,
        r#"{"run":"00000000-0000-0000-0000-000000000002","scope":"STOP_IF_RUNNING","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","op":"cancel_task_run"}"#,
    ),
    (
        LostCommandName::CancelWorkflowRun,
        r#"{"run":"00000000-0000-0000-0000-000000000001","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","running_steps":"INCLUDE_RUNNING","op":"cancel_workflow_run"}"#,
    ),
    (
        LostCommandName::PauseWorkflowRun,
        r#"{"run":"00000000-0000-0000-0000-000000000001","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","op":"pause_workflow_run"}"#,
    ),
    (
        LostCommandName::ResumeWorkflowRun,
        r#"{"run":"00000000-0000-0000-0000-000000000001","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","op":"resume_workflow_run"}"#,
    ),
    (
        LostCommandName::UnblockWorkflowRun,
        r#"{"run":"00000000-0000-0000-0000-000000000001","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","quarantine":3,"op":"unblock_workflow_run"}"#,
    ),
    (
        LostCommandName::FailWorkflowRun,
        r#"{"run":"00000000-0000-0000-0000-000000000001","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","running_steps":"WAITING_OR_CLAIMED_ONLY","op":"fail_workflow_run"}"#,
    ),
    (
        LostCommandName::RequestWorkflowEnd,
        r#"{"run":"00000000-0000-0000-0000-000000000001","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","window_microseconds":"5000007","op":"request_workflow_end"}"#,
    ),
    (
        LostCommandName::MoveWorkflowToVersion,
        r#"{"run":"00000000-0000-0000-0000-000000000001","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","version":2,"op":"move_workflow_to_version"}"#,
    ),
    (
        LostCommandName::CreateSchedule,
        r#"{"name":"nightly","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","pattern":{"kind":"interval","every":"PT1M"},"timezone":"UTC","target":{"task":"report","priority":5,"deadline_after_microseconds":"30000000"},"input_hex":"7b7d","retention_class_id":1,"catch_up":1,"op":"create_schedule"}"#,
    ),
    (
        LostCommandName::ChangeSchedule,
        r#"{"name":"nightly","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","pattern":{"kind":"daily","time":"09:30:00"},"timezone":"Europe/Istanbul","target":{"workflow":"flow","version":2},"input_hex":"5b5d","retention_class_id":2,"catch_up":3,"op":"change_schedule"}"#,
    ),
    (
        LostCommandName::RemoveSchedule,
        r#"{"name":"nightly","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","op":"remove_schedule"}"#,
    ),
    (
        LostCommandName::PauseSchedule,
        r#"{"name":"nightly","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","op":"pause_schedule"}"#,
    ),
    (
        LostCommandName::ResumeSchedule,
        r#"{"name":"nightly","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","op":"resume_schedule"}"#,
    ),
    (
        LostCommandName::FireSchedule,
        r#"{"name":"nightly","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","fire_time_microseconds":"1700000000123456","op":"fire_schedule"}"#,
    ),
    (
        LostCommandName::PauseQueue,
        r#"{"queue":"default","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","op":"pause_queue"}"#,
    ),
    (
        LostCommandName::ResumeQueue,
        r#"{"queue":"default","command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","op":"resume_queue"}"#,
    ),
    (
        LostCommandName::SetMaxOpen,
        r#"{"limit":"exports","max_open":3,"command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","op":"set_max_open"}"#,
    ),
    (
        LostCommandName::DrainWorker,
        r#"{"worker":4,"command_id":"0193b3c4-0000-7000-8000-000000000001","reason":"a lost record","op":"drain_worker"}"#,
    ),
];

#[test]
fn a_task_run_cancel_reads_back_from_its_lost_record_as_the_value_of_its_first_call() {
    for scope in CANCEL_SCOPES {
        let first = CancelTaskRun {
            scope,
            ..cancel_task_run()
        };
        let LostCommand::CancelTaskRun(read) = read_back(&first) else {
            panic!("the record of a task run cancel reads as a task run cancel");
        };
        assert_eq!(read, first);
    }
}

#[test]
fn a_workflow_run_cancel_reads_back_with_its_policy_for_running_steps() {
    for running_steps in EndingTaskPolicy::ALL {
        let first = CancelWorkflowRun {
            running_steps,
            ..cancel_workflow_run()
        };
        let LostCommand::CancelWorkflowRun(read) = read_back(&first) else {
            panic!("the record of a workflow run cancel reads as a workflow run cancel");
        };
        assert_eq!(read, first);
    }
}

#[test]
fn a_workflow_run_pause_reads_back_from_its_lost_record() {
    let first = PauseWorkflowRun { facts: facts() };
    let LostCommand::PauseWorkflowRun(read) = read_back(&first) else {
        panic!("the record of a pause reads as a pause");
    };
    assert_eq!(read, first);
}

#[test]
fn a_workflow_run_resume_reads_back_from_its_lost_record() {
    let first = ResumeWorkflowRun { facts: facts() };
    let LostCommand::ResumeWorkflowRun(read) = read_back(&first) else {
        panic!("the record of a resume reads as a resume");
    };
    assert_eq!(read, first);
}

#[test]
fn an_unblock_reads_back_with_the_quarantine_it_names() {
    let first = unblock_workflow_run();
    let LostCommand::UnblockWorkflowRun(read) = read_back(&first) else {
        panic!("the record of an unblock reads as an unblock");
    };
    assert_eq!(read, first);
}

#[test]
fn a_workflow_run_fail_reads_back_with_its_policy_for_running_steps() {
    for running_steps in EndingTaskPolicy::ALL {
        let first = FailWorkflowRun {
            running_steps,
            ..fail_workflow_run()
        };
        let LostCommand::FailWorkflowRun(read) = read_back(&first) else {
            panic!("the record of a fail reads as a fail");
        };
        assert_eq!(read, first);
    }
}

#[test]
fn an_end_request_reads_back_with_its_window_to_the_microsecond() {
    let first = request_workflow_end();
    let LostCommand::RequestWorkflowEnd(read) = read_back(&first) else {
        panic!("the record of an end request reads as an end request");
    };
    assert_eq!(read, first);
}

#[test]
fn a_version_move_reads_back_with_its_version() {
    let first = move_workflow_to_version();
    let LostCommand::MoveWorkflowToVersion(read) = read_back(&first) else {
        panic!("the record of a version move reads as a version move");
    };
    assert_eq!(read, first);
}

/// `ScheduleDefinition` has no `PartialEq` (its pattern has none): each fact
/// is compared, the pattern in its serde form.
fn assert_same_definition(read: &ScheduleDefinition, first: &ScheduleDefinition) {
    assert_eq!(
        serde_json::to_value(&read.pattern).expect("a pattern value"),
        serde_json::to_value(&first.pattern).expect("a pattern value"),
    );
    assert_eq!(read.timezone, first.timezone);
    assert_eq!(read.target, first.target);
    assert_eq!(read.plain_input, first.plain_input);
    assert_eq!(read.retention_class_id, first.retention_class_id);
    assert_eq!(read.catch_up, first.catch_up);
}

#[test]
fn a_schedule_create_with_a_task_target_reads_back_as_the_value_of_its_first_call() {
    let first = create_schedule();
    let LostCommand::CreateSchedule(read) = read_back(&first) else {
        panic!("the record of a create reads as a create");
    };
    assert_eq!(read.name, first.name);
    assert_eq!(read.command_id, first.command_id);
    assert_eq!(read.reason, first.reason);
    assert_same_definition(&read.definition, &first.definition);
    assert_eq!(payload_of(&*read), payload_of(&first));
}

#[test]
fn a_schedule_change_with_a_workflow_target_reads_back_as_the_value_of_its_first_call() {
    let first = change_schedule();
    let LostCommand::ChangeSchedule(read) = read_back(&first) else {
        panic!("the record of a change reads as a change");
    };
    assert_eq!(read.name, first.name);
    assert_eq!(read.command_id, first.command_id);
    assert_eq!(read.reason, first.reason);
    assert_same_definition(&read.definition, &first.definition);
    assert_eq!(payload_of(&*read), payload_of(&first));
}

#[test]
fn a_task_target_without_priority_and_deadline_reads_back_with_both_absent() {
    let mut first = create_schedule();
    first.definition.target = ScheduleTarget::Task {
        task_name: "report".to_owned(),
        priority: None,
        deadline_after: None,
    };
    let LostCommand::CreateSchedule(read) = read_back(&first) else {
        panic!("the record of a create reads as a create");
    };
    assert_eq!(read.definition.target, first.definition.target);
}

#[test]
fn a_schedule_remove_reads_back_from_its_lost_record() {
    let first = remove_schedule();
    let LostCommand::RemoveSchedule(read) = read_back(&first) else {
        panic!("the record of a remove reads as a remove");
    };
    assert_eq!(read, first);
}

#[test]
fn a_schedule_pause_reads_back_from_its_lost_record() {
    let first = pause_schedule();
    let LostCommand::PauseSchedule(read) = read_back(&first) else {
        panic!("the record of a schedule pause reads as a schedule pause");
    };
    assert_eq!(read, first);
}

#[test]
fn a_schedule_resume_reads_back_from_its_lost_record() {
    let first = resume_schedule();
    let LostCommand::ResumeSchedule(read) = read_back(&first) else {
        panic!("the record of a schedule resume reads as a schedule resume");
    };
    assert_eq!(read, first);
}

#[test]
fn a_schedule_fire_reads_back_with_its_fire_time_to_the_microsecond() {
    let first = fire_schedule();
    let LostCommand::FireSchedule(read) = read_back(&first) else {
        panic!("the record of a fire reads as a fire");
    };
    assert_eq!(read, first);
}

#[test]
fn a_queue_pause_reads_back_from_its_lost_record() {
    let first = pause_queue();
    let LostCommand::PauseQueue(read) = read_back(&first) else {
        panic!("the record of a queue pause reads as a queue pause");
    };
    assert_eq!(read, first);
}

#[test]
fn a_queue_resume_reads_back_from_its_lost_record() {
    let first = resume_queue();
    let LostCommand::ResumeQueue(read) = read_back(&first) else {
        panic!("the record of a queue resume reads as a queue resume");
    };
    assert_eq!(read, first);
}

#[test]
fn a_run_limit_bound_change_reads_back_with_its_bound() {
    let first = set_max_open();
    let LostCommand::SetMaxOpen(read) = read_back(&first) else {
        panic!("the record of a bound change reads as a bound change");
    };
    assert_eq!(read, first);
}

#[test]
fn a_worker_drain_reads_back_with_its_worker() {
    let first = drain_worker();
    let LostCommand::DrainWorker(read) = read_back(&first) else {
        panic!("the record of a drain reads as a drain");
    };
    assert_eq!(read, first);
}

#[test]
fn the_record_of_each_command_keeps_its_stored_bytes() {
    let records = every_record();
    assert_eq!(records.len(), STORED_RECORDS.len());
    let differing: Vec<String> = records
        .iter()
        .zip(STORED_RECORDS.iter())
        .filter_map(|((name, payload), (stored_name, stored))| {
            let written = String::from_utf8_lossy(payload);
            (name != stored_name || written != *stored).then(|| format!("{name}: {written}"))
        })
        .collect();
    assert!(
        differing.is_empty(),
        "records that differ from their stored bytes:\n{}",
        differing.join("\n"),
    );
}

#[test]
fn every_operation_name_that_a_writer_uses_is_one_of_the_eighteen_names_the_parser_reads() {
    let names: Vec<&str> = LostCommandName::ALL
        .iter()
        .map(|name| name.as_str())
        .collect();
    assert_eq!(
        names,
        [
            "cancel_task_run",
            "cancel_workflow_run",
            "pause_workflow_run",
            "resume_workflow_run",
            "unblock_workflow_run",
            "fail_workflow_run",
            "request_workflow_end",
            "move_workflow_to_version",
            "create_schedule",
            "change_schedule",
            "remove_schedule",
            "pause_schedule",
            "resume_schedule",
            "fire_schedule",
            "pause_queue",
            "resume_queue",
            "set_max_open",
            "drain_worker",
        ],
    );
    for (name, payload) in every_record() {
        let written: Value = serde_json::from_slice(&payload).expect("a JSON record");
        assert_eq!(written[member::OP], name.as_str());
        let command = LostCommand::parse(&payload).expect("the record reads back");
        assert_eq!(command.name(), name);
    }
}

#[test]
fn the_fallback_record_that_names_only_its_operation_is_refused_as_naming_the_operation_only() {
    for op in LostCommandName::ALL {
        let text = named_text(op.as_str());
        let payload = decode_text_form(TextFormKind::OutcomeUnknown, text.as_str())
            .expect("the text form decodes");
        assert_eq!(
            refusal_of(&payload),
            LostCommandRefused::NamesTheOperationOnly { op },
        );
    }
}

#[test]
fn a_record_whose_operation_is_no_command_is_refused_with_the_name_it_holds() {
    assert_eq!(
        refusal_of(br#"{"op":"rename_queue","queue":"default"}"#),
        LostCommandRefused::OperationUnknown {
            op: UnknownName::Whole("rename_queue".to_owned()),
        },
    );
}

#[test]
fn an_unknown_operation_name_above_the_kept_bound_keeps_its_first_bytes_and_its_length() {
    let long = format!("a{}", "\u{e9}".repeat(UNKNOWN_NAME_KEPT_BYTES));
    let payload = json!({ member::OP: long }).to_string();
    let kept = format!("a{}", "\u{e9}".repeat(UNKNOWN_NAME_KEPT_BYTES / 2 - 1));
    assert_eq!(
        refusal_of(payload.as_bytes()),
        LostCommandRefused::OperationUnknown {
            op: UnknownName::Cut {
                first_bytes: kept,
                length: long.len(),
            },
        },
    );
}

#[test]
fn a_record_without_an_operation_or_with_an_operation_that_is_no_text_is_refused_by_that_cause() {
    assert_eq!(
        refusal_of(br#"{"queue":"default"}"#),
        LostCommandRefused::OperationMissing,
    );
    assert_eq!(
        refusal_of(br#"{"op":7,"queue":"default"}"#),
        LostCommandRefused::OperationNotText,
    );
}

#[test]
fn a_payload_that_is_json_but_no_object_is_refused_as_not_an_object() {
    for payload in [
        &b"[1,2]"[..],
        &b"\"pause_queue\""[..],
        &b"null"[..],
        &b"3"[..],
    ] {
        assert_eq!(refusal_of(payload), LostCommandRefused::NotAnObject);
    }
}

#[test]
fn a_payload_that_breaks_the_strict_json_rule_is_refused_with_the_cause_of_the_reader() {
    assert_eq!(
        refusal_of(b""),
        LostCommandRefused::NotStrictJson {
            cause: StrictJsonError::Empty,
        },
    );
    assert!(matches!(
        refusal_of(br#"{"op":"pause_queue","op":"pause_queue"}"#),
        LostCommandRefused::NotStrictJson {
            cause: StrictJsonError::DuplicateKey { .. },
        }
    ));
    assert!(matches!(
        refusal_of(br#"{"op":"pause_queue""#),
        LostCommandRefused::NotStrictJson {
            cause: StrictJsonError::Syntax { .. },
        }
    ));
}

#[cfg(not(feature = "arbitrary-precision"))]
#[test]
fn an_integer_beyond_the_range_of_the_json_reader_is_refused_as_not_readable() {
    let payload = format!(r#"{{"op":"drain_worker","worker":{}}}"#, "9".repeat(400));
    assert_eq!(
        refusal_of(payload.as_bytes()),
        LostCommandRefused::JsonValueNotReadable,
    );
}

#[test]
fn a_record_without_a_member_of_its_operation_is_refused_with_the_path_of_the_member() {
    let mut members = members_of(&pause_queue());
    let _reason: Option<Value> = members.remove(member::REASON);
    assert_eq!(
        refusal_of(&payload_from(&members)),
        LostCommandRefused::MemberMissing {
            path: top(member::REASON),
        },
    );
    let mut members = members_of(&create_schedule());
    let Some(Value::Object(target)) = members.get_mut(member::TARGET) else {
        panic!("a task target is an object");
    };
    let _priority: Option<Value> = target.remove(member::PRIORITY);
    assert_eq!(
        refusal_of(&payload_from(&members)),
        LostCommandRefused::MemberMissing {
            path: in_target(member::PRIORITY),
        },
    );
}

/// The refusal of the record of `op` with the member `name` set to `value`.
fn refusal_with<O: CoreOperation>(op: &O, name: &str, value: Value) -> LostCommandRefused {
    let mut members = members_of(op);
    let _earlier: Option<Value> = members.insert(name.to_owned(), value);
    refusal_of(&payload_from(&members))
}

#[test]
fn a_member_that_its_type_refuses_is_malformed_with_the_path_of_the_member() {
    let other_uuid_version = "00000000-0000-4000-8000-000000000001";
    let upper_case_id = "0193B3C4-0000-7000-8000-000000000001";
    let cases: [(&'static str, Value); 8] = [
        (member::MAX_OPEN, json!(0)),
        (member::MAX_OPEN, json!(RUN_LIMIT_ABOVE_MAXIMUM)),
        (member::MAX_OPEN, json!("3")),
        (member::MAX_OPEN, json!(3.0)),
        (member::COMMAND_ID, json!(other_uuid_version)),
        (member::COMMAND_ID, json!(upper_case_id)),
        (member::REASON, json!("")),
        (member::LIMIT, json!("")),
    ];
    for (name, value) in cases {
        assert_eq!(
            refusal_with(&set_max_open(), name, value),
            LostCommandRefused::MemberMalformed { path: top(name) },
        );
    }
}

/// A run limit bound one above the maximum.
const RUN_LIMIT_ABOVE_MAXIMUM: u32 = crate::core::defaults::RUN_LIMIT_MAXIMUM + 1;

#[test]
fn a_text_member_in_another_spelling_than_its_writer_writes_is_malformed() {
    let window_cases = [
        json!("05000007"),
        json!("+5000007"),
        json!(5_000_007),
        json!("0"),
    ];
    for value in window_cases {
        assert_eq!(
            refusal_with(&request_workflow_end(), member::WINDOW_MICROSECONDS, value),
            LostCommandRefused::MemberMalformed {
                path: top(member::WINDOW_MICROSECONDS),
            },
        );
    }
    for value in [json!("7B7D"), json!("7b7"), json!("7g")] {
        assert_eq!(
            refusal_with(&create_schedule(), member::INPUT_HEX, value),
            LostCommandRefused::MemberMalformed {
                path: top(member::INPUT_HEX),
            },
        );
    }
    let pattern_cases = [json!({"kind": "interval", "every": "PT0S"}), json!("PT1M")];
    for value in pattern_cases {
        assert_eq!(
            refusal_with(&create_schedule(), member::PATTERN, value),
            LostCommandRefused::MemberMalformed {
                path: top(member::PATTERN),
            },
        );
    }
}

#[test]
fn a_schedule_target_that_names_no_task_and_no_workflow_is_malformed() {
    assert_eq!(
        refusal_with(
            &create_schedule(),
            member::TARGET,
            json!({"queue": "default"})
        ),
        LostCommandRefused::MemberMalformed {
            path: top(member::TARGET),
        },
    );
    assert_eq!(
        refusal_with(&create_schedule(), member::TARGET, json!("report")),
        LostCommandRefused::MemberMalformed {
            path: top(member::TARGET),
        },
    );
}

#[test]
fn a_record_with_a_member_that_its_writer_does_not_write_is_refused_with_its_object_and_name() {
    assert_eq!(
        refusal_with(&pause_queue(), "queue_id", json!(1)),
        LostCommandRefused::MemberUnknown {
            object: RecordObject::Record,
            name: UnknownName::Whole("queue_id".to_owned()),
        },
    );
    let mut members = members_of(&create_schedule());
    let Some(Value::Object(target)) = members.get_mut(member::TARGET) else {
        panic!("a task target is an object");
    };
    let _earlier: Option<Value> = target.insert(member::WORKFLOW.to_owned(), json!("flow"));
    assert_eq!(
        refusal_of(&payload_from(&members)),
        LostCommandRefused::MemberUnknown {
            object: RecordObject::Member(member::TARGET),
            name: UnknownName::Whole(member::WORKFLOW.to_owned()),
        },
    );
}

#[test]
fn a_refusal_names_the_path_of_its_member_in_its_text() {
    let refused = LostCommandRefused::MemberMissing {
        path: in_target(member::PRIORITY),
    };
    assert_eq!(
        refused.to_string(),
        "the record of a lost command has no member 'target.priority'",
    );
}
