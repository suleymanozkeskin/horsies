//! The event contract: the structure of the contract (closed or bounded
//! forms, listed types, names), one test per refusal of the codec, the
//! conversion from the decoded feed event, the shared wire vectors, and the
//! snapshot of the contract version.

mod form_vectors;

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use serde_json::json;
use uuid::Uuid;

use super::*;
use crate::catalog::{
    BuiltInCode, CancelCause, ChildProcessExitKind, DeadlineCause, DeployCode, QuarantineReason,
    RunEndKind, SeatEndCode, WakeUpEndCode, WorkflowCommand, WorkflowFailureCause,
    WorkflowRunStateCode, WorkflowStateChangeCause,
};
use crate::core::boot_failure::ShortageErrno;
use crate::core::bounded_values::BoundedText;
use crate::core::config::bounded::BoundedU32;
use crate::core::frame_values::ProcessId;
use crate::core::task::ExecutionMode;
use crate::events::feed_codes::HookNotStartedCause;
use crate::feed::event::{
    AttemptFailureCode, ChildProcessIncident, CommandFacts, CommandIssuerFacts, DeclaredErrorCode,
    FeedEvent, FireRefusalCode, IncidentExecutionMode, IncidentSuspects, RunOrigin,
    ScheduleFireRefused, TaskRunEndCause, TaskRunEvent, WorkflowRunEvent,
};
use crate::feed::notices::{notice_of, NoticeRefusal};
use crate::telemetry::labels::ReplaceReason;

/// The largest text bound that a field of the contract may have.
const MOST_TEXT_CHARS: usize = MAX_EVENT_TRACE_CARRIER_CHARS;

fn value_type(name: &str) -> &'static NamedType {
    EVENT_VALUE_TYPES
        .iter()
        .find(|named| named.name == name)
        .unwrap_or_else(|| panic!("{name} is not a value type of the contract"))
}

fn code_unions() -> Vec<CodeUnion> {
    let mut unions: Vec<CodeUnion> = Vec::new();
    for field in all_fields() {
        if let ValueForm::Codes(union) = field.form {
            if !unions.contains(union) {
                unions.push(*union);
            }
        }
    }
    unions
}

/// Every field of the contract: the fields of the events, then the fields
/// of the variants of the value types.
fn all_fields() -> Vec<EventField> {
    let mut fields: Vec<EventField> = EVENT_TYPES
        .iter()
        .flat_map(|event| event.fields.iter().copied())
        .collect();
    for named in EVENT_VALUE_TYPES {
        if let NamedShape::Variants { variants } = named.shape {
            fields.extend(
                variants
                    .iter()
                    .flat_map(|variant| variant.fields.iter().copied()),
            );
        }
    }
    fields
}

/// The names of the closed types that `fields` hold.
fn named_forms(fields: &[EventField]) -> Vec<&'static str> {
    fields
        .iter()
        .filter_map(|field| named_in(field.form))
        .collect()
}

/// The name of the closed type that `form` is, or that the items of its list
/// are.
fn named_in(form: ValueForm) -> Option<&'static str> {
    match form {
        ValueForm::Named(name) => Some(name),
        ValueForm::List { item, .. } => named_in(*item),
        ValueForm::Uuid
        | ValueForm::Text { .. }
        | ValueForm::WholeNumber { .. }
        | ValueForm::Duration
        | ValueForm::Time
        | ValueForm::Codes(_) => None,
    }
}

#[test]
fn every_field_has_a_closed_or_bounded_form() {
    for field in all_fields() {
        match field.form {
            ValueForm::Uuid | ValueForm::Duration | ValueForm::Time => {}
            ValueForm::Text { max_chars } => {
                assert!((1..=MOST_TEXT_CHARS).contains(&max_chars), "{}", field.name);
            }
            ValueForm::WholeNumber { min, max } => assert!(min <= max, "{}", field.name),
            ValueForm::Codes(union) => assert!(!union.catalogs.is_empty(), "{}", field.name),
            ValueForm::List {
                max_items,
                max_wire_bytes,
                ..
            } => assert!(max_items > 0 && max_wire_bytes > 0, "{}", field.name),
            ValueForm::Named(name) => match value_type(name).shape {
                NamedShape::Choice { values } => assert!(!values.is_empty(), "{name}"),
                NamedShape::Variants { variants } => assert!(!variants.is_empty(), "{name}"),
            },
        }
    }
}

#[test]
fn every_value_type_is_listed_once_after_the_types_it_names_and_is_used() {
    let names: Vec<&str> = EVENT_VALUE_TYPES.iter().map(|named| named.name).collect();
    let unique: BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(unique.len(), names.len());
    for (position, named) in EVENT_VALUE_TYPES.iter().enumerate() {
        if let NamedShape::Variants { variants } = named.shape {
            for variant in variants {
                for used in named_forms(variant.fields) {
                    let used_at = names
                        .iter()
                        .position(|name| *name == used)
                        .unwrap_or_else(|| panic!("{used} is not listed"));
                    assert!(used_at < position, "{used} comes after {}", named.name);
                }
            }
        }
    }
    let used: BTreeSet<&str> = named_forms(&all_fields()).into_iter().collect();
    assert_eq!(used, unique);
}

#[test]
fn contract_names_are_unique_python_identifiers() {
    let identifier = |text: &str| {
        text.chars()
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic())
            && text
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || character == '_')
    };
    let mut names: Vec<&str> = EVENT_TYPES.iter().map(|event| event.name).collect();
    names.extend(EVENT_VALUE_TYPES.iter().map(|named| named.name));
    for named in EVENT_VALUE_TYPES {
        if let NamedShape::Variants { variants } = named.shape {
            names.extend(variants.iter().map(|variant| variant.type_name));
        }
    }
    names.extend(code_unions().iter().map(|union| union.alias_name));
    let unique: BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(unique.len(), names.len(), "{names:?}");
    for name in names {
        assert!(identifier(name), "{name}");
    }
    for field in all_fields() {
        assert!(identifier(field.name), "{}", field.name);
    }
}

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

fn pid(value: u32) -> ProcessId {
    ProcessId::new(value).unwrap()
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

fn task_notice(event: TaskRunNotice) -> AnyEvent {
    notice(FeedEventNotice::TaskRun { event })
}

fn workflow_notice(event: WorkflowRunNotice) -> AnyEvent {
    notice(FeedEventNotice::WorkflowRun { event })
}

/// The task run events of the vectors.
fn task_vectors() -> Vec<(&'static str, AnyEvent)> {
    let sent = |origin: OriginNotice| {
        task_notice(TaskRunNotice::Sent {
            run: vector_run(),
            task_name: text("send_email"),
            origin,
        })
    };
    let ended = |end: RunEndKind, cause: TaskEndCauseNotice| {
        task_notice(TaskRunNotice::Ended {
            run: vector_run(),
            end,
            cause,
        })
    };
    vec![
        ("task_run_sent_by_caller", sent(OriginNotice::SentByCaller)),
        (
            "task_run_sent_by_schedule",
            sent(OriginNotice::ScheduledFire {
                schedule: text("nightly"),
                fire_time: time(VECTOR_AT),
            }),
        ),
        (
            "task_run_sent_by_a_run_step",
            sent(OriginNotice::SentByRun {
                run: RunRefNotice::Workflow { id: other_run() },
                step: OptionalStep::Present { value: number(2) },
            }),
        ),
        (
            "task_run_sent_as_a_rerun",
            sent(OriginNotice::RerunOf {
                source: RunRefNotice::Task { id: other_run() },
            }),
        ),
        (
            "task_run_sent_by_an_end_hook",
            sent(OriginNotice::EndHookOf {
                run: other_run(),
                step: OptionalStep::Absent,
            }),
        ),
        (
            "task_run_ended_completed",
            ended(RunEndKind::Completed, TaskEndCauseNotice::NoCause),
        ),
        (
            "task_run_ended_with_a_declared_error_code_only",
            ended(
                RunEndKind::Failed,
                TaskEndCauseNotice::DeclaredError {
                    code: text("QUOTA_EXHAUSTED"),
                },
            ),
        ),
        (
            "task_run_ended_with_a_built_in_code",
            ended(
                RunEndKind::Failed,
                TaskEndCauseNotice::BuiltIn {
                    code: BuiltInCode::TaskTimeout,
                },
            ),
        ),
        (
            "task_run_ended_cancelled",
            ended(
                RunEndKind::Cancelled,
                TaskEndCauseNotice::Cancel {
                    cause: CancelCause::ALL[0],
                },
            ),
        ),
        (
            "task_run_ended_at_a_stop_request",
            ended(
                RunEndKind::Cancelled,
                TaskEndCauseNotice::StoppedAtStopRequest,
            ),
        ),
        (
            "task_run_ended_past_its_deadline",
            ended(
                RunEndKind::DeadlinePassed,
                TaskEndCauseNotice::Deadline {
                    cause: DeadlineCause::ALL[0],
                },
            ),
        ),
        (
            "attempt_superseded_with_a_built_in_code",
            task_notice(TaskRunNotice::AttemptSuperseded {
                run: vector_run(),
                attempt: number(2),
                ended_how: SeatEndCode::ALL[0],
                code: FailureNotice::BuiltIn {
                    code: BuiltInCode::TaskStuck,
                },
            }),
        ),
        (
            "attempt_superseded_with_a_declared_error",
            task_notice(TaskRunNotice::AttemptSuperseded {
                run: vector_run(),
                attempt: number(1),
                ended_how: SeatEndCode::ALL[0],
                code: FailureNotice::DeclaredError {
                    code: text("TRANSIENT_DOWN"),
                },
            }),
        ),
    ]
}

/// The workflow run events of the vectors.
fn workflow_vectors() -> Vec<(&'static str, AnyEvent)> {
    let command = CommandNotice::Command {
        command_id: other_run(),
        issued_by: CommandIssuerNotice::DurableRun {
            workflow_run: vector_run(),
            step: 4,
        },
    };
    vec![
        (
            "workflow_run_started",
            workflow_notice(WorkflowRunNotice::Started {
                run: vector_run(),
                workflow_name: text("onboarding"),
                workflow_version: number(3),
                origin: OriginNotice::SentByCaller,
            }),
        ),
        (
            "workflow_signal_accepted",
            workflow_notice(WorkflowRunNotice::SignalAccepted {
                run: vector_run(),
                signal: text("approved"),
                delivery: SignalDeliveryNotice::Buffered,
            }),
        ),
        (
            "workflow_end_requested",
            workflow_notice(WorkflowRunNotice::EndRequested {
                run: vector_run(),
                window_ends_at: time(VECTOR_AT),
                reason: EndRequestReasonNotice::Given {
                    value: text("maintenance"),
                },
            }),
        ),
        (
            "workflow_end_requested_with_an_erased_reason",
            workflow_notice(WorkflowRunNotice::EndRequested {
                run: vector_run(),
                window_ends_at: time(VECTOR_AT),
                reason: EndRequestReasonNotice::Erased,
            }),
        ),
        (
            "workflow_signal_consumed",
            workflow_notice(WorkflowRunNotice::SignalConsumed {
                run: vector_run(),
                signal: text("approved"),
                signal_seq: 7,
                step: number(1),
            }),
        ),
        (
            "workflow_wake_up_ended",
            workflow_notice(WorkflowRunNotice::WakeUpEnded {
                run: vector_run(),
                generation: 5,
                began_at: time(VECTOR_AT),
                ended_at: time(VECTOR_AT + 1_000_000),
                worker_id: 12,
                steps_recorded: 3,
                ended_how: WakeUpEndCode::ALL[0],
                exit_kind: OptionalExitKind::Present {
                    value: ChildProcessExitKind::ALL[0],
                },
                exit_value: OptionalCount::Present { value: -9 },
            }),
        ),
        (
            "workflow_ended_completed",
            workflow_notice(WorkflowRunNotice::Ended {
                run: vector_run(),
                event_seq: 18,
                end: RunEndKind::Completed,
                cause: WorkflowEndCauseNotice::NoCause,
                command: CommandNotice::NoCommand,
                reason: OptionalReason::Absent,
            }),
        ),
        (
            "workflow_ended_failed_with_a_declared_error_code",
            workflow_notice(WorkflowRunNotice::Ended {
                run: vector_run(),
                event_seq: 19,
                end: RunEndKind::Failed,
                cause: WorkflowEndCauseNotice::DeclaredError {
                    code: text("QUOTA_EXHAUSTED"),
                },
                command: CommandNotice::NoCommand,
                reason: OptionalReason::Absent,
            }),
        ),
        (
            "workflow_ended_failed_with_a_workflow_failure_cause",
            workflow_notice(WorkflowRunNotice::Ended {
                run: vector_run(),
                event_seq: 21,
                end: RunEndKind::Failed,
                cause: WorkflowEndCauseNotice::WorkflowFailure {
                    cause: WorkflowFailureCause::EndJoinNotMet,
                },
                command: CommandNotice::NoCommand,
                reason: OptionalReason::Absent,
            }),
        ),
        (
            "workflow_ended_cancelled_by_a_command",
            workflow_notice(WorkflowRunNotice::Ended {
                run: vector_run(),
                event_seq: 20,
                end: RunEndKind::Cancelled,
                cause: WorkflowEndCauseNotice::Cancel {
                    cause: CancelCause::CancelledByOperator,
                },
                command: command.clone(),
                reason: OptionalReason::Present {
                    value: text("customer asked"),
                },
            }),
        ),
        (
            "workflow_ended_past_deadline",
            workflow_notice(WorkflowRunNotice::Ended {
                run: vector_run(),
                event_seq: 22,
                end: RunEndKind::DeadlinePassed,
                cause: WorkflowEndCauseNotice::Deadline {
                    cause: DeadlineCause::WorkflowRunDeadlinePassed,
                },
                command: CommandNotice::NoCommand,
                reason: OptionalReason::Absent,
            }),
        ),
        (
            "workflow_state_changed_by_a_command",
            workflow_notice(WorkflowRunNotice::StateChanged {
                run: vector_run(),
                event_seq: 9,
                cause: WorkflowStateChangeCause::ALL[0],
                state: WorkflowRunStateCode::Paused,
                command: command.clone(),
                reason: OptionalReason::Present {
                    value: text("deploy window"),
                },
            }),
        ),
        (
            "workflow_state_changed_quarantine_lifted_by_an_operator_cancel",
            workflow_notice(WorkflowRunNotice::StateChanged {
                run: vector_run(),
                event_seq: 12,
                cause: WorkflowStateChangeCause::QuarantineLiftedByOperatorCancel,
                state: WorkflowRunStateCode::Ending,
                command: CommandNotice::Command {
                    command_id: other_run(),
                    issued_by: CommandIssuerNotice::Operator,
                },
                reason: OptionalReason::Absent,
            }),
        ),
        (
            "workflow_state_changed_quarantine_lifted_by_a_run_cancel",
            workflow_notice(WorkflowRunNotice::StateChanged {
                run: vector_run(),
                event_seq: 13,
                cause: WorkflowStateChangeCause::QuarantineLiftedByRunCancel,
                state: WorkflowRunStateCode::Ending,
                command: command.clone(),
                reason: OptionalReason::Absent,
            }),
        ),
        (
            "workflow_quarantined_with_no_detail",
            workflow_notice(WorkflowRunNotice::Quarantined {
                run: vector_run(),
                quarantine_seq: 11,
                reason: QuarantineReason::ALL[0],
                since: time(VECTOR_AT),
            }),
        ),
        (
            "workflow_command_applied",
            workflow_notice(WorkflowRunNotice::CommandApplied {
                run: vector_run(),
                event_seq: 12,
                action: WorkflowCommand::Pause,
                command: CommandNotice::Command {
                    command_id: other_run(),
                    issued_by: CommandIssuerNotice::Operator,
                },
                reason: OptionalReason::Absent,
            }),
        ),
        (
            "workflow_end_hook_not_started",
            workflow_notice(WorkflowRunNotice::EndHookNotStarted {
                run: vector_run(),
                step: OptionalStep::Absent,
                hook: HookNumber::try_from(1).expect("a hook number"),
                cause: HookNotStartedNotice::RunLimitFull,
            }),
        ),
        (
            "workflow_step_recorded",
            workflow_notice(WorkflowRunNotice::StepRecorded {
                run: vector_run(),
                event_seq: 13,
                step: number(2),
                kind: StepKindNotice::Sleep,
                state: StepStateNotice::Succeeded,
            }),
        ),
        (
            "workflow_child_step_kept_running",
            workflow_notice(WorkflowRunNotice::ChildStepKeptRunning {
                run: vector_run(),
                event_seq: 14,
                step: number(2),
                child: other_run(),
            }),
        ),
        (
            "workflow_signal_not_consumed_at_end",
            workflow_notice(WorkflowRunNotice::SignalNotConsumedAtEnd {
                run: vector_run(),
                event_seq: 15,
                signal: text("approved"),
            }),
        ),
        (
            "workflow_duplicate_inbox_item_dropped",
            workflow_notice(WorkflowRunNotice::DuplicateInboxItemDropped {
                run: vector_run(),
                item_kind: InboxItemNotice::ReplyArrived,
            }),
        ),
        (
            "workflow_version_moved",
            workflow_notice(WorkflowRunNotice::VersionMoved {
                run: vector_run(),
                event_seq: 16,
                version: number(4),
            }),
        ),
        (
            "workflow_version_move_refused",
            workflow_notice(WorkflowRunNotice::VersionMoveRefused {
                run: vector_run(),
                event_seq: 17,
                version: number(5),
                detail: text("the call at step 3 has another input"),
            }),
        ),
    ]
}

/// The other feed events of the vectors.
fn other_vectors() -> Vec<(&'static str, AnyEvent)> {
    vec![
        (
            "child_process_incident",
            notice(FeedEventNotice::ChildProcessIncident {
                incident_id: 21,
                at: time(VECTOR_AT),
                execution_mode: IncidentModeNotice::SharedThread,
                exit_kind: ChildProcessExitKind::ALL[0],
                worker_id: 3,
                exit_value: OptionalCount::Absent,
                suspect_count: number(2),
                suspects: IncidentSuspectsNotice::Groups {
                    groups: SuspectGroupList::new(vec![
                        SuspectGroupNotice::TaskRuns {
                            name: text("jobs.send_mail"),
                            count: number(3),
                            already_suspects: number(1),
                            runs: SuspectRunIds::new(vec![vector_run(), other_run()]).unwrap(),
                        },
                        SuspectGroupNotice::WorkflowRuns {
                            name: text("billing.monthly"),
                            version: number(2),
                            count: number(1),
                            already_suspects: number(0),
                            runs: SuspectRunIds::new(vec![vector_run()]).unwrap(),
                        },
                    ])
                    .unwrap(),
                },
            }),
        ),
        (
            "child_process_incident_dropped_by_retention",
            notice(FeedEventNotice::ChildProcessIncident {
                incident_id: 22,
                at: time(VECTOR_AT),
                execution_mode: IncidentModeNotice::SharedAsync,
                exit_kind: ChildProcessExitKind::ALL[0],
                worker_id: 3,
                exit_value: OptionalCount::Present { value: 11 },
                suspect_count: number(2),
                suspects: IncidentSuspectsNotice::DroppedByRetention,
            }),
        ),
        (
            "schedule_fire_refused",
            notice(FeedEventNotice::ScheduleFireRefused {
                schedule: text("nightly"),
                fire_time: time(VECTOR_AT),
                code: FireRefusalNotice::RunLimitFull,
                refused_at: time(VECTOR_AT + 1),
                skipped_before: number(2),
            }),
        ),
        (
            "held_call_refused",
            notice(FeedEventNotice::HeldCallRefused {
                call: vector_run(),
                verb: HeldCallVerbNotice::Start,
                run: HeldCallRunNotice::Run {
                    run: RunRefNotice::Workflow { id: vector_run() },
                },
                definition: HeldCallDefinitionNotice::Workflow {
                    name: text("billing.monthly"),
                    version: number(2),
                },
                item: OptionalItem::Absent,
                refusal: HeldCallRefusalNotice::Reason {
                    code: HeldCallReasonNotice::KeyConflict,
                },
                refused_at: time(VECTOR_AT),
            }),
        ),
        (
            "held_batch_refused",
            notice(FeedEventNotice::HeldCallRefused {
                call: vector_run(),
                verb: HeldCallVerbNotice::SendBatch,
                run: HeldCallRunNotice::RunsOfBatch,
                definition: HeldCallDefinitionNotice::NotRegistered {
                    name: text("jobs.gone"),
                },
                item: OptionalItem::Present { value: number(3) },
                refusal: HeldCallRefusalNotice::Deploy {
                    code: DeployCode::TaskNotRegistered,
                },
                refused_at: time(VECTOR_AT),
            }),
        ),
    ]
}

/// The event of each vector of `tests/fixtures/event_wire/vectors.json`, by
/// the vector's name: the hand-written events, then one event for each form of
/// the contract that they do not hold.
fn vector_events() -> Vec<(String, AnyEvent)> {
    let mut events: Vec<(String, AnyEvent)> = task_vectors()
        .into_iter()
        .chain(workflow_vectors())
        .chain(other_vectors())
        .map(|(name, event)| (name.to_owned(), event))
        .collect();
    events.extend(form_vectors::form_vectors(&events));
    events
}

fn vector_event(name: &str) -> AnyEvent {
    vector_events()
        .into_iter()
        .find(|(vector, _)| vector == name)
        .map(|(_, event)| event)
        .unwrap_or_else(|| panic!("no vector event {name}"))
}

fn fixture_path(relative: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(relative)
}

/// The vectors file: `contract_version`, and `vectors` of `name` and
/// `wire`.
fn wire_vectors() -> WireValue {
    let path = fixture_path("tests/fixtures/event_wire/vectors.json");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    serde_json::from_str(&text).unwrap()
}

/// The text of the vectors file for the current events.
fn vectors_text() -> String {
    let vectors: Vec<WireValue> = vector_events()
        .iter()
        .map(|(name, event)| json!({"name": name, "wire": encode_event(event).unwrap()}))
        .collect();
    let file = json!({"contract_version": EVENT_CONTRACT_VERSION, "vectors": vectors});
    let mut text = serde_json::to_string_pretty(&file).unwrap();
    text.push('\n');
    text
}

#[test]
fn the_wire_vectors_are_the_encoding_of_the_vector_events() {
    let file = wire_vectors();
    assert_eq!(file["contract_version"], json!(EVENT_CONTRACT_VERSION));
    let vectors = file["vectors"].as_array().unwrap();
    let events = vector_events();
    let file_names: Vec<&str> = vectors
        .iter()
        .map(|vector| vector["name"].as_str().unwrap())
        .collect();
    let event_names: Vec<&str> = events.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(file_names, event_names);
    for (vector, (name, event)) in vectors.iter().zip(&events) {
        let wire = &vector["wire"];
        assert_eq!(&encode_event(event).unwrap(), wire, "{name}");
        assert_eq!(&decode_event(wire).unwrap(), event, "{name}");
    }
    let covered: BTreeSet<&str> = events
        .iter()
        .map(|(_, event)| event.event_type().name)
        .collect();
    let all: BTreeSet<&str> = EVENT_TYPES.iter().map(|event| event.name).collect();
    assert_eq!(covered, all);
}

/// Writes the fixtures of the current contract version: the vectors file and
/// the snapshot. Run it with `--ignored` after a change of the contract.
#[test]
#[ignore = "writes the fixture files of the contract version"]
fn write_the_event_fixtures_of_the_contract_version() {
    std::fs::write(
        fixture_path("tests/fixtures/event_wire/vectors.json"),
        vectors_text(),
    )
    .unwrap();
    std::fs::write(
        fixture_path(&format!(
            "tests/fixtures/event_contract/v{EVENT_CONTRACT_VERSION}.txt"
        )),
        contract_snapshot(),
    )
    .unwrap();
}

#[test]
fn every_feed_event_variant_has_a_vector() {
    let tags = |wire: WireValue, depth: usize| -> Vec<String> {
        let mut found = Vec::new();
        let mut current = wire;
        for _level in 0..depth {
            let Some(items) = current.as_array() else {
                break;
            };
            found.push(items[0].as_str().unwrap().to_owned());
            current = items.get(1).cloned().unwrap_or(WireValue::Null);
        }
        found
    };
    let mut seen: BTreeSet<Vec<String>> = BTreeSet::new();
    for (_, event) in vector_events() {
        // The event tag, the feed event variant, and the variant of the run
        // event.
        seen.insert(tags(encode_event(&event).unwrap(), 3));
    }
    let leaf_variants = |type_name: &str| -> BTreeSet<&'static str> {
        match value_type(type_name).shape {
            NamedShape::Variants { variants } => variants.iter().map(|v| v.tag).collect(),
            NamedShape::Choice { .. } => BTreeSet::new(),
        }
    };
    let path_is = |path: &Vec<String>, family: &str, variant: &str| {
        path.get(1).map(String::as_str) == Some(family)
            && path.get(2).map(String::as_str) == Some(variant)
    };
    for variant in leaf_variants("TaskRunNotice") {
        assert!(
            seen.iter().any(|path| path_is(path, "TaskRun", variant)),
            "no vector of the task run event {variant}"
        );
    }
    for variant in leaf_variants("WorkflowRunNotice") {
        assert!(
            seen.iter()
                .any(|path| path_is(path, "WorkflowRun", variant)),
            "no vector of the workflow run event {variant}"
        );
    }
    for variant in leaf_variants("FeedEventNotice") {
        assert!(
            seen.iter()
                .any(|path| path.get(1).map(String::as_str) == Some(variant)),
            "no vector of the feed event {variant}"
        );
    }
}

// ---------------------------------------------------------------------------
// The refusals of the codec
// ---------------------------------------------------------------------------

fn malformed(wire: &WireValue) -> (&'static str, DecodeRefusal) {
    match decode_event(wire) {
        Err(EventDecodeError::Malformed { event, refusal }) => (event, refusal),
        other => panic!("{wire} is not refused as malformed: {other:?}"),
    }
}

/// The wire of the vector `name`, with the item at `path` (indexes into
/// the nested arrays) replaced by `value`.
fn with_replaced(name: &str, path: &[usize], value: WireValue) -> WireValue {
    let mut wire = encode_event(&vector_event(name)).unwrap();
    let mut slot = &mut wire;
    for index in path {
        slot = &mut slot.as_array_mut().unwrap()[*index];
    }
    *slot = value;
    wire
}

#[test]
fn a_value_that_is_not_an_array_with_a_tag_is_not_an_event() {
    for wire in [
        json!({"tag": "FeedNotice"}),
        json!([]),
        json!([1, 2]),
        json!("FeedNotice"),
    ] {
        assert_eq!(
            decode_event(&wire),
            Err(EventDecodeError::NotAnEvent),
            "{wire}"
        );
    }
}

#[test]
fn an_unknown_tag_is_named_and_cut() {
    assert_eq!(
        decode_event(&json!(["TaskStarted", 1])),
        Err(EventDecodeError::UnknownEventType {
            tag: RefusedName::cut("TaskStarted")
        })
    );
    let long = "X".repeat(MAX_REFUSED_NAME_CHARS + 10);
    match decode_event(&json!([long])) {
        Err(EventDecodeError::UnknownEventType { tag }) => {
            assert_eq!(tag.as_str().chars().count(), MAX_REFUSED_NAME_CHARS);
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_retired_lifecycle_event_tag_is_an_unknown_event_type() {
    for retired in [
        "TaskClaimed",
        "AttemptEnded",
        "AttemptRecorded",
        "TaskRecovered",
    ] {
        assert_eq!(
            decode_event(&json!([retired])),
            Err(EventDecodeError::UnknownEventType {
                tag: RefusedName::cut(retired)
            }),
            "{retired}"
        );
    }
}

#[test]
fn a_missing_or_extra_item_is_an_item_count_refusal() {
    let wire = json!(["FeedNotice"]);
    let (event, refusal) = malformed(&wire);
    assert_eq!(event, "FeedNotice");
    assert_eq!(
        refusal.cause,
        DecodeCause::ItemCount {
            expected: 1,
            found: 0
        }
    );
    let wire = json!(["FeedNotice", ["ScheduleFireRefused"], 1]);
    let (_, refusal) = malformed(&wire);
    assert_eq!(
        refusal.cause,
        DecodeCause::ItemCount {
            expected: 1,
            found: 2
        }
    );
}

#[test]
fn a_text_over_its_bound_is_refused_with_its_path() {
    let name = "x".repeat(MAX_EVENT_NAME_CHARS + 1);
    let wire = with_replaced("schedule_fire_refused", &[1, 1], json!(name));
    let (_, refusal) = malformed(&wire);
    assert!(matches!(
        refusal.cause,
        DecodeCause::TextOverBound { bound: 255, .. }
    ));
    assert_eq!(
        refusal.path.names(),
        ["event", "ScheduleFireRefused", "schedule"]
    );
    let at_the_bound = "x".repeat(MAX_EVENT_NAME_CHARS);
    let wire = with_replaced("schedule_fire_refused", &[1, 1], json!(at_the_bound));
    assert!(decode_event(&wire).is_ok());
}

#[test]
fn a_number_outside_its_bound_is_refused() {
    let wire = with_replaced("schedule_fire_refused", &[1, 5], json!(-1));
    let (_, refusal) = malformed(&wire);
    assert!(matches!(refusal.cause, DecodeCause::OutOfRange { .. }));
    let wire = with_replaced("task_run_sent_by_a_run_step", &[1, 1, 1], json!("x"));
    assert!(decode_event(&wire).is_err());
}

#[test]
fn a_catalog_code_outside_its_catalog_is_refused_with_its_type() {
    let wire = with_replaced(
        "task_run_ended_with_a_built_in_code",
        &[1, 1, 3, 1],
        json!("NOT_A_BUILT_IN_CODE"),
    );
    let (_, refusal) = malformed(&wire);
    assert_eq!(
        refusal.cause,
        DecodeCause::UnknownName {
            type_name: "BuiltInCode",
            found: RefusedName::cut("NOT_A_BUILT_IN_CODE"),
        }
    );
}

#[test]
fn a_uuid_in_another_form_is_refused() {
    let upper = vector_run().hyphenated().to_string().to_uppercase();
    let wire = with_replaced("task_run_ended_completed", &[1, 1, 1], json!(upper));
    let (_, refusal) = malformed(&wire);
    assert_eq!(refusal.cause, DecodeCause::NotCanonicalUuid);
}

#[test]
fn a_name_outside_a_closed_type_is_refused_with_the_type() {
    let wire = with_replaced("workflow_signal_accepted", &[1, 1, 3], json!("SHOUTED"));
    let (_, refusal) = malformed(&wire);
    assert_eq!(
        refusal.cause,
        DecodeCause::UnknownName {
            type_name: "SignalDeliveryNotice",
            found: RefusedName::cut("SHOUTED"),
        }
    );
}

#[test]
fn a_variant_value_without_its_tag_or_items_is_refused() {
    let wire = with_replaced("task_run_sent_by_caller", &[1, 1], json!([]));
    let (_, refusal) = malformed(&wire);
    assert!(matches!(refusal.cause, DecodeCause::NoVariantTag { .. }));
    let wire = with_replaced("task_run_sent_by_caller", &[1, 1], json!(["Elsewhere"]));
    let (_, refusal) = malformed(&wire);
    assert!(matches!(refusal.cause, DecodeCause::UnknownName { .. }));
}

#[test]
fn a_time_outside_the_wire_is_an_encode_refusal() {
    let far_future = DateTime::<Utc>::MAX_UTC;
    let event = workflow_notice(WorkflowRunNotice::Quarantined {
        run: vector_run(),
        quarantine_seq: 1,
        reason: QuarantineReason::ALL[0],
        since: far_future,
    });
    let refusal = encode_event(&event).unwrap_err();
    assert_eq!(refusal.event, "FeedNotice");
    assert!(matches!(
        refusal.refusal.cause,
        EncodeCause::TimeOutOfRange { .. }
    ));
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
            run: crate::refusal::RunId::Workflow(crate::refusal::WorkflowRunId::new(other_run())),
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
    let longest = "C".repeat(crate::core::task::error::ERROR_CODE_TEXT_MAX_BYTES);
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

/// The most JSON bytes of one character of a text: a control character is
/// written as `\u00XX`.
const MOST_JSON_BYTES_PER_CHAR: usize = 6;

/// The most characters of the digits of a JSON whole number of `min` to
/// `max`, with its sign.
fn number_bytes(min: i64, max: i64) -> usize {
    min.to_string().len().max(max.to_string().len())
}

/// The most bytes that the wire form of a value of `form` can have. Walks
/// the closed types of the contract; `depth` bounds the walk (the types of
/// the contract nest less than 8 deep).
fn most_wire_bytes(form: ValueForm, depth: usize) -> usize {
    assert!(depth < 8, "the types of the contract nest less than 8 deep");
    match form {
        ValueForm::Uuid => 38,
        ValueForm::Text { max_chars } => 2 + max_chars * MOST_JSON_BYTES_PER_CHAR,
        ValueForm::WholeNumber { min, max } => number_bytes(min, max),
        ValueForm::Duration => u64::MAX.to_string().len(),
        ValueForm::Time => number_bytes(i64::MIN, i64::MAX),
        ValueForm::Codes(union) => union
            .catalogs
            .iter()
            .flat_map(|catalog| catalog.members.iter())
            .map(|member| member.value.len() + 2)
            .max()
            .expect("a code union has a member"),
        ValueForm::List {
            item,
            max_items,
            max_wire_bytes,
        } => {
            let each = most_wire_bytes(*item, depth + 1);
            let joined = 2 + max_items * each + max_items.saturating_sub(1);
            joined.min(max_wire_bytes)
        }
        ValueForm::Named(name) => match value_type(name).shape {
            NamedShape::Choice { values } => values
                .iter()
                .map(|value| value.value.len() + 2)
                .max()
                .expect("a choice has a value"),
            NamedShape::Variants { variants } => variants
                .iter()
                .map(|variant| most_variant_bytes(variant, depth + 1))
                .max()
                .expect("a variant type has a variant"),
        },
    }
}

/// `["tag", field, ...]` with the largest fields.
fn most_variant_bytes(variant: &VariantType, depth: usize) -> usize {
    let fields: usize = variant
        .fields
        .iter()
        .map(|field| 1 + most_wire_bytes(field.form, depth))
        .sum();
    2 + variant.tag.len() + 2 + fields
}

/// The largest wire event of the contract, in bytes.
fn largest_wire_event_bytes() -> usize {
    EVENT_TYPES
        .iter()
        .map(|event| {
            let fields: usize = event
                .fields
                .iter()
                .map(|field| 1 + most_wire_bytes(field.form, 0))
                .sum();
            2 + event.name.len() + 2 + fields
        })
        .max()
        .expect("the contract has an event type")
}

/// The largest wire event of contract 21, computed by walking the closed
/// types (every text at its bound, at 6 JSON bytes per character; every
/// number with its most digits; a list at the smaller of its item bound and
/// its byte bound). It is the event of a child process incident with the
/// largest suspect list: the 65,536 bytes of the stored suspect payload, and
/// 172 bytes for the other fields and the tags. The doc of
/// `MAX_EVENT_WIRE_BYTES` states this sum.
const LARGEST_WIRE_EVENT_BYTES: usize = 65_708;

#[test]
fn the_largest_event_of_the_contract_is_inside_the_frame_bound_and_the_bound_is_set_from_it() {
    let largest = largest_wire_event_bytes();
    assert_eq!(largest, LARGEST_WIRE_EVENT_BYTES);
    let bound = crate::core::frame_bounds::MAX_EVENT_WIRE_BYTES;
    assert!(largest <= bound, "{largest} over {bound}");
    assert!(
        bound - largest < 2 * 1024,
        "the bound {bound} is more than 2 KiB over the largest event {largest}"
    );
}

/// A stored incident payload at the most that its column holds (65,536 bytes):
/// task groups with the longest name and a full list of run ids, then
/// workflow groups. Its suspect groups convert to a wire event that the
/// `events` frame takes, and the wire form of its groups is no larger than
/// the stored payload.
#[test]
fn the_largest_stored_incident_payload_has_a_wire_event_inside_the_frame_bound() {
    use crate::broker::incident_suspects::{
        IncidentSuspectGroup, IncidentSuspectsPayload, WakeUpIncidentSuspectGroup,
    };
    use crate::feed::incident_suspects::suspect_groups_of;
    use crate::worker::executor::protocol::WireEvent;
    use crate::worker::probation::encode_incident_suspects;
    let ids = |first: u128, count: usize| -> Vec<Uuid> {
        (0..count)
            .map(|at| Uuid::from_u128(first + at as u128))
            .collect()
    };
    let mut payload = IncidentSuspectsPayload {
        groups: Vec::new(),
        workflow_groups: Vec::new(),
    };
    let stored = loop {
        let at = payload.groups.len() + payload.workflow_groups.len();
        let adds_task_group = at.is_multiple_of(2);
        match adds_task_group {
            true => payload.groups.push(IncidentSuspectGroup {
                task_name_id: 1,
                task_name: format!("{at:0>3}{}", "t".repeat(MAX_EVENT_NAME_CHARS - 3)),
                count: u32::MAX,
                already_suspects: u32::MAX,
                task_run_ids: ids(at as u128 * 100, MAX_EVENT_SUSPECT_RUNS),
                omitted_ids: u32::MAX,
            }),
            false => payload.workflow_groups.push(WakeUpIncidentSuspectGroup {
                workflow_version_id: 9,
                workflow_name: format!("{at:0>3}{}", "w".repeat(MAX_EVENT_NAME_CHARS - 3)),
                count: u32::MAX,
                already_suspects: u32::MAX,
                workflow_run_ids: ids(at as u128 * 100, MAX_EVENT_SUSPECT_RUNS),
                omitted_ids: u32::MAX,
            }),
        }
        let bytes = serde_json::to_vec(&payload).unwrap();
        if bytes.len() > crate::core::defaults::INCIDENT_SUSPECTS_MAXIMUM {
            match adds_task_group {
                true => drop(payload.groups.pop()),
                false => drop(payload.workflow_groups.pop()),
            }
            break encode_incident_suspects(&payload).unwrap();
        }
    };
    assert!(stored.len() <= crate::core::defaults::INCIDENT_SUSPECTS_MAXIMUM);
    let versions = std::collections::HashMap::from([(9, ("w".to_owned(), u16::MAX))]);
    let groups = suspect_groups_of(1, &payload, &versions).unwrap();
    let incident = FeedEvent::ChildProcessIncident(ChildProcessIncident {
        incident_id: i64::MAX,
        at: time(VECTOR_AT),
        execution_mode: IncidentExecutionMode::SharedAsync,
        exit_kind: ChildProcessExitKind::ALL[0],
        worker_id: i32::MAX,
        exit_value: Some(i32::MIN),
        suspect_count: 1_000,
        suspects: IncidentSuspects::Groups(groups.clone()),
    });
    let event = AnyEvent::from(notice_of(&incident).expect("the incident converts"));
    let wire = WireEvent::of(&event).expect("the event is inside the frame bound");
    assert!(wire.as_str().len() <= largest_wire_event_bytes());
    let list_bytes = match &event {
        AnyEvent::FeedNotice(FeedNotice {
            event:
                FeedEventNotice::ChildProcessIncident {
                    suspects: IncidentSuspectsNotice::Groups { groups },
                    ..
                },
        }) => groups.to_wire().unwrap().to_string().len(),
        other => panic!("{other:?}"),
    };
    assert!(
        list_bytes <= stored.len(),
        "the wire form of the groups ({list_bytes}) is larger than the stored payload ({})",
        stored.len()
    );
    assert_eq!(decode_event(&encode_event(&event).unwrap()).unwrap(), event);
}

#[test]
fn an_event_with_the_longest_reason_of_control_characters_encodes_inside_the_bound() {
    let reason = "\u{1}".repeat(MAX_EVENT_REASON_CHARS);
    let event = workflow_notice(WorkflowRunNotice::EndRequested {
        run: vector_run(),
        window_ends_at: time(VECTOR_AT),
        reason: EndRequestReasonNotice::Given {
            value: text(&reason),
        },
    });
    let bytes = encode_event(&event).unwrap().to_string().len();
    assert!(bytes <= largest_wire_event_bytes(), "{bytes}");
}

// ---------------------------------------------------------------------------
// The snapshot
// ---------------------------------------------------------------------------

/// The text of a form in the snapshot.
fn form_text(form: ValueForm) -> String {
    match form {
        ValueForm::Uuid => "Uuid".to_owned(),
        ValueForm::Text { max_chars } => format!("Text({max_chars})"),
        ValueForm::WholeNumber { min, max } => format!("WholeNumber({min}..={max})"),
        ValueForm::Duration => "Duration".to_owned(),
        ValueForm::Time => "Time".to_owned(),
        ValueForm::Codes(union) => format!("Codes({})", union.alias_name),
        ValueForm::Named(name) => name.to_owned(),
        ValueForm::List {
            item,
            max_items,
            max_wire_bytes,
        } => format!(
            "List({}, {max_items} items, {max_wire_bytes} bytes)",
            form_text(*item)
        ),
    }
}

fn field_text(field: &EventField) -> String {
    match field.access {
        FieldAccess::Public => format!("{}: {}", field.name, form_text(field.form)),
        FieldAccess::Internal => format!("internal {}: {}", field.name, form_text(field.form)),
    }
}

/// The contract as text: the version, each event type with its fields, each
/// closed type with its values or variants, and each code union.
fn contract_snapshot() -> String {
    let mut text = format!("version {EVENT_CONTRACT_VERSION}\n");
    for event in EVENT_TYPES {
        text.push_str(&format!("\nevent {}\n", event.name));
        for field in event.fields {
            text.push_str(&format!("  {}\n", field_text(field)));
        }
    }
    for named in EVENT_VALUE_TYPES {
        match named.shape {
            NamedShape::Choice { values } => {
                let names: Vec<&str> = values.iter().map(|value| value.value).collect();
                text.push_str(&format!("\nchoice {}: {}\n", named.name, names.join(" | ")));
            }
            NamedShape::Variants { variants } => {
                text.push_str(&format!("\nvariants {}\n", named.name));
                for variant in variants {
                    let fields: Vec<String> = variant.fields.iter().map(field_text).collect();
                    match fields.is_empty() {
                        true => text.push_str(&format!("  {}\n", variant.tag)),
                        false => {
                            text.push_str(&format!("  {}({})\n", variant.tag, fields.join(", ")));
                        }
                    }
                }
            }
        }
    }
    for union in code_unions() {
        let classes: Vec<&str> = union
            .catalogs
            .iter()
            .map(|catalog| catalog.type_name)
            .collect();
        text.push_str(&format!(
            "\ncodes {}: {}\n",
            union.alias_name,
            classes.join(" | ")
        ));
    }
    text
}

/// A change of the contract fails here: the change gets a new
/// `EVENT_CONTRACT_VERSION` and the snapshot file of that version.
#[test]
fn the_contract_is_the_snapshot_of_its_version() {
    let path = fixture_path(&format!(
        "tests/fixtures/event_contract/v{EVENT_CONTRACT_VERSION}.txt"
    ));
    let snapshot = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    assert_eq!(contract_snapshot(), snapshot);
    assert_eq!(EVENT_CONTRACT.version, EVENT_CONTRACT_VERSION);
    assert_eq!(EVENT_CONTRACT.events, EVENT_TYPES);
    assert_eq!(EVENT_CONTRACT.value_types, EVENT_VALUE_TYPES);
}

#[test]
fn the_contract_version_of_the_feed_notice_is_twenty_eight() {
    assert_eq!(EVENT_CONTRACT_VERSION, 29);
}

fn is_of<E: UnionEvent>(event: &AnyEvent) -> bool {
    E::of_event(event).is_some()
}

/// An event type and the check that an event is of that type.
type TypeCheck = (EventTypeName, fn(&AnyEvent) -> bool);

/// `of_event` of each type gives the record of an event of that type, and
/// `None` for an event of every other type. The list has one entry per
/// type of the union, so a new type fails here until it is added.
#[test]
fn of_event_gives_the_record_of_its_own_type_only() {
    let checks: [TypeCheck; 1] = [(EventTypeName::FeedNotice, is_of::<FeedNotice>)];
    assert_eq!(checks.len(), EventTypeName::ALL.len());
    let events = vector_events();
    for name in EventTypeName::ALL {
        assert!(
            events.iter().any(|(_, event)| event.type_name() == *name),
            "the vectors have no event of {name:?}"
        );
    }
    for (_, event) in &events {
        for (name, is_of_type) in &checks {
            assert_eq!(
                is_of_type(event),
                event.type_name() == *name,
                "{name:?} of a {:?} event",
                event.type_name()
            );
        }
    }
    let ended = vector_event("task_run_ended_completed");
    let record = FeedNotice::of_event(&ended).expect("a FeedNotice event");
    assert_eq!(AnyEvent::from(record.clone()), ended);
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

#[test]
fn a_wake_up_end_code_is_a_seat_end_code_that_a_wake_up_holds() {
    for seat_end in SeatEndCode::ALL {
        assert_eq!(
            WakeUpEndCode::of_seat_end(seat_end).is_some(),
            seat_end.is_wake_up_code(),
            "{seat_end:?}"
        );
    }
    let held_by_a_wake_up = SeatEndCode::ALL
        .into_iter()
        .filter(|seat_end| seat_end.is_wake_up_code())
        .count();
    assert_eq!(WakeUpEndCode::ALL.len(), held_by_a_wake_up);
    for code in WakeUpEndCode::ALL {
        assert_eq!(WakeUpEndCode::from_db_code(code.to_db_code()), Some(code));
        assert_eq!(WakeUpEndCode::from_str_code(code.as_str()), Some(code));
    }
}
