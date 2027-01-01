//! The fixtures of what the core answers on the wire (`tests/fixtures/wire_answers/`): the decoders of the Python and
//! the TypeScript client are tested against them.
//!
//! - `shapes.json`: the shape of the answer of every operation and of every context call. Each distinct type is one
//!   entry of `types`; a member names its type by the index of the entry. A client test makes samples from it, so each
//!   variant, each code and each optional member that the core can write reaches the decoder of the client. `texts`
//!   holds a text of each member whose text has a form of the core, `remedies` the remedy of each check
//!   code, and `lost_calls` the text of one lost call of each verb that a client repeats.
//! - `refusals.json`: one refusal record of each class with each form of its payload, the refusal codes of each
//!   operation, and the refusal codes that a held call of each verb stores. The field of an invalid call, also of one
//!   that is a cause, is an object with the text of each client family; everything else in a record is the same for every client.
//! - `outcomes.jsonl`, `context_outcomes.jsonl` and `refusal_outcomes.json`: written by the Python client from the two
//!   files above (`python -m tests.wire_answer_outcomes` in `clients/python`), not by the core. Write them again after
//!   each change of the two files.
//!
//! `shapes.json` names its types by their index, so a text merge of two versions gives wrong indexes with no conflict:
//! write it again after each merge that changes it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::path::PathBuf;

use serde_json::{json, Map, Value};
use uuid::Uuid;

use super::lost_call_texts::lost_call_texts;
use crate::client::operation_list::OPERATION_SCHEMAS;
use perennial_core_durable::durable::wire_context::{
    ContextCallSchema, UnansweredReply, CONTEXT_CALL_SCHEMAS, NEW_SEGMENT_SCHEMA,
    SEGMENT_STEPS_LEFT_SCHEMA,
};
use perennial_core_model::catalog::{
    CodeEnum, DeployCode, InvalidCallCode, RunEndKind, TaskRunStateCode, TransientCode,
    WorkflowRunStateCode,
};
use perennial_core_model::check_words::problem_code::CheckProblemCode;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::id_texts::ChangeToken;
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::id_texts::{FeedPositionText, FeedPositionWithin, WorkerIdText};
use perennial_core_model::model_test_support::refusal_classes::one_of_each_domain_class;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{
    ApplyRefusedCause, BatchIndex, BatchItemCause, BoundedRunIds, CallField, CallerStatementCause,
    CurrentQuarantine, NameKind, NamedTarget, NonEmptyRunIds, Refusal, RefusalCode, RefusalDetail,
    RefusalKind, RefusalSubject, RegisteredName, RunId, RunStateCode, RunsToReconcile,
    SchemaVersions, SubjectTarget, TaskRunId, WorkflowRunId,
};
use perennial_core_model::wire::shape::{Presence, ValueSlot, WireField, WireShape, WireType};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use perennial_core_operations::operations::sends::keyed::call_answer::held_refusals;
use perennial_core_operations::operations::wire::families::reads::ChangeTokenWire;
use perennial_core_operations::operations::wire::operation::ReachedFrom;
use perennial_core_operations::operations::wire::refusal_record::refusal_record;
use perennial_core_operations::operations::wire::schema::WireEntry;
use perennial_core_operations::operations::{
    CallName, LostCallKeying, LostCallRecord, LostCallText,
};
use perennial_core_store::broker::installation::{InstallationId, RecordedInstallation};
use perennial_core_store::broker::ops::limits::LimitRunsCursor;
use perennial_core_store::broker::ops::list_runs::RunListCursor;
use perennial_core_store::broker::outbox::DeferredVerb;
use perennial_core_store::broker::schedules::{FireCursorEntry, ScheduleFiresCursor};

/// Entries that a fixture writes once each and names by their index.
#[derive(Default)]
struct WrittenOnce {
    entries: Vec<Value>,
    index_of_text: HashMap<String, usize>,
}

impl WrittenOnce {
    fn index_of(&mut self, entry: Value) -> usize {
        let text = entry.to_string();
        if let Some(index) = self.index_of_text.get(&text) {
            return *index;
        }
        let index = self.entries.len();
        self.entries.push(entry);
        self.index_of_text.insert(text, index);
        index
    }
}

/// The distinct types of the shapes, each written once.
#[derive(Default)]
struct Types {
    nodes: WrittenOnce,
}

impl Types {
    /// The index of the entry of `ty`; the types inside it get their entries first.
    fn index_of(&mut self, ty: &WireType) -> usize {
        let node = self.node_of(ty);
        self.nodes.index_of(node)
    }

    fn node_of(&mut self, ty: &WireType) -> Value {
        match *ty {
            WireType::Bool => json!({"type": "bool"}),
            WireType::Text { max_bytes } => json!({"type": "text", "max_bytes": max_bytes}),
            WireType::Integer { min, max } => json!({"type": "integer", "min": min, "max": max}),
            WireType::DecimalText { min, max } => {
                json!({"type": "decimal_text", "min": min.to_string(), "max": max.to_string()})
            }
            WireType::Uuid => json!({"type": "uuid"}),
            WireType::EpochMicros => json!({"type": "epoch_micros"}),
            WireType::Micros { min, max } => json!({"type": "micros", "min": min, "max": max}),
            WireType::Slot { kind, .. } => json!({"type": "slot", "kind": slot_text(kind)}),
            WireType::List { item, max_items } => {
                json!({"type": "list", "item": self.index_of(item), "max_items": max_items})
            }
            WireType::Map { value, .. } => json!({"type": "map", "value": self.index_of(value)}),
            WireType::Optional(inner) => {
                json!({"type": "optional", "inner": self.index_of(inner)})
            }
            WireType::Record(fields) => json!({"type": "record", "fields": self.fields(fields)}),
            WireType::Choice(texts) => json!({"type": "choice", "texts": texts}),
            WireType::Tagged { tag, variants } => {
                let variants: Vec<Value> = variants
                    .iter()
                    .map(|variant| json!({"tag": variant.tag, "fields": self.fields(variant.fields)}))
                    .collect();
                json!({"type": "tagged", "tag": tag, "variants": variants})
            }
            WireType::Document { name, .. } => json!({"type": "document", "name": name}),
        }
    }

    fn fields(&mut self, fields: &[WireField]) -> Vec<Value> {
        fields
            .iter()
            .map(|field| {
                json!({
                    "name": field.name,
                    "type": self.index_of(&field.ty),
                    "required": field.presence == Presence::Required,
                })
            })
            .collect()
    }
}

const fn slot_text(kind: ValueSlot) -> &'static str {
    match kind {
        ValueSlot::UserJson => "user_json",
        ValueSlot::RawBytes => "raw_bytes",
    }
}

const fn entry_text(entry: WireEntry) -> &'static str {
    match entry {
        WireEntry::Client => "client",
        WireEntry::CallerTransaction => "caller_transaction",
    }
}

const fn reached_from_text(from: ReachedFrom) -> &'static str {
    match from {
        ReachedFrom::AppOnly => "app_only",
        ReachedFrom::AppAndAttempt => "app_and_attempt",
    }
}

/// The content of `shapes.json`.
fn shapes() -> Value {
    let mut types = Types::default();
    let operations: Vec<Value> = OPERATION_SCHEMAS
        .iter()
        .map(|schema| {
            json!({
                "name": schema.name,
                "call": schema.call.wire_value(),
                "entry": entry_text(schema.entry),
                "reached_from": reached_from_text(schema.reached_from),
                "answer": types.index_of(&schema.answer),
            })
        })
        .collect();
    let context_calls: Vec<Value> = context_schemas()
        .map(|schema| json!({"name": schema.name, "answer": types.index_of(&schema.answer)}))
        .collect();
    let unanswered = types.index_of(&<UnansweredReply as WireShape>::SHAPE);
    json!({
        "types": types.nodes.entries,
        "operations": operations,
        "context_calls": context_calls,
        "context_unanswered": unanswered,
        "texts": sample_texts(),
        "remedies": remedies(),
        "lost_calls": lost_call_texts(),
    })
}

/// A text of each answer member that holds an id, a token, a cursor or an installation, by the name of the member.
fn sample_texts() -> Value {
    let token = ChangeTokenWire(ChangeToken::of_state_change_seq(SAMPLE_WORKFLOW_RUN, 3));
    let fires = ScheduleFiresCursor {
        fire_time: at(),
        entry: FireCursorEntry::Refused,
    };
    let runs = RunListCursor::RunId {
        run_id: SAMPLE_TASK_RUN,
        class: 1,
    };
    let position = FeedPositionText {
        group: 1,
        within: FeedPositionWithin::Event { index: 9 },
    };
    let installation = InstallationId::from_uuid(SAMPLE_TASK_RUN);
    json!({
        "token": token.write(&mut WireOut::new()),
        "position": position.to_text().expect("a position has a text"),
        "worker": WorkerIdText(3).to_text().expect("a worker id has a text"),
        "next": LimitRunsCursor::sample().to_text().expect("a cursor has a text"),
        "next_cursor": fires.to_text().expect("a cursor has a text"),
        "next_page": runs.to_text().expect("a cursor has a text"),
        "operation_key": SAMPLE_TASK_RUN.hyphenated().to_string(),
        "trace_id": SAMPLE_TASK_RUN.simple().to_string(),
        "installation": RecordedInstallation::Recorded(installation).to_string(),
    })
}

/// The remedy of each check code, by the text of the code.
fn remedies() -> Value {
    let of_codes: Map<String, Value> = <CheckProblemCode as CodeEnum>::VARIANTS
        .iter()
        .map(|code| (code.wire_value().to_owned(), json!(code.remedy())))
        .collect();
    Value::Object(of_codes)
}

fn context_schemas() -> impl Iterator<Item = &'static ContextCallSchema> {
    CONTEXT_CALL_SCHEMAS
        .iter()
        .chain([&SEGMENT_STEPS_LEFT_SCHEMA, &NEW_SEGMENT_SCHEMA])
}

pub(super) const SAMPLE_TASK_RUN: Uuid = Uuid::from_u128(0x0192_f6b0_0000_7000_8000_0000_0000_0001);
pub(super) const SAMPLE_WORKFLOW_RUN: Uuid =
    Uuid::from_u128(0x0192_f6b0_0000_7000_8000_0000_0000_0002);
/// An instant with a whole count of microseconds that is no whole count of milliseconds.
const SAMPLE_INSTANT_MICROS: i64 = 1_700_000_000_123_456;

fn task_run() -> RunId {
    RunId::Task(TaskRunId::new(SAMPLE_TASK_RUN))
}

fn workflow_run() -> RunId {
    RunId::Workflow(WorkflowRunId::new(SAMPLE_WORKFLOW_RUN))
}

pub(super) fn at() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp_micros(SAMPLE_INSTANT_MICROS).expect("an instant in range")
}

fn name(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a short name is a registered name")
}

const NAME_KINDS: [NameKind; 5] = [
    NameKind::Task,
    NameKind::Workflow,
    NameKind::Schedule,
    NameKind::Queue,
    NameKind::RunLimit,
];

fn lost(keying: LostCallKeying, runs: Vec<RunId>) -> RefusalKind {
    unknown(WhyUnknown::ReplyLost, keying, runs)
}

/// An unknown outcome of a send for the reason `why`.
fn unknown(why: WhyUnknown, keying: LostCallKeying, runs: Vec<RunId>) -> RefusalKind {
    RefusalKind::OutcomeUnknown {
        why,
        lost_call: LostCallRecord::new(
            CallName::Send,
            BoundedRunIds::new(runs).expect("a short list of ids"),
            LostCallText::new("text".to_owned()).expect("a short text"),
            keying,
        ),
    }
}

/// The refusals of the three classes that carry a code of their own: every code of each catalog.
fn coded_classes() -> Vec<RefusalKind> {
    let transient = TransientCode::ALL.into_iter().map(RefusalKind::Transient);
    let deploy = DeployCode::ALL.into_iter().map(RefusalKind::Deploy);
    let invalid = InvalidCallCode::ALL
        .into_iter()
        .map(|code| RefusalKind::InvalidCall {
            code,
            field: CallField::MaxWait,
        });
    transient.chain(deploy).chain(invalid).collect()
}

/// A lost reply of each keying, a send whose work ended with no answer, and an unknowable outcome
/// with and with no run.
fn unsure_forms() -> [RefusalKind; 8] {
    [
        lost(LostCallKeying::Keyed, vec![task_run()]),
        lost(LostCallKeying::Keyed, vec![workflow_run()]),
        lost(LostCallKeying::Unkeyed, vec![workflow_run()]),
        lost(LostCallKeying::Unkeyed, Vec::new()),
        unknown(
            WhyUnknown::WorkEndedWithNoAnswer,
            LostCallKeying::Unkeyed,
            vec![task_run()],
        ),
        RefusalKind::OutcomeUnknownReadsTheState,
        RefusalKind::OutcomeUnknowable {
            run_ids: RunsToReconcile::NoRunExists,
        },
        RefusalKind::OutcomeUnknowable {
            run_ids: RunsToReconcile::Runs(
                NonEmptyRunIds::new(vec![workflow_run()]).expect("one id"),
            ),
        },
    ]
}

/// An unknown outcome whose repeat was refused for an option that the call left out, while the first call can still
/// arrive.
fn repeat_refused_for_options() -> RefusalKind {
    RefusalKind::OutcomeUnknown {
        why: WhyUnknown::RepeatRefusedFirstMayArrive {
            refusal: RefusalCode::OptionsOfDefinitionDiffer,
            final_from: at(),
        },
        lost_call: LostCallRecord::new(
            CallName::Send,
            BoundedRunIds::new(vec![task_run()]).expect("a short list of ids"),
            LostCallText::new("text".to_owned()).expect("a short text"),
            LostCallKeying::Unkeyed,
        ),
    }
}

/// An unknown outcome whose keyed repeat met a key conflict while the first call can still arrive.
fn repeat_refused_for_key_conflict() -> RefusalKind {
    RefusalKind::OutcomeUnknown {
        why: WhyUnknown::RepeatRefusedFirstMayArrive {
            refusal: RefusalCode::KeyConflict,
            final_from: at(),
        },
        lost_call: LostCallRecord::new(
            CallName::Send,
            BoundedRunIds::new(vec![task_run()]).expect("a short list of ids"),
            LostCallText::new("text".to_owned()).expect("a short text"),
            LostCallKeying::Keyed,
        ),
    }
}

/// The forms of a payload that `one_of_each_domain_class` does not give: the other run kind, each state, each end, each
/// kind of name and each cause.
fn other_payload_forms() -> Vec<RefusalKind> {
    let item = BatchIndex::new(2).expect("a batch index");
    let mut kinds = vec![
        RefusalKind::KeyConflict {
            existing: workflow_run(),
        },
        RefusalKind::FireTimeTakenByAnotherRun {
            run: workflow_run(),
        },
        RefusalKind::BatchItemKeyConflict {
            item,
            existing: workflow_run(),
        },
        RefusalKind::BatchItemRefused {
            item,
            cause: BatchItemCause::InvalidCall {
                code: InvalidCallCode::DurationOutOfRange,
                field: CallField::MaxWait,
            },
        },
        RefusalKind::QuarantineNotCurrent {
            current: CurrentQuarantine::Quarantine(QuarantineId::from_event_seq(
                9_007_199_254_740_993,
            )),
        },
        RefusalKind::ApplyRefused {
            cause: ApplyRefusedCause::InvalidCall {
                code: InvalidCallCode::DueTimeOverMaximum,
                field: CallField::DedupKey,
            },
        },
        RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::Deploy(DeployCode::DatabasePermissionDenied),
        },
        RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::TransactionAlreadyAborted,
        },
        RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::SqlstateNotClassified,
        },
        RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::CallerDriverFailed,
        },
    ];
    kinds.extend(unsure_forms());
    kinds.push(repeat_refused_for_options());
    kinds.push(repeat_refused_for_key_conflict());
    kinds.extend(RunEndKind::ALL.map(|end| RefusalKind::RunAlreadyEnded {
        end,
        ended_at: at(),
    }));
    kinds.extend(
        TaskRunStateCode::ALL.map(|state| RefusalKind::CommandNotAllowedInState {
            state: RunStateCode::Task(state),
        }),
    );
    kinds.extend(
        WorkflowRunStateCode::ALL.map(|state| RefusalKind::CommandNotAllowedInState {
            state: RunStateCode::Workflow(state),
        }),
    );
    kinds.extend(NAME_KINDS.map(|kind| RefusalKind::RunOfAnotherDefinition {
        found: NamedTarget {
            kind,
            name: name("billing.send"),
        },
    }));
    kinds
}

/// Every subject form: no target, a run of each kind, a name of each kind, and the schema versions.
fn subject_targets() -> Vec<SubjectTarget> {
    let versions = |oldest_served| {
        SubjectTarget::SchemaVersions(SchemaVersions {
            found: 58,
            build: 57,
            oldest_served,
        })
    };
    let mut targets = vec![
        SubjectTarget::NoTarget,
        SubjectTarget::Run(task_run()),
        SubjectTarget::Run(workflow_run()),
        versions(None),
        versions(Some(56)),
    ];
    targets.extend(NAME_KINDS.map(|kind| {
        SubjectTarget::Named(NamedTarget {
            kind,
            name: name("billing.send"),
        })
    }));
    targets
}

/// Every sample refusal: each class with each form of its payload about a task run, then one class about each subject.
/// Each refusal names another call, so a client that writes a call of its own into the subject is seen.
fn sample_refusals() -> Vec<Refusal> {
    let domain = one_of_each_domain_class().into_iter().map(|(_, kind)| kind);
    let classes = coded_classes()
        .into_iter()
        .chain(domain)
        .chain(other_payload_forms())
        .map(|kind| (kind, SubjectTarget::Run(task_run())));
    let subjects = subject_targets()
        .into_iter()
        .map(|target| (RefusalKind::RunNotFound, target));
    classes
        .chain(subjects)
        .zip(CallName::ALL.into_iter().cycle())
        .map(|((kind, target), call)| {
            Refusal::new(
                kind,
                RefusalSubject { call, target },
                RefusalDetail::new("the detail"),
            )
        })
        .collect()
}

/// The record of `refusal`, with the texts of both client families where they differ.
fn record_for_both_clients(refusal: &Refusal) -> Value {
    let mut record = refusal_record(refusal, ClientFamily::Python);
    let typescript = refusal_record(refusal, ClientFamily::TypeScript);
    for place in ["/field", "/cause/field"] {
        let (Some(python), Some(typescript)) =
            (record.pointer_mut(place), typescript.pointer(place))
        else {
            continue;
        };
        if *python != *typescript {
            *python = json!({"PYTHON": python, "TYPESCRIPT": typescript});
        }
    }
    record
}

fn code_texts(codes: &[RefusalCode]) -> Value {
    codes.iter().map(CodeEnum::wire_value).collect()
}

/// The codes of `codes` in four lists: the classes with one code, then the codes of each coded class (transient,
/// deploy, invalid call). Most operations share the three long lists.
fn codes_by_class(codes: &[RefusalCode], lists: &mut WrittenOnce) -> Value {
    let coded: [Vec<&str>; 3] = [
        TransientCode::ALL
            .iter()
            .map(|code| code.as_str())
            .collect(),
        DeployCode::ALL.iter().map(|code| code.as_str()).collect(),
        InvalidCallCode::ALL
            .iter()
            .map(|code| code.as_str())
            .collect(),
    ];
    let of_one_code: Vec<&str> = codes
        .iter()
        .map(CodeEnum::wire_value)
        .filter(|code| !coded.iter().any(|class| class.contains(code)))
        .collect();
    let mut indexes = vec![lists.index_of(json!(of_one_code))];
    for class in &coded {
        let of_class: Vec<&str> = codes
            .iter()
            .map(CodeEnum::wire_value)
            .filter(|code| class.contains(code))
            .collect();
        indexes.push(lists.index_of(json!(of_class)));
    }
    json!(indexes)
}

/// The content of `refusals.json`.
fn refusals() -> Value {
    let records: Vec<Value> = sample_refusals()
        .iter()
        .map(record_for_both_clients)
        .collect();
    let mut lists = WrittenOnce::default();
    let codes_of_operations: Map<String, Value> = OPERATION_SCHEMAS
        .iter()
        .map(|schema| {
            let indexes = codes_by_class(schema.refusals, &mut lists);
            (schema.name.to_owned(), indexes)
        })
        .collect();
    let codes_of_held_verbs: Map<String, Value> = DeferredVerb::ALL
        .into_iter()
        .map(|verb| (verb.name().to_owned(), code_texts(held_refusals(verb))))
        .collect();
    json!({
        "records": records,
        "code_lists": lists.entries,
        "codes_of_operations": codes_of_operations,
        "codes_of_held_verbs": codes_of_held_verbs,
    })
}

pub(super) fn fixture_path(file: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/wire_answers")
        .join(file)
}

/// The text of a fixture: one line for each element of a member of `content`, so a change shows as a change of lines.
fn file_text(content: &Value) -> String {
    let members: Vec<String> = content
        .as_object()
        .expect("a fixture is an object")
        .iter()
        .map(|(name, value)| format!("{}:{}", json!(name), member_text(value)))
        .collect();
    format!("{{\n{}\n}}\n", members.join(",\n"))
}

fn member_text(value: &Value) -> String {
    match value {
        Value::Array(items) => {
            let lines: Vec<String> = items.iter().map(Value::to_string).collect();
            format!("[\n{}\n]", lines.join(",\n"))
        }
        Value::Object(entries) => {
            let lines: Vec<String> = entries
                .iter()
                .map(|(name, entry)| format!("{}:{entry}", json!(name)))
                .collect();
            format!("{{\n{}\n}}", lines.join(",\n"))
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => value.to_string(),
    }
}

fn assert_current(file: &str, content: &Value) {
    let path = fixture_path(file);
    let committed = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    assert!(
        committed == file_text(content),
        "{file} is stale: run the ignored test write_the_fixtures_of_the_wire_answers"
    );
}

#[test]
fn the_shapes_of_the_answers_are_the_committed_fixture() {
    assert_current("shapes.json", &shapes());
}

#[test]
fn the_records_of_the_refusals_are_the_committed_fixture() {
    assert_current("refusals.json", &refusals());
}

/// Writes the two fixtures. Run it with `--ignored` after a change of an answer, a refusal class or a code.
#[test]
#[ignore = "writes the fixture files of the wire answers"]
fn write_the_fixtures_of_the_wire_answers() {
    for (file, content) in [("shapes.json", shapes()), ("refusals.json", refusals())] {
        let path = fixture_path(file);
        let folder = path.parent().expect("a fixture file has a folder");
        std::fs::create_dir_all(folder).expect("the fixture folder");
        std::fs::write(&path, file_text(&content))
            .unwrap_or_else(|error| panic!("write {}: {error}", path.display()));
    }
}
