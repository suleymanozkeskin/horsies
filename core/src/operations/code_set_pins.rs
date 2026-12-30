//! The refusals of the core against the sets of the API model.
//!
//! The model (`model/generated/code-sets.toml`, copied into
//! `core/tests/fixtures/model/` by `scripts/sync_model_code_sets.sh`) lists,
//! for each call, its outcomes, its reasons and the codes of each coded
//! reason. The clients type the answer of a call with these sets. A refusal
//! outside them ends a Rust program with a panic, and gives a Python or a
//! TypeScript program a value that its types do not have. So the core and the
//! model are held together in both directions:
//!
//! - what a call lists can be given: each code is a member of the catalog of
//!   its class, and the refusal list of the operation that serves the call has
//!   it. The dispatcher raises a refusal outside that list as a defect;
//! - what the core gives is listed: the refusal lists name the same reasons as
//!   the calls, and in a test build the entries of a call run
//!   [`refusal_must_be_in_the_model`]. So each core test that meets a refusal
//!   is a test of the sets.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use crate::broker::outbox::DeferredVerb;
use crate::client::operation_list::OPERATION_SCHEMAS;
use crate::operations::sends::keyed::call_answer::held_refusals;
use crate::operations::wire::schema::WireEntry;
use perennial_core_model::catalog::{CodeEnum, DeployCode, InvalidCallCode, TransientCode};
use perennial_core_model::events::held_call_codes::{DEPLOY_CODES, INVALID_CALL_CODES};
use perennial_core_model::refusal::{ApplyRefusedCause, Refusal, RefusalCode, RefusalKind};

const MODEL_CODE_SETS: &str = include_str!("../../tests/fixtures/model/code-sets.toml");

/// The codes of the `InvalidCall` catalog that no call of the model gives.
/// The model lists them as codes without a call (`gen_code_sets.py` prints
/// them as findings).
const CODES_NO_CALL_GIVES: [&str; 8] = [
    "BYTE_SIZE_OUT_OF_RANGE",
    "STEP_NOT_IN_SEGMENT",
    "RUN_LIMIT_KEY_MISSING",
    "ERROR_CODE_TEXT_INVALID",
    "END_HOOK_TARGET_NOT_QUEUED_TASK",
    "RUN_LIMIT_KEY_ON_END_HOOK_TARGET",
    "WAIT_NEEDS_UNTIL",
    "WAIT_ALL_SIGNAL_NOT_EARLY",
];

/// The calls of the model that each wire operation serves. An operation with
/// no call is a write of an attempt whose answer the attempt does not give to
/// the program.
const CALLS_OF_OPERATION: &[(&str, &[&str])] = &[
    (
        "send_task",
        &[
            "app.send",
            "app.send_keyed",
            "no_wait_app.send",
            "no_wait_app.send_keyed",
        ],
    ),
    (
        "send_task_batch",
        &[
            "app.send_batch",
            "app.send_batch_keyed",
            "no_wait_app.send_batch",
            "no_wait_app.send_batch_keyed",
        ],
    ),
    (
        "start_workflow",
        &[
            "app.start",
            "app.start_keyed",
            "no_wait_app.start",
            "no_wait_app.start_keyed",
        ],
    ),
    (
        "start_workflow_batch",
        &[
            "app.start_batch",
            "app.start_batch_keyed",
            "no_wait_app.start_batch",
            "no_wait_app.start_batch_keyed",
        ],
    ),
    ("signal_workflow", &["app.signal", "no_wait_app.signal"]),
    (
        "signal_or_start_workflow",
        &["app.signal_or_start", "no_wait_app.signal_or_start"],
    ),
    (
        "rerun_task_run",
        &["app.rerun.task", "app.rerun_keyed.task"],
    ),
    (
        "rerun_workflow_run",
        &["app.rerun.workflow", "app.rerun_keyed.workflow"],
    ),
    ("task_run_for_key", &["app.run_for_key"]),
    ("workflow_run_for_key", &["app.run_for_key"]),
    ("call_answer", &["app.held_answer"]),
    (
        "repeat",
        &[
            "app.repeat.send",
            "app.repeat.send_batch",
            "app.repeat.start",
            "app.repeat.start_batch",
            "app.repeat.signal",
            "app.repeat.signal_or_start",
            "app.repeat.rerun_task",
            "app.repeat.rerun_workflow",
            "app.repeat.keyed_send",
            "app.repeat.keyed_send_batch",
            "app.repeat.keyed_start",
            "app.repeat.keyed_start_batch",
            "app.repeat.keyed_signal",
            "app.repeat.keyed_rerun_task",
            "app.repeat.keyed_rerun_workflow",
            "no_wait_app.repeat.send",
            "no_wait_app.repeat.send_batch",
            "no_wait_app.repeat.start",
            "no_wait_app.repeat.start_batch",
            "no_wait_app.repeat.signal",
            "no_wait_app.repeat.signal_or_start",
            "no_wait_app.repeat.keyed_send",
            "no_wait_app.repeat.keyed_send_batch",
            "no_wait_app.repeat.keyed_start",
            "no_wait_app.repeat.keyed_start_batch",
            "no_wait_app.repeat.keyed_signal",
        ],
    ),
    (
        "send_task_in_caller",
        &[
            "calls_now.send",
            "calls_after_commit.send_keyed",
            "outbox_calls_after_commit.send",
            "outbox_calls_after_commit.send_keyed",
        ],
    ),
    (
        "send_task_batch_in_caller",
        &[
            "calls_now.send_batch",
            "calls_after_commit.send_batch_keyed",
            "outbox_calls_after_commit.send_batch",
            "outbox_calls_after_commit.send_batch_keyed",
        ],
    ),
    (
        "start_workflow_in_caller",
        &[
            "calls_now.start",
            "calls_after_commit.start_keyed",
            "outbox_calls_after_commit.start",
            "outbox_calls_after_commit.start_keyed",
        ],
    ),
    (
        "start_workflow_batch_in_caller",
        &[
            "calls_now.start_batch",
            "calls_after_commit.start_batch_keyed",
            "outbox_calls_after_commit.start_batch",
            "outbox_calls_after_commit.start_batch_keyed",
        ],
    ),
    (
        "rerun_task_run_in_caller",
        &[
            "calls_now.rerun.task",
            "calls_after_commit.rerun_keyed",
            "outbox_calls_after_commit.rerun",
            "outbox_calls_after_commit.rerun_keyed",
        ],
    ),
    (
        "rerun_workflow_run_in_caller",
        &[
            "calls_now.rerun.workflow",
            "calls_after_commit.rerun_keyed",
            "outbox_calls_after_commit.rerun",
            "outbox_calls_after_commit.rerun_keyed",
        ],
    ),
    (
        "signal_workflow_in_caller",
        &[
            "calls_after_commit.signal",
            "outbox_calls_after_commit.signal",
        ],
    ),
    (
        "signal_or_start_workflow_in_caller",
        &[
            "calls_after_commit.signal_or_start",
            "outbox_calls_after_commit.signal_or_start",
        ],
    ),
    ("read_task_state", &["app.state.task"]),
    ("read_workflow_state", &["app.state.workflow"]),
    ("read_workflow_definition", &["app.workflow_run"]),
    ("read_task_input", &["app.input"]),
    ("read_workflow_input", &["app.input"]),
    ("read_task_published", &["app.published"]),
    ("read_workflow_published", &["app.published"]),
    ("read_attempts", &["app.attempts"]),
    ("read_steps", &["app.steps.durable", "app.steps.graph"]),
    ("read_step", &["app.step.durable", "app.step.graph"]),
    ("read_run_end_hooks", &["app.end_hooks.run"]),
    (
        "read_step_end_hooks",
        &["app.end_hooks.durable_step", "app.end_hooks.graph_node"],
    ),
    ("read_history", &["app.history"]),
    ("wait_task_run", &["app.wait.task"]),
    ("wait_workflow_run", &["app.wait.durable", "app.wait.graph"]),
    ("wait_change", &["app.wait_change"]),
    ("wait_change_after", &["app.wait_change.after_token"]),
    ("wait_task_published", &["app.wait_published"]),
    ("wait_workflow_published", &["app.wait_published"]),
    (
        "wait_task_published_after",
        &["app.wait_published.after_token"],
    ),
    (
        "wait_workflow_published_after",
        &["app.wait_published.after_token"],
    ),
    ("wait_output", &["app.wait_output"]),
    ("wait_reply", &["app.wait_reply"]),
    (
        "cancel_task_run",
        &["app.cancel.task", "no_wait_app.cancel.task"],
    ),
    (
        "cancel_workflow_run",
        &["app.cancel.workflow", "no_wait_app.cancel.workflow"],
    ),
    ("pause_workflow_run", &["app.pause", "no_wait_app.pause"]),
    ("resume_workflow_run", &["app.resume", "no_wait_app.resume"]),
    (
        "unblock_workflow_run",
        &["app.unblock", "no_wait_app.unblock"],
    ),
    ("fail_workflow_run", &["app.fail", "no_wait_app.fail"]),
    (
        "request_workflow_end",
        &["app.request_end", "no_wait_app.request_end"],
    ),
    (
        "move_workflow_to_version",
        &["app.move_to_version", "no_wait_app.move_to_version"],
    ),
    ("create_schedule", &["schedules.create"]),
    ("change_schedule", &["schedules.change"]),
    ("remove_schedule", &["schedules.remove"]),
    ("pause_schedule", &["schedules.pause"]),
    ("resume_schedule", &["schedules.resume"]),
    ("fire_schedule", &["schedules.fire"]),
    ("read_schedule_state", &["schedules.state"]),
    ("list_schedule_fires", &["schedules.fires"]),
    ("pause_queue", &["queues.pause"]),
    ("resume_queue", &["queues.resume"]),
    ("read_queue_state", &["queues.state"]),
    ("set_max_open", &["limits.set_max_open"]),
    ("read_limit_state", &["limits.state"]),
    ("list_limit_runs", &["limits.list_runs"]),
    ("register_feed_reader", &["feed.register"]),
    ("unregister_feed_reader", &["feed.unregister"]),
    ("read_feed", &["feed.acknowledge_and_read"]),
    ("read_feed_position", &["feed.current_position"]),
    ("list_runs", &["ops.list_runs"]),
    ("read_health", &["ops.health"]),
    ("read_database_time", &["ops.database_time"]),
    ("check_live", &["ops.check_live"]),
    ("drain_worker", &["ops.drain_worker"]),
    ("read_registered_workflow", &["ops.registered_workflow"]),
    ("replay_test", &["ops.replay_test"]),
    ("install_outbox", &["ops.install_outbox"]),
    ("read_published_from_attempt", &["attempt.read_published"]),
    ("write_output", &[]),
    ("publish_from_attempt", &[]),
];

/// The surfaces of the model whose calls no wire operation serves: the calls
/// of a workflow body have a wire of their own, and the others run in the
/// client (text forms, fire times, the test runtime).
const SURFACES_WITHOUT_OPERATION: [&str; 12] = [
    "change_of",
    "durable_function",
    "graph_child_node",
    "held_call",
    "module",
    "schedule_pattern",
    "task",
    "task_run_id",
    "test_clock",
    "test_runtime",
    "work_node",
    "workflow_context",
];

/// The calls of the app that no wire operation serves.
const APP_CALLS_WITHOUT_OPERATION: [&str; 2] = ["app.in_transaction", "app.serve"];

/// Codes of a call that a client gives before the core runs, so the refusal
/// list of the operation does not need them: the length of a time value, and
/// a step of another definition in a read of its end hooks.
const CODES_GIVEN_BEFORE_THE_CORE: [&str; 3] = [
    "DURATION_NOT_WHOLE_MICROSECONDS",
    "DURATION_OVER_MAXIMUM",
    "STEP_OF_ANOTHER_DEFINITION",
];

/// A command on a run gives these reasons to an attempt only. The attempt form
/// of a command has a list of its own (`NO_WAIT_REFUSALS`). The other calls of
/// an attempt have one list for both callers, so it has the lost claim.
const REASONS_OF_THE_ATTEMPT_FORM_OF_A_COMMAND: [&str; 2] =
    ["COMMAND_ON_OWN_RUN", "ATTEMPT_LOST_CLAIM"];

/// The operations with an attempt form that has a list of its own.
const COMMANDS_ON_A_RUN: [&str; 8] = [
    "cancel_task_run",
    "cancel_workflow_run",
    "pause_workflow_run",
    "resume_workflow_run",
    "unblock_workflow_run",
    "fail_workflow_run",
    "request_workflow_end",
    "move_workflow_to_version",
];

/// A keyed rerun in a caller's transaction has one set for a task run and for a
/// workflow run. Only a workflow run is a child, so the operation of a task run
/// does not have this reason.
const REASON_OF_A_WORKFLOW_RUN_ONLY: (&str, &str) =
    ("rerun_task_run_in_caller", "RERUN_SOURCE_IS_CHILD");

/// The list of an operation in a caller's transaction has the transient codes
/// for the connect to the Perennial database only. The refusal of that connect
/// becomes the cause of `CallerTransactionFailed` before the caller sees it
/// (`lift_refusal`).
const REASON_OF_A_CONNECT_BEFORE_ITS_LIFT: &str = "TRANSIENT_ERROR";

/// Only a repeat of a command gives this reason: the record of its command id is
/// gone. The web action routes repeat a command by its id in the operation of
/// the command itself, and no call of the model is such a route.
const REASON_OF_A_REPEAT: &str = "OUTCOME_UNKNOWABLE";

/// Only a caller that gives the id of its command causes this reason: the web
/// action routes take a `command_id`. A client makes a new id for each command,
/// so no call of the model lists the reason, and a client that receives it
/// raises a defect.
const REASON_OF_A_COMMAND_ID_FROM_THE_CALLER: &str = "COMMAND_ID_REUSED";

/// Codes that the core gives only to a request that no client writes, by
/// operation. A client reads a text form (a change token, a feed position, a
/// quarantine id, a held call) before the call, and refuses a wrong text
/// there.
const CODES_OF_A_HAND_MADE_REQUEST: &[(&str, &str)] = &[
    ("call_answer", "TEXT_FORM_MALFORMED"),
    ("read_feed", "TEXT_OF_ANOTHER_KIND"),
    ("repeat", "TEXT_OF_ANOTHER_KIND"),
    ("unblock_workflow_run", "COUNT_OUT_OF_RANGE"),
    ("wait_change_after", "TEXT_FORM_MALFORMED"),
    ("wait_task_published_after", "TEXT_FORM_MALFORMED"),
    ("wait_workflow_published_after", "TEXT_FORM_MALFORMED"),
];

/// The lines of one section of the model file: the key of the line
/// (`reasons`, `InvalidCall`) with its texts.
type Sets = BTreeMap<String, BTreeSet<String>>;

/// The sections of the model file that the core is compared with.
#[derive(serde::Deserialize)]
struct Model {
    /// The sets of each call, by the id of the call.
    call: BTreeMap<String, Sets>,
    /// The answers of a held call, by the verb of the call.
    held_answer: BTreeMap<String, Sets>,
    /// The codes in the cause of the reason `ApplyRefused`.
    apply_refused: Sets,
}

static MODEL: LazyLock<Model> = LazyLock::new(|| {
    toml::from_str(MODEL_CODE_SETS).expect("the copy of the model code sets has its sections")
});

/// The three classes whose codes the model lists for each call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CodeClass {
    Transient,
    Deploy,
    InvalidCall,
}

impl CodeClass {
    const ALL: [CodeClass; 3] = [Self::Transient, Self::Deploy, Self::InvalidCall];

    /// The class of `code`; `None` for a refusal with no code of a class.
    fn of(code: RefusalCode) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|class| class.members().contains(code.wire_value()))
    }

    /// The reason of the class in the model.
    const fn reason(self) -> &'static str {
        match self {
            Self::Transient => "TRANSIENT_ERROR",
            Self::Deploy => "DEPLOY_ERROR",
            Self::InvalidCall => "INVALID_CALL",
        }
    }

    /// The key of the class in the model file.
    const fn model_key(self) -> &'static str {
        match self {
            Self::Transient => "TransientError",
            Self::Deploy => "DeployError",
            Self::InvalidCall => "InvalidCall",
        }
    }

    /// Every member of the catalog of the class, as wire text.
    fn members(self) -> BTreeSet<&'static str> {
        match self {
            Self::Transient => TransientCode::ALL
                .iter()
                .map(|code| code.as_str())
                .collect(),
            Self::Deploy => DeployCode::ALL.iter().map(|code| code.as_str()).collect(),
            Self::InvalidCall => InvalidCallCode::ALL
                .iter()
                .map(|code| code.as_str())
                .collect(),
        }
    }
}

/// The texts of the line `key` of `sets`; none when it has no such line.
fn texts<'a>(sets: &'a Sets, key: &str) -> BTreeSet<&'a str> {
    sets.get(key)
        .into_iter()
        .flatten()
        .map(String::as_str)
        .collect()
}

/// The calls that the wire operation `operation` serves; none for a name that
/// the table does not have.
fn calls_of(operation: &str) -> &'static [&'static str] {
    CALLS_OF_OPERATION
        .iter()
        .find(|(name, _)| *name == operation)
        .map(|(_, calls)| *calls)
        .unwrap_or_default()
}

/// The texts of the lines `keys` in every call that `operation` serves. The
/// answer of a held call is the answer of its verb, so the read of a held call
/// has the lines of every verb too.
fn listed(operation: &str, keys: &[&str]) -> BTreeSet<&'static str> {
    let held = MODEL
        .held_answer
        .values()
        .filter(|_| operation == "call_answer");
    calls_of(operation)
        .iter()
        .map(|call| &MODEL.call[*call])
        .chain(held)
        .flat_map(|sets| keys.iter().flat_map(move |key| texts(sets, key)))
        .collect()
}

/// The lines that name what a call answers. A key conflict and a taken
/// schedule name are refusals of the core and outcomes of the model.
const ANSWERS: [&str; 2] = ["outcomes", "reasons"];

/// The name of the model for the refusal `code`: the reason of its class, the
/// one reason of the three lost replies, or its own name.
fn answer_name(code: RefusalCode) -> &'static str {
    match CodeClass::of(code) {
        Some(class) => class.reason(),
        None if is_lost_reply(code) => "LOST_REPLY",
        None => code.wire_value(),
    }
}

fn is_lost_reply(code: RefusalCode) -> bool {
    matches!(
        code,
        RefusalCode::OutcomeUnknown
            | RefusalCode::OutcomeUnknownCallAgain
            | RefusalCode::OutcomeUnknownReadsTheState
    )
}

/// The names of the model for the refusals in `codes`.
fn answer_names(codes: &[RefusalCode]) -> BTreeSet<&'static str> {
    codes.iter().copied().map(answer_name).collect()
}

/// The names in `names` that are a refusal of the core. The others are an
/// answer (`SENT`) or the end of a run (`CANCELLED`).
fn refusals_among(names: BTreeSet<&'static str>) -> BTreeSet<&'static str> {
    let refusals = answer_names(RefusalCode::VARIANTS);
    names
        .into_iter()
        .filter(|name| refusals.contains(name))
        .collect()
}

/// A code of a refusal, with the line of the model that must have it.
struct CodedLine {
    key: &'static str,
    line: BTreeSet<&'static str>,
    code: &'static str,
}

/// The coded line of the refusal `kind` of `operation`: the code of its class,
/// or the code of its cause. `None` for a refusal that is its own reason.
fn coded_line(operation: &str, kind: &RefusalKind) -> Option<CodedLine> {
    let of_call = |key: &'static str, code: RefusalCode| CodedLine {
        key,
        line: listed(operation, &[key]),
        code: code.wire_value(),
    };
    if let RefusalKind::CallerTransactionFailed { cause } = kind {
        return Some(of_call("CallerTransactionFailed", cause.code()));
    }
    if let RefusalKind::ApplyRefused { cause } = kind {
        let (class, code) = match cause {
            ApplyRefusedCause::Deploy(code) => (CodeClass::Deploy, code.as_str()),
            ApplyRefusedCause::InvalidCall { code, .. } => (CodeClass::InvalidCall, code.as_str()),
        };
        let key = class.model_key();
        let line = texts(&MODEL.apply_refused, key);
        return Some(CodedLine { key, line, code });
    }
    CodeClass::of(kind.code()).map(|class| of_call(class.model_key(), kind.code()))
}

/// What the model lacks for the refusal `kind` of `operation`, as text; `None`
/// when a call lists its reason and its code, or when the operation serves no
/// call.
fn missing_in_the_model(operation: &str, kind: &RefusalKind) -> Option<String> {
    if calls_of(operation).is_empty() {
        return None;
    }
    let reason = answer_name(kind.code());
    if [REASON_OF_A_REPEAT, REASON_OF_A_COMMAND_ID_FROM_THE_CALLER].contains(&reason) {
        return None;
    }
    if !listed(operation, &ANSWERS).contains(reason) {
        return Some(format!("the reason {reason}"));
    }
    coded_line(operation, kind)
        .filter(|coded| !coded.line.contains(coded.code))
        .filter(|coded| !CODES_OF_A_HAND_MADE_REQUEST.contains(&(operation, coded.code)))
        .map(|coded| format!("the code {} in {}", coded.code, coded.key))
}

/// Compares the refusal of `answered` with the model: a call that the wire
/// operation `operation` serves must list its reason and its code. The entries
/// of a call run it in a test build.
///
/// Panics for a refusal that no call of the operation lists. Then the set of
/// the call is too short, or the core names the wrong cause.
pub(crate) fn refusal_must_be_in_the_model<A>(operation: &str, answered: &Result<A, Refusal>) {
    if let Err(refusal) = answered {
        if let Some(missing) = missing_in_the_model(operation, &refusal.kind) {
            panic!(
                "{operation} refused with {:?}: the model lacks {missing} for {:?}",
                refusal.kind,
                calls_of(operation)
            );
        }
    }
}

/// [`refusal_must_be_in_the_model`] for the operation of the Rust type `O`. A
/// type with no wire form serves no call of the model and passes.
pub(crate) fn refusal_of_type_must_be_in_the_model<O, A>(answered: &Result<A, Refusal>) {
    let path = std::any::type_name::<O>();
    let operation = OPERATION_SCHEMAS
        .iter()
        .find(|schema| path.rsplit("::").next() == Some(schema.rust_type));
    if let Some(operation) = operation {
        refusal_must_be_in_the_model(operation.name, answered);
    }
}

#[test]
fn every_code_of_the_model_is_in_the_catalog_of_its_class_and_every_member_has_a_call() {
    assert!(MODEL.call.len() > 100, "the model lists its calls");
    for class in CodeClass::ALL {
        let members = class.members();
        let listed: BTreeSet<&str> = MODEL
            .call
            .values()
            .flat_map(|sets| texts(sets, class.model_key()))
            .collect();
        for code in &listed {
            assert!(
                members.contains(code),
                "{code} is listed by a call of the model and is not a member of {class:?}"
            );
        }
        let without_call: BTreeSet<&str> = members.difference(&listed).copied().collect();
        let expected: BTreeSet<&str> = match class {
            CodeClass::InvalidCall => CODES_NO_CALL_GIVES.into_iter().collect(),
            CodeClass::Transient | CodeClass::Deploy => BTreeSet::new(),
        };
        assert_eq!(
            without_call, expected,
            "the members of {class:?} that no call lists"
        );
    }
}

/// The closed list of the refusals of an apply holds the codes that the model
/// gives to `ApplyRefused`. `TEXT_NOT_UTF8` is none of the core: a client gives
/// it before it sends the call.
#[test]
fn the_list_of_the_apply_refusals_is_the_one_of_the_model() {
    let of_model = |key: &str| -> BTreeSet<&str> {
        let listed = texts(&MODEL.apply_refused, key);
        listed
            .into_iter()
            .filter(|code| *code != "TEXT_NOT_UTF8")
            .collect()
    };
    let deploys: BTreeSet<&str> = DEPLOY_CODES.iter().map(|code| code.as_str()).collect();
    let invalid: BTreeSet<&str> = INVALID_CALL_CODES
        .iter()
        .map(|code| code.as_str())
        .collect();
    assert_eq!(deploys, of_model(CodeClass::Deploy.model_key()));
    assert_eq!(invalid, of_model(CodeClass::InvalidCall.model_key()));
}

#[test]
fn every_operation_names_its_calls_and_every_call_of_the_model_has_its_place() {
    let named: BTreeSet<&str> = CALLS_OF_OPERATION.iter().map(|(name, _)| *name).collect();
    let operations: BTreeSet<&str> = OPERATION_SCHEMAS.iter().map(|schema| schema.name).collect();
    assert_eq!(named, operations);
    let served: BTreeSet<&str> = CALLS_OF_OPERATION
        .iter()
        .flat_map(|(_, calls)| calls.iter().copied())
        .collect();
    for call in &served {
        assert!(MODEL.call.contains_key(*call), "the model has no {call}");
    }
    for call in MODEL.call.keys() {
        let surface = call.split('.').next().unwrap_or(call);
        let elsewhere = SURFACES_WITHOUT_OPERATION.contains(&surface)
            || APP_CALLS_WITHOUT_OPERATION.contains(&call.as_str());
        assert!(
            served.contains(call.as_str()) != elsewhere,
            "{call}: an operation serves it, or its surface is named as one without"
        );
    }
}

/// The core can repeat more than the model offers: a signal or start with a
/// dedup key. A client repairs it by the same call again, so the list of
/// `repeat` can be longer than the reasons of its calls.
#[test]
fn the_refusal_list_of_every_operation_names_the_reasons_of_its_calls() {
    for schema in OPERATION_SCHEMAS {
        if calls_of(schema.name).is_empty() {
            continue;
        }
        let mut core = answer_names(schema.refusals);
        let mut model = refusals_among(listed(schema.name, &ANSWERS));
        assert!(
            !model.contains(REASON_OF_A_COMMAND_ID_FROM_THE_CALLER),
            "{}",
            schema.name
        );
        let _ = core.remove(REASON_OF_A_COMMAND_ID_FROM_THE_CALLER);
        if COMMANDS_ON_A_RUN.contains(&schema.name) {
            for reason in REASONS_OF_THE_ATTEMPT_FORM_OF_A_COMMAND {
                assert!(model.remove(reason), "{}: {reason}", schema.name);
            }
        }
        let (operation, reason) = REASON_OF_A_WORKFLOW_RUN_ONLY;
        if schema.name == operation {
            let _ = model.remove(reason);
        }
        if schema.entry == WireEntry::CallerTransaction {
            let _ = core.remove(REASON_OF_A_CONNECT_BEFORE_ITS_LIFT);
        }
        if schema.name == "repeat" {
            core = core.intersection(&model).copied().collect();
        }
        assert_eq!(core, model, "{}: the core, then the model", schema.name);
    }
}

#[test]
fn the_refusal_list_of_every_operation_has_every_code_of_its_calls() {
    for schema in OPERATION_SCHEMAS {
        let core: BTreeSet<&str> = schema.refusals.iter().map(CodeEnum::wire_value).collect();
        for class in CodeClass::ALL {
            let missing: Vec<&str> = listed(schema.name, &[class.model_key()])
                .into_iter()
                .filter(|code| !core.contains(code))
                .filter(|code| !CODES_GIVEN_BEFORE_THE_CORE.contains(code))
                .collect();
            assert!(
                missing.is_empty(),
                "{}: the dispatcher would raise the {class:?} codes {missing:?} of its calls",
                schema.name
            );
        }
    }
}

/// The dispatcher raises a refusal outside the list of its operation, so the
/// list has the whole class of the transient codes and of the deployment
/// codes, or none of it: a code that a call meets for the first time reaches
/// the program. The install of an outbox table has a list of its own: it runs
/// on the app database, and its call names every code of that database.
#[test]
fn a_refusal_list_has_every_transient_and_every_deployment_code_or_none() {
    let of_its_own = |name: &str| name == "install_outbox";
    for schema in OPERATION_SCHEMAS
        .iter()
        .filter(|schema| !of_its_own(schema.name))
    {
        let core: BTreeSet<&str> = schema.refusals.iter().map(CodeEnum::wire_value).collect();
        for class in [CodeClass::Transient, CodeClass::Deploy] {
            let members = class.members();
            let held = members.intersection(&core).count();
            assert!(
                held == 0 || held == members.len(),
                "{}: {held} of the {} codes of {class:?}",
                schema.name,
                members.len()
            );
        }
    }
}

/// A repeat applies the lost call now when its first copy did not commit, so
/// it can answer each refusal of the call. A rerun is the one call whose
/// arguments the core checks in its first copy only. A passing fault is no
/// refusal of a repeat: its first copy can have written, so it answers its Maybe
/// outcome.
#[test]
fn a_repeat_lists_the_reasons_of_the_call_that_it_repeats() {
    let repeated = [
        ("app.repeat.send", "app.send"),
        ("app.repeat.send_batch", "app.send_batch"),
        ("app.repeat.start", "app.start"),
        ("app.repeat.start_batch", "app.start_batch"),
        ("app.repeat.signal", "app.signal"),
        ("app.repeat.signal_or_start", "app.signal_or_start"),
        ("app.repeat.rerun_task", "app.rerun.task"),
        ("app.repeat.rerun_workflow", "app.rerun.workflow"),
        ("no_wait_app.repeat.send", "no_wait_app.send"),
        ("no_wait_app.repeat.send_batch", "no_wait_app.send_batch"),
        ("no_wait_app.repeat.start", "no_wait_app.start"),
        ("no_wait_app.repeat.start_batch", "no_wait_app.start_batch"),
        ("no_wait_app.repeat.signal", "no_wait_app.signal"),
        (
            "no_wait_app.repeat.signal_or_start",
            "no_wait_app.signal_or_start",
        ),
        ("app.repeat.keyed_send", "app.send_keyed"),
        ("app.repeat.keyed_send_batch", "app.send_batch_keyed"),
        ("app.repeat.keyed_start", "app.start_keyed"),
        ("app.repeat.keyed_start_batch", "app.start_batch_keyed"),
        ("app.repeat.keyed_signal", "app.signal"),
        ("no_wait_app.repeat.keyed_send", "no_wait_app.send_keyed"),
        (
            "no_wait_app.repeat.keyed_send_batch",
            "no_wait_app.send_batch_keyed",
        ),
        ("no_wait_app.repeat.keyed_start", "no_wait_app.start_keyed"),
        (
            "no_wait_app.repeat.keyed_start_batch",
            "no_wait_app.start_batch_keyed",
        ),
        ("no_wait_app.repeat.keyed_signal", "no_wait_app.signal"),
        ("app.repeat.keyed_rerun_task", "app.rerun_keyed.task"),
        (
            "app.repeat.keyed_rerun_workflow",
            "app.rerun_keyed.workflow",
        ),
    ];
    for (repeat, call) in repeated {
        let mut expected = texts(&MODEL.call[call], "reasons");
        if call.starts_with("app.rerun") {
            let _ = expected.remove("INVALID_CALL");
        }
        let _ = expected.remove("TRANSIENT_ERROR");
        let _ = expected.insert("REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED");
        let _ = expected.insert("OUTCOME_UNKNOWABLE");
        assert_eq!(
            texts(&MODEL.call[repeat], "reasons"),
            expected,
            "{repeat}: the model, then the reasons of {call}"
        );
    }
}

/// The verb of the model for the answer of a held call: a task and a workflow
/// have one.
const fn verb_of_the_model(verb: DeferredVerb) -> &'static str {
    match verb {
        DeferredVerb::TaskSend => "send",
        DeferredVerb::TaskSendKeyed => "send_keyed",
        DeferredVerb::TaskSendBatch => "send_batch",
        DeferredVerb::TaskSendBatchKeyed => "send_batch_keyed",
        DeferredVerb::TaskRerun | DeferredVerb::WorkflowRerun => "rerun",
        DeferredVerb::TaskRerunKeyed | DeferredVerb::WorkflowRerunKeyed => "rerun_keyed",
        DeferredVerb::WorkflowStart => "start",
        DeferredVerb::WorkflowStartKeyed => "start_keyed",
        DeferredVerb::WorkflowStartBatch => "start_batch",
        DeferredVerb::WorkflowStartBatchKeyed => "start_batch_keyed",
        DeferredVerb::Signal => "signal",
        DeferredVerb::SignalOrStart => "signal_or_start",
    }
}

#[test]
fn the_refusals_of_every_held_verb_are_the_reasons_of_its_answer() {
    for verb in DeferredVerb::ALL {
        let name = verb_of_the_model(verb);
        let sets = &MODEL.held_answer[name];
        let model = refusals_among(ANSWERS.iter().flat_map(|key| texts(sets, key)).collect());
        let core = answer_names(held_refusals(verb));
        assert_eq!(core, model, "{name}: the core, then the model");
    }
}

#[test]
fn a_refusal_outside_the_sets_of_its_calls_is_found_by_its_reason_and_by_its_code() {
    use perennial_core_model::refusal::{CallField, CallerStatementCause};
    let invalid = |code| RefusalKind::InvalidCall {
        code,
        field: CallField::Items,
    };
    let caller = |code| RefusalKind::CallerTransactionFailed {
        cause: CallerStatementCause::Transient(code),
    };
    let apply = |code| RefusalKind::ApplyRefused {
        cause: ApplyRefusedCause::Deploy(code),
    };
    let listed = [
        ("read_task_state", RefusalKind::RunNotFound),
        ("read_task_state", invalid(InvalidCallCode::NameInvalid)),
        ("send_task_batch", invalid(InvalidCallCode::BatchEmpty)),
        (
            "send_task_in_caller",
            caller(TransientCode::DatabaseConnectionLost),
        ),
        ("call_answer", apply(DeployCode::TaskNotRegistered)),
        ("write_output", invalid(InvalidCallCode::BatchEmpty)),
    ];
    for (operation, kind) in listed {
        assert_eq!(missing_in_the_model(operation, &kind), None);
    }
    let outside = [
        ("read_task_state", RefusalKind::FeedReaderNotRegistered),
        ("read_task_state", invalid(InvalidCallCode::BatchEmpty)),
        (
            "send_task_in_caller",
            caller(TransientCode::KeyMovedDuringCall),
        ),
        ("call_answer", apply(DeployCode::DatabaseTableMissing)),
    ];
    for (operation, kind) in outside {
        assert!(
            missing_in_the_model(operation, &kind).is_some(),
            "{operation}: {kind:?}"
        );
    }
}
