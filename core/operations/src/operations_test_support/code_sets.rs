//! The codes that the model gives to each call, against the refusals that the operations answer.

use crate::operations::call_list::{AppCodeName, CALL_SCHEMAS};
use perennial_core_model::catalog::{CodeEnum, DeployCode, InvalidCallCode, TransientCode};
use perennial_core_model::refusal::{ApplyRefusedCause, Refusal, RefusalCode, RefusalKind};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

pub(crate) const MODEL_CODE_SETS: &str =
    include_str!("../../../tests/fixtures/model/code-sets.toml");

/// The calls of the model that each wire operation serves. An operation with
/// no call is a write of an attempt whose answer the attempt does not give to
/// the program.
pub const CALLS_OF_OPERATION: &[(&str, &[&str])] = &[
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
    ("read_task_placement", &["tasks.state"]),
    ("run_task_alone", &["tasks.run_alone"]),
    ("share_task_again", &["tasks.share_again"]),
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

/// Only a repeat of a command gives this reason: the record of its command id is
/// gone. The web action routes repeat a command by its id in the operation of
/// the command itself, and no call of the model is such a route.
pub(crate) const REASON_OF_A_REPEAT: &str = "OUTCOME_UNKNOWABLE";

/// Only a caller that gives the id of its command causes this reason: the web
/// action routes take a `command_id`. A client makes a new id for each command,
/// so no call of the model lists the reason, and a client that receives it
/// raises a defect.
pub const REASON_OF_A_COMMAND_ID_FROM_THE_CALLER: &str = "COMMAND_ID_REUSED";

/// Codes that the core gives only to a request that no client writes, by
/// operation. A client reads a text form (a change token, a feed position, a
/// quarantine id, a held call) before the call, and refuses a wrong text
/// there.
pub(crate) const CODES_OF_A_HAND_MADE_REQUEST: &[(&str, &str)] = &[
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
pub type Sets = BTreeMap<String, BTreeSet<String>>;

/// The sections of the model file that the core is compared with.
#[derive(serde::Deserialize)]
pub struct Model {
    /// The sets of each call, by the id of the call.
    pub call: BTreeMap<String, Sets>,
    /// The answers of a held call, by the verb of the call.
    pub held_answer: BTreeMap<String, Sets>,
    /// The codes in the cause of the reason `ApplyRefused`.
    pub apply_refused: Sets,
}

pub static MODEL: LazyLock<Model> = LazyLock::new(|| {
    toml::from_str(MODEL_CODE_SETS).expect("the copy of the model code sets has its sections")
});

/// The three classes whose codes the model lists for each call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodeClass {
    Transient,
    Deploy,
    InvalidCall,
}

impl CodeClass {
    pub const ALL: [CodeClass; 3] = [Self::Transient, Self::Deploy, Self::InvalidCall];

    /// The class of `code`; `None` for a refusal with no code of a class.
    pub fn of(code: RefusalCode) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|class| class.members().contains(code.wire_value()))
    }

    /// The reason of the class in the model.
    pub const fn reason(self) -> &'static str {
        match self {
            Self::Transient => "TRANSIENT_ERROR",
            Self::Deploy => "DEPLOY_ERROR",
            Self::InvalidCall => "INVALID_CALL",
        }
    }

    /// The key of the class in the model file.
    pub const fn model_key(self) -> &'static str {
        match self {
            Self::Transient => "TransientError",
            Self::Deploy => "DeployError",
            Self::InvalidCall => "InvalidCall",
        }
    }

    /// Every member of the catalog of the class, as wire text.
    pub fn members(self) -> BTreeSet<&'static str> {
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
pub fn texts<'a>(sets: &'a Sets, key: &str) -> BTreeSet<&'a str> {
    sets.get(key)
        .into_iter()
        .flatten()
        .map(String::as_str)
        .collect()
}

/// The calls that the wire operation `operation` serves; none for a name that
/// the table does not have.
pub fn calls_of(operation: &str) -> &'static [&'static str] {
    CALLS_OF_OPERATION
        .iter()
        .find(|(name, _)| *name == operation)
        .map(|(_, calls)| *calls)
        .unwrap_or_default()
}

/// The texts of the lines `keys` in every call that `operation` serves. The
/// answer of a held call is the answer of its verb, so the read of a held call
/// has the lines of every verb too.
pub fn listed(operation: &str, keys: &[&str]) -> BTreeSet<&'static str> {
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
pub const ANSWERS: [&str; 2] = ["outcomes", "reasons"];

/// The name of the model for the refusal `code`: the reason of its class, the
/// one reason of the three lost replies, or its own name.
pub fn answer_name(code: RefusalCode) -> &'static str {
    match CodeClass::of(code) {
        Some(class) => class.reason(),
        None if is_lost_reply(code) => "LOST_REPLY",
        None => code.wire_value(),
    }
}

pub(crate) fn is_lost_reply(code: RefusalCode) -> bool {
    matches!(
        code,
        RefusalCode::OutcomeUnknown
            | RefusalCode::OutcomeUnknownCallAgain
            | RefusalCode::OutcomeUnknownReadsTheState
    )
}

/// A code of a refusal, with the line of the model that must have it.
pub(crate) struct CodedLine {
    key: &'static str,
    line: BTreeSet<&'static str>,
    code: &'static str,
}

/// The coded line of the refusal `kind` of `operation`: the code of its class,
/// or the code of its cause. `None` for a refusal that is its own reason.
pub(crate) fn coded_line(operation: &str, kind: &RefusalKind) -> Option<CodedLine> {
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
pub fn missing_in_the_model(operation: &str, kind: &RefusalKind) -> Option<String> {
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
pub fn refusal_must_be_in_the_model<A>(operation: &str, answered: &Result<A, Refusal>) {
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

/// The wire name of the operation whose Rust type has the name `rust_type`. Pure.
///
/// The schemas of the two operations of the app code stand in the client, above this layer: here a
/// variant of [`AppCodeName`] has the name of its type. A test of the client compares the answers
/// with the full list.
pub fn operation_of_rust_type(rust_type: &str) -> Option<&'static str> {
    CALL_SCHEMAS
        .into_iter()
        .flatten()
        .find(|schema| schema.rust_type == rust_type)
        .map(|schema| schema.name)
        .or_else(|| {
            AppCodeName::ALL
                .into_iter()
                .find(|name| rust_type_of(*name) == rust_type)
                .map(AppCodeName::text)
        })
}

/// The name of the Rust type of the app-code operation `name`. Pure, and it allocates nothing:
/// dispatch runs [`operation_of_rust_type`] on each call of a test build, and the allocation test
/// of a call counts every block. A new variant does not compile until it has its name here.
const fn rust_type_of(name: AppCodeName) -> &'static str {
    match name {
        AppCodeName::ReplayTest => "ReplayTest",
        AppCodeName::CheckLive => "CheckLive",
    }
}

/// [`refusal_must_be_in_the_model`] for the operation of the Rust type `O`. A
/// type with no wire form serves no call of the model and passes.
pub(crate) fn refusal_of_type_must_be_in_the_model<O, A>(answered: &Result<A, Refusal>) {
    let path = std::any::type_name::<O>();
    let operation = path.rsplit("::").next().and_then(operation_of_rust_type);
    if let Some(operation) = operation {
        refusal_must_be_in_the_model(operation, answered);
    }
}
