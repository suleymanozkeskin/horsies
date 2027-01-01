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

use perennial_core_operations::operations_test_support::code_sets::{
    answer_name, calls_of, listed, missing_in_the_model, texts, CodeClass, ANSWERS,
    CALLS_OF_OPERATION, MODEL, REASON_OF_A_COMMAND_ID_FROM_THE_CALLER,
};
use std::collections::BTreeSet;

use crate::client::operation_list::OPERATION_SCHEMAS;
use perennial_core_model::catalog::{CodeEnum, DeployCode, InvalidCallCode, TransientCode};
use perennial_core_model::events::held_call_codes::{DEPLOY_CODES, INVALID_CALL_CODES};
use perennial_core_model::refusal::{ApplyRefusedCause, RefusalCode, RefusalKind};
use perennial_core_operations::operations::sends::keyed::call_answer::held_refusals;
use perennial_core_operations::operations::wire::schema::WireEntry;
use perennial_core_store::broker::outbox::DeferredVerb;

/// The code that no operation gives when it runs: a client library with a full
/// queue of calls asks the core for it ([`refuse_app_call`](crate::client::refuse_app_call)).
/// The Rust client has no such queue, so its code sets, which this test reads, do not hold it.
const CODE_OF_A_FULL_CLIENT: &str = "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";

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

/// The lookup of the lower layer finds each operation of the full list by its Rust type, the two
/// operations of the app code too.
#[test]
fn every_operation_is_found_by_the_name_of_its_rust_type() {
    for schema in OPERATION_SCHEMAS {
        assert_eq!(
            perennial_core_operations::operations_test_support::code_sets::operation_of_rust_type(
                schema.rust_type
            ),
            Some(schema.name),
            "{}",
            schema.rust_type
        );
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
            CodeClass::Transient => BTreeSet::from([CODE_OF_A_FULL_CLIENT]),
            CodeClass::Deploy => BTreeSet::new(),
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
