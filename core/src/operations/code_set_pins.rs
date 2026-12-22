//! Pins of the exact code sets of the API model against the core.
//!
//! The model (`model/generated/code-sets.toml`, copied into
//! `core/tests/fixtures/model/` by `scripts/sync_model_code_sets.sh`) lists,
//! for each call, the codes of the classes `TransientError`, `DeployError` and
//! `InvalidCall` that the call can give. Two pins hold the core to it:
//!
//! - the catalogs: every code that a call lists is a member of the catalog of
//!   its class, and every member of a catalog is listed by a call, except the
//!   members that no call gives (named in [`CODES_NO_CALL_GIVES`]);
//! - the operations: for each operation in [`PINNED_OPERATIONS`], the codes of
//!   the three classes in its refusal list include every code of the model
//!   for its call, and the number of codes beyond the model is the pinned
//!   number. The core lists a whole catalog where the model names a family of
//!   it, so the pinned number is above zero until the list of an operation is
//!   narrowed to its family; a change in either direction fails the test.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use crate::catalog::{CodeEnum, DeployCode, InvalidCallCode, TransientCode};
use crate::operations::caller::task_send::{SendTaskBatchInCaller, SendTaskInCaller};
use crate::operations::caller::CallerOperation;
use crate::operations::operation::CoreOperation;
use crate::operations::ops::InstallOutbox;
use crate::operations::reads::{ReadAttempts, ReadHistory, ReadTaskState, ReadWorkflowState};
use crate::operations::sends::keyed::TaskRunForKey;
use crate::operations::sends::signals::{SignalOrStartWorkflow, SignalWorkflow};
use crate::operations::sends::task_send::{RerunTaskRun, SendTask, SendTaskBatch};
use crate::operations::sends::workflow_start::{
    RerunWorkflowRun, StartWorkflow, StartWorkflowBatch,
};
use crate::refusal::RefusalCode;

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

/// The three classes whose codes the model lists for each call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CodeClass {
    Transient,
    Deploy,
    InvalidCall,
}

impl CodeClass {
    const ALL: [CodeClass; 3] = [Self::Transient, Self::Deploy, Self::InvalidCall];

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

fn model() -> toml::Table {
    MODEL_CODE_SETS
        .parse::<toml::Table>()
        .expect("the copy of the model code sets is TOML")
}

/// The codes that the model lists for `call` in `class`; none when the call
/// does not list the class.
fn model_set(model: &toml::Table, call: &str, class: CodeClass) -> BTreeSet<String> {
    model
        .get("call")
        .and_then(toml::Value::as_table)
        .and_then(|calls| calls.get(call))
        .and_then(toml::Value::as_table)
        .and_then(|sets| sets.get(class.model_key()))
        .and_then(toml::Value::as_array)
        .map(|codes| {
            codes
                .iter()
                .map(|code| {
                    code.as_str()
                        .expect("a code of the model is text")
                        .to_owned()
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The codes of `class` in a refusal list of the core.
fn core_set(refusals: &[RefusalCode], class: CodeClass) -> BTreeSet<String> {
    let members = class.members();
    refusals
        .iter()
        .map(CodeEnum::wire_value)
        .filter(|text| members.contains(text))
        .map(str::to_owned)
        .collect()
}

#[test]
fn every_code_of_the_model_is_in_the_catalog_of_its_class_and_every_member_has_a_call() {
    let model = model();
    let calls = model
        .get("call")
        .and_then(toml::Value::as_table)
        .expect("the model lists calls");
    assert!(calls.len() > 100, "the model lists its calls");
    for class in CodeClass::ALL {
        let members = class.members();
        let mut listed: BTreeSet<String> = BTreeSet::new();
        for call in calls.keys() {
            listed.extend(model_set(&model, call, class));
        }
        for code in &listed {
            assert!(
                members.contains(code.as_str()),
                "{code} is listed by a call of the model and is not a member of {class:?}"
            );
        }
        let without_call: BTreeSet<&str> = members
            .iter()
            .copied()
            .filter(|member| !listed.contains(*member))
            .collect();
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

/// One operation of the core against the call of the model that it serves,
/// with the number of codes that its list holds beyond the model, per class
/// in the order transient, deploy, invalid call.
struct PinnedOperation {
    call: &'static str,
    refusals: &'static [RefusalCode],
    beyond_the_model: [usize; 3],
}

fn caller_refusals<O: CallerOperation>() -> &'static [RefusalCode] {
    O::REFUSALS
}

fn refusals<O: CoreOperation>() -> &'static [RefusalCode] {
    O::REFUSALS
}

fn pinned_operations() -> Vec<PinnedOperation> {
    let pin = |call, refusals, beyond_the_model| PinnedOperation {
        call,
        refusals,
        beyond_the_model,
    };
    vec![
        pin("app.send", refusals::<SendTask>(), [3, 37, 36]),
        pin("app.send_batch", refusals::<SendTaskBatch>(), [3, 36, 33]),
        pin("app.start", refusals::<StartWorkflow>(), [3, 39, 36]),
        pin(
            "app.start_batch",
            refusals::<StartWorkflowBatch>(),
            [3, 38, 33],
        ),
        pin("app.signal", refusals::<SignalWorkflow>(), [3, 44, 43]),
        pin(
            "app.signal_or_start",
            refusals::<SignalOrStartWorkflow>(),
            [2, 38, 35],
        ),
        pin("app.rerun.task", refusals::<RerunTaskRun>(), [3, 37, 46]),
        pin(
            "app.rerun.workflow",
            refusals::<RerunWorkflowRun>(),
            [3, 39, 47],
        ),
        pin("app.run_for_key", refusals::<TaskRunForKey>(), [3, 47, 47]),
        pin("app.state.task", refusals::<ReadTaskState>(), [3, 47, 0]),
        pin(
            "app.state.workflow",
            refusals::<ReadWorkflowState>(),
            [3, 47, 0],
        ),
        pin("app.history", refusals::<ReadHistory>(), [3, 47, 2]),
        pin("app.attempts", refusals::<ReadAttempts>(), [3, 47, 0]),
        pin("ops.install_outbox", refusals::<InstallOutbox>(), [0, 0, 0]),
        pin(
            "caller_transaction.send",
            caller_refusals::<SendTaskInCaller>(),
            [30, 48, 36],
        ),
        pin(
            "caller_transaction.send_batch",
            caller_refusals::<SendTaskBatchInCaller>(),
            [30, 47, 33],
        ),
    ]
}

#[test]
fn the_refusal_list_of_each_pinned_operation_holds_the_codes_of_its_call_in_the_model() {
    let model = model();
    let mut report = String::new();
    for operation in pinned_operations() {
        for (index, class) in CodeClass::ALL.into_iter().enumerate() {
            let wanted = model_set(&model, operation.call, class);
            let held = core_set(operation.refusals, class);
            let missing: Vec<&String> = wanted.difference(&held).collect();
            assert!(
                missing.is_empty(),
                "the core list of {} lacks the {class:?} codes {missing:?} of the model",
                operation.call
            );
            let beyond = held.difference(&wanted).count();
            if beyond != operation.beyond_the_model[index] {
                report.push_str(&format!(
                    "{} {class:?}: {beyond} codes beyond the model, pinned {}\n",
                    operation.call, operation.beyond_the_model[index]
                ));
            }
        }
    }
    assert!(report.is_empty(), "{report}");
}
