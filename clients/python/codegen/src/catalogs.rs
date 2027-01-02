//! Render `_catalog/catalog.py`: every closed code enum of perennial-core,
//! generated once from core catalogs and closed-code tables.
//!
//! All public enums inherit `Enum` with string values equal to their wire
//! texts. `_catalog/events.py` imports the event code enums from this module.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core::catalog::{
    BuiltInCode, CancelCause, ChildProcessExitKind, CodeCatalog, CodeEnum, DeadlineCause,
    DeployCausePasses, DeployCode, InvalidCallCode, LimitPlace, QuarantineReason, RetryCondition,
    RunEndKind, SeatEndCode, TaskRunStateCode, WakeUpEndCode, WorkflowCommand,
    WorkflowFailureCause, WorkflowRunStateCode, WorkflowStateChangeCause, PROCESS_LOSS_CODES,
    TIMEOUT_CODES,
};
use perennial_core::check::CheckProblemCode;
use perennial_core::client::ClientFamily;
use perennial_core::definitions::{ExecutionMode, RunLimitWhenFull, Weekday};
use perennial_core::operations::CallName;
use perennial_core::refusal::{CallField, DefectCauseCode, RefusalCode};
use perennial_core::testing::CrashPoint;

use crate::python_text::{docstring, string_literal, GENERATED_HEADER};

/// The folder of the generated catalog modules inside the Python package.
pub const CATALOG_FOLDER: &str = "_catalog";

/// The file name of the closed code catalog module inside `_catalog/`.
pub const CATALOG_MODULE_FILE: &str = "catalog.py";

/// One enum member to render.
struct MemberSpec {
    name: String,
    value: String,
    doc: String,
}

/// One closed enum to render.
struct EnumSpec {
    class_name: &'static str,
    doc: &'static str,
    members: Vec<MemberSpec>,
}

/// Build an `EnumSpec` from a `CodeCatalog`.
fn from_code_catalog(catalog: CodeCatalog) -> EnumSpec {
    let members = catalog
        .members
        .iter()
        .map(|member| MemberSpec {
            name: member.name.to_owned(),
            value: member.value.to_owned(),
            doc: member.doc.to_owned(),
        })
        .collect();
    EnumSpec {
        class_name: catalog.type_name,
        doc: catalog.doc,
        members,
    }
}

/// The text of each member of a wire-text enum that has one: class, member, text. The texts are the texts of
/// the spec stubs; `clients/python/tools/doc_texts.py --check` compares them.
const MEMBER_TEXTS: &[(&str, &str, &str)] = &[
    (
        "TaskRunStateCode",
        "WAITS_FOR_WORKFLOW_RUN",
        "Awaiting a dependency or workflow wake-up transition before becoming claimable.",
    ),
    (
        "WorkflowRunStateCode",
        "ENDING",
        "Running steps or children are finishing or cancelling before the final end record commits.",
    ),
    (
        "LimitPlace",
        "ARRIVES_WHEN_DUE",
        "Delayed or caller-transaction run that will request a limit place when its due time arrives.",
    ),
    (
        "LimitPlace",
        "PLACE_RELEASED",
        "A limited run that ended and gave its place back. A run with no run limit stays `NO_RUN_LIMIT`.",
    ),
    (
        "WakeUpEndCode",
        "SUSPENDED",
        "The run waits, and only an event starts its next wake-up. Its deadline can still end it.",
    ),
    (
        "WakeUpEndCode",
        "RE_ARMED",
        "The run waits, and its next wake-up is due at a time: the end of a sleep, of a wait or of a retry delay.",
    ),
    (
        "WakeUpEndCode",
        "YIELDED",
        "The wake-up reached its slice and gave its seat to other work.",
    ),
    (
        "WakeUpEndCode",
        "WORKFLOW_RUN_ENDED",
        "The run ended in this wake-up.",
    ),
    (
        "WakeUpEndCode",
        "QUARANTINED_WORKFLOW_RUN",
        "The run was quarantined in this wake-up.",
    ),
    (
        "WakeUpEndCode",
        "NEW_SEGMENT",
        "The run rolled over into a new segment.",
    ),
    (
        "WakeUpEndCode",
        "WORKER_SHUTDOWN_DRAIN_BOUND",
        "The worker's drain time passed before the wake-up ended.",
    ),
    (
        "WakeUpEndCode",
        "CRASHED_ALONE_IN_FRESH_CHILD_PROCESS",
        "The wake-up's child process crashed with this wake-up alone in it.",
    ),
    (
        "WakeUpEndCode",
        "TIME_LIMIT_ALONE_IN_OWN_CODE",
        "The wake-up passed the wake-up time limit, alone in its child process.",
    ),
    (
        "WakeUpEndCode",
        "WORKER_LOST",
        "The worker was declared dead.",
    ),
    (
        "WakeUpEndCode",
        "LOST_WITH_SHARED_CHILD_PROCESS",
        "The shared child process was lost with other occupants; the wake-up is not the culprit.",
    ),
    (
        "WakeUpEndCode",
        "KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP",
        "The child process was killed because another occupant blocked the shared event loop.",
    ),
    (
        "WakeUpEndCode",
        "BLOCKED_SHARED_EVENT_LOOP",
        "This wake-up blocked the shared event loop.",
    ),
    (
        "WakeUpEndCode",
        "STUCK_CHILD_KILLED",
        "The wake-up was stuck and its child process was killed.",
    ),
    (
        "WakeUpEndCode",
        "END_NOT_RECORDED",
        "The wake-up ended without a recorded end; the next claim closed it.",
    ),
    (
        "WakeUpEndCode",
        "LOST_IN_REUSED_CHILD_PROCESS",
        "A reused child process died with this wake-up in it.",
    ),
    (
        "WakeUpEndCode",
        "TIME_LIMIT_ON_SHARED_SEAT",
        "The wake-up passed the wake-up time limit on a shared seat.",
    ),
    (
        "WakeUpEndCode",
        "TIME_LIMIT_IN_DATABASE_CALL",
        "The wake-up passed the wake-up time limit inside a database call.",
    ),
    (
        "WakeUpEndCode",
        "KILLED_AS_NEIGHBOUR_OF_STUCK_OCCUPANT",
        "The child process was killed because another occupant was stuck.",
    ),
    (
        "WakeUpEndCode",
        "SEAT_OCCUPANT_LEASE_EXPIRED",
        "The seat lease of the wake-up expired.",
    ),
    (
        "WakeUpEndCode",
        "SEAT_DEFECT",
        "The seat failed with a defect.",
    ),
    (
        "WakeUpEndCode",
        "DATABASE_CALL_FAILED",
        "A database call of the wake-up failed for a cause that can clear. The wake-up is due again after a delay that grows with each failure in a row, and nobody is blamed.",
    ),
    (
        "WakeUpEndCode",
        "DATABASE_STATEMENT_REFUSED",
        "The database refused a statement of the wake-up for a cause that stays. The refused transaction writes nothing. The run is due again after a delay that grows with each failure in a row. This end counts toward `wake_up_crash_limit`. At the limit the run is quarantined with this reason.",
    ),
    (
        "WakeUpEndCode",
        "RECORD_UNREADABLE",
        "A stored record of the run, or an answer of the database, broke the contract of its reader. The transaction that met it writes nothing. The run is due again after a delay that grows with each failure in a row. This end counts toward `wake_up_crash_limit`. At the limit the run is quarantined with this reason.",
    ),
    (
        "WakeUpEndCode",
        "RESULT_REFUSED_BY_VALUE_CODEC",
        "The value codec of the app failed on the value that ends the run: its output, or the data of its error. The run is due again after 30 seconds. This end counts toward `wake_up_crash_limit`. At the limit the run is quarantined with this reason.",
    ),
    (
        "WakeUpEndCode",
        "NOT_HELD_BY_WORKER",
        "The database showed the wake-up begun, and its worker lived and did not hold it: a failover lost the record of its end.",
    ),
    (
        "WakeUpEndCode",
        "MEMORY_LIMIT_ALONE_IN_FRESH_CHILD_PROCESS",
        "The wake-up was alone in a fresh child process, and the child went above its memory limit and ended itself. The wake-up is blamed.",
    ),
    (
        "WhenFull",
        "WAIT",
        "The run waits in arrival order, bounded by its deadline.",
    ),
    (
        "WhenFull",
        "REFUSE",
        "The send or start gives `NotSent(RunLimitFull)` / `NotStarted(RunLimitFull)`; nothing is written.",
    ),
    (
        "CrashPoint",
        "AFTER_SEND_COMMIT",
        "Just after a call that makes a run commits (`send`, `start`, a batch, `signal_or_start`, `rerun`).",
    ),
    (
        "CrashPoint",
        "CHILD_PROCESS_DIES_IN_BODY",
        "The body of an attempt runs to its end, then its child process dies: the attempt is lost, and its effects stay.",
    ),
    (
        "CrashPoint",
        "CHILD_PROCESS_DIES_IN_WAKE_UP",
        "The child process of a wake-up dies before the wake-up commits its end: it counts as a crash of the run, up to the crash limit, and the worker lives on.",
    ),
    (
        "CrashPoint",
        "AFTER_FRONTIER_COMMIT",
        "Just after the commit of newly ready graph nodes.",
    ),
    (
        "CrashPoint",
        "AFTER_RECORDED_CALL_COMMIT",
        "Just after a call of a durable body on another run (a send, a start, a signal, a command, a read) commits with its record.",
    ),
    (
        "CrashPoint",
        "AFTER_SEGMENT_COMMIT",
        "Just after a durable run moved to its next segment.",
    ),
    (
        "CrashPoint",
        "AFTER_RUN_END_BEFORE_NOTICE",
        "After the commit of the end of a run, before the local telemetry notice.",
    ),
];

/// The text of one member, or an empty text. Pure.
fn member_text(class_name: &str, member: &str) -> String {
    MEMBER_TEXTS
        .iter()
        .find(|(class, name, _)| *class == class_name && *name == member)
        .map(|(_, _, text)| (*text).to_owned())
        .unwrap_or_default()
}

/// Build an `EnumSpec` from a slice of wire strings (`NAME = 'NAME'`).
fn from_wire_texts(class_name: &'static str, doc: &'static str, texts: &[&str]) -> EnumSpec {
    let members = texts
        .iter()
        .map(|&text| MemberSpec {
            name: text.to_owned(),
            value: text.to_owned(),
            doc: member_text(class_name, text),
        })
        .collect();
    EnumSpec {
        class_name,
        doc,
        members,
    }
}

/// Build all closed enum specs in deterministic order.
fn all_enum_specs() -> Vec<EnumSpec> {
    let mut specs = catalog_enum_specs();
    specs.extend(lifecycle_enum_specs());
    specs.extend(execution_enum_specs());
    specs
}

fn catalog_enum_specs() -> Vec<EnumSpec> {
    let built_in: Vec<&str> = BuiltInCode::ALL.iter().map(|c| c.as_str()).collect();
    let wf_failure: Vec<&str> = WorkflowFailureCause::ALL
        .iter()
        .map(|c| c.as_str())
        .collect();
    let cancel: Vec<&str> = CancelCause::ALL.iter().map(|c| c.as_str()).collect();
    let deadline: Vec<&str> = DeadlineCause::ALL.iter().map(|c| c.as_str()).collect();
    let deploy: Vec<&str> = DeployCode::ALL.iter().map(|c| c.as_str()).collect();
    let invalid_call: Vec<&str> = InvalidCallCode::ALL.iter().map(|c| c.as_str()).collect();
    let quarantine: Vec<&str> = QuarantineReason::ALL.iter().map(|c| c.as_str()).collect();
    let retry_cond: Vec<&str> = RetryCondition::ALL.iter().map(|c| c.as_str()).collect();
    vec![
        from_code_catalog(<CallName as CodeEnum>::CATALOG),
        from_code_catalog(<RefusalCode as CodeEnum>::CATALOG),
        from_code_catalog(<DefectCauseCode as CodeEnum>::CATALOG),
        from_code_catalog(<CheckProblemCode as CodeEnum>::CATALOG),
        from_code_catalog(<ClientFamily as CodeEnum>::CATALOG),
        from_wire_texts(
            "BuiltInCode",
            "Built-in failure codes written by Perennial for task runs, attempts, and steps.",
            &built_in,
        ),
        from_wire_texts(
            "WorkflowFailureCause",
            "Why a workflow run failed when its code returned no declared error.",
            &wf_failure,
        ),
        from_wire_texts("CancelCause", "Why a run ended cancelled.", &cancel),
        from_wire_texts(
            "DeadlineCause",
            "Where a run waited when its deadline passed.",
            &deadline,
        ),
        from_wire_texts("DeployCode", "Why the deployment refuses a call.", &deploy),
        from_wire_texts("InvalidCallCode", "Why a call is not valid.", &invalid_call),
        from_wire_texts(
            "QuarantineReason",
            "Why the engine quarantined a workflow run.",
            &quarantine,
        ),
        from_wire_texts(
            "RetryCondition",
            "When the same call can succeed after a refusal.",
            &retry_cond,
        ),
    ]
}

fn lifecycle_enum_specs() -> Vec<EnumSpec> {
    let run_end: Vec<&str> = RunEndKind::ALL.iter().map(|c| c.as_str()).collect();
    let task_state: Vec<&str> = TaskRunStateCode::ALL.iter().map(|c| c.as_str()).collect();
    let wf_state: Vec<&str> = WorkflowRunStateCode::ALL
        .iter()
        .map(|c| c.as_str())
        .collect();
    let wf_cmd: Vec<&str> = WorkflowCommand::ALL.iter().map(|c| c.as_str()).collect();
    let limit_place: Vec<&str> = LimitPlace::ALL.iter().map(|c| c.as_str()).collect();
    let exit_kind: Vec<&str> = ChildProcessExitKind::ALL
        .iter()
        .map(|c| c.as_str())
        .collect();
    let seat_end: Vec<&str> = SeatEndCode::ALL.iter().map(|c| c.as_str()).collect();
    let wake_up_end: Vec<&str> = WakeUpEndCode::ALL.iter().map(|c| c.as_str()).collect();
    let state_change: Vec<&str> = WorkflowStateChangeCause::ALL
        .iter()
        .map(|c| c.as_str())
        .collect();
    vec![
        from_wire_texts(
            "RunEndKind",
            "How a task run or workflow run ended.",
            &run_end,
        ),
        from_wire_texts(
            "TaskRunStateCode",
            "The lifecycle state of a task run.",
            &task_state,
        ),
        from_wire_texts(
            "WorkflowRunStateCode",
            "The lifecycle state of a workflow run.",
            &wf_state,
        ),
        from_wire_texts(
            "WorkflowCommand",
            "A command on a workflow run, from an operator or from a run.",
            &wf_cmd,
        ),
        from_wire_texts(
            "LimitPlace",
            "A run's place under its run limit.",
            &limit_place,
        ),
        from_wire_texts(
            "ChildProcessExitKind",
            "How a worker child process exited.",
            &exit_kind,
        ),
        from_wire_texts("SeatEndCode", "How a task seat ended.", &seat_end),
        from_wire_texts(
            "WakeUpEndCode",
            "How a workflow wake-up ended.",
            &wake_up_end,
        ),
        from_wire_texts(
            "StateChangeCause",
            "Causes of a workflow run state transition.",
            &state_change,
        ),
    ]
}

fn execution_enum_specs() -> Vec<EnumSpec> {
    let execution: Vec<&str> = ExecutionMode::ALL.iter().map(|c| c.as_str()).collect();
    let crash_points: Vec<&str> = CrashPoint::ALL.iter().map(|c| c.wire_text()).collect();
    vec![
        from_wire_texts(
            "ExecutionKind",
            "The kind of seat that runs a body, as a worker reports it.",
            &execution,
        ),
        from_wire_texts(
            "WhenFull",
            "What a new run does when its limit key has no free place.",
            &when_full_texts(),
        ),
        from_wire_texts(
            "Weekday",
            "A day of the week of a schedule.",
            &weekday_texts(),
        ),
        from_wire_texts(
            "CrashPoint",
            "The point of the engine where the next pass dies, as a process crash would.",
            &crash_points,
        ),
    ]
}

fn when_full_texts() -> [&'static str; 2] {
    let variants = [RunLimitWhenFull::Wait, RunLimitWhenFull::Refuse];
    let mut out = [""; 2];
    for (index, variant) in variants.iter().enumerate() {
        out[index] = match variant {
            RunLimitWhenFull::Wait => "WAIT",
            RunLimitWhenFull::Refuse => "REFUSE",
        };
    }
    out
}

fn weekday_texts() -> [&'static str; 7] {
    let days = [
        Weekday::Monday,
        Weekday::Tuesday,
        Weekday::Wednesday,
        Weekday::Thursday,
        Weekday::Friday,
        Weekday::Saturday,
        Weekday::Sunday,
    ];
    let mut out = [""; 7];
    for (index, day) in days.iter().enumerate() {
        out[index] = match day {
            Weekday::Monday => "MONDAY",
            Weekday::Tuesday => "TUESDAY",
            Weekday::Wednesday => "WEDNESDAY",
            Weekday::Thursday => "THURSDAY",
            Weekday::Friday => "FRIDAY",
            Weekday::Saturday => "SATURDAY",
            Weekday::Sunday => "SUNDAY",
        };
    }
    out
}

/// Render `_catalog/__init__.py`.
pub fn render_package_init(module_names: &[&str]) -> String {
    let mut text = format!("{GENERATED_HEADER}\n");
    text.push_str("\"\"\"Generated modules from perennial-core.\n\nModules: ");
    text.push_str(&module_names.join(", "));
    text.push_str(".\n\"\"\"\n");
    text
}

/// Render `_catalog/catalog.py`.
pub fn render_catalog_module() -> String {
    let specs = all_enum_specs();
    let mut text = format!("{GENERATED_HEADER}\n");
    text.push_str("\"\"\"Closed code catalogs generated from perennial-core.\"\"\"\n\n");
    text.push_str("from __future__ import annotations\n\n");
    text.push_str("from enum import Enum\nfrom typing import Final\n\n");
    text.push_str(&render_all_exports(&specs));
    for spec in &specs {
        text.push_str("\n\n");
        text.push_str(&render_enum(spec));
    }
    text.push_str("\n\n# Alias matching the core event contract name.\n");
    text.push_str("WorkflowStateChangeCause = StateChangeCause\n");
    text.push_str(&render_code_set(
        "PROCESS_LOSS_CODES",
        "BuiltInCode",
        &PROCESS_LOSS_CODES.map(BuiltInCode::as_str),
    ));
    text.push_str(&render_code_set(
        "TIMEOUT_CODES",
        "BuiltInCode",
        &TIMEOUT_CODES.map(BuiltInCode::as_str),
    ));
    text.push_str(&render_code_set(
        "DEPLOY_CODES_THAT_MAY_CLEAR",
        "DeployCode",
        &deploy_codes_that_may_clear(),
    ));
    text.push_str(&render_call_fields());
    text
}

fn render_all_exports(specs: &[EnumSpec]) -> String {
    let mut text = String::from("__all__ = [\n");
    for spec in specs {
        text.push_str(&format!("    {},\n", string_literal(spec.class_name)));
    }
    for extra in [
        "WorkflowStateChangeCause",
        "PROCESS_LOSS_CODES",
        "TIMEOUT_CODES",
        "DEPLOY_CODES_THAT_MAY_CLEAR",
        "CALL_FIELDS_PYTHON",
    ] {
        text.push_str(&format!("    {},\n", string_literal(extra)));
    }
    text.push_str("]\n");
    text
}

fn render_enum(spec: &EnumSpec) -> String {
    let mut text = format!("class {}(Enum):\n", spec.class_name);
    let class_doc = docstring(spec.doc, "    ");
    let has_doc = class_doc.is_some();
    if let Some(doc) = class_doc {
        text.push_str(&doc);
    }
    for (position, member) in spec.members.iter().enumerate() {
        if position > 0 || has_doc {
            text.push('\n');
        }
        text.push_str(&format!(
            "    {} = {}\n",
            member.name,
            string_literal(&member.value)
        ));
        if let Some(doc) = docstring(&member.doc, "    ") {
            text.push_str(&doc);
        }
    }
    text
}

/// The deployment codes whose cause can pass with no change of the deployment. Pure.
fn deploy_codes_that_may_clear() -> Vec<&'static str> {
    DeployCode::ALL
        .into_iter()
        .filter(|code| code.cause_passes() == DeployCausePasses::WithNoChange)
        .map(DeployCode::as_str)
        .collect()
}

/// The tuple `name` of the members `codes` of the enum `class`. Pure.
fn render_code_set(name: &str, class: &str, codes: &[&str]) -> String {
    let mut text = format!("\n\n{name}: Final[tuple[{class}, ...]] = (\n");
    for code in codes {
        text.push_str(&format!("    {class}.{code},\n"));
    }
    text.push_str(")\n");
    text
}

fn render_call_fields() -> String {
    let mut text = String::from("\n\nCALL_FIELDS_PYTHON: Final[tuple[str, ...]] = (\n");
    for field in CallField::ALL {
        text.push_str(&format!(
            "    {},\n",
            string_literal(&field.text(ClientFamily::Python))
        ));
    }
    text.push_str(")\n");
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_module_renders_every_closed_enum_and_process_loss_set() {
        let rendered = render_catalog_module();
        for name in [
            "class CallName(Enum):",
            "class RefusalCode(Enum):",
            "class DefectCauseCode(Enum):",
            "class CheckProblemCode(Enum):",
            "class BuiltInCode(Enum):",
            "class DeployCode(Enum):",
            "class InvalidCallCode(Enum):",
            "class WakeUpEndCode(Enum):",
            "class StateChangeCause(Enum):",
            "class CrashPoint(Enum):",
            "PROCESS_LOSS_CODES: Final[tuple[BuiltInCode, ...]]",
            "TIMEOUT_CODES: Final[tuple[BuiltInCode, ...]] = (\n    BuiltInCode.TASK_TIMEOUT,\n    BuiltInCode.TASK_STUCK,\n)",
        ] {
            assert!(rendered.contains(name), "missing {name}");
        }
        for code in PROCESS_LOSS_CODES {
            assert!(
                rendered.contains(&format!("BuiltInCode.{},", code.as_str())),
                "missing process loss code {}",
                code.as_str()
            );
        }
    }
}
