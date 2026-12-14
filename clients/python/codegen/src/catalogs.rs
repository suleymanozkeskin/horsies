//! Render `_catalog/catalog.py`: every closed code enum of horsies-core,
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

use horsies_core::catalog::{
    BuiltInCode, CancelCause, ChildProcessExitKind, CodeCatalog, CodeEnum, DeadlineCause,
    LimitPlace, QuarantineReason, RetryCondition, RunEndKind, SeatEndCode, TaskRunStateCode,
    WakeUpEndCode, WorkflowCommand, WorkflowFailureCause, WorkflowRunStateCode,
    WorkflowStateChangeCause, PROCESS_LOSS_CODES,
};
use horsies_core::check::CheckProblemCode;
use horsies_core::client::ClientFamily;
use horsies_core::definitions::{ExecutionMode, RunLimitWhenFull, Weekday};
use horsies_core::operations::CallName;
use horsies_core::refusal::{CallField, DefectCauseCode, RefusalCode};
use horsies_core::testing::CrashPoint;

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

/// Build an `EnumSpec` from a slice of wire strings (`NAME = 'NAME'`).
fn from_wire_texts(class_name: &'static str, doc: &'static str, texts: &[&str]) -> EnumSpec {
    let members = texts
        .iter()
        .map(|&text| MemberSpec {
            name: text.to_owned(),
            value: text.to_owned(),
            doc: String::new(),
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
            "Built-in failure codes written by horsies for task runs, attempts, and steps.",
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
        from_wire_texts("RunEndKind", "How a run ended.", &run_end),
        from_wire_texts(
            "TaskRunStateCode",
            "Lifecycle state of a task run.",
            &task_state,
        ),
        from_wire_texts(
            "WorkflowRunStateCode",
            "Lifecycle state of a workflow run.",
            &wf_state,
        ),
        from_wire_texts(
            "WorkflowCommand",
            "Operator or run command on a workflow run.",
            &wf_cmd,
        ),
        from_wire_texts(
            "LimitPlace",
            "Whether a run holds or waits for a run-limit place.",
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
            "Execution class of a task or workflow.",
            &execution,
        ),
        from_wire_texts(
            "WhenFull",
            "Behaviour when a run limit key has no free place.",
            &when_full_texts(),
        ),
        from_wire_texts(
            "Weekday",
            "Days of the week for schedules.",
            &weekday_texts(),
        ),
        from_wire_texts(
            "CrashPoint",
            "Crash injection points of TestRuntime.",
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
    text.push_str("\"\"\"Generated modules from horsies-core.\n\nModules: ");
    text.push_str(&module_names.join(", "));
    text.push_str(".\n\"\"\"\n");
    text
}

/// Render `_catalog/catalog.py`.
pub fn render_catalog_module() -> String {
    let specs = all_enum_specs();
    let mut text = format!("{GENERATED_HEADER}\n");
    text.push_str("\"\"\"Closed code catalogs generated from horsies-core.\"\"\"\n\n");
    text.push_str("from __future__ import annotations\n\n");
    text.push_str("from enum import Enum\nfrom typing import Final\n\n");
    text.push_str(&render_all_exports(&specs));
    for spec in &specs {
        text.push_str("\n\n");
        text.push_str(&render_enum(spec));
    }
    text.push_str("\n\n# Alias matching the core event contract name.\n");
    text.push_str("WorkflowStateChangeCause = StateChangeCause\n");
    text.push_str(&render_process_loss_codes());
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

fn render_process_loss_codes() -> String {
    let mut text =
        String::from("\n\nPROCESS_LOSS_CODES: Final[frozenset[BuiltInCode]] = frozenset(\n    {\n");
    for code in PROCESS_LOSS_CODES {
        text.push_str(&format!("        BuiltInCode.{},\n", code.as_str()));
    }
    text.push_str("    }\n)\n");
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
            "class WakeUpEndCode(Enum):",
            "class StateChangeCause(Enum):",
            "class CrashPoint(Enum):",
            "PROCESS_LOSS_CODES: Final[frozenset[BuiltInCode]]",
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
