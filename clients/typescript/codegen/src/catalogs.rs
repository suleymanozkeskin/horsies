//! Renders `src/_catalog/catalog.ts`: every closed code catalog of
//! `perennial-core`, generated once from core catalogs and closed-code tables.
//!
//! Each closed code type is emitted as an `as const` object from member name
//! to wire value plus the literal union type of the same name (compatible with
//! `erasableSyntaxOnly` and `isolatedDeclarations`). `PROCESS_LOSS_CODES`,
//! `TIMEOUT_CODES` and `CALL_FIELDS` (rendered with `ClientFamily::TypeScript`) are exported as
//! frozen readonly arrays.

use std::collections::BTreeSet;

use perennial_core::catalog::{
    BuiltInCode, CancelCause, ChildProcessExitKind, CodeCatalog, CodeEnum, DeadlineCause,
    DeployCausePasses, DeployCode, InvalidCallCode, LimitPlace, QuarantineReason, RetryCondition,
    RunEndKind, SeatEndCode, TaskRunStateCode, TransientCode, WakeUpEndCode, WorkflowCommand,
    WorkflowFailureCause, WorkflowRunStateCode, WorkflowStateChangeCause, PROCESS_LOSS_CODES,
    TIMEOUT_CODES,
};
use perennial_core::check::CheckProblemCode;
use perennial_core::client::ClientFamily;
use perennial_core::definitions::{ExecutionMode, RunLimitWhenFull, Weekday};
use perennial_core::operations::CallName;
use perennial_core::refusal::{CallField, DefectCauseCode, RefusalCode};
use perennial_core::testing::CrashPoint;

use crate::output::{catalog_file, GeneratedFile};
use crate::ts_text::{module_text, property_key, string_literal};

/// The stem of the generated closed-code catalog module.
pub const CATALOG_MODULE: &str = "catalog";

/// One member of a closed code catalog.
struct MemberSpec {
    name: String,
    value: String,
}

/// One closed code catalog to render.
struct CatalogSpec {
    type_name: &'static str,
    members: Vec<MemberSpec>,
}

/// The generated `catalog.ts` module. Pure.
pub fn generated_files() -> Vec<GeneratedFile> {
    vec![catalog_file(CATALOG_MODULE, render_catalog_module())]
}

/// Build a `CatalogSpec` from a `CodeCatalog`.
fn from_code_catalog(catalog: CodeCatalog) -> CatalogSpec {
    let members = catalog
        .members
        .iter()
        .map(|member| MemberSpec {
            name: member.name.to_owned(),
            value: member.value.to_owned(),
        })
        .collect();
    CatalogSpec {
        type_name: catalog.type_name,
        members,
    }
}

/// Build a `CatalogSpec` from a slice of wire strings (`NAME: "NAME"`).
fn from_wire_texts(type_name: &'static str, texts: &[&str]) -> CatalogSpec {
    let members = texts
        .iter()
        .map(|&text| MemberSpec {
            name: text.to_ascii_uppercase(),
            value: text.to_owned(),
        })
        .collect();
    CatalogSpec { type_name, members }
}

/// Build a `CatalogSpec` for `CallField` using `ClientFamily::TypeScript`.
fn call_field_spec() -> CatalogSpec {
    let members = CallField::ALL
        .iter()
        .map(|field| MemberSpec {
            name: field.snake_text().replace('.', "_").to_ascii_uppercase(),
            value: field.text(ClientFamily::TypeScript),
        })
        .collect();
    CatalogSpec {
        type_name: "CallField",
        members,
    }
}

/// The codes of the refusals with a kind of their own: every member of
/// `RefusalCode` that is in none of the three shared code lists.
fn domain_refusal_code_spec() -> CatalogSpec {
    let shared: BTreeSet<&str> = TransientCode::ALL
        .iter()
        .map(|code| code.as_str())
        .chain(DeployCode::ALL.iter().map(|code| code.as_str()))
        .chain(InvalidCallCode::ALL.iter().map(|code| code.as_str()))
        .collect();
    let members = from_code_catalog(<RefusalCode as CodeEnum>::CATALOG)
        .members
        .into_iter()
        .filter(|member| !shared.contains(member.value.as_str()))
        .collect();
    CatalogSpec {
        type_name: "DomainRefusalCode",
        members,
    }
}

/// All closed code catalogs in deterministic order.
fn all_catalog_specs() -> Vec<CatalogSpec> {
    let mut specs = core_catalog_specs();
    specs.extend(lifecycle_catalog_specs());
    specs.extend(execution_catalog_specs());
    specs
}

fn core_catalog_specs() -> Vec<CatalogSpec> {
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
        call_field_spec(),
        from_code_catalog(<RefusalCode as CodeEnum>::CATALOG),
        domain_refusal_code_spec(),
        from_code_catalog(<DefectCauseCode as CodeEnum>::CATALOG),
        from_code_catalog(<CheckProblemCode as CodeEnum>::CATALOG),
        from_code_catalog(<ClientFamily as CodeEnum>::CATALOG),
        from_wire_texts("BuiltInCode", &built_in),
        from_wire_texts("WorkflowFailureCause", &wf_failure),
        from_wire_texts("CancelCause", &cancel),
        from_wire_texts("DeadlineCause", &deadline),
        from_wire_texts("DeployCode", &deploy),
        from_wire_texts("InvalidCallCode", &invalid_call),
        from_wire_texts("QuarantineReason", &quarantine),
        from_wire_texts("RetryCondition", &retry_cond),
    ]
}

fn lifecycle_catalog_specs() -> Vec<CatalogSpec> {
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
        from_wire_texts("RunEndKind", &run_end),
        from_wire_texts("TaskRunStateCode", &task_state),
        from_wire_texts("WorkflowRunStateCode", &wf_state),
        from_wire_texts("WorkflowCommand", &wf_cmd),
        from_wire_texts("LimitPlace", &limit_place),
        from_wire_texts("ChildProcessExitKind", &exit_kind),
        from_wire_texts("SeatEndCode", &seat_end),
        from_wire_texts("WakeUpEndCode", &wake_up_end),
        from_wire_texts("WorkflowStateChangeCause", &state_change),
    ]
}

fn execution_catalog_specs() -> Vec<CatalogSpec> {
    let execution: Vec<&str> = ExecutionMode::ALL.iter().map(|c| c.as_str()).collect();
    let crash_points: Vec<&str> = CrashPoint::ALL.iter().map(|c| c.wire_text()).collect();
    vec![
        from_wire_texts("ExecutionMode", &execution),
        from_wire_texts("RunLimitWhenFull", &when_full_texts()),
        from_wire_texts("Weekday", &weekday_texts()),
        from_wire_texts("CrashPoint", &crash_points),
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

/// Render the full text of `catalog.ts`. Pure.
pub fn render_catalog_module() -> String {
    let specs = all_catalog_specs();
    let mut sections = Vec::with_capacity(specs.len() * 2 + 3);
    for spec in &specs {
        sections.push(render_catalog_object(spec));
        sections.push(render_catalog_type(spec));
    }
    sections.push(render_code_set(
        "PROCESS_LOSS_CODES",
        "BuiltInCode",
        &PROCESS_LOSS_CODES.map(BuiltInCode::as_str),
    ));
    sections.push(render_code_set(
        "TIMEOUT_CODES",
        "BuiltInCode",
        &TIMEOUT_CODES.map(BuiltInCode::as_str),
    ));
    sections.push(render_code_set(
        "DEPLOY_CODES_THAT_MAY_CLEAR",
        "DeployCode",
        &deploy_codes_that_may_clear(),
    ));
    sections.push(render_call_fields());
    module_text(&sections)
}

fn render_catalog_object(spec: &CatalogSpec) -> String {
    assert!(
        !spec.members.is_empty(),
        "the code catalog {} has no member",
        spec.type_name
    );
    let mut text = format!("export const {} = {{\n", spec.type_name);
    for member in &spec.members {
        let key = match member.name.to_ascii_lowercase().contains("shape") {
            true => string_literal(&member.name),
            false => property_key(&member.name),
        };
        text.push_str(&format!("  {key}: {},\n", string_literal(&member.value),));
    }
    text.push_str("} as const;");
    text
}

fn render_catalog_type(spec: &CatalogSpec) -> String {
    let name = spec.type_name;
    format!("export type {name} = (typeof {name})[keyof typeof {name}];")
}

/// The deployment codes whose cause can pass with no change of the deployment. Pure.
fn deploy_codes_that_may_clear() -> Vec<&'static str> {
    DeployCode::ALL
        .into_iter()
        .filter(|code| code.cause_passes() == DeployCausePasses::WithNoChange)
        .map(DeployCode::as_str)
        .collect()
}

/// The frozen list `name` of the members `codes` of the catalog `catalog`. Pure.
fn render_code_set(name: &str, catalog: &str, codes: &[&str]) -> String {
    let mut text = format!("export const {name}: ReadonlyArray<{catalog}> = Object.freeze([\n");
    for code in codes {
        text.push_str(&format!("  {catalog}.{code},\n"));
    }
    text.push_str("]);");
    text
}

fn render_call_fields() -> String {
    let mut text = String::from("export const CALL_FIELDS = [\n");
    for field in CallField::ALL {
        text.push_str(&format!(
            "  {},\n",
            string_literal(&field.text(ClientFamily::TypeScript)),
        ));
    }
    text.push_str("] as const;");
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_module_renders_every_closed_union_and_tuple() {
        let rendered = render_catalog_module();
        for name in [
            "BuiltInCode",
            "CancelCause",
            "ChildProcessExitKind",
            "DeadlineCause",
            "DeployCode",
            "InvalidCallCode",
            "LimitPlace",
            "QuarantineReason",
            "RetryCondition",
            "RunEndKind",
            "SeatEndCode",
            "TaskRunStateCode",
            "WakeUpEndCode",
            "WorkflowCommand",
            "WorkflowFailureCause",
            "WorkflowRunStateCode",
            "WorkflowStateChangeCause",
            "CheckProblemCode",
            "ClientFamily",
            "ExecutionMode",
            "RunLimitWhenFull",
            "Weekday",
            "CallName",
            "CallField",
            "DefectCauseCode",
            "RefusalCode",
            "DomainRefusalCode",
            "CrashPoint",
        ] {
            assert!(
                rendered.contains(&format!("export const {name} = {{\n")),
                "missing const object {name}"
            );
            assert!(
                rendered.contains(&format!(
                    "export type {name} = (typeof {name})[keyof typeof {name}];"
                )),
                "missing union type {name}"
            );
        }
        assert!(rendered.contains("export const PROCESS_LOSS_CODES: ReadonlyArray<BuiltInCode>"));
        assert!(rendered.contains(
            "export const TIMEOUT_CODES: ReadonlyArray<BuiltInCode> = Object.freeze([\n  BuiltInCode.TASK_TIMEOUT,\n  BuiltInCode.TASK_STUCK,\n]);"
        ));
        assert!(rendered.contains("export const CALL_FIELDS = [\n"));
        assert!(rendered.contains("\"maxWait\""));
        assert!(rendered.contains("\"key.keep\""));
        for code in PROCESS_LOSS_CODES {
            assert!(
                rendered.contains(&format!("BuiltInCode.{},", code.as_str())),
                "missing process loss code {}",
                code.as_str()
            );
        }
    }

    #[test]
    fn each_refusal_code_is_in_one_shared_code_list_or_is_a_domain_code() {
        let shared = TransientCode::ALL.len() + DeployCode::ALL.len() + InvalidCallCode::ALL.len();
        let domain: Vec<String> = domain_refusal_code_spec()
            .members
            .into_iter()
            .map(|member| member.value)
            .collect();
        let every = <RefusalCode as CodeEnum>::CATALOG.members.len();
        assert_eq!(domain.len() + shared, every);
        assert!(domain.contains(&"KEY_CONFLICT".to_owned()));
        assert!(!domain.contains(&"DATABASE_UNREACHABLE".to_owned()));
    }
}
