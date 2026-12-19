//! Parse Python definition dicts into `horsies_core::definitions` and
//! `horsies_core::check` boundary structs.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use horsies_core::catalog::{BuiltInCode, CodeEnum};
use horsies_core::check::{
    BodyKind, BuiltBlueprint, CheckProblem, CheckSeverity, CheckSubject, ClientCheckCode,
    ClientCheckCodeRefused, ClientCheckProblem, DurableBodyScan, RecordLiteralField,
    RecordMemberShape, RecordUnionDeclaration, RetryCodeDeclaration, RetryDeclaration,
    TaskCheckDeclaration,
};
use horsies_core::definitions::{
    parse_schedule_pattern, AppDefinitions, ClusterCapDeclaration, ClusterSettingsDeclaration,
    CodeScheduleDeclaration, DeclaredDatabaseStepOptions, DeclaredMaxDelay, DeclaredMicroseconds,
    DeclaredRetry, DeclaredTaskOptions, EndHookDeadline, ExecutionMode, HookTargetSpec,
    QueueDeclaration, RetentionClassDeclaration, RetentionFamily, RetentionKind, RetryCodeScope,
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, ScheduleTargetSpec,
    SegmentStepLimit, SignalDeclaration, TaskDeclaration, TaskOptionsSpec, TaskPlacement,
    WaitTarget, WorkflowDeclaration, WorkflowForm, WorkflowRunDeadline, WorkflowVersionBody,
    WorkflowVersionDeclaration,
};
use horsies_core::host::parse_graph_blueprint_data;
use horsies_core::refusal::{CoreComponent, DefectCause, DefectSubject, HorsiesDefect, WirePath};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};

use crate::defect::defect_py_err;
use crate::parse_config::{
    micros_duration, opt_dict, opt_str, opt_u64, req_dict, req_item, req_list, req_str, req_u32,
    req_u64,
};

/// Parse `AppDefinitions` from Python dict.
pub fn parse_app_definitions(dict: &Bound<'_, PyDict>) -> PyResult<AppDefinitions> {
    let queues = parse_queue_declarations(&req_list(dict, "queues")?)?;
    let retention_classes = parse_retention_classes(&req_list(dict, "retention_classes")?)?;
    let error_codes = extract_str_list(&req_list(dict, "error_codes")?)?;
    let run_limits = parse_run_limits(&req_list(dict, "run_limits")?)?;
    let tasks = parse_tasks(&req_list(dict, "tasks")?)?;
    let workflows = parse_workflows(&req_list(dict, "workflows")?)?;
    let workflow_versions = parse_workflow_versions(&req_list(dict, "workflow_versions")?)?;
    let code_schedules = parse_code_schedules(&req_list(dict, "code_schedules")?)?;
    let cluster_settings = parse_cluster_settings(&req_dict(dict, "cluster_settings")?)?;
    Ok(AppDefinitions {
        queues,
        retention_classes,
        error_codes,
        run_limits,
        tasks,
        workflows,
        workflow_versions,
        code_schedules,
        cluster_settings,
    })
}

/// Parse the queue declarations of the `queues` member of the definitions.
fn parse_queue_declarations(list: &Bound<'_, PyList>) -> PyResult<Vec<QueueDeclaration>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("queue declaration must be dict"))?;
        out.push(QueueDeclaration {
            name: req_str(d, "name")?,
            priority: req_i16(d, "priority")?,
            permit_limit: opt_i32(d, "permit_limit")?,
            stripe_count: opt_i16(d, "stripe_count")?,
        });
    }
    Ok(out)
}

/// Parse `TaskCheckDeclaration` list for `check_definitions` / `check_client`.
pub fn parse_task_checks(list: &Bound<'_, PyList>) -> PyResult<Vec<TaskCheckDeclaration>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("task_check entry must be dict"))?;
        let retry = match opt_list(d, "retry_codes")? {
            None => RetryDeclaration::NoRetry,
            Some(codes_list) => {
                let mut codes = Vec::with_capacity(codes_list.len());
                for c in codes_list.iter() {
                    let cd = c
                        .cast::<PyDict>()
                        .map_err(|_| PyValueError::new_err("retry_code entry must be dict"))?;
                    codes.push(parse_retry_code_decl(cd)?);
                }
                RetryDeclaration::RetryOn { codes }
            }
        };
        out.push(TaskCheckDeclaration {
            task_name: req_str(d, "task_name")?,
            timeout: micros_duration(req_u64(d, "timeout_us")?),
            declared_error_codes: extract_str_list(&req_list(d, "declared_error_codes")?)?,
            retry,
        });
    }
    Ok(out)
}

/// Parse `RecordUnionDeclaration` list: the record union shapes of the declared types.
pub fn parse_record_unions(list: &Bound<'_, PyList>) -> PyResult<Vec<RecordUnionDeclaration>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("record_union entry must be dict"))?;
        let mut members = Vec::new();
        for member_item in req_list(d, "members")?.iter() {
            let member_dict = member_item
                .cast::<PyDict>()
                .map_err(|_| PyValueError::new_err("record_union member must be dict"))?;
            let mut literals = Vec::new();
            for literal_item in req_list(member_dict, "literals")?.iter() {
                let literal_dict = literal_item
                    .cast::<PyDict>()
                    .map_err(|_| PyValueError::new_err("record_union literal must be dict"))?;
                literals.push(RecordLiteralField {
                    name: req_str(literal_dict, "name")?,
                    values: extract_str_list(&req_list(literal_dict, "values")?)?,
                });
            }
            members.push(RecordMemberShape {
                name: req_str(member_dict, "name")?,
                fields: extract_str_list(&req_list(member_dict, "fields")?)?,
                required: extract_str_list(&req_list(member_dict, "required")?)?,
                literals,
            });
        }
        out.push(RecordUnionDeclaration {
            subject: req_str(d, "subject")?,
            location: req_str(d, "location")?,
            members,
        });
    }
    Ok(out)
}

/// Parse `DurableBodyScan` list.
pub fn parse_body_scans(list: &Bound<'_, PyList>) -> PyResult<Vec<DurableBodyScan>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("body_scan entry must be dict"))?;
        let body_kind = match req_str(d, "body_kind")?.as_str() {
            "ASYNC" => BodyKind::Async,
            "BLOCKING" => BodyKind::Blocking,
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown body_kind {other:?}"
                )))
            }
        };
        out.push(DurableBodyScan {
            workflow_name: req_str(d, "workflow_name")?,
            version: req_i16(d, "version")?,
            body_kind,
            step_calls: parse_wait_targets(&req_list(d, "step_calls")?)?,
            observed_calls: parse_wait_targets(&req_list(d, "observed_calls")?)?,
            sent_calls: parse_wait_targets(&req_list(d, "sent_calls")?)?,
            inline_step_tasks: extract_str_list(&req_list(d, "inline_step_tasks")?)?,
        });
    }
    Ok(out)
}

/// Parse `BuiltBlueprint` list (parses each `GraphBlueprintData` JSON string via core).
pub fn parse_blueprints(list: &Bound<'_, PyList>) -> PyResult<Vec<BuiltBlueprint>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("blueprint entry must be dict"))?;
        let workflow_name = req_str(d, "workflow_name")?;
        let version = req_i16(d, "version")?;
        let check_input = req_bytes(d, "check_input")?;
        let blueprint_json = req_str(d, "blueprint_json")?;
        let blueprint = parse_graph_blueprint_data(&blueprint_json).map_err(|err| {
            PyValueError::new_err(format!(
                "invalid GraphBlueprintData for {workflow_name} v{version}: {err}"
            ))
        })?;
        out.push(BuiltBlueprint {
            workflow_name,
            version,
            check_input,
            blueprint,
        });
    }
    Ok(out)
}

/// The `HorsiesDefect` of a host problem whose code is not a client check
/// code: the package built a problem that only the core finds, which is a
/// defect of the package and never an error of the app. The cause names the
/// entry and the refusal.
fn host_problem_code_defect(
    py: Python<'_>,
    index: usize,
    refused: &ClientCheckCodeRefused,
) -> PyErr {
    defect_py_err(
        py,
        &HorsiesDefect {
            subject: DefectSubject::Component(CoreComponent::ClientHandle),
            cause: DefectCause::CallShapeRefused {
                path: WirePath::new(&format!("host_problems[{index}].code: {refused}")),
            },
        },
    )
}

/// Parse the host-produced `ClientCheckProblem` list.
///
/// Errors: a `HorsiesDefect` for a code that is not a client check code; a
/// `ValueError` for an entry that is not shaped as the wire form.
pub fn parse_host_problems(list: &Bound<'_, PyList>) -> PyResult<Vec<ClientCheckProblem>> {
    let mut out = Vec::with_capacity(list.len());
    for (index, item) in list.iter().enumerate() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("host_problem entry must be dict"))?;
        let code = ClientCheckCode::from_wire_text(&req_str(d, "code")?)
            .map_err(|refused| host_problem_code_defect(list.py(), index, &refused))?;
        let subject = parse_check_subject(&req_dict(d, "subject")?)?;
        let detail = req_str(d, "detail")?;
        out.push(ClientCheckProblem::new(code, subject, &detail));
    }
    Ok(out)
}

/// Parse the typed subject of a host problem: a dict with `kind` and the
/// fields of that kind.
fn parse_check_subject(dict: &Bound<'_, PyDict>) -> PyResult<CheckSubject> {
    let kind = req_str(dict, "kind")?;
    match kind.as_str() {
        "TASK" => Ok(CheckSubject::Task {
            name: req_str(dict, "name")?,
        }),
        "WORKFLOW_VERSION" => Ok(CheckSubject::WorkflowVersion {
            name: req_str(dict, "name")?,
            version: req_i16(dict, "version")?,
        }),
        "CHECK_INPUT" => Ok(CheckSubject::CheckInput {
            name: req_str(dict, "name")?,
            version: req_i16(dict, "version")?,
            index: u16::try_from(req_u32(dict, "index")?)
                .map_err(|_| PyValueError::new_err("subject index is above 65535"))?,
        }),
        "SCHEDULE" => Ok(CheckSubject::Schedule {
            name: req_str(dict, "name")?,
        }),
        "APP_MODULE" => Ok(CheckSubject::AppModule {
            name: req_str(dict, "name")?,
        }),
        "PROGRAM" => Ok(CheckSubject::Program),
        other => Err(PyValueError::new_err(format!(
            "unknown subject kind {other:?}"
        ))),
    }
}

/// Serialize a slice of `CheckProblem` to Python dicts.
pub fn check_problems_to_py<'py>(
    py: Python<'py>,
    problems: &[CheckProblem],
) -> PyResult<Bound<'py, PyList>> {
    let list = PyList::empty(py);
    for p in problems {
        let d = PyDict::new(py);
        d.set_item("code", p.code.wire_value())?;
        let sev = match p.severity {
            CheckSeverity::Problem => "PROBLEM",
            CheckSeverity::Finding => "FINDING",
        };
        d.set_item("severity", sev)?;
        d.set_item("subject", p.subject.as_str())?;
        d.set_item("detail", p.detail.as_str())?;
        list.append(d)?;
    }
    Ok(list)
}

fn parse_retry_code_decl(dict: &Bound<'_, PyDict>) -> PyResult<RetryCodeDeclaration> {
    let kind = req_str(dict, "kind")?;
    let code = req_str(dict, "code")?;
    match kind.as_str() {
        "BUILT_IN" => {
            let built_in = BuiltInCode::ALL
                .iter()
                .copied()
                .find(|c| c.as_str() == code)
                .ok_or_else(|| PyValueError::new_err(format!("unknown BuiltInCode {code:?}")))?;
            Ok(RetryCodeDeclaration::BuiltIn(built_in))
        }
        "DECLARED" => Ok(RetryCodeDeclaration::Declared(code)),
        other => Err(PyValueError::new_err(format!(
            "unknown retry code kind {other:?}"
        ))),
    }
}

fn parse_retention_classes(list: &Bound<'_, PyList>) -> PyResult<Vec<RetentionClassDeclaration>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("retention_class must be dict"))?;
        let family = match req_str(d, "family")?.as_str() {
            "TASK" => RetentionFamily::Task,
            "WORKFLOW" => RetentionFamily::Workflow,
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown retention family {other:?}"
                )))
            }
        };
        let kind = parse_retention_kind(d)?;
        out.push(RetentionClassDeclaration { family, kind });
    }
    Ok(out)
}

fn parse_retention_kind(dict: &Bound<'_, PyDict>) -> PyResult<RetentionKind> {
    match req_str(dict, "kind")?.as_str() {
        "FOREVER" => Ok(RetentionKind::Forever),
        "PERIOD" => Ok(RetentionKind::Period {
            days: req_i16(dict, "days")?,
        }),
        other => Err(PyValueError::new_err(format!(
            "unknown retention kind {other:?}"
        ))),
    }
}

fn parse_run_limits(list: &Bound<'_, PyList>) -> PyResult<Vec<RunLimitDeclaration>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("run_limit must be dict"))?;
        let when_full = match req_str(d, "when_full")?.as_str() {
            "WAIT" => RunLimitWhenFull::Wait,
            "REFUSE" => RunLimitWhenFull::Refuse,
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown when_full {other:?}"
                )))
            }
        };
        let scope = parse_run_limit_scope(&req_str(d, "scope")?)?;
        out.push(RunLimitDeclaration {
            name: req_str(d, "name")?,
            initial_max_open: req_i32(d, "initial_max_open")?,
            place_reuse_after: opt_u64(d, "place_reuse_after_us")?.map(micros_duration),
            when_full,
            key_field: opt_str(d, "key_field")?,
            scope,
        });
    }
    Ok(out)
}

fn parse_run_limit_scope(text: &str) -> PyResult<RunLimitScope> {
    match text {
        "WHOLE_LIMIT" => Ok(RunLimitScope::WholeLimit),
        "INPUT_FIELD" => Ok(RunLimitScope::InputField),
        "CREATING_RUN" => Ok(RunLimitScope::CreatingRun),
        other => Err(PyValueError::new_err(format!(
            "unknown run_limit_scope {other:?}"
        ))),
    }
}

fn parse_run_limit_binding(dict: Option<&Bound<'_, PyDict>>) -> PyResult<Option<RunLimitBinding>> {
    let Some(d) = dict else {
        return Ok(None);
    };
    Ok(Some(RunLimitBinding {
        limit_name: req_str(d, "limit_name")?,
        scope: parse_run_limit_scope(&req_str(d, "scope")?)?,
    }))
}

fn parse_execution_mode(text: &str) -> PyResult<ExecutionMode> {
    match text {
        "ISOLATED" => Ok(ExecutionMode::Isolated),
        "SHARED_ASYNC" => Ok(ExecutionMode::SharedAsync),
        "SHARED_THREAD" => Ok(ExecutionMode::SharedThread),
        other => Err(PyValueError::new_err(format!(
            "unknown execution_mode {other:?}"
        ))),
    }
}

fn parse_tasks(list: &Bound<'_, PyList>) -> PyResult<Vec<TaskDeclaration>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("task declaration must be dict"))?;
        out.push(parse_single_task(d)?);
    }
    Ok(out)
}

fn parse_single_task(d: &Bound<'_, PyDict>) -> PyResult<TaskDeclaration> {
    let name = req_str(d, "name")?;
    let published_value_names = extract_str_list(&req_list(d, "published_value_names")?)?;
    let retry = parse_declared_retry(opt_dict(d, "retry")?.as_ref())?;
    // Static check (`TaskCheckDeclaration`) validates declared vs built-in retry codes
    // against `catalog::BuiltInCode` (including all process-loss codes). Use `AnyCustomCode`
    // here so process-loss codes alongside declared errors serialize into stored task options.
    let _declared_codes = opt_list(d, "declared_error_codes")?;
    let retry_codes = RetryCodeScope::AnyCustomCode;
    match req_str(d, "kind")?.as_str() {
        "QUEUED" => {
            let queue_name = req_str(d, "queue_name")?;
            let execution_mode = parse_execution_mode(&req_str(d, "execution_mode")?)?;
            let run_limit = parse_run_limit_binding(opt_dict(d, "run_limit")?.as_ref())?;
            let timeout_micros = match opt_u64(d, "timeout_micros")? {
                Some(micros) => DeclaredMicroseconds::Set(micros),
                None => DeclaredMicroseconds::NotSet,
            };
            let cancel_grace_micros = match opt_u64(d, "cancel_grace_micros")? {
                Some(micros) => DeclaredMicroseconds::Set(micros),
                None => DeclaredMicroseconds::NotSet,
            };
            let options = build_queued_options(DeclaredTaskOptions {
                task_name: name.clone(),
                queue: queue_name.clone(),
                execution: execution_mode,
                timeout_micros,
                cancel_grace_micros,
                retry,
                retry_codes,
            })?;
            Ok(TaskDeclaration {
                name,
                placement: TaskPlacement::Queued {
                    queue_name,
                    execution_mode,
                    run_limit,
                },
                options,
                published_value_names,
            })
        }
        "DATABASE_STEP" => {
            let timeout_micros = req_u64(d, "timeout_micros")?;
            let options = build_db_step_options(DeclaredDatabaseStepOptions {
                task_name: name.clone(),
                timeout_micros,
                retry,
                retry_codes,
            })?;
            Ok(TaskDeclaration {
                name,
                placement: TaskPlacement::DatabaseStep,
                options,
                published_value_names,
            })
        }
        other => Err(PyValueError::new_err(format!(
            "unknown task kind {other:?}"
        ))),
    }
}

fn build_queued_options(declared: DeclaredTaskOptions) -> PyResult<TaskOptionsSpec> {
    match TaskOptionsSpec::of_declared(declared) {
        Ok(spec) => Ok(spec),
        Err(_) => Ok(TaskOptionsSpec::from_encoded(b"{}".to_vec())),
    }
}

fn build_db_step_options(declared: DeclaredDatabaseStepOptions) -> PyResult<TaskOptionsSpec> {
    match TaskOptionsSpec::of_declared_database_step(declared) {
        Ok(spec) => Ok(spec),
        Err(_) => Ok(TaskOptionsSpec::from_encoded(b"{}".to_vec())),
    }
}

fn parse_declared_retry(dict: Option<&Bound<'_, PyDict>>) -> PyResult<DeclaredRetry> {
    let Some(d) = dict else {
        return Ok(DeclaredRetry::NoRetry);
    };
    let retry_for = extract_str_list(&req_list(d, "retry_for")?)?;
    let jitter_percent = req_u8(d, "jitter_pct")?;
    let max_retries = req_u32(d, "max_retries")?;
    match req_str(d, "kind")?.as_str() {
        "FIXED" => {
            let list = req_list(d, "intervals_us")?;
            let mut intervals = Vec::with_capacity(list.len());
            for item in list.iter() {
                intervals.push(micros_duration(item.extract::<u64>()?));
            }
            Ok(DeclaredRetry::Fixed {
                intervals,
                max_retries,
                jitter_percent,
                retry_for,
            })
        }
        "EXPONENTIAL" => {
            let max_delay = match opt_u64(d, "max_delay_us")? {
                Some(us) => DeclaredMaxDelay::Duration(micros_duration(us)),
                None => DeclaredMaxDelay::NoCap,
            };
            Ok(DeclaredRetry::Exponential {
                base: micros_duration(req_u64(d, "base_us")?),
                max_retries,
                jitter_percent,
                max_delay,
                retry_for,
            })
        }
        other => Err(PyValueError::new_err(format!(
            "unknown retry kind {other:?}"
        ))),
    }
}

fn parse_workflows(list: &Bound<'_, PyList>) -> PyResult<Vec<WorkflowDeclaration>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("workflow declaration must be dict"))?;
        let form = match req_str(d, "form")?.as_str() {
            "GRAPH" => WorkflowForm::Graph,
            "DURABLE_FUNCTION" => WorkflowForm::DurableFunction,
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown workflow form {other:?}"
                )))
            }
        };
        let sig_list = req_list(d, "signals")?;
        let mut signals = Vec::with_capacity(sig_list.len());
        for s in sig_list.iter() {
            let sd = s
                .cast::<PyDict>()
                .map_err(|_| PyValueError::new_err("signal declaration must be dict"))?;
            signals.push(SignalDeclaration {
                name: req_str(sd, "name")?,
                buffer_limit: req_i32(sd, "buffer_limit")?,
            });
        }
        out.push(WorkflowDeclaration {
            name: req_str(d, "name")?,
            form,
            signals,
            published_value_names: extract_str_list(&req_list(d, "published_value_names")?)?,
        });
    }
    Ok(out)
}

fn parse_workflow_versions(list: &Bound<'_, PyList>) -> PyResult<Vec<WorkflowVersionDeclaration>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("workflow_version must be dict"))?;
        out.push(parse_single_workflow_version(d)?);
    }
    Ok(out)
}

fn parse_single_workflow_version(d: &Bound<'_, PyDict>) -> PyResult<WorkflowVersionDeclaration> {
    let run_deadline = match opt_u64(d, "run_deadline_us")? {
        Some(us) => WorkflowRunDeadline::AfterDue(micros_duration(us)),
        None => WorkflowRunDeadline::NoDeadline,
    };
    let body = match req_str(d, "form")?.as_str() {
        "GRAPH" => WorkflowVersionBody::Graph,
        "DURABLE_FUNCTION" => {
            let raw_limit = req_u32(d, "max_steps_per_segment")?;
            let segment_limit = SegmentStepLimit::new(raw_limit)
                .map_err(|err| PyValueError::new_err(err.to_string()))?;
            WorkflowVersionBody::DurableFunction {
                segment_limit,
                observed_definitions: parse_wait_targets(&req_list(d, "observed_definitions")?)?,
                sent_definitions: parse_wait_targets(&req_list(d, "sent_definitions")?)?,
            }
        }
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown workflow version form {other:?}"
            )))
        }
    };
    Ok(WorkflowVersionDeclaration {
        workflow_name: req_str(d, "workflow_name")?,
        version: req_i16(d, "version")?,
        wake_up_queue: req_str(d, "wake_up_queue")?,
        wake_up_priority: req_i16(d, "wake_up_priority")?,
        execution_mode: parse_execution_mode(&req_str(d, "execution_mode")?)?,
        run_limit: parse_run_limit_binding(opt_dict(d, "run_limit")?.as_ref())?,
        run_deadline,
        body,
        run_hooks: parse_hook_targets(&req_list(d, "run_hooks")?)?,
        step_definitions: parse_wait_targets(&req_list(d, "step_definitions")?)?,
        signals: extract_str_list(&req_list(d, "signals")?)?,
    })
}

fn parse_hook_targets(list: &Bound<'_, PyList>) -> PyResult<Vec<HookTargetSpec>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("hook target must be dict"))?;
        let target = match req_str(d, "kind")?.as_str() {
            "TASK" => {
                let deadline = match opt_u64(d, "deadline_us")? {
                    Some(us) => EndHookDeadline::AfterEnd(micros_duration(us)),
                    None => EndHookDeadline::NoDeadline,
                };
                HookTargetSpec::Task {
                    task_name: req_str(d, "task_name")?,
                    deadline,
                }
            }
            "WORKFLOW_VERSION" => HookTargetSpec::WorkflowVersion {
                workflow_name: req_str(d, "workflow_name")?,
                version: req_i16(d, "version")?,
            },
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown hook target kind {other:?}"
                )))
            }
        };
        out.push(target);
    }
    Ok(out)
}

fn parse_wait_targets(list: &Bound<'_, PyList>) -> PyResult<Vec<WaitTarget>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("wait target must be dict"))?;
        let target = match req_str(d, "kind")?.as_str() {
            "TASK" => WaitTarget::Task(req_str(d, "name")?),
            "WORKFLOW" => WaitTarget::Workflow(req_str(d, "name")?),
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown wait target kind {other:?}"
                )))
            }
        };
        out.push(target);
    }
    Ok(out)
}

fn parse_code_schedules(list: &Bound<'_, PyList>) -> PyResult<Vec<CodeScheduleDeclaration>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("code_schedule must be dict"))?;
        out.push(parse_single_code_schedule(d)?);
    }
    Ok(out)
}

fn parse_single_code_schedule(d: &Bound<'_, PyDict>) -> PyResult<CodeScheduleDeclaration> {
    let name = req_str(d, "name")?;
    let target_dict = req_dict(d, "target")?;
    let target = parse_schedule_target(&target_dict)?;
    let pattern_json = req_str(d, "pattern_json")?;
    let pattern = parse_schedule_pattern(&pattern_json).map_err(|err| {
        PyValueError::new_err(format!("invalid schedule pattern {pattern_json:?}: {err}"))
    })?;
    let time_zone = req_str(d, "time_zone")?;
    let catch_up = req_i32(d, "catch_up")?;
    let input = req_bytes(d, "input")?;
    Ok(CodeScheduleDeclaration {
        name,
        target,
        pattern,
        time_zone,
        catch_up,
        input,
    })
}

fn parse_schedule_target(d: &Bound<'_, PyDict>) -> PyResult<ScheduleTargetSpec> {
    let retention = parse_retention_kind(&req_dict(d, "retention")?)?;
    match req_str(d, "kind")?.as_str() {
        "TASK" => Ok(ScheduleTargetSpec::Task {
            task_name: req_str(d, "task_name")?,
            priority: opt_i16(d, "priority")?,
            deadline_after: opt_u64(d, "deadline_after_us")?.map(micros_duration),
            retention,
        }),
        "WORKFLOW" => Ok(ScheduleTargetSpec::Workflow {
            workflow_name: req_str(d, "workflow_name")?,
            version: req_i16(d, "version")?,
            retention,
        }),
        other => Err(PyValueError::new_err(format!(
            "unknown schedule target kind {other:?}"
        ))),
    }
}

fn parse_cluster_settings(d: &Bound<'_, PyDict>) -> PyResult<ClusterSettingsDeclaration> {
    let cluster_cap = match opt_dict(d, "cluster_cap")? {
        None => None,
        Some(cap) => Some(ClusterCapDeclaration {
            limit: req_i32(&cap, "limit")?,
            stripes: opt_i16(&cap, "stripes")?,
        }),
    };
    Ok(ClusterSettingsDeclaration {
        stored_value_limit: req_i64(d, "stored_value_limit")?,
        cluster_cap,
        worker_snapshot_days: req_i16(d, "worker_snapshot_days")?,
        incident_record_days: req_i16(d, "incident_record_days")?,
        request_record_days: req_i16(d, "request_record_days")?,
        batches_at_once: req_i32(d, "batches_at_once")?,
        lock_entries_for_other_apps: req_u32(d, "lock_entries_for_other_apps")?,
    })
}

fn extract_str_list(list: &Bound<'_, PyList>) -> PyResult<Vec<String>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        out.push(item.extract::<String>()?);
    }
    Ok(out)
}

fn opt_list<'py>(dict: &Bound<'py, PyDict>, key: &str) -> PyResult<Option<Bound<'py, PyList>>> {
    match dict.get_item(key)? {
        None => Ok(None),
        Some(v) if v.is_none() => Ok(None),
        Some(v) => v
            .cast_into::<PyList>()
            .map(Some)
            .map_err(|_| PyValueError::new_err(format!("key {key:?} must be a list or None"))),
    }
}

fn req_bytes(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<Vec<u8>> {
    let item = req_item(dict, key)?;
    let bytes = item
        .cast::<PyBytes>()
        .map_err(|_| PyValueError::new_err(format!("key {key:?} must be bytes")))?;
    Ok(bytes.as_bytes().to_vec())
}

fn req_u8(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<u8> {
    req_item(dict, key)?.extract()
}

fn req_i16(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<i16> {
    req_item(dict, key)?.extract()
}

fn opt_i16(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<Option<i16>> {
    match dict.get_item(key)? {
        None => Ok(None),
        Some(v) if v.is_none() => Ok(None),
        Some(v) => v.extract().map(Some),
    }
}

fn req_i32(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<i32> {
    req_item(dict, key)?.extract()
}

fn opt_i32(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<Option<i32>> {
    match dict.get_item(key)? {
        None => Ok(None),
        Some(v) if v.is_none() => Ok(None),
        Some(v) => v.extract().map(Some),
    }
}

fn req_i64(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<i64> {
    req_item(dict, key)?.extract()
}

/// Silence unused import warning for `Duration` if refactored.
const _: fn() -> Duration = || Duration::from_secs(0);
