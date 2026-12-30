//! Parse the Python definition dicts into the declared definitions that the
//! check of `perennial_core` reads ([`DeclaredDefinitions`]), and the other
//! inputs of the check (blueprints, body scans, host problems).
//!
//! This parse checks no bound. Every declaration number is read wide
//! ([`DeclaredNumber`]) and every task option as given, so the check of the
//! core is the one owner of each bound: it refuses a number outside the bound
//! of its field (`VALUE_OUT_OF_BOUND`), and a duration at or below zero or
//! with a fraction of its unit (`DURATION_NOT_ABOVE_ZERO`,
//! `DURATION_NOT_WHOLE_MICROSECONDS`, `DURATION_NOT_WHOLE_DAYS`). Only a
//! duration may be a `float` (a length that is not a whole number of its
//! unit). A dict that is not shaped as the wire form (a missing key, a number
//! that is not an `int`, or not an `int` or a `float` for a duration, an
//! unknown kind) is a defect of the package: `ValueError`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core::catalog::{BuiltInCode, CodeEnum};
use std::collections::BTreeMap;

use perennial_core::check::{
    BodyKind, BuilderAnswer, BuiltBlueprint, CheckProblem, CheckProblemCode, CheckSeverity,
    CheckSubject, ClientCheckCode, ClientCheckCodeRefused, ClientCheckProblem, DeclaredBackoff,
    DeclaredCancelGrace, DeclaredClusterCap, DeclaredClusterSettings, DeclaredCodeSchedule,
    DeclaredCodeSchedules, DeclaredDefinitions, DeclaredErrorCode, DeclaredHookDeadline,
    DeclaredHookTarget, DeclaredMaxDelayMicros, DeclaredNumber, DeclaredOnStopRequest,
    DeclaredOutputLimit, DeclaredPlaceReuse, DeclaredPublishedValue, DeclaredQueue,
    DeclaredQueueCap, DeclaredRetention, DeclaredRetentionClass, DeclaredRunDeadline,
    DeclaredRunLimit, DeclaredScheduleSet, DeclaredScheduleTarget, DeclaredSign, DeclaredSignal,
    DeclaredStoredValueLimit, DeclaredStripes, DeclaredTargetRetention, DeclaredTask,
    DeclaredTaskPlacement, DeclaredTaskRetry, DeclaredVersionBody, DeclaredWorkflow,
    DeclaredWorkflowVersion, DefinitionDefaults, DurableBodyScan, NoSourceCause, ProblemLocation,
    RecordLiteralField, RecordMemberShape, RecordUnionDeclaration, RetryCodeDeclaration,
    ScannedCall,
};
use perennial_core::definitions::{
    ExecutionMode, PlaceReuseStart, RetentionFamily, RunLimitBinding, RunLimitScope,
    RunLimitWhenFull, SuspectedTasks, WaitTarget, WorkflowForm,
};
use perennial_core::host::MatchKeyRule;
use perennial_core::refusal::{
    CoreComponent, DefectCause, DefectSubject, PerennialDefect, WirePath,
};
use pyo3::exceptions::{PyOverflowError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyFloat, PyInt, PyList};

use crate::defect::defect_py_err;
use crate::parse_config::{
    opt_dict, opt_str, parse_optional_site, parse_site_value, parse_sites_aligned, req_dict,
    req_item, req_list, req_str, req_u32,
};

/// The declared definitions of the Python dict `dict`, the form that
/// `compile_app_definitions` builds.
///
/// Errors: `ValueError` for a dict that is not shaped as the wire form.
pub fn parse_declared_definitions(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredDefinitions> {
    let error_code_texts = extract_str_list(&req_list(dict, "error_codes")?)?;
    let error_code_sites = parse_sites_aligned(dict, "error_code_sites", error_code_texts.len())?;
    let error_codes = error_code_texts
        .into_iter()
        .zip(error_code_sites)
        .map(|(code, site)| DeclaredErrorCode { code, site })
        .collect();
    Ok(DeclaredDefinitions {
        queues: each_dict(&req_list(dict, "queues")?, "queue", parse_queue)?,
        retention_classes: each_dict(
            &req_list(dict, "retention_classes")?,
            "retention class",
            parse_retention_class,
        )?,
        default_retention: opt_dict(dict, "default_retention")?
            .as_ref()
            .map(parse_retention)
            .transpose()?,
        error_codes,
        run_limits: each_dict(&req_list(dict, "run_limits")?, "run limit", parse_run_limit)?,
        tasks: each_dict(&req_list(dict, "tasks")?, "task", parse_task)?,
        workflows: each_dict(&req_list(dict, "workflows")?, "workflow", parse_workflow)?,
        workflow_versions: each_dict(
            &req_list(dict, "workflow_versions")?,
            "workflow version",
            parse_workflow_version,
        )?,
        code_schedules: parse_code_schedules(opt_dict(dict, "schedule_set")?.as_ref())?,
        cluster_settings: parse_cluster_settings(&req_dict(dict, "cluster_settings")?)?,
        site: parse_optional_site(dict, "site")?,
    })
}

/// The declaration number of the key `key` of `dict`.
///
/// Errors: `ValueError` when the key is missing or its value is not an `int`;
/// see [`declared_number`].
pub(crate) fn req_number(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<DeclaredNumber> {
    declared_number(&req_item(dict, key)?, key)
}

/// The declaration number of the key `key` of `dict`; none when the key is
/// missing or `None`.
///
/// Errors: see [`declared_number`].
fn opt_number(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<Option<DeclaredNumber>> {
    match dict.get_item(key)? {
        None => Ok(None),
        Some(value) if value.is_none() => Ok(None),
        Some(value) => declared_number(&value, key).map(Some),
    }
}

/// The declared duration of the key `key` of `dict`.
///
/// Errors: `ValueError` when the key is missing; see [`declared_duration`].
fn req_duration(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<DeclaredNumber> {
    declared_duration(&req_item(dict, key)?, key)
}

/// The declared duration of the key `key` of `dict`; none when the key is
/// missing or `None`.
///
/// Errors: see [`declared_duration`].
fn opt_duration(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<Option<DeclaredNumber>> {
    match dict.get_item(key)? {
        None => Ok(None),
        Some(value) if value.is_none() => Ok(None),
        Some(value) => declared_duration(&value, key).map(Some),
    }
}

/// The Python number `value` of the duration key `key` (a length in the unit
/// that the key names) as a declaration number: an `int` as
/// [`declared_number`] reads it; a `float` that is whole as the `int` of the
/// same value; any other `float` (a fraction of the unit, or not finite) as
/// [`DeclaredNumber::NotWhole`] with the text that Python writes for it
/// (`repr` of the plain `float`: `1.5`, `1e-05`, `inf`, `nan`), which Rust's
/// `f64::from_str` reads. The check of the core gives the code of the cause.
///
/// Errors: `ValueError` naming `key` when `value` is neither an `int` nor a
/// `float` (a defect of the package).
fn declared_duration(value: &Bound<'_, PyAny>, key: &str) -> PyResult<DeclaredNumber> {
    match (value.cast::<PyFloat>(), value.is_instance_of::<PyInt>()) {
        (Ok(float), _) => float_duration(float, key),
        (Err(_), true) => declared_number(value, key),
        (Err(_), false) => Err(PyValueError::new_err(format!(
            "key {key:?} must be an int or a float"
        ))),
    }
}

/// The `float` `float` of the duration key `key` as a declaration number:
/// see [`declared_duration`].
///
/// Errors: a raise of the interpreter (out of memory) is passed on.
fn float_duration(float: &Bound<'_, PyFloat>, key: &str) -> PyResult<DeclaredNumber> {
    let py = float.py();
    let length = float.value();
    match length.is_finite() && length.fract() == 0.0 {
        true => declared_number(&py.get_type::<PyInt>().call1((length,))?, key),
        false => Ok(DeclaredNumber::NotWhole {
            text: PyFloat::new(py, length).repr()?.to_str()?.to_owned(),
        }),
    }
}

/// Each item of `list` as a declared duration.
fn duration_list(list: &Bound<'_, PyList>, key: &str) -> PyResult<Vec<DeclaredNumber>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        out.push(declared_duration(&item, key)?);
    }
    Ok(out)
}

/// The Python `int` `value` of the key `key` as a declaration number:
/// [`DeclaredNumber::Whole`] inside the signed 64-bit range, and
/// [`DeclaredNumber::WholeOutside64Bits`] with its text outside it (see
/// [`outside_64_bits_text`]). A `bool` is an `int` of Python and reads as 0
/// or 1.
///
/// Errors: `ValueError` naming `key` when `value` is not an `int` (the
/// compiled definitions hold ints; another value is a defect of the package).
pub(crate) fn declared_number(value: &Bound<'_, PyAny>, key: &str) -> PyResult<DeclaredNumber> {
    let int = value
        .cast::<PyInt>()
        .map_err(|_| PyValueError::new_err(format!("key {key:?} must be an int")))?;
    match int.extract::<i64>() {
        Ok(whole) => Ok(DeclaredNumber::Whole(whole)),
        Err(error) if error.is_instance_of::<PyOverflowError>(value.py()) => {
            let (sign, text) = outside_64_bits_text(int)?;
            Ok(DeclaredNumber::WholeOutside64Bits { sign, text })
        }
        Err(error) => Err(error),
    }
}

/// The text of an `int` outside the signed 64-bit range: its decimal digits
/// (of the plain `int` of its value: a subclass may write itself otherwise),
/// or `an int of <n> bits` (`a negative int of <n> bits`) when the
/// interpreter refuses to write that many digits
/// (`sys.get_int_max_str_digits`, 4,300 by default; the only `ValueError` of
/// `int.__str__`). Every bound of the check is inside 64 bits, so the check
/// refuses the number either way; the text only names it.
///
/// Errors: none for an `int`; a raise of the interpreter (out of memory) is
/// passed on.
fn outside_64_bits_text(int: &Bound<'_, PyInt>) -> PyResult<(DeclaredSign, String)> {
    let py = int.py();
    let plain = py.get_type::<PyInt>().call1((int,))?;
    let sign = match plain.lt(0)? {
        true => DeclaredSign::Negative,
        false => DeclaredSign::Positive,
    };
    let text = match plain.str() {
        Ok(digits) => digits.to_str()?.to_owned(),
        Err(error) if error.is_instance_of::<PyValueError>(py) => {
            let bits: u64 = plain.call_method0("bit_length")?.extract()?;
            match sign {
                DeclaredSign::Negative => format!("a negative int of {bits} bits"),
                DeclaredSign::Positive => format!("an int of {bits} bits"),
            }
        }
        Err(error) => return Err(error),
    };
    Ok((sign, text))
}

/// Each item of `list` parsed by `parse`; every item is a dict.
///
/// Errors: `ValueError` naming `what` for an item that is not a dict; the
/// errors of `parse`.
fn each_dict<'py, T>(
    list: &Bound<'py, PyList>,
    what: &str,
    parse: impl Fn(&Bound<'py, PyDict>) -> PyResult<T>,
) -> PyResult<Vec<T>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        let dict = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err(format!("a {what} entry must be a dict")))?;
        out.push(parse(dict)?);
    }
    Ok(out)
}

fn parse_queue(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredQueue> {
    let cap = match opt_dict(dict, "cap")? {
        None => DeclaredQueueCap::Unlimited,
        Some(cap) => DeclaredQueueCap::AtMost {
            limit: req_number(&cap, "limit")?,
            stripes: parse_stripes(&cap)?,
        },
    };
    Ok(DeclaredQueue {
        name: req_str(dict, "name")?,
        priority: req_number(dict, "priority")?,
        cap,
        site: parse_optional_site(dict, "site")?,
    })
}

/// The stripes of a cap dict: the default when `stripes` is `None`.
fn parse_stripes(cap: &Bound<'_, PyDict>) -> PyResult<DeclaredStripes> {
    Ok(match opt_number(cap, "stripes")? {
        None => DeclaredStripes::Default,
        Some(count) => DeclaredStripes::Count(count),
    })
}

/// The record unions of the declared types, as the compile of the package
/// read them ([`RecordUnionDeclaration`]).
///
/// Errors: `ValueError` for an entry that is not shaped as the wire form.
pub fn parse_record_unions(list: &Bound<'_, PyList>) -> PyResult<Vec<RecordUnionDeclaration>> {
    each_dict(list, "record union", |d| {
        Ok(RecordUnionDeclaration {
            subject: req_str(d, "subject")?,
            location: req_str(d, "location")?,
            members: each_dict(
                &req_list(d, "members")?,
                "record union member",
                parse_record_member,
            )?,
            site: parse_optional_site(d, "site")?,
        })
    })
}

/// One record member of a record union: its accepted, required and literal
/// fields.
fn parse_record_member(dict: &Bound<'_, PyDict>) -> PyResult<RecordMemberShape> {
    Ok(RecordMemberShape {
        name: req_str(dict, "name")?,
        fields: extract_str_list(&req_list(dict, "fields")?)?,
        required: extract_str_list(&req_list(dict, "required")?)?,
        literals: each_dict(
            &req_list(dict, "literals")?,
            "record union literal",
            |literal| {
                Ok(RecordLiteralField {
                    name: req_str(literal, "name")?,
                    values: extract_str_list(&req_list(literal, "values")?)?,
                })
            },
        )?,
    })
}

/// Parse `DurableBodyScan` list.
pub fn parse_body_scans(list: &Bound<'_, PyList>) -> PyResult<Vec<DurableBodyScan>> {
    each_dict(list, "body scan", |d| {
        let body_kind = match req_str(d, "body_kind")?.as_str() {
            "ASYNC" => BodyKind::Async,
            "BLOCKING" => BodyKind::Blocking,
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown body_kind {other:?}"
                )))
            }
        };
        let inline_tasks = extract_str_list(&req_list(d, "inline_step_tasks")?)?
            .into_iter()
            .map(WaitTarget::Task)
            .collect();
        Ok(DurableBodyScan {
            workflow_name: req_str(d, "workflow_name")?,
            version: req_number(d, "version")?,
            body_kind,
            step_calls: parse_scanned_calls(d, "step_calls", "step_call_sites")?,
            observed_calls: parse_scanned_calls(d, "observed_calls", "observed_call_sites")?,
            sent_calls: parse_scanned_calls(d, "sent_calls", "sent_call_sites")?,
            inline_step_tasks: calls_at_sites(d, inline_tasks, "inline_step_sites")?,
        })
    })
}

/// The calls of the list `key` of a body scan, each with its site from the
/// aligned list `sites_key`.
fn parse_scanned_calls(
    dict: &Bound<'_, PyDict>,
    key: &str,
    sites_key: &str,
) -> PyResult<Vec<ScannedCall>> {
    calls_at_sites(dict, parse_wait_targets(&req_list(dict, key)?)?, sites_key)
}

/// Each target with its site from the aligned list `sites_key` of `dict`.
fn calls_at_sites(
    dict: &Bound<'_, PyDict>,
    targets: Vec<WaitTarget>,
    sites_key: &str,
) -> PyResult<Vec<ScannedCall>> {
    let sites = parse_sites_aligned(dict, sites_key, targets.len())?;
    Ok(targets
        .into_iter()
        .zip(sites)
        .map(|(target, site)| ScannedCall::new(target, site))
        .collect())
}

/// The answers of the graph builders to their check inputs. The core reads the
/// `blueprint_json` of each one ([`BuilderAnswer::of_data`]).
pub fn parse_blueprints(list: &Bound<'_, PyList>) -> PyResult<Vec<BuiltBlueprint>> {
    each_dict(list, "blueprint", |d| {
        let workflow_name = req_str(d, "workflow_name")?;
        let version = req_number(d, "version")?;
        let check_input = req_bytes(d, "check_input")?;
        let blueprint_json = req_str(d, "blueprint_json")?;
        let answer = BuilderAnswer::of_data(&blueprint_json).map_err(|err| {
            PyValueError::new_err(format!(
                "invalid GraphBlueprintData for {workflow_name} v{version}: {err}"
            ))
        })?;
        let mut node_sites = BTreeMap::new();
        if let Some(sites) = opt_dict(d, "node_sites")? {
            for (key, value) in sites.iter() {
                let step_seq: i32 = key
                    .extract()
                    .map_err(|_| PyValueError::new_err("a node site key must be an int"))?;
                let _ = node_sites.insert(step_seq, parse_site_value(&value)?);
            }
        }
        Ok(BuiltBlueprint {
            workflow_name,
            version,
            check_input,
            answer,
            node_sites,
        })
    })
}

/// The `PerennialDefect` of a host problem whose code is not a client check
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
        &PerennialDefect {
            subject: DefectSubject::Component(CoreComponent::ClientHandle),
            cause: DefectCause::CallShapeRefused {
                path: WirePath::new(&format!("host_problems[{index}].code: {refused}")),
            },
        },
    )
}

/// Parse the host-produced `ClientCheckProblem` list.
///
/// Errors: a `PerennialDefect` for a code that is not a client check code; a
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
        let site = parse_optional_site(d, "site")?;
        out.push(ClientCheckProblem::located(
            code,
            subject,
            &detail,
            site.location(),
        ));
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
            version: req_number(dict, "version")?,
        }),
        "CHECK_INPUT" => Ok(CheckSubject::CheckInput {
            name: req_str(dict, "name")?,
            version: req_number(dict, "version")?,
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

/// Parses a list of rendered Python check problem dicts (`code`, `severity`,
/// `subject`, `detail`) back into core `CheckProblem` values.
pub fn parse_check_problems(list: &Bound<'_, PyList>) -> PyResult<Vec<CheckProblem>> {
    each_dict(list, "check problem", |d| {
        let code_text = req_str(d, "code")?;
        let code = CheckProblemCode::VARIANTS
            .iter()
            .copied()
            .find(|c| c.wire_value() == code_text)
            .ok_or_else(|| {
                PyValueError::new_err(format!("unknown check problem code {code_text:?}"))
            })?;
        let severity = match req_str(d, "severity")?.as_str() {
            "PROBLEM" => CheckSeverity::Problem,
            "FINDING" => CheckSeverity::Finding,
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown check severity {other:?}"
                )))
            }
        };
        let location = match d.get_item("location")? {
            None => ProblemLocation::NoSource(NoSourceCause::NotCaptured),
            Some(value) if value.is_none() => ProblemLocation::NoSource(NoSourceCause::NotCaptured),
            Some(value) => {
                let loc = value.cast::<PyDict>().map_err(|_| {
                    PyValueError::new_err("a check problem location must be a dict or None")
                })?;
                match opt_str(loc, "cause")?.as_deref() {
                    Some(text) => {
                        let cause = NoSourceCause::ALL
                            .iter()
                            .copied()
                            .find(|cause| cause.as_text() == text)
                            .ok_or_else(|| {
                                PyValueError::new_err(format!("unknown no-source cause {text:?}"))
                            })?;
                        ProblemLocation::NoSource(cause)
                    }
                    None => {
                        let file = req_str(loc, "file")?;
                        let line = req_u32(loc, "line")?;
                        let column = req_u32(loc, "column")?;
                        let source =
                            perennial_core::check::SourceLocation::new(&file, line, column)
                                .map_err(|err| {
                                    PyValueError::new_err(format!("invalid source location: {err}"))
                                })?;
                        ProblemLocation::AtSource(source)
                    }
                }
            }
        };
        Ok(CheckProblem::new(
            code,
            severity,
            &req_str(d, "subject")?,
            &req_str(d, "detail")?,
            location,
        ))
    })
}

/// Parses a list of rendered Python default entries (`subject`, `used: [{option, value}]`).
pub fn parse_rendered_defaults(
    list: &Bound<'_, PyList>,
) -> PyResult<Vec<(String, String, String)>> {
    let mut out = Vec::new();
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("a default entry must be a dict"))?;
        let subject = req_str(d, "subject")?;
        for used_item in req_list(d, "used")?.iter() {
            let used = used_item
                .cast::<PyDict>()
                .map_err(|_| PyValueError::new_err("a used default entry must be a dict"))?;
            out.push((
                subject.clone(),
                req_str(used, "option")?,
                req_str(used, "value")?,
            ));
        }
    }
    Ok(out)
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
        let location = PyDict::new(py);
        match &p.location {
            ProblemLocation::AtSource(source) => {
                location.set_item("file", source.file())?;
                location.set_item("line", source.line())?;
                location.set_item("column", source.column())?;
            }
            ProblemLocation::NoSource(cause) => {
                location.set_item("cause", cause.as_text())?;
            }
        }
        d.set_item("location", location)?;
        list.append(d)?;
    }
    Ok(list)
}

/// The defaults that each definition uses, as Python dicts: `subject` (the
/// text of the definition) and `used`, a list of `option` (the wire text of
/// the option) and `value` (the text that `check` prints).
pub fn check_defaults_to_py<'py>(
    py: Python<'py>,
    defaults: &[DefinitionDefaults],
) -> PyResult<Bound<'py, PyList>> {
    let list = PyList::empty(py);
    for definition in defaults {
        let used = PyList::empty(py);
        for default in &definition.used {
            let entry = PyDict::new(py);
            entry.set_item("option", default.option().as_text())?;
            entry.set_item("value", default.value_text())?;
            used.append(entry)?;
        }
        let item = PyDict::new(py);
        item.set_item("subject", definition.subject.rendered())?;
        item.set_item("used", used)?;
        list.append(item)?;
    }
    Ok(list)
}

/// The stored step-options text that the core writes from a declared retry
/// policy and timeout, or none for no retry. Pure.
pub(crate) fn stored_step_options(
    retry: Option<&Bound<'_, PyDict>>,
    timeout_micros: Option<i64>,
) -> PyResult<Option<String>> {
    let declared = parse_retry(retry)?;
    let timeout = timeout_micros.map(DeclaredNumber::Whole);
    Ok(perennial_core::check::stored_step_options_text(
        &declared,
        timeout.as_ref(),
    ))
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

fn parse_retention_class(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredRetentionClass> {
    let family = match req_str(dict, "family")?.as_str() {
        "TASK" => RetentionFamily::Task,
        "WORKFLOW" => RetentionFamily::Workflow,
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown retention family {other:?}"
            )))
        }
    };
    Ok(DeclaredRetentionClass {
        family,
        retention: parse_retention(dict)?,
        site: parse_optional_site(dict, "site")?,
    })
}

fn parse_retention(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredRetention> {
    match req_str(dict, "kind")?.as_str() {
        "FOREVER" => Ok(DeclaredRetention::Forever),
        "PERIOD" => Ok(DeclaredRetention::Days(req_duration(dict, "days")?)),
        other => Err(PyValueError::new_err(format!(
            "unknown retention kind {other:?}"
        ))),
    }
}

fn parse_run_limit(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredRunLimit> {
    let when_full = match req_str(dict, "when_full")?.as_str() {
        "WAIT" => RunLimitWhenFull::Wait,
        "REFUSE" => RunLimitWhenFull::Refuse,
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown when_full {other:?}"
            )))
        }
    };
    Ok(DeclaredRunLimit {
        name: req_str(dict, "name")?,
        initial_max_open: req_number(dict, "initial_max_open")?,
        place_reuse: parse_place_reuse(dict)?,
        when_full,
        key_field: opt_str(dict, "key_field")?,
        scope: parse_run_limit_scope(&req_str(dict, "scope")?)?,
        site: parse_optional_site(dict, "site")?,
    })
}

fn parse_place_reuse(dict: &Bound<'_, PyDict>) -> PyResult<Option<DeclaredPlaceReuse>> {
    let Some(delay_micros) = opt_duration(dict, "place_reuse_delay_us")? else {
        return Ok(None);
    };
    let counts_from = match req_str(dict, "place_reuse_from")?.as_str() {
        "TAKE" => PlaceReuseStart::Take,
        "HOLDER_END" => PlaceReuseStart::HolderEnd,
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown place_reuse_from {other:?}"
            )))
        }
    };
    Ok(Some(DeclaredPlaceReuse {
        delay_micros,
        counts_from,
    }))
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

fn parse_on_stop_request(text: Option<&str>) -> PyResult<DeclaredOnStopRequest> {
    match text {
        None | Some("NOT_SET") => Ok(DeclaredOnStopRequest::NotSet),
        Some("KILL_AFTER_GRACE") => Ok(DeclaredOnStopRequest::KillAfterGrace),
        Some("LEAVE_TO_BODY") => Ok(DeclaredOnStopRequest::LeaveToBody),
        Some(other) => Err(PyValueError::new_err(format!(
            "unknown on_stop_request {other:?}"
        ))),
    }
}

/// The output limit that the client declares: `None` when the task names none.
fn parse_output_limit(dict: Option<&Bound<'_, PyDict>>) -> PyResult<DeclaredOutputLimit> {
    let Some(dict) = dict else {
        return Ok(DeclaredOutputLimit::NotSet);
    };
    match req_str(dict, "kind")?.as_str() {
        "UNLIMITED" => Ok(DeclaredOutputLimit::Unlimited),
        "AT_MOST" => Ok(DeclaredOutputLimit::AtMost(req_number(dict, "bytes")?)),
        other => Err(PyValueError::new_err(format!(
            "unknown output limit kind {other:?}"
        ))),
    }
}

/// One task as the client declares it: its options as given, its retry
/// codes typed and its declared error codes.
fn parse_task(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredTask> {
    let placement = match req_str(dict, "kind")?.as_str() {
        "QUEUED" => DeclaredTaskPlacement::Queued {
            queue_name: opt_str(dict, "queue_name")?,
            execution_mode: parse_execution_mode(&req_str(dict, "execution_mode")?)?,
            run_limit: parse_run_limit_binding(opt_dict(dict, "run_limit")?.as_ref())?,
            cancel_grace: match opt_duration(dict, "cancel_grace_micros")? {
                None => DeclaredCancelGrace::NotSet,
                Some(micros) => DeclaredCancelGrace::Microseconds(micros),
            },
            on_stop_request: parse_on_stop_request(opt_str(dict, "on_stop_request")?.as_deref())?,
            output_limit: parse_output_limit(opt_dict(dict, "output_limit")?.as_ref())?,
            retention: opt_dict(dict, "retention")?
                .as_ref()
                .map(parse_retention)
                .transpose()?,
        },
        "DATABASE_STEP" => DeclaredTaskPlacement::DatabaseStep,
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown task kind {other:?}"
            )))
        }
    };
    let error_code_texts = extract_str_list(&req_list(dict, "declared_error_codes")?)?;
    let error_code_sites =
        parse_sites_aligned(dict, "declared_error_code_sites", error_code_texts.len())?;
    let published_names = extract_str_list(&req_list(dict, "published_value_names")?)?;
    let published_sites =
        parse_sites_aligned(dict, "published_value_sites", published_names.len())?;
    Ok(DeclaredTask {
        name: req_str(dict, "name")?,
        placement,
        timeout_micros: req_duration(dict, "timeout_micros")?,
        retry: parse_retry(opt_dict(dict, "retry")?.as_ref())?,
        declared_error_codes: error_code_texts
            .into_iter()
            .zip(error_code_sites)
            .map(|(code, site)| DeclaredErrorCode { code, site })
            .collect(),
        published_values: published_names
            .into_iter()
            .zip(published_sites)
            .map(|(name, site)| DeclaredPublishedValue { name, site })
            .collect(),
        site: parse_optional_site(dict, "site")?,
    })
}

/// The retry policy of a task: `NotSet` when `None`, `NoRetry` when `kind == "NONE"`.
pub(crate) fn parse_retry(dict: Option<&Bound<'_, PyDict>>) -> PyResult<DeclaredTaskRetry> {
    let Some(d) = dict else {
        return Ok(DeclaredTaskRetry::NotSet);
    };
    if opt_str(d, "kind")?.as_deref() == Some("NONE") {
        return Ok(DeclaredTaskRetry::NoRetry);
    }
    Ok(DeclaredTaskRetry::RetryOn {
        codes: each_dict(&req_list(d, "codes")?, "retry code", parse_retry_code_decl)?,
        max_attempts: req_number(d, "max_attempts")?,
        jitter_percent: req_number(d, "jitter_percent")?,
        backoff: parse_backoff(&req_dict(d, "backoff")?)?,
    })
}

fn parse_backoff(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredBackoff> {
    match req_str(dict, "kind")?.as_str() {
        "FIXED" => Ok(DeclaredBackoff::Fixed {
            intervals_micros: duration_list(
                &req_list(dict, "intervals_micros")?,
                "intervals_micros",
            )?,
        }),
        "EXPONENTIAL" => Ok(DeclaredBackoff::Exponential {
            base_micros: req_duration(dict, "base_micros")?,
            max_delay: match opt_duration(dict, "max_delay_micros")? {
                None => DeclaredMaxDelayMicros::NoCap,
                Some(micros) => DeclaredMaxDelayMicros::AtMost(micros),
            },
        }),
        other => Err(PyValueError::new_err(format!(
            "unknown retry backoff kind {other:?}"
        ))),
    }
}

/// The match key rule of a signal declaration, by its word.
///
/// Errors: `ValueError` for another word.
fn parse_match_key_rule(word: &str) -> PyResult<MatchKeyRule> {
    match word {
        "NOT_TAKEN" => Ok(MatchKeyRule::NotTaken),
        "REQUIRED" => Ok(MatchKeyRule::Required),
        other => Err(PyValueError::new_err(format!(
            "unknown match key rule {other:?}"
        ))),
    }
}

fn parse_workflow(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredWorkflow> {
    let form = match req_str(dict, "form")?.as_str() {
        "GRAPH" => WorkflowForm::Graph,
        "DURABLE_FUNCTION" => WorkflowForm::DurableFunction,
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown workflow form {other:?}"
            )))
        }
    };
    let raw_signals = req_list(dict, "signals")?;
    let signal_sites = parse_sites_aligned(dict, "signal_sites", raw_signals.len())?;
    let mut signals = Vec::with_capacity(raw_signals.len());
    for (item, site) in raw_signals.iter().zip(signal_sites) {
        let signal = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("a signal entry must be a dict"))?;
        signals.push(DeclaredSignal {
            name: req_str(signal, "name")?,
            buffer_limit: req_number(signal, "buffer_limit")?,
            match_key_rule: parse_match_key_rule(&req_str(signal, "match_key_rule")?)?,
            site,
        });
    }
    let published_names = extract_str_list(&req_list(dict, "published_value_names")?)?;
    let published_sites =
        parse_sites_aligned(dict, "published_value_sites", published_names.len())?;
    Ok(DeclaredWorkflow {
        name: req_str(dict, "name")?,
        form,
        signals,
        published_values: published_names
            .into_iter()
            .zip(published_sites)
            .map(|(name, site)| DeclaredPublishedValue { name, site })
            .collect(),
        site: parse_optional_site(dict, "site")?,
    })
}

fn parse_version_body(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredVersionBody> {
    match req_str(dict, "form")?.as_str() {
        "GRAPH" => Ok(DeclaredVersionBody::Graph {
            check_input_count: req_item(dict, "check_input_count")?.extract::<usize>()?,
        }),
        "DURABLE_FUNCTION" => Ok(DeclaredVersionBody::DurableFunction {
            segment_limit: req_number(dict, "max_steps_per_segment")?,
            observed_definitions: parse_wait_targets(&req_list(dict, "observed_definitions")?)?,
            sent_definitions: parse_wait_targets(&req_list(dict, "sent_definitions")?)?,
        }),
        other => Err(PyValueError::new_err(format!(
            "unknown workflow version form {other:?}"
        ))),
    }
}

fn parse_workflow_version(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredWorkflowVersion> {
    let run_deadline = match opt_duration(dict, "run_deadline_us")? {
        Some(micros) => DeclaredRunDeadline::AfterDueMicros(micros),
        None => DeclaredRunDeadline::NoDeadline,
    };
    Ok(DeclaredWorkflowVersion {
        workflow_name: req_str(dict, "workflow_name")?,
        version: req_number(dict, "version")?,
        wake_up_queue: opt_str(dict, "wake_up_queue")?,
        wake_up_priority: opt_number(dict, "wake_up_priority")?,
        execution_mode: parse_execution_mode(&req_str(dict, "execution_mode")?)?,
        run_limit: parse_run_limit_binding(opt_dict(dict, "run_limit")?.as_ref())?,
        retention: opt_dict(dict, "retention")?
            .as_ref()
            .map(parse_retention)
            .transpose()?,
        run_deadline,
        body: parse_version_body(dict)?,
        run_hooks: each_dict(
            &req_list(dict, "run_hooks")?,
            "hook target",
            parse_hook_target,
        )?,
        step_definitions: parse_wait_targets(&req_list(dict, "step_definitions")?)?,
        signals: extract_str_list(&req_list(dict, "signals")?)?,
        site: parse_optional_site(dict, "site")?,
    })
}

fn parse_hook_target(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredHookTarget> {
    match req_str(dict, "kind")?.as_str() {
        "TASK" => {
            let deadline = match opt_duration(dict, "deadline_us")? {
                Some(micros) => DeclaredHookDeadline::AfterEndMicros(micros),
                None => DeclaredHookDeadline::NoDeadline,
            };
            Ok(DeclaredHookTarget::Task {
                task_name: req_str(dict, "task_name")?,
                deadline,
            })
        }
        "WORKFLOW_VERSION" => Ok(DeclaredHookTarget::WorkflowVersion {
            workflow_name: req_str(dict, "workflow_name")?,
            version: req_number(dict, "version")?,
        }),
        other => Err(PyValueError::new_err(format!(
            "unknown hook target kind {other:?}"
        ))),
    }
}

fn parse_wait_targets(list: &Bound<'_, PyList>) -> PyResult<Vec<WaitTarget>> {
    each_dict(list, "wait target", |d| {
        match req_str(d, "kind")?.as_str() {
            "TASK" => Ok(WaitTarget::Task(req_str(d, "name")?)),
            "WORKFLOW" => Ok(WaitTarget::Workflow(req_str(d, "name")?)),
            other => Err(PyValueError::new_err(format!(
                "unknown wait target kind {other:?}"
            ))),
        }
    })
}

/// The schedule set of the app; `None` for definitions with no set.
fn parse_code_schedules(set: Option<&Bound<'_, PyDict>>) -> PyResult<DeclaredCodeSchedules> {
    let Some(set) = set else {
        return Ok(DeclaredCodeSchedules::NoSet);
    };
    Ok(DeclaredCodeSchedules::Set(DeclaredScheduleSet {
        name: req_str(set, "name")?,
        schedules: each_dict(
            &req_list(set, "schedules")?,
            "code schedule",
            parse_code_schedule,
        )?,
        site: parse_optional_site(set, "site")?,
    }))
}

fn parse_code_schedule(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredCodeSchedule> {
    Ok(DeclaredCodeSchedule {
        name: req_str(dict, "name")?,
        target: parse_schedule_target(&req_dict(dict, "target")?)?,
        pattern_text: req_str(dict, "pattern_json")?,
        time_zone: req_str(dict, "time_zone")?,
        catch_up: req_number(dict, "catch_up")?,
        input: req_bytes(dict, "input")?,
        site: parse_optional_site(dict, "site")?,
    })
}

fn parse_schedule_target(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredScheduleTarget> {
    let retention =
        DeclaredTargetRetention::Resolved(parse_retention(&req_dict(dict, "retention")?)?);
    match req_str(dict, "kind")?.as_str() {
        "TASK" => Ok(DeclaredScheduleTarget::Task {
            task_name: req_str(dict, "task_name")?,
            priority: opt_number(dict, "priority")?,
            deadline_after_micros: opt_duration(dict, "deadline_after_us")?,
            retention,
        }),
        "WORKFLOW" => Ok(DeclaredScheduleTarget::Workflow {
            workflow_name: req_str(dict, "workflow_name")?,
            version: req_number(dict, "version")?,
            retention,
        }),
        other => Err(PyValueError::new_err(format!(
            "unknown schedule target kind {other:?}"
        ))),
    }
}

fn parse_suspected_tasks(dict: &Bound<'_, PyDict>) -> PyResult<SuspectedTasks> {
    let text: String = req_item(dict, "suspected_tasks")?.extract()?;
    SuspectedTasks::from_text(&text)
        .ok_or_else(|| PyValueError::new_err(format!("unknown suspected_tasks {text:?}")))
}

/// The stored value limit that the client declares.
fn parse_stored_value_limit(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredStoredValueLimit> {
    match req_str(dict, "kind")?.as_str() {
        "AT_MOST_BYTES" => Ok(DeclaredStoredValueLimit::AtMostBytes(req_number(
            dict, "bytes",
        )?)),
        "LARGEST_STORABLE" => Ok(DeclaredStoredValueLimit::LargestStorable),
        other => Err(PyValueError::new_err(format!(
            "unknown stored value limit kind {other:?}"
        ))),
    }
}

fn parse_cluster_settings(dict: &Bound<'_, PyDict>) -> PyResult<DeclaredClusterSettings> {
    let cluster_cap = match opt_dict(dict, "cluster_cap")? {
        None => DeclaredClusterCap::Unlimited,
        Some(cap) => DeclaredClusterCap::AtMost {
            limit: req_number(&cap, "limit")?,
            stripes: parse_stripes(&cap)?,
        },
    };
    Ok(DeclaredClusterSettings {
        stored_value_limit: parse_stored_value_limit(&req_dict(dict, "stored_value_limit")?)?,
        cluster_cap,
        worker_snapshot_days: req_duration(dict, "worker_snapshot_days")?,
        incident_record_days: req_duration(dict, "incident_record_days")?,
        request_record_days: req_duration(dict, "request_record_days")?,
        batches_at_once: req_number(dict, "batches_at_once")?,
        suspected_tasks: parse_suspected_tasks(dict)?,
        lock_entries_for_other_apps: req_number(dict, "lock_entries_for_other_apps")?,
        site: parse_optional_site(dict, "site")?,
    })
}

fn extract_str_list(list: &Bound<'_, PyList>) -> PyResult<Vec<String>> {
    let mut out = Vec::with_capacity(list.len());
    for item in list.iter() {
        out.push(item.extract::<String>()?);
    }
    Ok(out)
}

fn req_bytes(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<Vec<u8>> {
    let item = req_item(dict, key)?;
    let bytes = item
        .cast::<PyBytes>()
        .map_err(|_| PyValueError::new_err(format!("key {key:?} must be bytes")))?;
    Ok(bytes.as_bytes().to_vec())
}
