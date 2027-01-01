//! Pure text-form parsers/formatters, schedule fire-time preview, graph
//! blueprint validation, static definitions check, baseline SQL texts, and
//! installation reset CLI bridge.

use chrono::{DateTime, Utc};
use napi::bindgen_prelude::{BigInt, Object};
use napi::Env;
use napi_derive::napi;
use perennial_core::catalog::{CodeEnum, InvalidCallCode};
use perennial_core::check::{
    check_definitions, format_default_line, render_live_check_found_problems,
    render_live_check_not_run, render_live_check_passed, render_static_check_passed,
    render_static_check_refused, schedule_pattern_text_problems, CheckExitCode,
    CheckPassed as CoreCheckPassed, CheckProblem as CoreCheckProblem, CheckProblemCode,
    CheckReport, CheckReportLine, CheckSeverity, CheckStream, DefinitionInputs, LostWorkerLine,
    NotRunCause,
};
use perennial_core::client::{ClientFamily, ConnectInputs, PoolProfile};
use perennial_core::definitions::{fire_times_between, parse_schedule_pattern, WorkflowForm};
use perennial_core::host::{
    parse_graph_blueprint_data as core_parse_graph_blueprint_data, AppCode, AppCodeParts, AppCodec,
    TaskRegistry, WorkflowCode,
};
use perennial_core::operations::caller::{DeferredCallRecord, RunDefinition};
use perennial_core::operations::reads::{ChangeSeen, ChangeToken};
use perennial_core::ops_cli::{
    reset_installation, InstallationId, InstallationReset, ResetAfterFailure,
};
use perennial_core::text_forms::{
    key_of_text, runs_of_text, subtag_of_text, ChangeTokenText, ChildProcessIncidentIdText,
    FeedPositionText, FeedPositionWithin, LostCallKey, LostCallRuns, LostCallSubtag,
    PageCursorText, QuarantineIdText, TaskRunIdText, WorkerIdText, WorkflowRunIdText,
};
use perennial_core::web::TraceLinkTemplate;
use perennial_core::BASELINE_SQL_FILE_TEXTS;
use uuid::Uuid;

use crate::build_text::BUILD_TEXT;
use crate::call::guard::{sync_call, CallKind};
use crate::call::operation::spawn_operation;
use crate::call::thrown::Envelope;
use crate::parse_config::parse_database_settings_json;
use crate::parse_definitions::parse_definitions_bundle_json;
use crate::values::boundary::{bigint_of_i64, i64_of_bigint};
use crate::wire::{
    native_check_problems, native_definition_defaults, NativeCheckProblem, NativeDefinitionDefaults,
};

/// The build of the package that this addon belongs to. The loader of the package compares it with its own text before
/// any other call, so it takes no envelope.
#[napi]
pub fn build_text() -> &'static str {
    BUILD_TEXT
}

/// Result of a pure parse/format operation that can return an invalid-call code.
#[napi(object)]
pub struct NativeTextOutcome {
    pub ok: bool,
    pub value: Option<String>,
    pub code: Option<String>,
    pub detail: Option<String>,
}

fn text_ok(value: String) -> Envelope<NativeTextOutcome> {
    Envelope::Value(NativeTextOutcome {
        ok: true,
        value: Some(value),
        code: None,
        detail: None,
    })
}

fn text_err(code: &str, detail: String) -> Envelope<NativeTextOutcome> {
    Envelope::Value(NativeTextOutcome {
        ok: false,
        value: None,
        code: Some(code.to_owned()),
        detail: Some(detail),
    })
}

#[napi(object)]
pub struct NativeQuarantineId {
    pub ok: bool,
    pub event_seq: Option<BigInt>,
    pub workflow_run_id: Option<String>,
    pub code: Option<String>,
    pub detail: Option<String>,
}

#[napi(object)]
pub struct NativeWorkerId {
    pub ok: bool,
    pub value: Option<i32>,
    pub code: Option<String>,
    pub detail: Option<String>,
}

#[napi(object)]
pub struct NativeFeedPosition {
    pub ok: bool,
    pub kind: Option<String>,
    pub group: Option<BigInt>,
    pub index: Option<u32>,
    pub code: Option<String>,
    pub detail: Option<String>,
}

/// What a change token names. `kind` is the wait that made it: `"STATE"` (`position` is the state change number that
/// the wait saw) or `"PUBLISHED"` (`position` is the publish count that the wait saw). `run_uuid` is the hyphenated
/// UUID text of the run.
#[napi(object)]
pub struct NativeChangeTokenFacts {
    pub ok: bool,
    pub kind: Option<String>,
    pub run_uuid: Option<String>,
    pub position: Option<i32>,
    pub code: Option<String>,
    pub detail: Option<String>,
}

/// An instant of a `schedule_fire_times` call, by the name of its argument.
#[napi(string_enum = "camelCase")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FireTimesInstant {
    Start,
    End,
}

#[napi(object)]
pub struct NativeFireTimesOutcome {
    pub ok: bool,
    pub times_us: Option<Vec<BigInt>>,
    pub code: Option<String>,
    pub detail: Option<String>,
    /// The instant that the core cannot hold. Only a refusal with the code
    /// `DURATION_OUT_OF_RANGE` has it.
    pub field: Option<FireTimesInstant>,
}

/// The runs that a lost call text names, and what they are runs of. `form`
/// is `"TASK"`, `"WORKFLOW"` or `"SIGNAL_TARGET"`; `runs` the run ids as
/// hyphenated UUID texts in call order. `"TASK"` sets `task_name`;
/// `"WORKFLOW"` sets `workflow_name`, `workflow_version` and `workflow_form`
/// (`"GRAPH"` or `"DURABLE_FUNCTION"`); `"SIGNAL_TARGET"` sets none of them.
#[napi(object)]
pub struct NativeLostCallRunsOutcome {
    pub ok: bool,
    pub form: Option<String>,
    pub runs: Option<Vec<String>>,
    pub task_name: Option<String>,
    pub workflow_name: Option<String>,
    pub workflow_version: Option<i32>,
    pub workflow_form: Option<String>,
    pub code: Option<String>,
    pub detail: Option<String>,
}

/// The facts of a held call text: its verb (for example `"TASK_SEND_KEYED"`)
/// and what its runs are, as `NativeLostCallRunsOutcome` names it (`form`,
/// and `task_name` or `workflow_name`, `workflow_version` and
/// `workflow_form`), without the runs.
#[napi(object)]
pub struct NativeDeferredCallOutcome {
    pub ok: bool,
    pub verb: Option<String>,
    pub form: Option<String>,
    pub task_name: Option<String>,
    pub workflow_name: Option<String>,
    pub workflow_version: Option<i32>,
    pub workflow_form: Option<String>,
    pub code: Option<String>,
    pub detail: Option<String>,
}

#[napi(object)]
pub struct NativeCheckOutcome {
    pub ok: bool,
    pub definitions: Option<u32>,
    pub builders_run: Option<u32>,
    /// The findings of a check that passed; none for a check that failed.
    pub findings: Option<Vec<NativeCheckProblem>>,
    /// The defaults that each definition uses, of a check that passed; none for a check that failed.
    pub defaults: Option<Vec<NativeDefinitionDefaults>>,
    pub problems: Option<Vec<NativeCheckProblem>>,
}

#[napi(object)]
pub struct NativeResetOutcome {
    pub kind: String,
    pub previous: Option<String>,
    pub current: Option<String>,
    pub stored: Option<String>,
    pub message: Option<String>,
}

#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn parse_task_run_id(text: String) -> Envelope<NativeTextOutcome> {
    sync_call("parse_task_run_id", || match TaskRunIdText::parse(&text) {
        Ok(parsed) => text_ok(parsed.0.to_string()),
        Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn format_task_run_id(uuid_text: String) -> Envelope<NativeTextOutcome> {
    sync_call("format_task_run_id", || match Uuid::parse_str(&uuid_text) {
        Ok(id) => match TaskRunIdText(id).to_text() {
            Ok(text) => text_ok(text),
            Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
        },
        Err(err) => text_err("TEXT_FORM_MALFORMED", err.to_string()),
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn parse_workflow_run_id(text: String) -> Envelope<NativeTextOutcome> {
    sync_call("parse_workflow_run_id", || {
        match WorkflowRunIdText::parse(&text) {
            Ok(parsed) => text_ok(parsed.0.to_string()),
            Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
        }
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn format_workflow_run_id(uuid_text: String) -> Envelope<NativeTextOutcome> {
    sync_call("format_workflow_run_id", || {
        match Uuid::parse_str(&uuid_text) {
            Ok(id) => match WorkflowRunIdText(id).to_text() {
                Ok(text) => text_ok(text),
                Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
            },
            Err(err) => text_err("TEXT_FORM_MALFORMED", err.to_string()),
        }
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeQuarantineId>")]
pub fn parse_quarantine_id(text: String) -> Envelope<NativeQuarantineId> {
    sync_call("parse_quarantine_id", || {
        match QuarantineIdText::parse(&text) {
            Ok(parsed) => Envelope::Value(NativeQuarantineId {
                ok: true,
                event_seq: Some(bigint_of_i64(parsed.event_seq)),
                workflow_run_id: parsed.workflow_run_id.map(|u| u.to_string()),
                code: None,
                detail: None,
            }),
            Err(err) => Envelope::Value(NativeQuarantineId {
                ok: false,
                event_seq: None,
                workflow_run_id: None,
                code: Some(err.invalid_call_code().as_str().to_owned()),
                detail: Some(err.to_string()),
            }),
        }
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn format_quarantine_id(
    event_seq: BigInt,
    workflow_run_id: Option<String>,
) -> Envelope<NativeTextOutcome> {
    sync_call("format_quarantine_id", || {
        let Ok(seq) = i64_of_bigint("event_seq", &event_seq) else {
            return text_err(
                "TEXT_FORM_MALFORMED",
                "event_seq out of i64 range".to_owned(),
            );
        };
        let wf_uuid = match workflow_run_id {
            Some(s) => match Uuid::parse_str(&s) {
                Ok(u) => Some(u),
                Err(err) => return text_err("TEXT_FORM_MALFORMED", err.to_string()),
            },
            None => None,
        };
        match (QuarantineIdText {
            event_seq: seq,
            workflow_run_id: wf_uuid,
        })
        .to_text()
        {
            Ok(text) => text_ok(text),
            Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
        }
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeWorkerId>")]
pub fn parse_worker_id(text: String) -> Envelope<NativeWorkerId> {
    sync_call("parse_worker_id", || match WorkerIdText::parse(&text) {
        Ok(parsed) => Envelope::Value(NativeWorkerId {
            ok: true,
            value: Some(parsed.0),
            code: None,
            detail: None,
        }),
        Err(err) => Envelope::Value(NativeWorkerId {
            ok: false,
            value: None,
            code: Some(err.invalid_call_code().as_str().to_owned()),
            detail: Some(err.to_string()),
        }),
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn format_worker_id(value: i32) -> Envelope<NativeTextOutcome> {
    sync_call("format_worker_id", || match WorkerIdText(value).to_text() {
        Ok(text) => text_ok(text),
        Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
    })
}

/// Checks the text form of the id of a child process incident; the answer holds the text.
#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn parse_child_process_incident_id(text: String) -> Envelope<NativeTextOutcome> {
    sync_call(
        "parse_child_process_incident_id",
        || match ChildProcessIncidentIdText::parse(&text) {
            Ok(_id) => text_ok(text),
            Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
        },
    )
}

#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn format_child_process_incident_id(value: BigInt) -> Envelope<NativeTextOutcome> {
    sync_call("format_child_process_incident_id", || {
        let Ok(number) = i64_of_bigint("incident_id", &value) else {
            return text_err(
                "TEXT_FORM_MALFORMED",
                "incident_id out of i64 range".to_owned(),
            );
        };
        match ChildProcessIncidentIdText(number).to_text() {
            Ok(text) => text_ok(text),
            Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
        }
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeFeedPosition>")]
pub fn parse_feed_position(text: String) -> Envelope<NativeFeedPosition> {
    sync_call("parse_feed_position", || {
        match FeedPositionText::parse(&text) {
            Ok(parsed) => {
                let (kind, index) = match parsed.within {
                    FeedPositionWithin::Event { index } => ("EVENT", u32::from(index)),
                    FeedPositionWithin::EndOfGroup => ("END_OF_GROUP", 0),
                };
                Envelope::Value(NativeFeedPosition {
                    ok: true,
                    kind: Some(kind.to_owned()),
                    group: Some(bigint_of_i64(parsed.group)),
                    index: Some(index),
                    code: None,
                    detail: None,
                })
            }
            Err(err) => Envelope::Value(NativeFeedPosition {
                ok: false,
                kind: None,
                group: None,
                index: None,
                code: Some(err.invalid_call_code().as_str().to_owned()),
                detail: Some(err.to_string()),
            }),
        }
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn format_feed_position(
    kind: String,
    group: BigInt,
    index: u32,
) -> Envelope<NativeTextOutcome> {
    sync_call("format_feed_position", || {
        let Ok(group_i64) = i64_of_bigint("group", &group) else {
            return text_err("TEXT_FORM_MALFORMED", "group out of i64 range".to_owned());
        };
        let within = match kind.as_str() {
            "EVENT" => match u16::try_from(index) {
                Ok(idx) => FeedPositionWithin::Event { index: idx },
                Err(_) => {
                    return text_err(
                        "TEXT_FORM_MALFORMED",
                        "feed position index out of u16 range".to_owned(),
                    );
                }
            },
            "END_OF_GROUP" => {
                if index != 0 {
                    return text_err(
                        "TEXT_FORM_MALFORMED",
                        "END_OF_GROUP feed position index must be 0".to_owned(),
                    );
                }
                FeedPositionWithin::EndOfGroup
            }
            other => {
                return text_err(
                    "TEXT_FORM_MALFORMED",
                    format!("unknown feed position kind {other:?}"),
                );
            }
        };
        match (FeedPositionText {
            group: group_i64,
            within,
        })
        .to_text()
        {
            Ok(text) => text_ok(text),
            Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
        }
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn parse_change_token(text: String) -> Envelope<NativeTextOutcome> {
    sync_call("parse_change_token", || {
        match ChangeTokenText::parse(&text).and_then(|p| p.to_text()) {
            Ok(normalized) => text_ok(normalized),
            Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
        }
    })
}

/// The facts that the text `text` of a change token names. A text whose bytes are no token answers `ok: false`.
#[napi(ts_return_type = "NativeEnvelope<NativeChangeTokenFacts>")]
pub fn change_token_facts(text: String) -> Envelope<NativeChangeTokenFacts> {
    sync_call("change_token_facts", || {
        let refused = |code: &str, detail: String| {
            Envelope::Value(NativeChangeTokenFacts {
                ok: false,
                kind: None,
                run_uuid: None,
                position: None,
                code: Some(code.to_owned()),
                detail: Some(detail),
            })
        };
        let parsed = match ChangeTokenText::parse(&text) {
            Ok(parsed) => parsed,
            Err(err) => return refused(err.invalid_call_code().as_str(), err.to_string()),
        };
        let token = match ChangeToken::from_bytes(&parsed.0) {
            Ok(token) => token,
            Err(err) => return refused("TEXT_FORM_MALFORMED", err.to_string()),
        };
        let (kind, position) = match token.seen() {
            ChangeSeen::StateChangeSeq(seq) => ("STATE", seq),
            ChangeSeen::Published { publish_count, .. } => ("PUBLISHED", publish_count),
        };
        Envelope::Value(NativeChangeTokenFacts {
            ok: true,
            kind: Some(kind.to_owned()),
            run_uuid: Some(token.workflow_run_id().to_string()),
            position: Some(position),
            code: None,
            detail: None,
        })
    })
}

/// The text of `token`.
fn change_token_text(token: ChangeToken) -> Envelope<NativeTextOutcome> {
    match ChangeTokenText(token.to_bytes().to_vec()).to_text() {
        Ok(text) => text_ok(text),
        Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
    }
}

/// The text of the token of a state wait that saw the state change number `state_change_seq` of the run `run_uuid`.
#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn format_state_change_token(
    run_uuid: String,
    state_change_seq: i32,
) -> Envelope<NativeTextOutcome> {
    sync_call("format_state_change_token", || {
        match Uuid::parse_str(&run_uuid) {
            Ok(run) => change_token_text(ChangeToken::of_state_change_seq(run, state_change_seq)),
            Err(err) => text_err("TEXT_FORM_MALFORMED", err.to_string()),
        }
    })
}

/// The text of the token of a wait that saw the publish number `publish_count` of the value `value_name_id` of the run
/// `run_uuid`.
#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn format_published_change_token(
    run_uuid: String,
    value_name_id: i32,
    publish_count: i32,
) -> Envelope<NativeTextOutcome> {
    sync_call("format_published_change_token", || {
        match Uuid::parse_str(&run_uuid) {
            Ok(run) => {
                change_token_text(ChangeToken::of_published(run, value_name_id, publish_count))
            }
            Err(err) => text_err("TEXT_FORM_MALFORMED", err.to_string()),
        }
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn parse_page_cursor(text: String) -> Envelope<NativeTextOutcome> {
    sync_call("parse_page_cursor", || {
        match PageCursorText::parse(&text).and_then(|p| p.to_text()) {
            Ok(normalized) => text_ok(normalized),
            Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
        }
    })
}

/// The template of the trace link of the web UI.
#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn parse_trace_link(text: String) -> Envelope<NativeTextOutcome> {
    sync_call("parse_trace_link", || {
        match TraceLinkTemplate::parse(&text) {
            Ok(template) => text_ok(template.as_str().to_owned()),
            Err(refused) => {
                let code = InvalidCallCode::TextFormMalformed;
                text_err(code.as_str(), refused.to_string())
            }
        }
    })
}

/// The fields of a run definition: `form`, and the fields of that form.
struct DefinitionFields {
    form: &'static str,
    task_name: Option<String>,
    workflow_name: Option<String>,
    workflow_version: Option<i32>,
    workflow_form: Option<&'static str>,
}

fn definition_fields(definition: RunDefinition) -> DefinitionFields {
    match definition {
        RunDefinition::Task { task_name } => DefinitionFields {
            form: "TASK",
            task_name: Some(task_name),
            workflow_name: None,
            workflow_version: None,
            workflow_form: None,
        },
        RunDefinition::Workflow {
            workflow_name,
            version,
            form,
        } => DefinitionFields {
            form: "WORKFLOW",
            task_name: None,
            workflow_name: Some(workflow_name),
            workflow_version: Some(i32::from(version)),
            workflow_form: Some(match form {
                WorkflowForm::Graph => "GRAPH",
                WorkflowForm::DurableFunction => "DURABLE_FUNCTION",
            }),
        },
        RunDefinition::SignalTarget => DefinitionFields {
            form: "SIGNAL_TARGET",
            task_name: None,
            workflow_name: None,
            workflow_version: None,
            workflow_form: None,
        },
        RunDefinition::TaskById => DefinitionFields {
            form: "TASK_BY_ID",
            task_name: None,
            workflow_name: None,
            workflow_version: None,
            workflow_form: None,
        },
        RunDefinition::WorkflowById { form } => DefinitionFields {
            form: "WORKFLOW_BY_ID",
            task_name: None,
            workflow_name: None,
            workflow_version: None,
            workflow_form: Some(match form {
                WorkflowForm::Graph => "GRAPH",
                WorkflowForm::DurableFunction => "DURABLE_FUNCTION",
            }),
        },
    }
}

#[napi(ts_return_type = "NativeEnvelope<NativeDeferredCallOutcome>")]
pub fn parse_deferred_call(text: String) -> Envelope<NativeDeferredCallOutcome> {
    sync_call("parse_deferred_call", || {
        match DeferredCallRecord::parse(&text) {
            Ok(record) => {
                let fields = definition_fields(record.definition);
                Envelope::Value(NativeDeferredCallOutcome {
                    ok: true,
                    verb: Some(record.verb.name().to_owned()),
                    form: Some(fields.form.to_owned()),
                    task_name: fields.task_name,
                    workflow_name: fields.workflow_name,
                    workflow_version: fields.workflow_version,
                    workflow_form: fields.workflow_form.map(str::to_owned),
                    code: None,
                    detail: None,
                })
            }
            Err(err) => Envelope::Value(NativeDeferredCallOutcome {
                ok: false,
                verb: None,
                form: None,
                task_name: None,
                workflow_name: None,
                workflow_version: None,
                workflow_form: None,
                code: Some(err.invalid_call_code().as_str().to_owned()),
                detail: Some(err.to_string()),
            }),
        }
    })
}

/// The id of the held call that `text` holds, as a UUID text.
#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn held_call_id(text: String) -> Envelope<NativeTextOutcome> {
    sync_call("held_call_id", || match DeferredCallRecord::parse(&text) {
        Ok(record) => text_ok(record.command_id.to_string()),
        Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn lost_call_subtag(text: String) -> Envelope<NativeTextOutcome> {
    sync_call("lost_call_subtag", || match subtag_of_text(&text) {
        Ok(subtag) => {
            let name = match subtag {
                LostCallSubtag::TaskSend => "TASK_SEND",
                LostCallSubtag::TaskSendBatch => "TASK_SEND_BATCH",
                LostCallSubtag::WorkflowStart => "WORKFLOW_START",
                LostCallSubtag::WorkflowStartBatch => "WORKFLOW_START_BATCH",
                LostCallSubtag::Signal => "SIGNAL",
                LostCallSubtag::SignalOrStart => "SIGNAL_OR_START",
                LostCallSubtag::TaskRerun => "TASK_RERUN",
                LostCallSubtag::WorkflowRerun => "WORKFLOW_RERUN",
            };
            text_ok(name.to_owned())
        }
        Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
    })
}

/// Whether the call of the lost call text had an idempotency key: `KEYED` or `UNKEYED`.
#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn lost_call_key(text: String) -> Envelope<NativeTextOutcome> {
    sync_call("lost_call_key", || match key_of_text(&text) {
        Ok(LostCallKey::Keyed) => text_ok("KEYED".to_owned()),
        Ok(LostCallKey::Unkeyed) => text_ok("UNKEYED".to_owned()),
        Err(err) => text_err(err.invalid_call_code().as_str(), err.to_string()),
    })
}

fn lost_runs_outcome(found: LostCallRuns) -> Result<NativeLostCallRunsOutcome, String> {
    let (runs, definition) = match found {
        LostCallRuns::Task { runs, task_name } => (
            runs.iter().map(|run| run.uuid().to_string()).collect(),
            RunDefinition::Task { task_name },
        ),
        LostCallRuns::Workflow { runs, definition } => {
            if matches!(definition, RunDefinition::Task { .. }) {
                return Err("a lost workflow call names a task definition".to_owned());
            }
            (
                runs.iter().map(|run| run.uuid().to_string()).collect(),
                definition,
            )
        }
    };
    let fields = definition_fields(definition);
    Ok(NativeLostCallRunsOutcome {
        ok: true,
        form: Some(fields.form.to_owned()),
        runs: Some(runs),
        task_name: fields.task_name,
        workflow_name: fields.workflow_name,
        workflow_version: fields.workflow_version,
        workflow_form: fields.workflow_form.map(str::to_owned),
        code: None,
        detail: None,
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeLostCallRunsOutcome>")]
pub fn lost_call_runs(text: String) -> Envelope<NativeLostCallRunsOutcome> {
    sync_call("lost_call_runs", || {
        let failed = |code: String, detail: String| NativeLostCallRunsOutcome {
            ok: false,
            form: None,
            runs: None,
            task_name: None,
            workflow_name: None,
            workflow_version: None,
            workflow_form: None,
            code: Some(code),
            detail: Some(detail),
        };
        match runs_of_text(&text) {
            Ok(found) => Envelope::Value(match lost_runs_outcome(found) {
                Ok(outcome) => outcome,
                Err(detail) => failed("TEXT_FORM_MALFORMED".to_owned(), detail),
            }),
            Err(err) => Envelope::Value(failed(
                err.invalid_call_code().as_str().to_owned(),
                err.to_string(),
            )),
        }
    })
}

/// The instant of `micros` epoch microseconds; `None` for one that the core
/// cannot hold (a `Date` reaches more years). Pure.
fn instant_of(micros: &BigInt) -> Option<DateTime<Utc>> {
    i64_of_bigint("instant", micros)
        .ok()
        .and_then(DateTime::<Utc>::from_timestamp_micros)
}

fn fire_times_refused(
    code: &str,
    detail: String,
    field: Option<FireTimesInstant>,
) -> Envelope<NativeFireTimesOutcome> {
    Envelope::Value(NativeFireTimesOutcome {
        ok: false,
        times_us: None,
        code: Some(code.to_owned()),
        detail: Some(detail),
        field,
    })
}

/// The refusal of the instant `field`, which the core cannot hold.
fn instant_refused(field: FireTimesInstant) -> Envelope<NativeFireTimesOutcome> {
    let name = match field {
        FireTimesInstant::Start => "start",
        FireTimesInstant::End => "end",
    };
    fire_times_refused(
        "DURATION_OUT_OF_RANGE",
        format!("{name} out of timestamp range"),
        Some(field),
    )
}

#[napi(ts_return_type = "NativeEnvelope<NativeFireTimesOutcome>")]
pub fn schedule_fire_times(
    pattern_json: String,
    time_zone: String,
    start_us: BigInt,
    end_us: BigInt,
    limit: u32,
) -> Envelope<NativeFireTimesOutcome> {
    sync_call("schedule_fire_times", || {
        let pattern = match parse_schedule_pattern(&pattern_json) {
            Ok(p) => p,
            Err(err) => {
                let detail = format!("invalid pattern: {err}");
                return fire_times_refused("TEXT_FORM_MALFORMED", detail, None);
            }
        };
        let Some(start) = instant_of(&start_us) else {
            return instant_refused(FireTimesInstant::Start);
        };
        let Some(end) = instant_of(&end_us) else {
            return instant_refused(FireTimesInstant::End);
        };
        match fire_times_between(&pattern, &time_zone, start, end, limit as usize) {
            Ok(times) => Envelope::Value(NativeFireTimesOutcome {
                ok: true,
                times_us: Some(
                    times
                        .into_iter()
                        .map(|t| bigint_of_i64(t.timestamp_micros()))
                        .collect(),
                ),
                code: None,
                detail: None,
                field: None,
            }),
            Err(err) => fire_times_refused(err.invalid_call_code().as_str(), err.to_string(), None),
        }
    })
}

/// The name of a code schedule and the text of its pattern.
#[napi(object)]
pub struct NativeSchedulePatternText {
    pub name: String,
    pub text: String,
}

/// The check problems of the pattern texts of code schedules, one for each
/// text that the core cannot parse, with the code of its refusal
/// (`CRON_EXPRESSION_MALFORMED`, `DURATION_NOT_WHOLE_SECONDS`,
/// `VALUE_OUT_OF_BOUND`); an empty list when every text parses. Pure.
#[napi(ts_return_type = "NativeEnvelope<Array<NativeCheckProblem>>")]
pub fn schedule_pattern_problems(
    schedules: Vec<NativeSchedulePatternText>,
) -> Envelope<Vec<NativeCheckProblem>> {
    sync_call("schedule_pattern_problems", || {
        let problems = schedule_pattern_text_problems(
            schedules
                .into_iter()
                .map(|schedule| (schedule.name, schedule.text)),
        );
        Envelope::Value(native_check_problems(&problems))
    })
}

/// The stored step-options text of a retry declaration (wire JSON) and
/// timeout (microseconds), from the core writer; `ok` with no value for no
/// retry. Pure.
#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn stored_step_options(
    retry_json: String,
    timeout_micros: Option<i64>,
) -> Envelope<NativeTextOutcome> {
    sync_call(
        "stored_step_options",
        || match crate::parse_definitions::stored_step_options(&retry_json, timeout_micros) {
            Ok(Some(text)) => text_ok(text),
            Ok(None) => Envelope::Value(NativeTextOutcome {
                ok: true,
                value: None,
                code: None,
                detail: None,
            }),
            Err(rule) => Envelope::Thrown(crate::call::thrown::NativeThrown::ClientDefect {
                subject: "stored_step_options".to_owned(),
                rule,
            }),
        },
    )
}

/// One line of a rendered check report.
#[napi(object)]
pub struct NativeCheckReportLine {
    pub stream: String,
    pub text: String,
}

/// The rendered lines and exit code of a `check` or `check --live` command.
#[napi(object)]
pub struct NativeCheckReport {
    pub lines: Vec<NativeCheckReportLine>,
    pub exit_code: u32,
}

/// One rendered default entry to pass into `render_static_check_report`.
#[napi(object)]
pub struct NativeRenderedDefault {
    pub subject: String,
    pub option: String,
    pub value: String,
}

fn parse_native_problems(
    problems: Vec<NativeCheckProblem>,
) -> Result<Vec<CoreCheckProblem>, String> {
    let mut out = Vec::with_capacity(problems.len());
    for problem in problems {
        let code = CheckProblemCode::VARIANTS
            .iter()
            .copied()
            .find(|c| CodeEnum::wire_value(c) == problem.code)
            .ok_or_else(|| format!("unknown check problem code {:?}", problem.code))?;
        let severity = match problem.severity.as_str() {
            "PROBLEM" => CheckSeverity::Problem,
            "FINDING" => CheckSeverity::Finding,
            other => return Err(format!("unknown check severity {other:?}")),
        };
        let location = match problem.location_kind.as_deref() {
            None => perennial_core::check::ProblemLocation::NoSource(
                perennial_core::check::NoSourceCause::NotCaptured,
            ),
            Some("AT_SOURCE") => {
                let file = problem
                    .location_file
                    .as_deref()
                    .ok_or_else(|| "an AT_SOURCE problem has no file".to_owned())?;
                let line = problem
                    .location_line
                    .ok_or_else(|| "an AT_SOURCE problem has no line".to_owned())?;
                let column = problem
                    .location_column
                    .ok_or_else(|| "an AT_SOURCE problem has no column".to_owned())?;
                let source = perennial_core::check::SourceLocation::new(file, line, column)
                    .map_err(|err| format!("invalid problem source location: {err}"))?;
                perennial_core::check::ProblemLocation::AtSource(source)
            }
            Some("NO_SOURCE") => {
                let cause = perennial_core::check::NoSourceCause::ALL
                    .iter()
                    .copied()
                    .find(|cause| Some(cause.as_text()) == problem.location_cause.as_deref())
                    .ok_or_else(|| {
                        format!("unknown no-source cause {:?}", problem.location_cause)
                    })?;
                perennial_core::check::ProblemLocation::NoSource(cause)
            }
            Some(other) => return Err(format!("unknown problem location kind {other:?}")),
        };
        out.push(CoreCheckProblem::new(
            code,
            severity,
            &problem.subject,
            &problem.detail,
            location,
        ));
    }
    Ok(out)
}

fn native_check_report(report: &CheckReport) -> NativeCheckReport {
    NativeCheckReport {
        lines: report
            .lines
            .iter()
            .map(|line| NativeCheckReportLine {
                stream: line.stream.as_text().to_owned(),
                text: line.text.clone(),
            })
            .collect(),
        exit_code: u32::from(report.exit_code.number()),
    }
}

/// Renders a static `check` report via the core renderer. Pure.
#[napi(ts_return_type = "NativeEnvelope<NativeCheckReport>")]
pub fn render_static_check_report(
    ok: bool,
    definitions: u32,
    builders_run: u32,
    problems: Vec<NativeCheckProblem>,
    defaults: Vec<NativeRenderedDefault>,
    lost_worker_line: Option<String>,
) -> Envelope<NativeCheckReport> {
    sync_call("render_static_check_report", || {
        let parsed = match parse_native_problems(problems) {
            Ok(p) => p,
            Err(rule) => {
                return Envelope::Thrown(crate::call::thrown::NativeThrown::ClientDefect {
                    subject: "render_static_check_report".to_owned(),
                    rule,
                });
            }
        };
        let report = if ok {
            let mut r = render_static_check_passed(&CoreCheckPassed {
                definitions,
                builders_run,
                findings: parsed,
                defaults: Vec::new(),
            });
            for entry in defaults {
                r.lines.push(CheckReportLine {
                    stream: CheckStream::Stdout,
                    text: format_default_line(&entry.subject, &entry.option, &entry.value),
                });
            }
            r.push_lost_worker_line(
                lost_worker_line.map_or(LostWorkerLine::NoWorker, LostWorkerLine::Line),
            );
            r
        } else {
            render_static_check_refused(&parsed)
        };
        Envelope::Value(native_check_report(&report))
    })
}

/// Renders a `check --live` report via the core renderer, carrying static findings. Pure.
#[napi(ts_return_type = "NativeEnvelope<NativeCheckReport>")]
pub fn render_live_check_report(
    kind: String,
    installation: Option<String>,
    oldest_transaction_line: Option<String>,
    static_findings: Vec<NativeCheckProblem>,
    live_problems: Vec<NativeCheckProblem>,
    error_code: Option<String>,
    error_detail: Option<String>,
) -> Envelope<NativeCheckReport> {
    sync_call("render_live_check_report", || {
        let static_core = match parse_native_problems(static_findings) {
            Ok(p) => p,
            Err(rule) => {
                return Envelope::Thrown(crate::call::thrown::NativeThrown::ClientDefect {
                    subject: "render_live_check_report".to_owned(),
                    rule,
                });
            }
        };
        let report = match kind.as_str() {
            "PASSED" | "FOUND_PROBLEMS" if oldest_transaction_line.is_none() => {
                return Envelope::Thrown(crate::call::thrown::NativeThrown::ClientDefect {
                    subject: "render_live_check_report".to_owned(),
                    rule: "a live check that ran has the line of the oldest open transaction"
                        .to_owned(),
                });
            }
            "PASSED" => render_live_check_passed(
                installation.as_deref().unwrap_or(""),
                oldest_transaction_line.as_deref().unwrap_or(""),
                &static_core,
            ),
            "FOUND_PROBLEMS" => {
                let live_core = match parse_native_problems(live_problems) {
                    Ok(p) => p,
                    Err(rule) => {
                        return Envelope::Thrown(crate::call::thrown::NativeThrown::ClientDefect {
                            subject: "render_live_check_report".to_owned(),
                            rule,
                        });
                    }
                };
                render_live_check_found_problems(
                    installation.as_deref().unwrap_or(""),
                    oldest_transaction_line.as_deref().unwrap_or(""),
                    &static_core,
                    &live_core,
                )
            }
            "TRANSIENT_FAULT" => render_live_check_not_run(
                &static_core,
                NotRunCause::TransientFault,
                error_code.as_deref().unwrap_or(""),
                error_detail.as_deref().unwrap_or(""),
            ),
            "DEPLOY_REFUSAL" => render_live_check_not_run(
                &static_core,
                NotRunCause::DeployRefusal,
                error_code.as_deref().unwrap_or(""),
                error_detail.as_deref().unwrap_or(""),
            ),
            other => {
                return Envelope::Thrown(crate::call::thrown::NativeThrown::ClientDefect {
                    subject: "render_live_check_report".to_owned(),
                    rule: format!("unknown live check report kind {other:?}"),
                });
            }
        };
        Envelope::Value(native_check_report(&report))
    })
}

/// The exit status of a check command that listed `problems` problems that block and `findings` findings that do
/// not: the closed `CheckExitCode` set of the core. Pure.
#[napi(ts_return_type = "NativeEnvelope<number>")]
pub fn check_exit_code_of_listed(problems: u32, findings: u32) -> Envelope<u32> {
    sync_call("check_exit_code_of_listed", || {
        let listed = CheckExitCode::of_listed(problems as usize, findings as usize);
        Envelope::Value(u32::from(listed.number()))
    })
}

/// The exit status of a live check that could not run: `TRANSIENT_FAULT` or `DEPLOY_REFUSAL`. Another text is a
/// defect of the package.
#[napi(ts_return_type = "NativeEnvelope<number>")]
pub fn check_exit_code_of_not_run(cause: String) -> Envelope<u32> {
    sync_call("check_exit_code_of_not_run", || {
        let cause = match cause.as_str() {
            "TRANSIENT_FAULT" => NotRunCause::TransientFault,
            "DEPLOY_REFUSAL" => NotRunCause::DeployRefusal,
            other => {
                return Envelope::Thrown(crate::call::thrown::NativeThrown::ClientDefect {
                    subject: "check_exit_code_of_not_run".to_owned(),
                    rule: format!("unknown cause of a check that did not run: {other:?}"),
                })
            }
        };
        Envelope::Value(u32::from(CheckExitCode::of_not_run(cause).number()))
    })
}

/// The exit status that the wire text `name` names (`PASSED`, `FINDINGS`, `PROBLEMS`, `TRANSIENT`,
/// `APP_IMPORT_RAISED`, `USAGE_INVALID`). Another text is a defect of the package.
#[napi(ts_return_type = "NativeEnvelope<number>")]
pub fn check_exit_code_named(name: String) -> Envelope<u32> {
    sync_call("check_exit_code_named", || {
        match CheckExitCode::from_text(&name) {
            Some(code) => Envelope::Value(u32::from(code.number())),
            None => Envelope::Thrown(crate::call::thrown::NativeThrown::ClientDefect {
                subject: "check_exit_code_named".to_owned(),
                rule: format!("unknown check exit code {name:?}"),
            }),
        }
    })
}

#[napi(ts_return_type = "NativeEnvelope<NativeTextOutcome>")]
pub fn parse_graph_blueprint_data(text: String) -> Envelope<NativeTextOutcome> {
    sync_call(
        "parse_graph_blueprint_data",
        || match core_parse_graph_blueprint_data(&text) {
            Ok(_) => text_ok(String::new()),
            Err(err) => text_err("GRAPH_BLUEPRINT_INVALID", err.to_string()),
        },
    )
}

#[napi(ts_return_type = "NativeEnvelope<Array<string>>")]
pub fn baseline_sql_file_texts() -> Envelope<Vec<String>> {
    sync_call("baseline_sql_file_texts", || {
        Envelope::Value(
            BASELINE_SQL_FILE_TEXTS
                .iter()
                .map(|(_name, sql)| (*sql).to_owned())
                .collect(),
        )
    })
}

/// Pure static definitions check (`perennial check` and `check(definitions)`).
/// Takes the JSON definitions bundle plus the lists of registered task names
/// and workflow version keys (`"name@version"`) so core validates every
/// declaration against registered code without starting the core runtime.
#[napi(ts_return_type = "NativeEnvelope<NativeCheckOutcome>")]
pub fn check_definitions_static(
    definitions_bundle_json: String,
    registered_task_names: Vec<String>,
    registered_blocking_task_names: Vec<String>,
    registered_db_step_names: Vec<String>,
    registered_durable_keys: Vec<String>,
    registered_graph_keys: Vec<String>,
) -> Envelope<NativeCheckOutcome> {
    sync_call("check_definitions_static", || {
        let bundle = match parse_definitions_bundle_json(&definitions_bundle_json) {
            Ok(b) => b,
            Err(refused) => {
                return Envelope::Thrown(refused.defect_of("check_definitions_static"));
            }
        };
        let code = build_check_only_app_code(
            &registered_task_names,
            &registered_blocking_task_names,
            &registered_db_step_names,
            &registered_durable_keys,
            &registered_graph_keys,
        );
        let inputs = DefinitionInputs {
            family: ClientFamily::TypeScript,
            definitions: &bundle.definitions,
            code: &code,
            blueprints: &bundle.blueprints,
            body_scans: &bundle.body_scans,
            record_unions: &bundle.record_unions,
            host_problems: &bundle.host_problems,
        };
        match check_definitions(&inputs) {
            Ok(passed) => Envelope::Value(NativeCheckOutcome {
                ok: true,
                definitions: Some(passed.definitions),
                builders_run: Some(passed.builders_run),
                findings: Some(native_check_problems(&passed.findings)),
                defaults: Some(native_definition_defaults(&passed.defaults)),
                problems: None,
            }),
            Err(invalid) => Envelope::Value(NativeCheckOutcome {
                ok: false,
                definitions: None,
                builders_run: None,
                findings: None,
                defaults: None,
                problems: Some(native_check_problems(invalid.problems.problems())),
            }),
        }
    })
}

fn build_check_only_app_code(
    task_names: &[String],
    blocking_task_names: &[String],
    db_step_names: &[String],
    durable_keys: &[String],
    graph_keys: &[String],
) -> AppCode {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    use perennial_core::host::{
        AsyncTaskFn, BlockingTaskFn, BuiltInTaskCode, ChildStartHook, DatabaseStepBody,
        DatabaseStepBodyError, DatabaseStepFuture, DatabaseStepTx, DurableBody, DurableBodyFuture,
        DurableContextHandle, GraphBuildContext, GraphBuildUserError, GraphTextBuilder,
        GraphTextFuture, HostBodyEnd, OperationalCode, RawTaskResult, RegisteredTask, TaskError,
        TaskErrorCode, TaskErrorKind, TaskMetadata, TextGraphBuilder, WorkflowCodeKey,
    };
    use perennial_core::refusal::RegisteredName;

    struct CheckStubTask;
    impl AsyncTaskFn for CheckStubTask {
        fn execute(
            &self,
            _args: Vec<u8>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = RawTaskResult> + Send + '_>>
        {
            Box::pin(async {
                RawTaskResult::Err(TaskError {
                    exception: None,
                    error_code: TaskErrorCode::BuiltIn(BuiltInTaskCode::Operational(
                        OperationalCode::UnhandledException,
                    )),
                    data: None,
                    message: Some("check-only stub cannot execute".to_owned()),
                    kind: TaskErrorKind::Plain,
                })
            })
        }
    }

    struct CheckStubBlockingTask;
    impl BlockingTaskFn for CheckStubBlockingTask {
        fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
            RawTaskResult::Err(TaskError {
                exception: None,
                error_code: TaskErrorCode::BuiltIn(BuiltInTaskCode::Operational(
                    OperationalCode::UnhandledException,
                )),
                data: None,
                message: Some("check-only stub cannot execute".to_owned()),
                kind: TaskErrorKind::Plain,
            })
        }
    }

    struct CheckStubDbStep;
    impl DatabaseStepBody for CheckStubDbStep {
        fn run<'a, 'tx>(
            &self,
            _tx: DatabaseStepTx<'a, 'tx>,
            _plain_input: Vec<u8>,
        ) -> DatabaseStepFuture<'a> {
            Box::pin(async {
                Err(DatabaseStepBodyError::Unhandled(
                    "check-only stub cannot execute".to_owned(),
                ))
            })
        }
    }

    struct CheckStubDurable;
    impl DurableBody for CheckStubDurable {
        fn run(&self, context: DurableContextHandle) -> DurableBodyFuture {
            Box::pin(async move {
                context
                    .settle_body_end(HostBodyEnd::Raised {
                        error_type: perennial_core::refusal::BoundedText::new("CheckOnly"),
                        message: perennial_core::refusal::BoundedText::new(
                            "check-only stub cannot execute",
                        ),
                    })
                    .await
            })
        }
    }

    struct CheckStubGraph;
    impl GraphTextBuilder for CheckStubGraph {
        fn build_text<'a>(&'a self, _ctx: &'a GraphBuildContext) -> GraphTextFuture<'a> {
            Box::pin(async {
                Err(GraphBuildUserError::new("check-only stub cannot execute").into())
            })
        }
    }

    let mut tasks = TaskRegistry::new();
    let blocking: BTreeSet<&str> = blocking_task_names.iter().map(String::as_str).collect();
    for name in task_names {
        let registered = if blocking.contains(name.as_str()) {
            RegisteredTask::Blocking {
                task: Arc::new(CheckStubBlockingTask),
                metadata: TaskMetadata::default(),
            }
        } else {
            RegisteredTask::Async {
                task: Arc::new(CheckStubTask),
                metadata: TaskMetadata::default(),
            }
        };
        let _ignored = tasks.register(name.clone(), registered);
    }
    let mut database_steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    for name in db_step_names {
        if let Ok(reg_name) = RegisteredName::new(name.clone()) {
            let _prev = database_steps.insert(reg_name, Arc::new(CheckStubDbStep));
        }
    }
    let mut workflows = WorkflowCode::new();
    for key_str in durable_keys {
        if let Some((name, version)) = parse_workflow_key(key_str) {
            if let Ok(reg_name) = RegisteredName::new(name) {
                let _ignored = workflows.register_durable(
                    WorkflowCodeKey {
                        name: reg_name,
                        version,
                    },
                    Arc::new(CheckStubDurable),
                );
            }
        }
    }
    for key_str in graph_keys {
        if let Some((name, version)) = parse_workflow_key(key_str) {
            if let Ok(reg_name) = RegisteredName::new(name) {
                let key = WorkflowCodeKey {
                    name: reg_name,
                    version,
                };
                let _ignored =
                    workflows.register_graph(&key, Arc::new(TextGraphBuilder(CheckStubGraph)));
            }
        }
    }
    AppCode::new(AppCodeParts {
        tasks,
        database_steps,
        workflows,
        codec: AppCodec::PlainValues,
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
    })
}

/// The name and the version of a registered key `"name@version"`, or none
/// when the version is no number or outside the code key: such a version
/// registers no code (`crate::declared_number::code_key_version`). Pure.
fn parse_workflow_key(text: &str) -> Option<(String, perennial_core::host::WorkflowVersionNumber)> {
    let (name, version_text) = text.rsplit_once('@')?;
    let version = serde_json::from_str::<crate::declared_number::WideNumber>(version_text).ok()?;
    let version = crate::declared_number::code_key_version(&version.declared())?;
    Some((name.to_owned(), version))
}

#[napi(ts_return_type = "Promise<NativeEnvelope<NativeResetOutcome>>")]
pub fn reset_installation_async<'env>(
    env: &'env Env,
    database_config_json: String,
    current_id: String,
) -> napi::Result<Object<'env>> {
    spawn_operation(
        env,
        "reset_installation_async",
        CallKind::Write,
        move |_core| async move {
            let settings = match parse_database_settings_json(&database_config_json) {
                Ok(s) => s,
                Err(message) => {
                    return NativeResetOutcome {
                        kind: "FAILED".to_owned(),
                        previous: None,
                        current: None,
                        stored: None,
                        message: Some(message),
                    };
                }
            };
            let inputs = match ConnectInputs::parse(&settings, PoolProfile::Producer) {
                Ok(i) => i,
                Err(err) => {
                    return NativeResetOutcome {
                        kind: "FAILED".to_owned(),
                        previous: None,
                        current: None,
                        stored: None,
                        message: Some(err.to_string()),
                    };
                }
            };
            let Ok(uuid) = Uuid::parse_str(&current_id) else {
                return NativeResetOutcome {
                    kind: "FAILED".to_owned(),
                    previous: None,
                    current: None,
                    stored: None,
                    message: Some(format!("invalid installation UUID {current_id:?}")),
                };
            };
            match reset_installation(
                &inputs,
                InstallationId::from_uuid(uuid),
                ClientFamily::TypeScript,
            )
            .await
            {
                Ok(InstallationReset::Reset { previous, current }) => NativeResetOutcome {
                    kind: "RESET".to_owned(),
                    previous: Some(previous.as_uuid().to_string()),
                    current: Some(current.as_uuid().to_string()),
                    stored: None,
                    message: None,
                },
                Ok(InstallationReset::CurrentDiffers { stored }) => NativeResetOutcome {
                    kind: "CURRENT_DIFFERS".to_owned(),
                    previous: None,
                    current: None,
                    stored: Some(stored.as_uuid().to_string()),
                    message: None,
                },
                Ok(InstallationReset::NotRecorded) => NativeResetOutcome {
                    kind: "NOT_RECORDED".to_owned(),
                    previous: None,
                    current: None,
                    stored: None,
                    message: None,
                },
                Ok(InstallationReset::NoInstallationTable) => NativeResetOutcome {
                    kind: "NO_INSTALLATION_TABLE".to_owned(),
                    previous: None,
                    current: None,
                    stored: None,
                    message: None,
                },
                Err(err) => {
                    let kind = match err.state_after() {
                        ResetAfterFailure::NothingChanged => "FAILED",
                        ResetAfterFailure::MayHaveCommitted => "OUTCOME_UNKNOWN",
                    };
                    let code = err.code();
                    let message = match code {
                        Some(code) => format!("{code}: {err}"),
                        None => err.to_string(),
                    };
                    NativeResetOutcome {
                        kind: kind.to_owned(),
                        previous: None,
                        current: None,
                        stored: None,
                        message: Some(message),
                    }
                }
            }
        },
    )
}
