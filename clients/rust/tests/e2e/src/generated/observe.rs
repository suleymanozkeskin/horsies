//! The observation of a driven case: the JSON forms the Python checker reads.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::{
    AttemptEnd, AttemptFacts, Client, DurableRunRef, EncodedError, EncodedErrorData, EncodedValue,
    EndHooksReadAnswer, GraphRunRef, HistoryRow, PageRequest, PublishedReadAnswer, Reason,
    RunFilter, RunId, RunSummary, StepFacts, TaskRunFacts, TaskRunId, TaskRunRef, TaskRunState,
    TaskRunStateCode, WaitAnswer, WaitError, WorkflowForm, WorkflowRef as WorkflowRefTrait,
    WorkflowRunEndCause, WorkflowRunEvent, WorkflowRunFacts, WorkflowRunId, WorkflowRunState,
    WorkflowRunSummary, sets::TaskRunEndReason,
};
use serde_json::{Map, Value, json};

use crate::generated::case_model::{Case, Run, Stmt, iter_runs, parse_run};
use crate::generated::driver::Driven;
use crate::generated::ledger_gen;
use crate::generated::logs;
use crate::generated::palette::PaletteOps;
use crate::generated::palette_types::{GEN_PUBLISHED, GenError, PaletteNodeValue, RunIn};
use crate::generated::views::{ReasonView, unmodelled, view_of_gen_error};

const PAGE_SIZE: u32 = 1000;
const PAGE_BOUND: usize = 100;
const SCHEMA_VERSION: i64 = 1;
const GEN_VERSION: i64 = 10;

#[derive(Debug, Clone)]
pub struct ObserveFailure {
    pub call: String,
    pub detail: String,
}

impl ObserveFailure {
    fn new(call: &str, detail: impl Into<String>) -> ObserveFailure {
        ObserveFailure {
            call: call.to_owned(),
            detail: detail.into(),
        }
    }
}

impl std::fmt::Display for ObserveFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.call, self.detail)
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Catch a Rust client defect (a panic with PerennialDefect) as a defect record.
// ---------------------------------------------------------------------------------------------------------------------

fn defect_text(payload: Box<dyn Any + Send>) -> String {
    match payload.downcast::<perennial::PerennialDefect>() {
        Ok(defect) => defect.to_string(),
        Err(other) => match other.downcast::<String>() {
            Ok(text) => *text,
            Err(other) => match other.downcast::<&'static str>() {
                Ok(text) => (*text).to_owned(),
                Err(_) => "unknown panic".to_owned(),
            },
        },
    }
}

struct Caught<F> {
    inner: Pin<Box<F>>,
}

impl<F: Future> Future for Caught<F> {
    type Output = Result<F::Output, String>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.inner.as_mut().poll(cx)
        })) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(value)) => Poll::Ready(Ok(value)),
            Err(payload) => Poll::Ready(Err(defect_text(payload))),
        }
    }
}

pub async fn captured<T>(future: impl Future<Output = T>) -> Result<T, String> {
    Caught {
        inner: Box::pin(future),
    }
    .await
}

// ---------------------------------------------------------------------------------------------------------------------
// Run indexing
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum HandleKind {
    Durable,
    Graph,
    Task,
}

#[derive(Clone)]
pub enum PaletteRef {
    Durable(DurableRunRef<RunIn, PaletteNodeValue, GenError>),
    Graph(GraphRunRef<RunIn, PaletteNodeValue>),
}

impl PaletteRef {
    pub fn id(&self) -> &WorkflowRunId {
        match self {
            PaletteRef::Durable(reference) => reference.id(),
            PaletteRef::Graph(reference) => reference.id(),
        }
    }
}

#[derive(Clone)]
pub struct RunHandle {
    pub path: String,
    pub kind: HandleKind,
    pub name: String,
    pub workflow_ref: Option<PaletteRef>,
    pub task_id: Option<TaskRunId>,
    pub maker: Option<String>,
    pub workflow_version: u16,
}

impl RunHandle {
    pub fn task_ref(&self) -> TaskRunRef<EncodedValue, EncodedValue, EncodedError> {
        TaskRunRef::of_id(self.task_id.clone().expect("a task handle"))
    }

    fn kind_text(&self) -> &'static str {
        match self.kind {
            HandleKind::Durable => "durable",
            HandleKind::Graph => "graph",
            HandleKind::Task => "task",
        }
    }
}

async fn list_pages(
    app: &Client,
    filter: impl Into<RunFilter>,
) -> Result<Vec<RunSummary>, ObserveFailure> {
    let filter = filter.into();
    let mut items = Vec::new();
    let mut page = PageRequest::first(PAGE_SIZE);
    for _ in 0..PAGE_BOUND {
        let found = app
            .ops()
            .list_runs(filter.clone(), page)
            .await
            .map_err(|reason| ObserveFailure::new("ops.list_runs", format!("{reason:?}")))?;
        items.extend(found.items);
        match found.next_page {
            None => return Ok(items),
            Some(cursor) => page = PageRequest::after(cursor, PAGE_SIZE),
        }
    }
    Err(ObserveFailure::new(
        "ops.list_runs",
        format!("more than {PAGE_BOUND} pages"),
    ))
}

fn workflow_ref_of(ops: &PaletteOps, summary: &WorkflowRunSummary) -> PaletteRef {
    match summary.form {
        WorkflowForm::Graph => PaletteRef::Graph((ops.graph_ref)(summary.run_id.clone())),
        WorkflowForm::DurableFunction => match summary.workflow_version {
            1 => PaletteRef::Durable((ops.durable_v1_ref)(summary.run_id.clone())),
            2 => PaletteRef::Durable((ops.durable_v2_ref)(summary.run_id.clone())),
            other => panic!("a gen_durable of version {other}"),
        },
    }
}

async fn path_of_workflow(
    app: &Client,
    reference: &PaletteRef,
    ops: &PaletteOps,
) -> Result<String, ObserveFailure> {
    let input = match reference {
        PaletteRef::Durable(run) => app
            .input(run)
            .await
            .map_err(|reason| ObserveFailure::new("app.input", format!("{reason:?}")))?,
        PaletteRef::Graph(run) => app
            .input(run)
            .await
            .map_err(|reason| ObserveFailure::new("app.input", format!("{reason:?}")))?,
    };
    let _ = ops;
    let run = parse_run(&input.text).map_err(|cause| ObserveFailure::new("parse_run", cause))?;
    Ok(run.path().to_owned())
}

async fn path_of_task(
    app: &Client,
    task_ref: &TaskRunRef<EncodedValue, EncodedValue, EncodedError>,
) -> Result<String, ObserveFailure> {
    let read = app
        .input(task_ref)
        .await
        .map_err(|reason| ObserveFailure::new("app.input", format!("{reason:?}")))?;
    let value: Value = serde_json::from_str(&read.text)
        .map_err(|cause| ObserveFailure::new("parse task input", cause.to_string()))?;
    let Some(path) = value.get("path").and_then(Value::as_str) else {
        return Err(ObserveFailure::new(
            "task input",
            format!("the input of a task run has no path: {}", read.text),
        ));
    };
    Ok(path.to_owned())
}

enum PassResult {
    Indexed(BTreeMap<String, RunHandle>),
    Failure(ObserveFailure),
    Restart,
}

async fn index_pass(
    app: &Client,
    ops: &PaletteOps,
    snapshots: &(
        Vec<logs::ReadRecord>,
        Vec<logs::SendRecord>,
        Vec<logs::StartRecord>,
        Vec<logs::HookRecord>,
    ),
) -> PassResult {
    let (_, sends, starts, hooks) = snapshots;
    // The ended runs are read last: a run that ends between the lists is in two of them, and its ended row counts.
    let mut listed: BTreeMap<String, RunSummary> = BTreeMap::new();
    for filter in [
        RunFilter::from(RunFilter::open_workflow_runs()),
        RunFilter::quarantined_workflow_runs().into(),
        RunFilter::ended_workflow_runs(perennial::ChildRuns::Included).into(),
    ] {
        match list_pages(app, filter).await {
            Ok(items) => {
                listed.extend(items.into_iter().map(|row| (row.run_id().to_string(), row)))
            }
            Err(failure) => return PassResult::Failure(failure),
        }
    }
    let mut found: BTreeMap<String, RunHandle> = BTreeMap::new();
    let mut makers: Vec<(String, PaletteRef)> = Vec::new();
    let mut path_of_run: BTreeMap<String, String> = BTreeMap::new();
    for summary in listed.into_values() {
        let RunSummary::Workflow(row) = summary else {
            continue;
        };
        let reference = workflow_ref_of(ops, &row);
        let path = match path_of_workflow(app, &reference, ops).await {
            Ok(path) => path,
            Err(failure) => return PassResult::Failure(failure),
        };
        let kind = if row.form == WorkflowForm::Graph {
            HandleKind::Graph
        } else {
            HandleKind::Durable
        };
        found.insert(
            path.clone(),
            RunHandle {
                path: path.clone(),
                kind,
                name: row.name.clone(),
                workflow_ref: Some(reference.clone()),
                task_id: None,
                maker: None,
                workflow_version: row.workflow_version,
            },
        );
        path_of_run.insert(row.run_id.to_string(), path.clone());
        makers.push((path, reference));
    }
    for sent in sends {
        if found.contains_key(&sent.work_path) {
            continue;
        }
        let id = sent
            .run_id
            .parse::<TaskRunId>()
            .unwrap_or_else(|cause| panic!("a sent run id: {cause:?}"));
        found.insert(
            sent.work_path.clone(),
            RunHandle {
                path: sent.work_path.clone(),
                kind: HandleKind::Task,
                name: sent.task_name.clone(),
                workflow_ref: None,
                task_id: Some(id),
                maker: Some(sent.sender.clone()),
                workflow_version: 0,
            },
        );
    }
    for (maker, reference) in &makers {
        let steps = match reference {
            PaletteRef::Durable(run) => list_pages(app, RunFilter::steps_of(run)).await,
            PaletteRef::Graph(run) => list_pages(app, RunFilter::steps_of(run)).await,
        };
        let steps = match steps {
            Ok(items) => items,
            Err(failure) => return PassResult::Failure(failure),
        };
        for summary in steps {
            let RunSummary::Task(row) = summary else {
                continue;
            };
            let task_ref =
                TaskRunRef::<EncodedValue, EncodedValue, EncodedError>::of_id(row.run_id.clone());
            let path = match path_of_task(app, &task_ref).await {
                Ok(path) => path,
                Err(failure) => return PassResult::Failure(failure),
            };
            found.insert(
                path.clone(),
                RunHandle {
                    path,
                    kind: HandleKind::Task,
                    name: row.name.clone(),
                    workflow_ref: None,
                    task_id: Some(row.run_id.clone()),
                    maker: Some(maker.clone()),
                    workflow_version: 0,
                },
            );
        }
        let children = match reference {
            PaletteRef::Durable(run) => list_pages(app, RunFilter::children_of(run)).await,
            PaletteRef::Graph(run) => list_pages(app, RunFilter::children_of(run)).await,
        };
        let children = match children {
            Ok(items) => items,
            Err(failure) => return PassResult::Failure(failure),
        };
        for item in children {
            let RunSummary::Workflow(child) = item else {
                continue;
            };
            let Some(path) = path_of_run.get(&child.run_id.to_string()) else {
                return PassResult::Restart;
            };
            if let Some(handle) = found.get_mut(path) {
                handle.maker = Some(maker.clone());
            }
        }
    }
    for started in starts {
        if let Some(handle) = found.get_mut(&started.child_path) {
            handle.maker = Some(started.sender.clone());
        }
    }
    for hook in hooks {
        found.entry(hook.path.clone()).or_insert_with(|| {
            let id = hook
                .run_id
                .parse::<TaskRunId>()
                .unwrap_or_else(|cause| panic!("a hook run id: {cause:?}"));
            RunHandle {
                path: hook.path.clone(),
                kind: HandleKind::Task,
                name: "gen_hook_task".to_owned(),
                workflow_ref: None,
                task_id: Some(id),
                maker: Some(hook.subject.clone()),
                workflow_version: 0,
            }
        });
    }
    // Discover hook task runs through app.step_end_hooks for every workflow run.
    for (_, reference) in &makers {
        let steps = match reference {
            PaletteRef::Durable(run) => steps_of(app, run).await,
            PaletteRef::Graph(run) => steps_of(app, run).await,
        };
        for (number, node) in steps {
            let ids: Vec<RunId> = match reference {
                PaletteRef::Durable(run) => {
                    let Some(step) = number else { continue };
                    match captured(app.step_end_hooks(run, step)).await {
                        Ok(Ok(EndHooksReadAnswer::Found(ids))) => ids,
                        _ => continue,
                    }
                }
                PaletteRef::Graph(run) => {
                    let Some(node) = node else { continue };
                    match captured(app.step_end_hooks(run, node)).await {
                        Ok(Ok(EndHooksReadAnswer::Found(ids))) => ids,
                        _ => continue,
                    }
                }
            };
            for id in ids {
                let RunId::Task(task_id) = id else { continue };
                let task_ref =
                    TaskRunRef::<EncodedValue, EncodedValue, EncodedError>::of_id(task_id.clone());
                let Ok(read) = captured(app.input(&task_ref)).await else {
                    continue;
                };
                let Ok(read) = read else { continue };
                let Ok(data) = serde_json::from_str::<Value>(&read.text) else {
                    continue;
                };
                let Some(subject) = first_path(&data) else {
                    continue;
                };
                let path = format!("{subject}.hook");
                found.entry(path.clone()).or_insert_with(|| RunHandle {
                    path,
                    kind: HandleKind::Task,
                    name: "gen_hook_task".to_owned(),
                    workflow_ref: None,
                    task_id: Some(task_id),
                    maker: Some(subject),
                    workflow_version: 0,
                });
            }
        }
    }
    PassResult::Indexed(found)
}

fn first_path(value: &Value) -> Option<String> {
    match value {
        Value::Object(map) => {
            if let Some(path) = map.get("path").and_then(Value::as_str) {
                return Some(path.to_owned());
            }
            for item in map.values() {
                if let Some(found) = first_path(item) {
                    return Some(found);
                }
            }
            None
        }
        Value::Array(items) => items.iter().find_map(first_path),
        _ => None,
    }
}

async fn steps_of<W: WorkflowRefTrait>(
    app: &Client,
    reference: &W,
) -> Vec<(Option<u32>, Option<String>)> {
    let mut listed = Vec::new();
    let mut page = PageRequest::first(PAGE_SIZE);
    for _ in 0..PAGE_BOUND {
        let Ok(found) = app.steps(reference, page).await else {
            return listed;
        };
        for step in found.items {
            let state = match &step {
                StepFacts::Open(open) => {
                    let _ = open;
                    Some((Some(step.number()), step.node().map(str::to_owned)))
                }
                StepFacts::Ended(_) | StepFacts::Skipped(_) | StepFacts::KeptRunning(_) => {
                    Some((Some(step.number()), step.node().map(str::to_owned)))
                }
            };
            if let Some(item) = state {
                listed.push(item);
            }
        }
        match found.next_page {
            None => return listed,
            Some(cursor) => page = PageRequest::after(cursor, PAGE_SIZE),
        }
    }
    listed
}

pub async fn index_runs(
    app: &Client,
    ops: &PaletteOps,
) -> Result<BTreeMap<String, RunHandle>, ObserveFailure> {
    let snapshots = logs::snapshots();
    for _ in 0..=41usize {
        match index_pass(app, ops, &snapshots).await {
            PassResult::Indexed(found) => return Ok(found),
            PassResult::Failure(failure) => return Err(failure),
            PassResult::Restart => {}
        }
    }
    Err(ObserveFailure::new(
        "index_runs",
        "the set of runs changed in each of 41 passes",
    ))
}

pub async fn open_run_count(app: &Client) -> Result<usize, ObserveFailure> {
    let mut count = 0usize;
    for filter in [
        RunFilter::from(RunFilter::open_workflow_runs()),
        RunFilter::quarantined_workflow_runs().into(),
    ] {
        let found = app
            .ops()
            .list_runs(filter, PageRequest::first(PAGE_SIZE))
            .await
            .map_err(|reason| ObserveFailure::new("ops.list_runs", format!("{reason:?}")))?;
        count += found.items.len();
    }
    for filter in [
        RunFilter::open_task_runs().states(&[
            perennial::TaskRunOpenCode::Claimed,
            perennial::TaskRunOpenCode::Running,
            perennial::TaskRunOpenCode::Cancelling,
        ]),
        RunFilter::open_task_runs().states(&[perennial::TaskRunOpenCode::Waiting]),
    ] {
        let found = app
            .ops()
            .list_runs(filter, PageRequest::first(PAGE_SIZE))
            .await
            .map_err(|reason| ObserveFailure::new("ops.list_runs", format!("{reason:?}")))?;
        count += found.items.len();
    }
    Ok(count)
}

async fn history_json<W: WorkflowRefTrait>(
    app: &Client,
    reference: &W,
    path: &str,
    defects: &mut Vec<Value>,
) -> Result<Option<Vec<Value>>, ObserveFailure> {
    let mut events = Vec::new();
    let mut page = PageRequest::first(PAGE_SIZE);
    for _ in 0..PAGE_BOUND {
        let result = captured(app.history(reference, page)).await;
        let found = match result {
            Err(text) => {
                defects.push(json!({"call": "app.history", "subject": path, "text": text}));
                return Ok(None);
            }
            Ok(Ok(found)) => found,
            Ok(Err(reason)) => {
                defects.push(json!({
                    "call": "app.history",
                    "subject": path,
                    "text": format!("{reason}"),
                }));
                return Ok(None);
            }
        };
        for row in found.items {
            events.push(event_json(&row));
        }
        match found.next_page {
            None => return Ok(Some(events)),
            Some(cursor) => page = PageRequest::after(cursor, PAGE_SIZE),
        }
    }
    Err(ObserveFailure::new(
        "app.history",
        format!("more than {PAGE_BOUND} pages"),
    ))
}

async fn steps_json<W: WorkflowRefTrait>(
    app: &Client,
    reference: &W,
    path: &str,
    defects: &mut Vec<Value>,
) -> Result<Option<Vec<Value>>, ObserveFailure>
where
    W::StepsReadReason: Reason,
{
    let mut items = Vec::new();
    let mut page = PageRequest::first(PAGE_SIZE);
    for _ in 0..PAGE_BOUND {
        let result = captured(app.steps(reference, page)).await;
        let found = match result {
            Err(text) => {
                defects.push(json!({"call": "app.steps", "subject": path, "text": text}));
                return Ok(None);
            }
            Ok(Ok(found)) => found,
            Ok(Err(reason)) => {
                let code = reason.code().text();
                if code == "GRAPH_NOT_BUILT_YET" {
                    return Ok(Some(items));
                }
                let text = match reason.detail() {
                    Some(detail) => format!("DeployError {code}: {detail}"),
                    None => format!("DeployError {code}"),
                };
                defects.push(json!({"call": "app.steps", "subject": path, "text": text}));
                return Ok(None);
            }
        };
        for step in found.items {
            items.push(step_json(&step));
        }
        match found.next_page {
            None => return Ok(Some(items)),
            Some(cursor) => page = PageRequest::after(cursor, PAGE_SIZE),
        }
    }
    Err(ObserveFailure::new(
        "app.steps",
        format!("more than {PAGE_BOUND} pages"),
    ))
}

fn screaming(debug: &str) -> String {
    let chars: Vec<char> = debug.chars().collect();
    let mut out = String::new();
    for (index, ch) in chars.iter().copied().enumerate() {
        if ch.is_ascii_uppercase() && index > 0 {
            let prev = chars[index - 1];
            let next = chars.get(index + 1).copied();
            if prev.is_ascii_lowercase()
                || prev.is_ascii_digit()
                || (prev.is_ascii_uppercase() && next.is_some_and(|c| c.is_ascii_lowercase()))
            {
                out.push('_');
            }
        }
        out.push(ch.to_ascii_uppercase());
    }
    out
}

fn workflow_end_cause_json(cause: &Option<WorkflowRunEndCause>) -> Value {
    let Some(cause) = cause else {
        return Value::Null;
    };
    match cause {
        WorkflowRunEndCause::BuiltIn(code) => json!(code.text()),
        WorkflowRunEndCause::Failure(failure) => json!(screaming(&format!("{failure:?}"))),
        WorkflowRunEndCause::Cancel(cause) => json!(cause.text()),
        WorkflowRunEndCause::Deadline(cause) => json!(cause.text()),
        WorkflowRunEndCause::DeclaredError(_) => json!("DeclaredErrorCode"),
    }
}

fn event_json(row: &HistoryRow) -> Value {
    match &row.event {
        WorkflowRunEvent::Started {
            workflow_name,
            workflow_version,
            ..
        } => json!({
            "event": "WorkflowRunStarted",
            "workflow_name": workflow_name,
            "workflow_version": workflow_version,
        }),
        WorkflowRunEvent::Ended { end, cause, .. } => json!({
            "event": "WorkflowRunEnded",
            "end": screaming(&format!("{end:?}")),
            "cause": workflow_end_cause_json(cause),
        }),
        WorkflowRunEvent::SignalAccepted {
            signal, delivery, ..
        } => json!({
            "event": "SignalAccepted",
            "signal": signal,
            "delivery": screaming(&format!("{delivery:?}")),
        }),
        WorkflowRunEvent::SignalConsumed { signal, step, .. } => json!({
            "event": "SignalConsumed",
            "signal": signal,
            "step": step,
        }),
        WorkflowRunEvent::SignalNotConsumedAtEnd { signal, .. } => json!({
            "event": "SignalNotConsumedAtEnd",
            "signal": signal,
        }),
        WorkflowRunEvent::WakeUpEnded {
            steps_recorded,
            ended_how,
            exit_kind,
            exit_value,
            generation,
            ..
        } => json!({
            "event": "WakeUpEnded",
            "steps_recorded": steps_recorded,
            "ended_how": screaming(&format!("{ended_how:?}")),
            "exit_kind": exit_kind.as_ref().map(|kind| screaming(&format!("{kind:?}"))),
            "exit_value": exit_value,
            "generation": generation,
        }),
        WorkflowRunEvent::StateChanged { state, cause, .. } => json!({
            "event": "WorkflowRunStateChanged",
            "state": screaming(&format!("{state:?}")),
            "cause": screaming(&format!("{cause:?}")),
        }),
        WorkflowRunEvent::Quarantined { reason, .. } => json!({
            "event": "WorkflowRunQuarantined",
            "reason": screaming(&format!("{reason:?}")),
        }),
        WorkflowRunEvent::CommandApplied {
            command, reason, ..
        } => json!({
            "event": "CommandApplied",
            "command": screaming(&format!("{command:?}")),
            "reason": reason,
        }),
        WorkflowRunEvent::EndRequested { reason, .. } => json!({
            "event": "EndRequested",
            "reason": crate::history_capture::end_request_reason_json(reason),
        }),
        WorkflowRunEvent::EndHookNotStarted {
            step, hook, code, ..
        } => json!({
            "event": "EndHookNotStarted",
            "step": step,
            "hook": hook,
            "code": screaming(&format!("{code:?}")),
        }),
        WorkflowRunEvent::ChildStepKeptRunning { step, .. } => json!({
            "event": "ChildStepKeptRunning",
            "step": step,
        }),
        WorkflowRunEvent::StepRecorded {
            step, kind, state, ..
        } => json!({
            "event": "StepRecorded",
            "step": step,
            "kind": screaming(&format!("{kind:?}")),
            "state": screaming(&format!("{state:?}")),
        }),
        WorkflowRunEvent::DuplicateInboxItemDropped { item_kind, .. } => json!({
            "event": "DuplicateInboxItemDropped",
            "item_kind": screaming(&format!("{item_kind:?}")),
        }),
        WorkflowRunEvent::VersionMoved { version, .. } => json!({
            "event": "VersionMoved",
            "version": version,
        }),
        WorkflowRunEvent::VersionMoveRefused {
            version, detail, ..
        } => json!({
            "event": "VersionMoveRefused",
            "version": version,
            "detail": detail,
        }),
    }
}

fn step_json(step: &StepFacts) -> Value {
    let kind = screaming(&format!("{:?}", step.kind()));
    let number = step.number();
    let node = step.node();
    match step {
        StepFacts::Open(open) => json!({
            "event": "StepOpen",
            "number": number,
            "node": node,
            "kind": kind,
            "state": screaming(&format!("{:?}", open.state)),
        }),
        StepFacts::Ended(ended) => json!({
            "event": "StepEnded",
            "number": number,
            "node": node,
            "kind": kind,
            "end": screaming(&format!("{:?}", ended.end)),
        }),
        StepFacts::Skipped(_) => json!({
            "event": "StepSkipped",
            "number": number,
            "node": node,
            "kind": kind,
            "state": "SKIPPED",
        }),
        StepFacts::KeptRunning(_) => json!({
            "event": "StepKeptRunning",
            "number": number,
            "node": node,
            "kind": kind,
            "state": "KEPT_RUNNING",
        }),
    }
}

fn workflow_state_json(state: &WorkflowRunFacts) -> Value {
    let (name, end) = match &state.state {
        WorkflowRunState::Open(_) => ("WorkflowRunOpen", None),
        WorkflowRunState::Paused(_) => ("WorkflowRunPaused", None),
        WorkflowRunState::Quarantined(_) => ("WorkflowRunQuarantined", None),
        WorkflowRunState::QuarantinedWhilePaused(_) => ("WorkflowRunQuarantinedWhilePaused", None),
        WorkflowRunState::Ended(ended) => ("RunEnded", Some(ended.end)),
    };
    match end {
        Some(end) => json!({"state": name, "end": screaming(&format!("{end:?}"))}),
        None => json!({"state": name}),
    }
}

fn task_state_json(state: &TaskRunFacts) -> Value {
    match &state.state {
        TaskRunState::Open(_) => json!({"state": "TaskRunOpen"}),
        TaskRunState::Ended(ended) => json!({
            "state": "RunEnded",
            "end": screaming(&format!("{:?}", ended.end)),
        }),
    }
}

fn attempt_json(attempt: &AttemptFacts) -> Value {
    let number = attempt.number();
    match attempt {
        AttemptFacts::Open(_) => json!({"n": number, "end": "open"}),
        AttemptFacts::ReleasedAtDrain(_) => json!({"n": number, "end": "open"}),
        AttemptFacts::Ended(ended) => match &ended.end {
            AttemptEnd::Completed { .. } => json!({"n": number, "end": "completed"}),
            AttemptEnd::Failed { error, .. } => {
                let code = error_code_of_encoded(error);
                json!({"n": number, "end": "failed", "error_code": code})
            }
            AttemptEnd::EndedByEngine { code, .. } => {
                json!({"n": number, "end": "ended_by_engine", "code": code.text()})
            }
            AttemptEnd::Cancelled { cause, .. } => {
                json!({"n": number, "end": "cancelled", "cause": cause.text()})
            }
        },
    }
}

fn error_code_of_encoded(error: &EncodedError) -> String {
    if error.code == "GEN_ERROR"
        && let EncodedErrorData::Encoded(encoded) = &error.data
        && let Ok(data) = serde_json::from_str::<Value>(&encoded.text)
        && let Some(code) = data.get("error_code").and_then(Value::as_str)
    {
        return code.to_owned();
    }
    error.code.clone()
}

fn view_of_encoded_error(error: &EncodedError) -> Value {
    if error.code == "GEN_ERROR"
        && let EncodedErrorData::Encoded(encoded) = &error.data
        && let Ok(data) = serde_json::from_str::<Value>(&encoded.text)
        && let Some(code) = data.get("error_code").and_then(Value::as_str)
    {
        return json!({"class": "declared_error", "code": code});
    }
    unmodelled("EncodedError", &format!("{:?}", error))
}

fn value_json_palette(value: &PaletteNodeValue) -> Value {
    match value {
        PaletteNodeValue::WorkOut { path } => json!({"path": path}),
        PaletteNodeValue::RunSummary { path, entries } => {
            let parsed: Vec<Value> = entries
                .iter()
                .map(|entry| serde_json::from_str::<Value>(entry).unwrap_or(Value::Null))
                .collect();
            json!({"path": path, "entries": parsed})
        }
        PaletteNodeValue::GenNote { text } => json!(text),
        PaletteNodeValue::GenTight { word } => json!(word),
        PaletteNodeValue::GenAsk { question } => json!(question),
    }
}

fn value_json_durable(value: &PaletteNodeValue) -> Value {
    value_json_palette(value)
}

fn end_cancelled_or_failed(view: Value) -> Value {
    if view.get("class").and_then(Value::as_str) == Some("cancelled") {
        if let Some(cause) = view.get("cause").and_then(Value::as_str) {
            if cause == "parent_ended" || cause == "operator" {
                return json!({"end": "CANCELLED", "cause": cause});
            }
            return json!({
                "end": "CANCELLED",
                "cause": unmodelled("NotCompleted", &format!("cancelled {cause}")),
            });
        }
        return json!({
            "end": "CANCELLED",
            "cause": unmodelled("NotCompleted", "cancelled"),
        });
    }
    json!({"end": "FAILED", "view": view})
}

type EncodedWaitResult = Result<
    Result<WaitAnswer<EncodedValue, TaskRunStateCode>, WaitError<EncodedError, TaskRunEndReason>>,
    String,
>;

fn task_view_of_encoded_wait(
    result: EncodedWaitResult,
    path: &str,
    defects: &mut Vec<Value>,
) -> (Value, Value) {
    match result {
        Err(text) => {
            defects.push(json!({"call": "app.wait", "subject": path, "text": text}));
            (json!({"end": "UNREADABLE"}), json!({"class": "unreadable"}))
        }
        Ok(Ok(WaitAnswer::Completed(encoded))) => {
            let value: Value = serde_json::from_str(&encoded.text).unwrap_or(Value::Null);
            (
                json!({"end": "COMPLETED", "value": value}),
                json!({"class": "completed"}),
            )
        }
        Ok(Ok(WaitAnswer::StillOpen(_))) => (json!({"end": "OPEN"}), json!({"class": "open"})),
        Ok(Err(WaitError::Failed(error))) => {
            let view = view_of_encoded_error(&error);
            (json!({"end": "FAILED", "view": view}), view)
        }
        Ok(Err(WaitError::NotCompleted(not_completed))) => {
            let view = not_completed.reason.view();
            (end_cancelled_or_failed(view.clone()), view)
        }
        Ok(Err(WaitError::NotRead(reason))) => {
            let view = unmodelled("NotRead", &format!("{reason:?}"));
            (json!({"end": "FAILED", "view": view}), view)
        }
    }
}

async fn observe_task(
    app: &Client,
    handle: &RunHandle,
    defects: &mut Vec<Value>,
    first_begins: &mut BTreeMap<String, DateTime<Utc>>,
) -> Result<Value, ObserveFailure> {
    let task_ref = handle.task_ref();
    let wait = captured(app.wait(&task_ref, Duration::ZERO)).await;
    let (end, view) = task_view_of_encoded_wait(wait, &handle.path, defects);
    let attempts_result = captured(app.attempts(&task_ref)).await;
    let attempts = match attempts_result {
        Err(text) => {
            defects.push(json!({"call": "app.attempts", "subject": handle.path, "text": text}));
            Value::Null
        }
        Ok(Ok(list)) => {
            for attempt in &list {
                if attempt.number() == 1
                    && let Some(began_at) = attempt.began_at()
                {
                    first_begins.insert(handle.path.clone(), began_at);
                }
            }
            Value::Array(list.iter().map(attempt_json).collect())
        }
        Ok(Err(reason)) => {
            return Err(ObserveFailure::new("app.attempts", format!("{reason:?}")));
        }
    };
    let state_result = captured(app.state(&task_ref)).await;
    let state = match state_result {
        Err(text) => {
            defects.push(json!({"call": "app.state", "subject": handle.path, "text": text}));
            Value::Null
        }
        Ok(Ok(state)) => task_state_json(&state),
        Ok(Err(reason)) => {
            defects.push(json!({
                "call": "app.state",
                "subject": handle.path,
                "text": format!("{reason}"),
            }));
            Value::Null
        }
    };
    Ok(json!({
        "name": handle.name,
        "maker": handle.maker,
        "end": end,
        "view": view,
        "state": state,
        "attempts": attempts,
    }))
}

async fn observe_workflow(
    app: &Client,
    handle: &RunHandle,
    defects: &mut Vec<Value>,
) -> Result<Value, ObserveFailure> {
    let reference = handle
        .workflow_ref
        .clone()
        .expect("a workflow handle has a workflow ref");
    let mut trail: Value = Value::Null;
    let end: Value;
    match &reference {
        PaletteRef::Durable(run) => {
            let wait = captured(app.wait(run, Duration::ZERO)).await;
            match wait {
                Err(text) => {
                    defects.push(json!({"call": "app.wait", "subject": handle.path, "text": text}));
                    end = json!({"end": "UNREADABLE"});
                }
                Ok(Ok(WaitAnswer::Completed(value))) => {
                    end = json!({"end": "COMPLETED", "value": value_json_durable(&value)});
                }
                Ok(Ok(WaitAnswer::StillOpen(_))) => {
                    end = json!({"end": "OPEN"});
                }
                Ok(Err(WaitError::Failed(error))) => {
                    let view = view_of_gen_error(&error);
                    let entries: Vec<Value> = error
                        .trail()
                        .iter()
                        .map(|entry| serde_json::from_str::<Value>(entry).unwrap_or(Value::Null))
                        .collect();
                    trail = Value::Array(entries);
                    end = json!({"end": "FAILED", "view": view});
                }
                Ok(Err(WaitError::NotCompleted(not_completed))) => {
                    let view = not_completed.reason.view();
                    end = end_cancelled_or_failed(view);
                }
                Ok(Err(WaitError::NotRead(reason))) => {
                    let view = unmodelled("NotRead", &format!("{reason:?}"));
                    end = json!({"end": "FAILED", "view": view});
                }
            }
        }
        PaletteRef::Graph(run) => {
            let wait = captured(app.wait(run, Duration::ZERO)).await;
            match wait {
                Err(text) => {
                    defects.push(json!({"call": "app.wait", "subject": handle.path, "text": text}));
                    end = json!({"end": "UNREADABLE"});
                }
                Ok(Ok(WaitAnswer::Completed(value))) => {
                    end = json!({"end": "COMPLETED", "value": value_json_palette(&value)});
                }
                Ok(Ok(WaitAnswer::StillOpen(_))) => {
                    end = json!({"end": "OPEN"});
                }
                Ok(Err(WaitError::Failed(never))) => match never {},
                Ok(Err(WaitError::NotCompleted(not_completed))) => {
                    let view = not_completed.reason.view();
                    end = end_cancelled_or_failed(view);
                }
                Ok(Err(WaitError::NotRead(reason))) => {
                    let view = unmodelled("NotRead", &format!("{reason:?}"));
                    end = json!({"end": "FAILED", "view": view});
                }
            }
        }
    }
    let history = match &reference {
        PaletteRef::Durable(run) => history_json(app, run, &handle.path, defects).await?,
        PaletteRef::Graph(run) => history_json(app, run, &handle.path, defects).await?,
    };
    let steps = match &reference {
        PaletteRef::Durable(run) => steps_json(app, run, &handle.path, defects).await?,
        PaletteRef::Graph(run) => steps_json(app, run, &handle.path, defects).await?,
    };
    let state = match &reference {
        PaletteRef::Durable(run) => {
            let read = captured(app.state(run)).await;
            match read {
                Err(text) => {
                    defects
                        .push(json!({"call": "app.state", "subject": handle.path, "text": text}));
                    Value::Null
                }
                Ok(Ok(state)) => workflow_state_json(&state),
                Ok(Err(reason)) => {
                    defects.push(json!({
                        "call": "app.state",
                        "subject": handle.path,
                        "text": format!("{reason}"),
                    }));
                    Value::Null
                }
            }
        }
        PaletteRef::Graph(run) => {
            let read = captured(app.state(run)).await;
            match read {
                Err(text) => {
                    defects
                        .push(json!({"call": "app.state", "subject": handle.path, "text": text}));
                    Value::Null
                }
                Ok(Ok(state)) => workflow_state_json(&state),
                Ok(Err(reason)) => {
                    defects.push(json!({
                        "call": "app.state",
                        "subject": handle.path,
                        "text": format!("{reason}"),
                    }));
                    Value::Null
                }
            }
        }
    };
    let published = if handle.kind == HandleKind::Graph {
        Value::Null
    } else {
        match &reference {
            PaletteRef::Durable(run) => {
                let read = captured(app.published(run, GEN_PUBLISHED)).await;
                match read {
                    Err(text) => {
                        defects.push(json!({
                            "call": "app.published",
                            "subject": handle.path,
                            "text": text,
                        }));
                        json!({"state": "UNREADABLE", "text": "None"})
                    }
                    Ok(Ok(PublishedReadAnswer::Published(value))) => {
                        json!({"state": "published", "text": value.text})
                    }
                    Ok(Ok(PublishedReadAnswer::NotPublishedYet)) => json!({"state": "none"}),
                    Ok(Err(reason)) => {
                        json!({"state": "UNREADABLE", "text": format!("{reason:?}")})
                    }
                }
            }
            PaletteRef::Graph(_) => Value::Null,
        }
    };
    Ok(json!({
        "form": handle.kind_text(),
        "name": handle.name,
        "version": handle.workflow_version,
        "maker": handle.maker,
        "end": end,
        "trail": trail,
        "state": state,
        "history": history,
        "steps": steps,
        "published": published,
    }))
}

fn reads_json() -> Value {
    let (reads, _, _, _) = logs::snapshots();
    let mut grouped: BTreeMap<(String, i64, String), Vec<String>> = BTreeMap::new();
    for record in reads {
        grouped
            .entry((record.path, record.position, record.kind))
            .or_default()
            .push(record.answer);
    }
    let mut found = Vec::new();
    for ((path, position, kind), answers) in grouped {
        let distinct: BTreeSet<&String> = answers.iter().collect();
        let record = if kind == "record" {
            answers
                .first()
                .cloned()
                .map(Value::String)
                .unwrap_or(Value::Null)
        } else {
            Value::Null
        };
        found.push(json!({
            "path": path,
            "position": position,
            "kind": kind,
            "executions": answers.len(),
            "distinct": distinct.len(),
            "record": record,
        }));
    }
    Value::Array(found)
}

fn begin_ranks_json(first_begins: &BTreeMap<String, DateTime<Utc>>) -> Value {
    let instants: BTreeSet<DateTime<Utc>> = first_begins.values().copied().collect();
    let position: BTreeMap<DateTime<Utc>, i64> = instants
        .into_iter()
        .enumerate()
        .map(|(index, instant)| (instant, i64::try_from(index).unwrap_or(0)))
        .collect();
    let mut map = Map::new();
    for (path, instant) in first_begins {
        if let Some(rank) = position.get(instant) {
            map.insert(path.clone(), json!(rank));
        }
    }
    Value::Object(map)
}

async fn ledger_json(url: &str) -> Result<Value, ObserveFailure> {
    let starts = ledger_gen::detailed_body_starts(url)
        .await
        .map_err(|cause| ObserveFailure::new("ledger", cause.to_string()))?;
    let effects = ledger_gen::effects(url)
        .await
        .map_err(|cause| ObserveFailure::new("ledger", cause.to_string()))?;
    let repeats = ledger_gen::repeats(url)
        .await
        .map_err(|cause| ObserveFailure::new("ledger", cause.to_string()))?;
    let db_rows = ledger_gen::db_rows(url)
        .await
        .map_err(|cause| ObserveFailure::new("ledger", cause.to_string()))?;
    let mut numbers: BTreeMap<String, i64> = BTreeMap::new();
    let mut next_number = 0i64;
    let mut number_of = |key: &str| -> i64 {
        if let Some(number) = numbers.get(key) {
            return *number;
        }
        let number = next_number;
        next_number += 1;
        numbers.insert(key.to_owned(), number);
        number
    };
    let starts_json: Vec<Value> = starts
        .iter()
        .map(|start| {
            let digest = start
                .input_digest
                .as_ref()
                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                .unwrap_or(Value::Null);
            json!({
                "step_kind": start.body,
                "path": start.key,
                "attempt": start.attempt,
                "operation": number_of(&start.operation_key),
                "has_run_id": start.task_run_id.is_some(),
                "input_digest": digest,
            })
        })
        .collect();
    let effects_json: Vec<Value> = effects
        .iter()
        .map(|effect| {
            json!({
                "step_kind": effect.effect,
                "path": effect.key,
                "attempt": effect.attempt,
                "operation": number_of(&effect.operation_key),
            })
        })
        .collect();
    let repeats_json: Vec<Value> = repeats
        .iter()
        .map(|repeat| {
            json!({
                "step_kind": repeat.effect,
                "path": repeat.key,
                "attempt": repeat.attempt,
                "operation": number_of(&repeat.operation_key),
            })
        })
        .collect();
    let mut rows = Map::new();
    for (key, count) in db_rows {
        rows.insert(key, json!(count));
    }
    Ok(json!({
        "starts": starts_json,
        "effects": effects_json,
        "repeats": repeats_json,
        "db_rows": Value::Object(rows),
    }))
}

fn stop_views(case: &Case, runs: &mut BTreeMap<String, Value>, works: &BTreeMap<String, Value>) {
    let specs: BTreeMap<String, crate::generated::case_model::Run> = iter_runs(&case.program)
        .into_iter()
        .filter_map(|(run, _)| match run {
            Run::Durable { path, .. } => Some((path.clone(), run.clone())),
            Run::Graph { .. } => None,
        })
        .collect();
    for run in runs.values_mut() {
        let is_completed = run
            .get("end")
            .and_then(|end| end.get("end"))
            .and_then(Value::as_str)
            == Some("COMPLETED");
        if !is_completed {
            continue;
        }
        let Some(value) = run.get_mut("end").and_then(|end| end.get_mut("value")) else {
            continue;
        };
        let Some(value_object) = value.as_object_mut() else {
            continue;
        };
        let Some(path) = value_object
            .get("path")
            .and_then(Value::as_str)
            .map(str::to_owned)
        else {
            continue;
        };
        let Some(spec) = specs.get(&path) else {
            continue;
        };
        let bodies = crate::generated::case_model::durable_bodies(spec);
        let Some(last_body) = bodies.last() else {
            continue;
        };
        let mut label_to_path: BTreeMap<String, String> = BTreeMap::new();
        for stmt in last_body.iter() {
            if let Stmt::StartStep { label, work } = stmt {
                label_to_path.insert(label.clone(), work.path.clone());
            }
        }
        let Some(entries) = value_object
            .get_mut("entries")
            .and_then(Value::as_array_mut)
        else {
            continue;
        };
        for entry in entries.iter_mut() {
            let Some(object) = entry.as_object_mut() else {
                continue;
            };
            let index = object.get("i").and_then(Value::as_i64).unwrap_or(-1);
            if index < 0 {
                continue;
            }
            let Some(stmt) = last_body.get(usize::try_from(index).unwrap_or(usize::MAX)) else {
                continue;
            };
            if let Stmt::StopSteps { labels } = stmt {
                let views: Vec<Value> = labels
                    .iter()
                    .map(|label| {
                        label_to_path
                            .get(label)
                            .and_then(|work_path| works.get(work_path))
                            .and_then(|work| work.get("view"))
                            .cloned()
                            .unwrap_or(Value::Null)
                    })
                    .collect();
                object.insert("views".to_owned(), Value::Array(views));
            }
        }
    }
}

pub async fn observe(
    case: &Case,
    app: &Client,
    ops: &PaletteOps,
    url: &str,
    driven: &Driven,
) -> Result<Value, ObserveFailure> {
    let indexed = index_runs(app, ops).await?;
    let mut runs: BTreeMap<String, Value> = BTreeMap::new();
    let mut works: BTreeMap<String, Value> = BTreeMap::new();
    let mut defects: Vec<Value> = Vec::new();
    let mut first_begins: BTreeMap<String, DateTime<Utc>> = BTreeMap::new();
    for (path, handle) in &indexed {
        if handle.kind == HandleKind::Task {
            let observed = observe_task(app, handle, &mut defects, &mut first_begins).await?;
            works.insert(path.clone(), observed);
        } else {
            let observed = observe_workflow(app, handle, &mut defects).await?;
            runs.insert(path.clone(), observed);
        }
    }
    stop_views(case, &mut runs, &works);
    let mut open_runs: Vec<String> = Vec::new();
    for map in [&runs, &works] {
        for (path, item) in map {
            if item
                .get("end")
                .and_then(|end| end.get("end"))
                .and_then(Value::as_str)
                == Some("OPEN")
            {
                open_runs.push(path.clone());
            }
        }
    }
    open_runs.sort();
    let ledger = ledger_json(url).await?;
    let windows: Vec<Value> = driven
        .windows
        .iter()
        .map(|window| {
            json!({
                "window": window.window,
                "working_steps": window.working_steps,
                "advances": window.advances,
            })
        })
        .collect();
    let faults: Vec<Value> = driven
        .faults
        .iter()
        .map(|fault| {
            json!({
                "step_index": fault.step_index,
                "point": fault.point,
                "armed_at_step": fault.armed_at_step,
                "fired_at_step": fault.fired_at_step,
                "superseded": fault.superseded,
            })
        })
        .collect();
    let events: Vec<Value> = driven
        .events
        .iter()
        .map(|event| {
            json!({
                "index": event.index,
                "window": event.window,
                "outcome": event.outcome,
                "answer": event.answer,
            })
        })
        .collect();
    let runs_map: Map<String, Value> = runs.into_iter().collect();
    let works_map: Map<String, Value> = works.into_iter().collect();
    let defects_json: Vec<Value> = defects;
    Ok(json!({
        "schema": SCHEMA_VERSION,
        "seed": case.seed,
        "gen_version": GEN_VERSION,
        "mode": case.mode.text(),
        "runtime": match case.runtime {
            crate::generated::case_model::Runtime::TestRuntime => "test_runtime",
            crate::generated::case_model::Runtime::Live => "live",
        },
        "drive": {
            "started_how": driven.started_how,
            "send_started_how": driven.send_started_how,
            "steps": driven.steps,
            "ended_all": driven.ended_all,
            "windows": windows,
        },
        "faults": faults,
        "events": events,
        "runs": Value::Object(runs_map),
        "works": Value::Object(works_map),
        "ledger": ledger,
        "begin_ranks": begin_ranks_json(&first_begins),
        "reads": reads_json(),
        "open_runs": open_runs,
        "read_defects": defects_json,
    }))
}
