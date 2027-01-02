//! Runs a generated case on live workers (design 6.3) and gives its observation.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use crate::harness::{WORKER_BOOT_BOUND, WorkerRef, Workers};
use crate::mix::kill_child;
use chrono::{DateTime, Utc};
use perennial::{
    AttemptEnd, AttemptFacts as AttemptRead, Client, Config, Database, KeyedStartOutcome,
    PageRequest, Reason, RunFilter, RunSummary, StartOutcome, TaskRunState, WakeUpEndCode,
    WorkerEntry, WorkerStateCode, WorkflowRunEvent,
};
use perennial_program_test_support::database::ScratchDatabase;
use serde_json::{Value, json};

use crate::generated::case_model::{Case, EventKind, RootStart, Run, canonical_run};
use crate::generated::driver::{
    DriveFailure, Driven, EventReport, FaultReport, WindowReport, send_event,
};
use crate::generated::ledger_gen;
use crate::generated::logs;
use crate::generated::observe::{HandleKind, PaletteRef, RunHandle, index_runs, open_run_count};
use crate::generated::palette::PaletteOps;
use crate::generated::palette_types::RunIn;

const QUIET_BOUND: Duration = Duration::from_secs(60);
const RECOVERY_BOUND: Duration = Duration::from_secs(130);
const POLL: Duration = Duration::from_millis(200);
const PAGE_SIZE: u32 = 1000;

#[derive(Debug, Clone)]
struct LiveFault {
    case_index: usize,
    point: String,
    path: String,
    form: String,
    stage: String,
}

#[derive(Debug)]
struct LivePlan {
    faults: Vec<LiveFault>,
    hold_text: String,
}

fn parse_plan(value: &Value) -> Result<LivePlan, String> {
    let faults_json = value
        .get("faults")
        .and_then(Value::as_array)
        .ok_or_else(|| "the live plan has no faults list".to_owned())?;
    let mut faults = Vec::new();
    for item in faults_json {
        let object = item
            .as_object()
            .ok_or_else(|| "a live fault is not an object".to_owned())?;
        let text = |name: &str| -> Result<String, String> {
            object
                .get(name)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| format!("a live fault has no {name}"))
        };
        faults.push(LiveFault {
            case_index: object
                .get("case_index")
                .and_then(Value::as_u64)
                .ok_or_else(|| "a live fault has no case_index".to_owned())?
                as usize,
            point: text("point")?,
            path: text("path")?,
            form: text("form")?,
            stage: text("stage")?,
        });
    }
    let gates = value
        .get("held_gates")
        .cloned()
        .unwrap_or_else(|| json!([]));
    let hold_text = serde_json::to_string(&gates).map_err(|cause| cause.to_string())?;
    Ok(LivePlan { faults, hold_text })
}

fn gate_name(stage: &str, path: &str) -> String {
    format!("hold:{stage}:{path}")
}

#[derive(Debug)]
enum LiveFailure {
    Stuck {
        window: i64,
        waiting_for: &'static str,
        detail: String,
    },
    Engine {
        call: String,
        detail: String,
    },
    Cleanup(Vec<String>),
}

impl LiveFailure {
    fn json(&self) -> Value {
        match self {
            LiveFailure::Stuck {
                window,
                waiting_for,
                detail,
            } => json!({
                "kind": "live_stuck",
                "window": window,
                "waiting_for": waiting_for,
                "detail": detail,
            }),
            LiveFailure::Engine { call, detail } => json!({
                "kind": "engine_failure",
                "call": call,
                "detail": detail,
            }),
            LiveFailure::Cleanup(problems) => json!({
                "kind": "live_cleanup",
                "problems": problems,
            }),
        }
    }
}

fn worker_binary() -> PathBuf {
    if let Some(path) = std::env::var_os("PERENNIAL_GEN_WORKER")
        && !path.is_empty()
    {
        return PathBuf::from(path);
    }
    let exe = std::env::current_exe().expect("the driver path");
    exe.parent()
        .expect("the driver folder")
        .join("generated-worker")
}

async fn wait_live_worker(app: &Client, pid: u32) -> Result<(), LiveFailure> {
    let deadline = Instant::now() + WORKER_BOOT_BOUND;
    loop {
        if let Ok(report) = app.ops().health().await {
            let found = report.workers.into_iter().any(|entry| match entry {
                WorkerEntry::Reported(facts) => {
                    facts.pid == pid && facts.state == WorkerStateCode::Live
                }
                WorkerEntry::WithoutSnapshot { .. } => false,
            });
            if found {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err(LiveFailure::Stuck {
                window: 0,
                waiting_for: "second_worker",
                detail: format!(
                    "the worker of pid {pid} was not live within {WORKER_BOOT_BOUND:?}"
                ),
            });
        }
        tokio::time::sleep(POLL).await;
    }
}

async fn start_worker(
    workers: &mut Workers,
    handles: &mut Vec<WorkerRef>,
    name: &str,
    mode_text: &str,
    hold_text: &str,
    app: &Client,
) -> Result<WorkerRef, LiveFailure> {
    let binary = worker_binary();
    let mut env: Vec<(&str, &str)> =
        vec![("PERENNIAL_GEN_MODE", mode_text), ("RUST_BACKTRACE", "1")];
    if hold_text != "[]" {
        env.push(("PERENNIAL_GEN_HOLD", hold_text));
    }
    let handle = workers
        .start_program(name, &binary, &[], &env)
        .map_err(|error| LiveFailure::Engine {
            call: "worker.start".to_owned(),
            detail: error.to_string(),
        })?;
    let pid = workers.pid(handle);
    wait_live_worker(app, pid).await?;
    handles.push(handle);
    Ok(handle)
}

fn root_key(case: &Case) -> perennial::Once {
    perennial::Once::keep(
        format!("gen-root-{}", case.seed),
        Duration::from_secs(3600 * crate::generated::driver::KEY_KEEP_LONG_UNITS),
    )
}

async fn start_root_live(
    app: &Client,
    ops: &PaletteOps,
    case: &Case,
) -> Result<String, LiveFailure> {
    let input = RunIn {
        text: canonical_run(&case.program),
    };
    let keyed = matches!(case.root_start, RootStart::KeyedStart { .. });
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let outcome: Result<String, LiveFailure> = match (&case.program, keyed) {
            (Run::Durable { version, .. }, false) => {
                let call = (ops.durable_call)(*version, input.clone());
                match app.start(call).await {
                    StartOutcome::Started(started) => Ok(started.run.id().to_string()),
                    StartOutcome::NotStarted(reason)
                        if reason.code().text() == "ID_RANGE_NOT_OPEN"
                            && Instant::now() < deadline =>
                    {
                        Err(LiveFailure::Engine {
                            call: "retry".to_owned(),
                            detail: String::new(),
                        })
                    }
                    other => Err(LiveFailure::Engine {
                        call: "app.start".to_owned(),
                        detail: format!("{other:?}"),
                    }),
                }
            }
            (Run::Graph { .. }, false) => {
                let call = (ops.graph_call)(input.clone());
                match app.start(call).await {
                    StartOutcome::Started(started) => Ok(started.run.id().to_string()),
                    StartOutcome::NotStarted(reason)
                        if reason.code().text() == "ID_RANGE_NOT_OPEN"
                            && Instant::now() < deadline =>
                    {
                        Err(LiveFailure::Engine {
                            call: "retry".to_owned(),
                            detail: String::new(),
                        })
                    }
                    other => Err(LiveFailure::Engine {
                        call: "app.start".to_owned(),
                        detail: format!("{other:?}"),
                    }),
                }
            }
            (Run::Durable { version, .. }, true) => {
                let call = (ops.durable_call)(*version, input.clone());
                match app.start_keyed(call, root_key(case)).await {
                    KeyedStartOutcome::Started(started) => Ok(started.run.id().to_string()),
                    KeyedStartOutcome::AlreadyStarted(already) => Ok(already.run.id().to_string()),
                    KeyedStartOutcome::NotStarted(reason)
                        if reason.code().text() == "ID_RANGE_NOT_OPEN"
                            && Instant::now() < deadline =>
                    {
                        Err(LiveFailure::Engine {
                            call: "retry".to_owned(),
                            detail: String::new(),
                        })
                    }
                    other => Err(LiveFailure::Engine {
                        call: "app.start_keyed".to_owned(),
                        detail: format!("{other:?}"),
                    }),
                }
            }
            (Run::Graph { .. }, true) => {
                let call = (ops.graph_call)(input.clone());
                match app.start_keyed(call, root_key(case)).await {
                    KeyedStartOutcome::Started(started) => Ok(started.run.id().to_string()),
                    KeyedStartOutcome::AlreadyStarted(already) => Ok(already.run.id().to_string()),
                    KeyedStartOutcome::NotStarted(reason)
                        if reason.code().text() == "ID_RANGE_NOT_OPEN"
                            && Instant::now() < deadline =>
                    {
                        Err(LiveFailure::Engine {
                            call: "retry".to_owned(),
                            detail: String::new(),
                        })
                    }
                    other => Err(LiveFailure::Engine {
                        call: "app.start_keyed".to_owned(),
                        detail: format!("{other:?}"),
                    }),
                }
            }
        };
        match outcome {
            Ok(id) => return Ok(id),
            Err(LiveFailure::Engine { call, .. }) if call == "retry" => {
                tokio::time::sleep(POLL).await;
            }
            Err(failure) => return Err(failure),
        }
    }
}

async fn send_window(
    app: &Client,
    ops: &PaletteOps,
    case: &Case,
    window: i64,
) -> Result<Vec<EventReport>, LiveFailure> {
    let mut sent = Vec::new();
    for (index, event) in case.events.iter().enumerate() {
        if event.window != window {
            continue;
        }
        let report = if matches!(event.kind, EventKind::RepeatStart { .. }) {
            crate::generated::driver::repeat_start_live(app, ops, case, index, event)
                .await
                .map_err(live_failure)?
        } else {
            send_event(app, ops, index, event)
                .await
                .map_err(live_failure)?
        };
        sent.push(report);
    }
    Ok(sent)
}

fn live_failure(failure: DriveFailure) -> LiveFailure {
    match failure {
        DriveFailure::GridViolation {
            window,
            cause,
            detail,
        } => LiveFailure::Engine {
            call: cause.to_owned(),
            detail: format!("window {window}: {detail}"),
        },
        DriveFailure::EngineFailure { call, detail } => LiveFailure::Engine { call, detail },
    }
}

async fn open_task_runs(app: &Client) -> Result<Vec<String>, LiveFailure> {
    let mut found = Vec::new();
    let mut page = PageRequest::first(PAGE_SIZE);
    for _ in 0..100 {
        let read = app
            .ops()
            .list_runs(RunFilter::open_task_runs(), page)
            .await
            .map_err(|reason| LiveFailure::Engine {
                call: "ops.list_runs".to_owned(),
                detail: format!("{reason:?}"),
            })?;
        for item in read.items {
            let RunSummary::Task(row) = item else {
                continue;
            };
            if let TaskRunState::Open(open) = &row.state
                && open.code != perennial::TaskRunOpenCode::WaitsForWorkflowRun
            {
                found.push(format!("{} {:?}", row.name, open.code));
            }
        }
        match read.next_page {
            None => return Ok(found),
            Some(cursor) => page = PageRequest::after(cursor, PAGE_SIZE),
        }
    }
    Err(LiveFailure::Engine {
        call: "ops.list_runs".to_owned(),
        detail: "more than 100 pages".to_owned(),
    })
}

async fn in_flight_task_runs(app: &Client) -> Result<usize, LiveFailure> {
    let read = app
        .ops()
        .list_runs(RunFilter::open_task_runs(), PageRequest::first(PAGE_SIZE))
        .await
        .map_err(|reason| LiveFailure::Engine {
            call: "ops.list_runs".to_owned(),
            detail: format!("{reason:?}"),
        })?;
    let mut count = 0;
    for item in read.items {
        let RunSummary::Task(row) = item else {
            continue;
        };
        if let TaskRunState::Open(open) = &row.state
            && matches!(
                open.code,
                perennial::TaskRunOpenCode::Claimed
                    | perennial::TaskRunOpenCode::Running
                    | perennial::TaskRunOpenCode::Cancelling
            )
        {
            count += 1;
        }
    }
    Ok(count)
}

struct Sweep {
    open_tasks: Vec<String>,
    histories: BTreeMap<String, Vec<(DateTime<Utc>, WorkflowRunEvent)>>,
    task_ends: BTreeMap<String, Option<DateTime<Utc>>>,
    makers: BTreeMap<String, Option<String>>,
}

type SweepFingerprint = (
    Vec<String>,
    Vec<(String, usize)>,
    Vec<(String, Option<DateTime<Utc>>)>,
);

impl Sweep {
    fn fingerprint(&self) -> SweepFingerprint {
        let histories: Vec<(String, usize)> = self
            .histories
            .iter()
            .map(|(path, events)| (path.clone(), events.len()))
            .collect();
        let ends: Vec<(String, Option<DateTime<Utc>>)> = self
            .task_ends
            .iter()
            .map(|(path, at)| (path.clone(), *at))
            .collect();
        (self.open_tasks.clone(), histories, ends)
    }
}

enum Quiet {
    Idle(BTreeSet<String>),
    Busy {
        subject: String,
        cause: String,
    },
    Defect {
        call: String,
        subject: String,
        text: String,
    },
}

enum SweepOutcome {
    Sweep(Sweep),
    Defect {
        call: String,
        subject: String,
        text: String,
    },
}

async fn quiet_sweep(app: &Client, ops: &PaletteOps) -> Result<SweepOutcome, LiveFailure> {
    let indexed = index_runs(app, ops)
        .await
        .map_err(|failure| LiveFailure::Engine {
            call: failure.call,
            detail: failure.detail,
        })?;
    let mut histories = BTreeMap::new();
    let mut task_ends = BTreeMap::new();
    for (path, handle) in &indexed {
        if let Some(reference) = &handle.workflow_ref {
            let mut events = Vec::new();
            let mut page = PageRequest::first(PAGE_SIZE);
            let mut complete = false;
            for _ in 0..100 {
                let result = match reference {
                    PaletteRef::Durable(run) => {
                        crate::generated::observe::captured(app.history(run, page)).await
                    }
                    PaletteRef::Graph(run) => {
                        crate::generated::observe::captured(app.history(run, page)).await
                    }
                };
                let found = match result {
                    Err(text) => {
                        return Ok(SweepOutcome::Defect {
                            call: "app.history".to_owned(),
                            subject: path.clone(),
                            text,
                        });
                    }
                    Ok(Ok(found)) => found,
                    Ok(Err(reason)) => {
                        return Err(LiveFailure::Engine {
                            call: "app.history".to_owned(),
                            detail: format!("{reason:?}"),
                        });
                    }
                };
                for row in found.items {
                    events.push((row.at, row.event));
                }
                match found.next_page {
                    None => {
                        complete = true;
                        break;
                    }
                    Some(cursor) => page = PageRequest::after(cursor, PAGE_SIZE),
                }
            }
            if !complete {
                return Err(LiveFailure::Engine {
                    call: "app.history".to_owned(),
                    detail: "more than 100 pages".to_owned(),
                });
            }
            histories.insert(path.clone(), events);
        } else {
            let task_ref = handle.task_ref();
            let attempts = match crate::generated::observe::captured(app.attempts(&task_ref)).await
            {
                Err(text) => {
                    return Ok(SweepOutcome::Defect {
                        call: "app.attempts".to_owned(),
                        subject: path.clone(),
                        text,
                    });
                }
                Ok(Ok(list)) => Some(list),
                Ok(Err(reason)) => {
                    return Err(LiveFailure::Engine {
                        call: "app.attempts".to_owned(),
                        detail: format!("{reason:?}"),
                    });
                }
            };
            let ended_at = attempts.and_then(|list| {
                list.iter()
                    .filter_map(|attempt| match attempt {
                        AttemptRead::Ended(ended) => Some(ended_at_of(&ended.end)),
                        AttemptRead::Open(_) | AttemptRead::ReleasedAtDrain(_) => None,
                    })
                    .max()
            });
            task_ends.insert(path.clone(), ended_at);
        }
    }
    let open_tasks = open_task_runs(app).await?;
    let makers = indexed
        .iter()
        .map(|(path, handle)| (path.clone(), handle.maker.clone()))
        .collect();
    Ok(SweepOutcome::Sweep(Sweep {
        open_tasks,
        histories,
        task_ends,
        makers,
    }))
}

fn ended_at_of(end: &AttemptEnd) -> DateTime<Utc> {
    match end {
        AttemptEnd::Completed { ended_at }
        | AttemptEnd::Failed { ended_at, .. }
        | AttemptEnd::EndedByEngine { ended_at, .. }
        | AttemptEnd::Cancelled { ended_at, .. } => *ended_at,
    }
}

fn judge_sweep(sweep: &Sweep) -> Quiet {
    if !sweep.open_tasks.is_empty() {
        return Quiet::Busy {
            subject: "task runs".to_owned(),
            cause: sweep.open_tasks.join("; "),
        };
    }
    let mut ends: BTreeMap<String, Option<DateTime<Utc>>> = BTreeMap::new();
    let mut causes: BTreeMap<String, Vec<DateTime<Utc>>> = BTreeMap::new();
    for (path, events) in &sweep.histories {
        let end = events.iter().find_map(|(at, event)| match event {
            WorkflowRunEvent::Ended { .. } => Some(*at),
            _ => None,
        });
        ends.insert(path.clone(), end);
        let mut list = Vec::new();
        for (at, event) in events {
            if matches!(event, WorkflowRunEvent::SignalAccepted { .. }) {
                list.push(*at);
            }
        }
        causes.insert(path.clone(), list);
    }
    for (path, maker) in &sweep.makers {
        let Some(maker) = maker else {
            continue;
        };
        let ended_at = match sweep.task_ends.get(path) {
            Some(value) => *value,
            None => match ends.get(path) {
                Some(value) => *value,
                None => None,
            },
        };
        if let (Some(maker_causes), Some(ended_at)) = (causes.get_mut(maker), ended_at) {
            maker_causes.push(ended_at);
        }
    }
    let mut waiting = BTreeSet::new();
    for (path, events) in &sweep.histories {
        if ends.get(path).is_some_and(Option::is_some) {
            continue;
        }
        let Some((_, last)) = events.last() else {
            return Quiet::Busy {
                subject: path.clone(),
                cause: "no history event".to_owned(),
            };
        };
        let WorkflowRunEvent::WakeUpEnded {
            ended_how,
            began_at,
            ..
        } = last
        else {
            return Quiet::Busy {
                subject: path.clone(),
                cause: "the last history event is not a wake-up end".to_owned(),
            };
        };
        if !matches!(
            ended_how,
            WakeUpEndCode::Suspended
                | WakeUpEndCode::ReArmed
                | WakeUpEndCode::QuarantinedWorkflowRun
        ) {
            return Quiet::Busy {
                subject: path.clone(),
                cause: format!("the last wake-up ended {ended_how:?}"),
            };
        }
        if matches!(ended_how, WakeUpEndCode::QuarantinedWorkflowRun) {
            waiting.insert(path.clone());
            continue;
        }
        if let Some(list) = causes.get(path)
            && let Some(max_cause) = list.iter().max()
            && *began_at <= *max_cause
        {
            return Quiet::Busy {
                subject: path.clone(),
                cause: "a cause came after the last wake-up began".to_owned(),
            };
        }
        waiting.insert(path.clone());
    }
    Quiet::Idle(waiting)
}

async fn read_quiet(app: &Client, ops: &PaletteOps) -> Result<Quiet, LiveFailure> {
    let first = match quiet_sweep(app, ops).await? {
        SweepOutcome::Sweep(sweep) => sweep,
        SweepOutcome::Defect {
            call,
            subject,
            text,
        } => {
            return Ok(Quiet::Defect {
                call,
                subject,
                text,
            });
        }
    };
    let judged = judge_sweep(&first);
    if matches!(judged, Quiet::Busy { .. } | Quiet::Defect { .. }) {
        return Ok(judged);
    }
    let second = match quiet_sweep(app, ops).await? {
        SweepOutcome::Sweep(sweep) => sweep,
        SweepOutcome::Defect {
            call,
            subject,
            text,
        } => {
            return Ok(Quiet::Defect {
                call,
                subject,
                text,
            });
        }
    };
    if first.fingerprint() != second.fingerprint() {
        return Ok(Quiet::Busy {
            subject: "runs".to_owned(),
            cause: "the state changed between two reads".to_owned(),
        });
    }
    Ok(judged)
}

struct Faults {
    faults: Vec<LiveFault>,
    pending: Vec<usize>,
    reports: Vec<FaultReport>,
    kills: i64,
    replacements: u32,
    last_kill_at: Option<Instant>,
}

async fn starts_of(url: &str, path: &str) -> Result<Vec<ledger_gen::BodyStart>, LiveFailure> {
    let starts = ledger_gen::detailed_body_starts(url)
        .await
        .map_err(|cause| LiveFailure::Engine {
            call: "ledger".to_owned(),
            detail: cause.to_string(),
        })?;
    Ok(starts
        .into_iter()
        .filter(|start| start.body == "queued" && start.key == path)
        .collect())
}

async fn applies_of(url: &str, path: &str) -> Result<usize, LiveFailure> {
    let effects = ledger_gen::effects(url)
        .await
        .map_err(|cause| LiveFailure::Engine {
            call: "ledger".to_owned(),
            detail: cause.to_string(),
        })?;
    let repeats = ledger_gen::repeats(url)
        .await
        .map_err(|cause| LiveFailure::Engine {
            call: "ledger".to_owned(),
            detail: cause.to_string(),
        })?;
    let first = effects
        .iter()
        .filter(|effect| effect.effect == "queued" && effect.key == path)
        .count();
    let again = repeats
        .iter()
        .filter(|repeat| repeat.effect == "queued" && repeat.key == path)
        .count();
    Ok(first + again)
}

async fn fire_due(
    faults: &mut Faults,
    workers: &mut Workers,
    handles: &mut Vec<WorkerRef>,
    app: &Client,
    url: &str,
    mode_text: &str,
    hold_text: &str,
    window: i64,
) -> Result<Option<LiveFailure>, LiveFailure> {
    let mut ready: Vec<(usize, WorkerRef, u32)> = Vec::new();
    for index in faults.pending.clone() {
        let fault = &faults.faults[index];
        let starts = starts_of(url, &fault.path).await?;
        let Some(last) = starts.last() else {
            continue;
        };
        if fault.form == "kill_worker_tree_after_effect" {
            let applies = applies_of(url, &fault.path).await?;
            if applies < starts.len() {
                continue;
            }
        }
        let pid = u32::try_from(last.pid).unwrap_or(0);
        let mut owner: Option<WorkerRef> = None;
        for handle in handles.iter() {
            let worker = workers.get(*handle);
            if worker.alive().map_err(|error| LiveFailure::Engine {
                call: "worker.alive".to_owned(),
                detail: error.to_string(),
            })? {
                let descendants = worker.descendants().map_err(|error| LiveFailure::Engine {
                    call: "worker.descendants".to_owned(),
                    detail: error.to_string(),
                })?;
                if descendants.contains(&pid) {
                    owner = Some(*handle);
                    break;
                }
            }
        }
        if let Some(handle) = owner {
            ready.push((index, handle, pid));
        }
    }
    if ready.is_empty() {
        return Ok(None);
    }
    let in_flight = in_flight_task_runs(app).await?;
    if in_flight != ready.len() {
        return Ok(None);
    }
    for (index, owner, pid) in ready {
        let fault = faults.faults[index].clone();
        faults.pending.retain(|pending| *pending != index);
        faults.reports[fault.case_index] = FaultReport {
            step_index: faults.reports[fault.case_index].step_index,
            point: fault.point.clone(),
            armed_at_step: Some(faults.kills),
            fired_at_step: Some(faults.kills),
            superseded: false,
        };
        faults.kills += 1;
        match fault.form.as_str() {
            "kill_worker_tree_before_effect" | "kill_worker_tree_after_effect" => {
                let alive = workers
                    .get(owner)
                    .alive()
                    .map_err(|error| LiveFailure::Engine {
                        call: "worker.alive".to_owned(),
                        detail: error.to_string(),
                    })?;
                if alive {
                    let _exit =
                        workers
                            .get(owner)
                            .kill_tree()
                            .map_err(|error| LiveFailure::Engine {
                                call: "worker.kill".to_owned(),
                                detail: error.to_string(),
                            })?;
                    faults.replacements += 1;
                    let name = format!("replacement{}", faults.replacements);
                    if let Err(failure) =
                        start_worker(workers, handles, &name, mode_text, hold_text, app).await
                    {
                        return Ok(Some(LiveFailure::Stuck {
                            window,
                            waiting_for: "second_worker",
                            detail: format!("{failure:?}"),
                        }));
                    }
                }
            }
            "kill_child_before_effect" => {
                kill_child(workers.get(owner), pid);
            }
            other => {
                return Err(LiveFailure::Engine {
                    call: "live_fault".to_owned(),
                    detail: format!("unknown fault form {other}"),
                });
            }
        }
        ledger_gen::open_gate(url, &gate_name(&fault.stage, &fault.path))
            .await
            .map_err(|cause| LiveFailure::Engine {
                call: "ledger".to_owned(),
                detail: cause.to_string(),
            })?;
        faults.last_kill_at = Some(Instant::now());
    }
    Ok(None)
}

async fn wait_quiet(
    app: &Client,
    ops: &PaletteOps,
    faults: &mut Faults,
    workers: &mut Workers,
    handles: &mut Vec<WorkerRef>,
    url: &str,
    mode_text: &str,
    hold_text: &str,
    window: i64,
) -> Result<Quiet, LiveFailure> {
    let mut deadline = Instant::now() + QUIET_BOUND;
    let mut last: String;
    loop {
        if let Some(failure) = fire_due(
            faults, workers, handles, app, url, mode_text, hold_text, window,
        )
        .await?
        {
            return Err(failure);
        }
        if let Some(killed) = faults.last_kill_at {
            let recovery = killed + RECOVERY_BOUND;
            if recovery > deadline {
                deadline = recovery;
            }
        }
        match read_quiet(app, ops).await? {
            Quiet::Idle(waiting) => return Ok(Quiet::Idle(waiting)),
            Quiet::Busy { subject, cause } => {
                last = format!("{subject}: {cause}");
            }
            Quiet::Defect {
                call,
                subject,
                text,
            } => {
                last = format!("{call} {subject} raised a defect: {text}");
            }
        }
        if Instant::now() >= deadline {
            return Err(LiveFailure::Stuck {
                window,
                waiting_for: "quiet_state",
                detail: last,
            });
        }
        tokio::time::sleep(POLL).await;
    }
}

fn fault_report(fault: &LiveFault, case: &Case) -> FaultReport {
    let step_index = case
        .faults
        .get(fault.case_index)
        .map(|fault| fault.step_index)
        .unwrap_or(0);
    FaultReport {
        step_index,
        point: fault.point.clone(),
        armed_at_step: None,
        fired_at_step: None,
        superseded: false,
    }
}

pub async fn run_live_case(case: &Case, plan_json: &Value) -> Result<Value, String> {
    let plan = parse_plan(plan_json)?;
    logs::clear();
    let mode_text = case.mode.text();
    let database = ScratchDatabase::create("live")
        .await
        .map_err(|cause| format!("scratch database: {cause}"))?;
    // The bodies run in the worker processes, which get the database in their environment (`Workers`); the client of
    // this process runs none.
    let url = database.url().to_owned();
    ledger_gen::install(&url)
        .await
        .map_err(|cause| format!("ledger: {cause}"))?;
    let ops = crate::generated::palette::ops(case.mode);
    let definitions = (ops.definitions)();
    let config = Config::new(Database::new(url.clone()));
    let app = Client::create(definitions, config)
        .map_err(|invalid| format!("invalid config: {invalid}"))?;
    let logs = std::env::temp_dir().join(format!(
        "perennial-genrs-live-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&logs).map_err(|cause| format!("log folder: {cause}"))?;
    let mut workers = Workers::new(worker_binary(), url.clone(), logs);
    let mut handles: Vec<WorkerRef> = Vec::new();
    let outcome = run_live_inner(
        case,
        &ops,
        &app,
        &url,
        mode_text,
        &plan,
        &mut workers,
        &mut handles,
    )
    .await;
    app.close().await;
    let problems = workers.close().map_err(|error| error.to_string())?;
    if !problems.is_empty() {
        return Ok(json!({"not_observed": LiveFailure::Cleanup(problems).json()}));
    }
    match outcome {
        Ok(mut observation) => {
            let mut panic_lines = Vec::new();
            for handle in &handles {
                let worker = workers.get(*handle);
                let name = worker.name().to_owned();
                let text = worker.log_tail();
                let lines: Vec<&str> = text.lines().collect();
                for (index, line) in lines.iter().enumerate() {
                    if !line.contains("panicked at") {
                        continue;
                    }
                    let next = lines.get(index + 1).copied().unwrap_or("");
                    let expected_raise = next.contains(": scripted raise on attempt ")
                        || next.contains(": the body raises after its last statement");
                    if expected_raise {
                        continue;
                    }
                    panic_lines.push(json!({
                        "call": "worker.log",
                        "subject": name,
                        "text": line.trim(),
                    }));
                }
            }
            if let Some(defects) = observation
                .get_mut("read_defects")
                .and_then(Value::as_array_mut)
            {
                defects.extend(panic_lines);
            }
            Ok(observation)
        }
        Err(failure) => Ok(json!({"not_observed": failure.json()})),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_live_inner(
    case: &Case,
    ops: &PaletteOps,
    app: &Client,
    url: &str,
    mode_text: &str,
    plan: &LivePlan,
    workers: &mut Workers,
    handles: &mut Vec<WorkerRef>,
) -> Result<Value, LiveFailure> {
    let window_zero_events = case.events.iter().any(|event| event.window == 0);
    let mut events: Vec<EventReport> = Vec::new();
    let root_id: String;
    if !window_zero_events {
        start_worker(workers, handles, "first", mode_text, &plan.hold_text, app).await?;
        root_id = start_root_live(app, ops, case).await?;
    } else {
        let opener = start_worker(
            workers,
            handles,
            "range_opener",
            mode_text,
            &plan.hold_text,
            app,
        )
        .await?;
        let _ = workers
            .get(opener)
            .terminate()
            .map_err(|error| LiveFailure::Engine {
                call: "worker.terminate".to_owned(),
                detail: error.to_string(),
            })?;
        root_id = start_root_live(app, ops, case).await?;
        events.extend(send_window(app, ops, case, 0).await?);
        start_worker(workers, handles, "first", mode_text, &plan.hold_text, app).await?;
    }
    let mut reports = Vec::new();
    let event_windows: BTreeSet<i64> = case.events.iter().map(|event| event.window).collect();
    let mut faults = Faults {
        reports: plan
            .faults
            .iter()
            .map(|fault| fault_report(fault, case))
            .collect(),
        pending: (0..plan.faults.len()).collect(),
        faults: plan.faults.clone(),
        kills: 0,
        replacements: 0,
        last_kill_at: None,
    };
    for window in &event_windows {
        if *window == 0 {
            reports.push(WindowReport {
                window: 0,
                working_steps: 0,
                advances: 0,
            });
            continue;
        }
        let _quiet = wait_quiet(
            app,
            ops,
            &mut faults,
            workers,
            handles,
            url,
            mode_text,
            &plan.hold_text,
            *window,
        )
        .await?;
        let started = Instant::now();
        events.extend(send_window(app, ops, case, *window).await?);
        reports.push(WindowReport {
            window: *window,
            working_steps: 0,
            advances: 0,
        });
        let _ = started;
    }
    let final_window = event_windows
        .iter()
        .next_back()
        .map(|window| window + 1)
        .unwrap_or(0);
    let _quiet = wait_quiet(
        app,
        ops,
        &mut faults,
        workers,
        handles,
        url,
        mode_text,
        &plan.hold_text,
        final_window,
    )
    .await?;
    for index in faults.pending.clone() {
        let fault = &faults.faults[index];
        ledger_gen::open_gate(url, &gate_name(&fault.stage, &fault.path))
            .await
            .map_err(|cause| LiveFailure::Engine {
                call: "ledger".to_owned(),
                detail: cause.to_string(),
            })?;
    }
    faults.pending.clear();
    reports.push(WindowReport {
        window: final_window,
        working_steps: 0,
        advances: 0,
    });
    let open_runs = open_run_count(app)
        .await
        .map_err(|failure| LiveFailure::Engine {
            call: failure.call,
            detail: failure.detail,
        })?;
    let indexed = index_runs(app, ops)
        .await
        .map_err(|failure| LiveFailure::Engine {
            call: failure.call,
            detail: failure.detail,
        })?;
    let _root = indexed.values().find(|handle: &&RunHandle| {
        handle.kind != HandleKind::Task
            && handle
                .workflow_ref
                .as_ref()
                .is_some_and(|reference| reference.id().to_string() == root_id)
    });
    let driven = Driven {
        started_how: "started".to_owned(),
        send_started_how: None,
        steps: 0,
        windows: reports,
        faults: faults.reports,
        events,
        ended_all: open_runs == 0,
    };
    crate::generated::observe::observe(case, app, ops, url, &driven)
        .await
        .map_err(|failure| LiveFailure::Engine {
            call: failure.call,
            detail: failure.detail,
        })
}
