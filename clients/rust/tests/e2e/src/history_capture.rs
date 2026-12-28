//! Captures one Rust scenario's ledger and engine reads for the history checker.
//!
//! The capture runs only when `PERENNIAL_HISTORY_CAPTURE` names an output file. It writes one JSON line per scenario with
//! the ledger rows in snake_case and the engine's own history, steps, attempts, wait and state reads. adapter_rs.py
//! turns that line into the shared history form.

use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptFacts, Client, Config, Database, Definitions, EncodedWorkflowRunRef,
    HistoryRow, RunEndKind, StepFacts, TaskRunFacts, TaskRunState, WaitAnswer, WaitError,
    WorkflowRunEvent, WorkflowRunFacts, WorkflowRunState,
    sets::{ReadReason, TaskRunEndReason},
};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::invariants;
use crate::ledger;

/// The variable that names the capture file (the same name as the Python recorder).
pub const CAPTURE_ENV: &str = "PERENNIAL_HISTORY_CAPTURE";

static CAPTURE_SEQUENCE: AtomicU64 = AtomicU64::new(1);

fn screaming(camel: &str) -> String {
    let mut text = String::with_capacity(camel.len() + 4);
    for (index, letter) in camel.chars().enumerate() {
        if letter.is_ascii_uppercase() && index > 0 {
            text.push('_');
        }
        text.push(letter.to_ascii_uppercase());
    }
    text
}

fn code_of<T: std::fmt::Debug>(value: T) -> String {
    screaming(&format!("{value:?}"))
}

fn run_id_text(run: &perennial::WorkflowRunId) -> String {
    run.to_string()
}

fn end_cause_text(cause: &Option<perennial::WorkflowRunEndCause>) -> Option<String> {
    cause.as_ref().map(|value| match value {
        perennial::WorkflowRunEndCause::BuiltIn(code) => code_of(code),
        perennial::WorkflowRunEndCause::Failure(failure) => code_of(failure),
        perennial::WorkflowRunEndCause::Cancel(cancel) => code_of(cancel),
        perennial::WorkflowRunEndCause::Deadline(deadline) => code_of(deadline),
        perennial::WorkflowRunEndCause::DeclaredError(error) => error.code.clone(),
    })
}

/// The reason of an end request: its text, or the marker of an erased one.
pub(crate) fn end_request_reason_json(reason: &perennial::EndRequestReason) -> Value {
    match reason {
        perennial::EndRequestReason::Given(text) => json!(text),
        perennial::EndRequestReason::Erased(_) => json!({"kind": "END_REQUEST_REASON_ERASED"}),
    }
}

fn event_json(event: &WorkflowRunEvent) -> Value {
    match event {
        WorkflowRunEvent::Started {
            run_id: run,
            workflow_name,
            workflow_version,
            ..
        } => json!({
            "event": "WorkflowRunStarted",
            "run": run_id_text(run),
            "workflow_name": workflow_name,
            "workflow_version": workflow_version,
        }),
        WorkflowRunEvent::Ended {
            run_id: run,
            end,
            cause,
        } => json!({
            "event": "WorkflowRunEnded",
            "run": run_id_text(run),
            "end": code_of(end),
            "cause": end_cause_text(cause),
        }),
        WorkflowRunEvent::SignalAccepted {
            run_id: run,
            signal,
            delivery,
        } => json!({
            "event": "SignalAccepted",
            "run": run_id_text(run),
            "signal": signal,
            "delivery": code_of(delivery),
        }),
        WorkflowRunEvent::SignalConsumed {
            run_id: run,
            signal,
            step,
        } => json!({
            "event": "SignalConsumed",
            "run": run_id_text(run),
            "signal": signal,
            "step": step,
        }),
        WorkflowRunEvent::SignalNotConsumedAtEnd {
            run_id: run,
            signal,
        } => json!({
            "event": "SignalNotConsumedAtEnd",
            "run": run_id_text(run),
            "signal": signal,
        }),
        WorkflowRunEvent::WakeUpEnded {
            run_id: run,
            steps_recorded,
            ended_how,
            generation,
            worker,
            ..
        } => json!({
            "event": "WakeUpEnded",
            "run": run_id_text(run),
            "generation": generation,
            "worker": worker.to_string(),
            "steps_recorded": steps_recorded,
            "ended_how": code_of(ended_how),
        }),
        WorkflowRunEvent::StateChanged {
            run_id: run,
            state,
            cause,
        } => json!({
            "event": "StateChanged",
            "run": run_id_text(run),
            "state": code_of(state),
            "cause": code_of(cause),
        }),
        WorkflowRunEvent::Quarantined {
            run_id: run,
            reason,
            ..
        } => json!({
            "event": "Quarantined",
            "run": run_id_text(run),
            "reason": code_of(reason),
        }),
        WorkflowRunEvent::CommandApplied {
            run_id: run,
            command,
            reason,
            issued_by,
        } => json!({
            "event": "CommandApplied",
            "run": run_id_text(run),
            "command": code_of(command),
            "reason": reason,
            "issued_by": issued_by.as_ref().map(ToString::to_string),
        }),
        WorkflowRunEvent::EndRequested {
            run_id: run,
            reason,
            ..
        } => json!({
            "event": "EndRequested",
            "run": run_id_text(run),
            "reason": end_request_reason_json(reason),
        }),
        WorkflowRunEvent::EndHookNotStarted {
            run_id: run,
            step,
            hook,
            code,
        } => json!({
            "event": "EndHookNotStarted",
            "run": run_id_text(run),
            "step": step,
            "hook": hook,
            "code": code_of(code),
        }),
        WorkflowRunEvent::ChildStepKeptRunning {
            run_id: run,
            step,
            child,
        } => json!({
            "event": "ChildStepKeptRunning",
            "run": run_id_text(run),
            "step": step,
            "child": child.to_string(),
        }),
        WorkflowRunEvent::StepRecorded {
            run_id: run,
            step,
            kind,
            state,
        } => json!({
            "event": "StepRecorded",
            "run": run_id_text(run),
            "step": step,
            "kind": code_of(kind),
            "state": code_of(state),
        }),
        WorkflowRunEvent::DuplicateInboxItemDropped {
            run_id: run,
            item_kind,
        } => json!({
            "event": "DuplicateInboxItemDropped",
            "run": run_id_text(run),
            "item_kind": code_of(item_kind),
        }),
        WorkflowRunEvent::VersionMoved {
            run_id: run,
            version,
        } => json!({
            "event": "VersionMoved",
            "run": run_id_text(run),
            "version": version,
        }),
        WorkflowRunEvent::VersionMoveRefused {
            run_id: run,
            version,
            detail,
        } => json!({
            "event": "VersionMoveRefused",
            "run": run_id_text(run),
            "version": version,
            "detail": detail,
        }),
    }
}

fn step_json(step: &StepFacts) -> Value {
    match step {
        StepFacts::Open(open) => {
            let linked = match &open.run {
                perennial::OpenStepRun::StepHasRun(has) => Some(has.run_id.to_string()),
                perennial::OpenStepRun::StepHasNoRun
                | perennial::OpenStepRun::StepRunNotMadeYet => None,
            };
            json!({
                "variant": "StepOpen",
                "number": open.number,
                "node": open.node,
                "kind": code_of(open.kind),
                "state": code_of(open.state),
                "linked_run": linked,
            })
        }
        StepFacts::Ended(ended) => {
            let linked = match &ended.run {
                perennial::StepRun::StepHasRun(has) => Some(has.run_id.to_string()),
                perennial::StepRun::StepHasNoRun => None,
            };
            let state = match ended.end {
                RunEndKind::Completed => "SUCCEEDED",
                RunEndKind::Cancelled => "CANCELLED",
                RunEndKind::Failed | RunEndKind::DeadlinePassed => "FAILED",
            };
            json!({
                "variant": "StepEnded",
                "number": ended.number,
                "node": ended.node,
                "kind": code_of(ended.kind),
                "state": state,
                "end": code_of(ended.end),
                "linked_run": linked,
            })
        }
        StepFacts::Skipped(skipped) => json!({
            "variant": "StepSkipped",
            "number": skipped.number,
            "node": skipped.node,
            "kind": code_of(skipped.kind),
            "state": "SKIPPED",
            "linked_run": null,
        }),
        StepFacts::KeptRunning(released) => json!({
            "variant": "StepKeptRunning",
            "number": released.number,
            "node": released.node,
            "kind": code_of(released.kind),
            "state": "KEPT_RUNNING",
            "linked_run": null,
        }),
    }
}

fn attempt_json(attempt: &AttemptFacts) -> Value {
    match attempt {
        AttemptFacts::Open(open) => json!({
            "number": open.number,
            "worker": open.worker.to_string(),
            "state": "open",
            "end_kind": null,
            "end_code": null,
            "ended_by": null,
        }),
        AttemptFacts::ReleasedAtDrain(released) => json!({
            "number": released.number,
            "worker": released.worker.to_string(),
            "state": "released_at_drain",
            "end_kind": null,
            "end_code": null,
            "ended_by": null,
        }),
        AttemptFacts::Ended(ended) => {
            let (end_kind, end_code, ended_by) = match &ended.end {
                AttemptEnd::Completed { .. } => ("completed", None, None),
                AttemptEnd::Failed { error, .. } => ("failed", Some(error.code.clone()), None),
                AttemptEnd::EndedByEngine { code, ended_by, .. } => (
                    "ended_by_engine",
                    Some(code.text().to_owned()),
                    Some(code_of(ended_by)),
                ),
                AttemptEnd::Cancelled { cause, .. } => ("cancelled", Some(code_of(cause)), None),
            };
            json!({
                "number": ended.number,
                "worker": ended.worker.to_string(),
                "state": "ended",
                "end_kind": end_kind,
                "end_code": end_code,
                "ended_by": ended_by,
            })
        }
    }
}

trait EndReason {
    fn end_word(&self) -> &'static str;
}

impl EndReason for TaskRunEndReason {
    fn end_word(&self) -> &'static str {
        match self {
            Self::Cancelled(_) => "CANCELLED",
            Self::DeadlinePassed(_) => "DEADLINE_PASSED",
            Self::BuiltInFailure(_) | Self::FailedOutcomeReturned(_) => "FAILED",
        }
    }
}

impl EndReason for perennial::sets::DurableRunEndReason {
    fn end_word(&self) -> &'static str {
        match self {
            Self::Cancelled(_) => "CANCELLED",
            Self::DeadlinePassed(_) => "DEADLINE_PASSED",
            Self::BuiltInFailure(_) | Self::FailedOutcomeReturned(_) => "FAILED",
        }
    }
}

impl EndReason for perennial::sets::GraphRunEndReason {
    fn end_word(&self) -> &'static str {
        match self {
            Self::Cancelled(_) => "CANCELLED",
            Self::DeadlinePassed(_) => "DEADLINE_PASSED",
            Self::BuiltInFailure(_) | Self::FailedOutcomeReturned(_) | Self::EndJoinNotMet(_) => {
                "FAILED"
            }
        }
    }
}

fn wait_json<T, S: std::fmt::Debug, E, N: EndReason>(
    result: Result<WaitAnswer<T, S>, WaitError<E, N>>,
) -> Value {
    match result {
        Ok(WaitAnswer::Completed(_)) => json!({
            "ended": true,
            "end": "COMPLETED",
            "outcome_class": "Completed",
            "reason_code": null,
        }),
        Ok(WaitAnswer::StillOpen(open)) => json!({
            "ended": false,
            "end": null,
            "outcome_class": "StillOpen",
            "reason_code": code_of(open.state),
        }),
        Err(WaitError::Failed(_)) => json!({
            "ended": true,
            "end": "FAILED",
            "outcome_class": "Failed",
            "reason_code": null,
        }),
        Err(WaitError::NotCompleted(not_completed)) => json!({
            "ended": true,
            "end": not_completed.reason.end_word(),
            "outcome_class": "NotCompleted",
            "reason_code": null,
        }),
        Err(WaitError::NotRead(reason)) => json!({
            "ended": false,
            "end": null,
            "outcome_class": "NotRead",
            "reason_code": code_of(reason),
        }),
    }
}

fn task_state_json(result: Result<TaskRunFacts, ReadReason>) -> Value {
    match result {
        Ok(state) => match state.state {
            TaskRunState::Ended(ended) => json!({
                "ended": true,
                "end": code_of(ended.end),
                "state": "ENDED",
            }),
            TaskRunState::Open(open) => json!({
                "ended": false,
                "end": null,
                "state": code_of(open.code),
            }),
        },
        Err(reason) => json!({ "not_read": code_of(reason) }),
    }
}

fn workflow_state_json(result: Result<WorkflowRunFacts, ReadReason>) -> Value {
    match result {
        Ok(state) => match state.state {
            WorkflowRunState::Ended(ended) => json!({
                "ended": true,
                "end": code_of(ended.end),
                "state": "ENDED",
            }),
            WorkflowRunState::Open(open) => json!({
                "ended": false,
                "end": null,
                "state": code_of(open.code),
            }),
            WorkflowRunState::Paused(_) => json!({
                "ended": false,
                "end": null,
                "state": "PAUSED",
            }),
            WorkflowRunState::Quarantined(quarantined) => json!({
                "ended": false,
                "end": null,
                "state": code_of(quarantined.code),
            }),
            WorkflowRunState::QuarantinedWhilePaused(_) => json!({
                "ended": false,
                "end": null,
                "state": "QUARANTINED_WHILE_PAUSED",
            }),
        },
        Err(reason) => json!({ "not_read": code_of(reason) }),
    }
}

fn workflow_record(
    form: &str,
    history: &[HistoryRow],
    steps: &[StepFacts],
    wait: Value,
    state: Value,
) -> Value {
    json!({
        "form": form,
        "history": history.iter().map(|row| event_json(&row.event)).collect::<Vec<_>>(),
        "steps": steps.iter().map(step_json).collect::<Vec<_>>(),
        "wait": wait,
        "state": state,
    })
}

async fn read_workflow_runs(
    client: &Client,
    url: &str,
) -> Result<
    (
        serde_json::Map<String, Value>,
        serde_json::Map<String, Value>,
    ),
    String,
> {
    let db = ledger::connect(url)
        .await
        .map_err(|error| error.to_string())?;
    let schema_stands: bool = db
        .query_one(
            "SELECT to_regclass('perennial.perennial_workflow_runs') IS NOT NULL",
            &[],
        )
        .await
        .map_err(|error| format!("query the Perennial tables: {error}"))?
        .get(0);
    // A test that deploys nothing leaves a database with no Perennial tables, so there are no runs to read.
    if !schema_stands {
        return Ok((serde_json::Map::new(), serde_json::Map::new()));
    }
    let workflow_rows = db
        .query(
            "SELECT id FROM perennial.perennial_workflow_runs ORDER BY id",
            &[],
        )
        .await
        .map_err(|error| format!("query workflow runs: {error}"))?;
    let task_rows = db
        .query(
            "SELECT id FROM perennial.perennial_task_runs ORDER BY id",
            &[],
        )
        .await
        .map_err(|error| format!("query task runs: {error}"))?;
    let mut workflow_runs = serde_json::Map::new();

    for row in workflow_rows {
        let uuid: Uuid = row.get(0);
        let text = perennial_core::text_forms::WorkflowRunIdText(uuid)
            .to_text()
            .map_err(|error| format!("workflow id text: {error}"))?;
        let run_id: perennial::WorkflowRunId = text
            .parse()
            .map_err(|error| format!("workflow id parse: {error}"))?;
        let found = client
            .workflow_run(&run_id)
            .await
            .map_err(|error| format!("workflow_run {text}: {error}"))?;
        let record = match found {
            EncodedWorkflowRunRef::DurableFunction(reference) => {
                let history = invariants::history(client, &reference).await;
                let steps = invariants::steps(client, &reference).await;
                let wait = wait_json(client.wait(&reference, Duration::ZERO).await);
                let state = workflow_state_json(client.state(&reference).await);
                workflow_record("durable", &history, &steps, wait, state)
            }
            EncodedWorkflowRunRef::Graph(reference) => {
                let history = invariants::history(client, &reference).await;
                let steps = invariants::steps(client, &reference).await;
                let wait = wait_json(client.wait(&reference, Duration::ZERO).await);
                let state = workflow_state_json(client.state(&reference).await);
                workflow_record("graph", &history, &steps, wait, state)
            }
        };
        workflow_runs.insert(text, record);
    }

    let mut task_runs = serde_json::Map::new();
    for row in task_rows {
        let uuid: Uuid = row.get(0);
        let text = perennial_core::text_forms::TaskRunIdText(uuid)
            .to_text()
            .map_err(|error| format!("task id text: {error}"))?;
        let task_id: perennial::TaskRunId = text
            .parse()
            .map_err(|error| format!("task id parse: {error}"))?;
        let reference = perennial::TaskRunRef::of_id(task_id);
        let attempts = client
            .attempts(&reference)
            .await
            .map_err(|error| format!("attempts {text}: {error}"))?;
        let wait = wait_json(client.wait(&reference, Duration::ZERO).await);
        let state = task_state_json(client.state(&reference).await);
        let record = json!({
            "attempts": attempts.iter().map(attempt_json).collect::<Vec<_>>(),
            "wait": wait,
            "state": state,
        });
        task_runs.insert(text, record);
    }

    Ok((workflow_runs, task_runs))
}

async fn read_ledger(url: &str) -> Result<Value, String> {
    let db = ledger::connect(url)
        .await
        .map_err(|error| error.to_string())?;
    let has_task_run: bool = db
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns \
             WHERE table_name = 'e2e_body_starts' AND column_name = 'task_run_id')",
            &[],
        )
        .await
        .map_err(|error| format!("query ledger columns: {error}"))?
        .get(0);
    let starts = if has_task_run {
        db.query(
            "SELECT id, body, key, operation_key, attempt, fencing_token, pid, task_run_id \
             FROM e2e_body_starts ORDER BY id",
            &[],
        )
        .await
    } else {
        db.query(
            "SELECT id, body, key, operation_key, attempt, fencing_token, pid, NULL::text AS task_run_id \
             FROM e2e_body_starts ORDER BY id",
            &[],
        )
        .await
    }
    .map_err(|error| format!("query body starts: {error}"))?;
    let effects = db
        .query(
            "SELECT effect, key, operation_key, attempt, fencing_token FROM e2e_effects ORDER BY effect, key",
            &[],
        )
        .await
        .map_err(|error| format!("query effects: {error}"))?;
    let repeats = db
        .query(
            "SELECT id, effect, key, operation_key, attempt, fencing_token \
             FROM e2e_effect_repeats ORDER BY id",
            &[],
        )
        .await
        .map_err(|error| format!("query repeats: {error}"))?;
    let refusals = db
        .query(
            "SELECT id, effect, key, operation_key, attempt, fencing_token \
             FROM e2e_effect_refusals ORDER BY id",
            &[],
        )
        .await
        .map_err(|error| format!("query refusals: {error}"))?;
    let fences = db
        .query(
            "SELECT operation_key, fence FROM e2e_effect_fences ORDER BY operation_key",
            &[],
        )
        .await
        .map_err(|error| format!("query fences: {error}"))?;

    let starts_json: Vec<Value> = starts
        .iter()
        .map(|row| {
            json!({
                "id": row.get::<_, i64>(0),
                "body": row.get::<_, String>(1),
                "key": row.get::<_, String>(2),
                "operation_key": row.get::<_, String>(3),
                "attempt": row.get::<_, i32>(4),
                "fencing_token": row.get::<_, i64>(5),
                "pid": row.get::<_, i32>(6),
                "task_run_id": row.get::<_, Option<String>>(7),
            })
        })
        .collect();
    let effects_json: Vec<Value> = effects
        .iter()
        .map(|row| {
            json!({
                "effect": row.get::<_, String>(0),
                "key": row.get::<_, String>(1),
                "operation_key": row.get::<_, String>(2),
                "attempt": row.get::<_, i32>(3),
                "fencing_token": row.get::<_, i64>(4),
            })
        })
        .collect();
    let repeated = |rows: &[tokio_postgres::Row]| -> Vec<Value> {
        rows.iter()
            .map(|row| {
                json!({
                    "id": row.get::<_, i64>(0),
                    "effect": row.get::<_, String>(1),
                    "key": row.get::<_, String>(2),
                    "operation_key": row.get::<_, String>(3),
                    "attempt": row.get::<_, i32>(4),
                    "fencing_token": row.get::<_, i64>(5),
                })
            })
            .collect()
    };
    let fences_json: Vec<Value> = fences
        .iter()
        .map(|row| {
            json!({
                "operation_key": row.get::<_, String>(0),
                "fence": row.get::<_, i64>(1),
            })
        })
        .collect();

    Ok(json!({
        "starts": starts_json,
        "effects": effects_json,
        "repeats": repeated(&repeats),
        "refusals": repeated(&refusals),
        "fences": fences_json,
    }))
}

fn capture_values(url: &str, label: &str) -> Result<BTreeMap<String, Value>, String> {
    let mut map = BTreeMap::new();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("capture runtime: {error}"))?;
    runtime.block_on(async {
        let ledger = read_ledger(url).await?;
        let definitions = Definitions::new();
        let created = Client::create(definitions, Config::new(Database::new(url)))
            .map_err(|error| format!("capture client: {error}"))?;
        let (workflow_runs, task_runs) = read_workflow_runs(&created, url).await?;
        drop(created);
        map.insert("schema".to_owned(), json!(1));
        map.insert("client".to_owned(), json!("rust"));
        map.insert("scenario".to_owned(), json!(label));
        map.insert("ledger".to_owned(), ledger);
        map.insert("workflow_runs".to_owned(), Value::Object(workflow_runs));
        map.insert("task_runs".to_owned(), Value::Object(task_runs));
        Ok::<(), String>(())
    })?;
    Ok(map)
}

/// Capture the scenario database when `PERENNIAL_HISTORY_CAPTURE` is set.
pub fn capture_if_requested(url: &str, label: &str) -> Result<(), String> {
    let Some(target) = std::env::var_os(CAPTURE_ENV) else {
        return Ok(());
    };
    if target.is_empty() {
        return Ok(());
    }
    let path = std::path::PathBuf::from(target);
    let url = url.to_owned();
    let sequence = CAPTURE_SEQUENCE.fetch_add(1, Ordering::SeqCst);
    let label = format!("{label}#{sequence}");
    let handle = std::thread::spawn(move || -> Result<(), String> {
        let values = capture_values(&url, &label)?;
        let line = serde_json::to_string(&Value::Object(values.into_iter().collect()))
            .map_err(|error| format!("capture json: {error}"))?;
        if let Some(parent) = Path::new(&path).parent() {
            std::fs::create_dir_all(parent).map_err(|error| format!("capture folder: {error}"))?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|error| format!("capture file: {error}"))?;
        writeln!(file, "{line}").map_err(|error| format!("capture write: {error}"))
    });
    match handle.join() {
        Ok(result) => result,
        Err(_) => Err("capture thread panicked".to_owned()),
    }
}
