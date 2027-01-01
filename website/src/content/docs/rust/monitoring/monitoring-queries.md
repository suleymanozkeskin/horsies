---
title: Monitoring Queries
summary: Read and list runs, drain the event feed, control queues and run limits, cancel, rerun, pause, resume, unblock and change workflows and quarantine runs.
related: [health-reads, event-handlers, ../tasks/retrieving-results, ../tasks/sending-tasks, ../../monitoring/broker-methods]
tags: [rust, monitoring, runs, RunFilter, PageRequest, Feed, queues, limits, CommandOutcome]
---

# Monitoring Queries

Every read and command gives its outcome as a value. A read gives `Result<value, reason>`; `?` passes a failure on and
never an answer. Most commands give `CommandOutcome::Applied { applied_at }`, `AlreadyInTargetState`,
`NotApplied(reason)` or `MaybeApplied(maybe)`. `request_end` gives `RequestEndOutcome` (`EndRequestRecorded`, `EarlierEndRequestKept`, `NotApplied`, `MaybeApplied`), `move_to_version` gives `VersionMoveOutcome` (`VersionMoveRecorded`, `NotApplied`, `MaybeApplied`), and `limits().set_max_open` gives `LimitSetMaxOpenOutcome`. No call panics. Only a defect of the program panics, with a
`PerennialDefect` payload.

## Read One Run

```rust
use perennial::Reason;
use perennial::{Client, TaskRunQueue, TaskRunRef};

pub async fn describe(app: &Client, run: &TaskRunRef<String, (), perennial::NoError>) -> String {
    match app.state(run).await {
        Ok(state) => {
            let queue = match &state.queue {
                TaskRunQueue::OnQueue(on_queue) => on_queue.name.clone(),
                TaskRunQueue::InlineStepRun => "an inline step".to_owned(),
                TaskRunQueue::DatabaseStepRun => "a database step".to_owned(),
            };
            format!("{} {} on {} sent {}", state.task_name, state.state, queue, state.sent_at.to_rfc3339())
        }
        Err(reason) => format!("not read: {} (retry: {})", reason.code(), reason.retry()),
    }
}
```

| Call | Gives |
|---|---|
| `app.state(&run)` | `Ok(TaskRunFacts)` or `Ok(WorkflowRunFacts)`: state, origin, times, idempotency key, limit place and trace id. A task state adds the start bound, the queue, the operation key and the priority. A workflow state adds the deadline, `allowed_commands`, version, form and pending version move. |
| `app.input(&run)` | `Ok(input)`, typed from the run ref. |
| `app.attempts(&task_run)` | `Ok(Vec<AttemptFacts>)`: `Open`, `ReleasedAtDrain` or `Ended`, with the end and exit facts. |
| `app.steps(&workflow_run, PageRequest::first(n))` | `Ok(Page<StepFacts>)` of step facts: `Open`, `Ended`, `Skipped`, `KeptRunning`. |
| `app.step(&workflow_run, step, Definition::definition())` | One step of a durable function by 1-based number, or one node of a graph by id. A step of another definition, or of none, gives `InvalidCall` with the code `StepOfAnotherDefinition`. A send step and a start step run no definition: `app.steps` gives the run that they made. |
| `app.step(&graph_run, node, SIGNAL)` | One signal wait node of a graph: `Ok(payload)`, or `NotCompleted` with `SignalWaitTimedOut`, `CancelledByWorkflowEnding` or `NodeSkipped`. |
| `app.history(&workflow_run, PageRequest::first(n))` | The events of a workflow run with UTC times, in order. |
| `app.end_hooks(&workflow_run)` | `EndHooksReadAnswer::Found(runs)` or `SubjectNotEnded`. |
| `app.step_end_hooks(&workflow_run, step)` | The runs that the end hooks of one step or one node started. `step` is a 1-based step number or a node id. |
| `app.published(&run, VALUE)` | `PublishedReadAnswer::Published(value)` or `NotPublishedYet`. |
| `app.workflow_run(&id)` | `EncodedWorkflowRunRef::DurableFunction(..)` or `Graph(..)`: a workflow ref from its id alone. |
| `app.run_for_key(Definition::definition(), "key")` | `RunForKeyAnswer::Found(KeyedRun::Open(..) \| KeyedRun::Ended(..))` or `NoRunForKey`. |

States: a task run is `TaskRunState::Open(TaskRunOpen { code })` with code `Waiting`, `WaitsForWorkflowRun`,
`Claimed`, `Running` or `Cancelling`, or `TaskRunState::Ended(RunEnded { end })`. A workflow run is
`WorkflowRunState::Open` (`Active`, `Ending`), `Paused`, `Quarantined`, `QuarantinedWhilePaused` or `Ended`.
`RunEnded.end` is `RunEndKind::Completed`, `Failed`, `Cancelled` or `DeadlinePassed`. A state has a text form such
as `OPEN RUNNING` or `ENDED COMPLETED`.

Waits that read changes are on [Retrieving Results](/perennial/rust/tasks/retrieving-results/#wait-for-other-changes): `wait`,
`wait_change`, `wait_change_after`, `wait_published`, `wait_published_after`, `wait_reply` and `wait_output`.
`Duration::ZERO` reads the current answer once. A pause never ends a wait.

## List Runs

```rust
use perennial::Reason;
use perennial::{Client, NOT_COMPLETED_ENDS, PageRequest, RunFilter, RunSummary};

const PAGE_SIZE: u32 = 100;
const MAX_PAGES: usize = 100;

pub async fn list_not_completed(app: &Client) -> Result<Vec<RunSummary>, String> {
    let mut found = Vec::new();
    let mut request = PageRequest::first(PAGE_SIZE);
    for _ in 0..MAX_PAGES {
        let page = match app.ops().list_runs(RunFilter::ended_task_runs().ends(NOT_COMPLETED_ENDS), request.clone()).await {
            Ok(page) => page,
            Err(reason) => return Err(format!("not read: {} (retry: {})", reason.code(), reason.retry())),
        };
        found.extend(page.items);
        match page.next_page {
            Some(cursor) => request = PageRequest::after(cursor, PAGE_SIZE),
            None => return Ok(found),
        }
    }
    Err(format!("more than {MAX_PAGES} pages"))
}
```

- Filters: `RunFilter::open_task_runs()`, `ended_task_runs()` (without the runs of steps), `open_workflow_runs()` (active, paused and ending), `ended_workflow_runs(ChildRuns)`, `quarantined_workflow_runs()`, `children_of(&run)`, `steps_of(&run)` and `reruns_of(&run)`.
- Each list has its own narrowings, and another one does not compile: `.states(&[..])` of an open list, `.ends(&[..])` of an ended list, `.reasons(&[..])` of the quarantined runs. Each of these lists takes `.definition(Definition::definition())` or `.name("x")`, and `.before(timestamp)`. `.name("x")` matches every registered version of a workflow; `.definition(..)` matches one version. A set that you do not give is every member; an empty one is an `InvalidCall`. `NOT_COMPLETED_ENDS` holds `Failed`, `Cancelled` and `DeadlinePassed`.
- `PageRequest::first(size)` and `PageRequest::after(cursor, size)`: size is 1 to 1,000. Page until `next_page` is `None`.
- A list by state (`open_task_runs`, `ended_task_runs`, `open_workflow_runs`, `ended_workflow_runs`, `quarantined_workflow_runs`) does not list the open and the ended runs together; `children_of`, `steps_of` and `reruns_of` list both. Read the open list first and the ended list after it: a run that ends in between is in both, and none is missed. Pass `.before(..)` from `app.ops().database_time().await` to pin the end of a list while you page.
- `RunSummary` is `RunSummary::Task(..)` or `RunSummary::Workflow(..)`; a `match` on it names both.
- A workflow row holds the id of its run and its `form`. Act on it with a ref from both, with no read for each run: `DurableRunRef::of_id(row.run_id)` for `WorkflowForm::DurableFunction`, `GraphRunRef::of_id(row.run_id)` for `WorkflowForm::Graph`. `TaskRunRef::of_id(row.run_id)` is the ref of a task row. These refs leave the values encoded; `Definition::ref_of(id)` gives a typed ref.

## Event Feed

The feed is a sequenced, durable stream of events: task run sent and ended, workflow run started, ended, state changed,
quarantined, signals, step records, schedule fire refusals, refused held calls, child process incidents and task placement
changes. A registered reader keeps its
unread events for `max_lag` (at least 1 minute). The position passed as `acknowledge_to`
acknowledges every event up to it, and retention may drop those events.

```rust
use std::time::Duration;

use perennial::Reason;
use perennial::{Client, FeedEvent, FeedPosition, FeedReadOutcome, FeedStart, FeedRegisterOutcome, TaskRunEvent};

pub async fn drain_feed(app: &Client, after: Option<FeedPosition>) -> Result<FeedPosition, String> {
    let registered = app.feed().register("audit", FeedStart::Oldest, Duration::from_secs(6 * 3_600)).await;
    let start = match registered {
        FeedRegisterOutcome::ReaderRegistered { position } | FeedRegisterOutcome::ReaderAlreadyRegistered { position } => position,
        FeedRegisterOutcome::ReaderNotRegistered(reason) => return Err(format!("not registered: {}", reason.code())),
        FeedRegisterOutcome::MaybeReaderRegistered(maybe) => return Err(format!("not confirmed, register again: {}", maybe.reason)),
    };
    let current = after.unwrap_or(start);
    match app.feed().acknowledge_and_read("audit", &current, Duration::from_secs(1)).await {
        FeedReadOutcome::FeedWindow { events, last_position } => {
            for item in &events {
                if let FeedEvent::TaskRun(TaskRunEvent::Ended { run_id, end, .. }) = &item.event {
                    println!("{} {} {:?}", item.at.to_rfc3339(), run_id, end);
                }
            }
            Ok(last_position)
        }
        FeedReadOutcome::FeedEmpty { position } => Ok(position),
        FeedReadOutcome::NotRead(reason) => Err(format!("feed read failed: {}", reason.code())),
        FeedReadOutcome::MaybeAcknowledged(maybe) => Err(format!("feed read not confirmed, read again: {}", maybe.reason)),
    }
}
```

- `acknowledge_and_read` gives at most 1,000 events. Every event has its own `position`. `NotRead(FeedGap)`: the reader lagged past `max_lag` and events were lost. `NotRead(FeedReaderNotRegistered)`: register first.
- A feed write (`register`, `unregister`, `acknowledge_and_read`) has a `Maybe` outcome that the same call again repairs.
- `app.ops().on_notice(handler)` registers a handler for the events that this worker writes. It is best effort. The handler runs in a child process of the worker, not in the program that called `serve`: a counter or another variable of that program does not change. Send the result out of the process, for example as a log line or to a metrics service. Use the feed for durable delivery. See [Event Handlers](/perennial/rust/monitoring/event-handlers/).

## Queues, Limits and Schedules

- `app.queues().state("name")` gives `Ok(QueueState { state, waiting, claimed })` with `QueueStateCode::Claiming` or `Paused`. `app.queues().pause("name", reason)` stops new claims; running attempts go on; `resume` reverses it. A run that waits in a paused queue can pass its deadline (`DEADLINE_PASSED_WHILE_QUEUE_PAUSED`).
- `app.limits().state("name")` gives the live and initial `max_open`. `app.limits().set_max_open("name", n, reason)` sets the live bound (1 to 10,000) and gives `LimitSetMaxOpenOutcome::MaxOpenChanged(..)`, `NotApplied(..)` or `MaybeApplied(..)`.
- `app.limits().list_runs("name", LimitKey::All, Some(LimitRole::WaitsForPlace), PageRequest::first(n))` lists runs that hold or wait for a place.
- `app.schedules().state("name")`, `pause`, `resume`, `fire` and `fires(name, from, to, page)` work on schedules. See [Schedule Config](/perennial/rust/scheduling/schedule-config/).

## Commands, Cancel and Rerun

A command whose reply was lost gives `MaybeApplied` with `SameCallReadsTheState`: the same command again is safe, and its answer says which state it found. `app.repeat` does not take it. A second `pause` answers `AlreadyInTargetState`. The `reason` of a command, a rerun and a schedule write is 1 to 1,024 bytes. See [The Same Call Again](/perennial/tasks/errors/#the-same-call-again).

```rust
use std::time::Duration;

use perennial::Reason;
use perennial::{CancelScope, Client, CommandOutcome, RerunOutcome, WaitAnswer, WaitError};

pub async fn cancel_then_rerun(
    app: &Client,
    run: &perennial::TaskRunRef<String, (), perennial::NoError>,
) -> String {
    match app.cancel(run, CancelScope::StopIfRunning, "customer cancelled").await {
        CommandOutcome::Applied { .. } | CommandOutcome::AlreadyInTargetState => {}
        CommandOutcome::NotApplied(reason) => return format!("not cancelled: {}", reason.code()),
        CommandOutcome::MaybeApplied(maybe) => return format!("cancel not confirmed: {}", maybe.reason),
    }
    match app.wait(run, Duration::from_secs(30)).await {
        Ok(WaitAnswer::StillOpen(open)) => return format!("not rerun, the run is still open: {}", open.state),
        Err(WaitError::NotRead(reason)) => return format!("not rerun, the end was not read: {}", reason.code()),
        Ok(WaitAnswer::Completed(())) | Err(WaitError::NotCompleted(_)) => {}
    }
    match app.rerun(run, "operator retry").await {
        RerunOutcome::Rerun(rerun) => rerun.run.id().to_string(),
        RerunOutcome::NotRerun(reason) => format!("not rerun: {}", reason.code()),
        RerunOutcome::MaybeRerun(maybe) => format!("rerun not confirmed: {}", maybe.reason),
    }
}
```

- `CancelScope::StopIfRunning` stops a running attempt (it gets a stop request). `CancelScope::OnlyIfNotRunning` cancels only a waiting run.
- `Applied` for a running task says that the stop was requested, not that the run has ended. Wait for the end with `app.wait` before `app.rerun`: a rerun of a run that has not ended gives `NotRerun` with `RERUN_REFUSED_SOURCE_NOT_ENDED`.
- `app.rerun(&run, reason)` makes a new run from a failed, cancelled or deadline-passed run. The new run has `Origin::RerunOf`. `app.rerun_keyed(&run, key, reason)` takes a `Once`. A rerun of a task run has the queue, the priority of that queue, the attempts and the run limit that the task has now. A rerun of a workflow run keeps the version and the run limit of its source. A cancel of a run of a workflow step is refused (`TASK_RUN_IS_STEP_OF_WORKFLOW_RUN`): cancel the workflow run. A cancel of an id that names no run gives the reason of the absence, as a read does: `RUN_NOT_FOUND_MAY_STILL_COMMIT` while the id window is open (cancel again later), `RUN_NOT_FOUND` after it closed, or `RUN_DROPPED_BY_RETENTION` and `RUN_DROPPED_OUTSIDE_RETENTION` for a run that is gone.
- Workflow commands: `app.pause(&run, reason)`, `app.resume(&run, reason)`, `app.cancel(&run, RunningSteps::StopRunningSteps, reason)`, `app.fail(&run, RunningSteps::LetRunningStepsFinish, reason)`, `app.request_end(&run, window, reason)`, `app.unblock(&run, &quarantine_id, reason)` and `app.move_to_version(&run, version, reason)`. `request_end` and `move_to_version` take only a `DurableRunRef`: a graph run does not compile there. Allowed commands depend on the state: read `app.state(&run).await?.allowed_commands`. A run that is ending takes only a cancel: a `fail` or a `resume` gives `NotApplied` with `COMMAND_NOT_ALLOWED_IN_STATE`. See [Workflow API](/perennial/rust/concepts/workflows/workflow-api/).

## Quarantine

The engine quarantines a workflow run when a replay differs from the record, a body panicked, a step input changed or
a wake-up crashed too many times. A quarantined run is not failed. It waits for an operator. Read the reason, fix the
cause, then command the run.

```rust
use perennial::Reason;
use perennial::{CommandOutcome, DurableRunRef, QuarantineReason, WorkflowRunState};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Job {
    pub n: i64,
}

pub async fn repair_if_quarantined(
    app: &Client,
    run: &DurableRunRef<Job, i64, perennial::NoError>,
) -> String {
    let state = match app.state(run).await {
        Ok(state) => state,
        Err(reason) => return format!("not read: {}", reason.code()),
    };
    let quarantine = match state.state {
        WorkflowRunState::Quarantined(quarantined) => quarantined.quarantine,
        WorkflowRunState::QuarantinedWhilePaused(quarantined) => quarantined.quarantine,
        WorkflowRunState::Open(_) | WorkflowRunState::Paused(_) | WorkflowRunState::Ended(_) => {
            return "not quarantined".to_owned();
        }
    };
    match quarantine.reason {
        QuarantineReason::WorkflowCodeRaised => match app.unblock(run, &quarantine.id, "code fixed in the new deploy").await {
            CommandOutcome::Applied { .. } | CommandOutcome::AlreadyInTargetState => "unblocked".to_owned(),
            CommandOutcome::NotApplied(reason) => format!("not unblocked: {}", reason.code()),
            CommandOutcome::MaybeApplied(maybe) => format!("unblock not confirmed, call it again: {}", maybe.reason),
        },
        other => format!("left alone: {other:?} ({})", quarantine.detail),
    }
}
```

- `unblock` returns the run to the state that it had (running, paused or ending). A quarantine id never becomes current again: read the state again after a change.
- A run quarantined by `StepInputChanged` while it ran or was paused can move to a version that matches. A run quarantined while ending takes no move (`COMMAND_NOT_ALLOWED_IN_STATE`): unblock it or cancel it. Record the move first with `app.move_to_version(&run, version, reason)`, then unblock the run with `app.unblock(&run, &quarantine.id, reason)`: the run has no wake-up until the unblock, and the next wake-up replays on the new version. A graph run has no version move.
- A cancel of a run that is quarantined while ending lifts the quarantine and keeps the end.
- Find quarantined runs with `RunFilter::quarantined_workflow_runs().name("name")`. Find them before a deploy with `app.ops().replay_test(max_runs)`.

The health reads are on [Health Reads](/perennial/rust/monitoring/health-reads/). The web UI handle is on
[Web UI Mount](/perennial/rust/monitoring/web-ui-mount/).
