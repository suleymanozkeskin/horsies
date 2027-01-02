# Monitoring and operations

Every read and every command gives its outcome as a value. A read gives `Result<value, reason>`: `?` passes a failure on, and never an answer.
A read with more than one answer gives an answer enum (`PublishedReadAnswer::Published` or `NotPublishedYet`).
A command gives `CommandOutcome::Applied { applied_at }`, `AlreadyInTargetState`, `NotApplied(reason)` or `MaybeApplied(maybe)`.
After `MaybeApplied`, make the same command again. Its answer shows the state: `AlreadyInTargetState`, or `NotApplied` with the state that the command asked for (`RUN_ALREADY_ENDED` after a cancel, `NOT_QUARANTINED` after an unblock, `SCHEDULE_WAS_REMOVED` after a remove). `app.repeat` does not take it.
The `reason` of a command, a rerun and a schedule write is 1 to 1,024 bytes.
No call panics. Only a defect of the program panics, with a `PerennialDefect` payload.

All names import from the crate root: `use perennial::{...}`.
Open this page for: run reads, run lists, the event feed, queue and limit control, workers and health, the web UI, quarantines, telemetry.

## Read one run

```rust
use std::time::Duration;

use perennial::{Attempt, AttemptStop, Client, Execution, PerennialError, Reason, Task, TaskRunQueue, TaskRunRef, TaskSpec};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Job {
    pub n: i64,
}

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum JobError {
    #[perennial(code = "NEGATIVE")]
    Negative { n: i64 },
}

pub struct CheckedJob;

#[perennial::task]
impl Task for CheckedJob {
    const NAME: &'static str = "checked_job";
    type Input = Job;
    type Output = i64;
    type Error = JobError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
    }

    async fn run(_attempt: Attempt, input: Job) -> Result<i64, AttemptStop<JobError>> {
        if input.n < 0 {
            return Err(JobError::Negative { n: input.n }.into());
        }
        Ok(input.n)
    }
}

pub async fn describe(app: &Client, run: &TaskRunRef<Job, i64, JobError>) -> String {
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
| `app.state(&run)` | `Ok(TaskRunFacts)` or `Ok(WorkflowRunFacts)`: state, origin, times, idempotency key, limit place, trace id; a task adds the start bound, the queue, the operation key and the priority; a workflow adds the deadline, `allowed_commands`, version, form, pending version move. |
| `app.input(&run)` | `Ok(input)`, typed from the ref. |
| `app.attempts(&task_run)` | `Ok(Vec<AttemptFacts>)`: `Open`, `ReleasedAtDrain` or `Ended` (`end`, `ended_how`, exit facts). |
| `app.steps(&workflow_run, PageRequest::first(n))` | `Ok(Page<StepFacts>)` of step facts: `Open`, `Ended`, `Skipped`, `KeptRunning`. |
| `app.step(&workflow_run, step, Definition::definition())` | One step of a durable function by 1-based number, or one node of a graph by id. Gives the step facts and its outcome. A step of another definition, or of none (a recorded value, a sleep), gives `StepOfAnotherDefinition`. A send step and a start step run no definition: `app.steps` gives the run that they made. |
| `app.step(&graph_run, node, SIGNAL)` | One signal wait node of a graph: `Ok(payload)`, or the failure `SignalWaitTimedOut`. |
| `app.history(&run, PageRequest::first(n))` | The events of a workflow run with UTC times, in order. A task run has no history call: read its attempts. Task run events come from the feed. |
| `app.end_hooks(&workflow_run)` | `EndHooksReadAnswer::Found(runs)` (the runs that the end hooks started) or `SubjectNotEnded`. |
| `app.step_end_hooks(&workflow_run, step)` | The runs that the end hooks of one step or one node started. `step` is a 1-based step number or a node id. |
| `app.published(&run, VALUE)` | `PublishedReadAnswer::Published(value)` or `NotPublishedYet`. |
| `app.workflow_run(&id)` | `EncodedWorkflowRunRef::DurableFunction(..)` or `Graph(..)`: the ref of a workflow run from its id alone (a log line, an event). |
| `app.run_for_key(Definition::definition(), "key")` | `RunForKeyAnswer::Found(KeyedRun::Open(..) \| KeyedRun::Ended(..))` or `NoRunForKey`: the run that a `Once` key names. |

States: a task run is `TaskRunState::Open(TaskRunOpen { code, .. })` with code `Waiting`, `WaitsForWorkflowRun`, `Claimed`, `Running`, `Cancelling`, or `TaskRunState::Ended(RunEnded { end, .. })`.
A workflow run is `WorkflowRunState::Open` (`Active`, `Ending`), `Paused`, `Quarantined`, `QuarantinedWhilePaused` or `Ended`.
`RunEnded.end` is `RunEndKind::Completed`, `Failed`, `Cancelled` or `DeadlinePassed`. A state has a text form: `OPEN RUNNING`, `ENDED COMPLETED`.

Waits that read changes: `app.wait(&run, max_wait)` (the end), `app.wait_change(&run, max_wait)` and `app.wait_change_after(&run, &token, max_wait)` (workflow state),
`app.wait_published(&run, VALUE, max_wait)` and `wait_published_after(..)`, `app.wait_reply(&signaled, max_wait)`, `app.wait_output(&run, after, max_wait)` (live output chunks of a task).
`Duration::ZERO` reads the current answer once. A pause never ends a wait.

## List runs

```rust
use perennial::{NOT_COMPLETED_ENDS, PageRequest, RunFilter, RunSummary};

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

pub fn run_text(summary: &RunSummary) -> String {
    match summary {
        RunSummary::Task(task) => format!("task {} {} {}", task.name, task.run_id, task.state),
        RunSummary::Workflow(workflow) => {
            format!("workflow {} v{} {} {}", workflow.name, workflow.workflow_version, workflow.run_id, workflow.state)
        }
    }
}
```

- Filters: `RunFilter::open_task_runs()`, `ended_task_runs()` (without the runs of steps), `open_workflow_runs()` (active, paused and ending), `ended_workflow_runs(ChildRuns)`, `quarantined_workflow_runs()`, `children_of(&run)`, `steps_of(&run)` and `reruns_of(&run)`.
- Each list has its own narrowings, and another one does not compile: `.states(&[..])` of an open list, `.ends(&[..])` of an ended list, `.reasons(&[..])` of the quarantined runs. Each of these lists takes `.definition(Definition::definition())` or `.name("x")`, and `.before(timestamp)`. `.name("x")` matches every registered version of a workflow; `.definition(..)` matches one version. A set that you do not give is every member; an empty one is an `InvalidCall`. `NOT_COMPLETED_ENDS` holds `Failed`, `Cancelled` and `DeadlinePassed`.
- A workflow row holds the id of its run and its `form`. Act on it with no read for each run: `DurableRunRef::of_id(row.run_id)` for `WorkflowForm::DurableFunction`, `GraphRunRef::of_id(row.run_id)` for `WorkflowForm::Graph`, `TaskRunRef::of_id(row.run_id)` for a task row. These refs leave the values encoded; `Definition::ref_of(id)` gives a typed ref.
- `PageRequest::first(size)` and `PageRequest::after(cursor, size)`: size is 1 to 1,000. Page until `next_page` is `None`.
- `children_of`, `steps_of` and `reruns_of` list the open and the ended runs together. The other lists do not. Read the open list first and the ended list after it: a run that ends in between is in both, and none is missed. Pass `.before(..)` from `app.ops().database_time().await` to pin the end of a list while you page.

## Event feed

The feed is a sequenced, durable stream of events (task run sent and ended, workflow run started, ended, state changed, quarantined, signals, step records, schedule fire refusals, refused held calls, child process incidents, task placement changes: `FeedEvent::TaskPlacementChanged`). A `match` over every `FeedEvent` needs each arm.
A registered reader keeps its unread events for `max_lag` (at least 1 minute). The position that you pass as `acknowledge_to` acknowledges every event up to it. Retention may drop every event up to `acknowledge_to`: pass only the position of the last event that you processed.

```rust
use perennial::{FeedEvent, FeedPosition, FeedReadOutcome, FeedStart, FeedRegisterOutcome, TaskRunEvent};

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

- `acknowledge_and_read` gives at most 1,000 events. Every event has its own `position`: save one, and a restart resumes at the next event.
- `NotRead(FeedGap)`: the reader lagged past `max_lag` and events were lost. Read on from its `lowest_position`. `NotRead(FeedReaderNotRegistered)`: register first.
- A feed write (`register`, `unregister`, `acknowledge_and_read`) has a `Maybe` outcome that the same call again repairs.
- `app.ops().on_notice(handler)` registers a handler for the events that this worker writes. It is best effort. The handler runs in a child process of the worker, not in the program that called `serve`: a counter or another variable of that program does not change. Send the result out of the process, for example as a log line or to a metrics service. Use the feed for durable delivery.

## Queues, limits, schedules

- `app.queues().state("name")` gives `Ok(QueueState { state, waiting, claimed, .. })` with `QueueStateCode::Claiming` or `Paused`. `app.queues().pause("name", reason)` stops new claims; running attempts go on. `resume` reverses it.
  A run that waits in a paused queue can pass its deadline (`DEADLINE_PASSED_WHILE_QUEUE_PAUSED`).
- Exit codes of a child process, in the log of the worker: 71 the worker is gone, 72 a broken frame of the worker, 73 wrong arguments, 75 the start failed, 78 another protocol version, 80 the core stopped and 84 the engine panicked (both after a body began), 83 the lease of its runs ended, 86 a defect of Perennial before any body began (it blames no run), 173 a start hook failed.
- A task that crashes shared child processes is found by its name. After a crash, the next attempt of each suspected task runs alone; a task that crashes there, blocks the runtime or does not stop runs alone until 100 attempts in a row end without a crash.
  `app.tasks().state("name")` gives `Ok(TaskState)`: `SharesProcess`, `OnTest { runs_left, since }` or `RunsAlone { cause, since, runs_without_crash }`.
  After a repair call `app.tasks().share_again("name", "reason")`. `app.tasks().run_alone("name", "reason")` lets each new attempt run alone until then.
  `check --live` gives the finding `TASK_RUNS_ALONE` (`CheckProblemCode::TaskRunsAlone`) for such a task. A worker without isolated processes runs one such attempt at a time.
- `app.limits().state("name")` gives the live and initial `max_open`. `app.limits().set_max_open("name", n, reason)` sets the live bound (1 to 10,000).
  It gives `LimitSetMaxOpenOutcome::MaxOpenChanged(..)`, `NotApplied(..)` or `MaybeApplied(..)`.
  `app.limits().list_runs("name", LimitKey::All, Some(LimitRole::WaitsForPlace), PageRequest::first(n))` lists runs that hold or wait for a place.
- `app.schedules().state("name")`, `pause`, `resume`, `fire`, `fires(name, from, to, page)`. See `configs.md`.

## Workers and health

- `app.ops().health().await` gives `Ok(HealthReport)`: one entry per worker (`WorkerEntry::Reported(WorkerFacts)`, or `WorkerEntry::WithoutSnapshot`) and a list of named checks
  (`Schema`, `FutureIdRanges`, `FeedReaderLag`, `TaskBodyMissing`, ...), each `HealthCheckStatus::Passing` or `Failing`, with a detail. `FeedSequencerLag` fails when an event group has waited for 10 seconds or longer: the sequencer stopped, or it is too slow.
  `refused_held_calls` counts the held calls that were refused at their apply in the last 24 hours, by code. It is a fact, and no check fails for it. `check --live` lists the same counts as the finding `HELD_CALLS_REFUSED`.
- Worker states: `WorkerStateCode::Live`, `DrainRequested`, `Stopped`, `DeclaredDead`.
- `app.ops().drain_worker(&worker_id, reason)` asks a worker to finish its running work and claim nothing new. A run that it claimed and did not begin goes back to the queue. An attempt is released with no failure and no retry only when its body returns the `WorkerDraining` stop request.
- `app.ops().check_live()` runs the live checks (see `configs.md`). `app.ops().registered_workflow(name, version)` lists the registered versions of a workflow.

## Quarantine: a workflow run that cannot go on

The engine quarantines a workflow run when a replay differs from the record, a body panicked, a step input changed, a recorded value does not decode, or a wake-up crashed too many times.
A quarantined run is not failed. It waits for an operator. Read the reason, fix the cause, then command the run.

```rust
use perennial::{
    CommandOutcome, DurableRunRef, QuarantineReason, WorkflowRunQuarantined, WorkflowRunQuarantinedWhilePaused,
    WorkflowRunState,
};

pub async fn repair_if_quarantined(app: &Client, run: &DurableRunRef<Job, i64, JobError>) -> String {
    let state = match app.state(run).await {
        Ok(state) => state,
        Err(reason) => return format!("not read: {}", reason.code()),
    };
    let quarantine = match state.state {
        WorkflowRunState::Quarantined(WorkflowRunQuarantined { quarantine, .. })
        | WorkflowRunState::QuarantinedWhilePaused(WorkflowRunQuarantinedWhilePaused { quarantine, .. }) => quarantine,
        WorkflowRunState::Open(_) | WorkflowRunState::Paused(_) | WorkflowRunState::Ended(_) => {
            return "not quarantined".to_owned();
        }
    };
    match quarantine.reason {
        QuarantineReason::WorkflowCodeRaised => {
            match app.unblock(run, &quarantine.id, "code fixed in the new deploy").await {
                CommandOutcome::Applied { .. } | CommandOutcome::AlreadyInTargetState => "unblocked".to_owned(),
                CommandOutcome::NotApplied(reason) => format!("not unblocked: {}", reason.code()),
                CommandOutcome::MaybeApplied(maybe) => format!("unblock not confirmed, call it again: {}", maybe.reason),
            }
        }
        other => format!("left alone: {other:?} ({})", quarantine.detail),
    }
}
```

- `unblock` returns the run to the state that it had (running, paused or ending). A quarantine id never becomes current again: read the state again after a change.
- A run quarantined by `StepInputChanged` can move to a version that matches. Record the move first with `app.move_to_version(&run, version, reason)`, then unblock the run with `app.unblock(&run, &quarantine.id, reason)`: the run has no wake-up until the unblock, and the next wake-up replays on the new version. A run that was quarantined while ending takes no move (`COMMAND_NOT_ALLOWED_IN_STATE`): unblock or cancel it. A graph run has no version move.
- A cancel of a run that is quarantined while ending lifts the quarantine and keeps the end.
- Find them with `RunFilter::quarantined_workflow_runs().name("name")`. Find them before a deploy with `app.ops().replay_test(max_runs)`.

## Web UI

`app.ops().web_ui(access, false)` gives a `WebUi`. `web.handle(request).await` takes a `WebUiRequest` (`method`, `path` with its query, `headers`, `body`, `base_path`) and gives a `WebUiResponse` (`status`, `headers`, `body` as bytes).
The Rust client has no router: call `handle` from your own HTTP server route. Make one `WebUi` and keep it: it keeps its last readings of the cluster.

```rust
use perennial::{WebUi, WebUiRequest, WebUiResponse};

/// `web` is open to every caller under `localhost`.
pub async fn read_web_meta(web: &WebUi) -> WebUiResponse {
    let headers = vec![("host".to_owned(), "localhost".to_owned())];
    web.handle(WebUiRequest { headers, ..WebUiRequest::get("/api/meta") }).await
}
```

- One request of the page waits up to 20 s for events. Set the idle limit of your server and your proxy above that.
- Reads are under `/api` (`/api/meta`, `/api/tasks`, `/api/workflows`, `/api/queues`, `/api/schedules`, `/api/quarantines`, ...). Pages take `size=` and `after=`. A page gives `has_more` and `next_cursor`: pass `next_cursor` as `after=`, and read on until `has_more` is `false`. A page of `/api/tasks` with `task_name` or `origin` looks at 10,000 runs at most, so it can hold fewer entries than `size`, or none, and still have a next page. The JSON writes a run id in its text form (`tr_...`, `wr_...`), and a path takes that text or the UUID.
- `web_ui(access, true)` serves the commands to a caller of the level `ViewAndCommand`: give `handle` the headers and the body of the request. A command needs the header `X-Perennial-Intent: action`.
- `base_path` is the mount path, such as `/ops`. `path` may have it or not.
- Options: `.trace_link(&link)` with `let link: TraceLink = "https://traces.example.com/{trace_id}".parse()?` (another text refuses `TextFormMalformed`) and `.style_sheet_url("/brand.css")`.
- The URL of `.style_sheet_url(..)` is a path of your site, or an `http` or `https` URL whose host has only letters, digits, `.` and `-` (a name or an IPv4 address), with a port or none and no user name. A text that is empty, has a space at its start or end, a control character or a `\`, and every other URL, is a `PerennialDefect` (a panic) where you make the `WebUi`. The page loads styles, fonts and pictures only from its own origin and from the origin of that URL, and scripts only from its own origin. A frame on another origin is refused; a frame on the same origin works.
- `GET /api/health` answers 200 when each check is `PASSING` and 503 when one is `FAILING`, with the checks in the body: give it to an uptime checker, which needs the level `View`. A 503 with no `checks` has another cause: the read failed, or the access rule could not decide.
- `access` is required. `WebAccess::checked_by(rule)`: `rule` takes a `WebAccessRequest` and gives a future of `Ok(WebAccessLevel::{NoAccess, View, ViewAndCommand})`, or of `Err(AccessRuleFailed { cause })` when it cannot decide (the caller gets 503, only the log gets the cause), for each read and command, from `request.headers` (lower-case names). `WebAccess::open_to_every_caller(hosts)`: each caller that reaches the server, under these host names with no port; another host gets 421. Use it only for a server that checks its callers itself or that only trusted callers reach.
- A rule must read a credential (a cookie, a token). A rule that gives `View` without one is an open door and must check `request.headers.get("host")`. A rule has no time limit of its own: set a request timeout in the server.

## Telemetry

`Telemetry::new().logs(LogFormat::Json).metrics(MetricsEndpoint::new(9464)).otlp_trace_endpoint("http://collector:4318/v1/traces")` goes in `Config::telemetry(..)`.
Logs are text by default. The worker and its child processes write the records of the levels INFO, WARNING and ERROR to stderr. A process with a global `tracing` subscriber of its own keeps it, and the worker installs none. In its filter, `perennial_core=debug` covers every event of the core. The metrics endpoint listens on `localhost` by default: only the same container or pod reaches it. For a Prometheus on another host or a Kubernetes `httpGet` probe (`/livez`, `/readyz`), give the host: `MetricsEndpoint::new(9464).host("0.0.0.0")`. The endpoint has no authentication. A task attempt runs inside a span; `trace_id` of a run is captured from the context of the send.
`app.ops().on_notice(handler)` and the feed carry run events for your own metrics. A handler sends its numbers out of its own process (see `Event feed`).

The metrics endpoint serves the metrics of Perennial only. A counter that a body changes stays in the memory of its child process: nothing exports it, and it is gone when the child ends. Three ways work:

1. Count ends. `perennial_task_attempts_total` has the labels `task`, `outcome` and `error_code`: declare an error code for each case that you want to count.
2. Count from the events: `on_notice` (best effort), or a reader of the feed (no event is missed).
3. Push from the child: set up a metrics client that sends its numbers out in `.child_process_start(..)`. Each child is a source of its own, so give each one its own instance name. Bind no port there: a worker has more than one child. A child that ends can lose its last numbers.

The endpoint of a worker serves the metrics of that worker. The route `/metrics` of the web UI serves the metrics of the whole database (waiting work, live workers, schedules), and the `access` of the web UI must let the scraper in with `View`. The alert rules are in `deploy/prometheus/perennial-alerts.yaml` of the Perennial repository. Remove `PerennialFleetSeriesAbsent` when you run no web UI.

## Run it on the test runtime

```rust
use perennial::{Definitions, QueueStateCode, SendOutcome, TestRuntime, TestSettings, WebAccess};

pub async fn run_monitoring_example(database_url: &str) -> Result<(), Box<dyn std::error::Error>> {
    let definitions = Definitions::new().task::<CheckedJob>();
    TestRuntime::run(definitions, TestSettings::new(database_url), async |rt| -> Result<(), Box<dyn std::error::Error>> {
        let app = rt.app();
        let run = match app.send(CheckedJob::call(Job { n: -1 })).await {
            SendOutcome::Sent(sent) => sent.run,
            other => return Err(format!("expected Sent, got {other:?}").into()),
        };
        rt.run_until_idle(50).await?;

        let failed = list_not_completed(app).await?;
        assert_eq!(failed.len(), 1);
        match &failed[0] {
            RunSummary::Task(task) => assert_eq!(&task.run_id, run.id()),
            RunSummary::Workflow(_) => return Err("expected a task run".into()),
        }
        assert!(run_text(&failed[0]).contains("checked_job"));
        assert!(describe(app, &run).await.contains("checked_job"));

        let attempts = app.attempts(&run).await?;
        assert_eq!(attempts[0].to_string(), "ENDED FAILED");

        match app.queues().pause("default", "deploy").await {
            CommandOutcome::Applied { .. } => {}
            other => return Err(format!("expected Applied, got {other:?}").into()),
        }
        assert_eq!(app.queues().state("default").await?.state, QueueStateCode::Paused);
        match app.queues().resume("default", "deploy done").await {
            CommandOutcome::Applied { .. } => {}
            other => return Err(format!("expected Applied, got {other:?}").into()),
        }

        let health = app.ops().health().await?;
        assert!(!health.checks.is_empty());
        let position = drain_feed(app, None).await?;
        let _ = position;
        let web = app.ops().web_ui(WebAccess::open_to_every_caller(["localhost"]), false);
        assert_eq!(read_web_meta(&web).await.status, 200);
        Ok(())
    })
    .await
}
```
