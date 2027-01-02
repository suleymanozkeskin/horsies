# Monitoring and operations

Every read and every command gives its outcome as a value. A read gives `Found(value)` or `NotRead(reason)` (or a call-specific word such as `Published`).
A command gives `Applied`, `AlreadyInTargetState`, `NotApplied(reason)` or `MaybeApplied`. A command sets a state. After `MaybeApplied`, make the same command again. Its answer shows the state: `AlreadyInTargetState`, or `NotApplied` with the state that the command asked for (`RUN_ALREADY_ENDED` after a cancel, `NOT_QUARANTINED` after an unblock, `SCHEDULE_WAS_REMOVED` after a remove). `app.repeat` does not take `MaybeApplied`. The `reason` of a command, a rerun and a schedule write is 1 to 1,024 bytes.
No call raises. Only a defect of the program raises `PerennialDefect`.

All names import from the top level (`from perennial import ...`), except the names of the outcome sets (`SendOutcome`, `StepOutcome`, `NodeOutcome`), which are in `perennial.sets`.
Open this page for: run reads, run lists, the event feed, queue and limit control, workers and health, the web UI, quarantines, telemetry.

## Read one run

```python
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, AsyncPerennial, Err, Execution, Found, NotRead, Ok, TaskResult, TaskRunRef


@dataclass(frozen=True)
class Job:
    n: int


class Rejected(perennial.Error, code='REJECTED'):
    why: str


@perennial.task('checked_job', execution=Execution.SHARED, timeout=timedelta(seconds=10))
async def checked_job(attempt: AsyncAttempt, input: Job) -> TaskResult[int, Rejected]:
    if input.n < 0:
        return Err(Rejected(why='negative'))
    return Ok(input.n)


async def describe(app: AsyncPerennial, run: TaskRunRef[Job, int, Rejected]) -> str:
    match await app.state(run):
        case Found(state):
            return f'{state.task_name} {state.state} on {state.queue} sent {state.sent_at.isoformat()}'
        case NotRead(reason):
            return f'not read: {reason.code} (retry: {reason.retry})'
```

| Call | Gives |
|---|---|
| `app.state(run)` | `Found(TaskRunFacts)` or `Found(WorkflowRunFacts)`: state, origin, times, idempotency key, limit place, trace id; a task adds the start bound, the queue, the operation key and the priority; a workflow adds the deadline, `allowed_commands`, version, form, pending version move. |
| `app.input(run)` | `Found(input)`, typed from the ref. |
| `app.attempts(task_run)` | `Found(tuple[AttemptFacts])`: `AttemptOpen`, `AttemptReleasedAtDrain` or `AttemptEnded` (`end`, `ended_how`, exit facts). |
| `app.steps(workflow_run, page_size=n)` | `Found(Page)` of step facts: `StepOpen`, `StepEnded`, `StepSkipped`, `StepKeptRunning`. |
| `app.step(durable_run, 1, task)` / `app.step(graph_run, 'node_id', task)` | One step of a durable function by number, or one node of a graph by id. The third argument is the definition of the step or node. A step of another definition, or of none (a recorded value, a sleep), gives `STEP_OF_ANOTHER_DEFINITION`. A send step and a start step run no definition: `app.steps` gives the run that they made. |
| `app.step(graph_run, 'node_id', SignalClass)` | One signal wait node of a graph: `Completed(payload)`, or the failure `SIGNAL_WAIT_TIMED_OUT`. |
| `app.history(workflow_run, page_size=n)` | The events of a workflow run with UTC times, in order. It takes no task run. |
| `app.end_hooks(workflow_run)` | The runs that the end hooks started. `app.end_hooks(run, step=1)` and `app.end_hooks(graph_run, step='node_id')` read the runs that the end hooks of one step or one node started. |
| `app.published(run, value_decl)` | `Published(value)` or `NotPublishedYet`. |
| `app.workflow_run(run_id)` | The ref of a workflow run from its id alone (a log line, an event). Match `DurableRunRef` or `GraphRunRef`. |
| `app.run_for_key(definition, 'key')` | The run that a `Once` key names, open or ended. |

States: a task run is `TaskRunOpen(code)` with code `WAITING`, `WAITS_FOR_WORKFLOW_RUN`, `CLAIMED`, `RUNNING`, `CANCELLING`, or `RunEnded(end)`.
A workflow run is `WorkflowRunOpen` (`ACTIVE`, `ENDING`), `WorkflowRunPaused`, `WorkflowRunQuarantined`, `WorkflowRunQuarantinedWhilePaused` or `RunEnded`.
`RunEnded.end` is `COMPLETED`, `FAILED`, `CANCELLED` or `DEADLINE_PASSED`.

Waits that read changes: `app.wait(run, max_wait=)` (the end), `app.wait_change(run, after=token, max_wait=)` (workflow state),
`app.wait_published(...)`, `app.wait_reply(sent, max_wait=)`, `app.wait_output(run, ...)` (live output chunks of a task).
`app.wait_output` gives `OutputRead`, `OutputCut` (the output limit was reached), `OutputDone` or `NoOutputYet`.
`max_wait=timedelta(0)` reads the current answer once. A pause never ends a wait.

## List runs

```python
from perennial import NOT_COMPLETED_ENDS, RunFilter, RunSummary, TaskRunSummary, WorkflowRunSummary


async def list_failed(app: AsyncPerennial) -> list[RunSummary]:
    match await app.ops.list_runs(RunFilter.ended_task_runs(ends=NOT_COMPLETED_ENDS), page_size=100):
        case Found(page):
            return list(page.items)
        case NotRead(reason):
            raise RuntimeError(f'list not read: {reason.code}')


def run_text(summary: RunSummary) -> str:
    match summary:
        case TaskRunSummary(run_id=run_id, name=name, state=state):
            return f'task {name} {run_id.to_text()} {state}'
        case WorkflowRunSummary(run_id=run_id, name=name, workflow_version=version, state=state):
            return f'workflow {name} v{version} {run_id.to_text()} {state}'
```

- Filters: `RunFilter.open_task_runs(task=, states=, before=)`, `ended_task_runs(task=, ends=, before=)` (without the runs of steps),
  `open_workflow_runs(workflow=, states=, before=)` (active, paused and ending), `ended_workflow_runs(children=, workflow=, ends=, before=)` (`children` is needed: `ChildRuns.INCLUDED` or `LEFT_OUT`),
  `quarantined_workflow_runs(workflow=, reasons=, before=)`, `children_of(run)`, `steps_of(run)`, `reruns_of(run)`.
- `states`, `ends` and `reasons` are frozen sets of the codes. A set that you leave out is every member; an empty one is an `InvalidCall`. `NOT_COMPLETED_ENDS` holds `FAILED`, `CANCELLED` and `DEADLINE_PASSED`.
- A `str` name matches every registered version of a definition.
- A workflow row holds the id of its run and its `form`. Act on it with no read for each run: `DurableRunRef.of_id(row.run_id)` for `RunForm.DURABLE_FUNCTION`, `GraphRunRef.of_id(row.run_id)` for `RunForm.GRAPH`, `TaskRunRef.of_id(row.run_id)` for a task row. These refs leave the values encoded; `definition.ref(row.run_id)` gives a typed ref.
- `page_size` is 1 to 1,000. Page with `after=page.next_page` until it is `None`.
- `RunFilter.children_of`, `steps_of` and `reruns_of` list the open and the ended runs together. The other lists do not. Read the open list first and the ended list after it: a run that ends in between is in both, and none is missed. Pass `before=` from `app.ops.database_time()` to pin the end of a list while you page.

## Event feed

The feed is a sequenced, durable stream of events (task run sent and ended, workflow run started, ended, state changed, quarantined, signals, step records, schedule fire refusals, child process incidents, task placement changes: `TaskPlacementChangedEvent`). A `match` over every event needs each case.
A registered reader keeps its unread events for `max_lag` (at least 1 minute). The position that you pass as `acknowledge_to` acknowledges every event up to it. Retention may drop every event up to `acknowledge_to`: pass only the position of the last event that you processed.
The first read uses the `position` that `register` gives (`ReaderRegistered` or `ReaderAlreadyRegistered`). A first read with `acknowledge_to=` set to `app.feed.current_position()` skips every unread event.
`app.feed.unregister(name)` removes a reader. After `MaybeReaderRegistered` or `MaybeAcknowledged`, make the same call again.

```python
from datetime import timedelta

from perennial import FeedEmpty, FeedPosition, FeedStart, FeedWindow, ReaderAlreadyRegistered, ReaderRegistered, TaskRunEndedEvent


async def drain_feed(app: AsyncPerennial, position: FeedPosition | None) -> FeedPosition | None:
    match await app.feed.register('audit', start=FeedStart.OLDEST, max_lag=timedelta(hours=6)):
        case ReaderRegistered(position=start) | ReaderAlreadyRegistered(position=start):
            pass
        case other:
            raise RuntimeError(f'feed reader not registered: {other}')
    current = position if position is not None else start
    match await app.feed.acknowledge_and_read('audit', acknowledge_to=current, max_wait=timedelta(seconds=1)):
        case FeedWindow(events=events, last_position=last):
            for item in events:
                if isinstance(item.event, TaskRunEndedEvent):
                    print(item.at.isoformat(), item.event.run_id)
            return last
        case FeedEmpty(position=same):
            return same
        case other:
            raise RuntimeError(f'feed read failed: {other}')

```

- `acknowledge_and_read` gives at most 1,000 events. Every event has its own `position`: save one, and a restart resumes at the next event.
- `NotRead(FeedGap)`: the reader lagged past `max_lag` and events were lost. Read on with `acknowledge_to=reason.lowest_position`. `NotRead(FeedReaderNotRegistered)`: register first.
- `app.ops.on_notice(handler)` registers a handler for the events that this worker writes. It is best effort. Call it before `serve()` on an app that has a `Worker`, at most 32 times; every other call raises `PerennialDefect`. The handler is a `def` function: nothing awaits an `async def` handler. The handler runs in a child process of the worker, not in the program that called `serve`: a counter or another variable of that program does not change. Send the result out of the process, for example as a log line or to a metrics service. Use the feed for durable delivery.

## Queues, limits, schedules

- `app.queues.state('name')` gives `QueueState(state, waiting, claimed)`. `app.queues.pause('name', reason=)` stops new claims; running attempts go on. `resume` reverses it.
  A run that waits in a paused queue can pass its deadline (`DEADLINE_PASSED_WHILE_QUEUE_PAUSED`).
- Exit codes of a child process, in the log of the worker: 71 the worker is gone, 72 a broken frame of the worker, 73 wrong arguments, 74 threads of the body still ran at the stop, 75 the start failed, 76 a forked child did not reach the worker, 78 another protocol version, 80 the core stopped and 84 the engine panicked (both after a body began), 83 the lease of its runs ended, 86 a defect of Perennial before any body began (it blames no run), 173 a start hook failed.
- A task that crashes shared child processes is found by its name. After a crash, the next attempt of each suspected task runs alone; a task that crashes there runs alone until 100 attempts in a row end without a crash. So does a task that crashes a new child process alone, blocks the event loop of its child process, or does not stop.
  `app.tasks.state('name')` gives `Found` of `SharesProcess()`, `OnTest(runs_left, since)` or `RunsAlone(cause, since, runs_without_crash)`.
  After a repair call `app.tasks.share_again('name', reason=)`. `app.tasks.run_alone('name', reason=)` lets each new attempt run alone until then.
  The live check names such a task as `TASK_RUNS_ALONE`. A worker without `IsolatedProcesses` runs one such attempt at a time.
- `app.limits.state('name')` gives the live and initial `max_open`. `app.limits.set_max_open('name', max_open=n, reason=)` sets the live bound (1 to 10,000).
  `app.limits.list_runs('name', role=LimitPlace.WAITS_FOR_PLACE, page_size=)` lists runs that hold or wait for a place.
- `app.schedules.state('name')`, `pause`, `resume`, `fire`, `fires(name, page_size=)`. See `configs.md`.

## Workers and health

- `app.ops.health()` gives `Found(HealthReport)`: one entry per worker (`WorkerFacts` with its snapshot, or `WorkerWithoutSnapshot`) and a list of named checks
  (`SCHEMA`, `FUTURE_ID_RANGES`, `FEED_READER_LAG`, ...), each `PASSING` or not, with a detail. `FEED_SEQUENCER_LAG` fails when an event group has waited for 10 seconds or longer: the sequencer stopped, or it is too slow.
  `refused_held_calls` counts the held calls that were refused at their apply in the last 24 hours, by code. It is a fact, and no check fails for it. `check --live` lists the same counts as the finding `HELD_CALLS_REFUSED`.
- Worker states: `LIVE`, `DRAIN_REQUESTED`, `STOPPED`, `DECLARED_DEAD`.
- `app.ops.drain_worker(worker_id, reason=)` asks a worker to finish its running work and claim nothing new. A run that it claimed and did not begin goes back to the queue. An attempt is released with no failure and no retry only when its body returns the `WORKER_DRAINING` stop request.
- `app.ops.check_live()` runs the live checks (see `configs.md`). `app.ops.registered_workflow(name)` lists the registered versions of a workflow.

## Quarantine: a workflow run that cannot go on

The engine quarantines a workflow run when a replay differs from the record, a body raised an exception, a step input changed, a recorded value does not decode, or a wake-up crashed too many times.
A quarantined run is not failed. It waits for an operator. Read the reason, fix the cause, then command the run.

```python
from perennial import (
    DurableRunRef, GraphRunRef, QuarantineReason, WorkflowRunQuarantined, WorkflowRunQuarantinedWhilePaused, WorkflowRunFacts,
)


async def repair_if_quarantined(app: AsyncPerennial, run: DurableRunRef[object, object, object] | GraphRunRef[object, object]) -> str:
    match await app.state(run):
        case Found(WorkflowRunFacts(state=WorkflowRunQuarantined(quarantine=quarantine))) | Found(
            WorkflowRunFacts(state=WorkflowRunQuarantinedWhilePaused(quarantine=quarantine))
        ):
            if quarantine.reason is QuarantineReason.WORKFLOW_CODE_RAISED:
                outcome = await app.unblock(run, quarantine=quarantine.id, reason='code fixed in the new deploy')
                return f'unblock: {outcome}'
            return f'left alone: {quarantine.reason} ({quarantine.detail})'
        case Found():
            return 'not quarantined'
        case NotRead(reason):
            return f'not read: {reason.code}'
```

- `unblock` returns the run to the state that it had (running, paused or ending). A quarantine id never becomes current again: read the state again after a change.
- A run quarantined by `STEP_INPUT_CHANGED` can move to a version that matches. Record the move first with `app.move_to_version(run, version=2, reason=)`, then unblock the run with `app.unblock(run, quarantine=quarantine.id, reason=)`: the run has no wake-up until the unblock, and the next wake-up replays on the new version. A graph run has no version move.
- A cancel of a run that is quarantined while ending lifts the quarantine and keeps the end.
- Find them with `RunFilter.quarantined_workflow_runs(workflow='name')`. Find them before a deploy with `app.ops.replay_test(max_runs=...)`.

## Web UI

`app.ops.web_ui(access=..., allow_commands=False)` gives an ASGI 3.0 app. Serve it with any ASGI server, or mount it in an ASGI framework. `allow_commands=False` is read only. Options: `trace_link=` takes the `TraceLink` of `TraceLink.parse('https://traces.example.com/{trace_id}')` (`Ok`, or `Err` with `TEXT_FORM_MALFORMED`) and links the trace id of a task, and `style_sheet_url=` adds your style sheet to the page. One request of the page waits up to 20 s for events. Set the idle limit of your server and your proxy above that.

<!-- check: skip partial -- uvicorn is not installed in the test environment -->
```python
import uvicorn
from perennial import WebAccess


def serve_web(app: AsyncPerennial) -> None:
    access = WebAccess.open_to_every_caller(hosts=['127.0.0.1', 'localhost'])
    uvicorn.run(app.ops.web_ui(access=access, allow_commands=False), host='127.0.0.1', port=8080)
```

- Reads are under `/api` (`/api/meta`, `/api/tasks`, `/api/workflows`, `/api/queues`, `/api/schedules`, `/api/quarantines`, ...). Pages take `size=` and `after=`. A page gives `has_more` and `next_cursor`: pass `next_cursor` as `after=`, and read on until `has_more` is `false`. A page of `/api/tasks` with `task_name` or `origin` looks at 10,000 runs at most, so it can hold fewer entries than `size`, or none, and still have a next page. The JSON writes a run id as `to_text()` does (`tr_...`, `wr_...`), and a path takes that text or the UUID.
- A command (pause, resume, cancel, unblock, queue pause) is a `POST` that carries the header `x-perennial-intent: action`. Without it the request is refused before any command runs.
- `GET /api/health` answers 200 when each check is `PASSING` and 503 when one is `FAILING`, with the checks in the body: give it to an uptime checker, which needs the level `VIEW`. A 503 with no `checks` has another cause: the read failed, or the access rule could not decide.
- `access` is required. `WebAccess.checked_by(rule)`: `rule` is async, takes a `WebAccessRequest`, and gives `Ok(WebAccessLevel.NO_ACCESS)`, `VIEW` or `VIEW_AND_COMMAND`, or `Err(AccessRuleFailed(cause))` when it cannot decide (the caller gets 503, only the log gets the cause), for each read and command, from `request.headers` (lower-case names). `WebAccess.open_to_every_caller(hosts=[...])`: each caller that reaches the server, under these host names with no port; another host gets 421. Use it only for a server that checks its callers itself or that only trusted callers reach.
- A rule must read a credential (a cookie, a token). A rule that gives `VIEW` without one is an open door and must check `request.headers['host']`. A rule has no time limit of its own: set a request timeout in the server.
- A command needs `allow_commands=True` and the level `VIEW_AND_COMMAND`.
- `style_sheet_url=` is a path of your site, or an `http` or `https` URL whose host has only letters, digits, `.` and `-` (a name or an IPv4 address), with a port or none and no user name. A text that is empty, has a space at its start or end, a control character or a `\`, and every other URL, is a `PerennialDefect` at `web_ui(...)`. The page loads styles, fonts and pictures only from its own origin and from the origin of that URL, and scripts only from its own origin. A frame on another origin is refused; a frame on the same origin works.

## Telemetry

`Telemetry(logs=LogFormat.JSON, metrics=MetricsEndpoint(port=9464), otlp_trace_endpoint='http://collector:4318/v1/traces')` goes in `create(..., telemetry=...)`.
Logs are text by default: the core records go to Python `logging`, to the loggers `perennial.*`. A record is written when its level is at or above the effective level of its logger (WARNING when you set none). With `LogFormat.JSON` the worker and its child processes write the core records as JSON lines on stderr, and only the records of your code go to Python `logging`. A log field writes an id in the text form of `to_text()`: `wr_...` for a workflow run, `tr_...` for a task run, `wk_...` for a worker. The metrics endpoint listens on `localhost` by default: only the same container or pod reaches it. For a Prometheus on another host or a Kubernetes `httpGet` probe (`/livez`, `/readyz`), give the host: `MetricsEndpoint(port=9464, host='0.0.0.0')`. The endpoint has no authentication. A task attempt runs inside a span; `trace_id` of a run is captured from the context of the send.
The repository has Prometheus alert rules for these metrics: `deploy/prometheus/perennial-alerts.yaml`. Its rule `PerennialFleetSeriesAbsent` needs the fleet metrics that the web UI serves at `/metrics`: remove the rule when you run no web UI. Every metric is at https://suleymanozkeskin.github.io/perennial/observability/metric-reference/.
`app.ops.on_notice(handler)` and the feed carry run events for your own metrics. A handler sends its numbers out of its own process (see `Event feed`).

The metrics endpoint serves the metrics of Perennial only. A counter that a body changes stays in the memory of its child process: nothing exports it, and it is gone when the child ends. Three ways work:

1. Count ends. `perennial_task_attempts_total` has the labels `task`, `outcome` and `error_code`: declare an error code for each case that you want to count.
2. Count from the events: `on_notice` (best effort), or a reader of the feed (no event is missed).
3. Push from the child: set up a metrics client that sends its numbers out in `child_process_start=`. Each child is a source of its own, so give each one its own instance name. Bind no port there: a worker has more than one child. A child that ends can lose its last numbers.

## Run it on the test runtime

<!-- check: run run_monitoring_example -->
```python
from perennial import Applied, Definitions, TestRuntime


async def run_monitoring_example(url: str) -> None:
    created = await TestRuntime.create(Definitions(tasks=(checked_job,)), url=url)
    match created:
        case Ok(runtime):
            pass
        case Err(error):
            raise SystemExit(f'test runtime refused: {error.code}')
    async with runtime:
        app = runtime.app
        sent = await app.send(checked_job, Job(n=-1))
        assert isinstance(sent, perennial.Sent)
        perennial.ignore(await runtime.run_until_idle(max_items=50))

        failed = await app.ops.list_runs(RunFilter.ended_task_runs(ends=NOT_COMPLETED_ENDS), page_size=10)
        assert isinstance(failed, Found) and [summary.run_id for summary in failed.value.items] == [sent.run.id]
        assert 'checked_job' in run_text(failed.value.items[0])
        assert 'checked_job' in await describe(app, sent.run)

        attempts = await app.attempts(sent.run)
        assert isinstance(attempts, Found) and str(attempts.value[0]) == 'ENDED FAILED'

        assert isinstance(await app.queues.pause('default', reason='deploy'), Applied)
        queue = await app.queues.state('default')
        assert isinstance(queue, Found) and queue.value.state.value == 'PAUSED'
        assert isinstance(await app.queues.resume('default', reason='deploy done'), Applied)

        assert isinstance(await app.ops.health(), Found)
        position = await drain_feed(app, None)
        assert position is not None
```
