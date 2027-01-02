# Configuration, checks and the test runtime

All names import from the top level (`from perennial import ...`), except the names of the outcome sets (`SendOutcome`, `StepOutcome`, `NodeOutcome`), which are in `perennial.sets`.
Open this page for: `Definitions`, `AsyncPerennial.create`, worker profiles and execution modes, schedules, telemetry,
the value codec, app databases and the outbox, the CLI, static and live checks, and the test runtime.

## Definitions

`Definitions` is the registry of every task, workflow and code schedule. It is pure: `perennial check` reads it with no database.
The workers of one database share one registry in the database. The newest start wins for the options of a task and for the cluster settings.

```python
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Execution, Ok, Retention, TaskResult


@dataclass(frozen=True)
class Ping:
    host: str


@perennial.task('ping', execution=Execution.SHARED, timeout=timedelta(seconds=10))
async def ping(attempt: AsyncAttempt, input: Ping) -> TaskResult[str]:
    return Ok(f'pong {input.host}')


DEFINITIONS = Definitions(tasks=(ping,), default_retention=Retention.days(7))
```

- `tasks`, `workflows`, `schedules` each hold up to 10,000 definitions. Queues, run limits, signals and published values come from the definitions that name them.
- A definition that another definition uses must be listed. The refusals by case: `DEFINITION_REFERENCED_NOT_LISTED` (an end hook, a schedule target, `other_targets`),
  `STEP_CALL_NOT_IN_DEFINITIONS` (a step or child call in a durable body), `SENT_RUN_NOT_IN_DEFINITIONS` (a `ctx.send` or a `ctx.start`), `NODE_DEFINITION_NOT_IN_DEFINITIONS` (a graph node).
- Two versions of one workflow are two entries with the same name and different `version`.

## Create the app

```python
import os

from perennial import AsyncPerennial, Database, Err, InvalidConfig, SharedAsyncProcesses, Worker, WorkflowPolicy


def build_app() -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    return AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ['DATABASE_URL']),
        worker=Worker(
            'main-worker',
            shared_async=SharedAsyncProcesses(count=2, seats_per_process=64, max_drain_time=timedelta(seconds=30)),
            workflows=WorkflowPolicy(wake_up_crash_limit=3),
        ),
    )
```

- `create` reads the source files that declare the definitions, and no database. It checks the settings and the definitions and gives `Ok(app)` or `Err(InvalidConfig)` with every problem at once (`error.problems`), each with its place in the code.
- An app with no `worker` only sends, reads and commands. An app with a `worker` can also `await app.serve()`.
  `perennial worker module:attr` takes a function that returns the result of `create`, or the app object (see `SKILL.md`).
  Start a serving program as a script file or with `python -m`. Every child runs the program again up to `serve()`, so put no side effect before `serve()`.
  An interactive interpreter, `-c` or a script from standard input is refused (`WORKER_ENTRY_NOT_RERUNNABLE`).
- `Database(url=..., pool_size=15, acquire_timeout=30 s, recycle_after=30 min, close_idle_after=IdleClose.after(10 min) or IdleClose.NEVER, tcp_user_timeout=30 s, pooler_session_url=None, log_statements=False)`.
  `pool_size` is the most connections for the calls of your own code in this process. Do not multiply it by the children: the worker and its children have pools of their own, which follow the seats, and a child opens none when `Definitions` holds no workflow. A pool that you open yourself in a start hook exists once in each child. See https://suleymanozkeskin.github.io/perennial/workers/worker-architecture/#connections-of-a-worker
  Behind a transaction pooler, give `pooler_session_url`: a direct session URL for listeners.
  The live check reads two settings of such a pooler and reports a finding for each that is wrong: `STATEMENT_TIMEOUT_OFF` (set `statement_timeout` for the role of Perennial, or nothing ends a statement whose caller waits no more) and `POOLED_SESSION_LACKS_PLANNER_SETTINGS` (a claim can be slower; the detail has the `connect_query` for `pgbouncer.ini`).
  Run no session-level `SET` on a pool in transaction mode that Perennial shares, also not in a database step: it stays on the server session for the next client. Use `SET LOCAL`. `SET synchronous_commit = off` in a transaction of the app can lose the begin of an attempt in a crash, and its body runs twice.
  After a database step Perennial resets the user and the role, `synchronous_commit`, `client_min_messages`, `default_transaction_isolation`, `default_transaction_read_only`, `statement_timeout`, `lock_timeout` and `session_replication_role`. Another session setting of the body stays on the shared session.
  The commit of a database step takes the `synchronous_commit` of the server, also after `SET LOCAL synchronous_commit = off` in the body. For an asynchronous commit, write in a transaction of your own, outside the step.
- For a database that is not on the same machine, set `sslmode=verify-full` in the URL, with `sslrootcert=system` or the file of the authority. The default `prefer` can go on in plain text. `require` does not check the host name, and checks the certificate only when a root certificate file exists. `channel_binding=require` proves the server too. For a remote server with neither, the live check gives the finding `DATABASE_SERVER_IDENTITY_NOT_VERIFIED`, and a worker logs it at its start. Neither reads the session URL of a `RelayWake`: give it `sslmode=verify-full` too.
  A refused certificate (an unknown authority, another host name, a time outside its validity) gives the deploy error `DATABASE_SERVER_CERTIFICATE_REFUSED`. No retry repairs it: `worker` and `check --live` exit with 3.
- Other `create` arguments: `scheduler=`, `app_databases=(...)`, `telemetry=`, `value_codec=`, `refuse_sends_and_starts=` (a rolling deploy), `give_up_after=` (5 s).
- `async with app:` closes the connections at the end of the block. `await app.close()` does it by hand. It waits up to 5 seconds for the calls in flight that write, and returns a `CloseOutcome`: `NeverConnected`, `AlreadyClosed`, `Closed` or `ClosedWithWritesUnfinished(unfinished)`. After the last one nobody knows whether these writes committed: read the state of their runs before you make them again. A call after close is a defect.
- `perennial.Perennial.create(...)` is the blocking twin with the same arguments (`with app:`, `app.serve()`).

## Worker and execution modes

A worker profile has up to three groups of child processes. A task needs the group of its execution mode, or isolated children (they also serve the shared modes).

| Group | Runs | Settings |
|---|---|---|
| `SharedAsyncProcesses` | `Execution.SHARED` + `async def` | `count` 1 to 1,024, `seats_per_process` 1 to 1,000, `max_drain_time`, `database_step_connections` |
| `SharedThreadProcesses` | `Execution.SHARED` + `def` | `count`, `seats_per_process` 1 to 256, `max_drain_time`, `database_step_connections` |
| `IsolatedProcesses` | `Execution.ISOLATED` | `count` 1 to 1,024 |

Each group also takes `recycle_after_count=` and `recycle_above_memory_bytes=`: the worker replaces a child process after that many attempts, or above that memory. With no setting it replaces none for these reasons.
The child reads its resident memory when a run ends (no timer). A run in progress is not stopped: an isolated child retires after that run, and a shared child takes no new run and retires when its runs end. A size that the child cannot read never recycles it.
`max_drain_time`: when a body does not stop, its child process takes no new run, and the worker kills the child after this time at the latest. It kills it earlier when only stuck runs remain.

`database_step_connections` is the number of database connections of each shared child for database steps (`ctx.run_database_step`). Not set, when a workflow of the mode runs a database step: a shared async child has 1 connection for each 10 seats, at least 2 and at most 40, and never more than `pool_size`; a shared thread child has as many as its pool for wake-ups. 0 disables database steps, and the check refuses a workflow that runs one (`WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS`).

```python
from perennial import ChildPreload, ChildProcessStart, IsolatedProcesses, ParentCpu, SharedThreadProcesses


def warm_up() -> None:
    pass


FULL_WORKER = Worker(
    'full-worker',
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=32, max_drain_time=timedelta(seconds=30)),
    shared_thread=SharedThreadProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
    isolated=IsolatedProcesses(count=2, recycle_after_count=1_000),
    workflows=WorkflowPolicy(wake_up_crash_limit=3, wake_up_time_limit=timedelta(seconds=60)),
    child_process_start=ChildProcessStart(warm_up, max_duration=timedelta(seconds=10)),
    parent_cpu=ParentCpu.SHARED,
    child_preload=ChildPreload.LIBRARY,
)
```

- A worker needs at least one group (`WORKER_HAS_NO_CHILD_PROCESSES`). It needs a group of the mode of each served task, or isolated children, which also serve the shared modes. Workflow wake-ups count too (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`).
  It needs `workflows=WorkflowPolicy(...)` when `Definitions.workflows` is not empty (`WORKFLOW_POLICY_MISSING`).
- Worker timing, all with defaults: `claim_lease` 60 s, `beat_interval` 30 s, `self_stop_after` 120 s, `liveness_margin` 30 s, `shutdown_wait_limit` 25 s, `prefetch_buffer=None`.
  `prefetch_buffer` is not compatible with `Cluster(cluster_cap=...)`.
- At a stop the worker waits up to `shutdown_wait_limit` (25 s) for its running bodies, and then ends the ones that still run with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`. When your bodies run longer, set `shutdown_wait_limit` above the longest one (at most 1 hour).
- Give the process supervisor a stop time about 5 s longer than `shutdown_wait_limit`: 30 s with the default. Kubernetes and a Kamal role wait 30 s. Docker and Compose wait 10 s: raise that. A supervisor that kills the worker earlier loses its running attempts, and another worker ends them only minutes later. When the database does not answer, a stop takes longer: at most the time that the worker logs at its start (logger `perennial.worker`, level INFO), 287 s with the default times.
- In a container, run the worker below an init process (`docker run --init`, `init: true` in Compose, `tini` in the image). Linux drops a signal that the first process of a container has no handler for, so a `SIGTERM` in the first moments of the start is lost there. The settings of each deploy tool: https://suleymanozkeskin.github.io/perennial/operations/rolling-deploys/
- `child_preload` (Linux): `ChildPreload.LIBRARY` (default) forks each child from a process that imported Perennial once; each child imports the app itself.
  `APP` shares the imported app too: module code runs once, so make clients, connections and threads in `child_process_start` and not at import. An import that fails or leaves a thread or a socket is refused (`APP_PRELOAD_REFUSED`), and so is a worker that your own program starts.
  `NO_PRELOAD` starts each child as a new process.
- `WorkflowPolicy`: `wake_up_crash_limit` (required, 1 to 1,000: the count of failed wake-ups that quarantines a run. These count: a crash of the child process alone, a blocked event loop, the wake-up time limit in the code of the run, a body that does not stop, a statement that the database refuses for a cause that stays, a stored row or an answer of the database that breaks its contract, a value codec that fails on the value that ends the run. A stop, a lost worker and a database failure that can clear do not count. A wake-up that ran well sets the count to 0), `wake_up_time_limit` 60 s,
  `wake_up_time_slice` 10 s, `linger` 2 s. The slice plus the linger must be below the time limit.
  `linger` is how long a wake-up keeps its seat for a task step, a child run or a signal. A due run or task that finds no free seat takes the seat at once.
- `Definitions(cluster=Cluster(...))` holds the settings of the whole database: `stored_value_limit` (8 MiB; `StoredValueLimit.at_most_bytes(n)` with `n` from 1,024 to 267,386,880 (255 MiB), or `StoredValueLimit.LARGEST_STORABLE` for no limit of your own), `repeat_records` 1 day, `worker_snapshots` 7 days,
  `incident_records` 30 days (each a whole number of days), `batches_at_once` 4, `lock_entries_for_other_apps` 1,000, `suspected_tasks` `SuspectedTasks.TEST_ALONE` (after a shared child process dies with no known cause, next attempts of each task in it run alone as a test; with `SuspectedTasks.KEEP_SHARED` only the retry of such a run runs alone), `cluster_cap`. A live worker with other settings is a finding of the live check.
- `await app.serve()` runs the worker until a stop signal or a drain. It gives `Ok(WorkerStopped(cause, stopped_at))` or `Err(...)`.
  Start it from the CLI: `perennial worker module:attr`.
- Run the deployed worker and the sender from the same `Definitions`. A worker serves every queue of its definitions.

## Schedules

```python
from zoneinfo import ZoneInfo

from perennial import Schedule, SchedulePattern, ScheduleSet, Weekday

NIGHTLY_PING = Schedule(
    'nightly_ping',
    ping,
    Ping(host='db-1'),
    pattern=SchedulePattern.daily(hour=3, minute=0),
    timezone=ZoneInfo('Europe/Berlin'),
    catch_up=3,
)

WITH_SCHEDULE = Definitions(tasks=(ping,), schedules=ScheduleSet('monitoring', (NIGHTLY_PING,)))
```

- A pattern is `interval(every)`, `hourly(minute=, second=0)`, `daily(hour=, minute=)`, `weekly(days=frozenset({Weekday.MONDAY}), hour=, minute=)`,
  `monthly(day=, hour=, minute=)` or `cron('5-field expression')`. It fires in the IANA zone that you give.
  `create` refuses an unknown zone (`TIME_ZONE_UNKNOWN`), a malformed cron expression (`CRON_EXPRESSION_MALFORMED`), an interval that is not a whole number of seconds (`DURATION_NOT_WHOLE_SECONDS`) and an input above the stored value limit (`SCHEDULE_INPUT_TOO_LARGE`: the JSON text and one header byte). When a value codec makes the stored input larger than the limit, `serve` gives `VALUE_OVER_REGISTERED_LIMIT`.
- `catch_up` (1 to 2,147,483,647): after downtime, the newest `catch_up` missed fires run once each, oldest first. Older ones are skipped and counted. A missed fire of a past UTC day fires too. Only when retention deletes that day, or deleted it, is the fire refused (`ID_RANGE_CLOSED`), and the schedule goes on.
  A fire whose storage the worker cannot make is deferred, not refused: the schedule stays due at that fire time, and no later fire time runs before it. A cause that stays, such as a missing right of the database role, holds the schedule until you repair it. The worker logs a warning, and the metric `perennial_schedule_fires_deferred_total` counts it.
- A schedule fires a task, a durable function or a graph. A task target may take `priority=` and `start_within=`. A workflow target starts the version that the schedule names.
  A schedule takes no `queue=`: each fire runs on the queue of its task. A send takes `queue=`.
- Give the app `scheduler=Scheduler()` (or `check_interval=`) to make its worker fire schedules: the ones of the code and the ones of the database. A worker without it fires none; `perennial check` gives the finding `WORKER_HAS_NO_SCHEDULER` when its definitions list one, and `create` does not refuse it. Every worker of a service must still list every schedule of its set, because its start deletes the others. Several schedulers never fire one slot twice.
- The set name says which service owns the schedules. A worker that starts deletes only schedules of its own set. An empty set removes all of them, and definitions with no set delete nothing. A name of another set refuses the start (`SCHEDULE_NAME_OWNED_BY_OTHER_SET`). The pause of a deleted schedule stays stored under its name, and a later deploy that lists the schedule again gets it back.
- The list of the worker of the set that started last counts while that worker lives. After its stop, a live worker of the set writes its own list again. `perennial check --live` reports a live worker with another list (`WORKERS_DISAGREE_ON_SCHEDULES`).
- Code schedules come from `Definitions.schedules`. Data schedules come from `app.schedules.create(name, target, input, pattern=, timezone=, catch_up=, reason=)`. The same `create` again answers `ScheduleAlreadyCreated(name, next_fire_at)` (`None` while the schedule is paused); another definition, or a code schedule with the name, answers `ScheduleNameTaken`.
  `change` and `remove` work only on data schedules. `pause`, `resume`, `fire(name, fire_time=, reason=)`, `state(name)` and `fires(name, page_size=)` work on both.
  A fire that made no run is a `FireRefused` with a `code` of the closed type `FireRefusalCode`.
- `SchedulePattern.fire_times(zone, start, end, limit)` lists fire times with no database:

<!-- check: run run_fire_times_example -->
```python
from datetime import datetime, timezone


async def run_fire_times_example(url: str) -> None:
    pattern = SchedulePattern.weekly(days=frozenset({Weekday.MONDAY}), hour=9, minute=30)
    start = datetime(2027, 1, 1, tzinfo=timezone.utc)
    end = datetime(2027, 1, 20, tzinfo=timezone.utc)
    match pattern.fire_times(ZoneInfo('UTC'), start, end, 10):
        case Ok(times):
            assert [time.day for time in times] == [4, 11, 18]  # the Mondays of the window
        case Err(error):
            raise AssertionError(error.code)
```

## Other `create` settings

| Argument | Purpose |
|---|---|
| `telemetry=Telemetry(logs=LogFormat.JSON, metrics=MetricsEndpoint(port=9464), otlp_trace_endpoint='http://collector:4318/v1/traces')` | Logs, the metrics and probe endpoint (on `localhost` unless `host=` names another host), OTLP traces. The default is text logs, no endpoint and no traces. |
| `value_codec=` | A `ValueCodec` with `encode(data, context)` and `decode(data, context)`. It encrypts or compresses stored values. Every process must use the same codec. `decode` returns `None` when the key was destroyed: the value reads as `ValueErased`. |
| `app_databases=(AppDatabase('billing', url=..., relay_wake=RelayWake.listen_on_database_url()),)` | A separate application database. A caller transaction on it writes an outbox row, and a worker relays it after the commit. Install the outbox table once with `await app.ops.install_outbox('billing')`; the live check reports `APP_DATABASE_OUTBOX_MISSING` without it. `relay_wake` is required: `listen_on_database_url()`, `listen_on_session_url(url)` or `poll(every)`. |
| `give_up_after=timedelta(seconds=5)` | How long the app's calls repeat a lost write or retry a passing fault before they give `Not...` or `Maybe...`. `app.with_give_up_after(bound)` is the same app with another `give_up_after` for its calls. It shares the connections. A bound of zero is one try. |

## The CLI

```bash
perennial worker  myapp.setup:build_app      # serve the worker profile of the app; blocks until a stop signal
perennial check   myapp.setup:DEFINITIONS    # static checks, no database
perennial check   myapp.setup:build_app --live   # static checks plus the live checks against the database
perennial installation reset myapp.setup:build_app --current <uuid>   # a new installation id for a copy: a restored dump, or CREATE DATABASE ... TEMPLATE
perennial skills install --target DIR        # copy these skill files to <DIR>/perennial/ (--force replaces a changed copy, never a symbolic link)
perennial get-docs                           # download the docs of the installed version (--output DIR sets the folder, --ref main takes the main branch)
```

`module:attr` is a Python locator. `attr` is a function that returns the result of `create`, an `AsyncPerennial`, a `Perennial` or a `Definitions` (`--live` and `worker` need the function or an app).
Exit codes of `check`: 0 passed, 3 the deployment refused the live check, 4 transient fault, 6 the import of the locator raised or the module has no such attribute, 7 findings only, 8 a problem or an app that `create` refused, 9 the deployment refused the live check for a cause that can pass (run it again), 64 usage invalid or the locator gives no app and no `Definitions`, 70 an exception stopped the check.
Each problem and finding is three lines on stderr. The third line is the suggested fix:

```text
[PROBLEM] RETRY_CODE_NOT_DECLARED_BY_TASK (task charge): `CARD_DECLINED` is not an error code that the task declares
  --> tasks.py:11:1
  = fix: Retry only on codes that the task declares, or declare the error on the task.
```

A problem with no place in the code prints `--> no source:` and its cause, for example `a setting of the database server`.
Exit codes of `worker`: 0 stopped, 1 config invalid (the problems are on stderr) or the locator gives no app, 2 no worker profile (`WORKER_CONFIG_MISSING`), 3 deployment problem (change the deployment), 4 any transient cause, 9 a deployment problem that may clear (`DEPLOYMENT_PROBLEM_MAY_CLEAR`),
5 the worker stopped itself by liveness, 6 the import of the locator raised or the module has no such attribute, 64 usage invalid, 70 a defect ended the worker (start it again; when it ends the same way again, a restart does not repair it: read the log), 143 a `SIGTERM` came before `app.serve()`: nothing was claimed (also from `check`).
Code 9 stands for `CHILD_START_HOOK_FAILED`, `CHILD_BOOT_ATTEMPTS_EXHAUSTED`, `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`, `RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD`, `DATABASE_READ_ONLY` and `DATABASE_SERVER_DISK_FULL`. When the cause does not pass, each start ends with 9: put an alert on a worker that starts again and again.
Let the supervisor start the worker again after 4, 5, 9 and 70, and after an end by `SIGABRT` (a panic of the core). After 1, 2, 3, 6 and 64, first change the configuration, the code or the deployment.

## Checks

`check(definitions)` is the same check as `perennial check`. It is pure and runs every static rule:
definitions, retry policies, end hooks, run-limit keys, the graphs of the `check_inputs`, and a scan of each durable body.

<!-- check: run run_check_example -->
```python
from perennial import CheckPassed, InvalidConfig, check


async def run_check_example(url: str) -> None:
    match check(DEFINITIONS):
        case Ok(CheckPassed(definitions=count, findings=findings)):
            assert count == 1 and findings == ()
        case Err(InvalidConfig(problems=problems)):
            raise AssertionError(problems)
    built = AsyncPerennial.create(DEFINITIONS, database=Database(url=url), worker=FULL_WORKER)
    assert isinstance(built, Ok)  # create opens no connection, so nothing needs closing
```

- `Ok(CheckPassed)` holds `definitions`, `builders_run`, `findings` and `defaults` (the defaults that each definition uses). A finding is advice: it does not stop the app. Examples: `BODY_SOURCE_NOT_AVAILABLE` (the check could not read a body) and `WORKER_HAS_NO_SCHEDULER`. A finding never refuses `create`, and `perennial check` exits with 7.
- `Err(InvalidConfig(problems=...))` lists every problem. A `ConfigProblem` has `code` (`CheckProblemCode`), `severity` (`PROBLEM` or `FINDING`), `subject`, `detail` and `location`: `SourceLocation(file, line, column)` or `NoSourceLocation(cause)`.
- Static problems to know: `RETRY_CODE_NOT_DECLARED_BY_TASK`, `CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES` (a policy that retries `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` or `ATTEMPT_PASSED_CHILD_MEMORY_LIMIT` must also name `PROCESS_LOSS_CODES`),
  `DURABLE_BODY_READS_CLOCK`, `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT`, `DEFINITION_REFERENCED_NOT_LISTED`.
  `OUTCOME_DISCARDED_WITHOUT_IGNORE`, `WAIT_TARGET_NOT_NAMED` and `STOP_REQUEST_NOT_READ` are findings: `check` exits 7 and `create` does not refuse.
- `await app.ops.check_live()` (or `perennial check --live`) reads the database: the connections of one worker against the server limit, workers that disagree on settings or modes, waiting work on an unserved route,
  the settings of a transaction pooler (`STATEMENT_TIMEOUT_OFF`, `POOLED_SESSION_LACKS_PLANNER_SETTINGS`), the identity of a remote server (`DATABASE_SERVER_IDENTITY_NOT_VERIFIED`), tasks that run alone (`TASK_RUNS_ALONE`),
  synchronous replication, idle-transaction timeout, outbox schema, schedule ownership. It gives `LiveCheckPassed` or `LiveCheckReport`.
  Each of these four codes is a finding, so the check exits with 7 and not with 0. A database in another container is a remote server.
  An `idle_in_transaction_session_timeout` of 0 is a problem (`IDLE_TRANSACTION_TIMEOUT_OFF`), and PostgreSQL has 0 by default. Set it above 0 and below the wake-up time limit, or `perennial check --live` exits 8.
- `await app.ops.replay_test(max_runs=1_000)` replays the open durable-function runs on this build with no side effects. It gives `ReplayClean`, `ReplayFoundProblems` (runs that would quarantine, grouped by first difference) or `ReplayIncomplete`. Run it before a deploy.

## Test runtime

`TestRuntime` runs the engine in the process on a real PostgreSQL test database. It has a clock that the test moves and fault switches.
A task body has the timeout, the stop request and the cancel grace that a worker gives it. These times pass in real time, not on the test clock.
Use a database that holds nothing else: `create` makes a fresh schema, refuses a production schema (`TEST_DATABASE_IS_PRODUCTION`)
and a database that another live runtime holds (`TEST_DATABASE_IN_USE`: wait until that runtime ends, or use another database). `async with runtime:` drops the schema.

| Call | Meaning |
|---|---|
| `await TestRuntime.create(definitions, url=...)` | `Ok(runtime)` or `Err(...)`. The runtime has no worker profile. |
| `runtime.app` | An `AsyncPerennial`. Send, start, signal, wait and read as in production. |
| `await runtime.run_next()` | Run one due item (an attempt, a wake-up, a timer, a schedule fire). `Ok(False)`: nothing was due. |
| `await runtime.run_until_idle(max_items=n)` | Run every due item. `Ok(steps)`, or `Err` with `ITEM_LIMIT_REACHED` when it ran `max_items` items and did not yet find that nothing is due: give more than the count of due items. |
| `await runtime.clock.advance(by)` | Move the database clock. Due timers fire at the next step. `clock.now()` reads it. |
| `runtime.crash_at(CrashPoint.X)` | The next pass that reaches the point dies as a process crash would. A fresh worker recovers. One point is armed at a time: a second call replaces the first. |
| `await runtime.lose_worker()` | Lose the worker with its claims. The next step recovers as a new worker. |
| `runtime.lose_next_reply(CallName.SEND)` | Commit the next call and lose its reply. The library repairs it inside the call. Each arm stands for one call: arm it again before each later call of that name. |
| `runtime.lose_reply_until_give_up(CallName.SEND)` | Commit the next call and lose the reply of every try until `give_up_after` passes. The app sees the `Maybe...` outcome. A fault that is armed and never happens is a defect at the end of the runtime. |
| `runtime.with_body(task, stand_in)` | Replace a task body in this runtime with a stand-in function. |

Test the work of a body with no runtime: put it in a plain function of the input whose return type is `Ok[T] | Err[E]`, call it from the body, and test the function. A test cannot call the body itself: `AsyncAttempt` and `Attempt` have no public constructor, and only a worker or the test runtime makes one.

The schema of a test runtime lives for one `async with` block. A database that keeps its schema between tests gets it from a worker of the app (`perennial worker`, then stop it). No command installs the schema alone, and `create` refuses that database (`TEST_DATABASE_IS_PRODUCTION`).

A crash point is a place where the engine can die: after a send commit, after a claim, in the body (`CHILD_PROCESS_DIES_IN_BODY`),
before or after the end commit, in the commits of a wake-up, after a quarantine, and others. See `CrashPoint`.
Test the failures that production will cause: a retry after a crash, a reply lost after a commit, a timer that fires after a restart.

<!-- check: run run_crash_and_lost_reply_example -->
```python
from perennial import BuiltInCode, CallName, Completed, Retry, Sent, StillOpen, TestRuntime
from perennial import CrashPoint


@perennial.task(
    'square',
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    retry=Retry.fixed(
        max_attempts=2,
        delay=timedelta(seconds=1),
        # A crash can come after an effect of the body: name these codes only for a body that can run twice.
        on=(BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS, *perennial.PROCESS_LOSS_CODES),
    ),
)
async def square(attempt: AsyncAttempt, input: Ping) -> TaskResult[int]:
    return Ok(len(input.host) ** 2)


async def run_crash_and_lost_reply_example(url: str) -> None:
    created = await TestRuntime.create(Definitions(tasks=(square,)), url=url)
    match created:
        case Ok(runtime):
            pass
        case Err(error):
            raise SystemExit(f'test runtime refused: {error.code}')
    async with runtime:
        app = runtime.app
        runtime.crash_at(CrashPoint.CHILD_PROCESS_DIES_IN_BODY)
        sent = await app.send(square, Ping(host='abc'))
        assert isinstance(sent, Sent)
        perennial.ignore(await runtime.run_until_idle(max_items=50))
        assert isinstance(await app.wait(sent.run, max_wait=timedelta(0)), StillOpen)  # waits for its retry
        perennial.ignore(await runtime.lose_worker())
        perennial.ignore(await runtime.clock.advance(timedelta(seconds=2)))
        perennial.ignore(await runtime.run_until_idle(max_items=50))
        done = await app.wait(sent.run, max_wait=timedelta(0))
        assert isinstance(done, Completed) and done.value == 9

        runtime.lose_next_reply(CallName.SEND)
        repaired = await app.send(square, Ping(host='abcd'))
        assert isinstance(repaired, Sent)  # the library repeated the lost write with the same run id
```
