---
name: perennial
description: Guidance for the Perennial Python client, a typed PostgreSQL task queue and durable workflow engine. Use when code has `import perennial`, `@perennial.task`, `@perennial.graph`, `@perennial.durable_function`, `Definitions`, `AsyncPerennial`, `TestRuntime`, `TaskResult`, `Completed` or `NotCompleted`, or when the user works on Perennial tasks, graphs, durable functions, workers, schedules, checks, tests or monitoring.
---

# perennial: quick reference

Perennial is a task queue and a workflow engine on PostgreSQL. It has three parts that use one engine and one run model:

- Tasks: a typed function that a worker runs, with retry, deadlines, queues and run limits.
- Graphs: a DAG of tasks and child workflows that a builder makes from the input of a run.
- Durable functions: code that calls steps, waits for signals and sleeps. A replay rebuilds its state from the record.

A task runs in one of three execution modes: an async seat, a thread seat, or an isolated child process.
Graphs and durable functions call each other in both directions.

All names import from the top level (`from perennial import ...`), except the names of the outcome sets (`SendOutcome`, `StepOutcome`, `NodeOutcome`), which are in `perennial.sets`. Importing starts no thread and no connection. The package to install is `perennial-engine` (Python 3.13 or later), and its module is `perennial`.

| File | Open it for |
|---|---|
| `tasks.md` | Task definitions, execution modes, retry, queues, run limits, `send`, `wait`, lost replies, rerun, cancel, caller transactions |
| `workflows.md` | Graphs, durable functions, signals, steps, children, end hooks, versions, composition |
| `configs.md` | `Definitions`, `create`, `Worker`, schedules, telemetry, value codec, the CLI, checks, the test runtime |
| `monitoring.md` | Reads, run lists, the event feed, queue and limit control, health, quarantine, the web UI |

## The model in six rules

1. Every call gives its outcome as a value. A call never raises. Only a defect of the program raises `PerennialDefect`. The async call past 65,536 in flight on one event loop is refused with the transient code `CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED`, and nothing was sent: bound the concurrency, or use `send_batch`.
   Do not wrap Perennial calls in `try`. Match the outcome.
2. A write has three facts: it happened (`Sent`, `Started`, `Signaled`, `Rerun`), it did not happen (`NotSent`, ...: nothing was written and nothing will be),
   or it may have happened (`MaybeSent`, ...: the reply was lost). A `Maybe...` is repaired, never repeated blind.
3. A task and a durable body return `Ok(value)`, `Err(declared_error)`, or a failed outcome of a call. A declared error is a class that extends `perennial.Error` with a `code=`.
4. A reason says what to do next. `reason.code` is a closed enum. `reason.retry` says what must change before a second try works.
5. A body that never looks at a failed outcome ends as failed. A body looks at an outcome with a class pattern or `isinstance` that matches it, by a read of one of its fields (`outcome.reason`), by returning it, or with `perennial.ignore(outcome)`.
   `case _:` and `case other:` do not count, and neither does a text of the outcome (a log line) or a comparison. `perennial.ignore(outcome)` is the one deliberate discard.
6. The same `Definitions` object builds the sender and the worker. `perennial check` validates it with no database.

## A first program

```python
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Execution, Ok, TaskResult


@dataclass(frozen=True)
class Greeting:
    name: str


@perennial.task('greet', execution=Execution.SHARED, timeout=timedelta(seconds=10))
async def greet(attempt: AsyncAttempt, input: Greeting) -> TaskResult[str]:
    return Ok(f'hello {input.name}')
```

The sender and the worker share the registry:

```python
import os

from perennial import (
    AsyncPerennial, Database, Definitions, Err, InvalidConfig, SharedAsyncProcesses, Worker,
)

DEFINITIONS = Definitions(tasks=(greet,))


def build_app() -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    return AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ['DATABASE_URL']),
        worker=Worker(
            'main-worker',
            shared_async=SharedAsyncProcesses(count=1, seats_per_process=16, max_drain_time=timedelta(seconds=30)),
        ),
    )
```

The locator names the function: `perennial check myapp.setup:build_app`, then `perennial worker myapp.setup:build_app`.
The command calls it with no argument, and so does each child of the worker. The function is not async and returns the result of `create`.
When `create` refuses the app, the command prints each problem with its place and its fix: `check` exits with 8, `worker` with 1.
Do not raise at the import of the module: the command then gives `APP_IMPORT_RAISED` and 6, and no problems. A locator can also name a created app.
A program that sends calls `build_app()` too, and matches on `Ok(app)` and `Err(refusal)`. Send and wait with the app:

```python
from perennial import Completed, MaybeSent, NotCompleted, NotRead, NotSent, Sent, StillOpen


async def greet_and_wait(app: AsyncPerennial) -> str:
    match await app.send(greet, Greeting(name='Ada')):
        case Sent(run):
            pass
        case NotSent(reason):
            return f'not sent: {reason.code}'
        case MaybeSent() as maybe:
            return f'reply lost: repair with app.repeat ({maybe.reason.code})'
    match await app.wait(run, max_wait=timedelta(seconds=10)):
        case Completed(text):
            return text
        case NotCompleted(reason):
            return f'ended without a value: {reason.code}'
        case StillOpen(state):
            return f'still {state}'
        case NotRead(reason):
            return f'not read: {reason.code}'
```

Test it with no worker process. `TestRuntime` runs the engine in the test process on a real PostgreSQL test database:

<!-- check: run run_first_program -->
```python
from perennial import TestRuntime


async def run_first_program(url: str) -> None:
    created = await TestRuntime.create(DEFINITIONS, url=url)
    match created:
        case Ok(runtime):
            pass
        case Err(error):
            raise SystemExit(f'test runtime refused: {error.code}')
    async with runtime:
        sent = await runtime.app.send(greet, Greeting(name='Ada'))
        assert isinstance(sent, perennial.Sent)
        perennial.ignore(await runtime.run_until_idle(max_items=50))
        done = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=1))
        assert isinstance(done, Completed) and done.value == 'hello Ada'
```

## Vocabulary

| Word | Meaning |
|---|---|
| `Sent`, `Started`, `Signaled`, `Rerun`, `Applied`, `Found` | The call worked. |
| `NotSent`, `NotStarted`, `NotSignaled`, `NotRerun`, `NotApplied`, `NotRead` | The call did not work. `reason` says why. |
| `MaybeSent`, `MaybeStarted`, `MaybeSignaled`, `MaybeRerun`, `MaybeKeyed...` (with a key), `MaybeApplied` | The call may have worked. `reason.retry` says the repair. `app.repeat` does not take `MaybeApplied`: make the same command again. |
| `Completed(value)` | A run or step ended with a value. |
| a declared error (`CardDeclined(...)`) | A run or step ended with that error. It comes as itself. |
| `NotCompleted(reason)` | A run or step ended with no value and no declared error. The reason is `BuiltInFailure`, `FailedOutcomeReturned`, `Cancelled`, `DeadlinePassed`, `EndJoinNotMet`, `NodeSkipped` or `ChildStepKeptRunning`. |
| `StillOpen(state)` | `max_wait` passed, the run is open. |
| `AlreadySent(run)`, `AlreadyStarted(run)`, `AlreadyRerun(run)` | A keyed call named the run of an earlier, equal call. This call wrote nothing. |
| `KeyConflict(run)` | A keyed call named a run of another request. |

Reasons are `InvalidCall` (change the call), `DeployError` (change the deployment), `TransientError` (try later) and the named reasons of one call (`RunLimitFull`, `RunAlreadyEnded`, ...).

The types of one call have names by one rule: `[place][Keyed][Batch][target]Verb`, and then `Outcome`, `Reason` or `Answer`. `SendOutcome` is what `app.send` gives, `KeyedBatchSendOutcome` what `app.send_batch_keyed` gives. The place says where the call is made: `Tx` (in your transaction), `Outbox`, `Held`, `NoWait`, `Recorded` (in a durable body) or `Repeat`; no place is the app. `NoWait` is the app of a task body, `attempt.app`. So `TxKeyedSendOutcome` is what `tx.after_commit.send_keyed` gives. The codes of one reason have the same name with `Transient`, `Deploy` or `Invalid` (`SendDeploy`). These exact sets are in `perennial.sets` and not in the root. Import one only to type a value that you pass on; the classes that you match (`Sent`, `NotSent`) are in `perennial`.

A body returns `perennial.Ok(value)`, `perennial.Err(error)` with an error that this run declares, or a failed-call or control outcome of `ctx` or `attempt` (`NotCompleted`, `NotSent`, `EndRunCancelled`, `NewSegment`, `StopRequested`, ...) unwrapped, as it came. A call returns `Ok` or `Err` only when it has exactly two outcomes. A call that can lose a reply, or that runs a step, has its own variants (`Sent`, `NotSent` and `MaybeSent`; `Completed`, `NotCompleted` and the declared error itself). A declared error of a step is not the error of the run until the body wraps it in `Err`.

Pass the decorated function to a call (`app.send(greet, ...)`), and list the same function in `Definitions`: it is the definition and the body in one. The sender and the worker use the same `Definitions`. The type annotations of the function are the schemas of its stored values.

`async def` code uses the `Async...` classes (`AsyncPerennial`, `AsyncAttempt`, `AsyncWorkflowContext`). Plain `def` code uses the class of the same name without `Async` (`Perennial`, `Attempt`, `WorkflowContext`). The blocking classes are generated from the async ones, so both have the same calls and the same outcomes, with one exception: only `AsyncAttempt` has `wait_stop_request()`. A `def` body reads `attempt.stop_request()` in its loop. A process may use both, each in its own kind of code: a blocking call on a thread that runs an event loop is a defect.

## Rules for code that you write

- Give each task one job and a typed input. Pass an outside system the `attempt.operation_key` as its idempotency key: it is the same in every attempt of the run and in every rerun of it.
- A lost worker ends its running attempts as failed: by default no body runs again. A retry policy opts in with `PROCESS_LOSS_CODES`. See `tasks.md`, `When a Worker Is Lost`.
- Write a declared error for every failure that the caller must branch on. Do not raise it.
- Use `send_keyed(..., key=Once(...))` when a caller can repeat a request. The key makes the second call return the first run, also when that run failed: see "Keyed send" in `tasks.md`.
- Never call `send` again after a `MaybeSent`. Call `app.repeat(maybe)`.
- In a task or durable body, call only `attempt.app` or `ctx`. A call on the module-level app in a worker child raises `PerennialDefect`. The test runtime does not show this.
- Use a durable function for control flow that depends on results, signals or time. Put every side effect in a task. The body **and every helper that it calls** read no clock, randomness or network: the time, ids and random values come from `ctx`, and a task does the I/O. The check reads no helper that does not get `ctx` (see `workflows.md`).
- Use a graph for a shape that the input decides. Make every node id unique. Give `check_inputs` that cover the empty case and a large case.
- Test failure paths on `TestRuntime` before the happy path: a crash with `crash_at`, a lost worker, a lost reply, a retry after `clock.advance`.
- Run `perennial check myapp.setup:DEFINITIONS` in CI, and `perennial check myapp.setup:build_app --live` before a deploy. Each problem prints its code, its place in the code (`-->`) and a suggested fix (`= fix:`).
- A worker child runs the program again up to `serve()`. Put no side effect before `serve()`. No public name says whether a process is the worker or a child. Put a migration, a server or a supervision loop into a program of its own. Code after `serve()` runs only in the worker process.

## Deployment facts

- Use PostgreSQL 16 or later (tested 16 to 18). A server below 16 is refused with `DATABASE_SERVER_VERSION_UNSUPPORTED`.
- Use a dedicated PostgreSQL instance for the Perennial database. Ownership, ends and workflow transitions are transactional state changes in it.
- A failover under asynchronous replication can lose committed sends, claims, ends and workflow progress, so a task body can run again. Use synchronous replication, or make each effect outside Perennial idempotent. The live check reports `SYNCHRONOUS_REPLICATION_OFF`.
- After a failover that lost commits (to an asynchronous standby, or to a standby that was built again), restart every worker and every long-lived client: stop each with a drain and start it again. A process keeps the ids of the rows that it registered or read in memory, and the new primary can give the id of a lost row to another row. A published value can then be stored under another name, an event can show another name, and a send can take the maximum number of attempts of the lost options, with no error. After the promotion of a synchronous standby that has each commit, no restart is needed.
- A stored value is read strictly. Add a field with a default. Never rename a stored field, a task name, a signal name or a declared error code.
- Set `idle_in_transaction_session_timeout` above 0 and below the wake-up time limit. PostgreSQL has 0 by default. The live check reports 0 as a problem and `perennial check --live` exits 8.
- Start a worker with the same `Definitions` before any sender. The worker installs the schema and registers the definitions. Its database role needs `CREATE` on the database, and every worker uses that same role. A send before that gives `NotSent(DeployError)` with `DATABASE_SCHEMA_OBJECT_MISSING`, `TASK_NOT_REGISTERED` or `RETENTION_CLASS_NOT_REGISTERED`. A send while the first worker still makes its id ranges gives `NotSent(TransientError)` with `ID_RANGE_NOT_OPEN`: repeat it later.
- 0.10.0 needs a new database. A worker or an app refuses a database that 0.9.0 installed (`DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH`), and nothing changes in it.
- One database serves one client family (`DATABASE_OF_OTHER_CLIENT_FAMILY`). A client whose clock differs from the database clock by more than 5 minutes is refused (`CLIENT_CLOCK_SKEW_TOO_LARGE`).
- A transaction pooler is not usable for listeners. Give `Database(pooler_session_url=...)` a direct session URL.
- The full reference is at https://suleymanozkeskin.github.io/perennial/. Run `perennial get-docs` to download the docs of the installed version. Run `perennial skills install --target DIR` to copy these skill files to the skills folder of your agent tool.
