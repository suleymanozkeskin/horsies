# Tasks

A task is an `async def` or `def` function with a name, a typed input, a typed output and a list of declared errors.
Every call that sends, reads or waits gives its outcome as a value. No call raises.
Only a defect of the program raises `PerennialDefect`.

All names import from the top level (`from perennial import ...`), except the names of the outcome sets (`SendOutcome`, `StepOutcome`, `NodeOutcome`), which are in `perennial.sets`.
Open this page for: task definitions, execution modes, retry, sends, waits, lost replies, reruns, caller transactions.
For graphs and durable functions, open `workflows.md`. For the app, worker and checks, open `configs.md`.

## Define a task

```python
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Err, Execution, Ok, Queue, Retention, Retry, TaskResult


@dataclass(frozen=True)
class ChargeInput:
    account: str
    cents: int


@dataclass(frozen=True)
class Receipt:
    receipt_id: str


class CardDeclined(perennial.Error, code='CARD_DECLINED'):
    decline_code: str


PAYMENTS = Queue('payments', priority=10)


@perennial.task(
    'charge_card',
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=PAYMENTS,
    retry=Retry.none(),
    retention=Retention.days(30),
)
async def charge_card(attempt: AsyncAttempt, input: ChargeInput) -> TaskResult[Receipt, CardDeclined]:
    if input.cents <= 0:
        return Err(CardDeclined(decline_code='AMOUNT_NOT_POSITIVE'))
    return Ok(Receipt(receipt_id=f'rcpt-{attempt.operation_key[:8]}'))
```

Rules of a definition:

- A task takes exactly `(attempt, input)`: one typed input value, no keyword arguments.
- The return type is `TaskResult[T, E]`. `T` is the output. `E` is the union of the declared errors. Leave `E` out when there are none.
- A task returns `Ok(value)` or `Err(declared_error)`. The body does not raise for an expected failure.
  A body that raises ends the attempt with `UNHANDLED_EXCEPTION`. A statement of a database step that the database refuses for a cause that does not pass (for example a missing right) gives this code too, when the body does not catch it. Read the text of the error before you add the code to a retry policy: such a cause stays, and the body can have run.
  When the client, not the body, ends the attempt, the code names why: `ATTEMPT_LOST_BEFORE_BODY_START` (no body ran), `ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED` (the child process ended while the body ran; the body may have run in part), `ATTEMPT_LOST_AFTER_BODY_RETURNED` (the result was lost after the return), `RESULT_ENCODE_RAISED` (the encode of the returned value raised) and `ATTEMPT_LOST_CLIENT_DEFECT` (a defect of the client). The first two are in `PROCESS_LOSS_CODES`. An attempt retries only when the retry policy lists its code.
  The stored end holds the type and the text of the exception (`ValueError: amount is negative`). The traceback is not stored: the worker writes it to its log.
- A returned value belongs to Perennial until the end of the run is stored. Other code must not change it: a large value is encoded in pieces, and other code of the process runs between them. Return a copy when other code keeps the object.
- A declared error is a subclass of `perennial.Error` with a `code=` keyword and typed fields. It is a frozen dataclass.
  The code starts with `A-Z` and then uses `A-Z`, `0-9` and `_` (1 to 64 bytes). It is not a `BuiltInCode`, `WORKFLOW_STOPPED`, another end code of a run (such as `CANCELLED_BY_RUN`), an `OutcomeKind`, or a reason name or `ReasonCode` (`ERROR_CODE_RESERVED`). Never mark the class `@final`.
  `error.code` tells the code of the instance. Give no field the name `code` or `passed_up`: `check` refuses it (`ERROR_DATA_MEMBER_RESERVED`).
- Required arguments: the name, `execution` and `timeout` (1 s to 49.7 days).
  Defaults: `queue=Queue.DEFAULT`, `retry=Retry.none()` (at most one attempt), retention from `Definitions` (7 days), `cancel_grace` 5 s.
  `perennial check` prints every default that a definition uses.
- A task has no end hook. For work that follows each end of a task, see "End hooks" in `workflows.md`.
- A name is unique in the app. Never change the name or the code of a stored declared error: stored runs keep them.
- Wire types: `None`, `bool`, `int`, `float`, `str`, `bytes`, `UUID`, aware `datetime`, `date`, `time`, `Decimal`, `timedelta`,
  enums, `Literal`, lists, tuples, sets, `dict[str, ...]`, dataclasses, `TypedDict` types, pydantic models, unions of these, run ids and run refs.
  For any JSON value: `Any`, `object`, `dict`, `dict[str, Any]`, `list[Any]`, or a recursive alias `type Json = None | bool | int | float | str | list[Json] | dict[str, Json]`. The keys of a JSON object are text (`dict[int, Any]` is refused). Such a value reads back as parsed JSON: a dataclass under `Any` reads back as a `dict`.
  A type that cannot cross the wire is refused at `create` (`TYPE_CANNOT_CROSS_WIRE`). A value that does not fit the input type is refused at the call, before any write: `NotSent(InvalidCall)` with `INPUT_REFUSED`.
  Two members of a union must not share one JSON form: `check` and `create` refuse `datetime | str`, `bytes | str`, `UUID | str` and `timedelta | int` (`UNION_MEMBERS_SHARE_JSON_FORM`).
- A value must read back equal. A class whose `__post_init__`, validator or own `__init__` changes a field again at each read is refused, and so is a set field with `init=False`: a returned value ends the attempt with `RESULT_DOES_NOT_READ_BACK`, and a call answers `INPUT_REFUSED`.
- Change a stored type with care. Add a field with a default, and deploy the workers before the producers: a build refuses a stored value that has a field its type does not have, and the run then ends `STORED_INPUT_UNREADABLE`.
  To remove, rename or retype a field, declare a new task name or a new workflow version, and keep the old one until its runs have ended.

List every task in `Definitions` (see `configs.md`). A definition that refers to a task that is not listed is refused at `create`. A send of a task that no worker registered gives `NotSent(DeployError)` with `TASK_NOT_REGISTERED`.

## Execution modes

`execution` is one required word. The body says async or blocking.

| `execution` | Body | Where it runs |
|---|---|---|
| `Execution.SHARED` | `async def` | An async seat of a shared child process. Many runs share one event loop. |
| `Execution.SHARED` | `def` | A thread seat of a shared child process. Many runs share one process. |
| `Execution.ISOLATED` | `async def` or `def` | In a child process that runs one attempt at a time. The process stays for the next attempt, and so does its global state. `recycle_after_count=1` on the isolated group gives each attempt a new process. |

By default, a shared task that had a run in a crashed shared child process is on test: next attempts of it run alone in an isolated child process, until they clear it or `app.tasks.share_again` is called. A task that is found as the cause runs alone in each attempt (see `monitoring.md`). A worker with no `IsolatedProcesses` runs one such attempt at a time. `Cluster(suspected_tasks=SuspectedTasks.KEEP_SHARED)` turns this off.

The worker profile must have a group of the mode of each task that it serves, or isolated children. Isolated children also serve the shared modes. Workflow wake-ups count too (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`).
See `configs.md`, `Worker`.

```python
from perennial import Attempt, OnStopRequest


@perennial.task('resize_image', execution=Execution.SHARED, timeout=timedelta(seconds=60))
def resize_image(attempt: Attempt, input: ChargeInput) -> TaskResult[int]:
    return Ok(input.cents * 2)


@perennial.task(
    'render_report',
    execution=Execution.ISOLATED,
    timeout=timedelta(minutes=10),
    cancel_grace=timedelta(seconds=20),
    on_stop_request=OnStopRequest.KILL_AFTER_GRACE,
)
async def render_report(attempt: AsyncAttempt, input: ChargeInput) -> TaskResult[int]:
    return Ok(input.cents)
```

- Shared async: do not block the event loop. A body that blocks it ends with `TASK_BLOCKED_EVENT_LOOP`, and its neighbours may be lost (`NEIGHBOUR_BLOCKED_LOOP`).
  A cancel, the timeout and a drain first give a stop request (`attempt.stop_request()`), and the body runs on. When it has not ended `cancel_grace` after a cancel or the timeout, `asyncio.CancelledError` is raised at its current `await`.
- An async attempt ends when its body and the asyncio tasks that it started have ended. After the return of the body, Perennial waits up to `cancel_grace` for them, then cancels them and replaces the child process.
  Await them. Open a connection pool in `ChildProcessStart`, not in a body on its first use: the pool keeps tasks of its own. For work that goes on after the attempt, use `attempt.app.send(...)`.
- An `async def` body waits for a stop request with `await attempt.wait_stop_request()`. To sleep (a `Retry-After`) and wake at a stop: `await asyncio.wait_for(attempt.wait_stop_request(), seconds)`, where `TimeoutError` means that no stop came. Perennial cancels a wait that is open when the body returns. A `def` body sleeps in short parts and reads `attempt.stop_request()` between them. At a drain no grace runs: the worker waits for the body up to `shutdown_wait_limit`.
- Shared thread: a `def` body cannot be cancelled in place. It takes no `cancel_grace` (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`).
- A `threading.local` value that a `def` body sets stays on its thread for later bodies, of other runs too. Keep only what each run can share there, such as a client. Remove a value of one run (a user id, a transaction) at the end of the body. The same holds for a graph builder, a value codec and an event handler.
- A body starts with each context variable (`contextvars`) at its default. It sees no value that the import of the app, `ChildProcessStart` or another body set: pass what it needs in the input, or read it from a module-level object.
- An attempt over its `timeout` ends with `TASK_TIMEOUT`, or with `TASK_STUCK` when the body does not stop and Perennial kills its child process. The time counts from the begin of the body: on an async seat, the wait for the event loop does not count.
- A body that returned, and whose result Perennial could not encode and send in time, ends `TASK_STUCK_AFTER_RETURN`. No timeout code retries it: name this code only for a body that can run twice.
- Isolated: the process is the boundary. `cancel_grace` after a cancel it is killed (`KILL_AFTER_GRACE`, the default),
  or it is left to the body (`LEAVE_TO_BODY`): the body checks `attempt.stop_request()` in its loop, or waits with `attempt.wait_stop_request()`. `check` lists a body that never does (`STOP_REQUEST_NOT_READ`, a finding). Its timeout is a stop request too: a body that goes on is killed after `cancel_grace` (5 s with `LEAVE_TO_BODY`). With `LEAVE_TO_BODY` a declared `cancel_grace` is not used.
- Every `async def` body awaits the asyncio tasks and the `asyncio.to_thread` calls that it starts. The attempt ends only after they have ended.
  An isolated run that leaves such work costs its child process.
- A shared child that dies with two or more runs in it and no known culprit ends each attempt in it with `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`. With one run in it, the attempt ends with `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` when the child ran nothing before, and else with `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED`. A child that ends at a defect of Perennial before any body began in it ends each run in it `ATTEMPT_LOST_SEAT_DEFECT`, and blames none. After a body began, such an end counts as a death of the child, because the body can have caused it.
  The task runs again, alone in an isolated child, only if its retry policy lists the code. `PROCESS_LOSS_CODES` holds the `ATTEMPT_LOST_...` codes of this rule, and not `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`. Otherwise the run ends failed.
- After a crash, a retry and the next wake-up of a workflow run in an isolated child. A worker with no isolated group starts one for them, in the place of one shared seat. After such a crash, each task that had a run in the process is on test (default `SuspectedTasks.TEST_ALONE`): next attempts of its other runs also run alone in an isolated child. See `monitoring.md`, `app.tasks.state`.

## Retry

`Retry.none()` is the default: at most one attempt. A retry policy names the failures that start a new attempt. A policy that names no code is a check problem (`RETRY_POLICY_HAS_NO_CODES`).

```python
from perennial import PROCESS_LOSS_CODES

FLAKY_NETWORK = Retry.exponential(
    max_attempts=4,
    base=timedelta(seconds=2),
    max_delay=timedelta(minutes=1),
    jitter_pct=20,
    on=(CardDeclined, *PROCESS_LOSS_CODES),
)

STEADY = Retry.fixed(max_attempts=3, delay=timedelta(seconds=5), on=(CardDeclined,))
```

- `max_attempts` counts every attempt (2 to 32,767). The delay before attempt `n` is `min(base * 2^(n-2), max_delay)`, moved by up to `jitter_pct` percent. The delay never exceeds `max_delay`, with its jitter too. A delay and a maximum delay are at least 1 second.
- `on` lists declared errors of this task and built-in codes. `PROCESS_LOSS_CODES` are the codes of a lost process that the attempt did not cause. `TIMEOUT_CODES` are `TASK_TIMEOUT` and `TASK_STUCK`: a body that does not stop after its timeout ends with the second one, so write `on=(*TIMEOUT_CODES,)` to retry after every timeout.
- `ATTEMPT_LOST_NOT_HELD_BY_WORKER` is not in `PROCESS_LOSS_CODES`: the body has normally run to its end, and a failover of the database lost only the record of it. Name the code in `on` only when a second run of finished work is right.
- `UNHANDLED_FAILED_OUTCOME` and `FAILED_OUTCOME_RETURNED` retry only when listed. `UNHANDLED_MAYBE_OUTCOME` never retries: `create` refuses a policy that names it.
  `create` also refuses `STORED_INPUT_UNREADABLE`, `TASK_RUN_RECORD_UNREADABLE`, `TASK_RUN_BEGIN_REFUSED`, `RESULT_TOO_LARGE`, `STEP_INPUT_REFUSED`, `RUN_LIMIT_FULL`, `CHILD_DEPTH_LIMIT_REACHED` and `SIGNAL_WAIT_TIMED_OUT`.
- `attempt.operation_key` is the same in every attempt of the run and in every rerun of it. Pass it to an outside system as its idempotency key: the system then does one effect for the run and all its reruns.
- `attempt.fencing_token` grows with every attempt. Pass it only to a store that refuses a lower token. After a database failover that lost the begin of an attempt (asynchronous replication), two runs of the body can have one token: the operation key still names one operation.

### When a Worker Is Lost

- **By default a body does not run again when its process is lost.** With `Retry.none()`, the run ends as failed. Perennial cannot know whether the body already had its outside effect, so it repeats nothing by itself.
- This holds for a worker that dies or is killed (a crash, a lost machine, a deploy without a drain), a body that still runs at the end of the drain, a lost child process, and a database outage that stops the worker.
- To run again, name `PROCESS_LOSS_CODES` in the policy, and pass `attempt.operation_key` to each outside system as its idempotency key. Without such a key the effect can happen twice: ask the user before you add the codes.
- A deploy without a drain fails the running attempts, unless their policy names the codes. Stop a worker with `SIGTERM` or `app.ops.drain_worker(worker_id, reason=...)`: it waits for its running bodies up to `shutdown_wait_limit` (25 s). Give the supervisor a longer stop time: 30 s with the default. See `configs.md`.
- Each code, and when it comes: https://suleymanozkeskin.github.io/perennial/tasks/retry-policy/#when-a-worker-is-lost .

## Queues, priority, retention, run limits

```python
from perennial import Cap, RunLimit, WhenFull

BULK = Queue('bulk', priority=80, cap=Cap.at_most(20))

PER_ACCOUNT = RunLimit('per_account', initial_max_open=2, when_full=WhenFull.WAIT)


@perennial.task(
    'sync_account',
    execution=Execution.SHARED,
    timeout=timedelta(minutes=2),
    queue=BULK,
    run_limit=PER_ACCOUNT.per_key(field='account'),
)
async def sync_account(attempt: AsyncAttempt, input: ChargeInput) -> TaskResult[None]:
    return Ok(None)
```

- `Queue(name, priority=1..100)`: 1 is the highest. `Cap.at_most(n)` bounds the work claimed or running at once on the queue. `Cap.UNLIMITED` is the default.
- `Retention.days(n)` (1 to 18,250) or `Retention.forever()` sets how long an ended run is kept. `Definitions(default_retention=...)` sets the default.
- A `RunLimit` bounds the open runs under one name. `when_full=WhenFull.WAIT` queues the run in arrival order (bounded by its deadline).
  `WhenFull.REFUSE`: a send at a full limit gives `NotSent(RunLimitFull)` and writes nothing. A send with a delay, and a send of `tx.now`, is written also at a full limit: its run takes its place when it arrives, and at a full limit it then ends cancelled with `REFUSED_BY_RUN_LIMIT`. `per_key` limits per key of the input. `per_creating_run` limits per creating run (the run whose body makes the call). Runs that no run makes (a call of the app, a fire of a schedule, a rerun) count together, as one creating run.
  `place_reuse_delay=` keeps a place closed for a time. `PlaceReuseDelay.from_take(d)` is a rate, from the start of one run to the start of the next: a run longer than the delay is followed at once. `PlaceReuseDelay.from_end(d)` is a gap, from the end of one run to the start of the next, also after a crash or a timeout. Do not sleep in the body for a gap.
- Change the live bound with `app.limits.set_max_open(...)`. See `monitoring.md`.

## The attempt

The first argument of a body is the attempt. It is `AsyncAttempt` for `async def`, `Attempt` for `def`.

| Member | Meaning |
|---|---|
| `attempt.operation_key` | The same in every attempt of the run and in every rerun of it. The equality key for outside systems. |
| `attempt.fencing_token` | Strictly grows per attempt. |
| `attempt.number`, `attempt.run_id`, `attempt.worker` | The 1-based attempt number, the run id, the worker id (`WorkerId`, or `RanOnTestRuntime` on the test runtime). |
| `attempt.origin` | What made this run (`SentByCaller`, `ScheduledFire`, `SentByRun`, `RerunOf`, `EndHookOf`). |
| `attempt.root_origin` | The origin of the root run of the run tree of this attempt. A rerun starts a new tree: every attempt in it reads `RerunOf` with the direct source of the rerun. |
| `attempt.app` | The calls that a body may make. They never wait for another run. In a worker child, call only `attempt.app`: a call on the module-level app raises `PerennialDefect`. The test runtime does not show this. A call that writes commits only while the attempt holds its claim: after that it gives `AttemptLostClaim`, and nothing was written. |
| `attempt.output` | Live output chunks (`await attempt.output.write(b'...')`, 1 to 65,536 bytes each). One attempt stores at most 1 GiB of live output by default. Each chunk counts its bytes and 112 more. The output is cut there, and the body goes on. `output_limit=` sets another limit: `OutputLimit.at_most_bytes(bytes)` or `OutputLimit.UNLIMITED`. |
| `attempt.publish(value_decl, value)` | Publish a named value that readers see (see below). `await attempt.read_published(value_decl)` reads the latest value that this run published, also from an earlier attempt. |
| `attempt.stop_request()` | `StopRequested` or `NoStopRequest`. |
| `await attempt.wait_stop_request()` | Waits for a stop request and gives its `StopRequested` (`async def` only). |

A body that sees a stop request returns the `StopRequested` that it got. A cancel ends the run `Cancelled`. After a timeout the returned `StopRequested` is dropped, and the attempt ends by its timeout.
At a drain (`WORKER_DRAINING`), a body that returns it releases its attempt with no failure and no retry, and a worker claims the run again. A body that goes on can finish and return its own result within `shutdown_wait_limit`.

```python
from perennial import NoStopRequest, PublishedValue

PROGRESS = PublishedValue('progress', int)


@perennial.task(
    'import_rows',
    execution=Execution.ISOLATED,
    timeout=timedelta(minutes=30),
    on_stop_request=OnStopRequest.LEAVE_TO_BODY,
    published=(PROGRESS,),
)
async def import_rows(attempt: AsyncAttempt, input: ChargeInput) -> TaskResult[int]:
    for row in range(input.cents):
        match attempt.stop_request():
            case NoStopRequest():
                pass
            case stop:
                return stop
        await attempt.publish(PROGRESS, row)
        await attempt.output.write(f'row {row}\n'.encode())
    return Ok(input.cents)
```

A task that uses a published value lists it in `published=(...)`.
Read the latest value with `app.published(run, PROGRESS)` or wait for a newer one with `app.wait_published(...)`: `Seen(value, token)`, `NoNewValueYet(state)` (the run is open: wait again) or `NoMoreValues(end)` (the run ended: stop).

## Send a task

`app.send(task, input, ...)` writes a run. It gives one of three facts: it happened, it did not happen, or it may have happened.

```python
from perennial import AsyncPerennial, MaybeSent, NotSent, Sent


async def send_charge(app: AsyncPerennial) -> str:
    match await app.send(charge_card, ChargeInput(account='a-1', cents=500)):
        case Sent(run):
            return run.id.to_text()
        case NotSent(reason):
            return f'not sent: {reason.code} (retry: {reason.retry})'
        case MaybeSent() as maybe:
            return f'lost reply, repair with app.repeat: {maybe.reason.code}'
```

- `Sent(run)`: the run is committed. `run` is a typed `TaskRunRef`.
- `NotSent(reason)`: nothing was written, and nothing will be. `reason.code` names the cause. `reason.retry` says what must change before a second try works. Its values are `AFTER_CALL_CHANGE`, `NEVER`, `AFTER_DEPLOYMENT_CHANGE`, `LATER`, `AFTER_TARGET_STATE_CHANGE` and `AFTER_CALLER_TRANSACTION_RESTART`.
- `MaybeSent(reason)`: the reply was lost, or Perennial ended its work on the call before it had the answer (`reason.why`). The write may have committed. Never call `send` again. See `Lost replies`.
- Options: `delay=timedelta | datetime`, `start_by=FirstAttempt(...)` or `EveryAttempt(...)`, `priority=`, `retention=`, `queue=`.
  `retention=` must be one that a registered definition uses. Another one gives `NotSent` with the deploy error `RETENTION_CLASS_NOT_REGISTERED`.
- A call of the app repeats a lost write and retries a passing fault inside the call, within `give_up_after` (5 s by default), always with the same run id.
  Only after that does it give `Maybe...`, or `Not...` for the passing fault. A call of `attempt.app` is one try: it gives the `Not...` or the `Maybe...` at once. Repair its `Maybe...` with `attempt.app.repeat(maybe)`.

### Keyed send: one run per key

```python
from perennial import AlreadySent, KeyConflict, MaybeKeyedSent, Once


async def send_charge_once(app: AsyncPerennial, order_id: str) -> str:
    key = Once(f'charge-{order_id}', keep=timedelta(days=1))
    match await app.send_keyed(charge_card, ChargeInput(account=order_id, cents=500), key=key):
        case Sent(run):
            return f'sent: {run.id.to_text()}'
        case AlreadySent(run):
            return f'an earlier, equal send made it: {run.id.to_text()}'
        case KeyConflict(run):
            return f'key names another request: {run.id.to_text()}'
        case NotSent(reason):
            return f'not sent: {reason.code}'
        case MaybeKeyedSent():
            return 'call the same send_keyed again: a key makes it safe'
```

- While the run is open, and for `keep` after it ends, the same request gives the existing run: `AlreadySent(run)`.
  Another request with the same key gives `KeyConflict`. `Once.forever(key)` keeps the key with no end.
- The window of `keep` starts at each end of the run, also when the run failed, was cancelled or passed its deadline. Inside it no new run starts: the same request gives the ended run (`AlreadySent`), and another request gives `KeyConflict`. `AlreadySent` does not say that the run has ended: read it with `app.run_for_key(task, 'key-text')`.
- Choose the key by what it names:
  - One request, for example an idempotency header or the id of an event. Set `keep` to the time in which a repeat can come. The repeat gets the run of the first call, also a failed one.
  - A thing that your code may try again after a failure, for example an invitation. Put a round into the key: `Once(f'invite-{id}-{round}', keep=length)`. Store `round` with the thing, and raise it for each new try. A repeat in one round gives the run of that round.
  - "One open run at a time": `Once(key, keep=timedelta(0))`. Each end of the run frees the key, also a completed one.
- `app.rerun(run, reason=...)` makes a new run of a failed one, also inside the window. The key still names the first run.
- A key belongs to one definition name. A request is the input and the options (delay, start bound or deadline, priority, retention, queue): another option under the key is another request. Give a delay or a start bound as a `timedelta`, not as a `datetime` that the code computes again.
- A repeat that the library makes inside one call, after a lost reply, is the same call with the same run id: it answers
  `Sent(run)`.
- A lost reply of a keyed send gives `MaybeKeyedSent`. Make the same call again, or call `app.repeat(maybe)`: the answer can also be `AlreadySent` or `KeyConflict`.
- `app.run_for_key(task, 'key-text')` reads the run that a key names.

### Batches

`app.send_batch(task, [SendItem(...), ...])` writes 1 to 1,000 runs in one transaction. `send_batch_keyed` takes `KeyedSendItem`.
The outcome is `BatchSent(answers)` with one `Sent` per item, in input order (`send_batch_keyed`: `KeyedBatchSent(answers)`, one `Sent` or `AlreadySent` per item), or one `NotSent` for the whole batch: a batch commits every item or none.
A batch can lose its reply too: `MaybeBatchSent`, repaired only with `app.repeat(maybe)`; with keys `MaybeKeyedBatchSent`, repaired by the same call again or by `app.repeat(maybe)`.
These reasons name the item (`item`, from 0) that stopped the batch: `BatchItemRefused(cause=)`, `BatchItemKeyConflict(existing=)` (the run that the key names) and `BatchItemRunLimitFull(limit=)`.

## Wait and read

```python
from perennial import Cancelled, Completed, DeadlinePassed, FailedOutcomeReturned, NotCompleted, NotRead, StillOpen, BuiltInFailure, TaskRunRef


async def wait_for_charge(app: AsyncPerennial, run: TaskRunRef[ChargeInput, Receipt, CardDeclined]) -> str:
    match await app.wait(run, max_wait=timedelta(seconds=10)):
        case Completed(receipt):
            return receipt.receipt_id
        case CardDeclined(decline_code=code):
            return f'declined {code}'
        case NotCompleted(BuiltInFailure(code=code)):
            return f'perennial ended it: {code}'
        case NotCompleted(Cancelled(code=code)):
            return f'cancelled: {code}'
        case NotCompleted(DeadlinePassed(code=code)):
            return f'deadline passed: {code}'
        case NotCompleted(FailedOutcomeReturned()):
            return 'returned a failed outcome'
        case StillOpen(state):
            return f'still open: {state}'
        case NotRead(reason):
            return f'could not read: {reason.code}'
```

- A declared error of the task comes back as itself, not wrapped. A match on `CardDeclined(...)` is proven by the type checker.
- `wait` reads the end of the run. `max_wait=timedelta(0)` reads the current answer once.
- `StillOpen(state)` means `max_wait` passed. It is not a failure.
- The end time of a run is the `ended_at` of each ended attempt (`app.attempts`) and of `BuiltInFailure`, `FailedOutcomeReturned`, `Cancelled` and `DeadlinePassed`. `Completed`, a declared error and `TaskRunFacts` carry none: read the last attempt.
- Do not wait inside a task body. `attempt.app` has no waits.
- Reads: `app.state(run)`, `app.input(run)`, `app.attempts(run)`. See `monitoring.md`.
- A stored id: `TaskRunId.parse(text)` gives `Ok(id)` or `Err(InvalidCall)`, and `charge_card.ref(id)` makes the typed ref for `app.wait` and the reads.
  `TaskRunRef.of_id(id)` is for a tool that has no definition: it leaves the values encoded. A wait by it gives `Completed(EncodedValue)` (`text` is the JSON text of the value) or the declared error as an `EncodedError` (`code`, and `data`: an `EncodedValue`, `None` or `ErrorDataErased`).

## Lost replies

A reply can be lost after the commit. The outcome is then `MaybeSent`, `MaybeStarted`, `MaybeSignaled` or `MaybeRerun`, and with a key `MaybeKeyedSent`, `MaybeKeyedStarted`, `MaybeKeyedSignaled` or `MaybeKeyedRerun`. `reason.retry` says the repair. A command, a schedule write and a schedule fire give `MaybeApplied`, `MaybeScheduleCreated` or `MaybeFired`.

| `reason.retry` | Repair |
|---|---|
| `SAME_CALL_AGAIN` | The call had a key (or a signal dedup key). Call it again, or call `app.repeat(maybe)`. A `signal_or_start` with a `dedup_key` takes only the same call again: `app.repeat` does not take its maybe (a type error). |
| `ONLY_AS_REPEAT` | The call had no key. Call `app.repeat(maybe)`. Never call `send` again: it writes a second run. |
| `SAME_CALL_READS_THE_STATE` | A command, a schedule write or a schedule fire. Make the same call again: its answer says which state it found (a second `pause` answers `AlreadyInTargetState`). `app.repeat` does not take it. |
| `RECONCILE_BY_IDS` | `app.repeat`, `app.held_answer`, and a repeated command whose record retention removed give it: retention removed the record of the first call, so no call can tell whether it committed. Read the runs that `reason.run_ids` names (empty for a command that names no run; read the state of its target). |

```python
from perennial import Err, MaybeSent, Ok


async def send_and_repair(app: AsyncPerennial, input: ChargeInput) -> str:
    match await app.send(charge_card, input):
        case Sent(run):
            return run.id.to_text()
        case MaybeSent() as maybe:
            match await app.repeat(maybe):
                case Sent(run):
                    return run.id.to_text()
                case other:
                    return f'repair did not commit: {other}'
        case other:
            return f'not sent: {other}'
```

- While the database does not answer, `app.repeat` gives the same `Maybe...` again: the first call may still have written the run. Call `app.repeat` again later.
- `maybe.to_text()` stores the maybe. `charge_card.parse_lost_send(text)` reads it back, typed for `app.repeat`. `charge_card.parse_lost_keyed_send(text)` reads back the text of a keyed send. Each refuses the text of the other with `TEXT_OF_ANOTHER_KIND`.
- A body may return a failed outcome of a keyed call or a `Not...` outcome: the attempt then fails with `FAILED_OUTCOME_RETURNED`, and the retry policy decides.
  The `Maybe...` of an unkeyed call is not allowed there (a type error).
- A failed outcome that a body never looks at ends the attempt with `UNHANDLED_FAILED_OUTCOME`. A Maybe outcome that it never looks at ends it with `UNHANDLED_MAYBE_OUTCOME`.
  A body looks at an outcome with a class pattern or `isinstance` that matches it, by a read of one of its fields (`outcome.reason`), by returning it, or with `perennial.ignore(outcome)`. `case _:` and `case other:` do not count, and neither does a text of the outcome (a log line) or a comparison.
  `perennial.ignore(outcome)` is the one deliberate discard. `_ = app.send(...)` is not: `perennial check` names the line (`OUTCOME_DISCARDED_WITHOUT_IGNORE`).

## Cancel, rerun, commands

```python
from perennial import CancelScope, Rerun


async def cancel_then_rerun(app: AsyncPerennial, run: TaskRunRef[ChargeInput, Receipt, CardDeclined]) -> None:
    perennial.ignore(await app.cancel(run, scope=CancelScope.STOP_IF_RUNNING, reason='customer cancelled'))
    if isinstance(await app.wait(run, max_wait=timedelta(seconds=30)), StillOpen):
        return  # the run has not ended yet, so a rerun is refused
    match await app.rerun(run, reason='operator retry'):
        case Rerun(new_run):
            print(new_run.id.to_text())
        case other:
            print(other)
```

- `CancelScope.STOP_IF_RUNNING` stops a running attempt (it gets a stop request). `CancelScope.ONLY_IF_NOT_RUNNING` cancels only a waiting run.
- `Applied` for a running task says that the stop was requested, not that the run has ended. Wait for the end with `app.wait` before `app.rerun`: a rerun of a run that has not ended gives `NotRerun` with `RERUN_REFUSED_SOURCE_NOT_ENDED`.
- `app.rerun(run, reason=...)` makes a new run from a failed, cancelled or deadline-passed run. The new run has `Origin` `RerunOf`.
  `rerun_keyed` takes a `Once`. A rerun of a task run has the queue, the priority of that queue, the attempts and the run limit that the task has now. A rerun of a workflow run keeps the version and the run limit of its source.
- A cancel of a run of a workflow step is refused (`TASK_RUN_IS_STEP_OF_WORKFLOW_RUN`): cancel the workflow run.
- A cancel of a run that is not there gives the reason: `RUN_NOT_FOUND_MAY_STILL_COMMIT` (the transaction that sends it can still commit: cancel again later), `RUN_NOT_FOUND` (it never will), `RUN_DROPPED_BY_RETENTION` or `RUN_DROPPED_OUTSIDE_RETENTION`. Each other command on a run gives the same four.

## Caller transactions

`app.transaction(connection)` wraps a driver connection that holds an open transaction on the Perennial database.
A new run with no key is written in that transaction; every other call is held. The object of a call says when the call takes effect:

| Are your tables in the Perennial database? | Which call do you make? | Use | What it guarantees |
|------|------|------|------|
| Yes | `send`, `start`, `send_batch`, `start_batch` or `rerun`, with no key | `tx.now` | The run exists if and only if your transaction commits. |
| Yes | A call with a key, or a signal | `tx.after_commit` | Perennial applies the call after your commit. The apply can refuse it: read its answer. |
| No, in a separate app database | Any call | `tx.after_commit`, through the outbox table of that database | The same as in the row above, while the app database keeps each commit that a worker has read: use synchronous replication on it, and promote its synchronous standby. `check --live` does not read its replication settings. |

- `tx.now` writes the call in that transaction: `send`, `start`, `send_batch`, `start_batch`, `rerun`. The run exists if and only if the caller commits.
- `tx.after_commit` holds the call: `send_keyed`, `send_batch_keyed`, `start_keyed`, `start_batch_keyed`, `signal`, `signal_or_start`, `rerun_keyed`. Perennial applies it after the commit, and the apply can refuse it.

The transaction has no call of its own.
Perennial never commits or rolls back for the caller.

The connection is one of psycopg 3, asyncpg or SQLAlchemy 2. A connection in autocommit with no open transaction is refused before any write: `InvalidCall` with `CALLER_TRANSACTION_NOT_OPEN`. Perennial does not check a connection of another driver or an ORM session of SQLAlchemy: a call on one in autocommit commits at once. For a session, pass `session.connection()` (`await` it on an `AsyncSession`).

<!-- check: skip partial -- the block needs a psycopg connection to a live database -->
```python
import os

import psycopg
from perennial import SentOnCommit


async def send_with_the_order(app: AsyncPerennial, order_id: str) -> None:
    async with await psycopg.AsyncConnection.connect(os.environ['DATABASE_URL']) as connection:
        async with connection.transaction():
            tx = app.transaction(connection)
            match await tx.now.send(charge_card, ChargeInput(account=order_id, cents=500)):
                case SentOnCommit(run):
                    print(f'will exist after the commit: {run.id.to_text()}')
                case NotSent(reason):
                    raise RuntimeError(f'send refused: {reason.code}')
```

- `tx.now.send` gives `SentOnCommit`, `NotSent(CallerTransactionFailed)`, `NotSent(InvalidCall)` or `NotSent(DeployError)`. A call in a caller transaction gives no `Maybe...`. After each `Not...` outcome of a call, also an `InvalidCall`, the transaction can only roll back. To go on, set a savepoint before the call and roll back to it. `CallerTransactionFailed`: a statement on your connection failed, or the transaction was already aborted. `reason.cause` and `reason.detail` say why. Two causes have no more exact code: `SQLSTATE_NOT_CLASSIFIED` (`detail` has the SQLSTATE and the text of the server) and `CALLER_DRIVER_FAILED` (the driver gave no SQLSTATE). Roll back, and run the whole transaction again when the cause can clear. The types are `AsyncCallerTransaction` and `CallerTransaction` (blocking).
- `tx.now.start` gives `StartedOnCommit(run)`, and `tx.now.start_batch` gives `BatchStartedOnCommit(runs)`. Nothing of a workflow runs at the start: a worker builds the graph, or runs the function for the first time, after the commit. A start in the transaction does not read a run limit: at a full limit that refuses, its run ends `REFUSED_BY_RUN_LIMIT` after the commit.
- A call of `tx.after_commit` gives a held outcome (`SendHeld`, `StartHeld`, `SignalHeld`, ...). Read its answer with `app.held_answer(call)`. Import a type name of these calls from `perennial.sets` (`TxKeyedSendOutcome`, `HeldKeyedSendAnswer`), not from the root. A refusal at the apply also writes a `HeldCallRefusedEvent` to the feed and to `app.ops.on_notice`. Its `call_id` equals `held.call.id`. The answer comes after your commit, so a request that has answered its user does not see it. `AlreadySent` and `AlreadyStarted` are no refusals: they write no event, also when the run of the key has failed. Only `app.held_answer` gives them, for `repeat_records` after the apply (1 day by default). For a call that must start again after a failed run, choose the key as "Keyed send" says.
- `app.transaction(connection, database='name')` wraps a connection to a separate app database declared in `AppDatabase`.
  It has only `tx.after_commit`, with every call. Each call writes one outbox row, and a worker relays it. Install the outbox table once with `await app.ops.install_outbox('name')`. See `configs.md`.

## The blocking client

`perennial.Perennial` is the same surface with no coroutines: `Perennial.create(definitions, database=Database(...))`, then `app.send(...)`, `app.wait(...)`.
Use it in sync code (Flask, Django, scripts). Do not call it on a thread that runs an event loop: that is a defect. A `def` task body gets `Attempt`.

## Test a task

`TestRuntime` runs the tasks in the process, on a real PostgreSQL test database, with a clock that the test moves.
`run_until_idle` runs every due item. `clock.advance` makes retries and delays due.
The full surface is in `configs.md`, `Test runtime`.

<!-- check: run run_retry_example -->
```python
from perennial import Completed, Definitions, StillOpen, TestRuntime


@perennial.task(
    'flaky_total',
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    retry=Retry.fixed(max_attempts=3, delay=timedelta(seconds=5), on=(CardDeclined,)),
)
async def flaky_total(attempt: AsyncAttempt, input: ChargeInput) -> TaskResult[int, CardDeclined]:
    if attempt.number < 3:
        return Err(CardDeclined(decline_code=f'ATTEMPT_{attempt.number}'))
    return Ok(input.cents)


TEST_DEFINITIONS = Definitions(tasks=(flaky_total,))


async def run_retry_example(url: str) -> None:
    created = await TestRuntime.create(TEST_DEFINITIONS, url=url)
    match created:
        case Ok(runtime):
            pass
        case Err(error):
            raise SystemExit(f'test runtime refused: {error.code}')
    async with runtime:
        sent = await runtime.app.send(flaky_total, ChargeInput(account='a-1', cents=700))
        assert isinstance(sent, Sent)
        perennial.ignore(await runtime.run_until_idle(max_items=100))
        assert isinstance(await runtime.app.wait(sent.run, max_wait=timedelta(0)), StillOpen)
        for _ in range(2):  # attempts 2 and 3 wait for their retry delay
            perennial.ignore(await runtime.clock.advance(timedelta(seconds=5)))
            perennial.ignore(await runtime.run_until_idle(max_items=100))
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(0))
        assert isinstance(ended, Completed) and ended.value == 700
```

A keyed send, a delay, a cancel and a rerun on the test runtime:

<!-- check: run run_key_cancel_rerun_example -->
```python
from perennial import AlreadySent, Applied, NotCompleted


async def run_key_cancel_rerun_example(url: str) -> None:
    created = await TestRuntime.create(Definitions(tasks=(charge_card,)), url=url)
    match created:
        case Ok(runtime):
            pass
        case Err(error):
            raise SystemExit(f'test runtime refused: {error.code}')
    async with runtime:
        app = runtime.app
        key = Once('charge-order-1', keep=timedelta(days=1))
        first = await app.send_keyed(charge_card, ChargeInput(account='o-1', cents=500), key=key)
        again = await app.send_keyed(charge_card, ChargeInput(account='o-1', cents=500), key=key)
        other = await app.send_keyed(charge_card, ChargeInput(account='o-1', cents=900), key=key)
        assert isinstance(first, Sent)
        assert isinstance(again, AlreadySent) and again.run.id == first.run.id
        assert isinstance(other, KeyConflict) and other.run.id == first.run.id

        delayed = await app.send(charge_card, ChargeInput(account='o-2', cents=500), delay=timedelta(hours=1))
        assert isinstance(delayed, Sent)
        perennial.ignore(await runtime.run_until_idle(max_items=100))
        cancelled = await app.cancel(delayed.run, scope=CancelScope.ONLY_IF_NOT_RUNNING, reason='not needed')
        assert isinstance(cancelled, Applied)
        ended = await app.wait(delayed.run, max_wait=timedelta(0))
        assert isinstance(ended, NotCompleted) and isinstance(ended.reason, Cancelled)

        rerun = await app.rerun(delayed.run, reason='needed after all')
        assert isinstance(rerun, Rerun) and rerun.run.id != delayed.run.id
```
