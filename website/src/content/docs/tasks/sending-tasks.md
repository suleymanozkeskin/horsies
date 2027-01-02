---
title: Sending Tasks
section: python
summary: Send a task run with send, send_keyed and send_batch, set a delay, a start bound and a priority, and repair a send whose reply was lost.
related: [defining-tasks, retrieving-results, ../concepts/result-handling, ../guides/start-workflow-once]
tags: [tasks, send, keyed, batch, delay, start_by, outcomes]
---

# Sending Tasks

A send writes one task run to the database. The run waits there until a worker claims it. A send gives an outcome value and never raises. The outcome says which of three facts holds: the run was written (`Sent`), the run was not written and never will be (`NotSent`), or the run may have been written (`MaybeSent`). See [Outcomes](/perennial/concepts/result-handling/).

## A Complete Example

`tasks.py`:

```python title="tasks.py"
import asyncio
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Execution, Ok, RunLimit, TaskResult, WhenFull

ONE_AT_A_TIME = RunLimit("one_at_a_time", initial_max_open=1, when_full=WhenFull.REFUSE)


@perennial.task("echo", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def echo(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    return Ok(input)


@perennial.task(
    "single_flight",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=15),
    run_limit=ONE_AT_A_TIME,
)
async def single_flight(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    await asyncio.sleep(3)
    return Ok(input)


DEFINITIONS = Definitions(tasks=(echo, single_flight))
```

`app.py` is the app of the worker, as in [Defining Tasks](/perennial/tasks/defining-tasks/):

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "docs-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
    ):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


app = build_app()
```

`producer.py`:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from perennial import (
    AlreadySent,
    AsyncPerennial,
    BatchSent,
    Completed,
    Database,
    FirstAttempt,
    Err,
    KeyConflict,
    MaybeSent,
    NotSent,
    Ok,
    Once,
    RunLimitFull,
    SendItem,
    Sent,
)

from tasks import DEFINITIONS, echo, single_flight


async def send_with_repair(app: AsyncPerennial, text: str) -> None:
    """A send without a key: a lost reply is repaired with app.repeat, never by sending again."""
    match await app.send(echo, text):
        case Sent(run):
            print("sent", run.task_name)
        case NotSent(reason):
            raise SystemExit(f"send refused ({reason.code}, retry {reason.retry}): {reason.detail}")
        case MaybeSent() as maybe:
            match await app.repeat(maybe):
                case Sent(run):
                    print("repaired", run.task_name)
                case other:
                    raise SystemExit(f"repair did not settle: {other}")


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        await send_with_repair(app, "plain")

        # A delay, a start bound for the first attempt, and a priority within the queue.
        match await app.send(
            echo,
            "later",
            delay=timedelta(seconds=2),
            start_by=FirstAttempt(timedelta(minutes=5)),
            priority=1,
        ):
            case Sent(run):
                match await app.wait(run, max_wait=timedelta(seconds=30)):
                    case Completed(value):
                        print("delayed run completed:", value)
                    case other:
                        raise SystemExit(f"delayed run: {other}")
            case other:
                raise SystemExit(f"send refused: {other}")

        # A key: the same request again names the same run; another request under the key is a conflict.
        key = Once("greeting-1", keep=timedelta(hours=1))
        match await app.send_keyed(echo, "hello", key=key):
            case Sent(run):
                print("keyed: first send")
            case other:
                raise SystemExit(f"keyed send: {other}")
        match await app.send_keyed(echo, "hello", key=key):
            case AlreadySent():
                print("keyed: same request, same run")
            case other:
                raise SystemExit(f"keyed repeat: {other}")
        match await app.send_keyed(echo, "something else", key=key):
            case KeyConflict(first_run):
                print("keyed: conflict with", first_run.task_name)
            case other:
                raise SystemExit(f"keyed conflict: {other}")

        # A batch: every item commits in one transaction, or none does.
        items = [SendItem("a"), SendItem("b", priority=1), SendItem("c")]
        match await app.send_batch(echo, items):
            case BatchSent(answers):
                print("batch: sent", len(answers))
            case other:
                raise SystemExit(f"batch: {other}")

        # A run limit with WhenFull.REFUSE: the second run is refused while the first is open.
        match await app.send(single_flight, "first"):
            case Sent():
                print("limit: first run sent")
            case other:
                raise SystemExit(f"limit first: {other}")
        match await app.send(single_flight, "second"):
            case NotSent(RunLimitFull(limit=limit, max_open=max_open)):
                print(f"limit: second run refused by {limit}, max_open {max_open}")
            case other:
                raise SystemExit(f"limit second: {other}")


asyncio.run(main())
```

```bash
perennial check app:app
perennial worker app:app
python producer.py
```

```text
check passed: 2 definitions, 0 builders
[DEFAULT] queue (task echo): default (priority 50)
[DEFAULT] retry (task echo): none (at most one attempt)
[DEFAULT] retention (task echo): 7 days
[DEFAULT] cancel_grace (task echo): 5 s
[DEFAULT] output_limit (task echo): 1 GiB
[DEFAULT] queue (task single_flight): default (priority 50)
[DEFAULT] retry (task single_flight): none (at most one attempt)
[DEFAULT] retention (task single_flight): 7 days
[DEFAULT] cancel_grace (task single_flight): 5 s
[DEFAULT] output_limit (task single_flight): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
sent echo
delayed run completed: later
keyed: first send
keyed: same request, same run
keyed: conflict with echo
batch: sent 3
limit: first run sent
limit: second run refused by one_at_a_time, max_open 1
```

## The Calls

| Call | Writes | Notes |
|------|--------|-------|
| `app.send(task, input, ...)` | one run | No key. A lost reply gives `MaybeSent` with `retry` `ONLY_AS_REPEAT`. |
| `app.send_keyed(task, input, key=Once(...), ...)` | one run, or names an existing run | A lost reply gives `MaybeKeyedSent` with `retry` `SAME_CALL_AGAIN`. |
| `app.send_batch(task, items)` | 1 to 1,000 runs in one transaction | Items are `SendItem`. No key. |
| `app.send_batch_keyed(task, items)` | 1 to 1,000 runs in one transaction | Items are `KeyedSendItem`. `KeyedBatchSent(answers)` has one `Sent` or `AlreadySent` per item. |

`send` and `send_keyed` take these arguments. In a batch, each item takes them:

| Argument | Meaning |
|----------|---------|
| `delay` | A `timedelta` from now, or a `datetime`. The run is not claimable before then. |
| `start_by` | `FirstAttempt(time)`: only the first attempt must begin by then. `EveryAttempt(time)`: every attempt, retries included, must begin by then. `time` is a `timedelta` from the due time or a `datetime`. A run that cannot begin in time ends with a `DEADLINE_PASSED_*` code. |
| `priority` | 1 to 100. 1 is the highest. The default is the priority of the queue. |
| `retention` | A `Retention` for this run. It must be a retention that a worker registered: another one is refused with `RETENTION_CLASS_NOT_REGISTERED`. With no `retention`, the run has the retention of the registered task. |
| `queue` | A `Queue` that replaces the queue of the task for this run. The queue must be registered by a definition. |

The input must fit the declared input type of the task. A value that does not fit gives `NotSent(InvalidCall)` with the code `INPUT_REFUSED`, before any write. The input of a start follows the same rule. The payload of a signal that does not fit gives `PAYLOAD_REFUSED`. The calls of a caller transaction refuse the same values.

A batch commits every item or none. These reasons of a refused batch name the item (`item`, from 0) that stopped it:

- `BatchItemRefused(cause=...)`: an argument of the item is refused, for example its start bound.
- `BatchItemKeyConflict(existing=...)`: the key of the item names the run `existing` of another request.
- `BatchItemRunLimitFull(limit=...)`: the run limit of the item is full and refuses.

A client whose clock is more than 5 minutes off the database clock is refused with `CLIENT_CLOCK_SKEW_TOO_LARGE`.

The app's `give_up_after` setting (5 seconds by default) limits the repeats, not the whole call. It holds for the calls of the app. A call of `attempt.app`, from the body of a task, is one try: repair its `Maybe...` outcome with `attempt.app.repeat(maybe)`. Within it, a call repeats a lost or failed database call, always with the same run id. After it, the call starts no other try and gives `NotSent` or `MaybeSent`. A try that has started is not cut, because a write that is cut can still commit. So a call can take longer than `give_up_after`, by the time of its last try. These limits hold for one try:

- **Connection:** the wait for a connection takes at most `acquire_timeout` (30 seconds by default). When the pool must open a connection, the connect is a part of this wait. Each host of the URL then has `connect_timeout` (10 seconds by default) for its TCP connection. See [Several Hosts in One URL](/perennial/configuration/remote-postgres/#several-hosts-in-one-url).
- **Statement:** it has a limit too. The wait for the connection and the statements after it have 30 seconds together, or `acquire_timeout` when that is longer. Then the library cancels a read, or a statement inside a transaction, which takes at most 10 seconds more. It never cancels a `COMMIT`, or a single statement that writes with no transaction around it: the call then gets a `Maybe...` outcome at the deadline (see [Result Handling](/perennial/concepts/result-handling/)).

With the defaults, a send whose last try has one such step takes at most 45 seconds: 5 for the repeats, 30 for the step and 10 for the cancel. Some tries have more steps, one after the other, each with these limits: the call reads the registration of the task or the version of the schema first, or the write needs a second way. The first call of a process also connects the app.

## Keys

`Once(key, keep=)` names one request of one task or workflow. The same key text of two definitions names two requests. A key has 1 to 255 bytes and no NUL character (`TEXT_HAS_NUL`).

A request is the input and the options of the call: the delay, the start bound or the deadline, the priority, the retention and the queue. While the run is open, and for `keep` after it ends, the same request gives the existing run: `AlreadySent(run)`. Another input or another option under the key gives `KeyConflict(run)`, and the run of the first request is untouched. Give the delay and the start bound as a `timedelta`: a `datetime` that the code computes from its clock is another request at each call. A repeat that the library makes inside one call, after a lost reply, is the same call with the same run id, so it answers `Sent(run)`. `keep=timedelta(0)` frees the key when the run ends. `Once.forever(key)` never frees it.

- The window of `keep` starts at each end of the run, also when the run failed, was cancelled or passed its deadline. Inside it no new run starts: the same request gives the ended run (`AlreadySent`), and another request gives `KeyConflict`. `AlreadySent` does not say that the run has ended: read it with `app.run_for_key(task, 'key-text')`.
- Choose the key by what it names:
  - One request, for example an idempotency header or the id of an event. Set `keep` to the time in which a repeat can come. The repeat gets the run of the first call, also a failed one.
  - A thing that your code may try again after a failure, for example an invitation. Put a round into the key: `Once(f'invite-{id}-{round}', keep=length)`. Store `round` with the thing, and raise it for each new try. A repeat in one round gives the run of that round.
  - "One open run at a time": `Once(key, keep=timedelta(0))`. Each end of the run frees the key, also a completed one.
- `app.rerun(run, reason=...)` makes a new run of a failed one, also inside the window. The key still names the first run.

A key is the safe way to send from code that may run twice: a retried HTTP request, a redelivered message, a restarted job.

## Run Limits

A task that names a `run_limit` takes a place when its run is sent. A delayed run, or a run of a caller transaction, takes its place when it arrives. With `WhenFull.REFUSE`, a send at a full limit gives `NotSent(RunLimitFull)` and writes nothing. A delayed or caller-transaction run that arrives at a full REFUSE limit ends `Cancelled(REFUSED_BY_RUN_LIMIT)`. With `WhenFull.WAIT`, the run waits for a place in arrival order, bounded by its start bound. `RunLimit.per_key(field=)` keeps one limit for each value of that input field.

## When the Reply Is Lost

A database call can lose its reply: the write may have committed. The call then gives `MaybeSent`, or `MaybeKeyedSent` when it had a key. The repair depends on the key.

- With a key, `MaybeKeyedSent.reason.retry` is `SAME_CALL_AGAIN`. Make the same call again, or call `app.repeat(maybe)`. The key makes both safe. The answer can also be `AlreadySent` or `KeyConflict`: the key can name the run of another call.
- Without a key, `retry` is `ONLY_AS_REPEAT`. Call `app.repeat(maybe)`. It uses the same run id as the first call, so it never writes a second run.
- `maybe.to_text()` stores the outcome, and `task.parse_lost_send(text)` reads back the text of a send with no key. `task.parse_lost_keyed_send(text)` reads back the text of a keyed send. Each refuses the text of the other with `TEXT_OF_ANOTHER_KIND`. The text holds the input: treat it as private data.
- While the database does not answer, `app.repeat` gives the same `Maybe` outcome again: the first call may still have written the run. Call `app.repeat` again later.
- `app.repeat` can give a `Maybe` outcome with `OUTCOME_UNKNOWABLE` when retention removed the record of the first call. Then reconcile by run ids.

Never answer `MaybeSent` by sending again with no key. That can write the run twice.

## Next Steps

- [Retrieving Results](/perennial/tasks/retrieving-results/)
- [Outcomes](/perennial/concepts/result-handling/)
- [Start a Workflow Once](/perennial/guides/start-workflow-once/)
