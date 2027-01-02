---
title: Outcomes
section: python
summary: How every call of the client answers with a value, the three facts of a write (done, not done, maybe done), the reasons, and the repair of a lost reply.
related: [../tasks/sending-tasks, ../tasks/retrieving-results, ../tasks/error-handling, ../tasks/errors]
tags: [concepts, outcomes, reasons, Sent, NotSent, MaybeSent, retry]
---

# Outcomes

No call of the Perennial client raises for an expected failure. A call returns an outcome value. Only a defect in the code that calls Perennial, or an unrecoverable failure (for example corrupt stored bytes), raises `PerennialDefect`, with the subject and the cause. A library defect that ends a process prints its subject and cause.

## The Three Facts of a Write

A write is a send, a start, a signal, a rerun, a command or a schedule change. Its outcome states one of three facts:

| Fact | Outcome | Meaning |
|------|---------|---------|
| It happened | `Sent`, `Started`, `Signaled`, `Applied`, `Rerun`, `ScheduleCreated` | The write committed. The outcome carries the run or the result. |
| It did not happen | `NotSent`, `NotStarted`, `NotSignaled`, `NotApplied`, `NotRerun`, `ScheduleNotCreated` | Nothing was written, and nothing will be. The outcome carries a reason. |
| It may have happened | `MaybeSent`, `MaybeStarted`, `MaybeSignaled`, `MaybeRerun`, the same with a key (`MaybeKeyedSent`, ...), `MaybeApplied`, `MaybeScheduleCreated` | The reply was lost after every repeat inside `give_up_after`. The write may have committed. |

A `Maybe...` outcome is never a kind of `Not...`. The caller must handle the third fact: do not read it as a failure and do not read it as success.

Perennial does not cancel a commit that has no answer at its deadline. The commit can wait for a synchronous standby, and nobody reads the write before the standby has it, unless something outside Perennial ends the wait or the primary restarts (see [Replication and Failover](/perennial/concepts/guarantees/#replication-and-failover)). The outcome is then a `Maybe...` outcome, and the connection stays in its place of the pool until the server answers, or until the URL leads to another server. A single statement that writes follows the same rule: the call gets its outcome at the deadline, and the server ends a statement that still waits for a lock 40 s after its start (with the default settings, when the server has no shorter `statement_timeout`). Through a transaction pooler, `statement_timeout` of the server is that limit.

A read or a wait has its own pair: `Found` or `Completed` when the value exists, and `NotRead(reason)` when the call could not read. A wait adds `StillOpen(state)`: the time passed and the run is open.

Match every outcome, or test for the success: `if not isinstance(answer, Completed)`. A test for `NotCompleted` misses the declared errors of the task, because a declared error is an answer of its own.

## A Reason

Every `Not...` and `NotRead` outcome carries one reason. A reason has four facts:

| Fact | Type | Meaning |
|------|------|---------|
| `code` | a closed code enum | What failed. One code names one cause. |
| `retry` | `RetryCondition` | What must change before a second try can work. |
| `subject` | `ReasonSubject` | What the code is about: a field, a run, a definition. |
| `detail` | text | The cause in words, for a log. |

`match reason.retry` answers one question for every reason of every call:

| `retry` | Meaning |
|---------|---------|
| `AFTER_CALL_CHANGE` | The same call is refused again. Change the call or its input. |
| `NEVER` | The target is gone or the run ended. A second try never helps. |
| `AFTER_DEPLOYMENT_CHANGE` | The deployment is not ready: a registration, a grant, a schema or a setting. The same call can work after a change. |
| `LATER` | Nothing was written. The same call later can work with no other change. |
| `AFTER_TARGET_STATE_CHANGE` | The state of the target refuses the call now. |
| `ONLY_AS_REPEAT` | The write may have happened and the call had no key. Call `app.repeat(maybe)`. |
| `SAME_CALL_READS_THE_STATE` | A command, a schedule write or a schedule fire may have happened. The same call again is safe: its answer says which state it found. See [The Same Call Again](/perennial/tasks/errors/#the-same-call-again). |
| `SAME_CALL_AGAIN` | The write may have happened and the call had a key. The same call again is safe. `app.repeat(maybe)` is safe too, for a `MaybeKeyed...` outcome. |
| `RECONCILE_BY_IDS` | No call can tell whether the first call committed. Reconcile by the run ids. |
| `AFTER_CALLER_TRANSACTION_RESTART` | The caller transaction can only roll back. Run the whole transaction again. |

The reason classes are `InvalidCall`, `DeployError`, `TransientError`, `LostReply`, `OutcomeUnknowable`, `RunLimitFull`, `RunNotFound` and the rest of the list in [Errors Reference](/perennial/tasks/errors/). The first three carry a code from a closed set that belongs to the call.

## An Example

`tasks.py`:

```python title="tasks.py"
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Execution, Ok, TaskResult


@perennial.task("echo", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def echo(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    return Ok(input)


DEFINITIONS = Definitions(tasks=(echo,))
```

`app.py`:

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

`producer.py` makes one write that works and one that the call refuses, and prints what a reason carries:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Completed,
    Database,
    Err,
    MaybeSent,
    NotSent,
    NotRead,
    Ok,
    RetryCondition,
    Sent,
    StillOpen,
)

from tasks import DEFINITIONS, echo


def advice(retry: RetryCondition) -> str:
    match retry:
        case RetryCondition.AFTER_CALL_CHANGE:
            return "change the call"
        case RetryCondition.LATER:
            return "try the same call later"
        case _:
            return "see the table of retry conditions"


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.send(echo, "hello"):
            case Sent(run):
                print("sent:", run.task_name)
            case NotSent(reason):
                raise SystemExit(f"not sent: {reason.code}")
            case MaybeSent() as maybe:
                raise SystemExit(f"maybe sent, repair with app.repeat: {maybe.reason.retry}")

        match await app.wait(run, max_wait=timedelta(seconds=30)):
            case Completed(value):
                print("completed:", value)
            case StillOpen(state):
                raise SystemExit(f"still open: {state}")
            case NotRead(reason):
                raise SystemExit(f"not read: {reason.code}")
            case other:
                raise SystemExit(f"ended without a value: {other}")

        # Priority 0 is outside 1 to 100: the call is refused and nothing is written.
        match await app.send(echo, "hello", priority=0):
            case NotSent(reason):
                print("not sent:", reason.code.value, "|", reason.retry.value, "|", advice(reason.retry))
                print("subject:", reason.subject)
            case other:
                raise SystemExit(f"expected a refusal: {other}")


asyncio.run(main())
```

```bash
perennial check app:app
perennial worker app:app
python producer.py
```

```text
check passed: 1 definitions, 0 builders
[DEFAULT] queue (task echo): default (priority 50)
[DEFAULT] retry (task echo): none (at most one attempt)
[DEFAULT] retention (task echo): 7 days
[DEFAULT] cancel_grace (task echo): 5 s
[DEFAULT] output_limit (task echo): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
sent: echo
completed: hello
not sent: COUNT_OUT_OF_RANGE | AFTER_CALL_CHANGE | change the call
subject: ReasonSubject(call=<CallName.SEND: 'SEND'>, target=None)
```

## Rules for the Caller

- Match every outcome of a write. A call whose result is dropped hides the third fact.
- Never answer `MaybeSent` by sending again with no key. Use `app.repeat(maybe)`, or send with a key and repeat the same call. See [Sending Tasks](/perennial/tasks/sending-tasks/).
- A reason with `retry` `NEVER` or `AFTER_CALL_CHANGE` is a fact about the call or the target. Log it and stop.
- The `Maybe...` of a call stores with `to_text()` and reads back with the `parse_lost_*` method of the definition (`parse_lost_send`, `parse_lost_start`, and with a key `parse_lost_keyed_send`, `parse_lost_keyed_start`). A lost signal, `signal_or_start`, batch or rerun reads back with `perennial.parse_lost_call(text)`. The text holds the input of the call: treat it as private data. A method refuses the text of the other kind, with a key or with none, with `TEXT_OF_ANOTHER_KIND`. Only a lost reply has a text: a `Maybe...` with `OutcomeUnknowable` (from `app.repeat` and `app.held_answer`) has no `to_text()` for a type checker, and the call is a defect.

## Next Steps

- [Sending Tasks](/perennial/tasks/sending-tasks/)
- [Retrieving Results](/perennial/tasks/retrieving-results/)
- [Errors Reference](/perennial/tasks/errors/)
