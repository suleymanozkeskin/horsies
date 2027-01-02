---
title: Start a Workflow Once
section: python
summary: Use a key so that repeated starts for the same entity make one workflow run, and read which run holds a key.
related: [../concepts/workflows/graphs, ../concepts/workflows/durable-functions, ../concepts/workflows/signals, ../tasks/sending-tasks]
tags: [guides, workflows, keys, idempotency, start_keyed, signal_or_start]
---

# Start a Workflow Once

`app.start_keyed(workflow, input, key=Once(...))` starts a run once for one key. A second start with the same key, the same input and the same options (`priority`, `delay`, `deadline`, `retention`) makes no second run. It gives the first run. Another input or another option is refused with `KeyConflict`. Give `delay` as a `timedelta`: a `datetime` from the clock differs in each call.

## When to Use It

Use a key when more than one caller can start the same workflow for the same entity: a retried HTTP request, a redelivered event, or two producers that react to the same row. `app.start` has no key. Each call of it makes a new run.

A key is also the safe way to repair a lost reply. A keyed start that gives `MaybeKeyedStarted` is repaired by making the same call again.

## An Example

`onboarding.py` defines a graph that creates a profile and sends a welcome message. One run per customer is the rule.

```python title="onboarding.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AllOf,
    AsyncAttempt,
    Definitions,
    Execution,
    GraphBuilder,
    GraphEnd,
    Ok,
    TaskResult,
)


@dataclass(frozen=True)
class Customer:
    customer_id: str
    email: str


@dataclass(frozen=True)
class WelcomeInput:
    customer_id: str
    email: str


@perennial.task("create_profile", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def create_profile(attempt: AsyncAttempt, input: Customer) -> TaskResult[str]:
    return Ok(f"profile-{input.customer_id}")


@perennial.task("send_welcome", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def send_welcome(attempt: AsyncAttempt, input: WelcomeInput) -> TaskResult[str]:
    return Ok(f"welcome sent to {input.email}")


@perennial.graph(
    "onboard_customer",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    check_inputs=(Customer(customer_id="c-1", email="ada@example.test"),),
)
def onboard_customer(g: GraphBuilder, input: Customer) -> GraphEnd[str]:
    profile = g.task("profile", create_profile, input)
    welcome = g.task(
        "welcome",
        send_welcome,
        WelcomeInput(customer_id=input.customer_id, email=input.email),
        waits_for=AllOf(profile),
    )
    return g.end(output=welcome, completes_when=AllOf(welcome))


DEFINITIONS = Definitions(tasks=(create_profile, send_welcome), workflows=(onboard_customer,))
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker, WorkflowPolicy

from onboarding import DEFINITIONS

WORKER = Worker(
    "docs-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
    workflows=WorkflowPolicy(wake_up_crash_limit=3),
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
    AlreadyStarted,
    AsyncPerennial,
    Completed,
    Database,
    Err,
    Found,
    GraphRunRef,
    KeyConflict,
    KeyedRunEnded,
    KeyedRunOpen,
    MaybeKeyedStarted,
    NotStarted,
    NoRunForKey,
    Ok,
    Once,
    Started,
)

from onboarding import DEFINITIONS, Customer, onboard_customer

WAIT = timedelta(seconds=30)


async def start_once(app: AsyncPerennial, customer: Customer) -> GraphRunRef[Customer, str]:
    """One run per customer. A keyed start is safe to repeat: after a lost reply, the same call again is the repair."""
    key = Once(f"onboard-{customer.customer_id}", keep=timedelta(days=1))
    for _ in range(2):
        match await app.start_keyed(onboard_customer, customer, key=key):
            case Started(run):
                print("started a new run")
                return run
            case AlreadyStarted(run):
                print("the key names the run of an earlier start")
                return run
            case KeyConflict(existing):
                raise SystemExit(f"the key names a run that another request made: {existing.id.to_text()}")
            case NotStarted(reason):
                raise SystemExit(f"start refused ({reason.code}, retry {reason.retry}): {reason.detail}")
            case MaybeKeyedStarted():
                continue
    raise SystemExit("the reply of the start was lost twice")


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        customer = Customer(customer_id="c-1", email="ada@example.test")
        run = await start_once(app, customer)
        same = await start_once(app, customer)
        print("same run:", run.id.to_text() == same.id.to_text())

        # Another request under the same key is a conflict, and the first run is untouched.
        key = Once("onboard-c-1", keep=timedelta(days=1))
        match await app.start_keyed(onboard_customer, Customer("c-1", "other@example.test"), key=key):
            case KeyConflict():
                print("another input under the key: KeyConflict")
            case other:
                raise SystemExit(f"expected a conflict: {other}")

        match await app.wait(run, max_wait=WAIT):
            case Completed(text):
                print("run completed:", text)
            case other:
                raise SystemExit(f"wait: {other}")

        # The key outlives the run for `keep`. A start inside the window names the ended run.
        again = await start_once(app, customer)
        print("same run after the end:", run.id.to_text() == again.id.to_text())

        # Read which run holds a key.
        match await app.run_for_key(onboard_customer, "onboard-c-1"):
            case Found(KeyedRunEnded(end=end)):
                print("key holds an ended run:", end.value)
            case Found(KeyedRunOpen()):
                print("key holds an open run")
            case NoRunForKey():
                print("no run for the key")
            case other:
                raise SystemExit(f"run_for_key: {other}")


asyncio.run(main())
```

```bash
perennial check app:app
perennial worker app:app
python producer.py
```

```text
check passed: 3 definitions, 1 builders
[DEFAULT] queue (task create_profile): default (priority 50)
[DEFAULT] retry (task create_profile): none (at most one attempt)
[DEFAULT] retention (task create_profile): 7 days
[DEFAULT] cancel_grace (task create_profile): 5 s
[DEFAULT] output_limit (task create_profile): 1 GiB
[DEFAULT] queue (task send_welcome): default (priority 50)
[DEFAULT] retry (task send_welcome): none (at most one attempt)
[DEFAULT] retention (task send_welcome): 7 days
[DEFAULT] cancel_grace (task send_welcome): 5 s
[DEFAULT] output_limit (task send_welcome): 1 GiB
[DEFAULT] queue (workflow onboard_customer version 1): default (priority 50)
[DEFAULT] retention (workflow onboard_customer version 1): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
started a new run
the key names the run of an earlier start
same run: True
another input under the key: KeyConflict
run completed: welcome sent to ada@example.test
the key names the run of an earlier start
same run after the end: True
key holds an ended run: COMPLETED
```

## The Key

`Once(key, keep=)` has two parts.

- `key` is text of 1 to 255 bytes. Build it from the entity: `onboard-{customer_id}`. Perennial does not know your entity. It knows the name of the workflow and the key, so the same text on another workflow names another request.
- `keep` is how long the key stays after the run ends. While the run is open, and for `keep` after its end, the same request gives the existing run (`AlreadyStarted(run)`), and another request gives `KeyConflict`. A repeat that the library makes inside one call, after a lost reply, is the same call with the same run id, so it answers `Started`. `keep=timedelta(0)` frees the key when the run ends: a start after the end makes a new run. `Once.forever(key)` never frees it.
- The window of `keep` starts at each end of the run, also when the run failed, was cancelled or passed its deadline. Inside it no new run starts: the same request gives the ended run (`AlreadyStarted`), and another request gives `KeyConflict`. `AlreadyStarted` does not say that the run has ended: read it with `app.run_for_key(workflow, 'key-text')`.
- Choose the key by what it names:
  - One request, for example an idempotency header or the id of an event. Set `keep` to the time in which a repeat can come. The repeat gets the run of the first call, also a failed one.
  - A thing that your code may try again after a failure, for example an invitation. Put a round into the key: `Once(f'invite-{id}-{round}', keep=length)`. Store `round` with the thing, and raise it for each new try. A repeat in one round gives the run of that round.
  - "One open run at a time": `Once(key, keep=timedelta(0))`. Each end of the run frees the key, also a completed one.
- `app.rerun(run, reason=...)` makes a new run of a failed one, also inside the window. The key still names the first run.

The key names a run for `keep` after the end, so a repeat of an old request is still answered with the old run. After that, the key is free.

## The Outcomes

| Outcome | Meaning |
|---------|---------|
| `Started(run)` | A new run started. |
| `AlreadyStarted(run)` | The key named the run of an earlier equal start. Nothing was written. |
| `KeyConflict(run)` | The key names a run that another request made. `run` is that run. |
| `NotStarted(reason)` | Nothing was started. `RunLimitFull`, a refused call, a deployment cause or a transient cause. |
| `MaybeKeyedStarted(reason)` | The reply was lost. `retry` is `SAME_CALL_AGAIN`: make the same call again, or call `app.repeat(maybe)`. |

## Read the Run of a Key

`app.run_for_key(workflow, key_text)` reads which run holds a key. `Found(KeyedRunOpen(run))` is an open run. `Found(KeyedRunEnded(run, end))` is an ended run inside its keep window. `NoRunForKey()` means that the key was never used or is past its keep window.

## Start or Signal

A workflow that takes signals can be addressed by one call: `app.signal_or_start(workflow, input, payload, key=Once(...))` signals the open run of the key, or starts a new run with the signal. See [Signals](/perennial/concepts/workflows/signals/#start-or-signal).

## Batches

`app.start_batch(workflow, items)` starts 1 to 1,000 runs with no key in one transaction. An item is `StartItem(input, ...)`. The options of an item are in [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/#starts).

`app.start_batch_keyed(workflow, items)` starts 1 to 1,000 keyed items in one transaction. An item is `KeyedStartItem(input, key=Once(...))`. `KeyedBatchStarted(answers)` has one `Started` or `AlreadyStarted` per item. A key that repeats inside one batch is refused with `KEY_REPEATED_IN_BATCH`. A key conflict refuses the whole batch with `NotStarted(BatchItemKeyConflict)`: `item` is the index of the item, from 0, and `existing` is the run that the key names.

## Next Steps

- [Graphs](/perennial/concepts/workflows/graphs/)
- [Signals](/perennial/concepts/workflows/signals/)
- [Sending Tasks](/perennial/tasks/sending-tasks/)
