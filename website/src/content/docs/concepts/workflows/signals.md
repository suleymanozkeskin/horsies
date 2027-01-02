---
title: Signals
section: python
summary: Send typed messages to a running workflow, buffer them, match them by key, deduplicate them, answer them with a reply, and end a durable function with an end request.
related: [durable-functions, graphs, workflow-semantics, ../../guides/start-workflow-once]
tags: [signals, match_key, dedup_key, reply, signal_or_start, end request]
---

# Signals

A signal is a typed message that a program sends to a workflow run. A durable function takes a signal with a wait: `ctx.wait(Signal.arrival(...), until=...)`. A graph takes a signal with a `g.signal_wait(...)` node. A signal that arrives before the wait is stored in the buffer of the run and delivered when a wait asks for it.

## An Example

The program is a basket that collects items. Each item is a signal with a reply: the run answers with the number of the item. The run ends when it has three items, or ends cancelled when it receives an end request.

`basket.py`:

```python title="basket.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AsyncWorkflowContext,
    Definitions,
    EndRequest,
    Execution,
    First,
    Named,
    Ok,
    Signal,
    TimeReached,
    WorkflowResult,
)


@dataclass(frozen=True)
class BasketInput:
    basket_id: str
    size: int


@dataclass(frozen=True)
class ItemAck:
    position: int


@perennial.signal("add_item", buffer_limit=3, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class AddItem(Signal[ItemAck]):
    item: str


@perennial.durable_function(
    "basket",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    signals=(AddItem,),
)
async def basket(ctx: AsyncWorkflowContext, input: BasketInput) -> WorkflowResult[list[str]]:
    items: list[str] = []
    while len(items) < input.size:
        match await ctx.wait_first(
            Named("item", AddItem.arrival(match_key=input.basket_id)),
            Named("end_request", EndRequest.arrival()),
            until=timedelta(minutes=5),
        ):
            case First("item", received):
                items.append(received.payload.item)
                await ctx.reply(received, ItemAck(position=len(items)))
            case First("end_request", requested):
                return requested.end_run_cancelled()
            case TimeReached():
                break
    return Ok(items)


DEFINITIONS = Definitions(workflows=(basket,))
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker, WorkflowPolicy

from basket import DEFINITIONS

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
    AsyncPerennial,
    Cancelled,
    Completed,
    Database,
    Err,
    EarlierEndRequestKept,
    EndRequestRecorded,
    NotCompleted,
    Ok,
    Once,
    Replied,
    SignaledOpenRun,
    Signaled,
    SignalDelivery,
    StartedWithSignal,
    Started,
)

from basket import DEFINITIONS, AddItem, BasketInput, basket

WAIT = timedelta(seconds=30)


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        # signal_or_start: the key names the basket. The first call starts the run with the signal.
        key = Once("basket-b1", keep=timedelta(hours=1))
        input = BasketInput(basket_id="b1", size=3)
        match await app.signal_or_start(basket, input, AddItem("apple"), key=key, match_key="b1", dedup_key="apple-1"):
            case StartedWithSignal(run, sent):
                print("started with the first item")
            case other:
                raise SystemExit(f"signal_or_start: {other}")
        match await app.wait_reply(sent, max_wait=WAIT):
            case Replied(ack):
                print("reply: position", ack.position)
            case other:
                raise SystemExit(f"reply: {other}")

        # The same key again signals the open run.
        match await app.signal_or_start(basket, input, AddItem("pear"), key=key, match_key="b1", dedup_key="pear-1"):
            case SignaledOpenRun(_, sent):
                print("signalled the open run")
            case other:
                raise SystemExit(f"signal_or_start again: {other}")
        match await app.wait_reply(sent, max_wait=WAIT):
            case Replied(ack):
                print("reply: position", ack.position)
            case other:
                raise SystemExit(f"reply: {other}")

        # A dedup key: the same signal sent twice is stored once.
        match await app.signal(run, AddItem("plum"), match_key="b1", dedup_key="plum-1"):
            case Signaled(sent):
                print("delivery:", sent.delivery.value)
            case other:
                raise SystemExit(f"signal: {other}")
        match await app.signal(run, AddItem("plum"), match_key="b1", dedup_key="plum-1"):
            case Signaled(sent2):
                print("second delivery:", sent2.delivery.value)
                assert sent2.delivery is SignalDelivery.DUPLICATE
            case other:
                raise SystemExit(f"signal: {other}")

        match await app.wait(run, max_wait=WAIT):
            case Completed(items):
                print("basket:", items)
            case other:
                raise SystemExit(f"basket: {other}")

        # An end request: the run takes it with a wait and ends cancelled.
        match await app.start(basket, BasketInput(basket_id="b2", size=3)):
            case Started(second):
                pass
            case other:
                raise SystemExit(f"start: {other}")
        match await app.request_end(second, window=timedelta(minutes=1), reason="docs example"):
            case EndRequestRecorded() | EarlierEndRequestKept():
                print("end requested")
            case other:
                raise SystemExit(f"request_end: {other}")
        match await app.wait(second, max_wait=WAIT):
            case NotCompleted(Cancelled(code=code)):
                print("second basket:", code.value)
            case other:
                raise SystemExit(f"second basket: {other}")


asyncio.run(main())
```

```bash
perennial check app:app
perennial worker app:app
python producer.py
```

```text
check passed: 1 definitions, 0 builders
[DEFAULT] queue (workflow basket version 1): default (priority 50)
[DEFAULT] retention (workflow basket version 1): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
started with the first item
reply: position 1
signalled the open run
reply: position 2
delivery: DELIVERED
second delivery: DUPLICATE
basket: ['apple', 'pear', 'plum']
end requested
second basket: END_REQUEST_ACCEPTED_BY_CODE
```

## Declaring a Signal

`@perennial.signal(name, buffer_limit=, match_key=)` goes on a dataclass that extends `Signal`.

- `name` is the stored name of the signal.
- `buffer_limit` is the number of signals of this name that the buffer of one run holds before it refuses new ones (1 to 10,000). A workflow holds one limit per signal name: two limits for one name in one workflow are refused with `SIGNAL_BUFFER_LIMIT_CONFLICT`.
- `match_key` says whether each send and each wait of the signal gives a match key: `MatchKey.NOT_TAKEN` (the default) or `MatchKey.REQUIRED`. See [Match Keys](#match-keys).
- `Signal[R]` names the reply type `R`. `Signal` alone takes no reply.
- A definition lists the signals that it receives: `signals=(AddItem,)`. A signal that the version of the run does not declare is refused with `SIGNAL_NOT_DECLARED`, also when another version of the workflow declares it. While a move to another version waits, a signal of either version is accepted.

A graph takes only signals with no reply.

## Sending a Signal

`app.signal(run, payload, match_key=, dedup_key=)` writes a signal to a workflow run.

| Outcome | Meaning |
|---------|---------|
| `Signaled(sent)` | The signal committed. `sent.delivery` is `DELIVERED` (a wait took it), `BUFFERED` (stored until a wait takes it), or `DUPLICATE` (an earlier signal has the same dedup key, signal, match key and payload; nothing was written). |
| `NotSignaled(reason)` | Nothing was written. `RUN_ALREADY_ENDED`, `SIGNAL_REFUSED_WORKFLOW_RUN_ENDING`, `SIGNAL_BUFFER_FULL` (retry after the target changes), `SIGNAL_DEDUP_KEY_CONFLICT` (the key names another signal, match key or payload), and the reasons of every call. A payload that does not fit the fields of the signal gives `InvalidCall` with `PAYLOAD_REFUSED`. |
| `MaybeSignaled(reason)` | The reply of a signal with no `dedup_key` was lost. `retry` is `ONLY_AS_REPEAT`: call `app.repeat(maybe)`. |
| `MaybeKeyedSignaled(reason)` | The reply of a signal with a `dedup_key` was lost. `retry` is `SAME_CALL_AGAIN`: make the same call again, or call `app.repeat(maybe)`. |

A signal with a reply type goes only to a durable function. `Signaled(sent)` then carries a `SignalAwaitingReply[R]`.

## Match Keys

`match_key` selects the wait that takes a signal. A wait `AddItem.arrival(match_key="b1")` takes only a signal that was sent with `match_key="b1"`. One run can wait on many keys at once, so one run can serve many conversations.

The declaration of the signal says whether it takes a match key:

| `match_key` of `@perennial.signal` | Send and wait |
|----------------------------------|---------------|
| `MatchKey.NOT_TAKEN` (the default) | They give no match key. |
| `MatchKey.REQUIRED` | Each of them gives one. |

A send of the other form gives `NotSignaled(InvalidCall)`, and nothing is written: `SIGNAL_MATCH_KEY_MISSING` for a forgotten key, `SIGNAL_MATCH_KEY_NOT_TAKEN` for a key that the signal does not take. A wait of a durable function with the wrong form quarantines the run, and `perennial check` reports the same two codes for a graph.

Give each declaration of one signal name of a workflow the same rule, in all its versions. `perennial check` reports `SIGNAL_MATCH_KEY_RULE_CONFLICT` for two rules. For another rule in a new version, give the signal a new name while the old version stays declared.

A match key has 1 to 255 bytes. A send with a key of another size gives `NotSignaled(InvalidCall)` with `TEXT_SIZE_OUT_OF_RANGE`. `perennial check` reports `SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE` for such a key in a graph.

A key with a wrong text is not refused: the signal stays in the buffer. When the run ends, the event `SignalNotConsumedAtEndEvent` names the signal.

## Dedup Keys

`dedup_key` makes a send safe to repeat. A second send with the same dedup key, signal, match key and payload writes nothing and gives `delivery` `DUPLICATE`. When one of them differs, it gives `NotSignaled(SignalDedupKeyConflict)`.

## Replies

A body answers a received signal with `await ctx.reply(received, value)`, where `received` is the `SignalReceived` that a wait gave. A second reply to one signal is a defect (`PerennialDefect`).

The sender reads the answer with `app.wait_reply(sent, max_wait=)`:

| Answer | Meaning |
|--------|---------|
| `Replied(value)` | The run replied. |
| `ReplyNotComing(cause)` | The run ended and will not reply. `cause` is `SIGNAL_NOT_CONSUMED` (no wait took the signal) or `CONSUMED_WITH_NO_REPLY` (a wait took it and the run ended without a reply). |
| `StillOpen(state)` | `max_wait` passed. |
| `NotRead(reason)` | The wait could not read. A receiving run that is not in the database gives the reasons of every read of an absent run: `RunNotFound`, `RunNotFoundMayStillCommit`, `RunDroppedByRetention` or `RunDroppedOutsideRetention`. |

A durable body can wait for the reply of a signal that it sent with `ChangeOf.reply(sent)` as a member of `wait_first` or `wait_all`. An absent receiving run gives the same four reasons there. List the receiving durable function in `other_targets`: `perennial check` refuses the body when the list is empty (`WAIT_TARGETS_NOT_DECLARED`). A run that waits on a run whose definition is not listed is quarantined with `OBSERVED_RUN_NOT_IN_DEFINITIONS`.

## Start or Signal

`app.signal_or_start(workflow, input, payload, key=Once(...), match_key=, dedup_key=)` signals the open run that holds the key, or starts a new run with the key and the signal in one step. `dedup_key` is optional, as for `app.signal`. It decides how a lost reply is repaired: see `MaybeSignaledOrStarted` below.

| Outcome | Meaning |
|---------|---------|
| `StartedWithSignal(run, sent)` | No open run had the key. A run started with the signal. |
| `SignaledOpenRun(run, sent)` | The key named an open run. The signal went to it. The call does not compare its `input` with the input of that run. |
| `NotSignaledOrStarted(reason)` | The key run is ending (`KEY_RUN_ENDING`), the run ended inside the keep window (`KEY_RUN_ENDED_INSIDE_WINDOW`), or the key is kept for ever (`KEY_RUN_ENDED_KEY_KEPT_FOREVER`). It also gives `RunLimitFull`, `SignalBufferFull` and `SignalDedupKeyConflict`, and the reasons of every call. A refused call stores nothing, so its payload is lost. The window also counts after a failed run. When the next signal after an end must start a new run, give `Once(key, keep=timedelta(0))`. Of the three codes of the key, only `KEY_RUN_ENDING` is then left: it is short, so make the call again. With `keep=timedelta(0)`, send the signal with no `dedup_key=`. Then `app.repeat(maybe)` repairs a lost reply. With a dedup key the repair is the same call again, and after the end of the run that call starts a new run with the signal once more. |
| `MaybeSignaledOrStarted(reason)` | The reply was lost. With no `dedup_key`, `retry` is `ONLY_AS_REPEAT`: call `app.repeat(maybe)`. It answers what the first call did, `StartedWithSignal` or `SignaledOpenRun`, or it makes the call now. With a `dedup_key`, `retry` is `SAME_CALL_AGAIN`: make the same call again. After an applied first call it answers `SignaledOpenRun` with delivery `DUPLICATE`. This holds while the key refuses a new start: also when the run ends, and after its end inside the window of the key. After the window, the same call starts a new run, as a keyed start does. |

`maybe.to_text()` stores a `MaybeSignaledOrStarted` with no dedup key, and `perennial.parse_lost_call(text)` reads it back for `app.repeat`. One limit of `app.repeat`: the first call signaled a run, that run ended, its key window passed, and a later run took the key. A repeat of the outcome in the same process still finds the first signal. A repeat from the stored text cannot find it, and signals the later run.

## The End Request

`app.request_end(run, window=, reason=)` delivers one end request to a durable-function run. The request is not a signal: a graph cannot wait for it. A body takes it as a wait member: `EndRequest.arrival()`.

- `EndRequestRecorded` says that the request was recorded. A second request while one is open gives `EarlierEndRequestKept`.
- The body that takes the request decides. `requested.end_run_cancelled()` ends the run as cancelled with `END_REQUEST_ACCEPTED_BY_CODE`. A body can instead finish its work first. `requested.window_ends_at` is the end of the window.
- A run that is still open at the end of the window ends cancelled with `END_WINDOW_PASSED`.

A graph ends gracefully with `app.cancel(run, running_steps=RunningSteps.LET_RUNNING_STEPS_FINISH, reason=)`, plus an end hook.

## Next Steps

- [Durable Functions](/perennial/concepts/workflows/durable-functions/)
- [Graphs](/perennial/concepts/workflows/graphs/)
- [Start a Workflow Once](/perennial/guides/start-workflow-once/)
