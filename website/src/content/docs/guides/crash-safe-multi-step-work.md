---
title: Crash-Safe Multi-Step Work
section: python
summary: Put each effect of a multi-step job in its own recorded step, key every effect by the operation key, and let a replacement worker finish the run after a crash.
related: [../concepts/workflows/durable-functions, ../concepts/workflows/graphs, ../tasks/retry-policy, ../concepts/fencing-token, start-workflow-once]
tags: [guides, durable function, crash recovery, retry, operation_key, idempotency]
---

# Crash-Safe Multi-Step Work

A job with several effects (a reservation, a charge, a message) must survive the loss of a worker between two effects. Two facts make it safe:

1. A workflow records each step that has ended. A replacement worker does not run a recorded step again.
2. A step that was in flight when the worker died runs again when its retry policy lists `PROCESS_LOSS_CODES`, with the **same operation key**. The outside system keeps one effect per key.

The first fact is the job of the engine. The second fact is the job of the task body.

A write to your own tables in the Perennial database needs no key. A [database step](/perennial/concepts/workflows/durable-functions/#database-steps) commits it together with the record of the step.

## Why One Task Is Not Enough

An attempt of a task runs its body from the first line. A task that makes three effects in one body, and loses its process after the second, runs all three again in the next attempt (with a retry policy that allows one). The first two effects repeat unless each one is keyed. With one task per effect, the engine runs again only the effect that was in flight.

## An Example

`steps.py` has one task, `do_step`, and a durable function, `checkout_flow`, that runs it for three steps: `reserve`, `charge` and `notify`. The task writes a line to a file for each call: the file stands for an outside system. A real system keeps one effect per `operation_key`. The task `charge` waits eight seconds, so that the example can stop the worker while the step runs.

```python title="steps.py"
import asyncio
import os
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    PROCESS_LOSS_CODES,
    AsyncAttempt,
    AsyncWorkflowContext,
    Completed,
    Definitions,
    Execution,
    NotCompleted,
    Ok,
    Retry,
    TaskResult,
    WorkflowResult,
)

EFFECTS_FILE = os.environ.get("EFFECTS_FILE", "effects.log")

# A task is run again after a lost process, so each effect is keyed by the operation key of its run.
RETRY_AFTER_LOSS = Retry.fixed(max_attempts=3, delay=timedelta(seconds=1), on=PROCESS_LOSS_CODES)


@dataclass(frozen=True)
class OrderInput:
    order_id: str


@dataclass(frozen=True)
class StepInput:
    order_id: str
    step: str


def write_effect(attempt: AsyncAttempt, input: StepInput) -> None:
    """The outside system of the example: a line per call. A real system keeps one effect per operation key."""
    with open(EFFECTS_FILE, "a", encoding="utf-8") as effects:
        effects.write(f"{input.step} {input.order_id} key={attempt.operation_key} attempt={attempt.number}\n")


@perennial.task("do_step", execution=Execution.SHARED, timeout=timedelta(seconds=60), retry=RETRY_AFTER_LOSS)
async def do_step(attempt: AsyncAttempt, input: StepInput) -> TaskResult[str]:
    write_effect(attempt, input)
    if input.step == "charge":
        await asyncio.sleep(8)  # the window in which the example stops the worker
    return Ok(f"{input.step} done")


@perennial.durable_function("checkout_flow", version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)))
async def checkout_flow(ctx: AsyncWorkflowContext, input: OrderInput) -> WorkflowResult[list[str]]:
    done: list[str] = []
    for step in ("reserve", "charge", "notify"):
        match await ctx.run_step(do_step, StepInput(order_id=input.order_id, step=step)):
            case Completed(text):
                done.append(text)
            case NotCompleted() as failure:
                return failure
    return Ok(done)


DEFINITIONS = Definitions(tasks=(do_step,), workflows=(checkout_flow,))
```

The worker sets short timing values, so that the replacement worker takes over in seconds instead of minutes. See [Timing](#timing).

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker, WorkflowPolicy

from steps import DEFINITIONS

WORKER = Worker(
    "docs-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
    workflows=WorkflowPolicy(wake_up_crash_limit=3),
    claim_lease=timedelta(seconds=5),
    beat_interval=timedelta(seconds=1),
    self_stop_after=timedelta(seconds=4),
    liveness_margin=timedelta(seconds=2),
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

`producer.py` starts the run and waits for its end:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from perennial import AsyncPerennial, Completed, Database, Err, NotCompleted, Ok, Started

from steps import DEFINITIONS, OrderInput, checkout_flow


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.start(checkout_flow, OrderInput(order_id="o-1")):
            case Started(run):
                print("started", run.id.to_text(), flush=True)
            case other:
                raise SystemExit(f"start refused: {other}")
        match await app.wait(run, max_wait=timedelta(minutes=3)):
            case Completed(done):
                print("completed:", done)
            case NotCompleted(reason):
                raise SystemExit(f"failed ({reason.code})")
            case other:
                raise SystemExit(f"wait: {other}")


asyncio.run(main())
```

Run the worker and the producer. When `effects.log` shows the line of `charge`, kill the worker with `SIGKILL`, and start a second worker:

```bash
export EFFECTS_FILE=$PWD/effects.log
perennial worker app:app &          # worker A
python producer.py &              # starts the run
kill -9 <pid of worker A>         # while the step charge runs
perennial worker app:app            # worker B takes over
```

```text
started wr_AQIBool7k4ZwAIdo2tdB6mnGzTRvfA
completed: ['reserve done', 'charge done', 'notify done']
```

The file shows what each step did:

```text
reserve o-1 key=01a2897b-9386-8300-b90a-7bba22342436 attempt=1
charge o-1 key=01a2897b-9386-8b23-acc7-32a2378e14a8 attempt=1
charge o-1 key=01a2897b-9386-8b23-acc7-32a2378e14a8 attempt=2
notify o-1 key=01a2897b-9386-816c-99c2-3c2c07091496 attempt=1
```

- `reserve` ran once. The record of the run held it, so the replacement worker did not run it again.
- `charge` ran twice, with the **same key**. Attempt 1 died with worker A. Attempt 2 ran on worker B. An outside system that keeps one effect per key does one charge.
- `notify` ran once.

The keys differ between steps and are equal between the attempts of one step.

## The Rules

- Run each effect as its own step: `ctx.run_step(task, input)` in a durable function, or one node per effect in a graph.
- Give the outside system `attempt.operation_key` as its equality key. Never make your own key from the time or from a counter.
- Give a step that must survive a lost process a retry policy that lists `PROCESS_LOSS_CODES`. A policy that does not list these codes ends the step as failed. See [Retry Policy](/perennial/tasks/retry-policy/).
- Pass `attempt.fencing_token` to a store that refuses a write with a lower token, when a slow attempt that lost its claim could write after the new attempt. See [Fencing Token](/perennial/concepts/fencing-token/).
- Keep the decisions of the run in the body, and the effects in the tasks. The body reads no clock and no outside state ([Durable Functions](/perennial/concepts/workflows/durable-functions/#the-rules-of-the-body)).

## What a Crash Does to the Run

| What was lost | What happens |
|---------------|--------------|
| A step that had ended | Nothing. The record holds its outcome. |
| A step in flight | The attempt ends with a process-loss code. The retry policy decides: with `PROCESS_LOSS_CODES` in `on`, a new attempt runs on a live worker with the same operation key. |
| The end of a step, in a failover that lost commits | An attempt that the database shows as begun, and that its living worker does not hold, ends with `ATTEMPT_LOST_NOT_HELD_BY_WORKER`. `PROCESS_LOSS_CODES` does not list this code, so the step fails unless its retry policy names the code. Restart the workers after such a failover. |
| The wake-up of the workflow | The next wake-up replays the record and goes on. |
| A run whose own code ends its wake-ups `wake_up_crash_limit` times, with no wake-up between them that ran well | It is quarantined with `WAKE_UP_CRASH_LIMIT_REACHED`. An operator decides. A refused statement and a stored row that breaks its contract count too. A stop, a lost worker and a database failure that can clear do not count. See [What Counts Toward the Crash Limit](/perennial/workers/worker-architecture/#what-counts-toward-the-crash-limit). |

A graph behaves the same way: each node is a recorded step. The retry policy of its task decides whether a node that was in flight runs again.

## Timing

These settings of `Worker` set how fast a lost worker is noticed.

| Parameter | Default | Bounds | Meaning |
|-----------|---------|--------|---------|
| `claim_lease` | 60 s | 1 s to 1 h | The expiry of a claim. |
| `beat_interval` | 30 s | 1 s to 2 min | The cadence of the heartbeat. |
| `self_stop_after` | 120 s | 2 s to 1 h | The time after which a worker that cannot beat stops itself. |
| `liveness_margin` | 30 s | 1 s to 10 min | The grace of the reaper beyond `self_stop_after`. |

The example uses 5 s, 1 s, 4 s and 2 s. The defaults are slower and safer for a loaded database. See [Heartbeats and Recovery](/perennial/workers/heartbeats-recovery/).

## Next Steps

- [Retry Policy](/perennial/tasks/retry-policy/)
- [Durable Functions](/perennial/concepts/workflows/durable-functions/)
- [Start a Workflow Once](/perennial/guides/start-workflow-once/)
