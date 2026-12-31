---
title: First Durable Function
section: python
summary: Define a durable function that runs a task, waits for a signal or a time limit, and runs a second task, then run it on a worker and signal it.
related: [getting-started, first-graph, running-a-worker, ../concepts/workflows/workflow-semantics]
tags: [quickstart, durable function, signal, workflow, tutorial]
---

# First Durable Function

A durable function is a workflow that you write as an `async def` function. The body runs tasks, waits and branches with ordinary code. The run suspends at a wait and resumes at a later wake-up: a turn in which a worker moves the run forward. Every call on the context is recorded and replayed.

This page builds a signup. The function creates an account, waits at most two days for a confirmation signal, and sends a welcome message. The page assumes the setup of [Getting Started](/perennial/quick-start/getting-started/). Use a new folder with the setup of Getting Started, and stop the worker of the last page with Ctrl+C: this page writes its own `workflow.py`, `app.py` and `producer.py`.

## 1. Define the Signal, the Tasks and the Function

`workflow.py`:

```python title="workflow.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AsyncAttempt,
    AsyncWorkflowContext,
    Completed,
    Definitions,
    Err,
    Execution,
    NotCompleted,
    Ok,
    Signal,
    SignalReceived,
    TaskResult,
    TimeReached,
    WorkflowResult,
)


@dataclass(frozen=True)
class SignupInput:
    user_id: str
    email: str


@dataclass(frozen=True)
class Account:
    user_id: str


@dataclass(frozen=True)
class WelcomeInput:
    user_id: str
    email: str


@dataclass(frozen=True)
class SignupDone:
    user_id: str
    welcome_id: str


@perennial.signal("email_confirmed", buffer_limit=10, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class EmailConfirmed(Signal):
    token: str


class SignupExpired(perennial.Error, code="SIGNUP_EXPIRED"):
    user_id: str


CONFIRM_WINDOW = timedelta(days=2)


@perennial.task("create_account", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def create_account(attempt: AsyncAttempt, input: SignupInput) -> TaskResult[Account]:
    return Ok(Account(user_id=input.user_id))


@perennial.task("send_welcome", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def send_welcome(attempt: AsyncAttempt, input: WelcomeInput) -> TaskResult[str]:
    return Ok(f"welcome-{input.user_id}")


@perennial.durable_function(
    "signup",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(days=3)),
    signals=(EmailConfirmed,),
)
async def signup(ctx: AsyncWorkflowContext, input: SignupInput) -> WorkflowResult[SignupDone, SignupExpired]:
    match await ctx.run_step(create_account, input):
        case Completed(account):
            pass
        case NotCompleted() as failure:
            return failure

    match await ctx.wait(EmailConfirmed.arrival(match_key=input.user_id), until=CONFIRM_WINDOW):
        case SignalReceived():
            pass
        case TimeReached():
            return Err(SignupExpired(user_id=account.user_id))

    match await ctx.run_step(send_welcome, WelcomeInput(user_id=account.user_id, email=input.email)):
        case Completed(welcome_id):
            return Ok(SignupDone(user_id=account.user_id, welcome_id=welcome_id))
        case NotCompleted() as failure:
            return failure


DEFINITIONS = Definitions(tasks=(create_account, send_welcome), workflows=(signup,))
```

- `@perennial.durable_function` takes four required arguments: the name, `version`, `execution` and `deadline`. The deadline is `RunDeadline.after(timedelta)` or `RunDeadline.NO_DEADLINE`. `version` is from 1 to 32,767.
- `signals=(EmailConfirmed,)` declares the signals that the function receives. `@perennial.signal(name, buffer_limit=, match_key=)` declares a signal type. A signal is a dataclass. `buffer_limit` is from 1 to 10,000. `MatchKey.REQUIRED` says that each send and each wait gives a match key: a call with none is refused.
- `class SignupExpired(perennial.Error, code="SIGNUP_EXPIRED")` declares an error of the function. `WorkflowResult[SignupDone, SignupExpired]` is the contract of the run: a value of `SignupDone`, or the declared error.
- `ctx.run_step(task, input)` runs a task as a step and waits for its end. It returns `Completed(value)`, a declared error of the task, or a `NotCompleted`. The function returns a `NotCompleted` as it is. The run then ends as failed, and the step is the cause.
- `ctx.wait(EmailConfirmed.arrival(match_key=...), until=CONFIRM_WINDOW)` waits for the first of two events: a signal with the match key, or two days. It returns `SignalReceived()` or `TimeReached()`.
- Every call on the context is recorded and replayed. The body and every helper that it calls read no clock, randomness, file, network or database directly. Put such work in a task, or read it through the context (`await ctx.now()`). `perennial check` scans the body for direct reads.

## 2. Build the App

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, InvalidConfig, Ok, SharedAsyncProcesses, Worker, WorkflowPolicy

from workflow import DEFINITIONS

WORKER = Worker(
    "docs-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
    workflows=WorkflowPolicy(wake_up_crash_limit=3),
)


def build_app() -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    return AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
    )
```

```bash
uv run perennial check app:build_app
uv run perennial worker app:build_app
```

```text
check passed: 3 definitions, 0 builders
[DEFAULT] queue (task create_account): default (priority 50)
[DEFAULT] retry (task create_account): none (at most one attempt)
[DEFAULT] retention (task create_account): 7 days
[DEFAULT] cancel_grace (task create_account): 5 s
[DEFAULT] output_limit (task create_account): 1 GiB
[DEFAULT] queue (task send_welcome): default (priority 50)
[DEFAULT] retry (task send_welcome): none (at most one attempt)
[DEFAULT] retention (task send_welcome): 7 days
[DEFAULT] cancel_grace (task send_welcome): 5 s
[DEFAULT] output_limit (task send_welcome): 1 GiB
[DEFAULT] queue (workflow signup version 1): default (priority 50)
[DEFAULT] retention (workflow signup version 1): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
```

## 3. Start the Run and Send the Signal

`producer.py`:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Completed,
    Database,
    Err,
    MaybeSignaled,
    MaybeStarted,
    NotCompleted,
    NotRead,
    NotSignaled,
    NotStarted,
    Ok,
    Signaled,
    Started,
    StillOpen,
)

from workflow import DEFINITIONS, EmailConfirmed, SignupDone, SignupExpired, SignupInput, signup


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.start(signup, SignupInput(user_id="u-1", email="ada@example.test")):
            case Started(run):
                pass
            case NotStarted(reason):
                raise SystemExit(f"start refused ({reason.code}): {reason.detail}")
            case MaybeStarted() as maybe:
                raise SystemExit(f"start outcome unknown ({maybe.reason.code}): run {maybe.run.id.to_text()} may exist")

        match await app.signal(run, EmailConfirmed(token="t-1"), match_key="u-1"):
            case Signaled():
                pass
            case NotSignaled(reason):
                raise SystemExit(f"signal refused ({reason.code}): {reason.detail}")
            case MaybeSignaled(reason):
                raise SystemExit(f"signal outcome unknown ({reason.code})")

        match await app.wait(run, max_wait=timedelta(seconds=30)):
            case Completed(SignupDone(welcome_id=welcome_id)):
                print(welcome_id)
            case SignupExpired(user_id=user_id):
                raise SystemExit(f"signup of {user_id} expired")
            case NotCompleted(reason):
                raise SystemExit(f"the signup did not complete ({reason.code}): {reason.detail}")
            case StillOpen(state):
                raise SystemExit(f"the signup is still open: {state}")
            case NotRead(reason):
                raise SystemExit(f"wait refused ({reason.code}): {reason.detail}")


asyncio.run(main())
```

```bash
uv run python producer.py
```

```text
welcome-u-1
```

- `app.start` starts the run of a durable function or a graph.
- `app.signal(run, EmailConfirmed(...), match_key="u-1")` writes the signal to the run. `match_key` selects the wait that takes the signal: `arrival(match_key="u-1")`.
- `app.wait` returns the declared error of the function as itself: `SignupExpired(...)` is a case of the match.
- A signal with a reply type is answered with `ctx.reply`. The sender reads the answer with `app.wait_reply`. See [Replies](/perennial/concepts/workflows/signals/#replies).

## Next Steps

- [Running a Worker](/perennial/quick-start/running-a-worker/): the child processes of a worker.
- [Durable Functions](/perennial/concepts/workflows/durable-functions/): every call of a body, and the rules of a replay.
- [Signals](/perennial/concepts/workflows/signals/): match keys, dedup keys and replies.
- [Web UI Mount](/perennial/monitoring/web-ui-mount/): see your runs in a browser.
- [Deploy Checklist](/perennial/operations/deploy-checklist/): the settings to check before production.
- [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/): states and rules of a workflow run.
