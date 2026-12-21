# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Helpers of the mode-mix scenarios (MIX-...): faults placed by the pid that a body recorded, the order of the events
of a run that ends while a thread body runs, and the waits that bind them. New file: it changes no shared helper."""

from __future__ import annotations

import os
import signal
from datetime import datetime, timedelta
from typing import Any, Final, cast, overload

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import WorkerProcess, wait_until, when_range_open

REAPER_PASS_INTERVAL: Final = timedelta(seconds=30)
"""The default check_interval of a worker's recovery pass (as in test_composition)."""

RECOVERY_BOUND: Final = timedelta(seconds=4) + 2 * REAPER_PASS_INTERVAL + timedelta(seconds=30)
"""From a worker kill to the end of the recovery: the death span (4 s), two reaper passes, and the boot of a worker."""

STEP_BOUND: Final = timedelta(seconds=60)
"""How long a gated body, a step or a state change may take to show on a loaded machine."""

LOOP_BLOCK_BOUND: Final = timedelta(seconds=120)
"""From the start of a blocking body to the end of the run that the blocked loop slowed: the block, the kill of the
shared child, the retry."""


@overload
async def start_run[In, T, E](
    app: horsies.AsyncHorsies, workflow: horsies.DurableFunction[In, T, E], value: In, **options: Any
) -> horsies.DurableRunRef[In, T, E]: ...


@overload
async def start_run[In, T](
    app: horsies.AsyncHorsies, workflow: horsies.Graph[In, T], value: In, **options: Any
) -> horsies.GraphRunRef[In, T]: ...


async def start_run(
    app: horsies.AsyncHorsies,
    workflow: horsies.DurableFunction[object, object, object] | horsies.Graph[object, object],
    value: object,  # SAFETY: the overloads of start_run tie the workflow kind and the input type to the returned ref; the implementation starts whichever kind and input the caller gives
    **options: Any,
) -> horsies.AnyWorkflowRunRef:
    """Start a workflow run (the ID_RANGE_NOT_OPEN of a fresh database is retried); gives its ref."""

    async def start_once() -> horsies.StartOutcome[horsies.AnyWorkflowRunRef]:
        # SAFETY: the overloads of start_run tie the workflow kind and its input to the returned ref; app.start starts whichever kind the caller gives
        return cast(
            'horsies.StartOutcome[horsies.AnyWorkflowRunRef]',
            await app.start(workflow, value, **options),  # pyright: ignore[reportCallIssue]  # SAFETY: the overloads of start_run tie the workflow kind and its input to the returned ref; app.start starts whichever kind the caller gives
        )

    started = await when_range_open(start_once)
    assert isinstance(started, horsies.Started), started
    return started.run


async def send_task[In, T, E](
    app: horsies.AsyncHorsies, task: horsies.Task[In, T, E], value: In
) -> horsies.TaskRunRef[In, T, E]:
    """Send `value` to `task`; gives the ref of the run that the send made."""

    async def send_once() -> horsies.SendOutcome[horsies.TaskRunRef[In, T, E]]:
        return await app.send(task, value)

    sent = await when_range_open(send_once)
    assert isinstance(sent, horsies.Sent), sent
    return sent.run


async def wait_body_starts(url: str, body: str, key: str, count: int) -> list[ledger.BodyStart]:
    """Wait until the body `body` has started `count` times for `key`; gives those starts."""

    async def read() -> list[ledger.BodyStart] | None:
        starts = [s for s in ledger.body_starts(url, body) if s.key == key]
        return starts if len(starts) >= count else None

    return await wait_until(read, bound=STEP_BOUND, what=f'{count} starts of {body} {key}')


async def wait_effect(url: str, effect: str, key: str) -> None:
    async def read() -> bool | None:
        return True if any(e.effect == effect and e.key == key for e in ledger.effects(url)) else None

    await wait_until(read, bound=STEP_BOUND, what=f'the effect {effect} {key}')


def kill_child(worker: WorkerProcess, pid: int) -> None:
    """SIGKILL the child process `pid` of `worker` (a pid that a body recorded). It must be a child of this worker's
    tree, and not the worker itself: the harness never signals a process that it did not start."""
    members = {p.pid for p in worker.descendants()}
    assert pid in members, f'pid {pid} is not a child of worker {worker.name} (children {sorted(members)})'
    assert pid != worker.pid
    os.kill(pid, signal.SIGKILL)


async def task_step_run[In, T, E](
    app: horsies.AsyncHorsies, root: horsies.AnyWorkflowRunRef, number: int, task: horsies.Task[In, T, E]
) -> horsies.TaskRunRef[In, T, E]:
    """The task run of the step `number` of `root`, once the step made it."""

    async def read() -> horsies.TaskRunId | None:
        return await inv.step_run_id(app, root, number, task)

    return task.ref(await wait_until(read, bound=STEP_BOUND, what=f'the run of step {number} of {root.id}'))


def attempt_end_time(attempt: horsies.AttemptFacts) -> datetime:
    """The time at which an ended attempt ended (every end variant carries it)."""
    assert isinstance(attempt, horsies.AttemptEnded), attempt
    return attempt.end.ended_at


async def wait_state_change(
    app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, state: horsies.WorkflowRunStateCode, cause: horsies.StateChangeCause
) -> datetime:
    """Wait until the history of `run` holds the state change to `state` for `cause`; gives its time."""

    async def read() -> datetime | None:
        return state_change_time(await inv.history(app, run), state, cause)

    return await wait_until(read, bound=STEP_BOUND, what=f'{run.id} state {state.value} by {cause.value}')


def state_change_time(
    events: inv.HistoryEvents, state: horsies.WorkflowRunStateCode, cause: horsies.StateChangeCause
) -> datetime | None:
    for at, event in events:
        if isinstance(event, horsies.WorkflowRunStateChangedEvent) and event.state is state and event.cause is cause:
            return at
    return None


def end_event_time(events: inv.HistoryEvents) -> datetime:
    ends = [at for at, event in events if isinstance(event, horsies.WorkflowRunEndedEvent)]
    assert len(ends) == 1, f'{len(ends)} end events'
    return ends[0]


def effect_time(url: str, effect: str, key: str) -> datetime:
    times = ledger.effect_times(url, effect)
    assert key in times, f'effect {effect} {key} was not applied: {sorted(times)}'
    return times[key]


async def wait_not_ended(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef) -> None:
    """The run has not ended now: its outcome is not yet readable."""
    waited = await app.wait(run, max_wait=timedelta(0))
    assert isinstance(waited, horsies.StillOpen), f'{run.id} ended while a thread body still runs: {waited}'


def lost_wake_up_codes(events: inv.HistoryEvents) -> list[horsies.WakeUpEndCode]:
    """The codes of the wake-ups of a run that ended in a loss (not SUSPENDED, RE_ARMED, YIELDED or ended runs)."""
    kept = {
        horsies.WakeUpEndCode.WORKER_LOST, horsies.WakeUpEndCode.LOST_WITH_SHARED_CHILD_PROCESS,
        horsies.WakeUpEndCode.KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP, horsies.WakeUpEndCode.BLOCKED_SHARED_EVENT_LOOP,
        horsies.WakeUpEndCode.CRASHED_ALONE_IN_FRESH_CHILD_PROCESS, horsies.WakeUpEndCode.STUCK_CHILD_KILLED,
    }
    return [e.ended_how for e in inv.events_of(events, horsies.WakeUpEndedEvent) if e.ended_how in kept]
