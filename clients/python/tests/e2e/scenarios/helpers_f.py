# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Shared reads and waits of the scenarios of group f (CTL-02 to CTL-07, SIG-02 to SIG-05).

New module: it changes no shared helper (`harness.py`, `ledger.py`, `invariants.py`, `helpers_a.py`, `mix.py`).
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Final, cast, overload

import perennial

import perennial.sets
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import wait_until, when_range_open

STEP_BOUND: Final = timedelta(seconds=60)
"""How long a gated step, a node, a state change or a run end may take to show on a loaded machine."""


@overload
async def start_workflow[In, T, E](
    app: perennial.AsyncPerennial,
    workflow: perennial.DurableFunction[In, T, E],
    value: In,
    *,
    deadline: timedelta | None = None,
    delay: timedelta | datetime | None = None,
    priority: int | None = None,
    retention: perennial.Retention | None = None,
) -> perennial.DurableRunRef[In, T, E]: ...


@overload
async def start_workflow[In, T](
    app: perennial.AsyncPerennial,
    workflow: perennial.Graph[In, T],
    value: In,
    *,
    deadline: timedelta | None = None,
    delay: timedelta | datetime | None = None,
    priority: int | None = None,
    retention: perennial.Retention | None = None,
) -> perennial.GraphRunRef[In, T]: ...


async def start_workflow(
    app: perennial.AsyncPerennial,
    workflow: perennial.DurableFunction[object, object, object] | perennial.Graph[object, object],
    value: object,  # SAFETY: the overloads of start_workflow tie the workflow kind and the input type to the returned ref; the implementation starts whichever kind and input the caller gives
    *,
    deadline: timedelta | None = None,
    delay: timedelta | datetime | None = None,
    priority: int | None = None,
    retention: perennial.Retention | None = None,
) -> perennial.AnyWorkflowRunRef:
    """Start a workflow run (the transient ID_RANGE_NOT_OPEN of a fresh database is retried); gives its ref."""

    given_deadline: dict[str, timedelta] = {} if deadline is None else {'deadline': deadline}

    async def start_once() -> perennial.sets.StartOutcome[perennial.AnyWorkflowRunRef]:
        # SAFETY: the overloads of start_workflow tie the workflow kind and its input to the returned ref; app.start starts whichever kind the caller gives
        return cast(
            'perennial.sets.StartOutcome[perennial.AnyWorkflowRunRef]',
            await app.start(  # pyright: ignore[reportCallIssue]  # SAFETY: the overloads of start_workflow tie the workflow kind and its input to the returned ref; app.start starts whichever kind the caller gives
                workflow, value, delay=delay, priority=priority, retention=retention, **given_deadline
            ),
        )

    started = await when_range_open(start_once)
    assert isinstance(started, perennial.Started), started
    return started.run


async def wait_state(app: perennial.AsyncPerennial, run: perennial.AnyRunRef, wanted: object, what: str) -> None:  # SAFETY: `wanted` is the state that the run must reach, a state class or a state code of any kind
    """Wait until the state of `run` equals `wanted`."""

    async def read() -> bool | None:
        state = await app.state(run)
        assert isinstance(state, perennial.Found), state
        return True if state.value.state == wanted else None

    await wait_until(read, bound=STEP_BOUND, what=what)


async def wait_end(
    app: perennial.AsyncPerennial, run: perennial.AnyRunRef, *, bound: timedelta = STEP_BOUND
) -> perennial.sets.TaskWaitOutcome[object, object] | perennial.sets.DurableWaitOutcome[object, object] | perennial.sets.GraphWaitOutcome[object]:
    """The outcome of a run that must end within `bound`; a run that stays open fails with its description."""
    outcome = await app.wait(run, max_wait=bound)
    if isinstance(outcome, perennial.StillOpen):
        state = await app.state(run)
        raise AssertionError(f'run {run.id} did not end within {bound}: {state}')
    return outcome


@overload
async def child_ref[In, T, E](
    app: perennial.AsyncPerennial, parent: perennial.AnyWorkflowRunRef, number: int | str, definition: perennial.Task[In, T, E]
) -> perennial.TaskRunRef[In, T, E]: ...


@overload
async def child_ref[In, T, E](
    app: perennial.AsyncPerennial, parent: perennial.AnyWorkflowRunRef, number: int | str, definition: perennial.DurableFunction[In, T, E]
) -> perennial.DurableRunRef[In, T, E]: ...


@overload
async def child_ref[In, T](
    app: perennial.AsyncPerennial, parent: perennial.AnyWorkflowRunRef, number: int | str, definition: perennial.Graph[In, T]
) -> perennial.GraphRunRef[In, T]: ...


async def child_ref(
    app: perennial.AsyncPerennial,
    parent: perennial.AnyWorkflowRunRef,
    number: int | str,
    definition: Any,  # SAFETY: the overloads of child_ref tie the definition kind to the returned ref; this implementation runs the step read for whichever definition kind the caller gives
) -> perennial.AnyTaskRunRef | perennial.AnyWorkflowRunRef:
    """The ref of the child run that step `number` (or node) of `parent` made, once it made it."""

    async def read() -> perennial.TaskRunId | perennial.WorkflowRunId | None:
        return await inv.step_run_id(app, parent, number, definition)

    made = await wait_until(read, bound=STEP_BOUND, what=f'the run of step {number} of {parent.id}')
    return inv.ref_of_definition(definition, made)


@overload
async def sent_ref[In, T, E](
    app: perennial.AsyncPerennial, parent: perennial.AnyWorkflowRunRef, number: int, definition: perennial.Task[In, T, E]
) -> perennial.TaskRunRef[In, T, E]: ...


@overload
async def sent_ref[In, T, E](
    app: perennial.AsyncPerennial, parent: perennial.AnyWorkflowRunRef, number: int, definition: perennial.DurableFunction[In, T, E]
) -> perennial.DurableRunRef[In, T, E]: ...


@overload
async def sent_ref[In, T](
    app: perennial.AsyncPerennial, parent: perennial.AnyWorkflowRunRef, number: int, definition: perennial.Graph[In, T]
) -> perennial.GraphRunRef[In, T]: ...


async def sent_ref(
    app: perennial.AsyncPerennial,
    parent: perennial.AnyWorkflowRunRef,
    number: int,
    definition: Any,  # SAFETY: the overloads of sent_ref tie the definition kind to the returned ref; this implementation makes the ref of whichever definition kind the caller gave
) -> perennial.AnyTaskRunRef | perennial.AnyWorkflowRunRef:
    """The ref of the run that the send or the start step `number` of `parent` made, once the step is recorded. The
    step runs no definition, so `app.step` refuses it: the list of the steps gives its run."""

    async def read() -> perennial.StepFacts | None:
        return next((facts for facts in await inv.steps(app, parent) if facts.number == number), None)

    facts = await wait_until(read, bound=STEP_BOUND, what=f'step {number} of {parent.id}')
    return inv.ref_of_definition(definition, inv.step_has_run(facts).run_id)


async def wait_body_started(url: str, body: str, keys: set[str], *, what: str) -> None:
    """Wait until the body `body` has started for every key of `keys`."""

    async def read() -> bool | None:
        standing = {s.key for s in ledger.body_starts(url, body)}
        return True if keys <= standing else None

    await wait_until(read, bound=STEP_BOUND, what=what)


async def wait_effects(url: str, effect: str, keys: set[str], *, what: str) -> None:
    """Wait until the effect `effect` is applied for every key of `keys`."""

    async def read() -> bool | None:
        applied = {e.key for e in ledger.effects(url) if e.effect == effect}
        return True if keys <= applied else None

    await wait_until(read, bound=STEP_BOUND, what=what)


def change_times(
    events: inv.HistoryEvents, cause: perennial.StateChangeCause
) -> list[datetime]:
    """The times of the state changes of a run with `cause`, in order."""
    return [
        at for at, event in events if isinstance(event, perennial.WorkflowRunStateChangedEvent) and event.cause is cause
    ]


async def check_cancelled_by_reads(app: perennial.AsyncPerennial, run: perennial.AnyRunRef, cause: perennial.CancelCause) -> None:
    """outcome_everywhere for a workflow run that ended cancelled, by the reads that need no history: `app.wait` and
    `app.state`."""
    waited = await app.wait(run, max_wait=timedelta(0))
    assert isinstance(waited, perennial.NotCompleted) and isinstance(waited.reason, perennial.Cancelled), waited
    assert waited.reason.code is cause, waited
    state = await app.state(run)
    assert isinstance(state, perennial.Found), state
    assert state.value.state == perennial.RunEnded(end=perennial.RunEndKind.CANCELLED), state
