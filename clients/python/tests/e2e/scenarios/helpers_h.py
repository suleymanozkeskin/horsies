# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Shared reads and waits of the scenarios VER-01 to VER-04, CMP-07, OBS-01 and OBS-02 (group h).

New file: it changes no shared helper.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.harness import wait_until
from tests.e2e.scenarios.helpers_a import suspended_in_step_of_kind

STEP_BOUND: Final = timedelta(seconds=60)
"""How long a state of a run may take to show on a loaded machine (as the other scenario files)."""


async def quarantine_of(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> perennial.Quarantine | None:
    """The quarantine that holds `run`, or None while the run is not quarantined."""
    state = await app.state(run)
    assert isinstance(state, perennial.Found), state
    held = state.value.state
    return held.quarantine if isinstance(held, perennial.WorkflowRunQuarantined) else None


async def wait_quarantined(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, *, what: str) -> perennial.Quarantine:
    """Wait until `run` is quarantined; give its quarantine."""

    async def read() -> perennial.Quarantine | None:
        return await quarantine_of(app, run)

    return await wait_until(read, bound=STEP_BOUND, what=what)


async def wait_suspended_in(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, kind: perennial.StepKind, *, what: str) -> None:
    """Wait until `run` holds no seat and waits in an open step of `kind`."""

    async def read() -> bool | None:
        return True if await suspended_in_step_of_kind(app, run, kind) else None

    await wait_until(read, bound=STEP_BOUND, what=what)


async def events_between_quarantine_and_unblock(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, quarantine: perennial.QuarantineId) -> list[perennial.WorkflowRunEvent]:
    """The events of `run` after the quarantine event of `quarantine` and before the state change that the operator's
    unblock caused (every later event when there is none)."""
    events = [event for _, event in await inv.history(app, run)]
    start = next(
        i for i, event in enumerate(events)
        if isinstance(event, perennial.WorkflowRunQuarantinedEvent) and event.quarantine_id == quarantine
    )
    between: list[perennial.WorkflowRunEvent] = []
    for event in events[start + 1:]:
        if isinstance(event, perennial.WorkflowRunStateChangedEvent) and event.cause is perennial.StateChangeCause.UNBLOCKED_BY_OPERATOR:
            break
        between.append(event)
    return between
