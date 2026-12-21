# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Shared reads and waits of the scenarios VER-01 to VER-04, CMP-07, OBS-01 and OBS-02 (group h).

New file: it changes no shared helper.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.harness import wait_until
from tests.e2e.scenarios.helpers_a import suspended_in_step_of_kind

STEP_BOUND: Final = timedelta(seconds=60)
"""How long a state of a run may take to show on a loaded machine (as the other scenario files)."""


async def quarantine_of(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef) -> horsies.Quarantine | None:
    """The quarantine that holds `run`, or None while the run is not quarantined."""
    state = await app.state(run)
    assert isinstance(state, horsies.Found), state
    held = state.value.state
    return held.quarantine if isinstance(held, horsies.WorkflowRunQuarantined) else None


async def wait_quarantined(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, *, what: str) -> horsies.Quarantine:
    """Wait until `run` is quarantined; give its quarantine."""

    async def read() -> horsies.Quarantine | None:
        return await quarantine_of(app, run)

    return await wait_until(read, bound=STEP_BOUND, what=what)


async def wait_suspended_in(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, kind: horsies.StepKind, *, what: str) -> None:
    """Wait until `run` holds no seat and waits in an open step of `kind`."""

    async def read() -> bool | None:
        return True if await suspended_in_step_of_kind(app, run, kind) else None

    await wait_until(read, bound=STEP_BOUND, what=what)


async def events_between_quarantine_and_unblock(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, quarantine: horsies.QuarantineId) -> list[horsies.WorkflowRunEvent]:
    """The events of `run` after the quarantine event of `quarantine` and before the state change that the operator's
    unblock caused (every later event when there is none)."""
    events = [event for _, event in await inv.history(app, run)]
    start = next(
        i for i, event in enumerate(events)
        if isinstance(event, horsies.WorkflowRunQuarantinedEvent) and event.quarantine_id == quarantine
    )
    between: list[horsies.WorkflowRunEvent] = []
    for event in events[start + 1:]:
        if isinstance(event, horsies.WorkflowRunStateChangedEvent) and event.cause is horsies.StateChangeCause.UNBLOCKED_BY_OPERATOR:
            break
        between.append(event)
    return between
