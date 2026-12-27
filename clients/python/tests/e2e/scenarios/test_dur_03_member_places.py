"""Scenario DUR-03, the places of a per-creating-run limit: a free place goes to the member that has waited longest, and an
admission wakes nobody: only the end of a member wakes the creating run, once, whether it admits another member or not."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until
from tests.e2e.scenarios.helpers_a import describe_run
from tests.e2e.scenarios.helpers_g import pass_database_time
from tests.e2e.scenarios.mix import STEP_BOUND, start_run
from tests.e2e.scenarios.programs.member_places import (
    LIMIT_NAME,
    MEMBERS,
    PLACES,
    AllEnded,
    StartIn,
    member_gate,
    program,
)

LOCATOR: Final = 'tests.e2e.scenarios.programs.member_places:app_seat_for_every_member'
MORE_PLACES: Final = PLACES + 2
"""The raised bound: two members begin with no end of another member."""
ENDS: Final = (2, 1, 5)
"""The members that end while others wait: not in the order of their numbers, so the member that ends does not name the
member that begins."""
LAST_ENDS: Final = (3, 4, 6, 7)
"""The members that end when no other waits, before the last one."""
ONE_MORE_WAKE_UP_WITHIN: Final = timedelta(seconds=2)
"""How long the count of wake-ups must stand. While a member waits for a place, a wake-up begins 0.03 to 0.06 s after the end
that starts it, and it is 0.06 s long (Python client, 16 cores, three test processes at once)."""


def members_begun(url: str) -> list[int]:
    """The numbers of the members whose bodies began, in the order of their starts."""
    return [int(start.key) for start in ledger.body_starts(url, 'member')]


async def wait_begun(url: str, count: int) -> list[int]:
    async def read() -> list[int] | None:
        begun = members_begun(url)
        return begun if len(begun) >= count else None

    return await wait_until(read, bound=STEP_BOUND, what=f'{count} members begun')


async def wake_ups_after(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, count: int, *, what: str) -> int:
    """The number of ended wake-ups of `run`: it reaches `count`, and then stands for `ONE_MORE_WAKE_UP_WITHIN`."""

    async def ended() -> int:
        return len(inv.events_of(await inv.history(app, run), perennial.WakeUpEndedEvent))

    async def reached() -> bool | None:
        return True if await ended() >= count else None

    await wait_until(reached, bound=STEP_BOUND, what=f'{count} ended wake-ups after {what}')
    await pass_database_time(app, ONE_MORE_WAKE_UP_WITHIN, what)
    return await ended()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_dur_03_a_free_place_goes_to_the_longest_waiting_member_and_an_admission_wakes_nobody(
    scenario: Scenario,
) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        run = await start_run(app, prog.start_members, StartIn(members=MEMBERS))
        assert set(await wait_begun(scenario.url, PLACES)) == {1, 2, 3}, members_begun(scenario.url)
        assert await wake_ups_after(app, run, 1, what='the start of the members') == 1

        # Two more places: the two members that have waited longest begin, and no member ended.
        raised = await app.limits.set_max_open(LIMIT_NAME, max_open=MORE_PLACES, reason='scenario')
        assert isinstance(raised, perennial.MaxOpenChanged), raised
        admitted = set((await wait_begun(scenario.url, MORE_PLACES))[PLACES:])
        # guarantee: D17p
        assert admitted == {4, 5}, f'the members {admitted} got the two new places, 4 and 5 had waited longest'
        wake_ups = await wake_ups_after(app, run, 1, what='the admission of two members')
        # guarantee: D17p
        assert wake_ups == 1, f'the admission of two members made {wake_ups - 1} wake-ups of the creating run'

        # Each end gives its place to the member that has waited longest, and wakes the run once.
        for position, ending in enumerate(ENDS):
            ledger.open_gate(scenario.url, member_gate(ending))
            begun = await wait_begun(scenario.url, MORE_PLACES + position + 1)
            longest_waiting = MORE_PLACES + position + 1
            # guarantee: D17p
            assert begun[MORE_PLACES:] == list(range(MORE_PLACES + 1, longest_waiting + 1)), (
                f'the end of member {ending} admitted {begun[-1]}, member {longest_waiting} had waited longest'
            )
            wake_ups = await wake_ups_after(app, run, 2 + position, what=f'the end of member {ending}')
            # guarantee: D17p
            assert wake_ups == 2 + position, f'an end that admits a member made more than one wake-up: {wake_ups}'
        for position, ending in enumerate(LAST_ENDS, start=len(ENDS)):
            ledger.open_gate(scenario.url, member_gate(ending))
            wake_ups = await wake_ups_after(app, run, 2 + position, what=f'the end of member {ending}')
            assert wake_ups == 2 + position, f'an end that admits no member made more than one wake-up: {wake_ups}'

        ledger.open_gate(scenario.url, member_gate(MEMBERS))
        end = await app.wait(run, max_wait=STEP_BOUND)
        numbers = tuple(range(1, MEMBERS + 1))
        assert end == perennial.Completed(AllEnded(numbers=numbers)), f'{end}: {await describe_run(app, run)}'
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        inv.check_effects_once(scenario.url, {'member': {str(number) for number in numbers}})
        inv.check_body_starts(scenario.url, {('member', str(number)): 1 for number in numbers})
        await inv.check_no_stuck_run(app)
