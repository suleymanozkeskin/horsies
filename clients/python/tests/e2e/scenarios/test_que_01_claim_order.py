"""Scenario QUE-01, the claim order of one queue: the due time and then the id decide between runs of one priority, a retry
waits at its new due time, and the options of a step call decide although its input has fields of the same names."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until
from tests.e2e.scenarios.helpers_g import database_time
from tests.e2e.scenarios.mix import STEP_BOUND, send_task, start_run, task_step_run, wait_body_starts
from tests.e2e.scenarios.programs.claim_order import (
    OPTION_PRIORITY,
    OPTION_START_BY,
    RETRY_GATE,
    NamedLikeOptions,
    Ordered,
    OrderIn,
    hold_gate,
    program,
)
from tests.e2e.scenarios.waiting_entry import waiting_due_at
from tests.ss_support import uuid_of

LOCATOR: Final = 'tests.e2e.scenarios.programs.claim_order:app_one_task_seat'
SEAT: Final = 'seat'
"""The key of the `hold` run that has the one task seat while the other runs wait."""
FIRST_DUE_AFTER: Final = timedelta(seconds=2)
"""From the read of the database clock to the first due time. The five sends take 0.3 s (Python client, 16 cores, three test
processes at once)."""


async def wait_past(app: perennial.AsyncPerennial, moment: datetime, *, what: str) -> None:
    """Wait until the database clock is past `moment`."""

    async def read() -> bool | None:
        return True if await database_time(app) > moment else None

    await wait_until(read, bound=STEP_BOUND, what=what)


def claim_order(url: str) -> list[tuple[str, int]]:
    """The key and the attempt of each body start on the one task seat, in the order of the claims."""
    return [(start.key, start.attempt) for start in ledger.body_starts(url, 'ordered')]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_que_01_runs_of_one_priority_are_claimed_by_due_time_and_then_by_id(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        await send_task(app, prog.hold, OrderIn(key=SEAT))
        await wait_body_starts(scenario.url, 'hold', SEAT, 1)
        earlier = await database_time(app) + FIRST_DUE_AFTER
        later = earlier + timedelta(seconds=1)
        # The runs that are sent first have the lower ids and the later due time: an order by id alone puts them first.
        due_of = {'late-1': later, 'late-2': later, 'early-1': earlier, 'early-2': earlier, 'early-3': earlier}
        runs = {key: await app.send(prog.ordered, OrderIn(key=key), delay=due) for key, due in due_of.items()}
        refs = {key: sent.run for key, sent in runs.items() if isinstance(sent, perennial.Sent)}
        assert set(refs) == set(due_of), runs
        ids = [uuid_of(run) for run in refs.values()]
        assert ids == sorted(ids), f'the ids do not follow the sends: {ids}'
        await wait_past(app, later, what='every due time passed')
        assert {key: waiting_due_at(scenario.url, run) for key, run in refs.items()} == due_of
        ledger.open_gate(scenario.url, hold_gate(SEAT))
        for key, run in refs.items():
            assert await app.wait(run, max_wait=STEP_BOUND) == perennial.Completed(Ordered(key=key)), key
        order = claim_order(scenario.url)
        # guarantee: C2
        assert order == [('early-1', 1), ('early-2', 1), ('early-3', 1), ('late-1', 1), ('late-2', 1)], order
        inv.check_effects_once(scenario.url, {'hold': {SEAT}, 'ordered': set(due_of)})


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_que_01_a_retry_is_claimed_between_the_runs_sent_before_and_after_its_new_due_time(
    scenario: Scenario,
) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        retried = await send_task(app, prog.ordered_retry, OrderIn(key='retried'))
        await wait_body_starts(scenario.url, 'ordered', 'retried', 1)
        seat = await send_task(app, prog.hold, OrderIn(key=SEAT))
        before = await send_task(app, prog.ordered, OrderIn(key='before'))
        assert waiting_due_at(scenario.url, seat) < waiting_due_at(scenario.url, before)
        # The first attempt fails; `hold` takes the seat, so the retry and the others wait past the new due time.
        ledger.open_gate(scenario.url, RETRY_GATE)
        await wait_body_starts(scenario.url, 'hold', SEAT, 1)
        retry_due = waiting_due_at(scenario.url, retried, attempt=2)
        await wait_past(app, retry_due, what='the due time of the retry passed')
        after = await send_task(app, prog.ordered, OrderIn(key='after'))
        due_times = [
            waiting_due_at(scenario.url, before), waiting_due_at(scenario.url, retried, attempt=2),
            waiting_due_at(scenario.url, after),
        ]
        assert due_times[0] < retry_due == due_times[1] < due_times[2], due_times
        ledger.open_gate(scenario.url, hold_gate(SEAT))
        for key, run in (('before', before), ('retried', retried), ('after', after)):
            assert await app.wait(run, max_wait=STEP_BOUND) == perennial.Completed(Ordered(key=key)), key
        order = claim_order(scenario.url)
        # guarantee: R5
        assert order == [('retried', 1), ('before', 1), ('retried', 2), ('after', 1)], order
        inv.check_effects_once(scenario.url, {'hold': {SEAT}, 'ordered': {'retried', 'before', 'after'}})


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_que_01_the_options_of_a_step_call_apply_beside_input_fields_of_the_same_names(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    value = NamedLikeOptions(key='named', priority=99, start_by='the start_by field', end_hooks='the end_hooks field')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        await send_task(app, prog.hold, OrderIn(key=SEAT))
        await wait_body_starts(scenario.url, 'hold', SEAT, 1)
        sibling = await send_task(app, prog.ordered, OrderIn(key='sibling'))
        run = await start_run(app, prog.call_with_options, value)
        step = await task_step_run(app, run, 1, prog.named_like_options)
        assert waiting_due_at(scenario.url, sibling) < waiting_due_at(scenario.url, step)
        state = await app.state(step)
        assert isinstance(state, perennial.Found), state
        # guarantee: D12p
        assert state.value.priority == OPTION_PRIORITY, f'the step has priority {state.value.priority}, not its option'
        # guarantee: D12p
        assert state.value.start_by == state.value.due_at + OPTION_START_BY, f'the step has another start bound: {state}'
        ledger.open_gate(scenario.url, hold_gate(SEAT))
        end = await app.wait(run, max_wait=STEP_BOUND)
        # guarantee: D12p
        assert end == perennial.Completed(value), f'the step got another input: {end}'
        assert await app.wait(sibling, max_wait=STEP_BOUND) == perennial.Completed(Ordered(key='sibling'))
        order = claim_order(scenario.url)
        # guarantee: D12p
        assert order == [('named', 1), ('sibling', 1)], f'the priority option did not decide the claim: {order}'
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        await inv.check_no_stuck_run(app)
