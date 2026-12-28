# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario LIM-03 (limits): Once keys on a task, a graph and a durable function: replay, conflict, the end inside and
after the keep window, forever, concurrent callers and run_for_key."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import psycopg
import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_fresh_app_reads, live_worker_id
from tests.e2e.scenarios.helpers_g import database_time, pass_database_time
from tests.e2e.scenarios.programs.checkout import Charged, OrderIn, Program, effect_key, hold_gate, program
from tests.e2e.scenarios.programs.common import Mode
from tests.ss_support import uuid_of

KEEP: Final = timedelta(seconds=12)
"""The keep window of the timed keys: above the time that a run of this program needs to end and be read, below the
bound that the scenario waits for the window to pass."""
CONCURRENT_CALLERS: Final = 10
FEED_WAIT: Final = timedelta(milliseconds=500)
READER_LAG: Final = timedelta(minutes=10)
"""The `max_lag` of the registered feed reader: far above the scenario (the API minimum is one minute)."""


async def read_feed(
    app: perennial.AsyncPerennial, name: str, after: perennial.FeedPosition
) -> list[perennial.EventAtPosition[perennial.FeedEvent]]:
    """Every feed item after `after`, window by window, until the feed answers empty."""
    items: list[perennial.EventAtPosition[perennial.FeedEvent]] = []
    while True:
        window = await app.feed.acknowledge_and_read(name, acknowledge_to=after, max_wait=FEED_WAIT)
        if isinstance(window, perennial.FeedEmpty):
            return items
        # guarantee: S4
        assert isinstance(window, perennial.FeedWindow), window
        items.extend(window.events)
        after = window.last_position


@dataclass(frozen=True)
class Made:
    """The answer of a keyed call, in one form for the three kinds of target."""

    run: Any
    already: bool


@dataclass(frozen=True)
class Conflict:
    run: Any


type Answer = Made | Conflict


def made_of(outcome: object) -> Answer:  # SAFETY: the outcome is the result of a keyed send or start; the function narrows it by its result class
    match outcome:
        case perennial.Sent(run) | perennial.Started(run):
            return Made(run=run, already=False)
        case perennial.AlreadySent(run) | perennial.AlreadyStarted(run):
            return Made(run=run, already=True)
        case perennial.KeyConflict(run):
            return Conflict(run=run)
        case other:
            raise AssertionError(f'a keyed call gave {other}')


def made(answer: Answer) -> Made:
    # guarantee: S5
    assert isinstance(answer, Made), answer
    return answer


@dataclass(frozen=True)
class Form:
    """One kind of target: its definition, how it is called with a key, and the run ids of its task runs."""

    name: str
    definition: Any
    effect: str
    call: Callable[[OrderIn, perennial.Once], Awaitable[Answer]]
    task_runs: Callable[[Any], Awaitable[list[Any]]]


async def exercise(app: perennial.AsyncPerennial, form: Form, url: str) -> tuple[set[str], list[tuple[str, Any]]]:
    """Run the key cases of one form; gives the effect keys that its runs must have applied."""
    name = form.name
    def timed(suffix: str) -> perennial.Once:
        return perennial.Once(f'{name}-{suffix}', keep=KEEP)

    def order(suffix: str, *, hold: bool = False) -> OrderIn:
        return OrderIn(ref=f'{name}-{suffix}', hold=hold)
    runs: list[tuple[str, Any]] = []

    # A key that was never used answers NoRunForKey.
    unused = await app.run_for_key(form.definition, f'{name}-never-used')
    # guarantee: R05p
    assert isinstance(unused, perennial.NoRunForKey), unused

    # key_where replay and conflict: the same request gives the first run; another input names the first run.
    first = made(await form.call(order('main', hold=True), timed('main')))
    # guarantee: S6
    assert first.already is False, first

    async def main_at_gate() -> bool | None:
        return True if any(s.key.startswith(f'{name}-main:') for s in ledger.body_starts(url, form.effect)) else None

    await wait_until(main_at_gate, bound=STEP_BOUND, what=f'{name}: first main run at its gate')
    # run_for_key names the open run while it runs.
    open_key = await app.run_for_key(form.definition, f'{name}-main')
    # guarantee: R05p
    assert isinstance(open_key, perennial.Found) and open_key.value == perennial.KeyedRunOpen(run=first.run), open_key

    again = made(await form.call(order('main', hold=True), timed('main')))
    # guarantee: R03p
    assert again.already is True and again.run == first.run, (first, again)
    conflict = await form.call(order('other'), timed('main'))
    # guarantee: R05p
    assert conflict == Conflict(run=first.run), conflict
    ledger.open_gate(url, hold_gate(f'{name}-main'))
    runs.append(('main', first.run))

    # key_where concurrent: ten callers of one key make one run.
    concurrent = [made(a) for a in await asyncio.gather(*(form.call(order('conc'), timed('conc')) for _ in range(CONCURRENT_CALLERS)))]
    # guarantee: P8-9
    assert len({m.run for m in concurrent}) == 1, concurrent
    # guarantee: S8
    assert sum(1 for m in concurrent if not m.already) == 1, concurrent
    runs.append(('conc', concurrent[0].run))

    # key_where forever: after the end, the key still names the first run.
    forever = made(await form.call(order('forever'), perennial.Once.forever(f'{name}-forever')))
    # guarantee: S20
    assert forever.already is False
    runs.append(('forever', forever.run))
    # guarantee: S22
    assert isinstance(await app.wait(forever.run, max_wait=STEP_BOUND), perennial.Completed)
    after = made(await form.call(order('forever'), perennial.Once.forever(f'{name}-forever')))
    # guarantee: H8
    assert after.already is True and after.run == forever.run, (forever, after)
    found = await app.run_for_key(form.definition, f'{name}-forever')
    # guarantee: R04p
    assert isinstance(found, perennial.Found) and found.value == perennial.KeyedRunEnded(run=forever.run, end=perennial.RunEndKind.COMPLETED), found

    # key_where after_end: inside the keep window the key names the ended run; after it, a request makes a new run.
    # guarantee: R06p
    assert isinstance(await app.wait(first.run, max_wait=STEP_BOUND), perennial.Completed)
    # Read the key row's real expires_at once; a replay 2 s before it must still return the first run,
    # and the first new run's creation time must be >= that keep end.
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT expires_at FROM perennial.perennial_idempotency_keys WHERE subject_id = %s',
            (uuid_of(first.run),),
        ).fetchone()
    assert row is not None and row[0] is not None, (name, first.run, row)
    keep_end = row[0]
    # The replay is made 2 s before the keep end: a margin for the call itself, far under the 12 s window.
    late_replay_at = keep_end - timedelta(seconds=2)
    now_db = await database_time(app)
    if now_db < late_replay_at:
        await pass_database_time(app, late_replay_at - now_db, f'{name}: inside the last 2 s of keep')
    inside = made(await form.call(order('main', hold=True), timed('main')))
    # guarantee: P8-9
    assert inside.already is True and inside.run == first.run, (first, inside, keep_end)
    kept = await app.run_for_key(form.definition, f'{name}-main')
    assert isinstance(kept, perennial.Found) and kept.value == perennial.KeyedRunEnded(run=first.run, end=perennial.RunEndKind.COMPLETED), kept

    async def new_run() -> Made | None:
        answer = made(await form.call(order('main', hold=True), timed('main')))
        return answer if not answer.already else None

    second = await wait_until(new_run, bound=KEEP + STEP_BOUND, what=f'{name}: a new run after the keep window')
    assert second.run != first.run, second
    second_state = await app.state(second.run)
    assert isinstance(second_state, perennial.Found), second_state
    second_created = (
        second_state.value.sent_at
        if isinstance(second_state.value, perennial.TaskRunFacts)
        else second_state.value.started_at
    )
    # guarantee: P8-9
    assert second_created >= keep_end, (second_created, keep_end)
    runs.append(('main', second.run))
    newest = await app.run_for_key(form.definition, f'{name}-main')
    assert isinstance(newest, perennial.Found) and newest.value.run == second.run, newest
    for run in (concurrent[0].run, second.run):
        assert isinstance(await app.wait(run, max_wait=STEP_BOUND), perennial.Completed)

    keys: set[str] = set()
    for suffix, run in runs:
        state = await app.state(run)
        assert isinstance(state, perennial.Found) and state.value.state == perennial.RunEnded(
            end=perennial.RunEndKind.COMPLETED
        ), (name, suffix, state)
        for task_run in await form.task_runs(run):
            keys.add(effect_key(f'{name}-{suffix}', task_run))
    return keys, runs


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_lim_03_once_keys_replay_conflict_expire_and_name_the_newest_run_on_a_task_a_graph_and_a_durable(
    scenario: Scenario,
) -> None:
    prog: Program = program(Mode.SHARED_ASYNC)
    worker = scenario.workers.start('tests.e2e.scenarios.programs.checkout:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        async def call_task(value: OrderIn, key: perennial.Once) -> Answer:
            return made_of(await when_range_open(lambda: app.send_keyed(prog.charge, value, key=key)))

        async def call_graph(value: OrderIn, key: perennial.Once) -> Answer:
            return made_of(await when_range_open(lambda: app.start_keyed(prog.fulfil, value, key=key)))

        async def call_durable(value: OrderIn, key: perennial.Once) -> Answer:
            return made_of(await when_range_open(lambda: app.start_keyed(prog.checkout, value, key=key)))

        async def task_runs_of_task(run: perennial.AnyRunRef) -> list[perennial.TaskRunId | perennial.WorkflowRunId]:
            return [run.id]

        async def task_runs_of_graph(run: perennial.AnyWorkflowRunRef) -> list[perennial.TaskRunId | perennial.WorkflowRunId]:
            made_run = await inv.step_run_id(app, run, 'pay', prog.fulfil_node)
            assert made_run is not None
            return [made_run]

        async def task_runs_of_durable(run: perennial.AnyWorkflowRunRef) -> list[perennial.TaskRunId | perennial.WorkflowRunId]:
            made_run = await inv.step_run_id(app, run, 1, prog.checkout_step)
            assert made_run is not None
            return [made_run]

        forms = [
            Form('task', prog.charge, 'charge', call_task, task_runs_of_task),
            Form('graph', prog.fulfil, 'fulfil', call_graph, task_runs_of_graph),
            Form('durable', prog.checkout, 'checkout', call_durable, task_runs_of_durable),
        ]
        expected: dict[str, set[str]] = {}
        fresh_reads: list[tuple[Any, object]] = []
        registered = await app.feed.register('lim03', start=perennial.FeedStart.NOW, max_lag=READER_LAG)
        assert isinstance(registered, perennial.ReaderRegistered), registered
        feed_start = registered.position
        made_by_form: dict[str, list[tuple[str, Any]]] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for form in forms:
            keys, made_runs = await exercise(app, form, scenario.url)
            made_by_form[form.name] = made_runs
            expected[form.effect] = keys
            for suffix, run in made_runs:
                outcome = perennial.Completed(Charged(ref=f'{form.name}-{suffix}'))
                fresh_reads.append((run, outcome))
                if form.name in ('graph', 'durable'):
                    await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, outcome)
            if form.name in ('graph', 'durable'):
                for _suffix, run in made_runs:
                    events = await inv.history(app, run)
                    assert len(inv.events_of(events, perennial.WorkflowRunStartedEvent)) == 1, (form.name, run, events)
                listed = await inv.every_workflow_run(app, form.definition)
                assert {item.run_id for item in listed} == {run.id for _suffix, run in made_runs}, (form.name, listed)
        # One TaskRunSent event per task run made; no replay, conflict or concurrent repeat wrote another.
        feed_items = await read_feed(app, 'lim03', feed_start)
        task_sent = [
            item.event for item in feed_items
            if isinstance(item.event, perennial.TaskRunSentEvent) and item.event.task_name == prog.charge.name
        ]
        expected_task_runs = {run.id for _suffix, run in made_by_form['task']}
        assert len(task_sent) == len(expected_task_runs), f'TaskRunSent events: {task_sent}'
        assert {event.run_id for event in task_sent} == expected_task_runs, (task_sent, expected_task_runs)

        # Every run that was made applied one effect of its own; a replayed or conflicting call made none.
        for effect, keys in expected.items():
            assert len(keys) == 4, f'{effect}: {sorted(keys)}'
        inv.check_effects_once(scenario.url, expected)
        await check_fresh_app_reads(prog.definitions, scenario.url, fresh_reads)
        await inv.check_no_stuck_run(app)

