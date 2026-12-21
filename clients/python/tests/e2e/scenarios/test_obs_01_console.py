# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario OBS-01: an operations console reads one composed program through a feed reader that stops and resumes,
two notice handlers, every list filter, and ids that no run has."""

from __future__ import annotations

import dataclasses
import pathlib
from collections import Counter
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until, when_range_open
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.console import NOTICES_VARIABLE
from tests.e2e.scenarios.programs.fulfilment import (
    PACK_GATE,
    ItemDamaged,
    Order,
    OrderIn,
    PackFailed,
    PackItemIn,
    Prices,
    program,
    uniform,
)
from tests.e2e.scenarios.test_composition import BATCH, expected_effects, expected_report, order_runs, pack_task_runs, signal, wait_open
from tests.ss_support import unknown_task_run_ref, unknown_workflow_run_ref

PLAN: Final = uniform(Mode.SHARED_ASYNC)
END_BOUND: Final = timedelta(seconds=90)
READER_LAG: Final = timedelta(minutes=10)
"""The `max_lag` of the registered readers: far above the scenario (the API minimum is one minute)."""
FEED_WAIT: Final = timedelta(milliseconds=500)
EXTRA_ORDER: Final = Order(order_id='o4', items=('x', 'y'), damaged_item='y')
PAGE: Final = 7
PAGES_BEFORE_STOP: Final = 3
ENDED_EVENTS: Final = ('TaskRunEndedEvent', 'WorkflowRunEndedEvent')


async def read_all(
    app: horsies.AsyncHorsies, name: str, after: horsies.FeedPosition
) -> list[horsies.EventAtPosition[horsies.FeedEvent]]:
    """Every event after `after`, window by window, until the feed answers empty."""
    events: list[horsies.EventAtPosition[horsies.FeedEvent]] = []
    while True:
        window = await app.feed.read(name, after=after, max_wait=FEED_WAIT)
        if isinstance(window, horsies.FeedEmpty):
            return events
        # guarantee: O1
        assert isinstance(window, horsies.FeedWindow), window
        events.extend(window.events)
        after = window.last_position


PAYLOAD_TEXTS: Final = ('b1:batch', 'ops:approver')
"""Texts of the payloads of the program (the batch id `b1:batch` and the approver `ops:approver` of `test_composition`); no
feed event may hold one. The colon cannot occur in a base64url run id, so an id cannot match a payload marker."""
EVENT_DEPTH_BOUND: Final = 8
"""Engine tuning: the deepest nesting of an event value that `carries_text` walks (an event nests a run, an origin and
its run id, about three levels); a deeper value fails the walk loud instead of growing without end."""


def carries_text(value: object, texts: tuple[str, ...], depth: int) -> bool:  # SAFETY: `value` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """Whether a text or a whole number of `value` holds one of `texts`. Typed ids and positions (`to_text`) are skipped:
    their text is random and may hold any two letters; so are the members of the closed code sets (`Enum`), which hold no
    payload. Walks dataclass fields, sequences and mappings."""
    # guarantee: O2
    assert depth >= 0, f'the event nests deeper than {EVENT_DEPTH_BOUND} levels: {value!r}'
    match value:
        case str():
            return any(text in value for text in texts)
        case bool() | float() | datetime() | timedelta() | Enum() | None:
            return False
        case int():
            return any(text in str(value) for text in texts)
        case _ if hasattr(value, 'to_text'):
            return False
        case list() | tuple():
            return any(carries_text(item, texts, depth - 1) for item in value)
        case dict():
            return any(carries_text(item, texts, depth - 1) for item in value.values())
        case _ if dataclasses.is_dataclass(value):
            return any(carries_text(getattr(value, f.name), texts, depth - 1) for f in dataclasses.fields(value))  # kein-slop: ignore[no-dynamic-getattr] -- the walker reads each dataclass field by the name that dataclasses.fields gives
        case _:
            raise AssertionError(f'an event value of a type that the walk does not read: {type(value).__name__}')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_01_a_console_reads_the_feed_across_a_stop_the_notices_the_filters_and_absent_ids(
    scenario: Scenario,
) -> None:
    prog = program(PLAN)
    url = scenario.url
    notices = scenario.workers.log_folder / 'notices.txt'
    notices.write_text('')
    scenario.workers.start(
        'tests.e2e.scenarios.programs.console:app_shared_async', name='w1', env={NOTICES_VARIABLE: str(notices)}
    )
    async with open_app(prog.definitions, url) as app:
        await wait_for_workers(app, 1)
        starts: dict[str, horsies.FeedPosition] = {}
        for name in ('paged', 'whole'):
            registered = await app.feed.register(name, start=horsies.FeedStart.NOW, max_lag=READER_LAG)
            # guarantee: O3
            assert isinstance(registered, horsies.ReaderRegistered), registered
            starts[name] = registered.position
        started = await when_range_open(lambda: app.start(prog.fulfil_batch, BATCH))
        # guarantee: E11p
        assert isinstance(started, horsies.Started), started
        root = started.run
        orders = await order_runs(app, prog, root)
        await signal(app, orders['o2'], 'o2')
        ledger.open_gate(url, PACK_GATE)

        async def o1_waits() -> bool | None:
            return True if await wait_open(app, orders['o1']) else None

        await wait_until(o1_waits, bound=END_BOUND, what='o1 waiting for its approval')
        await signal(app, orders['o1'], 'o1')
        end = await app.wait(root, max_wait=END_BOUND)
        # guarantee: E13
        assert end == horsies.Completed(expected_report(BATCH)), end
        await inv.check_workflow_end(app, root, horsies.RunEndKind.COMPLETED, end)
        packs = await pack_task_runs(app, prog, orders)

        # The feed: a reader that takes pages of seven events, stops after a saved position, and resumes from the saved
        # text reads the same events at the same positions as a reader that reads the whole feed at once.
        whole = await read_all(app, 'whole', starts['whole'])
        paged = await read_in_pages(app, 'paged', starts['paged'])
        # guarantee: E01p
        assert [(e.position.to_text(), repr(e.event)) for e in paged] == [(e.position.to_text(), repr(e.event)) for e in whole], (
            'the paged reader differs from the whole read'
        )
        check_positions_dense(whole)
        runs_in_feed = check_one_start_and_one_end_per_run(whole)
        # guarantee: E10
        assert len(runs_in_feed) == 7 + 17, f'{len(runs_in_feed)} runs in the feed'
        forbidden_payload_fields = {
            'input', 'output', 'payload', 'value', 'text', 'data', 'error_data', 'result', 'args', 'details',
        }
        for e in whole:
            assert not carries_text(e.event, PAYLOAD_TEXTS, EVENT_DEPTH_BOUND), f'an event carries a payload: {e.event!r}'
            if dataclasses.is_dataclass(e.event):
                names = {field.name for field in dataclasses.fields(e.event)}
                assert not (names & forbidden_payload_fields), f'an event carries payload fields: {names}'
        positions = [e.position.to_text() for e in whole]
        assert len(positions) == len(set(positions)), 'two feed events share one position'

        # Notices: the handler that raises did not stop the handler that records, and the worker went on. Each run that
        # the worker ended has its ended event in the notices, and no notice is an event that the feed lacks.
        feed_events: Counter[tuple[str, str]] = Counter()
        for e in whole:
            run = getattr(e.event, 'run', None)  # kein-slop: ignore[no-dynamic-getattr] -- the feed event union mixes events with and without a run field; the notice keys read only the events that carry one
            if run is not None:
                feed_events[(type(e.event).__name__, run.to_text())] += 1
        ended_in_feed = {key for key in feed_events if key[0] in ENDED_EVENTS}

        async def notices_complete() -> bool | None:
            noticed = notice_counts(notices)
            return True if {k for k in noticed if k[0] in ENDED_EVENTS} == ended_in_feed else None

        await wait_until(notices_complete, bound=END_BOUND, what='the ended events of every run in the notices')
        noticed = notice_counts(notices)
        assert not (noticed - feed_events), f'notices that the feed does not hold: {noticed - feed_events}'

        # Two more runs that the caller makes: a task that fails with its declared error, and an order that fails
        # PACK_FAILED. Both are top-level runs; the failed runs of the batch are children and steps.
        sent = await app.send(prog.pack_item, PackItemIn(order_id='t1', item='z', damaged=True))
        assert isinstance(sent, horsies.Sent), sent
        top_task = sent.run
        started = await app.start(prog.fulfil_order, OrderIn(order=EXTRA_ORDER, prices=Prices(batch_id='b1:batch', unit_cents=100)))
        assert isinstance(started, horsies.Started), started
        top_order = started.run
        assert await app.wait(top_task, max_wait=END_BOUND) == ItemDamaged(item='z')
        assert await app.wait(top_order, max_wait=END_BOUND) == PackFailed(order_id=EXTRA_ORDER.order_id)
        top_graph_id = await inv.step_run_id(app, top_order, 2, prog.pack_order)
        assert top_graph_id is not None, 'top_order made no child graph'
        top_graph = prog.pack_order.ref(top_graph_id)

        # list_runs: every filter, from the scenario's own runs.
        graphs: dict[str, horsies.WorkflowRunId] = {}
        for order_id, order_run in orders.items():
            graph_id = await inv.step_run_id(app, order_run, 2, prog.pack_order)
            assert graph_id is not None, f'{order_id}: no child graph'
            graphs[order_id] = graph_id
        pack_graphs = {o: prog.pack_order.ref(graph_id) for o, graph_id in graphs.items()}
        workflow_ids = {root.id, *(r.id for r in orders.values()), *(r.id for r in pack_graphs.values()), top_order.id, top_graph.id}
        damaged = packs['o3:g']

        async def listed(filter: horsies.RunFilter, *, page_size: int = inv.PAGE_SIZE) -> list[horsies.RunSummary]:
            rows: list[horsies.RunSummary] = []
            after: horsies.PageCursor | None = None
            for _ in range(inv.PAGE_BOUND):
                found = await app.ops.list_runs(filter, page_size=page_size, after=after)
                assert isinstance(found, horsies.Found), found
                rows.extend(found.value.items)
                after = found.value.next_page
                if after is None:
                    return rows
            raise AssertionError('more pages than the bound')

        every = await listed(horsies.RunFilter.workflow_runs(), page_size=2)
        assert len(every) == len(workflow_ids) and {row.run for row in every} == workflow_ids, every
        by_end = {
            horsies.RunEndKind.COMPLETED: {root.id, orders['o1'].id, orders['o2'].id, pack_graphs['o1'].id, pack_graphs['o2'].id},
            horsies.RunEndKind.FAILED: {orders['o3'].id, pack_graphs['o3'].id, top_order.id, top_graph.id},
            horsies.RunEndKind.CANCELLED: set(),
        }
        for kind, expected in by_end.items():
            rows = await listed(horsies.RunFilter.workflow_runs(end=kind))
            assert {row.run for row in rows} == expected, (kind, rows)
        for state in (horsies.WorkflowRunStateCode.ACTIVE, horsies.WorkflowRunStateCode.PAUSED, horsies.WorkflowRunStateCode.QUARANTINED):
            assert await listed(horsies.RunFilter.workflow_runs(state=state)) == [], state
        for definition, expected in (
            (prog.fulfil_order, {*(r.id for r in orders.values()), top_order.id}),
            (prog.pack_order, {*(r.id for r in pack_graphs.values()), top_graph.id}),
            (prog.fulfil_batch, {root.id}),
        ):
            rows = await listed(horsies.RunFilter.workflow_runs(workflow=definition))
            assert {row.run for row in rows} == expected, (definition, rows)
        # The not-completed lists hold the runs that an operator can rerun: top-level runs. A failed child run and a failed
        # step task are not in them, and they are in the lists by end.
        assert {row.run for row in await listed(horsies.RunFilter.not_completed_workflow_runs())} == {top_order.id}
        assert {row.run for row in await listed(horsies.RunFilter.not_completed_task_runs())} == {top_task.id}
        assert {row.run for row in await listed(horsies.RunFilter.not_completed_task_runs(task=prog.pack_item))} == {top_task.id}
        assert await listed(horsies.RunFilter.not_completed_task_runs(task='cmp01_seal_box')) == []
        assert damaged.id not in {row.run for row in await listed(horsies.RunFilter.not_completed_task_runs())}
        assert {row.run for row in await listed(horsies.RunFilter.task_runs())} == {top_task.id}
        assert await listed(horsies.RunFilter.live_task_runs()) == []
        assert await listed(horsies.RunFilter.quarantined()) == []
        assert {row.run for row in await listed(horsies.RunFilter.children_of(root))} == {r.id for r in orders.values()}
        assert {row.run for row in await listed(horsies.RunFilter.children_of(orders['o1']))} == {pack_graphs['o1'].id}
        assert await listed(horsies.RunFilter.children_of(pack_graphs['o1'])) == []
        # steps_of lists the task runs of the steps, in step order: the nodes `price` and `report` of the batch (its other
        # nodes are child runs), the three packs of o3 (its seal was skipped), and the reserve and the ship of o1.
        steps_of_root = await listed(horsies.RunFilter.steps_of(root))
        assert [row.name for row in steps_of_root] == ['cmp01_price_batch', 'cmp01_summarize'], steps_of_root
        steps_of_o3_graph = await listed(horsies.RunFilter.steps_of(pack_graphs['o3']))
        assert {row.run for row in steps_of_o3_graph} == {packs[f'o3:{item}'].id for item in 'fgh'}, steps_of_o3_graph
        steps_of_o1 = await listed(horsies.RunFilter.steps_of(orders['o1']))
        assert [row.name for row in steps_of_o1] == ['cmp01_reserve_stock', 'cmp01_ship_order'], steps_of_o1
        assert await listed(horsies.RunFilter.reruns_of(root)) == []

        # Ids that no run has: every read answers RunNotFound, never a retry.
        absent_graph = unknown_workflow_run_ref()
        absent_task = unknown_task_run_ref(born=datetime.now(timezone.utc) - timedelta(days=2))
        reads: dict[str, Any] = {  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
            'graph state': await app.state(absent_graph),
            'graph steps': await app.steps(absent_graph, page_size=3),
            'graph step': await app.step(absent_graph, 'first', prog.price_batch),
            'graph history': await app.history(absent_graph, page_size=3),
            'graph input': await app.input(absent_graph),
            'graph wait': await app.wait(absent_graph, max_wait=timedelta(seconds=1)),
            'workflow run of id': await app.workflow_run(absent_graph.id),
            'task state': await app.state(absent_task),
            'task attempts': await app.attempts(absent_task),
            'task input': await app.input(absent_task),
            'task wait': await app.wait(absent_task, max_wait=timedelta(seconds=1)),
        }
        for name, outcome in reads.items():
            assert isinstance(outcome, horsies.NotRead), (name, outcome)
            assert isinstance(outcome.reason, horsies.RunNotFound), (name, outcome)
            assert outcome.reason.retry is horsies.RetryCondition.NEVER, name

        # The readers go away: the first removal removes, the second finds none, and a read of a removed reader is refused.
        for name in ('paged', 'whole'):
            removed = await app.feed.unregister(name)
            assert isinstance(removed, horsies.ReaderRemoved), (name, removed)
            again = await app.feed.unregister(name)
            assert isinstance(again, horsies.ReaderAlreadyAbsent), (name, again)
            gone = await app.feed.read(name, after=starts[name], max_wait=FEED_WAIT)
            assert isinstance(gone, horsies.NotRead) and isinstance(gone.reason, horsies.FeedReaderNotRegistered), (name, gone)

        # outcome_everywhere (the program) and the effects of the program, once each.
        effects = expected_effects(BATCH)
        effects['reserve'] = effects['reserve'] | {EXTRA_ORDER.order_id}
        effects['pack'] = effects['pack'] | {f'{EXTRA_ORDER.order_id}:x'}
        inv.check_effects_once(url, effects)
        await inv.check_no_stuck_run(app)


async def read_in_pages(
    app: horsies.AsyncHorsies, name: str, start: horsies.FeedPosition
) -> list[horsies.EventAtPosition[horsies.FeedEvent]]:
    """The events of the feed that reader `name` reads in pages of `PAGE` events. The reader stops after `PAGES_BEFORE_STOP`
    pages, keeps the text of its last position, and resumes from the parsed text."""
    events: list[horsies.EventAtPosition[horsies.FeedEvent]] = []
    position = start
    pages = 0
    while True:
        window = await app.feed.read(name, after=position, max_wait=FEED_WAIT)
        if isinstance(window, horsies.FeedEmpty):
            return events
        assert isinstance(window, horsies.FeedWindow), window
        page = list(window.events[:PAGE])
        events.extend(page)
        position = page[-1].position
        pages += 1
        if pages == PAGES_BEFORE_STOP:
            saved = position.to_text()
            parsed = horsies.FeedPosition.parse(saved)
            assert isinstance(parsed, horsies.Ok), parsed
            position = parsed.value
            assert position.to_text() == saved


def check_positions_dense(events: list[horsies.EventAtPosition[horsies.FeedEvent]]) -> None:
    """The groups of the positions count 1, 2, 3 and so on; the events of a group have the places 0, 1, 2 and so on,
    and the last event of a group is at the end of its group. (The group and the place have no public reader: the
    check reads them from the position itself.)"""
    groups: dict[int, list[Any]] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    for e in events:
        groups.setdefault(e.position._group, []).append(e.position)  # pyright: ignore[reportPrivateUsage]  # SAFETY: the dense-position check reads the private group of FeedPosition because the position has no public reader for it
    assert sorted(groups) == list(range(1, len(groups) + 1)), f'groups of the feed: {sorted(groups)}'
    for group, positions in groups.items():
        kinds = [p._kind for p in positions]
        assert kinds[-1] == 'END_OF_GROUP' and set(kinds[:-1]) <= {'EVENT'}, (group, kinds)
        assert [p._index for p in positions[:-1]] == list(range(len(positions) - 1)), (group, positions)


def check_one_start_and_one_end_per_run(
    events: list[horsies.EventAtPosition[horsies.FeedEvent]]
) -> set[horsies.TaskRunId | horsies.WorkflowRunId]:
    """Each run has one sent or started event and one ended event, the start before the end in feed order."""
    starts: dict[horsies.TaskRunId | horsies.WorkflowRunId, int] = {}
    ends: dict[horsies.TaskRunId | horsies.WorkflowRunId, int] = {}
    for index, e in enumerate(events):
        match e.event:
            case horsies.TaskRunSentEvent(run=key) | horsies.WorkflowRunStartedEvent(run=key):
                assert key not in starts, f'{key} started twice'
                starts[key] = index
            case horsies.TaskRunEndedEvent(run=key) | horsies.WorkflowRunEndedEvent(run=key):
                assert key not in ends, f'{key} ended twice'
                ends[key] = index
            case _:
                pass
    assert set(starts) == set(ends), (set(starts) ^ set(ends))
    for key, at in starts.items():
        assert at < ends[key], f'{key} ended before it started in the feed'
    return set(starts)


def notice_counts(notices: pathlib.Path) -> Counter[tuple[str, str]]:
    """The notices that the recording handler wrote, as (event type, run id) with a count."""
    counted: Counter[tuple[str, str]] = Counter()
    for line in notices.read_text().splitlines():
        kind, run = line.split(' ', 1)
        if run != '-':
            counted[(kind, run)] += 1
    return counted
