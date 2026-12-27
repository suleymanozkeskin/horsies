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

import psycopg
import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until, when_range_open
from tests.e2e.scenarios.helpers_e import wait_body_keys
from tests.e2e.scenarios.helpers_a import live_worker_id
from tests.e2e.scenarios.helpers_feed import feed_since, watch_feed
from tests.e2e.scenarios.helpers_g import database_time
from tests.e2e.scenarios.helpers_h import wait_suspended_in
from tests.e2e.scenarios.programs import version_refusal
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.console import NOTICES_VARIABLE
from tests.e2e.scenarios.programs.fulfilment import (
    PACK_GATE,
    ItemDamaged,
    Order,
    OrderIn,
    PackFailed,
    PackIn,
    PackItemIn,
    Prices,
    program,
    uniform,
)
from tests.e2e.scenarios.test_composition import BATCH, expected_effects, expected_report, order_runs, pack_task_runs, signal, wait_open
from tests.ss_support import unknown_task_run_ref, unknown_workflow_run_ref, uuid_of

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
    app: perennial.AsyncPerennial, name: str, after: perennial.FeedPosition
) -> list[perennial.EventAtPosition[perennial.FeedEvent]]:
    """Every event after `after`, window by window, until the feed answers empty."""
    events: list[perennial.EventAtPosition[perennial.FeedEvent]] = []
    while True:
        window = await app.feed.acknowledge_and_read(name, acknowledge_to=after, max_wait=FEED_WAIT)
        if isinstance(window, perennial.FeedEmpty):
            return events
        # guarantee: O1
        assert isinstance(window, perennial.FeedWindow), window
        events.extend(window.events)
        after = window.last_position


PAYLOAD_TEXTS: Final = ('b1:batch', 'ops:approver')
"""Texts of the payloads of the program (the batch id `b1:batch` and the approver `ops:approver` of `test_composition`); no
feed event may hold one. The colon cannot occur in a base64url run id, so an id cannot match a payload marker."""
EVENT_DEPTH_BOUND: Final = 8
"""Engine tuning: the deepest nesting of an event value that `carries_text` walks (an event nests a run, an origin and
its run id, about three levels); a deeper value fails the walk loud instead of growing without end."""


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_01_the_feed_holds_the_end_of_a_skipped_task_node(scenario: Scenario) -> None:
    prog = program(PLAN)
    url = scenario.url
    notices = scenario.workers.log_folder / 'notices.txt'
    notices.write_text('')
    scenario.workers.start(
        'tests.e2e.scenarios.programs.console:app_shared_async', name='w1', env={NOTICES_VARIABLE: str(notices)}
    )
    async with open_app(prog.definitions, url) as app:
        await wait_for_workers(app, 1)
        feed_start = await watch_feed(app, 'skipped_node')
        ledger.open_gate(url, PACK_GATE)
        # The damaged item fails its node, so the node that seals the box never runs.
        value = PackIn(order_id='s1', items=('a', 'b'), damaged_item='b')
        started = await when_range_open(lambda: app.start(prog.pack_order, value))
        assert isinstance(started, perennial.Started), started
        run = started.run
        end = await app.wait(run, max_wait=END_BOUND)
        assert isinstance(end, perennial.NotCompleted), end
        skipped = [s.number for s in await inv.steps(app, run) if isinstance(s, perennial.StepSkipped)]
        assert len(skipped) == 1, skipped
        fed = await feed_since(app, 'skipped_node', feed_start)
        recorded = [(e.step, e.state) for e in fed if isinstance(e, perennial.StepRecordedEvent) and e.run_id == run.id]
        # A skipped node made no task run, so only a step event can tell its end.
        # guarantee: E11p
        assert recorded == [(skipped[0], perennial.StepStateCode.SKIPPED)], f'feed end of the skipped node: {recorded}'
        await inv.check_no_stuck_run(app)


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
        starts: dict[str, perennial.FeedPosition] = {}
        for name in ('paged', 'whole'):
            registered = await app.feed.register(name, start=perennial.FeedStart.NOW, max_lag=READER_LAG)
            # guarantee: O3
            assert isinstance(registered, perennial.ReaderRegistered), registered
            starts[name] = registered.position
        before_start = await database_time(app)
        started = await when_range_open(lambda: app.start(prog.fulfil_batch, BATCH))
        # guarantee: E11p
        assert isinstance(started, perennial.Started), started
        root = started.run
        orders = await order_runs(app, prog, root)
        await signal(app, orders['o2'], 'o2')
        # Every pack body stands at the gate, so each pack task run that started is live until the gate opens.
        await wait_body_keys(url, 'pack', {'o2:d', 'o2:e'})
        live_packs: list[list[perennial.RunSummary]] = []
        for filter in (perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.CLAIMED, perennial.TaskRunStateCode.RUNNING, perennial.TaskRunStateCode.CANCELLING})), perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.CLAIMED, perennial.TaskRunStateCode.RUNNING, perennial.TaskRunStateCode.CANCELLING}), task=prog.pack_item)):
            found = await app.ops.list_runs(filter, page_size=inv.PAGE_SIZE)
            assert isinstance(found, perennial.Found), found
            live_packs.append(list(found.value.items))
        other = await app.ops.list_runs(perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.CLAIMED, perennial.TaskRunStateCode.RUNNING, perennial.TaskRunStateCode.CANCELLING}), task='cmp01_seal_box'), page_size=inv.PAGE_SIZE)
        # guarantee: E01p
        assert isinstance(other, perennial.Found) and list(other.value.items) == [], other
        ledger.open_gate(url, PACK_GATE)

        async def o1_waits() -> bool | None:
            return True if await wait_open(app, orders['o1']) else None

        await wait_until(o1_waits, bound=END_BOUND, what='o1 waiting for its approval')
        await signal(app, orders['o1'], 'o1')
        end = await app.wait(root, max_wait=END_BOUND)
        # guarantee: E13
        assert end == perennial.Completed(expected_report(BATCH)), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        packs = await pack_task_runs(app, prog, orders)
        after_end = await database_time(app)
        pack_ids = {ref.id for ref in packs.values()}
        for listed_live in live_packs:
            live = {row.run_id for row in listed_live}
            # guarantee: E01p
            assert {packs['o2:d'].id, packs['o2:e'].id} <= live <= pack_ids, listed_live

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
        check_event_times(whole, before_start, after_end)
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
        price_run = await inv.step_run_id(app, root, 'price', prog.price_batch)
        assert price_run is not None, 'the price node made no run'
        superseded = [(e.event.run_id, e.event.attempt) for e in whole if isinstance(e.event, perennial.AttemptSupersededEvent)]
        # The price body fails its first attempt by construction and succeeds on the second.
        # guarantee: E11p
        assert superseded == [(price_run, 1)], superseded
        approved = Counter([orders['o1'].id, orders['o2'].id])
        accepted = Counter(e.event.run_id for e in whole if isinstance(e.event, perennial.SignalAcceptedEvent))
        consumed = Counter(e.event.run_id for e in whole if isinstance(e.event, perennial.SignalConsumedEvent))
        # The test sends one approval to o1 and one to o2, and none to o3.
        # guarantee: E11p
        assert accepted == approved, accepted
        # guarantee: E11p
        assert consumed == approved, consumed
        assert [e.event for e in whole if isinstance(e.event, perennial.SignalNotConsumedAtEndEvent)] == []
        with psycopg.connect(url, autocommit=True) as connection:
            wake_up_rows = connection.execute(
                'SELECT workflow_run_id, count(*) FROM perennial.perennial_workflow_run_wake_ups GROUP BY workflow_run_id'
            ).fetchall()
        wake_up_events = Counter(uuid_of(e.event.run_id) for e in whole if isinstance(e.event, perennial.WakeUpEndedEvent))
        # The wake-up table is not the feed: each wake-up of each run has its event.
        # guarantee: E11p
        assert dict(wake_up_events) == {run_id: count for run_id, count in wake_up_rows}, (wake_up_events, wake_up_rows)

        positions = [e.position.to_text() for e in whole]
        assert len(positions) == len(set(positions)), 'two feed events share one position'

        # Notices: the handler that raises did not stop the handler that records, and the worker went on. Each run that
        # the worker ended has its ended event in the notices, and no notice is an event that the feed lacks.
        feed_events: Counter[tuple[str, str]] = Counter()
        for e in whole:
            run_id = getattr(e.event, 'run_id', None)  # kein-slop: ignore[no-dynamic-getattr] -- the feed event union mixes events with and without a run_id field; the notice keys read only the events that carry one
            if run_id is not None:
                feed_events[(type(e.event).__name__, run_id.to_text())] += 1
        ended_in_feed = {key for key in feed_events if key[0] in ENDED_EVENTS}

        async def notices_complete() -> bool | None:
            noticed = notice_counts(notices)
            return True if {k for k in noticed if k[0] in ENDED_EVENTS} == ended_in_feed else None

        await wait_until(notices_complete, bound=END_BOUND, what='the ended events of every run in the notices')
        noticed = notice_counts(notices)
        assert not (noticed - feed_events), f'notices that the feed does not hold: {noticed - feed_events}'

        # Two more runs that the caller makes: a task that fails with its declared error, and an order that fails
        # PACK_FAILED. Both are top-level runs; the failed runs of the batch are children and steps.
        between_the_groups = await database_time(app)
        sent = await app.send(prog.pack_item, PackItemIn(order_id='t1', item='z', damaged=True))
        assert isinstance(sent, perennial.Sent), sent
        top_task = sent.run
        started = await app.start(prog.fulfil_order, OrderIn(order=EXTRA_ORDER, prices=Prices(batch_id='b1:batch', unit_cents=100)))
        assert isinstance(started, perennial.Started), started
        top_order = started.run
        assert await app.wait(top_task, max_wait=END_BOUND) == ItemDamaged(item='z')
        assert await app.wait(top_order, max_wait=END_BOUND) == PackFailed(order_id=EXTRA_ORDER.order_id)
        top_graph_id = await inv.step_run_id(app, top_order, 2, prog.pack_order)
        assert top_graph_id is not None, 'top_order made no child graph'
        top_graph = prog.pack_order.ref(top_graph_id)

        # list_runs: every filter, from the scenario's own runs.
        graphs: dict[str, perennial.WorkflowRunId] = {}
        for order_id, order_run in orders.items():
            graph_id = await inv.step_run_id(app, order_run, 2, prog.pack_order)
            assert graph_id is not None, f'{order_id}: no child graph'
            graphs[order_id] = graph_id
        pack_graphs = {o: prog.pack_order.ref(graph_id) for o, graph_id in graphs.items()}
        workflow_ids = {root.id, *(r.id for r in orders.values()), *(r.id for r in pack_graphs.values()), top_order.id, top_graph.id}
        damaged = packs['o3:g']

        ended_task_runs = {e.event.run_id for e in whole if isinstance(e.event, perennial.TaskRunEndedEvent)}
        for workflow_run in (root, *orders.values(), *pack_graphs.values()):
            recorded = {
                e.event.step
                for e in whole
                if isinstance(e.event, perennial.StepRecordedEvent) and e.event.run_id == workflow_run.id
                and e.event.state in inv.GRAPH_STEP_END_STATES
            }
            steps = [s for s in await inv.steps(app, workflow_run) if not isinstance(s, perennial.StepOpen)]
            # The end of a task step that made a task run is the end of that run. Each other step has its step event.
            task_runs = {
                s.number: s.run.run_id for s in steps
                if s.kind is perennial.StepKind.TASK and isinstance(s, perennial.StepEnded) and isinstance(s.run, perennial.StepHasRun)
            }
            other_steps = {s.number for s in steps} - task_runs.keys()
            # guarantee: E11p
            assert set(task_runs.values()) <= ended_task_runs, (workflow_run.id, task_runs, ended_task_runs)
            # guarantee: E11p
            assert recorded == other_steps, (workflow_run.id, recorded, other_steps)

        async def listed(filter: perennial.RunFilter, *, page_size: int = inv.PAGE_SIZE) -> list[perennial.RunSummary]:
            rows: list[perennial.RunSummary] = []
            after: perennial.PageCursor | None = None
            for _ in range(inv.PAGE_BOUND):
                found = await app.ops.list_runs(filter, page_size=page_size, after=after)
                assert isinstance(found, perennial.Found), found
                rows.extend(found.value.items)
                after = found.value.next_page
                if after is None:
                    return rows
            raise AssertionError('more pages than the bound')

        every = await listed(perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED), page_size=2)
        assert len(every) == len(workflow_ids) and {row.run_id for row in every} == workflow_ids, every
        by_end = {
            perennial.RunEndKind.COMPLETED: {root.id, orders['o1'].id, orders['o2'].id, pack_graphs['o1'].id, pack_graphs['o2'].id},
            perennial.RunEndKind.FAILED: {orders['o3'].id, pack_graphs['o3'].id, top_order.id, top_graph.id},
            perennial.RunEndKind.CANCELLED: set(),
        }
        for kind, expected in by_end.items():
            rows = await listed(perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED, ends=frozenset({kind})))
            assert {row.run_id for row in rows} == expected, (kind, rows)
        assert await listed(perennial.RunFilter.open_workflow_runs()) == []
        for definition, expected in (
            (prog.fulfil_order, {*(r.id for r in orders.values()), top_order.id}),
            (prog.pack_order, {*(r.id for r in pack_graphs.values()), top_graph.id}),
            (prog.fulfil_batch, {root.id}),
        ):
            rows = await listed(perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED, workflow=definition))
            assert {row.run_id for row in rows} == expected, (definition, rows)
        # The not-completed lists hold the runs that an operator can rerun: top-level runs. A failed child run and a failed
        # step task are not in them, and they are in the lists by end.
        assert {row.run_id for row in await listed(perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.LEFT_OUT, ends=perennial.NOT_COMPLETED_ENDS))} == {top_order.id}
        assert {row.run_id for row in await listed(perennial.RunFilter.ended_task_runs(ends=perennial.NOT_COMPLETED_ENDS))} == {top_task.id}
        assert {row.run_id for row in await listed(perennial.RunFilter.ended_task_runs(ends=perennial.NOT_COMPLETED_ENDS, task=prog.pack_item))} == {top_task.id}
        assert await listed(perennial.RunFilter.ended_task_runs(ends=perennial.NOT_COMPLETED_ENDS, task='cmp01_seal_box')) == []
        assert damaged.id not in {row.run_id for row in await listed(perennial.RunFilter.ended_task_runs(ends=perennial.NOT_COMPLETED_ENDS))}
        assert {row.run_id for row in await listed(perennial.RunFilter.ended_task_runs(ends=perennial.NOT_COMPLETED_ENDS))} == {top_task.id}
        assert await listed(perennial.RunFilter.open_task_runs()) == []
        assert await listed(perennial.RunFilter.quarantined_workflow_runs()) == []
        assert {row.run_id for row in await listed(perennial.RunFilter.children_of(root))} == {r.id for r in orders.values()}
        assert {row.run_id for row in await listed(perennial.RunFilter.children_of(orders['o1']))} == {pack_graphs['o1'].id}
        assert await listed(perennial.RunFilter.children_of(pack_graphs['o1'])) == []
        # steps_of lists the task runs of the steps, in step order: the nodes `price` and `report` of the batch (its other
        # nodes are child runs), the three packs of o3 (its seal was skipped), and the reserve and the ship of o1.
        steps_of_root = await listed(perennial.RunFilter.steps_of(root))
        assert [row.name for row in steps_of_root] == ['cmp01_price_batch', 'cmp01_summarize'], steps_of_root
        steps_of_o3_graph = await listed(perennial.RunFilter.steps_of(pack_graphs['o3']))
        assert {row.run_id for row in steps_of_o3_graph} == {packs[f'o3:{item}'].id for item in 'fgh'}, steps_of_o3_graph
        steps_of_o1 = await listed(perennial.RunFilter.steps_of(orders['o1']))
        assert [row.name for row in steps_of_o1] == ['cmp01_reserve_stock', 'cmp01_ship_order'], steps_of_o1
        assert await listed(perennial.RunFilter.reruns_of(root)) == []
        # `before` cuts at a database time between the batch and the two runs that the caller made after it.
        older = {row.run_id for row in await listed(perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED, before=between_the_groups))}
        # guarantee: E01p
        assert older == workflow_ids - {top_order.id, top_graph.id}, older
        # guarantee: E01p
        assert await listed(perennial.RunFilter.ended_task_runs(ends=perennial.NOT_COMPLETED_ENDS, before=between_the_groups)) == []
        later = await database_time(app)
        # guarantee: E01p
        assert {row.run_id for row in await listed(perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED, before=later))} == workflow_ids
        # guarantee: E01p
        assert {row.run_id for row in await listed(perennial.RunFilter.ended_task_runs(ends=perennial.NOT_COMPLETED_ENDS, before=later))} == {top_task.id}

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
            assert isinstance(outcome, perennial.NotRead), (name, outcome)
            assert isinstance(outcome.reason, perennial.RunNotFound), (name, outcome)
            assert outcome.reason.retry is perennial.RetryCondition.NEVER, name

        # The readers go away: the first removal removes, the second finds none, and a read of a removed reader is refused.
        for name in ('paged', 'whole'):
            removed = await app.feed.unregister(name)
            assert isinstance(removed, perennial.ReaderRemoved), (name, removed)
            again = await app.feed.unregister(name)
            assert isinstance(again, perennial.ReaderAlreadyAbsent), (name, again)
            gone = await app.feed.acknowledge_and_read(name, acknowledge_to=starts[name], max_wait=FEED_WAIT)
            assert isinstance(gone, perennial.NotRead) and isinstance(gone.reason, perennial.FeedReaderNotRegistered), (name, gone)

        # outcome_everywhere (the program) and the effects of the program, once each.
        effects = expected_effects(BATCH)
        effects['reserve'] = effects['reserve'] | {EXTRA_ORDER.order_id}
        effects['pack'] = effects['pack'] | {f'{EXTRA_ORDER.order_id}:x'}
        inv.check_effects_once(url, effects)
        await inv.check_no_stuck_run(app)


async def read_in_pages(
    app: perennial.AsyncPerennial, name: str, start: perennial.FeedPosition
) -> list[perennial.EventAtPosition[perennial.FeedEvent]]:
    """The events of the feed that reader `name` reads in pages of `PAGE` events. The reader stops after `PAGES_BEFORE_STOP`
    pages, keeps the text of its last position, and resumes from the parsed text."""
    events: list[perennial.EventAtPosition[perennial.FeedEvent]] = []
    position = start
    pages = 0
    while True:
        window = await app.feed.acknowledge_and_read(name, acknowledge_to=position, max_wait=FEED_WAIT)
        if isinstance(window, perennial.FeedEmpty):
            return events
        assert isinstance(window, perennial.FeedWindow), window
        page = list(window.events[:PAGE])
        events.extend(page)
        position = page[-1].position
        pages += 1
        if pages == PAGES_BEFORE_STOP:
            saved = position.to_text()
            parsed = perennial.FeedPosition.parse(saved)
            assert isinstance(parsed, perennial.Ok), parsed
            position = parsed.value
            assert position.to_text() == saved


def check_positions_dense(events: list[perennial.EventAtPosition[perennial.FeedEvent]]) -> None:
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


def check_event_times(
    events: list[perennial.EventAtPosition[perennial.FeedEvent]], earliest: datetime, latest: datetime
) -> None:
    """Each event carries the database time at which it happened: inside the two clock reads around the program, and no
    run ends before it starts."""
    started: dict[perennial.TaskRunId | perennial.WorkflowRunId, datetime] = {}
    for e in events:
        # guarantee: O1
        assert earliest <= e.at <= latest, f'{e.event!r} at {e.at}, outside {earliest} to {latest}'
        match e.event:
            case perennial.TaskRunSentEvent(run_id=key) | perennial.WorkflowRunStartedEvent(run_id=key):
                started[key] = e.at
            case perennial.TaskRunEndedEvent(run_id=key) | perennial.WorkflowRunEndedEvent(run_id=key):
                # guarantee: O1
                assert started[key] <= e.at, f'{key} ended at {e.at}, before its start at {started[key]}'
            case _:
                pass


def check_one_start_and_one_end_per_run(
    events: list[perennial.EventAtPosition[perennial.FeedEvent]]
) -> set[perennial.TaskRunId | perennial.WorkflowRunId]:
    """Each run has one sent or started event and one ended event, the start before the end in feed order."""
    starts: dict[perennial.TaskRunId | perennial.WorkflowRunId, int] = {}
    ends: dict[perennial.TaskRunId | perennial.WorkflowRunId, int] = {}
    for index, e in enumerate(events):
        match e.event:
            case perennial.TaskRunSentEvent(run_id=key) | perennial.WorkflowRunStartedEvent(run_id=key):
                assert key not in starts, f'{key} started twice'
                starts[key] = index
            case perennial.TaskRunEndedEvent(run_id=key) | perennial.WorkflowRunEndedEvent(run_id=key):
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


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_01_a_reader_never_skips_an_event_that_commits_after_a_later_one(scenario: Scenario) -> None:
    prog = program(PLAN)
    url = scenario.url
    notices = scenario.workers.log_folder / 'notices.txt'
    notices.write_text('')
    scenario.workers.start(
        'tests.e2e.scenarios.programs.console:app_shared_async', name='w1', env={NOTICES_VARIABLE: str(notices)}
    )
    async with open_app(prog.definitions, url) as app:
        await wait_for_workers(app, 1)
        # A send in a caller transaction does not open a partition range. This run opens it.
        warm = await when_range_open(lambda: app.send(prog.pack_item, PackItemIn(order_id='f0', item='w', damaged=False)))
        assert isinstance(warm, perennial.Sent), warm
        registered = await app.feed.register('order', start=perennial.FeedStart.NOW, max_lag=READER_LAG)
        assert isinstance(registered, perennial.ReaderRegistered), registered
        start = registered.position
        async with await psycopg.AsyncConnection.connect(url) as connection:
            async with connection.transaction():
                # The scenario database ends a session that idles in a transaction (harness.py); this one does so on purpose.
                await connection.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
                # The first send writes its feed row in this transaction, which stays open.
                first = await app.transaction(connection).now.send(
                    prog.pack_item, PackItemIn(order_id='f1', item='a', damaged=False)
                )
                assert isinstance(first, perennial.SentOnCommit), first
                pending = await (
                    await connection.execute(
                        'SELECT count(*) FROM perennial.perennial_feed_pending'
                        ' WHERE xact_id = pg_current_xact_id()::text::bigint'
                    )
                ).fetchone()
                # The precondition: the open transaction has written its feed row.
                assert pending is not None and pending[0] >= 1, pending
                # The second send writes its row later and commits at once.
                second = await when_range_open(
                    lambda: app.send(prog.pack_item, PackItemIn(order_id='f2', item='b', damaged=False))
                )
                assert isinstance(second, perennial.Sent), second
                seen, after_second = await read_to_sent_event(app, 'order', start, second.run.id)
                # guarantee: O2
                assert first.run.id not in sent_runs(seen), 'the reader saw a send that was not committed'
        # The transaction is committed. The reader goes on from its position after the second send.
        later, _ = await read_to_sent_event(app, 'order', after_second, first.run.id)
        # guarantee: O2
        assert first.run.id in sent_runs(later), 'the reader never got the send that committed after its position'
        whole = await read_all(app, 'order', start)
        order = [run for run in sent_runs(whole) if run in (first.run.id, second.run.id)]
        # guarantee: O2
        assert order == [second.run.id, first.run.id], order
        ledger.open_gate(url, PACK_GATE)
        for run in (warm.run, first.run, second.run):
            assert isinstance(await app.wait(run, max_wait=END_BOUND), perennial.Completed)
        await inv.check_no_stuck_run(app)


def sent_runs(events: list[perennial.EventAtPosition[perennial.FeedEvent]]) -> list[perennial.TaskRunId]:
    """The task runs of the sent events, in feed order."""
    return [e.event.run_id for e in events if isinstance(e.event, perennial.TaskRunSentEvent)]


async def read_to_sent_event(
    app: perennial.AsyncPerennial, name: str, after: perennial.FeedPosition, run: perennial.TaskRunId
) -> tuple[list[perennial.EventAtPosition[perennial.FeedEvent]], perennial.FeedPosition]:
    """Read window by window after `after` until a window holds the sent event of `run`. Gives the events up to that
    event, and the position of that event."""
    seen: list[perennial.EventAtPosition[perennial.FeedEvent]] = []
    deadline = await database_time(app) + END_BOUND
    while await database_time(app) < deadline:
        window = await app.feed.acknowledge_and_read(name, acknowledge_to=after, max_wait=FEED_WAIT)
        if isinstance(window, perennial.FeedEmpty):
            continue
        assert isinstance(window, perennial.FeedWindow), window
        for e in window.events:
            seen.append(e)
            if isinstance(e.event, perennial.TaskRunSentEvent) and e.event.run_id == run:
                return seen, e.position
        after = window.last_position
    raise AssertionError(f'no sent event of {run.to_text()} within {END_BOUND}: {[repr(e.event) for e in seen]}')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_01_the_feed_holds_a_refused_version_move(scenario: Scenario) -> None:
    prog = version_refusal.program()
    url = scenario.url
    worker = scenario.workers.start('tests.e2e.scenarios.programs.version_refusal:app_shared_async', name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        feed_start = await watch_feed(app, 'refused_move')
        started = await when_range_open(lambda: app.start(prog.version_one, version_refusal.MoveIn(label='m1')))
        assert isinstance(started, perennial.Started), started
        run = started.run
        await wait_suspended_in(app, run, perennial.StepKind.WAIT_FOR_FIRST, what='the run waiting for its signal')
        moved = await app.move_to_version(run, version=2, reason='a version with another first step')
        assert moved == perennial.VersionMoveRecorded(version=2), moved
        sent = await app.signal(run, version_refusal.MoveGo(label='m1'), match_key='m1')
        assert isinstance(sent, perennial.Signaled), sent
        end = await app.wait(run, max_wait=END_BOUND)
        assert end == perennial.Completed(version_refusal.MoveIn(label='m1')), end
        fed = await feed_since(app, 'refused_move', feed_start)
        applied = [e.run_id for e in fed if isinstance(e, perennial.CommandAppliedEvent)]
        # The move is a command that changes no state: it has its own event.
        # guarantee: E11p
        assert applied == [run.id], applied
        refused = [e for e in fed if isinstance(e, perennial.VersionMoveRefusedEvent)]
        # guarantee: E11p
        assert [(e.run_id, e.version) for e in refused] == [(run.id, 2)], refused
        await inv.check_no_stuck_run(app)
