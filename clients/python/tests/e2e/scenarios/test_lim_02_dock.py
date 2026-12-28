# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario LIM-02 (limits): WAIT limits in arrival order, deadlines while waiting, a live bound change, a reuse delay,
per-key limits and a quarantined holder."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final, Literal

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_attempts_match_ledger, check_fresh_app_reads, describe_run, live_worker_id, wait_for_end
from tests.e2e.scenarios.helpers_g import pass_database_time
from tests.e2e.scenarios.mix import start_run, task_step_run
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.dock import (
    COOL_NAME,
    COOL_REUSE_DELAY,
    DOCK_NAME,
    DOCK_RAISED_MAX_OPEN,
    DOOR_NAME,
    CoolIn,
    DoorIn,
    DoorOut,
    ParentIn,
    SessionIn,
    Logged,
    SessionOut,
    UnloadIn,
    Unloaded,
    Cooled,
    dock_gate,
    door_gate,
    program,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]
START_BY: Final = timedelta(seconds=1)
"""The start-by time of the unload and the deadline of the session that wait for a place."""
PAUSED_FOR: Final = timedelta(seconds=2)
"""How long the paused run must keep its place. The body of the waiting run begins 0.07 to 0.11 s after a place comes free
(Python client, 16 cores, three test processes at once)."""


type LimitKey = str | int | perennial.TaskRunId | perennial.WorkflowRunId | perennial.CreatedByNoRun | None
type AnyRunOrId = perennial.AnyRunRef | perennial.TaskRunId | perennial.WorkflowRunId


async def holders(
    app: perennial.AsyncPerennial, name: str, role: Literal[perennial.LimitPlace.HOLDS_PLACE, perennial.LimitPlace.WAITS_FOR_PLACE], key: LimitKey = None
) -> list[perennial.TaskRunId | perennial.WorkflowRunId]:
    found = await app.limits.list_runs(name, role=role, key=key, page_size=inv.PAGE_SIZE)
    # guarantee: R08p
    assert isinstance(found, perennial.Found), found
    return [item.run_id for item in found.value.items]


async def wait_places(
    app: perennial.AsyncPerennial, name: str, *, holding: list[AnyRunOrId], waiting: list[AnyRunOrId], key: LimitKey = None, what: str
) -> None:
    """Wait until the holders and the waiting runs of a limit are exactly the given runs, in the given order."""

    holding_ids = [run if isinstance(run, (perennial.TaskRunId, perennial.WorkflowRunId)) else run.id for run in holding]
    waiting_ids = [run if isinstance(run, (perennial.TaskRunId, perennial.WorkflowRunId)) else run.id for run in waiting]

    async def read() -> bool | None:
        held = await holders(app, name, perennial.LimitPlace.HOLDS_PLACE, key)
        waits = await holders(app, name, perennial.LimitPlace.WAITS_FOR_PLACE, key)
        return True if sorted(map(str, held)) == sorted(map(str, holding_ids)) and waits == waiting_ids else None

    await wait_until(read, bound=STEP_BOUND, what=what)


async def wait_starts(url: str, body: str, count: int, what: str) -> None:
    async def read() -> bool | None:
        return True if len(ledger.body_starts(url, body)) >= count else None

    await wait_until(read, bound=STEP_BOUND, what=what)


def deadline_code(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The code of a deadline end, whichever reason class carries it (see the bug of GRF-02)."""
    # guarantee: R09p
    assert isinstance(outcome, perennial.NotCompleted), outcome
    return str(outcome.reason.code.value)


async def place_of(app: perennial.AsyncPerennial, run: perennial.AnyRunRef) -> perennial.LimitPlace:
    state = await app.state(run)
    # guarantee: R10p
    assert isinstance(state, perennial.Found), state
    return state.value.limit_place


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_lim_02_wait_limits_keep_arrival_order_and_honour_deadlines_bounds_delays_keys_and_quarantine(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.dock:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        # limit_where wait|caller_send: five unloads, a limit of two: the first two hold, the other three wait in order.
        unloads: list[Any] = []
        for number in range(1, 6):
            sent = await when_range_open(lambda number=number: app.send(prog.unload, UnloadIn(ref=f'u{number}')))
            # guarantee: R12p
            assert isinstance(sent, perennial.Sent), sent
            unloads.append(sent.run)
        await wait_places(
            app, DOCK_NAME, holding=unloads[:2], waiting=unloads[2:], what='two holders and three waiting unloads'
        )
        await wait_starts(scenario.url, 'unload', 2, 'two unload bodies at the gate')
        # guarantee: C11
        assert {s.key for s in ledger.body_starts(scenario.url, 'unload')} == {'u1', 'u2'}
        for run in unloads[:2]:
            # guarantee: R33p
            assert await place_of(app, run) is perennial.LimitPlace.HOLDS_PLACE
        for run in unloads[2:]:
            assert await place_of(app, run) is perennial.LimitPlace.WAITS_FOR_PLACE

        # limit_where set_max_open|caller_send: a live bound of three lets the next waiting unload begin at once.
        raised = await app.limits.set_max_open(DOCK_NAME, max_open=DOCK_RAISED_MAX_OPEN, reason='scenario')
        assert raised == perennial.MaxOpenChanged(max_open=DOCK_RAISED_MAX_OPEN, holders_above=0), raised
        await wait_places(
            app, DOCK_NAME, holding=unloads[:3], waiting=unloads[3:], what='three holders after the bound change'
        )
        await wait_starts(scenario.url, 'unload', 3, 'the third unload at the gate')
        assert {s.key for s in ledger.body_starts(scenario.url, 'unload')} == {'u1', 'u2', 'u3'}
        for run in unloads[:3]:
            assert await place_of(app, run) is perennial.LimitPlace.HOLDS_PLACE
        for run in unloads[3:]:
            assert await place_of(app, run) is perennial.LimitPlace.WAITS_FOR_PLACE
        state = await app.limits.state(DOCK_NAME)
        assert isinstance(state, perennial.Found) and state.value.max_open == DOCK_RAISED_MAX_OPEN, state

        # limit_where deadline_waiting|caller_send and |caller_start: a run whose deadline passes while it waits.
        late_unload = await app.send(prog.unload, UnloadIn(ref='late'), start_by=perennial.FirstAttempt(START_BY))
        assert isinstance(late_unload, perennial.Sent), late_unload
        late_session = await app.start(prog.dock_session, SessionIn(ref='late', raises=False), deadline=START_BY)
        assert isinstance(late_session, perennial.Started), late_session
        late_unload_end = await app.wait(late_unload.run, max_wait=STEP_BOUND)
        assert deadline_code(late_unload_end) == 'DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE', late_unload_end
        late_unload_state = await app.state(late_unload.run)
        assert isinstance(late_unload_state, perennial.Found) and late_unload_state.value.state == perennial.RunEnded(
            end=perennial.RunEndKind.DEADLINE_PASSED
        ), late_unload_state
        late_session_end = await wait_for_end(app, late_session.run, bound=STEP_BOUND)
        assert deadline_code(late_session_end) == 'WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE', late_session_end
        await inv.check_end_reads(
            app, late_session.run, perennial.RunEndKind.DEADLINE_PASSED,
            lambda o: isinstance(o, perennial.NotCompleted) and deadline_code(o) == 'WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE',
            subject='late session',
        )
        assert await place_of(app, late_unload.run) is perennial.LimitPlace.PLACE_RELEASED

        # limit_where wait|child_start and wait|graph_child_node: a durable and a graph start a dock_session each.
        parent = await app.start(prog.dock_parent, ParentIn(ref='pd'))
        assert isinstance(parent, perennial.Started), parent

        async def parent_child_waits() -> bool | None:
            return True if len(await holders(app, DOCK_NAME, perennial.LimitPlace.WAITS_FOR_PLACE)) == 3 else None

        await wait_until(parent_child_waits, bound=STEP_BOUND, what="the durable parent's child waiting for a place")
        graph = await app.start(prog.dock_graph, ParentIn(ref='pg'))
        assert isinstance(graph, perennial.Started), graph

        async def graph_child_waits() -> bool | None:
            return True if len(await holders(app, DOCK_NAME, perennial.LimitPlace.WAITS_FOR_PLACE)) == 4 else None

        await wait_until(graph_child_waits, bound=STEP_BOUND, what="the graph's child node waiting for a place")
        waiting = await holders(app, DOCK_NAME, perennial.LimitPlace.WAITS_FOR_PLACE)
        assert waiting[:2] == [run.id for run in unloads[3:]], 'the waiting unloads are first, in arrival order'

        # The gates open one at a time: each place that frees goes to the next waiting run in arrival order.
        # u1 frees: u4 begins; u2 frees: u5 begins; u3 frees: the durable parent's child session begins and ends, which
        # frees its place for the graph's child session.
        async def began(body: str, key: str) -> bool | None:
            return True if any(s.key == key for s in ledger.body_starts(scenario.url, body)) else None

        ledger.open_gate(scenario.url, dock_gate('u1'))
        await wait_until(lambda: began('unload', 'u4'), bound=STEP_BOUND, what='u4 begins when u1 ends')
        assert not await began('unload', 'u5') and not await began('session', 'pd')
        await wait_starts(scenario.url, 'unload', 4, 'u1 released and u4 holds')
        assert await place_of(app, unloads[0]) is perennial.LimitPlace.PLACE_RELEASED
        assert await place_of(app, unloads[3]) is perennial.LimitPlace.HOLDS_PLACE
        assert await place_of(app, unloads[4]) is perennial.LimitPlace.WAITS_FOR_PLACE
        ledger.open_gate(scenario.url, dock_gate('u2'))
        await wait_until(lambda: began('unload', 'u5'), bound=STEP_BOUND, what='u5 begins when u2 ends')
        # guarantee: G08p
        assert not await began('session', 'pd') and not await began('session', 'pg')
        await wait_starts(scenario.url, 'unload', 5, 'u2 released and u5 holds')
        assert await place_of(app, unloads[1]) is perennial.LimitPlace.PLACE_RELEASED
        assert await place_of(app, unloads[4]) is perennial.LimitPlace.HOLDS_PLACE
        ledger.open_gate(scenario.url, dock_gate('u3'))
        await wait_until(lambda: began('session', 'pd'), bound=STEP_BOUND, what='the parent child session begins when u3 ends')
        await wait_until(lambda: began('session', 'pg'), bound=STEP_BOUND, what='the graph child session begins after it')
        ledger.open_gate(scenario.url, dock_gate('u4'))
        ledger.open_gate(scenario.url, dock_gate('u5'))
        parent_end = await wait_for_end(app, parent.run, bound=STEP_BOUND)
        graph_end = await wait_for_end(app, graph.run, bound=STEP_BOUND)
        assert parent_end == perennial.Completed(SessionOut(ref='pd')), f'{parent_end}: {await describe_run(app, parent.run)}'
        assert graph_end == perennial.Completed(SessionOut(ref='pg')), f'{graph_end}: {await describe_run(app, graph.run)}'
        unload_ends: list[object] = []
        for number, run in enumerate(unloads, start=1):
            unload_end = await app.wait(run, max_wait=STEP_BOUND)
            assert unload_end == perennial.Completed(Unloaded(ref=f'u{number}')), (number, unload_end)
            unload_ends.append(unload_end)
        session_starts = ledger.start_times(scenario.url, 'session')
        # guarantee: G08p
        assert session_starts['pd'][0] < session_starts['pg'][0], session_starts
        assert await holders(app, DOCK_NAME, perennial.LimitPlace.HOLDS_PLACE) == []

        # limit_where per_key|caller_start: door A twice and door B: B and the first A run, the second A waits.
        doors: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for door, number in (('A', 1), ('A', 2), ('B', 1)):
            started = await app.start(prog.door_session, DoorIn(door=door, number=number))
            assert isinstance(started, perennial.Started), started
            doors[f'{door}:{number}'] = started.run
        await wait_places(
            app, DOOR_NAME, holding=[doors['A:1']], waiting=[doors['A:2']], key='A', what='door A: one holder, one waiting'
        )
        await wait_places(app, DOOR_NAME, holding=[doors['B:1']], waiting=[], key='B', what='door B holds its own place')
        await wait_starts(scenario.url, 'door', 2, 'the first run of each door at its gate')
        assert {s.key for s in ledger.body_starts(scenario.url, 'door')} == {'A:1', 'B:1'}
        assert await place_of(app, doors['A:1']) is perennial.LimitPlace.HOLDS_PLACE
        assert await place_of(app, doors['A:2']) is perennial.LimitPlace.WAITS_FOR_PLACE
        assert await place_of(app, doors['B:1']) is perennial.LimitPlace.HOLDS_PLACE
        ledger.open_gate(scenario.url, door_gate('A', 1))
        await wait_starts(scenario.url, 'door', 3, 'the second run of door A begins after the first ended')
        assert await place_of(app, doors['A:1']) is perennial.LimitPlace.PLACE_RELEASED
        assert await place_of(app, doors['A:2']) is perennial.LimitPlace.HOLDS_PLACE
        ledger.open_gate(scenario.url, door_gate('A', 2))
        ledger.open_gate(scenario.url, door_gate('B', 1))
        door_ends: dict[str, object] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for label, run in doors.items():
            door, number = label.split(':')
            door_end = await wait_for_end(app, run, bound=STEP_BOUND)
            assert door_end == perennial.Completed(DoorOut(door=door, number=int(number))), (label, door_end)
            await inv.check_workflow_end(
                app, run, perennial.RunEndKind.COMPLETED, perennial.Completed(DoorOut(door=door, number=int(number)))
            )
            door_ends[label] = door_end

        # limit_where held_by_quarantined|caller_start: a session that raises is quarantined and keeps its place.
        bad = await app.start(prog.dock_session, SessionIn(ref='bad', raises=True))
        assert isinstance(bad, perennial.Started), bad

        async def bad_quarantined() -> bool | None:
            read = await app.state(bad.run)
            assert isinstance(read, perennial.Found), read
            return True if isinstance(read.value.state, perennial.WorkflowRunQuarantined) else None

        await wait_until(bad_quarantined, bound=STEP_BOUND, what='the raising session quarantined')
        assert await holders(app, DOCK_NAME, perennial.LimitPlace.HOLDS_PLACE) == [bad.run.id]
        cancelled = await app.cancel(bad.run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='scenario end')
        assert isinstance(cancelled, perennial.Applied), cancelled
        bad_end = await wait_for_end(app, bad.run, bound=STEP_BOUND)
        assert isinstance(bad_end, perennial.NotCompleted) and isinstance(bad_end.reason, perennial.Cancelled), bad_end
        assert bad_end.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR, bad_end
        await inv.check_end_reads(
            app, bad.run, perennial.RunEndKind.CANCELLED,
            lambda o: isinstance(o, perennial.NotCompleted) and isinstance(o.reason, perennial.Cancelled)
            and o.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR,
            subject='bad session',
        )
        assert await holders(app, DOCK_NAME, perennial.LimitPlace.HOLDS_PLACE) == []
        assert await place_of(app, bad.run) is perennial.LimitPlace.PLACE_RELEASED

        # limit_where reuse_delay|caller_send: the second cool_down begins no earlier than the reuse delay after the
        # first run took its place (a place is taken until max(end, taken + place_reuse_delay)).
        first_cool = await app.send(prog.cool_down, CoolIn(ref='c1'))
        second_cool = await app.send(prog.cool_down, CoolIn(ref='c2'))
        assert isinstance(first_cool, perennial.Sent) and isinstance(second_cool, perennial.Sent), (first_cool, second_cool)
        first_cool_end = await app.wait(first_cool.run, max_wait=STEP_BOUND)
        second_cool_end = await app.wait(second_cool.run, max_wait=STEP_BOUND)
        assert first_cool_end == perennial.Completed(prog_cooled('c1')), first_cool_end
        assert second_cool_end == perennial.Completed(prog_cooled('c2')), second_cool_end
        first_state = await app.state(first_cool.run)
        assert isinstance(first_state, perennial.Found), first_state
        cool_starts = ledger.start_times(scenario.url, 'cool')
        gap = cool_starts['c2'][0] - first_state.value.sent_at
        assert gap >= COOL_REUSE_DELAY, f'the second cool_down began {gap} after the first run took its place'
        assert await holders(app, COOL_NAME, perennial.LimitPlace.HOLDS_PLACE) == []

        # Place progression: every limited run that ended released its place.
        for run in (*unloads, *doors.values(), first_cool.run, second_cool.run, late_unload.run, late_session.run, bad.run):
            assert await place_of(app, run) is perennial.LimitPlace.PLACE_RELEASED, run
        pd_id = await inv.step_run_id(app, parent.run, 1, prog.dock_session)
        pg_id = await inv.step_run_id(app, graph.run, 'session', prog.dock_session)
        assert pd_id is not None and pg_id is not None
        for run in (prog.dock_session.ref(pd_id), prog.dock_session.ref(pg_id)):
            assert await place_of(app, run) is perennial.LimitPlace.PLACE_RELEASED, run

        # outcome_everywhere and lineage.
        await inv.check_workflow_end(app, parent.run, perennial.RunEndKind.COMPLETED, parent_end)
        await inv.check_workflow_end(app, graph.run, perennial.RunEndKind.COMPLETED, graph_end)
        pd_ref = prog.dock_session.ref(pd_id)
        pg_ref = prog.dock_session.ref(pg_id)
        pd_end = await app.wait(pd_ref, max_wait=timedelta(0))
        pg_end = await app.wait(pg_ref, max_wait=timedelta(0))
        assert pd_end == perennial.Completed(SessionOut(ref='pd')), pd_end
        assert pg_end == perennial.Completed(SessionOut(ref='pg')), pg_end
        await inv.check_workflow_end(app, pd_ref, perennial.RunEndKind.COMPLETED, pd_end)
        await inv.check_workflow_end(app, pg_ref, perennial.RunEndKind.COMPLETED, pg_end)
        for run, origin in (
            (parent.run, perennial.SentByCaller()), (graph.run, perennial.SentByCaller()),
            (late_session.run, perennial.SentByCaller()), (bad.run, perennial.SentByCaller()),
        ):
            await inv.check_origin(app, run, origin)
        for child_run, parent_ref, parent_step_number in (
            (pd_ref, parent.run, 1), (pg_ref, graph.run, 'session'),
        ):
            parent_step = await app.step(parent_ref, parent_step_number, prog.dock_session)  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the parent runs are a durable and a graph run and the parent step is an int or str; each overload returns the step state for that pair, and both carry facts and an outcome
            assert isinstance(parent_step, perennial.Found) and isinstance(parent_step.value.facts, perennial.StepEnded), parent_step
            await inv.check_origin(app, child_run, perennial.SentByRun(run_id=parent_ref.id, step=parent_step.value.facts.number))

        # history_matches_effects: the task run of every unload, session, door and cool body has one completed attempt,
        # its origin, and its effect; the late unload and sessions have no attempt.
        task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        task_origins: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        task_reads: list[tuple[Any, object]] = []
        for number, run in enumerate(unloads, start=1):
            attempts = await inv.attempts(app, run)
            assert len(attempts) == 1 and isinstance(attempts[0].end, perennial.AttemptCompleted), (number, attempts)
            await inv.check_origin(app, run, perennial.SentByCaller())
            task_runs[('unload', f'u{number}')] = run
            task_origins[('unload', f'u{number}')] = perennial.SentByCaller()
            task_reads.append((run, unload_ends[number - 1]))
        for label, run in doors.items():
            door, number = label.split(':')
            step = await app.step(run, 1, prog.door_hold)
            assert isinstance(step, perennial.Found), (label, step)
            task_run = prog.door_hold.ref(inv.task_run_id_of_step(step.value.facts))
            attempts = await inv.attempts(app, task_run)
            assert len(attempts) == 1 and isinstance(attempts[0].end, perennial.AttemptCompleted), (label, attempts)
            task_runs[('door', label)] = task_run
            task_origins[('door', label)] = perennial.SentByRun(run_id=run.id, step=step.value.facts.number)
            task_reads.append((task_run, door_ends[label]))
        for ref, key, outcome in ((pd_ref, 'pd', pd_end), (pg_ref, 'pg', pg_end)):
            step = await app.step(ref, 1, prog.log_session)
            assert isinstance(step, perennial.Found), (key, step)
            task_run = prog.log_session.ref(inv.task_run_id_of_step(step.value.facts))
            attempts = await inv.attempts(app, task_run)
            assert len(attempts) == 1 and isinstance(attempts[0].end, perennial.AttemptCompleted), (key, attempts)
            assert await app.wait(task_run, max_wait=timedelta(0)) == perennial.Completed(Logged(ref=key))
            task_runs[('session', key)] = task_run
            task_origins[('session', key)] = perennial.SentByRun(run_id=ref.id, step=step.value.facts.number)
            task_reads.append((task_run, perennial.Completed(Logged(ref=key))))
        for run, check, outcome in ((first_cool.run, 'c1', first_cool_end), (second_cool.run, 'c2', second_cool_end)):
            attempts = await inv.attempts(app, run)
            assert len(attempts) == 1 and isinstance(attempts[0].end, perennial.AttemptCompleted), (check, attempts)
            await inv.check_origin(app, run, perennial.SentByCaller())
            task_runs[('cool', check)] = run
            task_origins[('cool', check)] = perennial.SentByCaller()
            task_reads.append((run, outcome))
        assert await inv.attempts(app, late_unload.run) == ()
        await check_attempts_match_ledger(app, scenario.url, task_runs)
        for key, task_run in task_runs.items():
            await inv.check_origin(app, task_run, task_origins[key])
        await check_fresh_app_reads(
            prog.definitions, scenario.url,
            [
                (parent.run, parent_end), (graph.run, graph_end), (pd_ref, pd_end), (pg_ref, pg_end),
                (late_unload.run, late_unload_end), (late_session.run, late_session_end), (bad.run, bad_end),
                *task_reads,
            ],
        )

        # effects_once and bodies_bounded: every begun run ran once; the late runs never began.
        inv.check_effects_once(
            scenario.url,
            {
                'unload': {f'u{n}' for n in range(1, 6)}, 'session': {'pd', 'pg'},
                'door': {'A:1', 'A:2', 'B:1'}, 'cool': {'c1', 'c2'},
            },
        )
        starts: dict[tuple[str, str], int] = {('unload', f'u{n}'): 1 for n in range(1, 6)}
        starts.update({('session', 'pd'): 1, ('session', 'pg'): 1, ('cool', 'c1'): 1, ('cool', 'c2'): 1})
        starts.update({('door', key): 1 for key in ('A:1', 'A:2', 'B:1')})
        inv.check_body_starts(scenario.url, starts)
        await inv.check_no_stuck_run(app)


def prog_cooled(ref: str) -> Cooled:
    return Cooled(ref=ref)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_lim_02_a_paused_run_keeps_its_place_and_the_run_that_waits_for_it_does_not_begin(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.dock:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        holder = await start_run(app, prog.door_session, DoorIn(door='A', number=1))
        await wait_starts(scenario.url, 'door', 1, 'the step of the first run at its gate')
        waiter = await start_run(app, prog.door_session, DoorIn(door='A', number=2))
        await wait_places(app, DOOR_NAME, holding=[holder], waiting=[waiter], key='A', what='one holder, one waiting run')

        paused = await app.pause(holder, reason='scenario')
        assert isinstance(paused, perennial.Applied), paused
        # The step of the paused run ends, so the run has no open work left: it stays open by its pause alone.
        ledger.open_gate(scenario.url, door_gate('A', 1))
        step = await task_step_run(app, holder, 1, prog.door_hold)
        step_end = await app.wait(step, max_wait=STEP_BOUND)
        assert step_end == perennial.Completed(DoorOut(door='A', number=1)), step_end
        await pass_database_time(app, PAUSED_FOR, 'the pause')
        state = await app.state(holder)
        assert isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.WorkflowRunPaused), state
        held = await holders(app, DOOR_NAME, perennial.LimitPlace.HOLDS_PLACE, 'A')
        waiting = await holders(app, DOOR_NAME, perennial.LimitPlace.WAITS_FOR_PLACE, 'A')
        # guarantee: R09p
        assert (held, waiting) == ([holder.id], [waiter.id]), f'the paused run lost its place: holds {held}, waits {waiting}'
        # guarantee: R09p
        assert {start.key for start in ledger.body_starts(scenario.url, 'door')} == {'A:1'}, 'the waiting run began'

        resumed = await app.resume(holder, reason='scenario')
        assert isinstance(resumed, perennial.Applied), resumed
        holder_end = await wait_for_end(app, holder, bound=STEP_BOUND)
        assert holder_end == perennial.Completed(DoorOut(door='A', number=1)), holder_end
        await wait_places(app, DOOR_NAME, holding=[waiter], waiting=[], key='A', what='the place goes to the waiting run')
        ledger.open_gate(scenario.url, door_gate('A', 2))
        waiter_end = await wait_for_end(app, waiter, bound=STEP_BOUND)
        assert waiter_end == perennial.Completed(DoorOut(door='A', number=2)), waiter_end
        inv.check_effects_once(scenario.url, {'door': {'A:1', 'A:2'}})
        await inv.check_no_stuck_run(app)
