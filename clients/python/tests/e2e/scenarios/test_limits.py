# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Limit scenarios of the catalog (LIM-...), on live workers."""

from __future__ import annotations

from datetime import timedelta
from typing import Final, cast

import psycopg
import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads
from tests.e2e.scenarios.helpers_feed import feed_since, watch_feed
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until, when_range_open
from tests.e2e.scenarios.programs.common import DEATH_SPAN, Mode
from tests.e2e.scenarios.programs.limits import (
    LIMIT_MAX_OPEN,
    LIMIT_NAME,
    VENDOR_GATE,
    CallIn,
    OrchestrateIn,
    Refusals,
    Resume,
    SessionIn,
    program,
)

STEP_BOUND: Final = timedelta(seconds=60)
"""How long a gated body, a refusal or an arrival may take to show on a loaded machine."""

DELAY: Final = timedelta(seconds=3)
"""The delay of the send that arrives at the full limit."""

RECOVERY_BOUND: Final = DEATH_SPAN + timedelta(seconds=60)
"""From the kill to the end of the orchestrating run: no recovery is needed (it is suspended), so only the boot of a
new worker and the wake-up count."""

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]


def is_run_limit_full(refused: object) -> bool:  # SAFETY: `refused` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    return (
        isinstance(refused, (horsies.NotSent, horsies.NotStarted))
        and isinstance(refused.reason, horsies.RunLimitFull)
        and refused.reason.limit == LIMIT_NAME
        and refused.reason.max_open == LIMIT_MAX_OPEN
    )


def is_refused_call(outcome: object) -> bool:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """A step or node outcome of a call that the full limit refused: failed by horsies with RUN_LIMIT_FULL."""
    return (
        isinstance(outcome, horsies.NotCompleted)
        and isinstance(outcome.reason, horsies.BuiltInFailure)
        and outcome.reason.code is horsies.BuiltInCode.RUN_LIMIT_FULL
    )


async def places_held(app: horsies.AsyncHorsies) -> tuple[horsies.RunSummary, ...]:
    found = await app.limits.list_runs(LIMIT_NAME, role=horsies.LimitPlace.HOLDS_PLACE, page_size=inv.PAGE_SIZE)
    # guarantee: R08p
    assert isinstance(found, horsies.Found), found
    return found.value.items


async def wait_suspended_waiting(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef) -> None:
    """The run waits for its Resume signal: a WAIT_FOR_FIRST step is open and its last wake-up ended RE_ARMED: the wait has a time."""

    async def read() -> bool | None:
        waiting = any(
            isinstance(s, horsies.StepOpen) and s.kind is horsies.StepKind.WAIT_FOR_FIRST for s in await inv.steps(app, run)
        )
        wake_ups = inv.events_of(await inv.history(app, run), horsies.WakeUpEndedEvent)
        return True if waiting and wake_ups and wake_ups[-1].ended_how is horsies.WakeUpEndCode.RE_ARMED else None

    await wait_until(read, bound=STEP_BOUND, what='the orchestrating run suspended at its Resume wait')


async def check_refused_step(
    app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, number: int, definition: inv.AnyDefinition, kind: horsies.StepKind
) -> None:
    """The call of step `number` ended FAILED with no run, and its outcome is the refusal."""
    # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts and an outcome
    found = cast(
        'horsies.StepReadOutcome[horsies.StepState[object, object, object]]',
        await app.step(run, number, definition),  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts and an outcome
    )
    # guarantee: D20p
    assert isinstance(found, horsies.Found), found
    facts = found.value.facts
    # guarantee: G08p
    assert facts.kind is kind, facts
    # guarantee: S1
    assert isinstance(facts, horsies.StepEnded), facts
    # guarantee: W10
    assert facts.run == horsies.StepHasNoRun(), facts
    # guarantee: S14
    assert facts.end is horsies.RunEndKind.FAILED, facts
    assert is_refused_call(found.value.outcome), found.value.outcome
    assert isinstance(found.value.outcome, horsies.NotCompleted) and isinstance(found.value.outcome.reason, horsies.BuiltInFailure)
    detail = found.value.outcome.reason.detail
    assert detail is not None and LIMIT_NAME in detail, found.value.outcome


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_lim_01_a_full_refuse_limit_refuses_every_way_of_making_a_run_and_a_recorded_refusal_replays_the_same(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    locator = f'tests.e2e.scenarios.programs.limits:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)

        # S1: a batch that meets the limit on its second item writes nothing, not even the first item.
        items = tuple(horsies.SendItem(CallIn(ref=f'batch-{n}', hold=False)) for n in range(3))
        batch = await when_range_open(lambda: app.send_batch(prog.call_vendor, items))
        assert isinstance(batch, horsies.NotSent) and isinstance(batch.reason, horsies.BatchItemRunLimitFull), batch
        assert batch.reason.item == 1 and batch.reason.limit == LIMIT_NAME, batch.reason
        assert await places_held(app) == (), 'the refused batch holds a place'

        # A start batch that meets the limit on its second item starts no item.
        start_items = (horsies.StartItem(SessionIn(ref='sb-0')), horsies.StartItem(SessionIn(ref='sb-1')))
        start_batch = await app.start_batch(prog.vendor_session, start_items)
        # guarantee: S1
        assert isinstance(start_batch, horsies.NotStarted) and isinstance(start_batch.reason, horsies.BatchItemRunLimitFull), start_batch
        assert start_batch.reason.item == 1 and start_batch.reason.limit == LIMIT_NAME, start_batch.reason
        assert await places_held(app) == (), 'the refused start batch holds a place'

        # One run holds the only place at the gate.
        sent = await app.send(prog.call_vendor, CallIn(ref='holder', hold=True))
        assert isinstance(sent, horsies.Sent), sent
        holder = sent.run

        async def holder_at_gate() -> bool | None:
            return True if ledger.body_starts(scenario.url, 'vendor') else None

        await wait_until(holder_at_gate, bound=STEP_BOUND, what='the holder body at its gate')
        held = await places_held(app)
        assert [h.run for h in held] == [holder.id], f'places held: {held}'
        limit_state = await app.limits.state(LIMIT_NAME)
        assert isinstance(limit_state, horsies.Found) and limit_state.value.max_open == LIMIT_MAX_OPEN, limit_state

        # R08: the caller refusals, with the limit and its live bound. S1/D20: nothing is written.
        refused_send = await app.send(prog.call_vendor, CallIn(ref='caller-send', hold=False))
        assert isinstance(refused_send, horsies.NotSent) and is_run_limit_full(refused_send), refused_send
        refused_start = await app.start(prog.vendor_session, SessionIn(ref='caller-start'))
        assert isinstance(refused_start, horsies.NotStarted) and is_run_limit_full(refused_start), refused_start
        delayed = await app.send(prog.call_vendor, CallIn(ref='delayed', hold=False), delay=DELAY)
        assert isinstance(delayed, horsies.Sent), delayed

        # D20, G08: a durable that steps and runs a child, and a graph with a child node.
        orchestrated = await app.start(prog.orchestrate, OrchestrateIn(ref='orch'))
        assert isinstance(orchestrated, horsies.Started), orchestrated
        graphed = await app.start(prog.vendor_graph, SessionIn(ref='graph'))
        assert isinstance(graphed, horsies.Started), graphed

        graph_end = await app.wait(graphed.run, max_wait=STEP_BOUND)
        assert isinstance(graph_end, horsies.NotCompleted) and isinstance(graph_end.reason, horsies.EndJoinNotMet), graph_end
        delayed_end = await app.wait(delayed.run, max_wait=STEP_BOUND)
        assert isinstance(delayed_end, horsies.NotCompleted), delayed_end
        assert isinstance(delayed_end.reason, horsies.Cancelled), delayed_end
        assert delayed_end.reason.code is horsies.CancelCause.REFUSED_BY_RUN_LIMIT, delayed_end
        await wait_suspended_waiting(app, orchestrated.run)
        assert [h.run for h in await places_held(app)] == [holder.id], 'a refused call took the place'

        # The place frees; the worker dies while the orchestrating run waits; a fresh worker replays it.
        ledger.open_gate(scenario.url, VENDOR_GATE)
        holder_end = await app.wait(holder, max_wait=STEP_BOUND)
        assert holder_end == horsies.Completed('holder'), holder_end
        holder_state = await app.state(holder)
        assert isinstance(holder_state, horsies.Found) and holder_state.value.state == horsies.RunEnded(
            end=horsies.RunEndKind.COMPLETED
        ), holder_state
        assert await places_held(app) == (), 'the place is still held after the holder ended'
        first.kill_tree()
        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        signaled = await app.signal(orchestrated.run, Resume(note='go'))
        assert isinstance(signaled, horsies.Signaled), signaled
        end = await app.wait(orchestrated.run, max_wait=RECOVERY_BOUND)
        assert end == horsies.Completed(Refusals(step_code='RUN_LIMIT_FULL', child_code='RUN_LIMIT_FULL')), end

        # outcome_everywhere.
        await inv.check_workflow_end(app, orchestrated.run, horsies.RunEndKind.COMPLETED, end)
        await inv.check_end_reads(
            app, graphed.run, horsies.RunEndKind.FAILED,
            lambda o: isinstance(o, horsies.NotCompleted) and isinstance(o.reason, horsies.EndJoinNotMet), subject='graph',
        )
        await inv.check_end_reads(
            app, delayed.run, horsies.RunEndKind.CANCELLED,
            lambda o: isinstance(o, horsies.NotCompleted) and isinstance(o.reason, horsies.Cancelled)
            and o.reason.code is horsies.CancelCause.REFUSED_BY_RUN_LIMIT,
            subject='delayed send',
        )
        await check_refused_step(app, orchestrated.run, 1, prog.call_vendor, horsies.StepKind.TASK)
        await check_refused_step(app, orchestrated.run, 2, prog.vendor_session, horsies.StepKind.CHILD)
        node = await app.step(graphed.run, 'session', prog.vendor_session)
        assert isinstance(node, horsies.Found) and is_refused_call(node.value.outcome), node
        assert isinstance(node.value.facts, horsies.StepEnded) and node.value.facts.run == horsies.StepHasNoRun(), node
        assert isinstance(node.value.outcome, horsies.NotCompleted) and isinstance(node.value.outcome.reason, horsies.BuiltInFailure), node.value.outcome
        assert node.value.outcome.reason.detail == 'child workflow run limit is full (REFUSE)', node.value.outcome

        # effects_once, bodies_bounded: only the holder ever ran a body.
        inv.check_effects_once(scenario.url, {'vendor': {'holder'}})
        inv.check_body_starts(scenario.url, {('vendor', 'holder'): 1})

        # history_matches_effects: the holder's one attempt completed and is the attempt that applied the effect.
        attempts = await inv.attempts(app, holder)
        assert len(attempts) == 1 and isinstance(attempts[0], horsies.AttemptEnded), attempts
        assert isinstance(attempts[0].end, horsies.AttemptCompleted), attempts[0]
        applied = ledger.effects(scenario.url)
        assert [e.attempt for e in applied] == [attempts[0].number], (applied, attempts)

        # Nothing was written for a refused call: the only run that did not complete is the delayed one, and no
        # run of vendor_session exists (the caller start, the child step and the child node were all refused).
        not_completed = await app.ops.list_runs(horsies.RunFilter.ended_task_runs(ends=horsies.NOT_COMPLETED_ENDS), page_size=inv.PAGE_SIZE)
        assert isinstance(not_completed, horsies.Found), not_completed
        assert [r.run for r in not_completed.value.items] == [delayed.run.id], not_completed.value.items
        for workflow, wanted_runs in (
            (prog.vendor_session, set()),
            (prog.orchestrate, {orchestrated.run.id}),
            (prog.vendor_graph, {graphed.run.id}),
        ):
            found_runs = await app.ops.list_runs(
                horsies.RunFilter.workflow_runs(workflow=workflow), page_size=inv.PAGE_SIZE
            )
            assert isinstance(found_runs, horsies.Found), found_runs
            assert {item.run for item in found_runs.value.items} == wanted_runs, (workflow, found_runs.value.items)
        refused_tasks = await app.ops.list_runs(
            horsies.RunFilter.ended_task_runs(ends=horsies.NOT_COMPLETED_ENDS, task=prog.call_vendor), page_size=inv.PAGE_SIZE
        )
        assert isinstance(refused_tasks, horsies.Found)
        assert [item.run for item in refused_tasks.value.items] == [delayed.run.id], refused_tasks.value.items
        with psycopg.connect(scenario.url, autocommit=True) as connection:
            task_rows = connection.execute('SELECT count(*) FROM horsies.horsies_task_runs').fetchone()
        assert task_rows is not None and task_rows[0] == 2, f'task run rows written: {task_rows} (only holder and delayed)'

        # outcome_everywhere on a fresh app, no_stuck_run, and the kill left no lost wake-up (the run was suspended,
        # not running).
        await check_fresh_app_reads(
            prog.definitions, scenario.url,
            [(orchestrated.run, end), (graphed.run, graph_end), (delayed.run, delayed_end), (holder, holder_end)],
        )
        await inv.check_no_stuck_run(app)
        await inv.check_lost_wake_ups(app, orchestrated.run, killed_worker, require_loss=False)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_lim_01_a_key_answers_before_the_run_limit(scenario: Scenario) -> None:
    prog = program(Mode.SHARED_ASYNC)
    worker = scenario.workers.start('tests.e2e.scenarios.programs.limits:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        key = horsies.Once('lim01-key-first', keep=timedelta(minutes=1))
        first = await when_range_open(lambda: app.send_keyed(prog.call_vendor, CallIn(ref='holder-key', hold=True), key=key))
        assert isinstance(first, horsies.Sent) and not first.already_sent, first

        async def holder_at_gate() -> bool | None:
            return True if any(s.key == 'holder-key' for s in ledger.body_starts(scenario.url, 'vendor')) else None

        await wait_until(holder_at_gate, bound=STEP_BOUND, what='the keyed holder at its gate')
        replay = await app.send_keyed(prog.call_vendor, CallIn(ref='holder-key', hold=True), key=key)
        # guarantee: R03p
        assert isinstance(replay, horsies.Sent) and replay.already_sent and replay.run == first.run, replay
        conflict = await app.send_keyed(prog.call_vendor, CallIn(ref='other-input', hold=False), key=key)
        # guarantee: R03p
        assert isinstance(conflict, horsies.KeyConflict) and conflict.run == first.run, conflict
        refused = await app.send_keyed(
            prog.call_vendor, CallIn(ref='new-key', hold=False), key=horsies.Once('lim01-key-second', keep=timedelta(minutes=1))
        )
        assert is_run_limit_full(refused), refused
        ledger.open_gate(scenario.url, VENDOR_GATE)
        assert await app.wait(first.run, max_wait=STEP_BOUND) == horsies.Completed('holder-key')
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_lim_01_the_feed_holds_the_end_of_a_refused_task_step(scenario: Scenario) -> None:
    prog = program(Mode.SHARED_ASYNC)
    worker = scenario.workers.start('tests.e2e.scenarios.programs.limits:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        feed_start = await watch_feed(app, 'refused_step')
        started = await when_range_open(lambda: app.start(prog.two_steps, SessionIn(ref='two')))
        assert isinstance(started, horsies.Started), started
        run = started.run

        async def first_step_at_gate() -> bool | None:
            return True if any(s.key == 'two-first' for s in ledger.body_starts(scenario.url, 'vendor')) else None

        await wait_until(first_step_at_gate, bound=STEP_BOUND, what='the body of the first step at its gate')
        ledger.open_gate(scenario.url, VENDOR_GATE)
        end = await app.wait(run, max_wait=STEP_BOUND)
        assert end == horsies.Completed('RUN_LIMIT_FULL'), end
        fed = await feed_since(app, 'refused_step', feed_start)
        # Step 1 has a task run and step 2 has none; the later steps are the wait of the function.
        recorded = [
            (e.step, e.kind, e.state)
            for e in fed
            if isinstance(e, horsies.StepRecordedEvent) and e.run == run.id and e.step in (1, 2)
        ]
        # guarantee: E11p
        assert recorded == [(2, horsies.StepKind.TASK, horsies.StepStateCode.FAILED)], f'feed end of the refused step: {recorded}'
        await inv.check_no_stuck_run(app)
