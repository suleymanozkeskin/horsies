# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""End-hook scenarios of the catalog (HOK-...), on live workers."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Final, cast

import pytest

import perennial

import perennial.sets
from tests.e2e.scenarios.helpers_feed import feed_since, watch_feed
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads
from tests.e2e.scenarios.helpers_g import database_time
from tests.e2e.scenarios.programs import notifications as hook_program
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.notifications import (
    HOOK_GATE,
    LATE_QUEUE,
    Audited,
    Dispatched,
    HookDone,
    OrderIn,
    Receipt,
    Release,
    ShipIn,
    hook_key,
)
from tests.e2e.scenarios.test_composition import RECOVERY_BOUND, STEP_BOUND, worker_id_of

HOK_01_MODES: Final = [
    pytest.param(Mode.SHARED_ASYNC, id='shared_async'),
    pytest.param(Mode.ISOLATED, id='isolated'),
]

# The hook runs of the scenario (the specification, counted from the program): graph run hooks 2 (one per graph),
# label node hooks 2, charge step hooks 2, audit_trail hooks 2, slow_hook 1 (the second order's hook is refused).
EXPECTED_HOOK_RUNS: Final = 9


async def hook_runs(
    app: perennial.AsyncPerennial, subject: perennial.AnyWorkflowRunRef, *, step: int | str | None, count: int, what: str
) -> tuple[perennial.TaskRunId | perennial.WorkflowRunId, ...]:
    """The runs that the end hooks of a run or one of its steps started, once there are `count` of them."""

    async def read() -> tuple[perennial.TaskRunId | perennial.WorkflowRunId, ...] | None:
        if step is None:
            found = await app.end_hooks(subject)
        elif isinstance(step, int):
            # guarantee: D36p
            assert isinstance(subject, perennial.DurableRunRef), subject
            found = await app.end_hooks(subject, step=step)
        else:
            # guarantee: D66p
            assert isinstance(subject, perennial.GraphRunRef), subject
            found = await app.end_hooks(subject, step=step)
        if not isinstance(found, perennial.Found):
            return None
        return found.value.runs if len(found.value.runs) == count else None

    return await wait_until(read, bound=STEP_BOUND, what=what)


async def task_hook_runs(
    app: perennial.AsyncPerennial, subject: perennial.AnyWorkflowRunRef, *, step: int | str | None, count: int, what: str
) -> tuple[perennial.TaskRunId, ...]:
    """The task hook runs that the end hooks of a run or one of its steps started."""
    run_ids: list[perennial.TaskRunId] = []
    for run_id in await hook_runs(app, subject, step=step, count=count, what=what):
        # guarantee: R56p
        assert isinstance(run_id, perennial.TaskRunId), run_id
        run_ids.append(run_id)
    return tuple(run_ids)


def task_hook_id(run_id: perennial.TaskRunId | perennial.WorkflowRunId) -> perennial.TaskRunId:
    assert isinstance(run_id, perennial.TaskRunId), run_id
    return run_id


def workflow_hook_id(run_id: perennial.TaskRunId | perennial.WorkflowRunId) -> perennial.WorkflowRunId:
    assert isinstance(run_id, perennial.WorkflowRunId), run_id
    return run_id


async def wait_wait_open(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, what: str) -> None:
    async def read() -> bool | None:
        steps = await inv.steps(app, run)
        return True if any(isinstance(s, perennial.StepOpen) and s.kind is perennial.StepKind.WAIT_FOR_FIRST for s in steps) else None

    await wait_until(read, bound=STEP_BOUND, what=what)


async def node_step_number(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, node: str, definition: inv.AnyDefinition
) -> int:
    # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts
    read = cast(
        'perennial.sets.GraphStepReadOutcome[perennial.StepState[object, object, object]] | perennial.sets.DurableStepReadOutcome[perennial.StepState[object, object, object]]',
        await app.step(run, node, definition),  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts
    )
    assert isinstance(read, perennial.Found), read
    return read.value.facts.number


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', HOK_01_MODES)
async def test_hok_01_end_hooks_on_every_trigger_with_typed_inputs_a_failing_hook_a_full_limit_and_a_killed_hook_worker(
    scenario: Scenario, mode: Mode
) -> None:
    prog = hook_program.program(mode)
    locator = f'tests.e2e.scenarios.programs.notifications:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await worker_id_of(app, first.pid)
        feed_start = await watch_feed(app, 'hok01')
        url = scenario.url

        # Two graph runs: one completes, one fails (its label node ends with a declared error).
        started_g1 = await when_range_open(lambda: app.start(prog.shipment, ShipIn(order_id='g1', label_fails=False)))
        assert isinstance(started_g1, perennial.Started), started_g1
        g1 = started_g1.run
        started_g2 = await app.start(prog.shipment, ShipIn(order_id='g2', label_fails=True))
        assert isinstance(started_g2, perennial.Started), started_g2
        g2 = started_g2.run
        end_g1 = await app.wait(g1, max_wait=STEP_BOUND)
        assert end_g1 == perennial.Completed(Dispatched(order_id='g1')), end_g1
        end_g2 = await app.wait(g2, max_wait=STEP_BOUND)
        assert isinstance(end_g2, perennial.NotCompleted) and isinstance(end_g2.reason, perennial.EndJoinNotMet), end_g2

        graph_hooks = {
            'g1': await task_hook_runs(app, g1, step=None, count=1, what='g1: the run end hook'),
            'g2': await task_hook_runs(app, g2, step=None, count=1, what='g2: the run end hook'),
        }
        label_hooks = {
            'g1': await task_hook_runs(app, g1, step='label', count=1, what='g1: the label node hook'),
            'g2': await task_hook_runs(app, g2, step='label', count=1, what='g2: the label node hook'),
        }
        label_step = {'g1': await node_step_number(app, g1, 'label', prog.label_task),
                      'g2': await node_step_number(app, g2, 'label', prog.label_task)}

        # Two order runs: o1 is released and completes; o2 is cancelled. Both charge first; o2 holds pack at its gate.
        started_o1 = await app.start(prog.order_flow, OrderIn(order_id='o1'))
        assert isinstance(started_o1, perennial.Started), started_o1
        o1 = started_o1.run
        await wait_wait_open(app, o1, 'o1: the Release wait open')
        async def o1_pack_done() -> bool | None:
            return True if any(e.effect == 'pack' and e.key == 'o1' for e in ledger.effects(url)) else None

        await wait_until(o1_pack_done, bound=STEP_BOUND, what='o1: pack finished before release')
        charge_hooks = {'o1': await task_hook_runs(app, o1, step=1, count=1, what='o1: the charge step hook')}
        released = await app.signal(o1, Release(reason='paid'), match_key='o1')
        assert isinstance(released, perennial.Signaled), released
        end_o1 = await app.wait(o1, max_wait=STEP_BOUND)
        assert end_o1 == perennial.Completed(Receipt(order_id='o1')), end_o1
        order_hooks = {'o1': await hook_runs(app, o1, step=None, count=2, what='o1: the two run end hooks')}

        async def slow_hook_standing() -> bool | None:
            return True if [s for s in ledger.body_starts(url, 'slow_hook') if s.key == 'o1'] else None

        await wait_until(slow_hook_standing, bound=STEP_BOUND, what='o1: slow_hook standing at its gate')

        started_o2 = await app.start(prog.order_flow, OrderIn(order_id='o2', hold_pack=True))
        assert isinstance(started_o2, perennial.Started), started_o2
        o2 = started_o2.run
        await wait_wait_open(app, o2, 'o2: the Release wait open')
        async def o2_pack_at_gate() -> bool | None:
            return True if any(s.key == 'o2' for s in ledger.body_starts(url, 'pack')) else None

        await wait_until(o2_pack_at_gate, bound=STEP_BOUND, what='o2: pack standing at its gate')
        charge_hooks['o2'] = await task_hook_runs(app, o2, step=1, count=1, what='o2: the charge step hook')
        cancelled = await app.cancel(o2, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='cancel o2')
        assert isinstance(cancelled, perennial.Applied), cancelled
        end_o2 = await app.wait(o2, max_wait=STEP_BOUND)
        assert isinstance(end_o2, perennial.NotCompleted) and isinstance(end_o2.reason, perennial.Cancelled), end_o2
        order_hooks['o2'] = await hook_runs(app, o2, step=None, count=1, what='o2: the one run end hook that started')
        # guarantee: R18p
        assert (pack_hooks_o2 := await task_hook_runs(app, o2, step=2, count=1, what='o2: the cancelled pack step hook')), 'pack_hooks_o2: no hook run'
        pack_hook_o2_end = await app.wait(prog.notify_pack.ref(pack_hooks_o2[0]), max_wait=STEP_BOUND)
        assert pack_hook_o2_end == perennial.Completed(HookDone(hook='pack')), pack_hook_o2_end
        audit_hooks = {
            'o1': workflow_hook_id(order_hooks['o1'][0]),
            'o2': workflow_hook_id(order_hooks['o2'][0]),
        }

        # Every hook run except slow_hook ends before the kill.
        for order_id, audit_run_id in audit_hooks.items():
            audited = await app.wait(prog.audit_trail.ref(audit_run_id), max_wait=STEP_BOUND)
            assert audited == perennial.Completed(Audited(order_id=order_id)), audited
        for runs in graph_hooks.values():
            done = await app.wait(prog.notify_graph_end.ref(runs[0]), max_wait=STEP_BOUND)
            assert done == perennial.Completed(HookDone(hook='graph_end')), done
        for runs in charge_hooks.values():
            done = await app.wait(prog.notify_charge.ref(runs[0]), max_wait=STEP_BOUND)
            assert done == perennial.Completed(HookDone(hook='charge')), done
        for runs in label_hooks.values():
            failed = await app.wait(prog.notify_label.ref(runs[0]), max_wait=STEP_BOUND)
            assert isinstance(failed, perennial.NotCompleted) and isinstance(failed.reason, perennial.BuiltInFailure), failed
            assert failed.reason.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION, failed

        # The kill: the worker of slow_hook dies while the hook stands at its gate; a fresh worker finishes it.
        first.kill_tree()
        second = scenario.workers.start(locator, name='w2')
        await worker_id_of(app, second.pid)
        ledger.open_gate(url, HOOK_GATE)
        slow = prog.slow_hook.ref(task_hook_id(order_hooks['o1'][1]))
        slow_end = await app.wait(slow, max_wait=RECOVERY_BOUND)
        assert slow_end == perennial.Completed(HookDone(hook='slow')), slow_end

        # outcome_everywhere: the subjects ended as run; no hook changed one.
        await inv.check_workflow_end(app, g1, perennial.RunEndKind.COMPLETED, end_g1)
        await inv.check_workflow_not_completed(
            app, g2, perennial.RunEndKind.FAILED, perennial.EndJoinNotMet, perennial.ReasonCode.END_JOIN_NOT_MET
        )
        await inv.check_workflow_end(app, o1, perennial.RunEndKind.COMPLETED, end_o1)
        await inv.check_workflow_not_completed(
            app, o2, perennial.RunEndKind.CANCELLED, perennial.Cancelled, perennial.CancelCause.CANCELLED_BY_OPERATOR
        )

        # The refused hook: the second order's slow_hook found the one place held.
        refused = inv.events_of(await inv.history(app, o2), perennial.EndHookNotStartedEvent)
        assert len(refused) == 1, f'o2: {refused}'
        # The position of the refused hook in the list is the subject of the bug test `test_hok_01_bug_...`.
        assert (refused[0].step, refused[0].code) == (None, 'RUN_LIMIT_FULL'), refused[0]
        assert inv.events_of(await inv.history(app, o1), perennial.EndHookNotStartedEvent) == []
        not_started = [e for e in await feed_since(app, 'hok01', feed_start) if isinstance(e, perennial.EndHookNotStartedEvent)]
        # guarantee: E11p
        assert [(e.run_id, e.step, e.code) for e in not_started] == [(o2.id, None, 'RUN_LIMIT_FULL')], not_started

        # The attempts of the hooks: the graph end hook retried after its first attempt raised; the label hook
        # failed with the unhandled exception; the charge and audit hooks each completed in one attempt.
        for order_id, runs in graph_hooks.items():
            facts = await inv.attempts(app, prog.notify_graph_end.ref(runs[0]))
            assert len(facts) == 2, f'{order_id}: graph end hook attempts {facts}'
            first_end = facts[0].end
            assert isinstance(first_end, perennial.AttemptEndedByEngine), facts[0]
            assert first_end.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION, facts[0]
            assert isinstance(facts[1], perennial.AttemptEnded) and isinstance(facts[1].end, perennial.AttemptCompleted), facts[1]
        for order_id, runs in label_hooks.items():
            facts = await inv.attempts(app, prog.notify_label.ref(runs[0]))
            assert len(facts) == 1 and isinstance(facts[0], perennial.AttemptEnded), (order_id, facts)
            assert isinstance(facts[0].end, perennial.AttemptEndedByEngine), facts[0]
            assert facts[0].end.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION, facts[0]
        for order_id, runs in charge_hooks.items():
            facts = await inv.attempts(app, prog.notify_charge.ref(runs[0]))
            assert len(facts) == 1 and isinstance(facts[0].end, perennial.AttemptCompleted), (order_id, facts)
        for order_id, audit_run_id in audit_hooks.items():
            hook_run = prog.audit_trail.ref(audit_run_id)
            step = await app.step(hook_run, 1, prog.audit_step)
            assert isinstance(step, perennial.Found), (order_id, step)
            facts = await inv.attempts(app, prog.audit_step.ref(inv.task_run_id_of_step(step.value.facts)))
            assert len(facts) == 1 and isinstance(facts[0].end, perennial.AttemptCompleted), (order_id, facts)
        # The kill of slow_hook: attempt 1 lost with the killed worker, attempt 2 completed.
        slow_attempts = await inv.attempts(app, slow)
        assert inv.check_lost_then_retried(slow_attempts, worker=killed_worker, subject='slow_hook o1') == 1

        # lineage: each hook run names its subject and its step.
        for order_id, run in (('g1', g1), ('g2', g2)):
            await inv.check_origin(app, prog.notify_graph_end.ref(graph_hooks[order_id][0]), perennial.EndHookOf(run_id=run.id, step=None))
            await inv.check_origin(
                app, prog.notify_label.ref(label_hooks[order_id][0]), perennial.EndHookOf(run_id=run.id, step=label_step[order_id])
            )
        for order_id, run in (('o1', o1), ('o2', o2)):
            await inv.check_origin(app, prog.notify_charge.ref(charge_hooks[order_id][0]), perennial.EndHookOf(run_id=run.id, step=1))
            await inv.check_origin(app, prog.audit_trail.ref(audit_hooks[order_id]), perennial.EndHookOf(run_id=run.id, step=None))
        await inv.check_origin(app, slow, perennial.EndHookOf(run_id=o1.id, step=None))

        # o3: deadline passes at the Release wait; its run end hook starts on DEADLINE_PASSED.
        started_o3 = await app.start(prog.order_flow, OrderIn(order_id='o3'), deadline=timedelta(seconds=2))
        assert isinstance(started_o3, perennial.Started), started_o3
        o3 = started_o3.run
        end_o3 = await app.wait(o3, max_wait=STEP_BOUND)
        assert isinstance(end_o3, perennial.NotCompleted) and isinstance(end_o3.reason, perennial.DeadlinePassed), end_o3
        await inv.check_end_reads(
            app, o3, perennial.RunEndKind.DEADLINE_PASSED,
            lambda o: isinstance(o, perennial.NotCompleted) and isinstance(o.reason, perennial.DeadlinePassed)
            and o.reason.code is perennial.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED,
            subject='o3 deadline',
        )
        # guarantee: R27p
        assert (o3_hooks := await hook_runs(app, o3, step=None, count=2, what='o3: the run end hooks on DEADLINE_PASSED')), 'o3_hooks: no hook run'
        o3_audit_ref = prog.audit_trail.ref(workflow_hook_id(o3_hooks[0]))
        o3_audit_end = await app.wait(o3_audit_ref, max_wait=STEP_BOUND)
        assert o3_audit_end == perennial.Completed(Audited(order_id='o3')), o3_audit_end
        await inv.check_origin(app, o3_audit_ref, perennial.EndHookOf(run_id=o3.id, step=None))

        # Trigger graphs g3/g4: late_label ends DEADLINE_PASSED while its queue is paused; boom_label raises.
        paused_late = await app.queues.pause(LATE_QUEUE.name, reason='hok01: hold late_label past its deadline')
        assert isinstance(paused_late, perennial.Applied), paused_late
        started_g3 = await app.start(prog.late_graph, ShipIn(order_id='g3', label_fails=False))
        assert isinstance(started_g3, perennial.Started), started_g3
        g3 = started_g3.run
        started_g4 = await app.start(prog.boom_graph, ShipIn(order_id='g3', label_fails=False))
        assert isinstance(started_g4, perennial.Started), started_g4
        g4 = started_g4.run
        # guarantee: R18p
        assert (boom_hooks := await task_hook_runs(app, g4, step='boom_label', count=1, what='g4: boom_label node hook')), 'boom_hooks: no hook run'
        assert await app.wait(prog.notify_boom.ref(boom_hooks[0]), max_wait=STEP_BOUND) == perennial.Completed(HookDone(hook='boom'))
        # Read the deadline of the waiting late_label run, and wait until the database clock is past it.
        async def late_label_deadline() -> datetime | None:
            run_id = await inv.step_run_id(app, g3, 'late_label', prog.late_label_task)
            if run_id is None:
                return None
            assert isinstance(run_id, perennial.TaskRunId), run_id
            state = await app.state(prog.late_label_task.ref(run_id))
            assert isinstance(state, perennial.Found), state
            return state.value.start_by

        deadline = await wait_until(late_label_deadline, bound=STEP_BOUND, what='g3: late_label waiting with its deadline')

        async def past_the_deadline() -> bool | None:
            return True if await database_time(app) > deadline else None

        await wait_until(past_the_deadline, bound=STEP_BOUND, what='g3: the database clock past the late_label deadline')
        resumed_late = await app.queues.resume(LATE_QUEUE.name, reason='hok01: let late_label expire')
        assert isinstance(resumed_late, perennial.Applied), resumed_late
        # guarantee: R18p
        assert (late_hooks := await task_hook_runs(app, g3, step='late_label', count=1, what='g3: late_label node hook')), 'late_hooks: no hook run'
        assert await app.wait(prog.notify_late.ref(late_hooks[0]), max_wait=STEP_BOUND) == perennial.Completed(HookDone(hook='late'))
        end_g3 = await app.wait(g3, max_wait=STEP_BOUND)
        assert isinstance(end_g3, perennial.NotCompleted), end_g3
        end_g4 = await app.wait(g4, max_wait=STEP_BOUND)
        assert isinstance(end_g4, perennial.NotCompleted), end_g4

        # effects_once: each hook saw the run, the input and the end of its subject (typed); a hook runs once per end.
        graph_key = {'g1': hook_key(g1.id, 'g1', 'COMPLETED', 'completed'), 'g2': hook_key(g2.id, 'g2', 'FAILED', 'join_not_met')}
        label_key = {
            'g1': f'{g1.id.to_text()}|{label_step["g1"]}|g1|COMPLETED|completed',
            'g2': f'{g2.id.to_text()}|{label_step["g2"]}|g2|FAILED|label_refused',
        }
        o3_charge_hooks = await task_hook_runs(app, o3, step=1, count=1, what='o3: the charge step hook')
        assert await app.wait(prog.notify_charge.ref(o3_charge_hooks[0]), max_wait=STEP_BOUND) == perennial.Completed(HookDone(hook='charge'))
        o3_pack_hooks = await task_hook_runs(app, o3, step=2, count=1, what='o3: the pack step hook')
        assert await app.wait(prog.notify_pack.ref(o3_pack_hooks[0]), max_wait=STEP_BOUND) == perennial.Completed(HookDone(hook='pack'))
        o1_pack_hooks = await task_hook_runs(app, o1, step=2, count=1, what='o1: the pack step hook')
        assert await app.wait(prog.notify_pack.ref(o1_pack_hooks[0]), max_wait=STEP_BOUND) == perennial.Completed(HookDone(hook='pack'))
        o3_slow_ref = prog.slow_hook.ref(task_hook_id(o3_hooks[1]))
        assert await app.wait(o3_slow_ref, max_wait=STEP_BOUND) == perennial.Completed(HookDone(hook='slow'))
        charge_key = {order_id: f'{run.id.to_text()}|1|{order_id}|COMPLETED|completed' for order_id, run in (('o1', o1), ('o2', o2), ('o3', o3))}
        all_effects = ledger.effects(url)
        audit_keys = {e.key for e in all_effects if e.effect == 'audit'}
        # guarantee: R27p
        assert 'o2:CANCELLED:cancelled:CANCELLED_BY_OPERATOR' in audit_keys, audit_keys
        # guarantee: R27p
        assert 'o3:DEADLINE_PASSED:deadline_passed:WORKFLOW_RUN_DEADLINE_PASSED' in audit_keys, audit_keys
        pack_hook_keys = {e.key for e in all_effects if e.effect == 'pack_hook'}
        # guarantee: R18p
        assert 'o2|CANCELLED|cancelled' in pack_hook_keys, pack_hook_keys
        late_hook_keys = {e.key for e in all_effects if e.effect == 'late_hook'}
        # guarantee: R18p
        assert 'g3|DEADLINE_PASSED|deadline_passed' in late_hook_keys, late_hook_keys
        boom_hook_keys = {e.key for e in all_effects if e.effect == 'boom_hook'}
        # guarantee: R18p
        assert 'g3|FAILED|UNHANDLED_EXCEPTION' in boom_hook_keys, boom_hook_keys
        # effects_once: no effect beyond these, and none applied twice. The held pack of o2 applies no effect.
        inv.check_effects_once(url, {
            'label': {'g1'}, 'dispatch': {'g1'}, 'charge': {'o1', 'o2', 'o3'}, 'pack': {'o1', 'o3'},
            'graph_hook': set(graph_key.values()), 'label_hook': set(label_key.values()),
            'charge_hook': set(charge_key.values()),
            'pack_hook': {'o1|COMPLETED|completed', 'o2|CANCELLED|cancelled', 'o3|COMPLETED|completed'},
            'late_hook': {'g3|DEADLINE_PASSED|deadline_passed'}, 'boom_hook': {'g3|FAILED|UNHANDLED_EXCEPTION'},
            'audit': {
                'o1:COMPLETED:completed:completed', 'o2:CANCELLED:cancelled:CANCELLED_BY_OPERATOR',
                'o3:DEADLINE_PASSED:deadline_passed:WORKFLOW_RUN_DEADLINE_PASSED',
            },
            'slow_hook': {
                hook_key(o1.id, 'o1', 'COMPLETED', 'completed'),
                hook_key(o3.id, 'o3', 'DEADLINE_PASSED', 'deadline_passed'),
            },
        })
        inv.check_body_starts(url, {
            ('label', 'g1'): 1, ('label', 'g2'): 1, ('dispatch', 'g1'): 1,
            ('graph_hook', 'g1'): 2, ('graph_hook', 'g2'): 2, ('label_hook', 'g1'): 1, ('label_hook', 'g2'): 1,
            ('charge', 'o1'): 1, ('charge', 'o2'): 1, ('charge', 'o3'): 1,
            ('charge_hook', 'o1'): 1, ('charge_hook', 'o2'): 1, ('charge_hook', 'o3'): 1,
            ('pack', 'o1'): 1, ('pack', 'o2'): 1, ('pack', 'o3'): 1,
            ('pack_hook', 'o1'): 1, ('pack_hook', 'o2'): 1, ('pack_hook', 'o3'): 1,
            ('late_hook', 'g3'): 1, ('boom_label', 'g3'): 1, ('boom_hook', 'g3'): 1,
            ('audit', 'o1'): 1, ('audit', 'o2'): 1, ('audit', 'o3'): 1,
            ('slow_hook', 'o1'): 2, ('slow_hook', 'o3'): 1,
        })
        total = sum(len(r) for r in (*graph_hooks.values(), *label_hooks.values(), *charge_hooks.values(), *order_hooks.values()))
        assert total == EXPECTED_HOOK_RUNS - 0, f'hook runs started: {total}, expected {EXPECTED_HOOK_RUNS}'

        # outcome_everywhere: every hook run and every subject through a fresh app. Every subject task run names
        # its parent and step as its origin.
        fresh_reads: list[tuple[Any, object]] = [
            (g1, end_g1), (g2, end_g2), (o1, end_o1), (o2, end_o2),
            (prog.notify_graph_end.ref(graph_hooks['g1'][0]), perennial.Completed(HookDone(hook='graph_end'))),
            (prog.notify_graph_end.ref(graph_hooks['g2'][0]), perennial.Completed(HookDone(hook='graph_end'))),
            (prog.notify_charge.ref(charge_hooks['o1'][0]), perennial.Completed(HookDone(hook='charge'))),
            (prog.notify_charge.ref(charge_hooks['o2'][0]), perennial.Completed(HookDone(hook='charge'))),
            (prog.audit_trail.ref(audit_hooks['o1']), perennial.Completed(Audited(order_id='o1'))),
            (prog.audit_trail.ref(audit_hooks['o2']), perennial.Completed(Audited(order_id='o2'))),
            (slow, perennial.Completed(HookDone(hook='slow'))),
        ]
        for order_id, g in (('g1', g1), ('g2', g2)):
            fresh_reads.append((prog.notify_label.ref(label_hooks[order_id][0]), await app.wait(prog.notify_label.ref(label_hooks[order_id][0]), max_wait=timedelta(0))))
            label_read = await app.step(g, 'label', prog.label_task)
            assert isinstance(label_read, perennial.Found)
            await inv.check_origin(
                app, prog.label_task.ref(inv.task_run_id_of_step(label_read.value.facts)),
                perennial.SentByRun(run_id=g.id, step=label_read.value.facts.number),
            )
            dispatch_read = await app.step(g, 'dispatch', prog.dispatch_task)
            assert isinstance(dispatch_read, perennial.Found), dispatch_read
            if isinstance(dispatch_read.value.facts, perennial.StepSkipped):
                assert order_id == 'g2', dispatch_read.value.facts
                assert await inv.step_run_id(app, g, 'dispatch', prog.dispatch_task) is None
            else:
                await inv.check_origin(
                    app, prog.dispatch_task.ref(inv.task_run_id_of_step(dispatch_read.value.facts)),
                    perennial.SentByRun(run_id=g.id, step=dispatch_read.value.facts.number),
                )
        for order_id, o in (('o1', o1), ('o2', o2)):
            charge_read = await app.step(o, 1, prog.charge_task)
            assert isinstance(charge_read, perennial.Found)
            await inv.check_origin(
                app, prog.charge_task.ref(inv.task_run_id_of_step(charge_read.value.facts)),
                perennial.SentByRun(run_id=o.id, step=charge_read.value.facts.number),
            )
        await check_fresh_app_reads(prog.definitions, url, fresh_reads)
        await inv.check_no_stuck_run(app)
