# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""End-hook scenarios of the catalog (HOK-...), on live workers."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final, cast

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads
from tests.e2e.scenarios.programs import notifications as hook_program
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.notifications import (
    HOOK_GATE,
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
    app: horsies.AsyncHorsies, subject: horsies.AnyWorkflowRunRef, *, step: int | str | None, count: int, what: str
) -> tuple[horsies.TaskRunId | horsies.WorkflowRunId, ...]:
    """The runs that the end hooks of a run or one of its steps started, once there are `count` of them."""

    async def read() -> tuple[horsies.TaskRunId | horsies.WorkflowRunId, ...] | None:
        if step is None:
            found = await app.end_hooks(subject)
        elif isinstance(step, int):
            # guarantee: D36p
            assert isinstance(subject, horsies.DurableRunRef), subject
            found = await app.end_hooks(subject, step=step)
        else:
            # guarantee: D66p
            assert isinstance(subject, horsies.GraphRunRef), subject
            found = await app.end_hooks(subject, step=step)
        if not isinstance(found, horsies.Found):
            return None
        return found.value.runs if len(found.value.runs) == count else None

    return await wait_until(read, bound=STEP_BOUND, what=what)


async def task_hook_runs(
    app: horsies.AsyncHorsies, subject: horsies.AnyWorkflowRunRef, *, step: int | str | None, count: int, what: str
) -> tuple[horsies.TaskRunId, ...]:
    """The task hook runs that the end hooks of a run or one of its steps started."""
    run_ids: list[horsies.TaskRunId] = []
    for run_id in await hook_runs(app, subject, step=step, count=count, what=what):
        # guarantee: R56p
        assert isinstance(run_id, horsies.TaskRunId), run_id
        run_ids.append(run_id)
    return tuple(run_ids)


def task_hook_id(run_id: horsies.TaskRunId | horsies.WorkflowRunId) -> horsies.TaskRunId:
    assert isinstance(run_id, horsies.TaskRunId), run_id
    return run_id


def workflow_hook_id(run_id: horsies.TaskRunId | horsies.WorkflowRunId) -> horsies.WorkflowRunId:
    assert isinstance(run_id, horsies.WorkflowRunId), run_id
    return run_id


async def wait_wait_open(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, what: str) -> None:
    async def read() -> bool | None:
        steps = await inv.steps(app, run)
        return True if any(isinstance(s, horsies.StepOpen) and s.kind is horsies.StepKind.WAIT_FOR_FIRST for s in steps) else None

    await wait_until(read, bound=STEP_BOUND, what=what)


async def node_step_number(
    app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, node: str, definition: inv.AnyDefinition
) -> int:
    # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts
    read = cast(
        'horsies.NodeReadOutcome[horsies.StepState[object, object, object]] | horsies.StepReadOutcome[horsies.StepState[object, object, object]]',
        await app.step(run, node, definition),  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts
    )
    assert isinstance(read, horsies.Found), read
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
        url = scenario.url

        # Two graph runs: one completes, one fails (its label node ends with a declared error).
        started_g1 = await when_range_open(lambda: app.start(prog.shipment, ShipIn(order_id='g1', label_fails=False)))
        assert isinstance(started_g1, horsies.Started), started_g1
        g1 = started_g1.run
        started_g2 = await app.start(prog.shipment, ShipIn(order_id='g2', label_fails=True))
        assert isinstance(started_g2, horsies.Started), started_g2
        g2 = started_g2.run
        end_g1 = await app.wait(g1, max_wait=STEP_BOUND)
        assert end_g1 == horsies.Completed(Dispatched(order_id='g1')), end_g1
        end_g2 = await app.wait(g2, max_wait=STEP_BOUND)
        assert isinstance(end_g2, horsies.NotCompleted) and isinstance(end_g2.reason, horsies.EndJoinNotMet), end_g2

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

        # Two order runs: o1 is released and completes; o2 is cancelled. Both charge first.
        started_o1 = await app.start(prog.order_flow, OrderIn(order_id='o1'))
        assert isinstance(started_o1, horsies.Started), started_o1
        o1 = started_o1.run
        await wait_wait_open(app, o1, 'o1: the Release wait open')
        charge_hooks = {'o1': await task_hook_runs(app, o1, step=1, count=1, what='o1: the charge step hook')}
        released = await app.signal(o1, Release(reason='paid'), match_key='o1')
        assert isinstance(released, horsies.Signaled), released
        end_o1 = await app.wait(o1, max_wait=STEP_BOUND)
        assert end_o1 == horsies.Completed(Receipt(order_id='o1')), end_o1
        order_hooks = {'o1': await hook_runs(app, o1, step=None, count=2, what='o1: the two run end hooks')}

        async def slow_hook_standing() -> bool | None:
            return True if [s for s in ledger.body_starts(url, 'slow_hook') if s.key == 'o1'] else None

        await wait_until(slow_hook_standing, bound=STEP_BOUND, what='o1: slow_hook standing at its gate')

        started_o2 = await app.start(prog.order_flow, OrderIn(order_id='o2'))
        assert isinstance(started_o2, horsies.Started), started_o2
        o2 = started_o2.run
        await wait_wait_open(app, o2, 'o2: the Release wait open')
        charge_hooks['o2'] = await task_hook_runs(app, o2, step=1, count=1, what='o2: the charge step hook')
        cancelled = await app.cancel(o2, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='cancel o2')
        assert isinstance(cancelled, horsies.Applied), cancelled
        end_o2 = await app.wait(o2, max_wait=STEP_BOUND)
        assert isinstance(end_o2, horsies.NotCompleted) and isinstance(end_o2.reason, horsies.Cancelled), end_o2
        order_hooks['o2'] = await hook_runs(app, o2, step=None, count=1, what='o2: the one run end hook that started')
        audit_hooks = {
            'o1': workflow_hook_id(order_hooks['o1'][0]),
            'o2': workflow_hook_id(order_hooks['o2'][0]),
        }

        # Every hook run except slow_hook ends before the kill.
        for order_id, audit_run_id in audit_hooks.items():
            audited = await app.wait(prog.audit_trail.ref(audit_run_id), max_wait=STEP_BOUND)
            assert audited == horsies.Completed(Audited(order_id=order_id)), audited
        for runs in graph_hooks.values():
            done = await app.wait(prog.notify_graph_end.ref(runs[0]), max_wait=STEP_BOUND)
            assert done == horsies.Completed(HookDone(hook='graph_end')), done
        for runs in charge_hooks.values():
            done = await app.wait(prog.notify_charge.ref(runs[0]), max_wait=STEP_BOUND)
            assert done == horsies.Completed(HookDone(hook='charge')), done
        for runs in label_hooks.values():
            failed = await app.wait(prog.notify_label.ref(runs[0]), max_wait=STEP_BOUND)
            assert isinstance(failed, horsies.NotCompleted) and isinstance(failed.reason, horsies.SystemFailure), failed
            assert failed.reason.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION, failed

        # The kill: the worker of slow_hook dies while the hook stands at its gate; a fresh worker finishes it.
        first.kill_tree()
        second = scenario.workers.start(locator, name='w2')
        await worker_id_of(app, second.pid)
        ledger.open_gate(url, HOOK_GATE)
        slow = prog.slow_hook.ref(task_hook_id(order_hooks['o1'][1]))
        slow_end = await app.wait(slow, max_wait=RECOVERY_BOUND)
        assert slow_end == horsies.Completed(HookDone(hook='slow')), slow_end

        # outcome_everywhere: the subjects ended as run; no hook changed one.
        await inv.check_workflow_end(app, g1, horsies.RunEndKind.COMPLETED, end_g1)
        await inv.check_workflow_not_completed(
            app, g2, horsies.RunEndKind.FAILED, horsies.EndJoinNotMet, horsies.ReasonCode.END_JOIN_NOT_MET
        )
        await inv.check_workflow_end(app, o1, horsies.RunEndKind.COMPLETED, end_o1)
        await inv.check_workflow_not_completed(
            app, o2, horsies.RunEndKind.CANCELLED, horsies.Cancelled, horsies.CancelCause.CANCELLED_BY_OPERATOR
        )

        # The refused hook: the second order's slow_hook found the one place held.
        refused = inv.events_of(await inv.history(app, o2), horsies.EndHookNotStartedEvent)
        assert len(refused) == 1, f'o2: {refused}'
        # The position of the refused hook in the list is the subject of the bug test `test_hok_01_bug_...`.
        assert (refused[0].step, refused[0].code) == (None, 'RUN_LIMIT_FULL'), refused[0]
        assert inv.events_of(await inv.history(app, o1), horsies.EndHookNotStartedEvent) == []

        # The attempts of the hooks: the graph end hook retried after its first attempt raised; the label hook
        # failed with the unhandled exception; the charge and audit hooks each completed in one attempt.
        for order_id, runs in graph_hooks.items():
            facts = await inv.attempts(app, prog.notify_graph_end.ref(runs[0]))
            assert len(facts) == 2, f'{order_id}: graph end hook attempts {facts}'
            first_end = facts[0].end
            assert isinstance(first_end, horsies.AttemptEndedByHorsies), facts[0]
            assert first_end.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION, facts[0]
            assert isinstance(facts[1], horsies.AttemptEnded) and isinstance(facts[1].end, horsies.AttemptCompleted), facts[1]
        for order_id, runs in label_hooks.items():
            facts = await inv.attempts(app, prog.notify_label.ref(runs[0]))
            assert len(facts) == 1 and isinstance(facts[0], horsies.AttemptEnded), (order_id, facts)
            assert isinstance(facts[0].end, horsies.AttemptEndedByHorsies), facts[0]
            assert facts[0].end.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION, facts[0]
        for order_id, runs in charge_hooks.items():
            facts = await inv.attempts(app, prog.notify_charge.ref(runs[0]))
            assert len(facts) == 1 and isinstance(facts[0].end, horsies.AttemptCompleted), (order_id, facts)
        for order_id, audit_run_id in audit_hooks.items():
            hook_run = prog.audit_trail.ref(audit_run_id)
            step = await app.step(hook_run, 1, prog.audit_step)
            assert isinstance(step, horsies.Found), (order_id, step)
            facts = await inv.attempts(app, prog.audit_step.ref(inv.task_run_id_of_step(step.value.facts)))
            assert len(facts) == 1 and isinstance(facts[0].end, horsies.AttemptCompleted), (order_id, facts)
        # The kill of slow_hook: attempt 1 lost with the killed worker, attempt 2 completed.
        slow_attempts = await inv.attempts(app, slow)
        assert inv.check_lost_then_retried(slow_attempts, worker=killed_worker, subject='slow_hook o1') == 1

        # lineage: each hook run names its subject and its step.
        for order_id, run in (('g1', g1), ('g2', g2)):
            await inv.check_origin(app, prog.notify_graph_end.ref(graph_hooks[order_id][0]), horsies.EndHookOf(run=run.id, step=None))
            await inv.check_origin(
                app, prog.notify_label.ref(label_hooks[order_id][0]), horsies.EndHookOf(run=run.id, step=label_step[order_id])
            )
        for order_id, run in (('o1', o1), ('o2', o2)):
            await inv.check_origin(app, prog.notify_charge.ref(charge_hooks[order_id][0]), horsies.EndHookOf(run=run.id, step=1))
            await inv.check_origin(app, prog.audit_trail.ref(audit_hooks[order_id]), horsies.EndHookOf(run=run.id, step=None))
        await inv.check_origin(app, slow, horsies.EndHookOf(run=o1.id, step=None))

        # effects_once: each hook saw the run, the input and the end of its subject (typed); a hook runs once per end.
        graph_key = {'g1': hook_key(g1.id, 'g1', 'COMPLETED', 'completed'), 'g2': hook_key(g2.id, 'g2', 'FAILED', 'join_not_met')}
        label_key = {
            'g1': f'{g1.id.to_text()}|{label_step["g1"]}|g1|COMPLETED|completed',
            'g2': f'{g2.id.to_text()}|{label_step["g2"]}|g2|FAILED|label_refused',
        }
        charge_key = {order_id: f'{run.id.to_text()}|1|{order_id}|COMPLETED|completed' for order_id, run in (('o1', o1), ('o2', o2))}
        inv.check_effects_once(url, {
            'label': {'g1'}, 'dispatch': {'g1'}, 'charge': {'o1', 'o2'},
            'graph_hook': set(graph_key.values()), 'label_hook': set(label_key.values()),
            'charge_hook': set(charge_key.values()),
            'audit': {'o1:COMPLETED', 'o2:CANCELLED'},
            'slow_hook': {hook_key(o1.id, 'o1', 'COMPLETED', 'completed')},
        })
        inv.check_body_starts(url, {
            ('label', 'g1'): 1, ('label', 'g2'): 1, ('dispatch', 'g1'): 1,
            ('graph_hook', 'g1'): 2, ('graph_hook', 'g2'): 2, ('label_hook', 'g1'): 1, ('label_hook', 'g2'): 1,
            ('charge', 'o1'): 1, ('charge', 'o2'): 1, ('charge_hook', 'o1'): 1, ('charge_hook', 'o2'): 1,
            ('audit', 'o1'): 1, ('audit', 'o2'): 1, ('slow_hook', 'o1'): 2,
        })
        total = sum(len(r) for r in (*graph_hooks.values(), *label_hooks.values(), *charge_hooks.values(), *order_hooks.values()))
        assert total == EXPECTED_HOOK_RUNS - 0, f'hook runs started: {total}, expected {EXPECTED_HOOK_RUNS}'

        # outcome_everywhere: every hook run and every subject through a fresh app. Every subject task run names
        # its parent and step as its origin.
        fresh_reads: list[tuple[Any, object]] = [
            (g1, end_g1), (g2, end_g2), (o1, end_o1), (o2, end_o2),
            (prog.notify_graph_end.ref(graph_hooks['g1'][0]), horsies.Completed(HookDone(hook='graph_end'))),
            (prog.notify_graph_end.ref(graph_hooks['g2'][0]), horsies.Completed(HookDone(hook='graph_end'))),
            (prog.notify_charge.ref(charge_hooks['o1'][0]), horsies.Completed(HookDone(hook='charge'))),
            (prog.notify_charge.ref(charge_hooks['o2'][0]), horsies.Completed(HookDone(hook='charge'))),
            (prog.audit_trail.ref(audit_hooks['o1']), horsies.Completed(Audited(order_id='o1'))),
            (prog.audit_trail.ref(audit_hooks['o2']), horsies.Completed(Audited(order_id='o2'))),
            (slow, horsies.Completed(HookDone(hook='slow'))),
        ]
        for order_id, g in (('g1', g1), ('g2', g2)):
            fresh_reads.append((prog.notify_label.ref(label_hooks[order_id][0]), await app.wait(prog.notify_label.ref(label_hooks[order_id][0]), max_wait=timedelta(0))))
            label_read = await app.step(g, 'label', prog.label_task)
            assert isinstance(label_read, horsies.Found)
            await inv.check_origin(
                app, prog.label_task.ref(inv.task_run_id_of_step(label_read.value.facts)),
                horsies.SentByRun(run=g.id, step=label_read.value.facts.number),
            )
            dispatch_read = await app.step(g, 'dispatch', prog.dispatch_task)
            assert isinstance(dispatch_read, horsies.Found), dispatch_read
            if isinstance(dispatch_read.value.facts, horsies.StepSkipped):
                assert order_id == 'g2', dispatch_read.value.facts
                assert await inv.step_run_id(app, g, 'dispatch', prog.dispatch_task) is None
            else:
                await inv.check_origin(
                    app, prog.dispatch_task.ref(inv.task_run_id_of_step(dispatch_read.value.facts)),
                    horsies.SentByRun(run=g.id, step=dispatch_read.value.facts.number),
                )
        for order_id, o in (('o1', o1), ('o2', o2)):
            charge_read = await app.step(o, 1, prog.charge_task)
            assert isinstance(charge_read, horsies.Found)
            await inv.check_origin(
                app, prog.charge_task.ref(inv.task_run_id_of_step(charge_read.value.facts)),
                horsies.SentByRun(run=o.id, step=charge_read.value.facts.number),
            )
        await check_fresh_app_reads(prog.definitions, url, fresh_reads)
        await inv.check_no_stuck_run(app)
