# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Control scenarios of the catalog (CTL-...), on live workers."""

from __future__ import annotations

import asyncio
import os
import signal
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, cast

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import check_attempts_match_ledger, check_fresh_app_reads, live_worker_id
from tests.e2e.scenarios.helpers_run_lock import run_lock_held, wait_for_step_at_rest
from tests.e2e.scenarios.programs import claims_desk as claims, parked_step as ps, pipeline, surface_reasons
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.gated import Label, gate_name

STEP_BOUND: Final = timedelta(seconds=60)
"""How long a gated step, a node, a state change or a run end may take to show on a loaded machine."""

P5_DEADLINE: Final = timedelta(seconds=15)
"""The deadline of run P5 of CTL-01: far above the time that the four gated bodies take to start (a few seconds), far
below the bound of any wait."""

CTL_01_MODES: Final = [
    pytest.param(Mode.ISOLATED, id='isolated'),
    pytest.param(Mode.SHARED_ASYNC, id='shared_async'),
]


# --- CTL-01: the data pipeline


@dataclass(frozen=True)
class Tree:
    """The runs of one pipeline run: the root, the child graph, its grandchild graph, the child durable function."""

    label: str
    root: Any
    transform: Any
    normalize: Any
    load: Any


async def start_pipeline(
    app: perennial.AsyncPerennial, prog: pipeline.Program, url: str, label: str, *, deadline: timedelta | None = None
) -> Tree:
    """Start one run and wait until every gated body of its tree stands at its gate; give the tree."""

    async def start_once() -> perennial.sets.StartOutcome[perennial.GraphRunRef[Label, pipeline.Published]]:
        match deadline:
            case None:
                return await app.start(prog.pipeline, Label(label=label))
            case length:
                return await app.start(prog.pipeline, Label(label=label), deadline=length)

    started = await when_range_open(start_once)
    assert isinstance(started, perennial.Started), started
    root = started.run

    async def bodies_standing() -> bool | None:
        standing = {s.body for s in ledger.body_starts(url) if s.key == label}
        return True if set(pipeline.STAGES) <= standing else None

    await wait_until(bodies_standing, bound=STEP_BOUND, what=f'{label}: the four gated bodies standing at their gates')

    async def run_of(
        parent: perennial.AnyWorkflowRunRef,
        node: str | int,
        definition: perennial.AnyWorkflow,
    ) -> perennial.AnyWorkflowRunRef:
        async def read() -> perennial.WorkflowRunId | None:
            return await inv.step_run_id(app, parent, node, definition)

        # SAFETY: every child definition of the pipeline is a graph or a durable function, so its step makes a workflow run
        return cast(
            'perennial.AnyWorkflowRunRef',
            inv.ref_of_definition(definition, await wait_until(read, bound=STEP_BOUND, what=f'{label}: the run of node {node}')),
        )

    transform = await run_of(root, 'transform', prog.transform)
    normalize = await run_of(transform, 'normalize', prog.normalize)
    load = await run_of(root, 'load', prog.load)
    return Tree(label=label, root=root, transform=transform, normalize=normalize, load=load)


def open_stage_gates(url: str, label: str) -> None:
    for stage in pipeline.STAGES:
        ledger.open_gate(url, gate_name(stage, label))


async def wait_state(app: perennial.AsyncPerennial, run: Any, wanted: object, what: str) -> None:  # SAFETY: `wanted` is the state that the run must reach, a state class or a state code of any kind
    async def read() -> bool | None:
        state = await app.state(run)
        assert isinstance(state, perennial.Found), state
        return True if state.value.state == wanted else None

    await wait_until(read, bound=STEP_BOUND, what=what)


async def wait_end(app: perennial.AsyncPerennial, run: perennial.AnyRunRef) -> object:
    return await app.wait(run, max_wait=STEP_BOUND)


async def check_children_cancelled(app: perennial.AsyncPerennial, tree: Tree) -> None:
    for child in (tree.transform, tree.normalize, tree.load):
        await inv.check_workflow_not_completed(
            app, child, perennial.RunEndKind.CANCELLED, perennial.Cancelled, perennial.CancelCause.CANCELLED_BY_PARENT
        )


async def check_publish_never_ran(app: perennial.AsyncPerennial, prog: pipeline.Program, tree: Tree) -> None:
    """The unstarted node `publish` of an ended run reads SKIPPED, has no run, and made no task run."""
    skipped = [s for s in await inv.steps(app, tree.root) if getattr(s, 'node', None) == 'publish']
    assert len(skipped) == 1 and isinstance(skipped[0], perennial.StepSkipped), f'{tree.label}: publish node {skipped}'
    assert await inv.step_run_id(app, tree.root, 'publish', prog.publish) is None, f'{tree.label}: publish made a run'
    found = await app.step(tree.root, 'publish', prog.publish)
    assert isinstance(found, perennial.Found) and isinstance(found.value.outcome, perennial.NotCompleted) and isinstance(
        found.value.outcome.reason, perennial.NodeSkipped
    ), found


async def check_lineage(app: perennial.AsyncPerennial, url: str, prog: pipeline.Program, tree: Tree) -> None:
    """lineage: each child and task run names the step of its parent that made it."""
    for parent, child, node, definition in (
        (tree.root, tree.transform, 'transform', prog.transform),
        (tree.root, tree.load, 'load', prog.load),
        (tree.transform, tree.normalize, 'normalize', prog.normalize),
    ):
        step = await app.step(parent, node, definition)
        assert isinstance(step, perennial.Found), step
        await inv.check_origin(app, child, perennial.SentByRun(run_id=parent.id, step=step.value.facts.number))
    task_specs = (
        (tree.root, 'extract', prog.extract, 'extract'),
        (tree.transform, 'clean', prog.clean, 'clean'),
        (tree.normalize, 'normalize_task', prog.normalize_task, 'normalize'),
        (tree.load, 1, prog.load_step, 'load'),
        (tree.root, 'publish', prog.publish, 'publish'),
    )
    task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    for parent, node_id, definition, body in task_specs:
        step = await app.step(parent, node_id, definition)
        assert isinstance(step, perennial.Found), (tree.label, node_id, step)
        facts = step.value.facts
        if isinstance(facts, perennial.StepSkipped):
            assert await inv.step_run_id(app, parent, node_id, definition) is None, (tree.label, node_id)
            continue
        assert isinstance(facts, perennial.StepEnded) and isinstance(facts.run, perennial.StepHasRun), (tree.label, node_id, facts)
        task_run = definition.ref(inv.task_run_id_of_step(facts))
        await inv.check_origin(app, task_run, perennial.SentByRun(run_id=parent.id, step=facts.number))
        task_runs[(body, tree.label)] = task_run
    if task_runs:
        await check_attempts_match_ledger(app, url, task_runs)


async def check_steps_match_effects(app: perennial.AsyncPerennial, prog: pipeline.Program, url: str, tree: Tree) -> None:
    label = tree.label
    for run, step, definition, effect in (
        (tree.root, 'extract', prog.extract, 'extract'),
        (tree.transform, 'clean', prog.clean, 'clean'),
        (tree.normalize, 'normalize_task', prog.normalize_task, 'normalize'),
        (tree.load, 1, prog.load_step, 'load'),
    ):
        await inv.check_completed_iff_effect(app, url, run, step, definition, effect=effect, key=label)


async def stopped_run(
    app: perennial.AsyncPerennial, prog: pipeline.Program, url: str, label: str, command: str, *,
    deadline: timedelta | None = None,
) -> Tree:
    """P2, P4, P5: end a run with `command` (`cancel_stop`, `fail`, or `deadline`); its bodies are stopped, so their
    gates open only after the end (a body that still ran would apply its effect then)."""
    tree = await start_pipeline(app, prog, url, label, deadline=deadline)
    match command:
        case 'cancel_stop':
            applied = await app.cancel(tree.root, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='stop')
            assert isinstance(applied, perennial.Applied), f'{label}: cancel {applied}'
        case 'fail':
            applied = await app.fail(tree.root, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='fail')
            assert isinstance(applied, perennial.Applied), f'{label}: fail {applied}'
        case 'deadline':
            pass
        case _:
            raise AssertionError(command)
    await wait_end(app, tree.root)
    open_stage_gates(url, label)
    return tree


async def let_finish_run(app: perennial.AsyncPerennial, prog: pipeline.Program, url: str, label: str) -> Tree:
    """P3: cancel with LET_RUNNING_STEPS_FINISH; the run stays ENDING until its running steps finish."""
    tree = await start_pipeline(app, prog, url, label)
    applied = await app.cancel(tree.root, running_steps=perennial.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='let finish')
    assert isinstance(applied, perennial.Applied), f'{label}: cancel {applied}'
    await wait_state(
        app, tree.root, perennial.WorkflowRunOpen(code=perennial.WorkflowRunStateCode.ENDING), f'{label}: ENDING while steps run'
    )
    for child, stage in ((tree.transform, 'transform'), (tree.normalize, 'normalize'), (tree.load, 'load')):
        await wait_state(
            app, child, perennial.WorkflowRunOpen(code=perennial.WorkflowRunStateCode.ENDING),
            f'{label}: {stage} ENDING by parent before its gate opens',
        )
    paused_ending = await app.pause(tree.root, reason='pause of an ending run')
    # guarantee: G7
    assert isinstance(paused_ending, perennial.NotApplied) and isinstance(
        paused_ending.reason, perennial.CommandNotAllowedInState
    ), f'{label}: pause ending {paused_ending}'
    resumed_ending = await app.resume(tree.root, reason='resume of an ending run')
    # guarantee: G7
    assert isinstance(resumed_ending, perennial.NotApplied) and isinstance(
        resumed_ending.reason, perennial.CommandNotAllowedInState
    ), f'{label}: resume ending {resumed_ending}'
    failed_ending = await app.fail(
        tree.root, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='fail of an ending run'
    )
    # guarantee: R42p
    assert isinstance(failed_ending, perennial.NotApplied) and isinstance(
        failed_ending.reason, perennial.CommandNotAllowedInState
    ), f'{label}: fail ending {failed_ending}'
    open_stage_gates(url, label)
    await wait_end(app, tree.root)
    return tree


async def let_finish_fail_run(app: perennial.AsyncPerennial, prog: pipeline.Program, url: str, label: str) -> Tree:
    """P6: fail with LET_RUNNING_STEPS_FINISH; the run stays ENDING until its running steps finish."""
    tree = await start_pipeline(app, prog, url, label)
    applied = await app.fail(tree.root, running_steps=perennial.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='let finish fail')
    # guarantee: R42p
    assert isinstance(applied, perennial.Applied), f'{label}: fail {applied}'
    seen = await app.state(tree.root)
    # guarantee: R42p
    assert isinstance(seen, perennial.Found) and seen.value.state == perennial.WorkflowRunOpen(
        code=perennial.WorkflowRunStateCode.ENDING
    ), f'{label}: not ENDING while steps run: {seen}'
    causes_while_ending = await inv.state_causes(app, tree.root)
    # guarantee: R42p
    assert perennial.StateChangeCause.ENDING_BY_OPERATOR_FAIL in causes_while_ending, f'{label}: {causes_while_ending}'
    # The end reaches each child after the root: a child whose gate opens before that completes.
    for child, stage in ((tree.transform, 'transform'), (tree.normalize, 'normalize'), (tree.load, 'load')):
        await wait_state(
            app, child, perennial.WorkflowRunOpen(code=perennial.WorkflowRunStateCode.ENDING),
            f'{label}: {stage} ENDING by parent before its gate opens',
        )
    open_stage_gates(url, label)
    await wait_end(app, tree.root)
    return tree


async def fail_paused_run(app: perennial.AsyncPerennial, prog: pipeline.Program, url: str, label: str) -> Tree:
    """P7: pause a run, then fail it with STOP_RUNNING_STEPS."""
    tree = await start_pipeline(app, prog, url, label)
    paused = await app.pause(tree.root, reason='pause before fail')
    assert isinstance(paused, perennial.Applied), f'{label}: pause {paused}'
    await wait_state(app, tree.root, perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.OPERATOR), f'{label}: paused')
    failed = await app.fail(tree.root, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='fail paused run')
    # guarantee: R42p
    assert isinstance(failed, perennial.Applied), f'{label}: fail {failed}'
    await wait_end(app, tree.root)
    open_stage_gates(url, label)
    return tree


async def paused_run(app: perennial.AsyncPerennial, prog: pipeline.Program, url: str, label: str) -> Tree:
    """P1: resume of an active run, pause, pause again, finish the running steps while paused, resume."""
    tree = await start_pipeline(app, prog, url, label)
    already = await app.resume(tree.root, reason='resume of an active run')
    assert isinstance(already, perennial.AlreadyInTargetState), f'{label}: resume of an active run: {already}'
    paused = await app.pause(tree.root, reason='pause')
    assert isinstance(paused, perennial.Applied), f'{label}: pause {paused}'
    await wait_state(app, tree.root, perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.OPERATOR), f'{label}: paused')
    again = await app.pause(tree.root, reason='pause again')
    assert isinstance(again, perennial.AlreadyInTargetState), f'{label}: second pause {again}'
    for child in (tree.transform, tree.load):
        await wait_state(
            app, child, perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.PARENT), f'{label}: child paused by parent'
        )
    open_stage_gates(url, label)

    async def extract_ended() -> bool | None:
        found = await app.step(tree.root, 'extract', pipeline.program(prog.mode).extract)
        assert isinstance(found, perennial.Found), found
        return True if isinstance(found.value.facts, perennial.StepEnded) else None

    await wait_until(extract_ended, bound=STEP_BOUND, what=f'{label}: the running step finished while paused')
    state = await app.state(tree.root)
    assert isinstance(state, perennial.Found) and state.value.state == perennial.WorkflowRunPaused(
        pause_reason=perennial.PauseReason.OPERATOR
    ), state
    publish = [s for s in await inv.steps(app, tree.root) if getattr(s, 'node', None) == 'publish']
    assert len(publish) == 1 and not isinstance(publish[0], perennial.StepEnded), f'{label}: publish while paused: {publish}'
    assert not any(s.body == 'publish' for s in ledger.body_starts(url)), f'{label}: publish started while paused'
    resumed = await app.resume(tree.root, reason='resume')
    assert isinstance(resumed, perennial.Applied), f'{label}: resume {resumed}'
    return tree


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', CTL_01_MODES)
async def test_ctl_01_pipeline_graphs_with_child_graphs_and_a_child_durable_function_under_every_run_command(
    scenario: Scenario, mode: Mode
) -> None:
    prog = pipeline.program(mode)
    scenario.workers.start(f'tests.e2e.scenarios.programs.pipeline:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        p2 = await stopped_run(app, prog, url, 'P2', 'cancel_stop')
        p3 = await let_finish_run(app, prog, url, 'P3')
        p4 = await stopped_run(app, prog, url, 'P4', 'fail')
        p5 = await stopped_run(app, prog, url, 'P5', 'deadline', deadline=P5_DEADLINE)
        p6 = await let_finish_fail_run(app, prog, url, 'P6')
        p7 = await fail_paused_run(app, prog, url, 'P7')
        p1 = await paused_run(app, prog, url, 'P1')
        end = await wait_end(app, p1.root)

        # outcome_everywhere: the five ends.
        # guarantee: W3
        # guarantee: X01p
        assert end == perennial.Completed(pipeline.Published(label='P1')), end
        await inv.check_workflow_end(app, p1.root, perennial.RunEndKind.COMPLETED, end)
        p1_children: list[tuple[Any, object]] = [(p1.root, end)]
        for tree in (p1,):
            for child, value in ((tree.transform, 'clean'), (tree.normalize, 'normalize'), (tree.load, 'load')):
                done = await app.wait(child, max_wait=timedelta(0))
                # guarantee: W4
                # guarantee: X06p
                assert done == perennial.Completed(pipeline.Done(stage=value, label='P1')), (child, done)
                await inv.check_workflow_end(app, child, perennial.RunEndKind.COMPLETED, done)
                p1_children.append((child, done))
        await check_fresh_app_reads(prog.definitions, url, p1_children)
        for tree in (p2, p3):
            await inv.check_workflow_not_completed(
                app, tree.root, perennial.RunEndKind.CANCELLED, perennial.Cancelled, perennial.CancelCause.CANCELLED_BY_OPERATOR
            )
        await inv.check_workflow_not_completed(
            app, p4.root, perennial.RunEndKind.FAILED, perennial.BuiltInFailure, perennial.WorkflowFailureCause.FAILED_BY_OPERATOR
        )
        await inv.check_workflow_not_completed(
            app, p6.root, perennial.RunEndKind.FAILED, perennial.BuiltInFailure, perennial.WorkflowFailureCause.FAILED_BY_OPERATOR
        )
        await inv.check_workflow_not_completed(
            app, p7.root, perennial.RunEndKind.FAILED, perennial.BuiltInFailure, perennial.WorkflowFailureCause.FAILED_BY_OPERATOR
        )
        await inv.check_workflow_not_completed(
            app, p5.root, perennial.RunEndKind.DEADLINE_PASSED, perennial.DeadlinePassed,
            perennial.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED,
        )
        for tree in (p2, p3, p4, p5, p6, p7):
            await check_children_cancelled(app, tree)
            await check_publish_never_ran(app, prog, tree)
        for tree in (p2, p4, p5, p7):
            for run, step, definition in (
                (tree.root, 'extract', prog.extract),
                (tree.transform, 'clean', prog.clean),
                (tree.normalize, 'normalize_task', prog.normalize_task),
                (tree.load, 1, prog.load_step),
            ):
                found_step = await app.step(run, step, definition)
                # guarantee: G6
                assert isinstance(found_step, perennial.Found) and isinstance(found_step.value.facts, perennial.StepEnded), found_step
                # guarantee: G7
                assert found_step.value.facts.end is perennial.RunEndKind.CANCELLED, (tree.label, run, step, found_step.value.facts)
        for tree in (p3, p6):
            for run, step, definition in (
                (tree.root, 'extract', prog.extract),
                (tree.transform, 'clean', prog.clean),
                (tree.normalize, 'normalize_task', prog.normalize_task),
                (tree.load, 1, prog.load_step),
            ):
                found_step = await app.step(run, step, definition)
                # guarantee: G9
                assert isinstance(found_step, perennial.Found) and isinstance(found_step.value.facts, perennial.StepEnded), found_step
                # guarantee: G20
                # guarantee: R42p
                assert found_step.value.facts.end is perennial.RunEndKind.COMPLETED, (tree.label, run, step, found_step.value.facts)

        # P1: the pause and the resume, once each, on the root and on every child (the history of each run).
        pause_cycle = [
            perennial.StateChangeCause.PAUSED_BY_OPERATOR, perennial.StateChangeCause.RESUMED_BY_OPERATOR,
        ]
        causes = await inv.state_causes(app, p1.root)
        # guarantee: G21
        assert [c for c in causes if c in pause_cycle] == pause_cycle, f'P1 root state changes: {causes}'
        for child in (p1.transform, p1.normalize, p1.load):
            child_causes = await inv.state_causes(app, child)
            wanted = [perennial.StateChangeCause.PAUSED_BY_PARENT, perennial.StateChangeCause.RESUMED_BY_PARENT]
            kept = [c for c in child_causes if c in wanted or c in pause_cycle]
            # guarantee: R31p
            assert kept == wanted, f'P1 child {child.id} state changes: {child_causes}'
        for tree in (p2, p3, p4, p5):
            causes = await inv.state_causes(app, tree.root)
            # guarantee: R42p
            assert not any(c in pause_cycle for c in causes), f'{tree.label}: paused without a command: {causes}'

        # Pause and resume change state: no CommandAppliedEvent is written for a state-changing command.
        # guarantee: R36p
        assert inv.events_of(await inv.history(app, p1.root), perennial.CommandAppliedEvent) == [], 'P1 command events'

        # The publish node of P1 recorded no start before the resume.
        publish_step = await app.step(p1.root, 'publish', prog.publish)
        # guarantee: G4
        assert isinstance(publish_step, perennial.Found), publish_step
        number = publish_step.value.facts.number
        events = await inv.history(app, p1.root)
        resumed_at = next(i for i, (_, e) in enumerate(events) if isinstance(e, perennial.WorkflowRunStateChangedEvent)
                          and e.cause is perennial.StateChangeCause.RESUMED_BY_OPERATOR)
        for index, (_, event) in enumerate(events):
            if isinstance(event, perennial.StepRecordedEvent) and event.step == number and event.state is perennial.StepStateCode.STARTED:
                # guarantee: G8
                assert index > resumed_at, f'P1: publish started at event {index}, before the resume at {resumed_at}'

        # cancel_after_end and pause/resume after end.
        p1_ended_at = next(at for at, e in events if isinstance(e, perennial.WorkflowRunEndedEvent))
        late = await app.cancel(p1.root, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='after the end')
        # guarantee: R38p
        assert isinstance(late, perennial.NotApplied) and isinstance(late.reason, perennial.RunAlreadyEnded), late
        # guarantee: W3
        assert late.reason.end is perennial.RunEndKind.COMPLETED, late
        # guarantee: R31p
        # guarantee: W3
        assert late.reason.ended_at == p1_ended_at, (late.reason.ended_at, p1_ended_at)

        late_pause = await app.pause(p1.root, reason='pause after end')
        # guarantee: G7
        assert (
            isinstance(late_pause, perennial.NotApplied)
            and isinstance(late_pause.reason, perennial.RunAlreadyEnded)
            and late_pause.reason.end is perennial.RunEndKind.COMPLETED
        ), late_pause
        late_resume = await app.resume(p1.root, reason='resume after end')
        # guarantee: G7
        assert (
            isinstance(late_resume, perennial.NotApplied)
            and isinstance(late_resume.reason, perennial.RunAlreadyEnded)
            and late_resume.reason.end is perennial.RunEndKind.COMPLETED
        ), late_resume

        late_cancel_failed = await app.cancel(
            p4.root, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='cancel failed run'
        )
        # guarantee: W3
        assert (
            isinstance(late_cancel_failed, perennial.NotApplied)
            and isinstance(late_cancel_failed.reason, perennial.RunAlreadyEnded)
            and late_cancel_failed.reason.end is perennial.RunEndKind.FAILED
        ), late_cancel_failed
        late_cancel_deadline = await app.cancel(
            p5.root, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='cancel deadline run'
        )
        # guarantee: W3
        assert (
            isinstance(late_cancel_deadline, perennial.NotApplied)
            and isinstance(late_cancel_deadline.reason, perennial.RunAlreadyEnded)
            and late_cancel_deadline.reason.end is perennial.RunEndKind.DEADLINE_PASSED
        ), late_cancel_deadline
        late_cancel_cancelled = await app.cancel(
            p2.root, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='cancel cancelled run'
        )
        # guarantee: W3
        assert (
            isinstance(late_cancel_cancelled, perennial.NotApplied)
            and isinstance(late_cancel_cancelled.reason, perennial.RunAlreadyEnded)
            and late_cancel_cancelled.reason.end is perennial.RunEndKind.CANCELLED
        ), late_cancel_cancelled

        # effects_once, bodies_bounded, history_matches_effects.
        inv.check_effects_once(url, {
            'extract': {'P1', 'P3', 'P6'}, 'clean': {'P1', 'P3', 'P6'},
            'normalize': {'P1', 'P3', 'P6'}, 'load': {'P1', 'P3', 'P6'},
            'publish': {'P1'},
        })
        starts: dict[tuple[str, str], int] = {
            (stage, label): 1 for stage in pipeline.STAGES for label in ('P1', 'P2', 'P3', 'P4', 'P5', 'P6', 'P7')
        }
        starts[('publish', 'P1')] = 1
        inv.check_body_starts(url, starts)
        for tree in (p1, p2, p3, p4, p5, p6, p7):
            await check_steps_match_effects(app, prog, url, tree)
            await check_lineage(app, url, prog, tree)
        await inv.check_no_stuck_run(app)


# --- CTL-05: the claims desk, a paused durable run that keeps taking facts


C2_DEADLINE: Final = timedelta(seconds=25)
"""The deadline of claim C2: above the time that two gated bodies and a one second sleep need to show their state
(a few seconds, longer on a loaded machine), far below the bound of any wait."""

C1_SLEEP_SECONDS: Final = 10
"""The sleep of claim C1: C1 is paused while the sleep is open (the pause follows the start by a few seconds)."""

SHORT_SLEEP_SECONDS: Final = 1

CTL_05_MODES: Final = [
    pytest.param(Mode.ISOLATED, True, id='isolated'),
    pytest.param(Mode.SHARED_ASYNC, True, id='shared_async'),
    pytest.param(Mode.SHARED_ASYNC, False, id='shared_async-bodies_ignore_their_stop'),
    pytest.param(Mode.SHARED_THREAD, True, id='shared_thread'),
]
"""The seat mode and whether the gated bodies end at their first stop request (`cooperative`). The bodies of the
case that ignores the stop are dropped by the second cancel of their child after the cancel grace: the child closes
while other bodies still run on it, and the due sleep of C1, the deadline of C2 and the end of C3 still find a seat."""


async def step_facts(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, kind: perennial.StepKind) -> list[perennial.StepFacts]:
    return [s for s in await inv.steps(app, run) if s.kind is kind]


async def wait_step(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, kind: perennial.StepKind, ended: bool, what: str) -> None:
    """Wait until a step of `kind` is ended (`ended`) or open (not `ended`)."""

    async def read() -> bool | None:
        wanted = perennial.StepEnded if ended else perennial.StepOpen
        return True if any(isinstance(s, wanted) for s in await step_facts(app, run, kind)) else None

    await wait_until(read, bound=STEP_BOUND, what=what)


async def start_claim(
    app: perennial.AsyncPerennial, prog: claims.Program, url: str, label: str, sleep_seconds: int,
    *, deadline: timedelta | None = None,
) -> perennial.AnyDurableRunRef:
    """Start one claim, open the gate of its settle step (settle is held back by the pause, not by its gate), and wait
    until its two bodies (assess and verify) stand."""
    ledger.open_gate(url, gate_name('settle', label))
    value = claims.ClaimIn(label=label, sleep_seconds=sleep_seconds)

    async def start_once() -> perennial.sets.StartOutcome[perennial.DurableRunRef[claims.ClaimIn, Any, Any]]:
        match deadline:
            case None:
                return await app.start(prog.claim, value)
            case length:
                return await app.start(prog.claim, value, deadline=length)

    started = await when_range_open(start_once)
    assert isinstance(started, perennial.Started), started
    run = started.run

    async def standing() -> bool | None:
        bodies = {s.body for s in ledger.body_starts(url) if s.key == label}
        return True if {'assess', 'verify'} <= bodies else None

    await wait_until(standing, bound=STEP_BOUND, what=f'{label}: the assess body and the verify body standing')
    return run


async def pause_run(app: perennial.AsyncPerennial, run: perennial.AnyDurableRunRef, label: str) -> None:
    paused = await app.pause(run, reason=f'{label}: pause')
    assert isinstance(paused, perennial.Applied), f'{label}: pause {paused}'
    await wait_state(app, run, perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.OPERATOR), f'{label}: paused')


async def send_evidence(app: perennial.AsyncPerennial, run: perennial.AnyDurableRunRef, label: str, match_key: str, note: str) -> None:
    sent = await app.signal(run, claims.Evidence(note=note), match_key=match_key)
    assert isinstance(sent, perennial.Signaled), f'{label}: signal {sent}'


async def drive_claim_one(app: perennial.AsyncPerennial, prog: claims.Program, url: str) -> perennial.AnyDurableRunRef:
    """C1: paused while its sleep is open; the sleep and the pending step end while paused, the child (paused with its
    parent) stays open, settle does not start; Evidence sent while paused; then resumed."""
    run = await start_claim(app, prog, url, 'C1', C1_SLEEP_SECONDS)
    await wait_step(app, run, perennial.StepKind.SLEEP, False, 'C1: the sleep open')
    await pause_run(app, run, 'C1')
    await send_evidence(app, run, 'C1', 'C1', 'c1-evidence')
    ledger.open_gate(url, gate_name('assess', 'C1'))
    ledger.open_gate(url, gate_name('verify', 'C1'))
    await wait_step(app, run, perennial.StepKind.SLEEP, True, 'C1: the sleep ended while paused')
    await wait_step(app, run, perennial.StepKind.TASK, True, 'C1: the pending step ended while paused')
    child_id = await inv.step_run_id(app, run, 2, prog.verify)
    assert child_id is not None, 'C1: no verify child'
    child_state = await app.state(prog.verify.ref(child_id))
    assert isinstance(child_state, perennial.Found) and child_state.value.state == perennial.WorkflowRunPaused(
        pause_reason=perennial.PauseReason.PARENT
    ), f'C1: the child of a paused run: {child_state}'
    child_steps = await step_facts(app, run, perennial.StepKind.CHILD)
    assert len(child_steps) == 1 and isinstance(child_steps[0], perennial.StepOpen), f'C1: child step while paused: {child_steps}'
    state = await app.state(run)
    assert isinstance(state, perennial.Found) and state.value.state == perennial.WorkflowRunPaused(
        pause_reason=perennial.PauseReason.OPERATOR
    ), state
    assert not any(s.body == 'settle' for s in ledger.body_starts(url)), 'C1: settle started while paused'
    resumed = await app.resume(run, reason='C1: resume')
    assert isinstance(resumed, perennial.Applied), f'C1: resume {resumed}'
    return run


async def drive_claim_two(app: perennial.AsyncPerennial, prog: claims.Program, url: str) -> perennial.AnyDurableRunRef:
    """C2: paused while it waits for Evidence; Evidence is taken while paused; the deadline passes while paused."""
    run = await start_claim(app, prog, url, 'C2', SHORT_SLEEP_SECONDS, deadline=C2_DEADLINE)
    ledger.open_gate(url, gate_name('assess', 'C2'))
    await wait_step(app, run, perennial.StepKind.WAIT_FOR_FIRST, False, 'C2: the Evidence wait open')
    await pause_run(app, run, 'C2')
    await send_evidence(app, run, 'C2', 'C2', 'c2-evidence')
    await wait_step(app, run, perennial.StepKind.WAIT_FOR_FIRST, True, 'C2: the Evidence wait ended while paused')
    return run


async def drive_claim_three(
    app: perennial.AsyncPerennial, prog: claims.Program, url: str, *, unmatched_evidence: bool = False
) -> perennial.AnyDurableRunRef:
    """C3: paused while it waits for Evidence; cancelled while paused. With `unmatched_evidence`, an Evidence that no
    wait matches is buffered first (the signal that the run never consumes)."""
    run = await start_claim(app, prog, url, 'C3', SHORT_SLEEP_SECONDS)
    ledger.open_gate(url, gate_name('assess', 'C3'))
    # The effect of the body and the end of its step are two writes: a cancel between them leaves the effect of a cancelled step.
    await wait_step(app, run, perennial.StepKind.TASK, True, 'C3: the assess step ended')
    await wait_step(app, run, perennial.StepKind.WAIT_FOR_FIRST, False, 'C3: the Evidence wait open')
    await pause_run(app, run, 'C3')
    if unmatched_evidence:
        await send_evidence(app, run, 'C3', 'C3-unmatched', 'c3-evidence')
    cancelled = await app.cancel(run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='C3: cancel')
    assert isinstance(cancelled, perennial.Applied), f'C3: cancel {cancelled}'
    return run


def position_of(events: list[tuple[Any, Any]], kind: type) -> int:
    """The index of the one event of type `kind`."""
    found = [i for i, (_, e) in enumerate(events) if isinstance(e, kind)]
    assert len(found) == 1, f'{kind.__name__}: {len(found)} events'
    return found[0]


def cause_position(events: list[tuple[Any, Any]], cause: perennial.StateChangeCause) -> int:
    found = [
        i
        for i, (_, e) in enumerate(events)
        if isinstance(e, perennial.WorkflowRunStateChangedEvent) and e.cause is cause
    ]
    assert len(found) == 1, f'WorkflowRunStateChangedEvent cause={cause}: {len(found)} events'
    return found[0]


def claims_entry(mode: Mode, cooperative: bool) -> str:
    """The worker app of the claims program: blocking for thread seats; `stubborn` when the bodies ignore their stop."""
    match (mode.blocking, cooperative):
        case (True, True):
            return 'blocking_app'
        case (False, True):
            return 'app'
        case (False, False):
            return 'stubborn_app'
        case (True, False):
            raise AssertionError('a thread seat cannot be cancelled: its body must end at its stop request')


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(('mode', 'cooperative'), CTL_05_MODES)
async def test_ctl_05_a_paused_durable_run_takes_signals_timers_and_ends_but_starts_no_work(
    scenario: Scenario, mode: Mode, cooperative: bool
) -> None:
    prog = claims.program(mode, cooperative=cooperative)
    scenario.workers.start(
        f'tests.e2e.scenarios.programs.claims_desk:{claims_entry(mode, cooperative)}_{mode.value}', name='w1'
    )
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        c1, c2, c3 = await asyncio.gather(
            drive_claim_one(app, prog, url), drive_claim_two(app, prog, url), drive_claim_three(app, prog, url)
        )
        end_c1 = await wait_end(app, c1)
        _end_c2 = await wait_end(app, c2)
        _end_c3 = await wait_end(app, c3)
        # The verify bodies of C2 and C3 were stopped with their parents: opening their gates now applies nothing.
        ledger.open_gate(url, gate_name('verify', 'C2'))
        ledger.open_gate(url, gate_name('verify', 'C3'))

        # outcome_everywhere.
        # guarantee: R36p
        assert end_c1 == perennial.Completed(claims.Settled(label='C1', evidence='c1-evidence')), end_c1
        await inv.check_workflow_end(app, c1, perennial.RunEndKind.COMPLETED, end_c1)
        await inv.check_workflow_not_completed(
            app, c2, perennial.RunEndKind.DEADLINE_PASSED, perennial.DeadlinePassed,
            perennial.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED,
        )
        await inv.check_workflow_not_completed(
            app, c3, perennial.RunEndKind.CANCELLED, perennial.Cancelled, perennial.CancelCause.CANCELLED_BY_OPERATOR
        )

        # C1 history: the facts are recorded between the pause and the resume; settle starts after the resume.
        events = await inv.history(app, c1)
        paused_at = cause_position(events, perennial.StateChangeCause.PAUSED_BY_OPERATOR)
        resumed_at = cause_position(events, perennial.StateChangeCause.RESUMED_BY_OPERATOR)
        ended = [
            i for i, (_, e) in enumerate(events)
            if isinstance(e, perennial.StepRecordedEvent) and e.kind is perennial.StepKind.SLEEP
            and e.state is perennial.StepStateCode.SUCCEEDED
        ]
        # guarantee: R37p
        assert ended and paused_at < ended[0] < resumed_at, f'C1: sleep succeeded at {ended}, paused {paused_at}..{resumed_at}'
        first_record: dict[perennial.StepKind, int] = {}
        for i, (_, e) in enumerate(events):
            if isinstance(e, perennial.StepRecordedEvent):
                first_record.setdefault(e.kind, i)
        order = (perennial.StepKind.CHILD, perennial.StepKind.SLEEP, perennial.StepKind.WAIT_FOR_FIRST)
        # guarantee: G20
        assert all(kind in first_record for kind in order), first_record
        # guarantee: G6
        assert [first_record[kind] for kind in order] == sorted(first_record[kind] for kind in order), first_record
        assert first_record[perennial.StepKind.CHILD] < paused_at, first_record
        assert first_record[perennial.StepKind.SLEEP] < paused_at, first_record
        assert first_record[perennial.StepKind.WAIT_FOR_FIRST] > resumed_at, first_record
        child_succeeded = [
            i for i, (_, e) in enumerate(events)
            if isinstance(e, perennial.StepRecordedEvent) and e.kind is perennial.StepKind.CHILD
            and e.state is perennial.StepStateCode.SUCCEEDED
        ]
        assert child_succeeded and all(i > resumed_at for i in child_succeeded), f'C1: child records {child_succeeded}, resumed {resumed_at}'
        wait_succeeded = [
            i for i, (_, e) in enumerate(events)
            if isinstance(e, perennial.StepRecordedEvent) and e.kind is perennial.StepKind.WAIT_FOR_FIRST
            and e.state is perennial.StepStateCode.SUCCEEDED
        ]
        assert wait_succeeded and all(i > resumed_at for i in wait_succeeded), (
            f'C1: WAIT_FOR_FIRST records {wait_succeeded}, resumed {resumed_at}'
        )
        verify_id = await inv.step_run_id(app, c1, 2, prog.verify)
        assert verify_id is not None
        verify_child = prog.verify.ref(verify_id)
        verify_end = await app.wait(verify_child, max_wait=timedelta(0))
        assert verify_end == perennial.Completed(claims.Done(stage='verify', label='C1')), verify_end
        await inv.check_workflow_end(
            app, verify_child, perennial.RunEndKind.COMPLETED, verify_end
        )
        verify_events = await inv.history(app, verify_child)
        verify_ended_at = next(at for at, e in verify_events if isinstance(e, perennial.WorkflowRunEndedEvent))
        assert verify_ended_at > events[resumed_at][0], (verify_ended_at, events[resumed_at][0])
        settle_number = max(s.number for s in await step_facts(app, c1, perennial.StepKind.TASK))
        for index, (_, event) in enumerate(events):
            if isinstance(event, perennial.StepRecordedEvent) and event.step == settle_number and event.state is perennial.StepStateCode.STARTED:
                assert index > resumed_at, f'C1: settle started at event {index}, before the resume at {resumed_at}'

        # C2 history: the signal is taken while paused; the deadline ends the paused run (no resume).
        events = await inv.history(app, c2)
        paused_at = cause_position(events, perennial.StateChangeCause.PAUSED_BY_OPERATOR)
        deadline_at = cause_position(events, perennial.StateChangeCause.ENDING_BY_DEADLINE)
        accepted_at = position_of(events, perennial.SignalAcceptedEvent)
        consumed_at = position_of(events, perennial.SignalConsumedEvent)
        assert paused_at < accepted_at < consumed_at < deadline_at, (
            f'C2: paused {paused_at}, Evidence accepted {accepted_at}, consumed {consumed_at}, deadline {deadline_at}'
        )
        assert perennial.StateChangeCause.RESUMED_BY_OPERATOR not in await inv.state_causes(app, c2)

        # C3 history: cancelled while paused, with its wait cancelled; no signal was taken.
        events = await inv.history(app, c3)
        paused_at = cause_position(events, perennial.StateChangeCause.PAUSED_BY_OPERATOR)
        cancel_at = cause_position(events, perennial.StateChangeCause.ENDING_BY_OPERATOR_CANCEL)
        assert paused_at < cancel_at, f'C3: paused {paused_at}, cancel {cancel_at}'
        assert not inv.events_of(events, perennial.SignalConsumedEvent)
        waits = [
            e for _, e in events
            if isinstance(e, perennial.StepRecordedEvent) and e.kind is perennial.StepKind.WAIT_FOR_FIRST
            and e.state is perennial.StepStateCode.CANCELLED
        ]
        assert len(waits) == 1, f'C3: the cancelled Evidence wait: {waits}'

        # The children of C2 and C3 end cancelled with their parent; C1's child completes.
        for run in (c2, c3):
            verify = await inv.step_run_id(app, run, 2, prog.verify)
            assert verify is not None, f'{run.id}: no verify child'
            await inv.check_workflow_not_completed(
                app, prog.verify.ref(verify), perennial.RunEndKind.CANCELLED, perennial.Cancelled,
                perennial.CancelCause.CANCELLED_BY_PARENT,
            )

        # signals_once, effects_once, bodies_bounded, history_matches_effects, lineage, no_stuck_run.
        await inv.check_signals_once(app, c1, [(perennial.SignalDelivery.BUFFERED, inv.SignalResolution.CONSUMED)])
        await inv.check_signals_once(app, c2, [(perennial.SignalDelivery.DELIVERED, inv.SignalResolution.CONSUMED)])
        await inv.check_signals_once(app, c3, [])
        inv.check_effects_once(url, {'assess': {'C1', 'C2', 'C3'}, 'verify': {'C1'}, 'settle': {'C1'}})
        starts = {(stage, label): 1 for stage in ('assess', 'verify') for label in ('C1', 'C2', 'C3')}
        starts[('settle', 'C1')] = 1
        inv.check_body_starts(url, starts)
        task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for label, run in (('C1', c1), ('C2', c2), ('C3', c3)):
            await inv.check_origin(app, run, perennial.SentByCaller())
            assess_step = (await step_facts(app, run, perennial.StepKind.TASK))[0]
            await inv.check_completed_iff_effect(app, url, run, assess_step.number, prog.assess, effect='assess', key=label)
            assess_read = await app.step(run, assess_step.number, prog.assess)
            assert isinstance(assess_read, perennial.Found)
            task_runs[('assess', label)] = prog.assess.ref(inv.task_run_id_of_step(assess_read.value.facts))
            child = await app.step(run, 2, prog.verify)
            assert isinstance(child, perennial.Found), child
            verify_run_id = await inv.step_run_id(app, run, 2, prog.verify)
            assert verify_run_id is not None, run
            child_run = prog.verify.ref(verify_run_id)
            await inv.check_origin(app, child_run, perennial.SentByRun(run_id=run.id, step=2))
            await inv.check_completed_iff_effect(app, url, child_run, 1, prog.verify_step, effect='verify', key=label)
            verify_step_read = await app.step(child_run, 1, prog.verify_step)
            assert isinstance(verify_step_read, perennial.Found), verify_step_read
            if isinstance(verify_step_read.value.facts, perennial.StepEnded) and isinstance(
                verify_step_read.value.facts.run, perennial.StepHasRun
            ):
                task_runs[('verify', label)] = prog.verify_step.ref(inv.task_run_id_of_step(verify_step_read.value.facts))
            if label == 'C1':
                settle_steps = [
                    s for s in await step_facts(app, run, perennial.StepKind.TASK) if s.number != assess_step.number
                ]
                assert len(settle_steps) == 1, settle_steps
                settle_read = await app.step(run, settle_steps[0].number, prog.settle)
                assert isinstance(settle_read, perennial.Found)
                task_runs[('settle', 'C1')] = prog.settle.ref(inv.task_run_id_of_step(settle_read.value.facts))
        await check_attempts_match_ledger(app, url, task_runs)
        c2_waited = await app.wait(c2, max_wait=timedelta(0))
        c3_waited = await app.wait(c3, max_wait=timedelta(0))
        await check_fresh_app_reads(
            prog.definitions, url,
            [(c1, end_c1), (c2, c2_waited), (c3, c3_waited), (verify_child, verify_end)],
        )
        await inv.check_no_stuck_run(app)

        # drain_ends: a child that closed (after a second cancel) retires after its last occupant.
        async def retired() -> bool | None:
            return True if await inv.draining_children(app) == [] else None

        await wait_until(retired, bound=STEP_BOUND, what='no child stays DRAINING with occupants after the run ends')


async def wait_step_task_ref[E](
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef,
    definition: perennial.Task[ps.ClaimIn, ps.StepDone, E], *, what: str
) -> perennial.TaskRunRef[ps.ClaimIn, ps.StepDone, E]:
    async def read() -> perennial.TaskRunRef[ps.ClaimIn, ps.StepDone, E] | None:
        for step in await inv.steps(app, run):
            if step.kind is perennial.StepKind.TASK:
                made = await inv.step_run_id(app, run, step.number, definition)
                if made is not None:
                    return definition.ref(made)
        return None

    return await wait_until(read, bound=STEP_BOUND, what=what)


async def wait_task_code(
    app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef, code: perennial.TaskRunStateCode, *, what: str
) -> None:
    last: list[object] = []

    async def read() -> bool | None:
        found = await app.state(run)
        assert isinstance(found, perennial.Found), found
        last.append(found.value.state)
        state = found.value.state
        return True if isinstance(state, perennial.TaskRunOpen) and state.code is code else None

    try:
        await wait_until(read, bound=STEP_BOUND, what=what)
    except AssertionError as failure:
        raise AssertionError(f'{failure}; last state {last[-1] if last else None!r}') from failure


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_05_a_claimed_step_is_parked_during_a_pause_and_the_same_task_run_starts_after_resume(
    scenario: Scenario,
) -> None:
    prog = ps.program()
    worker = scenario.workers.start('tests.e2e.scenarios.programs.parked_step:app_prefetch', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        blocker = await when_range_open(lambda: app.send(prog.blocker, ps.ClaimIn(key='b')))
        assert isinstance(blocker, perennial.Sent), blocker

        async def blocker_standing() -> bool | None:
            return True if any(s.key == 'b' for s in ledger.body_starts(scenario.url, 'blocker')) else None

        await wait_until(blocker_standing, bound=STEP_BOUND, what='the blocker holding the only isolated child')
        started = await when_range_open(lambda: app.start(prog.parked, ps.ClaimIn(key='P1')))
        assert isinstance(started, perennial.Started), started
        run = started.run
        step_ref = await wait_step_task_ref(app, run, prog.step, what='the parked step task run exists')
        await wait_task_code(
            app, step_ref, perennial.TaskRunStateCode.CLAIMED, what='the step task run claimed ahead behind the blocker'
        )
        paused = await app.pause(run, reason='park the claimed step')
        # guarantee: R35p
        assert isinstance(paused, perennial.Applied), paused
        await wait_state(
            app, run, perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.OPERATOR), 'the parked run paused'
        )
        await wait_task_code(
            app, step_ref, perennial.TaskRunStateCode.CLAIMED, what='the claimed step stays claimed during the pause'
        )
        assert not any(s.body == 'step' and s.key == 'P1' for s in ledger.body_starts(scenario.url))
        ledger.open_gate(scenario.url, ps.BLOCKER_GATE)
        blocker_end = await app.wait(blocker.run, max_wait=STEP_BOUND)
        assert blocker_end == perennial.Completed(ps.StepDone(key='b')), blocker_end
        await asyncio.sleep(0.5)
        # guarantee: G6
        # guarantee: R35p
        assert not any(s.body == 'step' and s.key == 'P1' for s in ledger.body_starts(scenario.url)), (
            'the claimed step started while its run stayed paused'
        )
        await wait_task_code(
            app, step_ref, perennial.TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN,
            what='the released claimed step parked by the pause',
        )
        await wait_task_code(
            app, step_ref, perennial.TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN,
            what='the step still parked after the seat freed',
        )
        resumed = await app.resume(run, reason='unpark the claimed step')
        assert isinstance(resumed, perennial.Applied), resumed
        end = await app.wait(run, max_wait=STEP_BOUND)
        assert end == perennial.Completed(ps.StepDone(key='P1')), end
        state = await app.state(step_ref)
        # guarantee: R35p
        assert isinstance(state, perennial.Found) and state.value.state == perennial.RunEnded(
            end=perennial.RunEndKind.COMPLETED
        ), state
        facts = await inv.attempts(app, step_ref)
        # guarantee: R35p
        assert (
            len(facts) == 1
            and isinstance(facts[0], perennial.AttemptEnded)
            and facts[0].number == 1
            # One claim before the pause and one after the resume: the park left the count as it was.
            and facts[0].claims == 2
            and isinstance(facts[0].end, perennial.AttemptCompleted)
        ), facts
        step_starts = [s for s in ledger.body_starts(scenario.url, 'step') if s.key == 'P1']
        assert len(step_starts) == 1 and step_starts[0].attempt == 1, step_starts
        inv.check_effects_once(scenario.url, {'blocker': {'b'}, 'step': {'P1'}})
        inv.check_body_starts(scenario.url, {('blocker', 'b'): 1, ('step', 'P1'): 1})
        worker.terminate()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_05_a_waiting_step_is_parked_during_a_pause_and_the_same_task_run_begins_after_resume(
    scenario: Scenario,
) -> None:
    prog = ps.program()
    worker = scenario.workers.start('tests.e2e.scenarios.programs.parked_step:app_no_prefetch', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        blocker = await when_range_open(lambda: app.send(prog.blocker, ps.ClaimIn(key='b')))
        assert isinstance(blocker, perennial.Sent), blocker

        async def blocker_standing() -> bool | None:
            return True if any(s.key == 'b' for s in ledger.body_starts(scenario.url, 'blocker')) else None

        await wait_until(blocker_standing, bound=STEP_BOUND, what='the blocker holding the only isolated child')
        started = await when_range_open(lambda: app.start(prog.parked, ps.ClaimIn(key='P2')))
        assert isinstance(started, perennial.Started), started
        run = started.run
        step_ref = await wait_step_task_ref(app, run, prog.step, what='the waiting step task run exists')
        await wait_task_code(
            app, step_ref, perennial.TaskRunStateCode.WAITING, what='the step task run waits for the only seat'
        )
        paused = await app.pause(run, reason='park the waiting step')
        # guarantee: G6
        assert isinstance(paused, perennial.Applied), paused
        await wait_state(
            app, run, perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.OPERATOR), 'the parked run paused'
        )
        await wait_task_code(
            app, step_ref, perennial.TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN, what='the waiting step parked by the pause'
        )
        assert not any(s.body == 'step' and s.key == 'P2' for s in ledger.body_starts(scenario.url))
        ledger.open_gate(scenario.url, ps.BLOCKER_GATE)
        blocker_end = await app.wait(blocker.run, max_wait=STEP_BOUND)
        assert blocker_end == perennial.Completed(ps.StepDone(key='b')), blocker_end
        await asyncio.sleep(0.5)
        # guarantee: R35p
        assert not any(s.body == 'step' and s.key == 'P2' for s in ledger.body_starts(scenario.url)), (
            'the parked step began while its run stayed paused'
        )
        await wait_task_code(
            app, step_ref, perennial.TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN, what='the step still parked after the seat freed'
        )
        resumed = await app.resume(run, reason='unpark the waiting step')
        assert isinstance(resumed, perennial.Applied), resumed
        end = await app.wait(run, max_wait=STEP_BOUND)
        assert end == perennial.Completed(ps.StepDone(key='P2')), end
        state = await app.state(step_ref)
        assert isinstance(state, perennial.Found) and state.value.state == perennial.RunEnded(
            end=perennial.RunEndKind.COMPLETED
        ), 'end of the parked step task run: ' + str(state)
        inv.check_effects_once(scenario.url, {'blocker': {'b'}, 'step': {'P2'}})
        inv.check_body_starts(scenario.url, {('blocker', 'b'): 1, ('step', 'P2'): 1})
        worker.terminate()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_01_a_cancel_with_no_open_attempt_ends_the_same_under_both_policies(
    scenario: Scenario,
) -> None:
    prog = claims.program(Mode.SHARED_ASYNC)
    worker = scenario.workers.start('tests.e2e.scenarios.programs.claims_desk:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started_a = await when_range_open(lambda: app.start(prog.idle_wait, Label(label='idle-a')))
        started_b = await when_range_open(lambda: app.start(prog.idle_wait, Label(label='idle-b')))
        assert isinstance(started_a, perennial.Started) and isinstance(started_b, perennial.Started)
        run_a, run_b = started_a.run, started_b.run
        for run, name in ((run_a, 'idle-a'), (run_b, 'idle-b')):
            await wait_step(app, run, perennial.StepKind.WAIT_FOR_FIRST, False, f'{name}: waiting for signal')
            steps = await inv.steps(app, run)
            assert not any(s.kind is perennial.StepKind.TASK for s in steps), (name, steps)
        cancel_a = await app.cancel(run_a, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='stop policy')
        cancel_b = await app.cancel(
            run_b, running_steps=perennial.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='let finish policy'
        )
        assert isinstance(cancel_a, perennial.Applied) and isinstance(cancel_b, perennial.Applied)
        for run in (run_a, run_b):
            await wait_end(app, run)
        state_a, state_b = await app.state(run_a), await app.state(run_b)
        assert isinstance(state_a, perennial.Found) and isinstance(state_b, perennial.Found), (state_a, state_b)
        # guarantee: R31p
        assert state_a.value.state == state_b.value.state, (state_a.value.state, state_b.value.state)
        for run in (run_a, run_b):
            await inv.check_workflow_not_completed(
                app, run, perennial.RunEndKind.CANCELLED, perennial.Cancelled, perennial.CancelCause.CANCELLED_BY_OPERATOR
            )
            waits = [s for s in await inv.steps(app, run) if s.kind is perennial.StepKind.WAIT_FOR_FIRST]
            assert len(waits) == 1 and isinstance(waits[0], perennial.StepEnded) and waits[0].end is perennial.RunEndKind.CANCELLED, waits
        causes_a = await inv.state_causes(app, run_a)
        causes_b = await inv.state_causes(app, run_b)
        # guarantee: R31p
        assert causes_a == causes_b, (causes_a, causes_b)
        await inv.check_no_stuck_run(app)
        worker.terminate()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_05_a_run_quarantined_while_paused_can_be_failed(scenario: Scenario) -> None:
    """A paused run does not run its body, so only the engine can quarantine it then: here the wake-up that ran at the
    pause loses its child process, on a worker whose crash limit is 1."""
    prog = surface_reasons.program()
    worker = scenario.workers.start('tests.e2e.scenarios.programs.surface_reasons:app_crash_one', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.sr_pause_poison, surface_reasons.Label(label='qp')))
        assert isinstance(started, perennial.Started), started
        run = started.run

        async def wake_up_at_gate() -> int | None:
            starts = ledger.body_starts(scenario.url, 'sr_pause_kill')
            return next((start.pid for start in starts if start.key == 'qp'), None)

        child_pid = await wait_until(wake_up_at_gate, bound=STEP_BOUND, what='qp: the inline step of the wake-up at its gate')
        await pause_run(app, run, 'qp')
        os.kill(child_pid, signal.SIGKILL)

        async def quarantined_while_paused() -> bool | None:
            state = await app.state(run)
            assert isinstance(state, perennial.Found), state
            return True if isinstance(state.value.state, perennial.WorkflowRunQuarantinedWhilePaused) else None

        await wait_until(quarantined_while_paused, bound=STEP_BOUND, what='qp: quarantined while paused')
        failed = await app.fail(
            run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='fail a run quarantined while paused'
        )
        # guarantee: R42p
        assert isinstance(failed, perennial.Applied), failed
        await wait_end(app, run)
        await inv.check_workflow_not_completed(
            app, run, perennial.RunEndKind.FAILED, perennial.BuiltInFailure, perennial.WorkflowFailureCause.FAILED_BY_OPERATOR
        )
        await inv.check_no_stuck_run(app)
        worker.terminate()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_05_a_change_wait_resolves_during_pause(scenario: Scenario) -> None:
    prog = claims.program(Mode.SHARED_ASYNC)
    worker = scenario.workers.start('tests.e2e.scenarios.programs.claims_desk:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.watch, Label(label='cw')))
        assert isinstance(started, perennial.Started), started
        run = started.run
        await wait_step(app, run, perennial.StepKind.WAIT_FOR_FIRST, False, 'cw: waiting on change')

        async def task_standing() -> bool | None:
            return True if any(s.body == 'watch_task' and s.key == 'cw' for s in ledger.body_starts(scenario.url)) else None

        await wait_until(task_standing, bound=STEP_BOUND, what='cw: watch_task standing at its gate')
        paused = await app.pause(run, reason='pause during change wait')
        assert isinstance(paused, perennial.Applied), paused
        await wait_state(app, run, perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.OPERATOR), 'cw: paused')
        ledger.open_gate(scenario.url, gate_name('watch_task', 'cw'))

        async def wait_succeeded_while_paused() -> bool | None:
            events = await inv.history(app, run)
            return (
                True
                if any(
                    isinstance(e, perennial.StepRecordedEvent)
                    and e.kind is perennial.StepKind.WAIT_FOR_FIRST
                    and e.state is perennial.StepStateCode.SUCCEEDED
                    for _, e in events
                )
                else None
            )

        await wait_until(wait_succeeded_while_paused, bound=STEP_BOUND, what='cw: change wait succeeded during pause')
        resumed = await app.resume(run, reason='resume after change wait')
        assert isinstance(resumed, perennial.Applied), resumed
        end = await wait_end(app, run)
        assert end == perennial.Completed(claims.Done(stage='watch_task', label='cw')), end
        events = await inv.history(app, run)
        paused_at = cause_position(events, perennial.StateChangeCause.PAUSED_BY_OPERATOR)
        resumed_at = cause_position(events, perennial.StateChangeCause.RESUMED_BY_OPERATOR)
        succeeded_at = next(
            i
            for i, (_, e) in enumerate(events)
            if isinstance(e, perennial.StepRecordedEvent)
            and e.kind is perennial.StepKind.WAIT_FOR_FIRST
            and e.state is perennial.StepStateCode.SUCCEEDED
        )
        # guarantee: R34p
        assert paused_at < succeeded_at < resumed_at, (paused_at, succeeded_at, resumed_at)
        worker.terminate()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_05_a_new_work_call_of_a_running_wake_up_suspends_while_paused(
    scenario: Scenario,
) -> None:
    prog = claims.program(Mode.SHARED_ASYNC)
    worker = scenario.workers.start('tests.e2e.scenarios.programs.claims_desk:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.inline_then_settle, Label(label='nw')))
        assert isinstance(started, perennial.Started), started
        run = started.run

        async def inline_standing() -> bool | None:
            return (
                True
                if any(s.body == 'inline_assess' and s.key == 'nw' for s in ledger.body_starts(scenario.url))
                else None
            )

        await wait_until(inline_standing, bound=STEP_BOUND, what='nw: inline step standing at its gate')
        paused = await app.pause(run, reason='pause during inline step')
        assert isinstance(paused, perennial.Applied), paused
        await wait_state(app, run, perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.OPERATOR), 'nw: paused')
        ledger.open_gate(scenario.url, gate_name('inline_assess', 'nw'))

        async def wake_ended_after_pause() -> bool | None:
            events = await inv.history(app, run)
            paused_at = next(
                (
                    i
                    for i, (_, e) in enumerate(events)
                    if isinstance(e, perennial.WorkflowRunStateChangedEvent)
                    and e.cause is perennial.StateChangeCause.PAUSED_BY_OPERATOR
                ),
                None,
            )
            if paused_at is None:
                return None
            return (
                True
                if any(
                    i > paused_at and isinstance(e, perennial.WakeUpEndedEvent)
                    for i, (_, e) in enumerate(events)
                )
                else None
            )

        await wait_until(wake_ended_after_pause, bound=STEP_BOUND, what='nw: wake-up ended while paused')
        # guarantee: R34p
        assert not any(
            s.body == 'settle' and s.key == 'nw' for s in ledger.body_starts(scenario.url)
        ), 'nw: settle started while paused'
        events_before = await inv.history(app, run)
        # guarantee: R34p
        assert not any(
            isinstance(e, perennial.StepRecordedEvent)
            and e.kind is perennial.StepKind.TASK
            and e.state is perennial.StepStateCode.STARTED
            for _, e in events_before
        ), events_before
        ledger.open_gate(scenario.url, gate_name('settle', 'nw'))
        resumed = await app.resume(run, reason='resume after suspended new work')
        assert isinstance(resumed, perennial.Applied), resumed
        end = await wait_end(app, run)
        assert end == perennial.Completed(claims.Done(stage='settle', label='nw')), end
        inv.check_body_starts(scenario.url, {('inline_assess', 'nw'): 1, ('settle', 'nw'): 1})
        worker.terminate()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_05_a_retry_due_during_a_pause_starts_after_resume(scenario: Scenario) -> None:
    prog = ps.program()
    worker = scenario.workers.start('tests.e2e.scenarios.programs.parked_step:app_prefetch', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.due_retry, ps.ClaimIn(key='R1')))
        assert isinstance(started, perennial.Started), started
        run = started.run
        step_ref = await wait_step_task_ref(app, run, prog.retry_step, what='the retry step task run exists')

        async def first_attempt_failed() -> bool | None:
            facts = await inv.attempts(app, step_ref)
            if len(facts) != 1 or not isinstance(facts[0], perennial.AttemptEnded):
                return None
            end = facts[0].end
            return True if isinstance(end, perennial.AttemptFailed) and end.error.code == 'PARKED_BUSY' else None

        await wait_until(first_attempt_failed, bound=STEP_BOUND, what='the first attempt failed and its retry is due later')
        paused = await app.pause(run, reason='pause before the retry is due')
        # guarantee: R35p
        assert isinstance(paused, perennial.Applied), paused
        await wait_state(
            app, run, perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.OPERATOR), 'the retry run paused'
        )
        await wait_task_code(
            app, step_ref, perennial.TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN, what='the retry-due task run parked'
        )
        await asyncio.sleep(ps.RETRY_DELAY.total_seconds() + 1.0)
        starts = [s for s in ledger.body_starts(scenario.url, 'retry_step') if s.key == 'R1']
        assert len(starts) == 1, f'the due retry started while the run was paused: {starts}'
        resumed = await app.resume(run, reason='let the due retry start')
        assert isinstance(resumed, perennial.Applied), resumed
        end = await app.wait(run, max_wait=ps.RETRY_DELAY + STEP_BOUND)
        assert end == perennial.Completed(ps.StepDone(key='R1')), end
        starts = [s for s in ledger.body_starts(scenario.url, 'retry_step') if s.key == 'R1']
        assert len(starts) == 2, starts
        facts = await inv.attempts(app, step_ref)
        assert len(facts) == 2 and isinstance(facts[-1], perennial.AttemptEnded), facts
        assert isinstance(facts[-1].end, perennial.AttemptCompleted), facts
        inv.check_effects_once(scenario.url, {'retry_step': {'R1'}})
        inv.check_body_starts(scenario.url, {('retry_step', 'R1'): 2})
        worker.terminate()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_05_a_signal_and_a_cancel_are_ordered_by_the_run_lock(scenario: Scenario) -> None:
    """A signal and a cancel of one run wait for its lock together. The signal that gets the lock first is accepted and
    stands before the cancel in the history; the signal that gets it after the cancel is refused and leaves no event."""
    mode = Mode.SHARED_ASYNC
    prog = claims.program(mode, cooperative=True)
    url = scenario.url
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.claims_desk:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)

        async def waiting_claim(label: str) -> perennial.AnyDurableRunRef:
            """A claim that waits for its Evidence: no transaction of it needs the lock."""
            run = await start_claim(app, prog, url, label, SHORT_SLEEP_SECONDS)
            await wait_for_step_at_rest(app, run, perennial.StepKind.WAIT_FOR_FIRST, what=f'{label}: the wait for Evidence')
            return run

        async def ended_by_the_cancel(run: perennial.AnyDurableRunRef) -> inv.HistoryEvents:
            """Wait for the cancelled end of `run`; give its history."""
            await wait_end(app, run)
            await inv.check_workflow_not_completed(
                app, run, perennial.RunEndKind.CANCELLED, perennial.Cancelled, perennial.CancelCause.CANCELLED_BY_OPERATOR
            )
            return await inv.history(app, run)

        stop_them = perennial.RunningSteps.STOP_RUNNING_STEPS
        # 1. The signal gets the lock first.
        run = await waiting_claim('L1')
        async with run_lock_held(url, run) as lock:
            signalling = await lock.queue(app.signal(run, claims.Evidence(note='L1'), match_key='L1'), what='the signal')
            cancelling = await lock.queue(app.cancel(run, running_steps=stop_them, reason='L1'), what='the cancel')
        signalled, cancelled = await signalling, await cancelling
        assert isinstance(cancelled, perennial.Applied), cancelled
        # guarantee: R31p
        assert isinstance(signalled, perennial.Signaled), f'the signal held the lock first: {signalled}'
        events = await ended_by_the_cancel(run)
        accepted_at = position_of(events, perennial.SignalAcceptedEvent)
        cancel_at = cause_position(events, perennial.StateChangeCause.ENDING_BY_OPERATOR_CANCEL)
        # guarantee: R31p
        assert accepted_at < cancel_at, f'the history shows the cancel before the signal that held the lock first: {events}'

        # 2. The cancel gets the lock first.
        run = await waiting_claim('L2')
        async with run_lock_held(url, run) as lock:
            cancelling = await lock.queue(app.cancel(run, running_steps=stop_them, reason='L2'), what='the cancel')
            signalling = await lock.queue(app.signal(run, claims.Evidence(note='L2'), match_key='L2'), what='the signal')
        cancelled, refused = await cancelling, await signalling
        assert isinstance(cancelled, perennial.Applied), cancelled
        # guarantee: R31p
        assert isinstance(refused, perennial.NotSignaled) and isinstance(
            refused.reason, perennial.SignalRefusedWorkflowRunEnding
        ), f'the cancel held the lock first: {refused}'
        accepted = inv.events_of(await ended_by_the_cancel(run), perennial.SignalAcceptedEvent)
        # guarantee: R31p
        assert accepted == [], f'a refused signal stands in the history: {accepted}'
        await inv.check_no_stuck_run(app)
