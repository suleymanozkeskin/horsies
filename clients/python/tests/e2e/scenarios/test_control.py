# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Control scenarios of the catalog (CTL-...), on live workers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until, when_range_open
from tests.e2e.scenarios.programs import pipeline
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
    app: horsies.AsyncHorsies, prog: pipeline.Program, url: str, label: str, *, deadline: timedelta | None = None
) -> Tree:
    """Start one run and wait until every gated body of its tree stands at its gate; give the tree."""
    started = await when_range_open(lambda: app.start(prog.pipeline, Label(label=label), deadline=deadline))
    assert isinstance(started, horsies.Started), started
    root = started.run

    async def bodies_standing() -> bool | None:
        standing = {s.body for s in ledger.body_starts(url) if s.key == label}
        return True if set(pipeline.STAGES) <= standing else None

    await wait_until(bodies_standing, bound=STEP_BOUND, what=f'{label}: the four gated bodies standing at their gates')

    async def run_of(parent: Any, node: str | int, definition: Any) -> Any:
        async def read() -> Any | None:
            return await inv.step_run_id(app, parent, node, definition)

        return definition.ref(await wait_until(read, bound=STEP_BOUND, what=f'{label}: the run of node {node}'))

    transform = await run_of(root, 'transform', prog.transform)
    normalize = await run_of(transform, 'normalize', prog.normalize)
    load = await run_of(root, 'load', prog.load)
    return Tree(label=label, root=root, transform=transform, normalize=normalize, load=load)


def open_stage_gates(url: str, label: str) -> None:
    for stage in pipeline.STAGES:
        ledger.open_gate(url, gate_name(stage, label))


async def wait_state(app: horsies.AsyncHorsies, run: Any, wanted: object, what: str) -> None:
    async def read() -> bool | None:
        state = await app.state(run)
        assert isinstance(state, horsies.Found), state
        return True if state.value.state == wanted else None

    await wait_until(read, bound=STEP_BOUND, what=what)


async def wait_end(app: horsies.AsyncHorsies, run: Any) -> object:
    return await app.wait(run, max_wait=STEP_BOUND)


async def check_children_cancelled(app: horsies.AsyncHorsies, tree: Tree) -> None:
    for child in (tree.transform, tree.normalize, tree.load):
        await inv.check_workflow_not_completed(
            app, child, horsies.RunEndKind.CANCELLED, horsies.Cancelled, horsies.CancelCause.CANCELLED_BY_PARENT
        )


async def check_publish_never_ran(app: horsies.AsyncHorsies, tree: Tree) -> None:
    """The unstarted node `publish` of an ended run reads SKIPPED and made no run."""
    skipped = [s for s in await inv.steps(app, tree.root) if getattr(s, 'node', None) == 'publish']
    assert len(skipped) == 1 and isinstance(skipped[0], horsies.StepSkipped), f'{tree.label}: publish node {skipped}'


async def check_lineage(app: horsies.AsyncHorsies, prog: pipeline.Program, tree: Tree) -> None:
    """lineage: each child run names the step of its parent that made it."""
    for parent, child, node, definition in (
        (tree.root, tree.transform, 'transform', prog.transform),
        (tree.root, tree.load, 'load', prog.load),
        (tree.transform, tree.normalize, 'normalize', prog.normalize),
    ):
        step = await app.step(parent, node, definition)
        assert isinstance(step, horsies.Found), step
        await inv.check_origin(app, child, horsies.SentByRun(run=parent.id, step=step.value.facts.number))


async def check_steps_match_effects(app: horsies.AsyncHorsies, prog: pipeline.Program, url: str, tree: Tree) -> None:
    label = tree.label
    for run, step, definition, effect in (
        (tree.root, 'extract', prog.extract, 'extract'),
        (tree.transform, 'clean', prog.clean, 'clean'),
        (tree.normalize, 'normalize_task', prog.normalize_task, 'normalize'),
        (tree.load, 1, prog.load_step, 'load'),
    ):
        await inv.check_completed_iff_effect(app, url, run, step, definition, effect=effect, key=label)


async def stopped_run(
    app: horsies.AsyncHorsies, prog: pipeline.Program, url: str, label: str, command: str, *,
    deadline: timedelta | None = None,
) -> Tree:
    """P2, P4, P5: end a run with `command` (`cancel_stop`, `fail`, or `deadline`); its bodies are stopped, so their
    gates open only after the end (a body that still ran would apply its effect then)."""
    tree = await start_pipeline(app, prog, url, label, deadline=deadline)
    match command:
        case 'cancel_stop':
            applied = await app.cancel(tree.root, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='stop')
            assert isinstance(applied, horsies.Applied), f'{label}: cancel {applied}'
        case 'fail':
            applied = await app.fail(tree.root, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='fail')
            assert isinstance(applied, horsies.Applied), f'{label}: fail {applied}'
        case 'deadline':
            pass
        case _:
            raise AssertionError(command)
    await wait_end(app, tree.root)
    open_stage_gates(url, label)
    return tree


async def let_finish_run(app: horsies.AsyncHorsies, prog: pipeline.Program, url: str, label: str) -> Tree:
    """P3: cancel with LET_RUNNING_STEPS_FINISH; the run stays ENDING until its running steps finish."""
    tree = await start_pipeline(app, prog, url, label)
    applied = await app.cancel(tree.root, running_steps=horsies.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='let finish')
    assert isinstance(applied, horsies.Applied), f'{label}: cancel {applied}'
    await wait_state(
        app, tree.root, horsies.WorkflowRunOpen(code=horsies.WorkflowRunStateCode.ENDING), f'{label}: ENDING while steps run'
    )
    open_stage_gates(url, label)
    await wait_end(app, tree.root)
    return tree


async def paused_run(app: horsies.AsyncHorsies, prog: pipeline.Program, url: str, label: str) -> Tree:
    """P1: resume of an active run, pause, pause again, finish the running steps while paused, resume."""
    tree = await start_pipeline(app, prog, url, label)
    already = await app.resume(tree.root, reason='resume of an active run')
    assert isinstance(already, horsies.AlreadyInTargetState), f'{label}: resume of an active run: {already}'
    paused = await app.pause(tree.root, reason='pause')
    assert isinstance(paused, horsies.Applied), f'{label}: pause {paused}'
    await wait_state(app, tree.root, horsies.WorkflowRunPaused(pause_reason=horsies.PauseReason.OPERATOR), f'{label}: paused')
    again = await app.pause(tree.root, reason='pause again')
    assert isinstance(again, horsies.AlreadyInTargetState), f'{label}: second pause {again}'
    for child in (tree.transform, tree.load):
        await wait_state(
            app, child, horsies.WorkflowRunPaused(pause_reason=horsies.PauseReason.PARENT), f'{label}: child paused by parent'
        )
    open_stage_gates(url, label)

    async def extract_ended() -> bool | None:
        found = await app.step(tree.root, 'extract', pipeline.program(prog.mode).extract)
        assert isinstance(found, horsies.Found), found
        return True if isinstance(found.value.facts, horsies.StepEnded) else None

    await wait_until(extract_ended, bound=STEP_BOUND, what=f'{label}: the running step finished while paused')
    state = await app.state(tree.root)
    assert isinstance(state, horsies.Found) and state.value.state == horsies.WorkflowRunPaused(
        pause_reason=horsies.PauseReason.OPERATOR
    ), state
    publish = [s for s in await inv.steps(app, tree.root) if getattr(s, 'node', None) == 'publish']
    assert len(publish) == 1 and not isinstance(publish[0], horsies.StepEnded), f'{label}: publish while paused: {publish}'
    assert not any(s.body == 'publish' for s in ledger.body_starts(url)), f'{label}: publish started while paused'
    resumed = await app.resume(tree.root, reason='resume')
    assert isinstance(resumed, horsies.Applied), f'{label}: resume {resumed}'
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
        p1 = await paused_run(app, prog, url, 'P1')
        end = await wait_end(app, p1.root)

        # outcome_everywhere: the five ends.
        assert end == horsies.Completed(pipeline.Published(label='P1')), end
        await inv.check_workflow_end(app, p1.root, horsies.RunEndKind.COMPLETED, end)
        for tree in (p1,):
            for child, value in ((tree.transform, 'clean'), (tree.load, 'load')):
                done = await app.wait(child, max_wait=timedelta(0))
                assert done == horsies.Completed(pipeline.Done(stage=value, label='P1')), (child, done)
        for tree in (p2, p3):
            await inv.check_workflow_not_completed(
                app, tree.root, horsies.RunEndKind.CANCELLED, horsies.Cancelled, horsies.CancelCause.CANCELLED_BY_OPERATOR
            )
        await inv.check_workflow_not_completed(
            app, p4.root, horsies.RunEndKind.FAILED, horsies.SystemFailure, horsies.WorkflowFailureCause.FAILED_BY_OPERATOR
        )
        await inv.check_workflow_not_completed(
            app, p5.root, horsies.RunEndKind.DEADLINE_PASSED, horsies.DeadlinePassed,
            horsies.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED,
        )
        for tree in (p2, p3, p4, p5):
            await check_children_cancelled(app, tree)
            await check_publish_never_ran(app, tree)

        # P1: the pause and the resume, once each, on the root and on every child (the history of each run).
        pause_cycle = [
            horsies.StateChangeCause.PAUSED_BY_OPERATOR, horsies.StateChangeCause.RESUMED_BY_OPERATOR,
        ]
        causes = await inv.state_causes(app, p1.root)
        assert [c for c in causes if c in pause_cycle] == pause_cycle, f'P1 root state changes: {causes}'
        for child in (p1.transform, p1.load):
            child_causes = await inv.state_causes(app, child)
            wanted = [horsies.StateChangeCause.PAUSED_BY_PARENT, horsies.StateChangeCause.RESUMED_BY_PARENT]
            kept = [c for c in child_causes if c in wanted or c in pause_cycle]
            assert kept == wanted, f'P1 child {child.id} state changes: {child_causes}'
        for tree in (p2, p3, p4, p5):
            causes = await inv.state_causes(app, tree.root)
            assert not any(c in pause_cycle for c in causes), f'{tree.label}: paused without a command: {causes}'

        # The publish node of P1 recorded no start before the resume.
        publish_step = await app.step(p1.root, 'publish', prog.publish)
        assert isinstance(publish_step, horsies.Found), publish_step
        number = publish_step.value.facts.number
        events = await inv.history(app, p1.root)
        resumed_at = next(i for i, (_, e) in enumerate(events) if isinstance(e, horsies.WorkflowRunStateChangedEvent)
                          and e.cause is horsies.StateChangeCause.RESUMED_BY_OPERATOR)
        for index, (_, event) in enumerate(events):
            if isinstance(event, horsies.StepRecordedEvent) and event.step == number and event.state is horsies.StepStateCode.STARTED:
                assert index > resumed_at, f'P1: publish started at event {index}, before the resume at {resumed_at}'

        # cancel_after_end: a cancel of the ended P1.
        late = await app.cancel(p1.root, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='after the end')
        assert isinstance(late, horsies.NotApplied) and isinstance(late.reason, horsies.RunAlreadyEnded), late

        # effects_once, bodies_bounded, history_matches_effects.
        inv.check_effects_once(url, {
            'extract': {'P1', 'P3'}, 'clean': {'P1', 'P3'}, 'normalize': {'P1', 'P3'}, 'load': {'P1', 'P3'},
            'publish': {'P1'},
        })
        starts: dict[tuple[str, str], int] = {(stage, label): 1 for stage in pipeline.STAGES for label in ('P1', 'P2', 'P3', 'P4', 'P5')}
        starts[('publish', 'P1')] = 1
        inv.check_body_starts(url, starts)
        for tree in (p1, p2, p3, p4, p5):
            await check_steps_match_effects(app, prog, url, tree)
            await check_lineage(app, prog, tree)
        await inv.check_no_stuck_run(app)
