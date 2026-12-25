# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""A graph whose build fails at run time is held and not failed: the run is quarantined with the reason of the build,
the node is not ended, and the run goes on after the cause is fixed and an operator unblocks it. Three causes: a
builder that raises, a stored input that does not decode into the input type, and a node id that cannot be encoded.
The stored input of a durable function follows the same rule: it is an unreadable record, not an error of the code."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import timedelta

import pytest

import horsies
from tests.flow_support import Num, end_of, node_of, open_runtime, run_idle, run_state_of, start_graph
from tests.task_support import WEEK, shared_graph, shared_task


@dataclass(frozen=True)
class Plan:
    n: int


@dataclass(frozen=True)
class Guarded:
    """An input that the stored text can hold, and that the type refuses for the value 4 and the value 3 while
    `Fixes.input_accepted` is false (it refuses at decode; the build of a graph passes a placeholder, which it accepts)."""

    n: int

    def __post_init__(self) -> None:
        if not Fixes.input_accepted and self.n in (3, 4):
            raise ValueError('the input type refuses this input until the deploy that fixes it')


class Fixes:
    """What a deploy changes between the quarantine and the unblock."""

    builder_raises = True
    input_accepted = True
    node_id = 'bad\ud800id'
    flow_bodies_run = 0
    """How often the body of the durable function ran: 0 while its stored input does not decode."""


@shared_task('pgap_gb_const', retention=WEEK)
async def _const(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n)


@shared_graph('pgap_gb_raising', check_input=Plan(n=1), retention=WEEK)
def _raising(g: horsies.GraphBuilder, data: Plan) -> horsies.GraphEnd[int]:
    if Fixes.builder_raises and data.n == 2:
        raise RuntimeError('the builder cannot build for this input')
    only = g.task('only', _const, Num(n=data.n))
    return g.end(output=only, completes_when=horsies.AllOf(only))


@shared_graph('pgap_gb_guarded', check_input=Guarded(n=1), retention=WEEK)
def _guarded(g: horsies.GraphBuilder, data: Guarded) -> horsies.GraphEnd[int]:
    only = g.task('only', _const, Num(n=data.n))
    return g.end(output=only, completes_when=horsies.AllOf(only))


@shared_graph('pgap_gb_node_id', check_input=Plan(n=1), retention=WEEK)
def _node_id(g: horsies.GraphBuilder, data: Plan) -> horsies.GraphEnd[int]:
    only = g.task(Fixes.node_id if data.n == 2 else 'only', _const, Num(n=data.n))
    return g.end(output=only, completes_when=horsies.AllOf(only))


@shared_graph('pgap_gb_child', check_input=Guarded(n=1), retention=WEEK)
def _child(g: horsies.GraphBuilder, data: Guarded) -> horsies.GraphEnd[int]:
    only = g.task('only', _const, Num(n=data.n))
    return g.end(output=only, completes_when=horsies.AllOf(only))


@shared_graph('pgap_gb_parent', check_input=Plan(n=1), retention=WEEK)
def _parent(g: horsies.GraphBuilder, data: Plan) -> horsies.GraphEnd[int]:
    first = g.task('first', _const, Num(n=data.n))
    inner = g.child('inner', _child, Guarded(n=first.value()), waits_for=horsies.AllOf(first))
    return g.end(output=inner, completes_when=horsies.AllOf(inner))


@horsies.durable_function(
    'pgap_gb_flow', version=1, execution=horsies.Execution.SHARED, deadline=None, retention=WEEK,
)
async def _flow(ctx: horsies.AsyncWorkflowContext, data: Guarded) -> horsies.WorkflowResult[int]:
    _ = ctx
    Fixes.flow_bodies_run += 1
    return horsies.Ok(data.n)


DEFINITIONS = horsies.Definitions(
    tasks=(_const,), workflows=(_raising, _guarded, _node_id, _child, _parent, _flow)
)


async def _quarantine_of(runtime: horsies.TestRuntime, run: horsies.AnyWorkflowRunRef) -> horsies.Quarantine:
    state = await run_state_of(runtime, run)
    assert isinstance(state, horsies.WorkflowRunQuarantined), state
    return state.quarantine


async def _unblock(runtime: horsies.TestRuntime, run: horsies.AnyWorkflowRunRef) -> None:
    quarantine = await _quarantine_of(runtime, run)
    unblocked = await runtime.app.unblock(run, quarantine=quarantine.id, reason='the cause is fixed')
    assert isinstance(unblocked, horsies.Applied), unblocked
    await run_idle(runtime)


@pytest.fixture(autouse=True)
def _causes_are_present() -> Iterator[None]:
    Fixes.builder_raises, Fixes.input_accepted, Fixes.node_id = True, True, 'bad\ud800id'
    Fixes.flow_bodies_run = 0
    yield
    Fixes.builder_raises, Fixes.input_accepted, Fixes.node_id = True, True, 'bad\ud800id'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_whose_builder_raises_is_quarantined_with_the_build_reason_and_goes_on_after_the_unblock(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _raising, Plan(n=2))
        await run_idle(runtime)
        quarantine = await _quarantine_of(runtime, run)
        Fixes.builder_raises = False
        await _unblock(runtime, run)
        ended = await end_of(runtime, run)
    assert quarantine.reason is horsies.QuarantineReason.WORKFLOW_CODE_RAISED, quarantine
    assert 'the builder cannot build for this input' in quarantine.detail, quarantine
    assert ended == horsies.Completed(2)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_stored_input_that_does_not_decode_into_the_input_type_quarantines_the_graph_and_it_goes_on_after_the_unblock(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _guarded, Guarded(n=3))
        Fixes.input_accepted = False
        await run_idle(runtime)
        quarantine = await _quarantine_of(runtime, run)
        Fixes.input_accepted = True
        await _unblock(runtime, run)
        ended = await end_of(runtime, run)
    assert quarantine.reason is horsies.QuarantineReason.RECORD_UNREADABLE, quarantine
    assert 'the stored input does not decode into its declared type Guarded' in quarantine.detail, quarantine
    assert 'the input type refuses this input' in quarantine.detail, quarantine
    assert ended == horsies.Completed(3)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_stored_input_that_does_not_decode_quarantines_the_durable_run_before_its_body_and_it_goes_on_after_the_unblock(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        started = await runtime.app.start(_flow, Guarded(n=3))
        assert isinstance(started, horsies.Started), started
        Fixes.input_accepted = False
        await run_idle(runtime)
        quarantine = await _quarantine_of(runtime, started.run)
        bodies_before_the_fix = Fixes.flow_bodies_run
        Fixes.input_accepted = True
        await _unblock(runtime, started.run)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert quarantine.reason is horsies.QuarantineReason.RECORD_UNREADABLE, quarantine
    assert 'the stored input does not decode into its declared type Guarded' in quarantine.detail, quarantine
    assert 'the input type refuses this input' in quarantine.detail, quarantine
    assert bodies_before_the_fix == 0, 'the body ran on an input that does not decode'
    assert ended == horsies.Completed(3)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_node_id_that_cannot_be_encoded_quarantines_the_graph_and_the_worker_goes_on(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        held = await start_graph(runtime, _node_id, Plan(n=2))
        later = await start_graph(runtime, _node_id, Plan(n=5))
        await run_idle(runtime)
        quarantine = await _quarantine_of(runtime, held)
        Fixes.node_id = 'good'
        await _unblock(runtime, held)
        held_end = await end_of(runtime, held)
        later_end = await end_of(runtime, later)
    assert quarantine.reason is horsies.QuarantineReason.WORKFLOW_CODE_RAISED, quarantine
    assert 'surrogates not allowed' in quarantine.detail, quarantine
    assert held_end == horsies.Completed(2)
    assert later_end == horsies.Completed(5)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_value_of_an_earlier_node_that_the_child_input_does_not_accept_quarantines_the_child_and_the_parent_waits_until_the_unblock(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _parent, Plan(n=4))
        Fixes.input_accepted = False
        await run_idle(runtime)
        parent_state = await run_state_of(runtime, run)
        step = await node_of(runtime, run, 'inner', _child)
        assert isinstance(step.facts, horsies.StepOpen), step.facts
        assert isinstance(step.facts.run, horsies.StepHasRun), step.facts
        assert isinstance(step.facts.run.run_id, horsies.WorkflowRunId), step.facts
        found = await runtime.app.workflow_run(step.facts.run.run_id)
        assert isinstance(found, horsies.Found), found
        child_run = found.value
        child_quarantine = await _quarantine_of(runtime, child_run)
        Fixes.input_accepted = True
        await _unblock(runtime, child_run)
        ended = await end_of(runtime, run)
    assert isinstance(parent_state, horsies.WorkflowRunOpen), parent_state
    assert child_quarantine.reason is horsies.QuarantineReason.RECORD_UNREADABLE, child_quarantine
    assert 'the input type refuses this input' in child_quarantine.detail, child_quarantine
    assert ended == horsies.Completed(4)
