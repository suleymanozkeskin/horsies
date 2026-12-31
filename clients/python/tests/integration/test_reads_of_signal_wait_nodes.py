"""`app.step` of a signal wait node of a graph: it is read with the signal that it waits for. A signal wait can be the output
of a graph, and a later node can read the outcome of a signal wait, a sleep and a join."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Never, assert_type

import pytest

import perennial

import perennial.sets
from tests.flow_support import Num, ok_task, open_runtime, run_idle, start_graph
from tests.task_support import WEEK, shared_task


@perennial.signal('wait_read_payment', buffer_limit=4)
@dataclass(frozen=True)
class Payment(perennial.Signal):
    cents: int


@perennial.signal('wait_read_refund', buffer_limit=4)
@dataclass(frozen=True)
class Refund(perennial.Signal):
    cents: int


@perennial.graph(
    'wait_read_order',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(days=1)),
    retention=WEEK,
    check_inputs=(Num(1),),
    signals=(Payment, Refund),
)
def _order(g: perennial.GraphBuilder, value: Num) -> perennial.GraphEnd[int]:
    payment = g.signal_wait('payment', Payment, until=timedelta(hours=1))
    refund = g.signal_wait('refund', Refund, until=timedelta(hours=1))
    closed = g.task('closed', ok_task, value, waits_for=perennial.AllOf(payment.ended(), refund.ended()))
    return g.end(output=closed, completes_when=perennial.AllOf(closed))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_signal_wait_node_gives_its_payload_or_its_time_out_to_a_read_with_its_signal(db_url: str) -> None:
    async with await open_runtime(perennial.Definitions(tasks=(ok_task,), workflows=(_order,)), db_url) as rt:
        run = await start_graph(rt, _order, Num(1))
        _ = await run_idle(rt)
        waiting = await rt.app.step(run, 'payment', Payment)
        sent = await rt.app.signal(run, Payment(cents=458))
        assert isinstance(sent, perennial.Signaled), sent
        _ = await run_idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(hours=2)), perennial.Ok)
        _ = await run_idle(rt)
        taken = await rt.app.step(run, 'payment', Payment)
        timed_out = await rt.app.step(run, 'refund', Refund)
        other = await rt.app.step(run, 'payment', Refund)
    assert isinstance(waiting, perennial.Found), waiting
    assert isinstance(waiting.value.outcome, perennial.SubjectNotEnded), waiting
    assert isinstance(taken, perennial.Found), taken
    state = assert_type(taken.value, perennial.StepState[Payment, Never, perennial.SignalWaitStepReadEnd])
    assert state.outcome == perennial.Completed(Payment(cents=458)), taken
    assert isinstance(timed_out, perennial.Found), timed_out
    assert isinstance(timed_out.value.outcome, perennial.NotCompleted), timed_out
    assert isinstance(timed_out.value.outcome.reason, perennial.BuiltInFailure), timed_out
    assert timed_out.value.outcome.reason.code is perennial.BuiltInCode.SIGNAL_WAIT_TIMED_OUT, timed_out
    assert isinstance(other, perennial.NotRead) and isinstance(other.reason, perennial.InvalidCall), other
    assert other.reason.code is perennial.InvalidCallCode.STEP_OF_ANOTHER_DEFINITION, other


@dataclass(frozen=True)
class Gates:
    payment: perennial.sets.NodeOutcome[Payment, Never]
    refund: perennial.sets.NodeOutcome[Refund, Never]
    pause: perennial.sets.NodeOutcome[None, Never]
    gate: perennial.sets.NodeOutcome[None, Never]


_SEEN: list[Gates] = []


@shared_task('wait_read_gates', retention=WEEK)
async def _read_gates(attempt: perennial.AsyncAttempt, gates: Gates) -> perennial.TaskResult[int]:
    _ = attempt
    _SEEN.append(gates)
    return perennial.Ok(1)


@perennial.graph(
    'wait_read_paid',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(days=1)),
    retention=WEEK,
    check_inputs=(Num(1),),
    signals=(Payment, Refund),
)
def _paid(g: perennial.GraphBuilder, value: Num) -> perennial.GraphEnd[Payment]:
    _ = value
    payment = g.signal_wait('payment', Payment, until=timedelta(hours=1))
    refund = g.signal_wait('refund', Refund, until=timedelta(minutes=1))
    pause = g.sleep('pause', timedelta(seconds=5))
    gate = g.join('gate', perennial.AllOf(payment))
    read = g.task(
        'read',
        _read_gates,
        Gates(payment.outcome(), refund.outcome(), pause.outcome(), gate.outcome()),
        waits_for=perennial.AllOf(payment, refund.ended(), pause.ended(), gate.ended()),
    )
    return g.end(output=payment, completes_when=perennial.AllOf(payment, read))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_ends_with_a_signal_and_a_node_reads_the_outcome_of_each_kind_of_node(db_url: str) -> None:
    _SEEN.clear()
    async with await open_runtime(perennial.Definitions(tasks=(_read_gates,), workflows=(_paid,)), db_url) as rt:
        run = await start_graph(rt, _paid, Num(1))
        _ = await run_idle(rt)
        sent = await rt.app.signal(run, Payment(cents=458))
        assert isinstance(sent, perennial.Signaled), sent
        _ = await run_idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(minutes=2)), perennial.Ok)
        _ = await run_idle(rt)
        ended = await rt.app.wait(run, max_wait=timedelta(seconds=5))
    assert ended == perennial.Completed(Payment(cents=458))
    (seen,) = _SEEN
    assert seen.payment == perennial.Completed(Payment(cents=458))
    assert isinstance(seen.refund, perennial.NotCompleted), seen
    assert isinstance(seen.refund.reason, perennial.BuiltInFailure), seen
    assert seen.refund.reason.code is perennial.BuiltInCode.SIGNAL_WAIT_TIMED_OUT, seen
    assert seen.pause == perennial.Completed(None)
    assert seen.gate == perennial.Completed(None)
