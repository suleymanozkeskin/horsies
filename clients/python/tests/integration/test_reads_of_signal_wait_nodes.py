"""`app.step` of a signal wait node of a graph: it is read with the signal that it waits for. A signal wait can be the output
of a graph, and a later node can read the outcome of a signal wait, a sleep and a join."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Never, assert_type

import pytest

import horsies

import horsies.sets
from tests.flow_support import Num, ok_task, open_runtime, run_idle, start_graph
from tests.task_support import WEEK, shared_task


@horsies.signal('wait_read_payment', buffer_limit=4)
@dataclass(frozen=True)
class Payment(horsies.Signal):
    cents: int


@horsies.signal('wait_read_refund', buffer_limit=4)
@dataclass(frozen=True)
class Refund(horsies.Signal):
    cents: int


@horsies.graph(
    'wait_read_order',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(days=1),
    retention=WEEK,
    check_inputs=(Num(1),),
    signals=(Payment, Refund),
)
def _order(g: horsies.GraphBuilder, value: Num) -> horsies.GraphEnd[int]:
    payment = g.signal_wait('payment', Payment, until=timedelta(hours=1))
    refund = g.signal_wait('refund', Refund, until=timedelta(hours=1))
    closed = g.task('closed', ok_task, value, waits_for=horsies.AllOf(payment.ended(), refund.ended()))
    return g.end(output=closed, completes_when=horsies.AllOf(closed))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_signal_wait_node_gives_its_payload_or_its_time_out_to_a_read_with_its_signal(db_url: str) -> None:
    async with await open_runtime(horsies.Definitions(tasks=(ok_task,), workflows=(_order,)), db_url) as rt:
        run = await start_graph(rt, _order, Num(1))
        _ = await run_idle(rt)
        waiting = await rt.app.step(run, 'payment', Payment)
        sent = await rt.app.signal(run, Payment(cents=458))
        assert isinstance(sent, horsies.Signaled), sent
        _ = await run_idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(hours=2)), horsies.Ok)
        _ = await run_idle(rt)
        taken = await rt.app.step(run, 'payment', Payment)
        timed_out = await rt.app.step(run, 'refund', Refund)
        other = await rt.app.step(run, 'payment', Refund)
    assert isinstance(waiting, horsies.Found), waiting
    assert isinstance(waiting.value.outcome, horsies.SubjectNotEnded), waiting
    assert isinstance(taken, horsies.Found), taken
    state = assert_type(taken.value, horsies.StepState[Payment, Never, horsies.SignalWaitStepReadEnd])
    assert state.outcome == horsies.Completed(Payment(cents=458)), taken
    assert isinstance(timed_out, horsies.Found), timed_out
    assert isinstance(timed_out.value.outcome, horsies.NotCompleted), timed_out
    assert isinstance(timed_out.value.outcome.reason, horsies.BuiltInFailure), timed_out
    assert timed_out.value.outcome.reason.code is horsies.BuiltInCode.SIGNAL_WAIT_TIMED_OUT, timed_out
    assert isinstance(other, horsies.NotRead) and isinstance(other.reason, horsies.InvalidCall), other
    assert other.reason.code is horsies.InvalidCallCode.STEP_OF_ANOTHER_DEFINITION, other


@dataclass(frozen=True)
class Gates:
    payment: horsies.sets.NodeOutcome[Payment, Never]
    refund: horsies.sets.NodeOutcome[Refund, Never]
    pause: horsies.sets.NodeOutcome[None, Never]
    gate: horsies.sets.NodeOutcome[None, Never]


_SEEN: list[Gates] = []


@shared_task('wait_read_gates', retention=WEEK)
async def _read_gates(attempt: horsies.AsyncAttempt, gates: Gates) -> horsies.TaskResult[int]:
    _ = attempt
    _SEEN.append(gates)
    return horsies.Ok(1)


@horsies.graph(
    'wait_read_paid',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(days=1),
    retention=WEEK,
    check_inputs=(Num(1),),
    signals=(Payment, Refund),
)
def _paid(g: horsies.GraphBuilder, value: Num) -> horsies.GraphEnd[Payment]:
    _ = value
    payment = g.signal_wait('payment', Payment, until=timedelta(hours=1))
    refund = g.signal_wait('refund', Refund, until=timedelta(minutes=1))
    pause = g.sleep('pause', timedelta(seconds=5))
    gate = g.join('gate', horsies.AllOf(payment))
    read = g.task(
        'read',
        _read_gates,
        Gates(payment.outcome(), refund.outcome(), pause.outcome(), gate.outcome()),
        waits_for=horsies.AllOf(payment, refund.ended(), pause.ended(), gate.ended()),
    )
    return g.end(output=payment, completes_when=horsies.AllOf(payment, read))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_ends_with_a_signal_and_a_node_reads_the_outcome_of_each_kind_of_node(db_url: str) -> None:
    _SEEN.clear()
    async with await open_runtime(horsies.Definitions(tasks=(_read_gates,), workflows=(_paid,)), db_url) as rt:
        run = await start_graph(rt, _paid, Num(1))
        _ = await run_idle(rt)
        sent = await rt.app.signal(run, Payment(cents=458))
        assert isinstance(sent, horsies.Signaled), sent
        _ = await run_idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(minutes=2)), horsies.Ok)
        _ = await run_idle(rt)
        ended = await rt.app.wait(run, max_wait=timedelta(seconds=5))
    assert ended == horsies.Completed(Payment(cents=458))
    (seen,) = _SEEN
    assert seen.payment == horsies.Completed(Payment(cents=458))
    assert isinstance(seen.refund, horsies.NotCompleted), seen
    assert isinstance(seen.refund.reason, horsies.BuiltInFailure), seen
    assert seen.refund.reason.code is horsies.BuiltInCode.SIGNAL_WAIT_TIMED_OUT, seen
    assert seen.pause == horsies.Completed(None)
    assert seen.gate == horsies.Completed(None)
