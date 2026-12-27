# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-04: quote negotiation. Replies to signals: across a worker kill, with no reply, for a signal that no
wait takes, a buffer that is full and a payload over the registered limit."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import perennial

import perennial.sets
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until
from tests.e2e.scenarios.helpers_a import RECOVERY_BOUND, check_fresh_app_reads, live_worker_id
from tests.e2e.scenarios.helpers_f import STEP_BOUND, child_ref, start_workflow, wait_body_started, wait_end
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.gated import Label
from tests.e2e.scenarios.programs.quotes import (
    STORED_VALUE_LIMIT_BYTES,
    Offer,
    Plan,
    Quote,
    SellerIn,
    Sold,
    program,
)

MODE_PARAMS: Final = [pytest.param(Mode.SHARED_ASYNC, id='shared_async'), pytest.param(Mode.ISOLATED, id='isolated')]
CRASH, TWO, UNASKED, FULL = 'k1', 'k22', 'k333', 'k4444'
CENTS_PER_LETTER: Final = 100  # the specification of the price: the same as the seller's, written here again


def offer_for(item: str) -> Offer:
    return Offer(item=item, cents=CENTS_PER_LETTER * len(item))


async def wait_starts(url: str, body: str, key: str, count: int, *, what: str) -> None:
    async def read() -> bool | None:
        return True if len([s for s in ledger.body_starts(url, body) if s.key == key]) >= count else None

    await wait_until(read, bound=RECOVERY_BOUND, what=what)


async def wait_reply[R](
    app: perennial.AsyncPerennial, sent: perennial.SignalAwaitingReply[R], *, bound: timedelta
) -> perennial.sets.ReplyWaitOutcome[R]:
    async def read() -> perennial.sets.ReplyWaitOutcome[R] | None:
        outcome = await app.wait_reply(sent, max_wait=timedelta(seconds=1))
        return None if isinstance(outcome, perennial.StillOpen) else outcome

    return await wait_until(read, bound=bound, what='a reply or the end of the reply')


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_sig_04_replies_across_a_crash_with_no_reply_for_a_signal_nobody_takes_and_refusals(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    locator = f'tests.e2e.scenarios.programs.quotes:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        url = scenario.url

        # 1. A seller whose price step is held when the worker is killed; the reply comes from the new worker.
        crash_seller = await start_workflow(app, prog.seller, SellerIn(item=CRASH, plan=Plan.NORMAL))
        crash_signal = await app.signal(crash_seller, Quote(item=CRASH))
        # guarantee: R14p
        assert isinstance(crash_signal, perennial.Signaled), crash_signal
        await wait_starts(url, 'price', CRASH, 1, what='the price step standing at its gate')
        first.kill_tree()
        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        await wait_starts(url, 'price', CRASH, 2, what='the retried price step standing at its gate')
        ledger.open_gate(url, f'price:{CRASH}')
        replied = await wait_reply(app, crash_signal.sent, bound=RECOVERY_BOUND)
        # guarantee: P8-5
        assert replied == perennial.Replied(offer_for(CRASH)), replied

        # 2. A seller that replies to its first Quote and takes a second one without a reply.
        ledger.open_gate(url, f'price:{TWO}')
        two = await start_workflow(app, prog.seller, SellerIn(item=TWO, plan=Plan.NORMAL))
        one = await app.signal(two, Quote(item=TWO))
        # guarantee: T03p
        assert isinstance(one, perennial.Signaled), one
        # guarantee: P8-6
        assert await wait_reply(app, one.sent, bound=STEP_BOUND) == perennial.Replied(offer_for(TWO))
        two_more = await app.signal(two, Quote(item=TWO))
        assert isinstance(two_more, perennial.Signaled), two_more
        no_reply = await wait_reply(app, two_more.sent, bound=STEP_BOUND)
        assert isinstance(no_reply, perennial.ReplyNotComing), no_reply
        assert no_reply.cause is perennial.ReplyNotComingCause.CONSUMED_WITH_NO_REPLY, no_reply

        # 3. A seller that ends before it waits: the Quote that it never takes.
        unasked = await start_workflow(app, prog.seller, SellerIn(item=UNASKED, plan=Plan.ENDS_UNASKED))
        await wait_body_started(url, 'hold', {UNASKED}, what='the hold step standing at its gate')
        pending = await app.signal(unasked, Quote(item=UNASKED))
        assert isinstance(pending, perennial.Signaled), pending
        ledger.open_gate(url, f'hold:{UNASKED}')
        never = await wait_reply(app, pending.sent, bound=STEP_BOUND)
        assert isinstance(never, perennial.ReplyNotComing), never
        assert never.cause is perennial.ReplyNotComingCause.SIGNAL_NOT_CONSUMED, never

        # 4. A seller that does not wait yet: the buffer of two is full at the third Quote; an oversized payload is
        # refused before any write.
        full = await start_workflow(app, prog.seller, SellerIn(item=FULL, plan=Plan.HELD))
        await wait_body_started(url, 'hold', {FULL}, what='the held seller standing at its gate')
        for _ in range(2):
            accepted = await app.signal(full, Quote(item=FULL))
            assert isinstance(accepted, perennial.Signaled), accepted
        refused = await app.signal(full, Quote(item=FULL), dedup_key='q3')
        assert isinstance(refused, perennial.NotSignaled) and isinstance(refused.reason, perennial.SignalBufferFull), refused
        refused_again = await app.signal(full, Quote(item=FULL), dedup_key='q3')
        # guarantee: R14p
        assert isinstance(refused_again, perennial.NotSignaled) and isinstance(
            refused_again.reason, perennial.SignalBufferFull
        ), f'a refused signal left its dedup key: {refused_again}'
        oversized = await app.signal(full, Quote(item='x' * (2 * STORED_VALUE_LIMIT_BYTES)), dedup_key='big')
        assert isinstance(oversized, perennial.NotSignaled), oversized
        assert isinstance(oversized.reason, perennial.DeployError), oversized
        assert oversized.reason.code is perennial.DeployCode.VALUE_OVER_REGISTERED_LIMIT, oversized
        events = await inv.history(app, full)
        # guarantee: R14p
        assert len(inv.events_of(events, perennial.SignalAcceptedEvent)) == 2, 'a refused signal was written'
        cancelled = await app.cancel(full, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='done')
        assert isinstance(cancelled, perennial.Applied), cancelled
        full_end = await wait_end(app, full)
        assert isinstance(full_end, perennial.NotCompleted), full_end
        assert isinstance(full_end.reason, perennial.Cancelled), full_end
        assert full_end.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR, full_end
        ledger.open_gate(url, f'hold:{FULL}')
        await inv.check_workflow_end(app, full, perennial.RunEndKind.CANCELLED, full_end)

        # The crash seller takes a second Quote and ends with no reply to it; every seller that ran to its end completed.
        second_quote = await app.signal(crash_seller, Quote(item=CRASH))
        assert isinstance(second_quote, perennial.Signaled), second_quote
        assert isinstance(await wait_reply(app, second_quote.sent, bound=STEP_BOUND), perennial.ReplyNotComing)
        completed_ends: list[tuple[Any, object]] = [(full, full_end)]
        for run, item in ((crash_seller, CRASH), (two, TWO), (unasked, UNASKED)):
            end = await wait_end(app, run)
            assert end == perennial.Completed(Sold(item=item)), end
            completed_ends.append((run, end))
            state = await app.state(run)
            assert isinstance(state, perennial.Found) and state.value.state == perennial.RunEnded(end=perennial.RunEndKind.COMPLETED)
            await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
            await inv.check_origin(app, run, perennial.SentByCaller())
        await inv.check_workflow_not_completed(
            app, full, perennial.RunEndKind.CANCELLED, perennial.Cancelled, perennial.CancelCause.CANCELLED_BY_OPERATOR
        )
        await check_fresh_app_reads(prog.definitions, url, completed_ends)

        # signals_once for every seller; the unconsumed Quotes of full and unasked stay in their buffers at the end.
        consumed = inv.SignalResolution.CONSUMED
        left = inv.SignalResolution.NOT_CONSUMED_AT_END
        await inv.check_signals_once(
            app, crash_seller,
            [(crash_signal.sent.delivery, consumed), (second_quote.sent.delivery, consumed)],
        )
        await inv.check_signals_once(
            app, two, [(one.sent.delivery, consumed), (two_more.sent.delivery, consumed)]
        )
        await inv.check_signals_once(
            app, unasked, [(perennial.SignalDelivery.BUFFERED, left)]
        )
        await inv.check_signals_once(
            app, full, [(perennial.SignalDelivery.BUFFERED, left), (perennial.SignalDelivery.BUFFERED, left)]
        )

        # The held and priced task runs each have one ended attempt: the held and used ones completed; full's hold
        # attempt was cancelled with its run.
        for run, step, definition in ((two, 2, prog.price), (unasked, 1, prog.hold)):
            task_run = await child_ref(app, run, step, definition)
            task_attempts = await inv.attempts(app, task_run)
            assert len(task_attempts) == 1 and isinstance(task_attempts[0].end, perennial.AttemptCompleted), (run, task_attempts)
        full_hold = await child_ref(app, full, 1, prog.hold)
        full_hold_attempts = await inv.attempts(app, full_hold)
        assert len(full_hold_attempts) == 1 and isinstance(full_hold_attempts[0], perennial.AttemptEnded), full_hold_attempts
        assert not isinstance(full_hold_attempts[0].end, perennial.AttemptCompleted), full_hold_attempts[0]

        # crash_traceable: the price attempt that the kill ended was lost with the killed worker and retried once.
        price_run = await child_ref(app, crash_seller, 2, prog.price)
        assert inv.check_lost_then_retried(await inv.attempts(app, price_run), worker=killed_worker, subject='price') == 1
        inv.check_tokens_grow(url, 'price')
        await inv.check_lost_wake_ups(app, crash_seller, killed_worker, require_loss=False)
        inv.check_effects_once(url, {'price': {CRASH, TWO}, 'hold': {UNASKED}})
        inv.check_body_starts(url, {
            ('price', CRASH): 2, ('price', TWO): 1, ('hold', UNASKED): 1, ('hold', FULL): 1,
        })
        await inv.check_no_stuck_run(app)



@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sig_04_bug_a_buyer_signals_its_seller_and_waits_for_the_reply_through_recorded_calls(
    scenario: Scenario,
) -> None:
    mode = Mode.SHARED_ASYNC
    prog = program(mode)
    scenario.workers.start('tests.e2e.scenarios.programs.quotes:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        ledger.open_gate(scenario.url, 'price:b1')
        buyer = await start_workflow(app, prog.buyer, Label(label='b1'))
        end = await wait_end(app, buyer)
        assert end == perennial.Completed(offer_for('b1')), end


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sig_04_a_durable_body_starts_a_seller_with_a_signal_and_waits_for_the_reply(scenario: Scenario) -> None:
    mode = Mode.SHARED_ASYNC
    prog = program(mode)
    scenario.workers.start('tests.e2e.scenarios.programs.quotes:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        ledger.open_gate(scenario.url, 'price:or1')
        buyer = await start_workflow(app, prog.buyer_or_start, Label(label='or1'))
        end = await wait_end(app, buyer)
        assert end == perennial.Completed(offer_for('or1')), end


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sig_04_the_history_of_a_run_that_ends_with_an_untaken_reply_signal_is_readable(
    scenario: Scenario,
) -> None:
    mode = Mode.SHARED_ASYNC
    prog = program(mode)
    scenario.workers.start('tests.e2e.scenarios.programs.quotes:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        run = await start_workflow(app, prog.seller, SellerIn(item=UNASKED, plan=Plan.ENDS_UNASKED))
        await wait_body_started(url, 'hold', {UNASKED}, what='the hold step standing at its gate')
        sent = await app.signal(run, Quote(item=UNASKED))
        assert isinstance(sent, perennial.Signaled), sent
        ledger.open_gate(url, f'hold:{UNASKED}')
        await wait_end(app, run)
        events = await inv.history(app, run)
        assert len(inv.events_of(events, perennial.SignalNotConsumedAtEndEvent)) == 1
