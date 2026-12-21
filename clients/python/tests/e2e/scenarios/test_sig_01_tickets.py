# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-01 (signals): customer replies to support tickets, delivered, buffered, matched by ticket,
deduplicated, sent while no worker lives, and left unconsumed at the end."""

from __future__ import annotations

from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    check_attempts_match_ledger,
    check_fresh_app_reads,
    live_worker_id,
    wait_for_end,
)
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.tickets import (
    REPLIES_PER_TICKET,
    CustomerReply,
    TicketIn,
    Transcript,
    last_gate,
    open_gate,
    program,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]
T1: Final = 'T1'
T2: Final = 'T2'
WAIT_STEP_FIRST: Final = 2
"""The number of the first wait step of a ticket: step 1 opens the ticket, then each reply is a wait step and a log
step (a wait is step 2, 4, 6, 8)."""

# The specification of SIG-01, written out from the scenario.
TEXTS: Final = {T1: ('t1-a', 't1-b', 't1-c', 't1-d'), T2: ('t2-a', 't2-b', 't2-c', 't2-d')}

EXPECTED_EFFECTS: Final = {'log_reply': {f'{t}:{n}' for t in (T1, T2) for n in range(1, REPLIES_PER_TICKET + 1)}}
EXPECTED_BODY_STARTS: Final = {
    **{('open', t): 1 for t in (T1, T2)},
    **{('log', f'{t}:{n}'): 1 for t in (T1, T2) for n in range(1, REPLIES_PER_TICKET + 1)},
}


def wait_step_number(consumed: int) -> int:
    """The number of the wait step that a ticket is in after it took `consumed` replies."""
    return WAIT_STEP_FIRST + 2 * consumed


async def parked_in_wait(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, consumed: int) -> bool:
    """The run took `consumed` replies, opened its next wait, and its wake-up then ended SUSPENDED: it holds no seat."""
    number = wait_step_number(consumed)
    events = [event for _, event in await inv.history(app, run)]
    opened = [
        i for i, event in enumerate(events)
        if isinstance(event, horsies.StepRecordedEvent) and event.step == number and event.kind is horsies.StepKind.WAIT_FOR_FIRST
    ]
    if not opened:
        return False
    return any(
        isinstance(event, horsies.WakeUpEndedEvent) and event.ended_how is horsies.WakeUpEndCode.SUSPENDED
        for event in events[opened[0] :]
    )


async def wait_parked(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, consumed: int, *, what: str) -> None:
    async def read() -> bool | None:
        return True if await parked_in_wait(app, run, consumed) else None

    await wait_until(read, bound=RECOVERY_BOUND, what=what)


async def send_reply(
    app: horsies.AsyncHorsies, run: horsies.AnyDurableRunRef, text: str, *, match_key: str, delivery: horsies.SignalDelivery,
    dedup_key: str | None = None,
) -> None:
    sent = await app.signal(run, CustomerReply(text=text), match_key=match_key, dedup_key=dedup_key)
    # guarantee: R14p
    assert isinstance(sent, horsies.Signaled), f'reply {text}: {sent}'
    # guarantee: R15p
    assert sent.sent.delivery is delivery, f'reply {text}: delivery {sent.sent.delivery}, expected {delivery}'


async def wait_for_body(url: str, body: str, key: str, *, what: str) -> None:
    async def read() -> bool | None:
        return True if any(s.key == key for s in ledger.body_starts(url, body)) else None

    await wait_until(read, bound=RECOVERY_BOUND, what=what)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_sig_01_tickets_take_buffered_matched_deduplicated_and_offline_replies_in_order(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    locator = f'tests.e2e.scenarios.programs.tickets:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    delivered, buffered = horsies.SignalDelivery.DELIVERED, horsies.SignalDelivery.BUFFERED
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for ticket_id in (T1, T2):
            started = await when_range_open(lambda t=ticket_id: app.start(prog.ticket, TicketIn(ticket_id=t)))
            # guarantee: D24p
            assert isinstance(started, horsies.Started), started
            runs[ticket_id] = started.run
        for ticket_id in (T1, T2):
            await wait_for_body(scenario.url, 'open', ticket_id, what=f'the ticket {ticket_id} standing at its open gate')

        # Replies before the first wait opens are buffered: two for T1 in order, and one that carries the match key of
        # T2 (it stays in the buffer of T1: no wait of T1 asks for that key).
        await send_reply(app, runs[T1], TEXTS[T1][0], match_key=T1, delivery=buffered)
        await send_reply(app, runs[T1], TEXTS[T1][1], match_key=T1, delivery=buffered)
        await send_reply(app, runs[T1], 'for-t2', match_key=T2, delivery=buffered)
        for ticket_id in (T1, T2):
            ledger.open_gate(scenario.url, open_gate(ticket_id))

        # T1 takes its two buffered replies and waits for the third; T2 waits for its first.
        await wait_parked(app, runs[T1], 2, what='T1 waiting for its third reply')
        await wait_parked(app, runs[T2], 0, what='T2 waiting for its first reply')
        await send_reply(app, runs[T2], TEXTS[T2][0], match_key=T2, delivery=delivered)
        await send_reply(app, runs[T1], TEXTS[T1][2], match_key=T1, delivery=delivered, dedup_key='dup-c')
        await send_reply(app, runs[T1], TEXTS[T1][2], match_key=T1, delivery=horsies.SignalDelivery.DUPLICATE, dedup_key='dup-c')

        # Both tickets wait with no seat (T1 for its fourth reply, T2 for its second): kill the worker tree, and send
        # one reply to each ticket while no worker lives.
        await wait_parked(app, runs[T1], 3, what='T1 waiting for its fourth reply')
        await wait_parked(app, runs[T2], 1, what='T2 waiting for its second reply')
        killed_children = {p.pid for p in first.descendants()}
        first.kill_tree()
        # guarantee: D25p
        assert not first.alive(), 'the killed worker process is still alive'
        # guarantee: D26p
        assert first.leaked_children() == [], f'children of the killed worker still run: {sorted(killed_children)}'
        await send_reply(app, runs[T1], TEXTS[T1][3], match_key=T1, delivery=delivered)
        await send_reply(app, runs[T2], TEXTS[T2][1], match_key=T2, delivery=delivered)
        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)

        # After the recovery T2 takes the reply that waited, then its third and fourth; its fourth log stands at a
        # gate, so two more replies are accepted into the buffer of a ticket that has not ended.
        await wait_parked(app, runs[T2], 2, what='T2 waiting for its third reply after the recovery')
        await send_reply(app, runs[T2], TEXTS[T2][2], match_key=T2, delivery=delivered)
        await wait_parked(app, runs[T2], 3, what='T2 waiting for its fourth reply')
        await send_reply(app, runs[T2], TEXTS[T2][3], match_key=T2, delivery=delivered)
        await wait_for_body(scenario.url, 'log', f'{T2}:{REPLIES_PER_TICKET}', what='the fourth log of T2 at its gate')
        await send_reply(app, runs[T2], 'extra-1', match_key=T2, delivery=buffered)
        await send_reply(app, runs[T2], 'extra-2', match_key=T2, delivery=buffered)
        for ticket_id in (T1, T2):
            ledger.open_gate(scenario.url, last_gate(ticket_id))

        ends = {t: await wait_for_end(app, run, bound=RECOVERY_BOUND) for t, run in runs.items()}
        for ticket_id in (T1, T2):
            expected = horsies.Completed(Transcript(ticket_id=ticket_id, texts=TEXTS[ticket_id]))
            # guarantee: D01p
            assert ends[ticket_id] == expected, f'{ticket_id}: {ends[ticket_id]}'
            await inv.check_workflow_end(app, runs[ticket_id], horsies.RunEndKind.COMPLETED, ends[ticket_id])
        await check_fresh_app_reads(prog.definitions, scenario.url, [(runs[t], ends[t]) for t in runs])

        # signals_once: the accepted signals of each ticket in order; the duplicate wrote no event; the reply with the
        # key of the other ticket and the two extra replies end unconsumed.
        consumed = inv.SignalResolution.CONSUMED
        left = inv.SignalResolution.NOT_CONSUMED_AT_END
        await inv.check_signals_once(
            app, runs[T1],
            [(buffered, consumed), (buffered, consumed), (buffered, left), (delivered, consumed), (delivered, consumed)],
        )
        await inv.check_signals_once(
            app, runs[T2],
            [
                (delivered, consumed), (delivered, consumed), (delivered, consumed), (delivered, consumed),
                (buffered, left), (buffered, left),
            ],
        )
        for ticket_id, left in ((T1, 1), (T2, 2)):
            events = await inv.history(app, runs[ticket_id])
            consumed_events = inv.events_of(events, horsies.SignalConsumedEvent)
            left_events = inv.events_of(events, horsies.SignalNotConsumedAtEndEvent)
            assert len(consumed_events) == REPLIES_PER_TICKET, ticket_id
            assert len(left_events) == left, ticket_id
            accepted_names = {e.signal for e in inv.events_of(events, horsies.SignalAcceptedEvent)}
            assert accepted_names == {'sig01_customer_reply'}, ticket_id
            assert {e.signal for e in consumed_events} == accepted_names, ticket_id
            assert {e.signal for e in left_events} == accepted_names, ticket_id

        # effects_once, bodies_bounded, history_matches_effects, no_overlap.
        inv.check_effects_once(scenario.url, EXPECTED_EFFECTS)
        inv.check_body_starts(scenario.url, EXPECTED_BODY_STARTS)
        task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for ticket_id, run in runs.items():
            for number, definition, body, key in (
                (1, prog.open_ticket, 'open', ticket_id),
                *((1 + 2 * n, prog.log_reply, 'log', f'{ticket_id}:{n}') for n in range(1, REPLIES_PER_TICKET + 1)),
            ):
                made = await inv.step_run_id(app, run, number, definition)
                assert made is not None, f'{ticket_id} step {number} ({body}) made no run'
                task_runs[(body, key)] = definition.ref(made)
        await check_attempts_match_ledger(
            app, scenario.url, {k: v for k, v in task_runs.items() if k[0] == 'log'}, {'log': 'log_reply'}
        )
        inv.check_tokens_grow(scenario.url, 'log')

        # crash_traceable: both tickets waited with no seat at the kill, so no wake-up and no attempt was lost.
        for run in runs.values():
            await inv.check_lost_wake_ups(app, run, killed_worker, require_loss=False)
            for event in inv.events_of(await inv.history(app, run), horsies.WakeUpEndedEvent):
                assert event.ended_how is not horsies.WakeUpEndCode.WORKER_LOST, f'a ticket held a seat at the kill: {event}'
        for (body, key), run in task_runs.items():
            attempts = await inv.attempts(app, run)
            expected_starts = EXPECTED_BODY_STARTS[(body, key)]
            assert len(attempts) == expected_starts, (body, key, attempts)
            for attempt in attempts:
                assert isinstance(attempt, horsies.AttemptEnded) and isinstance(attempt.end, horsies.AttemptCompleted), attempt
        await inv.check_origin(app, runs[T1], horsies.SentByCaller())
        await inv.check_origin(app, runs[T2], horsies.SentByCaller())
        await inv.check_no_stuck_run(app)
