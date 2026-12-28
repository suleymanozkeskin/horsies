# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-01 (signals): customer replies to support tickets, delivered, buffered, matched by ticket,
deduplicated, sent while no worker lives, and left unconsumed at the end."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Final

import pytest

import perennial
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
    CustomerNote,
    CustomerReply,
    KeyedCustomerNote,
    Notes,
    NotesIn,
    TicketIn,
    Transcript,
    last_gate,
    open_gate,
    program,
)
from tests.ss_support import unknown_workflow_run_ref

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


async def parked_in_wait(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, consumed: int) -> bool:
    """The run took `consumed` replies, opened its next wait, and its wake-up then ended RE_ARMED: it holds no seat."""
    number = wait_step_number(consumed)
    events = [event for _, event in await inv.history(app, run)]
    opened = [
        i for i, event in enumerate(events)
        if isinstance(event, perennial.StepRecordedEvent) and event.step == number and event.kind is perennial.StepKind.WAIT_FOR_FIRST
    ]
    if not opened:
        return False
    return any(
        isinstance(event, perennial.WakeUpEndedEvent) and event.ended_how is perennial.WakeUpEndCode.RE_ARMED
        for event in events[opened[0] :]
    )


async def wait_parked(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, consumed: int, *, what: str) -> None:
    async def read() -> bool | None:
        return True if await parked_in_wait(app, run, consumed) else None

    await wait_until(read, bound=RECOVERY_BOUND, what=what)


async def send_reply(
    app: perennial.AsyncPerennial, run: perennial.AnyDurableRunRef, text: str, *, match_key: str, delivery: perennial.SignalDelivery,
    dedup_key: str | None = None,
) -> None:
    sent = await app.signal(run, CustomerReply(text=text), match_key=match_key, dedup_key=dedup_key)
    # guarantee: R14p
    assert isinstance(sent, perennial.Signaled), f'reply {text}: {sent}'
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
    delivered, buffered = perennial.SignalDelivery.DELIVERED, perennial.SignalDelivery.BUFFERED
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for ticket_id in (T1, T2):
            started = await when_range_open(lambda t=ticket_id: app.start(prog.ticket, TicketIn(ticket_id=t)))
            # guarantee: D24p
            assert isinstance(started, perennial.Started), started
            runs[ticket_id] = started.run
        for ticket_id in (T1, T2):
            await wait_for_body(scenario.url, 'open', ticket_id, what=f'the ticket {ticket_id} standing at its open gate')

        # Signals before the first wait opens are buffered: for T1 two replies in order, each after a note of another
        # signal name (no wait asks for a note), and one reply that carries the match key of T2 (it stays in the buffer
        # of T1: no wait of T1 asks for that key).
        for note, reply in zip(('note-1', 'note-2'), TEXTS[T1][:2], strict=True):
            sent = await app.signal(runs[T1], KeyedCustomerNote(text=note), match_key=T1)
            assert isinstance(sent, perennial.Signaled) and sent.sent.delivery is buffered, sent
            await send_reply(app, runs[T1], reply, match_key=T1, delivery=buffered)
        await send_reply(app, runs[T1], 'for-t2', match_key=T2, delivery=buffered)
        for ticket_id in (T1, T2):
            ledger.open_gate(scenario.url, open_gate(ticket_id))

        # T1 takes its two buffered replies and waits for the third; T2 waits for its first.
        await wait_parked(app, runs[T1], 2, what='T1 waiting for its third reply')
        await wait_parked(app, runs[T2], 0, what='T2 waiting for its first reply')
        await send_reply(app, runs[T2], TEXTS[T2][0], match_key=T2, delivery=delivered)
        await send_reply(app, runs[T1], TEXTS[T1][2], match_key=T1, delivery=delivered, dedup_key='dup-c')
        await send_reply(app, runs[T1], TEXTS[T1][2], match_key=T1, delivery=perennial.SignalDelivery.DUPLICATE, dedup_key='dup-c')
        open_conflict = await app.signal(runs[T1], CustomerReply(text='other'), match_key=T1, dedup_key='dup-c')
        # guarantee: R14p
        assert isinstance(open_conflict, perennial.NotSignaled) and isinstance(
            open_conflict.reason, perennial.SignalDedupKeyConflict
        ), open_conflict
        absent_ref = unknown_workflow_run_ref()
        not_found = await app.signal(absent_ref, CustomerReply(text='ghost'), match_key='ghost')
        # guarantee: R14p
        assert isinstance(not_found, perennial.NotSignaled) and isinstance(
            not_found.reason, perennial.RunNotFound
        ), not_found

        # Both tickets wait with no seat (T1 for its fourth reply, T2 for its second): kill the worker tree, and send
        # one reply to each ticket while no worker lives.
        await wait_parked(app, runs[T1], 3, what='T1 waiting for its fourth reply')
        await wait_parked(app, runs[T2], 1, what='T2 waiting for its second reply')
        killed_children = {p.pid for p in first.descendants()}
        first.kill_tree()
        # guarantee: D25p
        assert not first.alive(), 'the killed worker process is still alive'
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
            expected = perennial.Completed(Transcript(ticket_id=ticket_id, texts=TEXTS[ticket_id]))
            # guarantee: D01p
            assert ends[ticket_id] == expected, f'{ticket_id}: {ends[ticket_id]}'
            await inv.check_workflow_end(app, runs[ticket_id], perennial.RunEndKind.COMPLETED, ends[ticket_id])
        await check_fresh_app_reads(prog.definitions, scenario.url, [(runs[t], ends[t]) for t in runs])

        # Known dedup keys are checked before RunAlreadyEnded; a new key sees RunAlreadyEnded.
        ended_dup = await app.signal(runs[T1], CustomerReply(text=TEXTS[T1][2]), match_key=T1, dedup_key='dup-c')
        # guarantee: R14p
        assert isinstance(ended_dup, perennial.Signaled) and ended_dup.sent.delivery is perennial.SignalDelivery.DUPLICATE, ended_dup
        ended_conflict = await app.signal(runs[T1], CustomerReply(text='other'), match_key=T1, dedup_key='dup-c')
        # guarantee: R14p
        assert isinstance(ended_conflict, perennial.NotSignaled) and isinstance(
            ended_conflict.reason, perennial.SignalDedupKeyConflict
        ), ended_conflict
        ended_new = await app.signal(runs[T1], CustomerReply(text='late'), match_key=T1, dedup_key='after-end')
        # guarantee: R14p
        assert isinstance(ended_new, perennial.NotSignaled) and isinstance(
            ended_new.reason, perennial.RunAlreadyEnded
        ), ended_new

        # signals_once: the accepted signals of each ticket in order; the duplicate wrote no event; the two notes, the
        # reply with the key of the other ticket and the two extra replies end unconsumed.
        consumed = inv.SignalResolution.CONSUMED
        left = inv.SignalResolution.NOT_CONSUMED_AT_END
        await inv.check_signals_once(
            app, runs[T1],
            [
                (buffered, left), (buffered, consumed), (buffered, left), (buffered, consumed),
                (buffered, left), (delivered, consumed), (delivered, consumed),
            ],
        )
        await inv.check_signals_once(
            app, runs[T2],
            [
                (delivered, consumed), (delivered, consumed), (delivered, consumed), (delivered, consumed),
                (buffered, left), (buffered, left),
            ],
        )
        for ticket_id, left_count, accepted in (
            (T1, 3, {'sig01_customer_reply', 'sig01_customer_note'}),
            (T2, 2, {'sig01_customer_reply'}),
        ):
            events = await inv.history(app, runs[ticket_id])
            consumed_events = inv.events_of(events, perennial.SignalConsumedEvent)
            left_events = inv.events_of(events, perennial.SignalNotConsumedAtEndEvent)
            assert len(consumed_events) == REPLIES_PER_TICKET, ticket_id
            assert len(left_events) == left_count, ticket_id
            accepted_names = {e.signal for e in inv.events_of(events, perennial.SignalAcceptedEvent)}
            assert accepted_names == accepted, ticket_id
            assert {e.signal for e in consumed_events} == {'sig01_customer_reply'}, ticket_id
            assert {e.signal for e in left_events} == accepted, ticket_id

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
            for event in inv.events_of(await inv.history(app, run), perennial.WakeUpEndedEvent):
                assert event.ended_how is not perennial.WakeUpEndCode.WORKER_LOST, f'a ticket held a seat at the kill: {event}'
        for (body, key), run in task_runs.items():
            attempts = await inv.attempts(app, run)
            expected_starts = EXPECTED_BODY_STARTS[(body, key)]
            assert len(attempts) == expected_starts, (body, key, attempts)
            for attempt in attempts:
                assert isinstance(attempt, perennial.AttemptEnded) and isinstance(attempt.end, perennial.AttemptCompleted), attempt
        await inv.check_origin(app, runs[T1], perennial.SentByCaller())
        await inv.check_origin(app, runs[T2], perennial.SentByCaller())
        await inv.check_no_stuck_run(app)


KEY: Final = 'k'


@dataclass(frozen=True)
class NoteCase:
    """What is sent while the ticket opens, in order, and what each wait then takes: the oldest note of its own match
    key. A reply that carries the key of the first wait is older than every note; no wait asks for a reply."""

    sends: tuple[CustomerReply | CustomerNote, ...]
    match_keys_of_sends: tuple[str | None, ...]
    waits: tuple[str | None, ...]
    taken: tuple[str, ...]


NOTE_CASES: Final = {
    'no-key-wait-first': NoteCase(
        sends=(
            CustomerReply('reply'), KeyedCustomerNote('keyed-1'), CustomerNote('plain-1'), KeyedCustomerNote('keyed-2'),
            CustomerNote('plain-2'),
        ),
        match_keys_of_sends=('other', KEY, None, KEY, None),
        waits=(None, KEY, KEY, None),
        taken=('plain-1', 'keyed-1', 'keyed-2', 'plain-2'),
    ),
    'keyed-wait-first': NoteCase(
        sends=(
            CustomerReply('reply'), CustomerNote('plain-1'), KeyedCustomerNote('keyed-1'), CustomerNote('plain-2'),
            KeyedCustomerNote('keyed-2'),
        ),
        match_keys_of_sends=(KEY, None, KEY, None, KEY),
        waits=(KEY, None, None, KEY),
        taken=('keyed-1', 'plain-1', 'plain-2', 'keyed-2'),
    ),
}


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sig_01_a_wait_takes_the_oldest_signal_of_its_own_name_and_match_key(scenario: Scenario) -> None:
    mode = Mode.SHARED_ASYNC
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.tickets:app_{mode.value}', name='w1')
    buffered = perennial.SignalDelivery.BUFFERED
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        for label, case in NOTE_CASES.items():
            notes = NotesIn(ticket_id=label, match_keys=case.waits)
            started = await when_range_open(lambda n=notes: app.start(prog.take_notes, n))
            assert isinstance(started, perennial.Started), started
            await wait_for_body(scenario.url, 'open', label, what=f'{label}: the ticket standing at its open gate')
            for payload, match_key in zip(case.sends, case.match_keys_of_sends, strict=True):
                sent = await app.signal(started.run, payload, match_key=match_key)
                assert isinstance(sent, perennial.Signaled) and sent.sent.delivery is buffered, f'{payload}: {sent}'
            ledger.open_gate(scenario.url, open_gate(label))
            end = await wait_for_end(app, started.run, bound=RECOVERY_BOUND)
            # guarantee: D24p
            # guarantee: R15p
            assert end == perennial.Completed(Notes(texts=case.taken)), f'{label}: {end}'
            await inv.check_signals_once(
                app, started.run,
                [
                    (buffered, inv.SignalResolution.NOT_CONSUMED_AT_END),
                    *((buffered, inv.SignalResolution.CONSUMED) for _ in case.taken),
                ],
            )
        await inv.check_no_stuck_run(app)
