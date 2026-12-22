# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario TSK-01 (tasks): payment capture on two workers: exponential retries that recover, exhaust, end at once and
stop at a deadline; output chunks and published values across attempts; fencing tokens; a start-by deadline that passes
behind a queue cap; a begun attempt that outlives its deadline; a wait that times out."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, serving_worker_id, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_attempts_match_ledger, check_fresh_app_reads
from tests.e2e.scenarios.programs.capture import (
    EVERY_ATTEMPT_START_BY,
    FIRST_ATTEMPT_START_BY,
    HOLD_GATE,
    PROGRESS,
    RETRY_BASE,
    CaptureIn,
    CardDeclined,
    Captured,
    GatewayBusy,
    HoldIn,
    Held,
    chunk_text,
    program,
)
from tests.e2e.scenarios.programs.common import Mode

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]

# The specification of TSK-01 (the catalog entry), written from the scenario: attempts by case, and the published text.
ATTEMPTS: Final = {'recovers': 3, 'exhausts': 4, 'not_listed': 1, 'blocked': 1, 'outlives': 1}
PUBLISHED: Final = {
    'recovers': '3<2<1<none', 'exhausts': '4<3<2<1<none', 'not_listed': '1<none', 'blocked': '1<none',
    'outlives': '1<none',
}
BUSY_CODE: Final = 'TSK01_GATEWAY_BUSY'


def delay_before(attempt_number: int) -> timedelta:
    """Exponential backoff: the delay before attempt n is `base * 2^(n-2)` (jitter 0, below the maximum delay)."""
    return RETRY_BASE * (2 ** (attempt_number - 2))


async def check_attempts(
    app: horsies.AsyncHorsies, run: horsies.AnyTaskRunRef, case: str, busy_attempts: int
) -> inv.AttemptTuple:
    """Each superseded attempt carries its declared code, and each retry waited its backoff."""
    facts = await inv.attempts(app, run)
    # guarantee: R1
    assert len(facts) == ATTEMPTS[case], f'{case}: {len(facts)} attempts: {facts}'
    # guarantee: R3
    assert all(isinstance(a, horsies.AttemptEnded) for a in facts), facts
    # The body reads the fencing token twice in each attempt and raises if the two reads differ; no attempt may end
    # with the UNHANDLED_EXCEPTION that such a mismatch would cause.
    # guarantee: R4
    assert not any(
        isinstance(a.end, horsies.AttemptEndedByHorsies) and a.end.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION
        for a in facts
    ), f'{case}: an attempt ended with an unhandled exception: {facts}'
    for number, attempt in enumerate(facts[:busy_attempts], start=1):
        # guarantee: C11
        assert isinstance(attempt.end, horsies.AttemptFailed) and attempt.end.error.code == BUSY_CODE, (case, number, attempt)
    for number in range(2, len(facts) + 1):
        previous, current = facts[number - 2], facts[number - 1]
        waited = current.claimed_at - previous.end.ended_at
        # guarantee: C12
        assert waited >= delay_before(number), f'{case}: attempt {number} began {waited} after attempt {number - 1}'
    last = facts[-1]
    # guarantee: C13
    assert isinstance(last, horsies.AttemptEnded), (case, last)
    if case == 'not_listed':
        # guarantee: C19
        assert isinstance(last.end, horsies.AttemptFailed), (case, last)
        # guarantee: T01p
        assert last.end.error.code == 'TSK01_CARD_DECLINED', (case, last)
    return facts


async def check_output(app: horsies.AsyncHorsies, run: horsies.AnyTaskRunRef, last_attempt: int, end: horsies.RunEndKind) -> None:
    """Chunk numbers start at 1 in each attempt; a position of an earlier attempt starts the newest attempt at chunk 1."""
    expected = tuple(chunk_text(last_attempt, step) for step in (1, 2))
    for after in (None, horsies.OutputPosition(attempt=1, number=2)) if last_attempt > 1 else (None,):
        read = await app.wait_output(run, after=after, max_wait=STEP_BOUND)
        # guarantee: T02p
        assert isinstance(read, horsies.OutputRead) and read.attempt == last_attempt, (after, read)
        # guarantee: E19p
        assert [c.number for c in read.chunks] == [1, 2] and tuple(c.data for c in read.chunks) == expected, read
    done = await app.wait_output(
        run, after=horsies.OutputPosition(attempt=last_attempt, number=2), max_wait=STEP_BOUND
    )
    # guarantee: E7
    assert done == horsies.OutputDone(end=end), done


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_tsk_01_capture_retries_back_off_and_stop_at_deadlines_with_output_and_published_values_across_attempts(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    locator = f'tests.e2e.scenarios.programs.capture:app_{mode.value}'
    workers = [scenario.workers.start(locator, name='w1'), scenario.workers.start(locator, name='w2')]
    async with open_app(prog.definitions, scenario.url) as app:
        for worker in workers:
            await serving_worker_id(app, worker.pid)

        async def send_capture(case: str, **options: Any) -> horsies.AnyTaskRunRef:
            sent = await when_range_open(lambda: app.send(prog.capture, CaptureIn(ref=case, case=case), **options))
            # guarantee: C3
            assert isinstance(sent, horsies.Sent), sent
            return sent.run

        async def send_wide(case: str, **options: Any) -> horsies.AnyTaskRunRef:
            sent = await when_range_open(lambda: app.send(prog.capture_wide, CaptureIn(ref=case, case=case), **options))
            assert isinstance(sent, horsies.Sent), sent
            return sent.run

        runs = {
            'recovers': await send_capture('recovers'),
            'exhausts': await send_capture('exhausts'),
            'not_listed': await send_capture('not_listed'),
            'blocked': await send_wide('blocked', deadline=horsies.Deadline.every_attempt(EVERY_ATTEMPT_START_BY)),
            'outlives': await send_capture('outlives', deadline=horsies.Deadline.first_attempt(FIRST_ATTEMPT_START_BY)),
        }
        held = await app.send(prog.hold, HoldIn(ref='open'))
        assert isinstance(held, horsies.Sent), held

        # A start-by time that passes while the queue cap is held: slow_hold takes the only place of its queue.
        slow = await app.send(prog.slow_hold, HoldIn(ref='slow'))
        assert isinstance(slow, horsies.Sent), slow

        async def slow_begun() -> bool | None:
            return True if ledger.body_starts(scenario.url, 'slow_hold') else None

        await wait_until(slow_begun, bound=STEP_BOUND, what='slow_hold holding the queue place')
        late = await app.send(
            prog.late_capture, HoldIn(ref='late'), deadline=horsies.Deadline.first_attempt(FIRST_ATTEMPT_START_BY)
        )
        assert isinstance(late, horsies.Sent), late

        # A wait that times out on an open run, then the gate opens.
        await wait_until(
            lambda: _hold_begun(scenario.url), bound=STEP_BOUND, what='the hold task standing at its gate'
        )
        timed_out = await app.wait(held.run, max_wait=timedelta(milliseconds=200))
        assert isinstance(timed_out, horsies.StillOpen), timed_out
        ledger.open_gate(scenario.url, HOLD_GATE)
        assert await app.wait(held.run, max_wait=STEP_BOUND) == horsies.Completed(Held(ref='open'))

        # The ends of the capture cases, from the specification.
        ends = {case: await app.wait(run, max_wait=STEP_BOUND * 2) for case, run in runs.items()}
        assert ends['recovers'] == horsies.Completed(Captured(ref='recovers', attempt=3)), ends['recovers']
        assert ends['exhausts'] == GatewayBusy(attempt=4), ends['exhausts']
        assert ends['not_listed'] == CardDeclined(attempt=1), ends['not_listed']
        assert ends['blocked'] == GatewayBusy(attempt=1), ends['blocked']
        assert ends['outlives'] == horsies.Completed(Captured(ref='outlives', attempt=1)), ends['outlives']
        late_end = await app.wait(late.run, max_wait=STEP_BOUND)
        assert isinstance(late_end, horsies.NotCompleted), late_end
        assert isinstance(late_end.reason, horsies.DeadlinePassed), late_end.reason
        assert late_end.reason.code is horsies.DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT, late_end
        late_state = await app.state(late.run)
        assert isinstance(late_state, horsies.Found) and late_state.value.state == horsies.RunEnded(
            end=horsies.RunEndKind.DEADLINE_PASSED
        ), late_state
        assert await inv.attempts(app, late.run) == (), 'an attempt began after the deadline'
        assert await app.wait(slow.run, max_wait=STEP_BOUND) == horsies.Completed(Held(ref='slow'))

        # Attempts: declared codes, backoff, output chunks and published values across attempts.
        busy = {'recovers': 2, 'exhausts': 4, 'not_listed': 0, 'blocked': 1, 'outlives': 0}
        for case, run in runs.items():
            await check_attempts(app, run, case, busy[case])
            assert await app.published(run, PROGRESS) == horsies.Published(PUBLISHED[case]), case
        await check_output(app, runs['recovers'], 3, horsies.RunEndKind.COMPLETED)
        await check_output(app, runs['exhausts'], 4, horsies.RunEndKind.FAILED)
        await check_output(app, runs['not_listed'], 1, horsies.RunEndKind.FAILED)

        # State facts of an ended run.
        state = await app.state(runs['recovers'])
        assert isinstance(state, horsies.Found), state
        assert state.value.state == horsies.RunEnded(end=horsies.RunEndKind.COMPLETED), state.value.state
        assert state.value.task_name == prog.capture.name and state.value.origin == horsies.SentByCaller()
        assert state.value.deadline is None
        blocked_state = await app.state(runs['blocked'])
        assert isinstance(blocked_state, horsies.Found) and blocked_state.value.deadline is not None, blocked_state
        for case in ('exhausts', 'not_listed', 'blocked'):
            ended = await app.state(runs[case])
            assert isinstance(ended, horsies.Found), ended
            assert ended.value.state == horsies.RunEnded(end=horsies.RunEndKind.FAILED), (case, ended.value.state)
        outlives_state = await app.state(runs['outlives'])
        assert isinstance(outlives_state, horsies.Found) and outlives_state.value.state == horsies.RunEnded(
            end=horsies.RunEndKind.COMPLETED
        ), outlives_state
        slow_end = await app.wait(slow.run, max_wait=timedelta(0))
        assert slow_end == horsies.Completed(Held(ref='slow')), slow_end
        hold_attempts = await inv.attempts(app, held.run)
        slow_attempts = await inv.attempts(app, slow.run)
        for name, attempts in (('hold', hold_attempts), ('slow_hold', slow_attempts)):
            assert len(attempts) == 1 and isinstance(attempts[0], horsies.AttemptEnded), (name, attempts)
            assert isinstance(attempts[0].end, horsies.AttemptCompleted), (name, attempts[0])
        await check_fresh_app_reads(
            prog.definitions, scenario.url,
            [
                (runs['recovers'], ends['recovers']), (runs['exhausts'], ends['exhausts']),
                (runs['not_listed'], ends['not_listed']), (runs['blocked'], ends['blocked']),
                (runs['outlives'], ends['outlives']), (late.run, late_end),
                (held.run, horsies.Completed(Held(ref='open'))), (slow.run, slow_end),
            ],
        )

        # effects_once, bodies_bounded, history_matches_effects, no_overlap.
        inv.check_effects_once(
            scenario.url, {'capture': {'recovers', 'outlives'}, 'late_capture': set()}
        )
        starts: dict[tuple[str, str], int] = {('capture', case): count for case, count in ATTEMPTS.items()}
        starts.update({('hold', 'open'): 1, ('slow_hold', 'slow'): 1})
        inv.check_body_starts(scenario.url, starts)
        inv.check_tokens_grow(scenario.url, 'capture')
        await check_attempts_match_ledger(app, scenario.url, {('capture', case): run for case, run in runs.items()})
        await inv.check_no_stuck_run(app)


async def _hold_begun(url: str) -> bool | None:
    return True if ledger.body_starts(url, 'hold') else None

