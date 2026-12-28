# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario TSK-01 (tasks): payment capture on two workers: exponential retries that recover, exhaust, end at once and
stop at a deadline; output chunks and published values across attempts; fencing tokens; a start-by deadline that passes
behind a queue cap; a begun attempt that outlives its deadline; a wait that times out."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import psycopg
import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, serving_worker_id, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_attempts_match_ledger, check_fresh_app_reads
from tests.e2e.scenarios.programs.capture import (
    EVERY_ATTEMPT_START_BY,
    CAPPED_ATTEMPTS,
    CAPPED_JITTER_ATTEMPTS,
    CAPPED_MAX_DELAY,
    FIRST_ATTEMPT_START_BY,
    HOLD_GATE,
    JITTER_PERCENT,
    JITTER_RETRY_BASE,
    OUTLIVES_START_BY,
    PROGRESS,
    RETRY_ATTEMPTS,
    RETRY_BASE,
    STREAM_GATE,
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
    app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef, case: str, busy_attempts: int
) -> inv.AttemptTuple:
    """Each superseded attempt carries its declared code, and each retry waited its backoff."""
    facts = await inv.attempts(app, run)
    # guarantee: R1
    assert len(facts) == ATTEMPTS[case], f'{case}: {len(facts)} attempts: {facts}'
    # guarantee: R3
    assert all(isinstance(a, perennial.AttemptEnded) for a in facts), facts
    # The body reads the fencing token twice in each attempt and raises if the two reads differ; no attempt may end
    # with the UNHANDLED_EXCEPTION that such a mismatch would cause.
    # guarantee: R4
    assert not any(
        isinstance(a.end, perennial.AttemptEndedByEngine) and a.end.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION
        for a in facts
    ), f'{case}: an attempt ended with an unhandled exception: {facts}'
    for number, attempt in enumerate(facts[:busy_attempts], start=1):
        # guarantee: C11
        assert isinstance(attempt.end, perennial.AttemptFailed) and attempt.end.error.code == BUSY_CODE, (case, number, attempt)
    for number in range(2, len(facts) + 1):
        previous, current = facts[number - 2], facts[number - 1]
        waited = current.claimed_at - previous.end.ended_at
        # guarantee: C12
        assert waited >= delay_before(number), f'{case}: attempt {number} began {waited} after attempt {number - 1}'
    last = facts[-1]
    # guarantee: C13
    assert isinstance(last, perennial.AttemptEnded), (case, last)
    if case == 'not_listed':
        # guarantee: C19
        assert isinstance(last.end, perennial.AttemptFailed), (case, last)
        # guarantee: T01p
        assert last.end.error.code == 'TSK01_CARD_DECLINED', (case, last)
    return facts


async def check_output(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef, last_attempt: int, end: perennial.RunEndKind) -> None:
    """Chunk numbers start at 1 in each attempt; a position of an earlier attempt starts the newest attempt at chunk 1."""
    expected = tuple(chunk_text(last_attempt, step) for step in (1, 2))
    for after in (None, perennial.OutputPosition(attempt=1, number=2)) if last_attempt > 1 else (None,):
        read = await app.wait_output(run, after=after, max_wait=STEP_BOUND)
        # guarantee: T02p
        assert isinstance(read, perennial.OutputRead) and read.attempt == last_attempt, (after, read)
        # guarantee: E19p
        assert [c.number for c in read.chunks] == [1, 2] and tuple(c.data for c in read.chunks) == expected, read
    done = await app.wait_output(
        run, after=perennial.OutputPosition(attempt=last_attempt, number=2), max_wait=STEP_BOUND
    )
    # guarantee: E7
    assert done == perennial.OutputDone(end=end), done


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

        async def send_capture(case: str, **options: Any) -> perennial.AnyTaskRunRef:
            sent = await when_range_open(lambda: app.send(prog.capture, CaptureIn(ref=case, case=case), **options))
            # guarantee: C3
            assert isinstance(sent, perennial.Sent), sent
            return sent.run

        async def send_wide(case: str, **options: Any) -> perennial.AnyTaskRunRef:
            sent = await when_range_open(lambda: app.send(prog.capture_wide, CaptureIn(ref=case, case=case), **options))
            assert isinstance(sent, perennial.Sent), sent
            return sent.run

        runs = {
            'recovers': await send_capture('recovers'),
            'exhausts': await send_capture('exhausts'),
            'not_listed': await send_capture('not_listed'),
            'blocked': await send_wide('blocked', start_by=perennial.EveryAttempt(EVERY_ATTEMPT_START_BY)),
            'outlives': await send_capture('outlives', start_by=perennial.FirstAttempt(OUTLIVES_START_BY)),
        }
        held = await app.send(prog.hold, HoldIn(ref='open'))
        assert isinstance(held, perennial.Sent), held

        # A start-by time that passes while the queue cap is held: slow_hold takes the only place of its queue.
        slow = await app.send(prog.slow_hold, HoldIn(ref='slow'))
        assert isinstance(slow, perennial.Sent), slow

        async def slow_begun() -> bool | None:
            return True if ledger.body_starts(scenario.url, 'slow_hold') else None

        await wait_until(slow_begun, bound=STEP_BOUND, what='slow_hold holding the queue place')
        late = await app.send(
            prog.late_capture, HoldIn(ref='late'), start_by=perennial.FirstAttempt(FIRST_ATTEMPT_START_BY)
        )
        assert isinstance(late, perennial.Sent), late

        # A wait that times out on an open run, then the gate opens.
        await wait_until(
            lambda: _hold_begun(scenario.url), bound=STEP_BOUND, what='the hold task standing at its gate'
        )
        timed_out = await app.wait(held.run, max_wait=timedelta(milliseconds=200))
        assert isinstance(timed_out, perennial.StillOpen), timed_out
        ledger.open_gate(scenario.url, HOLD_GATE)
        assert await app.wait(held.run, max_wait=STEP_BOUND) == perennial.Completed(Held(ref='open'))

        # The ends of the capture cases, from the specification.
        ends = {case: await app.wait(run, max_wait=STEP_BOUND * 2) for case, run in runs.items()}
        assert ends['recovers'] == perennial.Completed(Captured(ref='recovers', attempt=3)), ends['recovers']
        assert ends['exhausts'] == GatewayBusy(attempt=4), ends['exhausts']
        assert ends['not_listed'] == CardDeclined(attempt=1), ends['not_listed']
        assert ends['blocked'] == GatewayBusy(attempt=1), ends['blocked']
        assert ends['outlives'] == perennial.Completed(Captured(ref='outlives', attempt=1)), ends['outlives']
        late_end = await app.wait(late.run, max_wait=STEP_BOUND)
        assert isinstance(late_end, perennial.NotCompleted), late_end
        assert isinstance(late_end.reason, perennial.DeadlinePassed), late_end.reason
        assert late_end.reason.code is perennial.DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT, late_end
        late_state = await app.state(late.run)
        assert isinstance(late_state, perennial.Found) and late_state.value.state == perennial.RunEnded(
            end=perennial.RunEndKind.DEADLINE_PASSED
        ), late_state
        assert await inv.attempts(app, late.run) == (), 'an attempt began after the deadline'
        assert await app.wait(slow.run, max_wait=STEP_BOUND) == perennial.Completed(Held(ref='slow'))

        # Attempts: declared codes, backoff, output chunks and published values across attempts.
        busy = {'recovers': 2, 'exhausts': 4, 'not_listed': 0, 'blocked': 1, 'outlives': 0}
        for case, run in runs.items():
            await check_attempts(app, run, case, busy[case])
            assert await app.published(run, PROGRESS) == perennial.Published(PUBLISHED[case]), case
        await check_output(app, runs['recovers'], 3, perennial.RunEndKind.COMPLETED)
        await check_output(app, runs['exhausts'], 4, perennial.RunEndKind.FAILED)
        await check_output(app, runs['not_listed'], 1, perennial.RunEndKind.FAILED)

        # State facts of an ended run.
        state = await app.state(runs['recovers'])
        assert isinstance(state, perennial.Found), state
        assert state.value.state == perennial.RunEnded(end=perennial.RunEndKind.COMPLETED), state.value.state
        assert state.value.task_name == prog.capture.name and state.value.origin == perennial.SentByCaller()
        assert state.value.start_by is None
        blocked_state = await app.state(runs['blocked'])
        assert isinstance(blocked_state, perennial.Found) and blocked_state.value.start_by is not None, blocked_state
        for case in ('exhausts', 'not_listed', 'blocked'):
            ended = await app.state(runs[case])
            assert isinstance(ended, perennial.Found), ended
            assert ended.value.state == perennial.RunEnded(end=perennial.RunEndKind.FAILED), (case, ended.value.state)
        outlives_state = await app.state(runs['outlives'])
        assert isinstance(outlives_state, perennial.Found) and outlives_state.value.state == perennial.RunEnded(
            end=perennial.RunEndKind.COMPLETED
        ), outlives_state
        slow_end = await app.wait(slow.run, max_wait=timedelta(0))
        assert slow_end == perennial.Completed(Held(ref='slow')), slow_end
        hold_attempts = await inv.attempts(app, held.run)
        slow_attempts = await inv.attempts(app, slow.run)
        for name, attempts in (('hold', hold_attempts), ('slow_hold', slow_attempts)):
            assert len(attempts) == 1 and isinstance(attempts[0], perennial.AttemptEnded), (name, attempts)
            assert isinstance(attempts[0].end, perennial.AttemptCompleted), (name, attempts[0])
        await check_fresh_app_reads(
            prog.definitions, scenario.url,
            [
                (runs['recovers'], ends['recovers']), (runs['exhausts'], ends['exhausts']),
                (runs['not_listed'], ends['not_listed']), (runs['blocked'], ends['blocked']),
                (runs['outlives'], ends['outlives']), (late.run, late_end),
                (held.run, perennial.Completed(Held(ref='open'))), (slow.run, slow_end),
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


def retry_delays(url: str) -> list[tuple[float, ...]]:
    """For each task run with a superseded attempt: the stored seconds from the end of each such attempt to the time
    that its retry became claimable, in attempt order."""
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            'SELECT task_run_id::text, extract(epoch FROM retry_due_at - ended_at)::float8'
            ' FROM perennial.perennial_task_run_superseded_attempts ORDER BY task_run_id, attempt'
        ).fetchall()
    delays: dict[str, list[float]] = {}
    for task_run_id, seconds in rows:
        delays.setdefault(task_run_id, []).append(seconds)
    return [tuple(run) for run in delays.values()]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_tsk_01_retry_delays_stay_in_the_jitter_band_and_at_the_maximum_and_a_recorded_attempt_does_not_change(
    scenario: Scenario,
) -> None:
    prog = program(Mode.SHARED_ASYNC)
    worker = scenario.workers.start('tests.e2e.scenarios.programs.capture:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await serving_worker_id(app, worker.pid)

        async def send(task: perennial.Task[CaptureIn, Captured, Any], ref: str) -> perennial.AnyTaskRunRef:
            sent = await when_range_open(lambda: app.send(task, CaptureIn(ref=ref, case='exhausts')))
            assert isinstance(sent, perennial.Sent), sent
            return sent.run

        capped = await send(prog.capture_capped, 'capped')
        jittered = [await send(prog.capture_jitter, f'jitter-{n}') for n in range(6)]

        async def two_ended() -> inv.AttemptTuple | None:
            facts = await inv.attempts(app, capped)
            ended = tuple(a for a in facts if isinstance(a, perennial.AttemptEnded))
            return ended[:2] if len(ended) >= 2 else None

        first_two = await wait_until(two_ended, bound=STEP_BOUND, what='two ended attempts of the capped run')
        capped_jittered = [await send(prog.capture_capped_jitter, f'capped-jitter-{n}') for n in range(6)]
        for run in (capped, *jittered, *capped_jittered):
            end = await app.wait(run, max_wait=STEP_BOUND * 2)
            assert isinstance(end, GatewayBusy), end
        final = await inv.attempts(app, capped)
        assert len(final) == CAPPED_ATTEMPTS, final
        # The later attempts and the end of the run left the two recorded attempts as they were.
        # guarantee: R3
        assert final[:2] == first_two, (first_two, final[:2])

        delays = retry_delays(scenario.url)
        capped_delays = [run for run in delays if len(run) == CAPPED_ATTEMPTS - 1]
        jitter_delays = [run for run in delays if len(run) == RETRY_ATTEMPTS - 1]
        capped_jitter_delays = [run for run in delays if len(run) == CAPPED_JITTER_ATTEMPTS - 1]
        assert len(capped_delays) == 1 and len(jitter_delays) == len(jittered), delays
        assert len(capped_jitter_delays) == len(capped_jittered), delays
        maximum = CAPPED_MAX_DELAY.total_seconds()
        base = RETRY_BASE.total_seconds()
        # guarantee: R4
        assert capped_delays[0] == tuple(min(base * 2**n, maximum) for n in range(CAPPED_ATTEMPTS - 1)), capped_delays
        share = JITTER_PERCENT / 100
        ratios = [
            seconds / (JITTER_RETRY_BASE.total_seconds() * 2**n)
            for run in jitter_delays
            for n, seconds in enumerate(run)
        ]
        # guarantee: R4
        assert all(1 - share <= ratio <= 1 + share for ratio in ratios), ratios
        # 18 uniform draws over a band of width 1.0 lie within 0.1 of each other with a chance below 1 in 10**15.
        # guarantee: R4
        assert max(ratios) - min(ratios) > 0.1, ratios
        # The maximum limits the delay with its jitter. From the second retry on, the delay before the jitter is the
        # maximum: each delay lies in the part of the band that is not above the maximum.
        at_maximum = [seconds for run in capped_jitter_delays for seconds in run[1:]]
        # guarantee: R4
        assert all((1 - share) * maximum <= seconds <= maximum for seconds in at_maximum), at_maximum
        # The delays at the maximum still spread: 24 uniform draws over a band of 1 s lie within 0.1 s of each other with
        # a chance below 1 in 10**20.
        # guarantee: R4
        assert max(at_maximum) - min(at_maximum) > 0.1, at_maximum
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_tsk_01_an_output_chunk_can_be_read_while_its_attempt_still_runs(scenario: Scenario, mode: Mode) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.capture:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await serving_worker_id(app, worker.pid)
        sent = await when_range_open(lambda: app.send(prog.stream, HoldIn(ref='stream')))
        assert isinstance(sent, perennial.Sent), sent

        async def standing() -> bool | None:
            return True if ledger.body_starts(scenario.url, 'stream') else None

        await wait_until(standing, bound=STEP_BOUND, what='the stream body at its gate after chunk 1')
        read = await app.wait_output(sent.run, max_wait=STEP_BOUND)
        # guarantee: E19p
        assert isinstance(read, perennial.OutputRead) and [c.data for c in read.chunks] == [chunk_text(1, 1)], read
        state = await app.state(sent.run)
        assert isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.TaskRunOpen), state
        ledger.open_gate(scenario.url, STREAM_GATE)
        assert await app.wait(sent.run, max_wait=STEP_BOUND) == perennial.Completed(Held(ref='stream'))
        rest = await app.wait_output(sent.run, after=perennial.OutputPosition(attempt=1, number=1), max_wait=STEP_BOUND)
        assert isinstance(rest, perennial.OutputRead) and [c.data for c in rest.chunks] == [chunk_text(1, 2)], rest
        await inv.check_no_stuck_run(app)


async def _hold_begun(url: str) -> bool | None:
    return True if ledger.body_starts(url, 'hold') else None

