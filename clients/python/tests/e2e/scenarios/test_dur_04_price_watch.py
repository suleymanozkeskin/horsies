# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-04 (durable): recorded values, published values and change waits survive a crash; an oversized
published value quarantines."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios import mix
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    STEP_BOUND,
    check_fresh_app_reads,
    describe_run,
    live_worker_id,
    wait_for_end,
    wait_for_open_step,
)
from tests.e2e.scenarios.helpers_g import ended_steps_of_kind, kinds_of_steps, pids_of
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.price_watch import (
    BAND_BASE,
    BULK,
    PERSIST_GATE,
    QUOTE,
    QUOTE_COUNT,
    STORED_VALUE_LIMIT_BYTES,
    WATCH,
    PeerOut,
    PersistIn,
    QuotesDone,
    Watch,
    WatchIn,
    args_key,
    program,
    quote_gate,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]

SKU: Final = 's1'
OVERSIZE_SKU: Final = 'big'
EXPECTED_BAND: Final = BAND_BASE + len(SKU) + 1
"""The band of the scenario's specification: 100, plus the length of the sku, plus 1: the recorded function is called
once, however often the body is replayed."""


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_04_recorded_time_ids_values_and_change_waits_survive_a_crash_and_an_oversized_publish_quarantines(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    locator = f'tests.e2e.scenarios.programs.price_watch:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        started = await when_range_open(lambda: app.start(prog.price_watch, WatchIn(sku=SKU, oversize=False)))
        assert isinstance(started, perennial.Started), started
        run = started.run

        # The feed publishes quote 1 at once; quotes 2 and 3 follow their gates, one change wait each.
        async def waits_ended(count: int) -> bool | None:
            return True if await ended_steps_of_kind(app, run, perennial.StepKind.WAIT_FOR_FIRST) >= count else None

        await wait_until(lambda: waits_ended(1), bound=STEP_BOUND, what='the wait for quote 1 ended')
        progress = await app.wait_published(run, WATCH, max_wait=timedelta(0))
        assert isinstance(progress, perennial.Seen) and progress.value == 1, progress
        for number in range(2, QUOTE_COUNT + 1):
            # The wait is open before its quote comes: a later wake-up ends it, and replays the body from its first line.
            await wait_for_open_step(app, run, perennial.StepKind.WAIT_FOR_FIRST, what=f'the wait for quote {number} open')
            ledger.open_gate(scenario.url, quote_gate(number))
            try:
                await wait_until(lambda number=number: waits_ended(number), bound=STEP_BOUND, what=f'the wait for quote {number} ended')
            except AssertionError as failure:
                raise AssertionError(f'{failure}: {await describe_run(app, run)}; ledger {ledger.body_starts(scenario.url)}') from failure

        # The peer's state and end waits end after its 2 s sleep; persist then stands at its gate.
        async def persist_stands() -> bool | None:
            return True if ledger.body_starts(scenario.url, 'persist') else None

        await wait_until(persist_stands, bound=STEP_BOUND + timedelta(seconds=10), what='persist standing at its gate')
        first_try = ledger.body_starts(scenario.url, 'persist')
        assert len(first_try) == 1 and first_try[0].pid in pids_of(first), first_try

        # The wake-ups that ended the waits for quotes 2 and 3 replayed the record and the publish of the first wake-up.
        # The body stands in persist, before its second publish.
        ended_wake_ups = inv.events_of(await inv.history(app, run), perennial.WakeUpEndedEvent)
        assert len(ended_wake_ups) >= QUOTE_COUNT - 1, ended_wake_ups
        band_calls = ledger.body_starts(scenario.url, 'band')
        # guarantee: D29p
        assert [call.key for call in band_calls] == [SKU], f'a replay called the recorded function: {band_calls}'
        after_replays = await app.wait_published(run, WATCH, after=progress.token, max_wait=timedelta(0))
        # guarantee: D28p
        assert isinstance(after_replays, perennial.NoNewValueYet), f'a replay published again: {after_replays}'
        first.kill_tree()
        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        ledger.open_gate(scenario.url, PERSIST_GATE)

        end = await wait_for_end(app, run, bound=RECOVERY_BOUND)
        # guarantee: P8-5
        assert isinstance(end, perennial.Completed), f'{end}: {await describe_run(app, run)}'
        watch = end.value
        # guarantee: R17p
        assert isinstance(watch, Watch), watch

        # The specification: the sku, the band, the quotes in order, the peer's output; t0 and the id are recorded
        # values that no replay changes, so both tries of persist received exactly these.
        # guarantee: D29p
        # guarantee: T03p
        assert watch.sku == SKU and watch.band == EXPECTED_BAND, watch
        # guarantee: D30p
        assert watch.quotes == tuple(range(1, QUOTE_COUNT + 1)), watch
        assert watch.peer == PeerOut(sku=SKU), watch
        received = PersistIn(sku=SKU, t0=watch.t0, ref=watch.ref, band=watch.band)
        state = await app.state(run)
        assert isinstance(state, perennial.Found), state
        end_at = mix.end_event_time(await inv.history(app, run))
        assert state.value.started_at <= watch.t0, (state.value.started_at, watch.t0)
        assert watch.t0 <= end_at, (watch.t0, end_at)

        # outcome_everywhere.
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end)])

        # effects_once, bodies_bounded: persist started twice (one try lost), each try with the same recorded values; the
        # recorded function ran once, over the replay in the process of the new worker too.
        inv.check_effects_once(
            scenario.url, {'persist': {SKU}, 'quotes': {f'{SKU}-{n}' for n in range(1, QUOTE_COUNT + 1)}}
        )
        expected_starts: dict[tuple[str, str], int] = {
            ('band', SKU): 1, ('persist', SKU): 2, ('persist_args', args_key(received)): 2,
        }
        expected_starts.update({('quotes', f'{SKU}-{n}'): 1 for n in range(1, QUOTE_COUNT + 1)})
        inv.check_body_starts(scenario.url, expected_starts)

        # history_matches_effects: the steps in program order and the published values.
        kinds = await kinds_of_steps(app, run)
        assert kinds == {
            perennial.StepKind.RECORDED_VALUE: 3, perennial.StepKind.PUBLISHED_VALUE: 2, perennial.StepKind.SEND: 1,
            perennial.StepKind.WAIT_FOR_FIRST: QUOTE_COUNT + 2, perennial.StepKind.START: 1,
            perennial.StepKind.INLINE_TASK: 2,
        }, kinds
        all_steps = await inv.steps(app, run)
        published_steps = [s for s in all_steps if s.kind is perennial.StepKind.PUBLISHED_VALUE]
        assert [(s.number, s.kind) for s in published_steps] == [
            (4, perennial.StepKind.PUBLISHED_VALUE), (14, perennial.StepKind.PUBLISHED_VALUE),
        ], published_steps
        for step in published_steps:
            assert isinstance(step, perennial.StepEnded) and step.end is perennial.RunEndKind.COMPLETED, step
            assert isinstance(step.run, perennial.StepHasNoRun), step
        published = await app.published(run, WATCH)
        assert published == perennial.Published(2), published
        last_progress = await app.wait_published(run, WATCH, after=progress.token, max_wait=timedelta(0))
        # guarantee: D28p
        assert isinstance(last_progress, perennial.Seen) and (last_progress.value, last_progress.skipped) == (2, 0), (
            f'the second publish of the body is not the next one after the first: {last_progress}'
        )
        inline_numbers = [s.number for s in await inv.steps(app, run) if s.kind is perennial.StepKind.INLINE_TASK]
        lost_step = await app.step(run, inline_numbers[0], prog.persist)
        assert isinstance(lost_step, perennial.Found), lost_step
        lost = lost_step.value.outcome
        assert isinstance(lost, perennial.NotCompleted) and isinstance(lost.reason, perennial.BuiltInFailure), lost
        assert lost.reason.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, lost
        done_step = await app.step(run, inline_numbers[1], prog.persist)
        assert isinstance(done_step, perennial.Found) and isinstance(done_step.value.outcome, perennial.Completed), done_step
        feed_steps = [s for s in await inv.steps(app, run) if s.kind is perennial.StepKind.SEND]
        assert len(feed_steps) == 1
        feed = prog.quote_feed.ref(inv.task_run_id_of_step(feed_steps[0]))
        feed_end = await app.wait(feed, max_wait=timedelta(0))
        assert feed_end == perennial.Completed(QuotesDone(sku=SKU)), feed_end
        feed_state = await app.state(feed)
        assert isinstance(feed_state, perennial.Found) and feed_state.value.state == perennial.RunEnded(
            end=perennial.RunEndKind.COMPLETED
        ), feed_state
        assert await app.published(feed, QUOTE) == perennial.Published(QUOTE_COUNT)
        await inv.check_origin(app, feed, perennial.SentByRun(run_id=run.id, step=feed_steps[0].number))
        feed_attempts = await inv.attempts(app, feed)
        assert len(feed_attempts) == 1 and isinstance(feed_attempts[0], perennial.AttemptEnded), feed_attempts
        assert isinstance(feed_attempts[0].end, perennial.AttemptCompleted), feed_attempts[0]
        peers = await inv.every_workflow_run(app, prog.peer)
        assert len(peers) == 1, peers
        peer_run = peers[0].run_id
        assert isinstance(peer_run, perennial.WorkflowRunId), peers
        peer = prog.peer.ref(peer_run)
        peer_end = await app.wait(peer, max_wait=timedelta(0))
        assert peer_end == perennial.Completed(PeerOut(sku=SKU)), peer_end
        await inv.check_workflow_end(app, peer, perennial.RunEndKind.COMPLETED, peer_end)
        await inv.check_origin(app, peer, perennial.SentByRun(run_id=run.id, step=9))

        # crash_traceable: the lost try names the killed worker; no wake-up end names another worker as lost.
        lost_ref = prog.persist.ref(inv.task_run_id_of_step(lost_step.value.facts))
        lost_attempts = await inv.attempts(app, lost_ref)
        assert len(lost_attempts) == 1 and isinstance(lost_attempts[0], perennial.AttemptEnded), lost_attempts
        lost_end = lost_attempts[0].end
        assert isinstance(lost_end, perennial.AttemptEndedByEngine), lost_attempts[0]
        assert lost_end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, lost_attempts[0]
        assert lost_end.ended_by is perennial.EndedBy.RECOVERY, lost_attempts[0]
        assert lost_attempts[0].worker == killed_worker, lost_attempts
        done_run = prog.persist.ref(inv.task_run_id_of_step(done_step.value.facts))
        done_attempts = await inv.attempts(app, done_run)
        assert len(done_attempts) == 1 and isinstance(done_attempts[0], perennial.AttemptEnded), done_attempts
        assert isinstance(done_attempts[0].end, perennial.AttemptCompleted), done_attempts[0]
        lost_wake_ups = await inv.check_lost_wake_ups(app, run, killed_worker)
        assert lost_wake_ups >= 1, f'the kill of the worker running the inline step lost {lost_wake_ups} wake-ups'

        # No quarantine: the replay after the crash read the recorded values and the recorded waits.
        causes = await inv.state_causes(app, run)
        assert not any('QUARANTINE' in cause.value for cause in causes), causes
        await inv.check_origin(app, run, perennial.SentByCaller())

        # The oversize run: the published value is over the stored-value limit, so the run is quarantined.
        big = await when_range_open(lambda: app.start(prog.price_watch, WatchIn(sku=OVERSIZE_SKU, oversize=True)))
        assert isinstance(big, perennial.Started), big

        async def quarantined() -> perennial.WorkflowRunQuarantined | None:
            read = await app.state(big.run)
            assert isinstance(read, perennial.Found), read
            status = read.value.state
            return status if isinstance(status, perennial.WorkflowRunQuarantined) else None

        status = await wait_until(quarantined, bound=STEP_BOUND, what='the oversize run quarantined')
        assert await app.published(big.run, BULK) == perennial.NotPublishedYet(), 'the oversize value was published'
        assert await app.published(big.run, WATCH) == perennial.Published(1)
        assert status.quarantine.reason is perennial.QuarantineReason.WORKFLOW_CODE_RAISED, status
        detail = status.quarantine.detail
        assert 'VALUE_TOO_LARGE' in detail and f'limit of {STORED_VALUE_LIMIT_BYTES} bytes' in detail, detail
        cancelled = await app.cancel(big.run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='scenario end')
        assert isinstance(cancelled, perennial.Applied), cancelled
        big_end = await wait_for_end(app, big.run, bound=STEP_BOUND)
        assert isinstance(big_end, perennial.NotCompleted) and isinstance(big_end.reason, perennial.Cancelled), big_end
        assert big_end.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR, big_end
        await inv.check_workflow_end(app, big.run, perennial.RunEndKind.CANCELLED, big_end)
        await inv.check_origin(app, big.run, perennial.SentByCaller())
        await check_fresh_app_reads(
            prog.definitions, scenario.url,
            [(run, end), (feed, feed_end), (peer, peer_end), (big.run, big_end)],
        )
        await inv.check_no_stuck_run(app)
