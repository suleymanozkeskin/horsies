# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario TOK-01: the fencing token of a rerun is greater than the token of every attempt before it in the chain, so a store
that takes only a greater token refuses the late write of an older run."""

from __future__ import annotations

import signal
from typing import Final

import psutil
import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_for_workers, when_range_open
from tests.e2e.scenarios.helpers_a import RECOVERY_BOUND
from tests.e2e.scenarios.helpers_f import wait_body_started, wait_end
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.rerun_tokens import CHARGE_ATTEMPTS, FAILED_RUNS, FAILED_STARTS, Charged, ChargeBusy, ChargeIn, program

PROGRAM: Final = 'tests.e2e.scenarios.programs.rerun_tokens'
REF: Final = 'charge-1'
MODES: Final = [pytest.param(Mode.ISOLATED, id='isolated'), pytest.param(Mode.SHARED_ASYNC, id='shared_async')]


def facts_of_start(start: ledger.BodyStart) -> ledger.AttemptFacts:
    return ledger.AttemptFacts(start.operation_key, start.attempt, start.fencing_token)


def check_one_growing_chain(starts: list[ledger.BodyStart]) -> None:
    """The starts, in their order in time, are one chain: one operation key, and each token is above all before it."""
    assert len({start.operation_key for start in starts}) == 1, starts
    tokens = [start.fencing_token for start in starts]
    # guarantee: C19
    assert tokens == sorted(set(tokens)), f'the tokens of the chain do not strictly grow: {starts}'


async def rerun_of(
    app: perennial.AsyncPerennial, source: perennial.TaskRunRef[ChargeIn, Charged, object]
) -> perennial.TaskRunRef[ChargeIn, Charged, object]:
    outcome = await app.rerun(source, reason='the charge did not go through')
    assert isinstance(outcome, perennial.Rerun), outcome
    assert outcome.run.id != source.id, outcome
    return outcome.run


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_tok_01_each_rerun_outranks_every_attempt_before_it_and_the_store_refuses_their_late_writes(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    scenario.workers.start(f'{PROGRAM}:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        sent = await when_range_open(lambda: app.send(prog.charge, ChargeIn(ref=REF)))
        assert isinstance(sent, perennial.Sent), sent
        run = sent.run
        for failed_run in range(1, FAILED_RUNS + 1):
            assert await wait_end(app, run) == ChargeBusy(start=failed_run * CHARGE_ATTEMPTS)
            run = await rerun_of(app, run)
        assert await wait_end(app, run) == perennial.Completed(Charged(ref=REF))

        starts = ledger.body_starts(scenario.url, 'charge')
        # The attempt number begins again in each run, so it does not order the chain. Only the token does.
        assert [start.attempt for start in starts] == [*range(1, CHARGE_ATTEMPTS + 1)] * FAILED_RUNS + [1], starts
        check_one_growing_chain(starts)

        earlier, last = starts[:FAILED_STARTS], starts[-1]
        applied = [ledger.Effect('charge', REF, last.operation_key, last.attempt, last.fencing_token)]
        assert ledger.effects(scenario.url) == applied
        for start in earlier:
            await ledger.apply_effect_at(scenario.url, 'charge', REF, facts_of_start(start))
        assert ledger.effects(scenario.url) == applied, 'a late write of an earlier attempt changed the effect'
        assert ledger.repeats(scenario.url) == [], 'the store took the late write of an earlier attempt'
        assert ledger.refusals(scenario.url) == [
            ledger.Refusal('charge', REF, start.operation_key, start.attempt, start.fencing_token) for start in earlier
        ]
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_tok_01_the_late_write_of_a_frozen_attempt_is_refused_after_an_operator_rerun(scenario: Scenario, mode: Mode) -> None:
    prog = program(mode)
    locator = f'{PROGRAM}:app_{mode.value}'
    frozen = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, frozen.pid)
        sent = await when_range_open(lambda: app.send(prog.settle, ChargeIn(ref=REF)))
        assert isinstance(sent, perennial.Sent), sent
        await wait_body_started(scenario.url, 'settle', {REF}, what='the first settle body at its gate')

        frozen.stop_signal(signal.SIGSTOP)
        assert psutil.Process(frozen.pid).status() == psutil.STATUS_STOPPED, 'the worker is not frozen'
        peer = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, peer.pid)
        lost = await wait_end(app, sent.run, bound=RECOVERY_BOUND)
        assert isinstance(lost, perennial.NotCompleted), lost
        [first_attempt] = await inv.attempts(app, sent.run)
        assert isinstance(first_attempt, perennial.AttemptEnded), first_attempt
        assert isinstance(first_attempt.end, perennial.AttemptEndedByEngine), first_attempt
        assert first_attempt.end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, first_attempt

        rerun = await rerun_of(app, sent.run)
        assert await wait_end(app, rerun) == perennial.Completed(Charged(ref=REF))
        starts = ledger.body_starts(scenario.url, 'settle')
        check_one_growing_chain(starts)
        [late, current] = starts
        # Both are the first attempt of their run: a store that compares the attempt numbers cannot tell them apart.
        assert (late.attempt, current.attempt) == (1, 1), starts

        # The write that the frozen attempt had on its way reaches the store after the write of the rerun.
        await ledger.apply_effect_at(scenario.url, 'settle', REF, facts_of_start(late))
        assert ledger.effects(scenario.url) == [
            ledger.Effect('settle', REF, current.operation_key, current.attempt, current.fencing_token)
        ]
        assert ledger.repeats(scenario.url) == []
        assert ledger.refusals(scenario.url) == [
            ledger.Refusal('settle', REF, late.operation_key, late.attempt, late.fencing_token)
        ]
        await inv.check_no_stuck_run(app)
