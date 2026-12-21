# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-03: bulk re-pricing.

Durable function `reprice` starts one queued step `price_sku` per sku (40) under the run limit `dur03_pricing`
(4 open runs, `WhenFull.WAIT`, counted per creating run), collects them with `wait_all_list`, then starts 5 `probe`
steps, waits with `wait_first` until 2 have completed and stops the other 3 with `stop_steps`.

The first `GATED_SKUS` price bodies stand at the gate `price`; the probes of the first `PROBES_NEEDED` regions complete
at once, the others stand at the gate `probe_hold` (never opened: only a stop ends them).

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.repricing:app_<mode>`).
"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    GATED_BODY_TIMEOUT,
    LOSS_CODES,
    RETRY_DELAY,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)

LIMIT_NAME: Final = 'dur03_pricing'
LIMIT_MAX_OPEN: Final = 4
SKU_COUNT: Final = 40
GATED_SKUS: Final = 8
"""The skus below this number stand at the gate `price`, so the four places of the limit are all held while the
scenario kills a worker."""
PRICE_GATE: Final = 'price'
PROBE_HOLD_GATE: Final = 'probe_hold'
PROBE_REGIONS: Final = 5
PROBES_NEEDED: Final = 2
"""How many probes must complete before the program stops the others."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
WAIT_WINDOW: Final = timedelta(minutes=10)
"""The until bound of the probe waits: far above the run time of the scenario, so only a probe's end ends a wait."""
ISOLATED_PROCESSES: Final = 4
SEATS_PER_SHARED_PROCESS: Final = 8

LIMIT: Final = horsies.RunLimit(LIMIT_NAME, initial_max_open=LIMIT_MAX_OPEN, when_full=horsies.WhenFull.WAIT)


@dataclass(frozen=True)
class PriceIn:
    sku: int
    gated: bool


@dataclass(frozen=True)
class Price:
    sku: int


@dataclass(frozen=True)
class ProbeIn:
    region: int
    hold: bool


@dataclass(frozen=True)
class Probe:
    region: int


@dataclass(frozen=True)
class RepriceIn:
    skus: int
    gated: int


@dataclass(frozen=True)
class Repriced:
    count: int
    probes: int
    stopped: int


def _stop_requested(attempt: horsies.Attempt | horsies.AsyncAttempt) -> bool:
    return isinstance(attempt.stop_request(), horsies.StopRequested)


def _price(facts: ledger.AttemptFacts, value: PriceIn) -> horsies.TaskResult[Price]:
    ledger.record_start('price', str(value.sku), facts)
    if value.gated:
        closed = ledger.wait_gate(PRICE_GATE)
        if closed is not None:
            raise RuntimeError(f'price {value.sku}: the gate {closed.gate} was never opened')
    ledger.apply_effect('price', str(value.sku), facts)
    return horsies.Ok(Price(sku=value.sku))


def _probe(
    facts: ledger.AttemptFacts, value: ProbeIn, stop_requested: Callable[[], bool]
) -> horsies.TaskResult[Probe]:
    ledger.record_start('probe', str(value.region), facts)
    if value.hold:
        closed = ledger.wait_gate_or_stop(PROBE_HOLD_GATE, stop_requested)
        match closed:
            case ledger.GateStopped():
                return horsies.Ok(Probe(region=value.region))
            case ledger.GateTimedOut():
                raise RuntimeError(f'probe {value.region}: the gate {closed.gate} was never opened')
            case None:
                pass
    ledger.apply_effect('probe', str(value.region), facts)
    return horsies.Ok(Probe(region=value.region))


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    reprice: horsies.DurableFunction[RepriceIn, Repriced, Any]
    price_sku: horsies.Task[PriceIn, Price, Any]
    probe: horsies.Task[ProbeIn, Probe, Any]


def _answer_index(answer: object) -> int:  # SAFETY: `answer` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The position of the member that a `wait_first` answer names (First is 0, Second is 1, ...)."""
    for index, kind in enumerate(
        (horsies.First, horsies.Second, horsies.Third, horsies.Fourth, horsies.Fifth, horsies.Sixth)
    ):
        if isinstance(answer, kind):
            return index
    raise AssertionError(f'a wait_first answer that names no member: {answer}')


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    price_retry = horsies.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    per_creating_run = LIMIT.per_creating_run()

    if mode.blocking:

        @horsies.task('dur03_price_sku', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=price_retry, run_limit=per_creating_run)
        def price_sku(attempt: horsies.Attempt, value: PriceIn) -> horsies.TaskResult[Price]:
            return _price(facts_of(attempt), value)

        @horsies.task('dur03_probe', execution=execution, timeout=GATED_BODY_TIMEOUT)
        def probe(attempt: horsies.Attempt, value: ProbeIn) -> horsies.TaskResult[Probe]:
            return _probe(facts_of(attempt), value, lambda: _stop_requested(attempt))

    else:

        @horsies.task('dur03_price_sku', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=price_retry, run_limit=per_creating_run)
        async def price_sku(attempt: horsies.AsyncAttempt, value: PriceIn) -> horsies.TaskResult[Price]:
            return await asyncio.to_thread(_price, facts_of(attempt), value)

        @horsies.task('dur03_probe', execution=execution, timeout=GATED_BODY_TIMEOUT)
        async def probe(attempt: horsies.AsyncAttempt, value: ProbeIn) -> horsies.TaskResult[Probe]:
            return await asyncio.to_thread(_probe, facts_of(attempt), value, lambda: _stop_requested(attempt))

    if mode.blocking:

        @horsies.durable_function('dur03_reprice', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
        def reprice(ctx: horsies.WorkflowContext, value: RepriceIn) -> horsies.WorkflowResult[Repriced]:
            priced = [ctx.start_step(price_sku, PriceIn(sku=n, gated=n < value.gated)) for n in range(value.skus)]
            match ctx.wait_all_list(priced):
                case tuple() as outcomes:
                    for outcome in outcomes:
                        if not isinstance(outcome, horsies.Completed):
                            return outcome
                case other:
                    raise AssertionError(f'wait_all_list gave {other}')
            open_probes = [
                ctx.start_step(probe, ProbeIn(region=region, hold=region >= PROBES_NEEDED)) for region in range(PROBE_REGIONS)
            ]
            completed = 0
            while completed < PROBES_NEEDED:
                answer = ctx.wait_first(*open_probes, until=WAIT_WINDOW)
                if isinstance(answer, horsies.TimeReached):
                    raise AssertionError('no probe ended within the wait window')
                index = _answer_index(answer)
                if isinstance(answer.value, horsies.Completed):
                    completed += 1
                open_probes.pop(index)
            ctx.stop_steps(*open_probes)
            return horsies.Ok(Repriced(count=value.skus, probes=completed, stopped=len(open_probes)))

    else:

        @horsies.durable_function('dur03_reprice', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
        async def reprice(ctx: horsies.AsyncWorkflowContext, value: RepriceIn) -> horsies.WorkflowResult[Repriced]:
            priced = [await ctx.start_step(price_sku, PriceIn(sku=n, gated=n < value.gated)) for n in range(value.skus)]
            match await ctx.wait_all_list(priced):
                case tuple() as outcomes:
                    for outcome in outcomes:
                        if not isinstance(outcome, horsies.Completed):
                            return outcome
                case other:
                    raise AssertionError(f'wait_all_list gave {other}')
            open_probes = [
                await ctx.start_step(probe, ProbeIn(region=region, hold=region >= PROBES_NEEDED))
                for region in range(PROBE_REGIONS)
            ]
            completed = 0
            while completed < PROBES_NEEDED:
                answer = await ctx.wait_first(*open_probes, until=WAIT_WINDOW)
                if isinstance(answer, horsies.TimeReached):
                    raise AssertionError('no probe ended within the wait window')
                index = _answer_index(answer)
                if isinstance(answer.value, horsies.Completed):
                    completed += 1
                open_probes.pop(index)
            await ctx.stop_steps(*open_probes)
            return horsies.Ok(Repriced(count=value.skus, probes=completed, stopped=len(open_probes)))

    definitions = horsies.Definitions(tasks=(price_sku, probe), workflows=(reprice,))
    return Program(mode=mode, definitions=definitions, reprice=reprice, price_sku=price_sku, probe=probe)


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'dur03-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
