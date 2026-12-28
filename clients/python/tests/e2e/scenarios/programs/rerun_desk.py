# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario TXN-03: the payout desk, a keyed task rerun through the outbox relay of an app database.

The task `pay_out(PayoutIn)` refuses with its declared error `PayoutRefused` on its first start for a payout ref and pays
on every later start (the ledger counts the starts). Each body writes the text of its origin into the ledger effect
`origin`, so the scenario reads how the relay made the run.

`app_poll` is the worker app whose relay of the `payouts` app database polls every 200 ms. It reads the app database URL
from `PERENNIAL_APP_DATABASE_URL` and the Perennial database URL from `DATABASE_URL`.
"""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    facts_of,
)

PAYOUTS_DATABASE: Final = 'payouts'
APP_DATABASE_URL_VARIABLE: Final = 'PERENNIAL_APP_DATABASE_URL'
POLL_EVERY: Final = timedelta(milliseconds=200)
"""The poll interval of the relay of the `payouts` app database."""
REFUSED_STARTS: Final = 1
"""The number of starts of one payout ref that end in `PayoutRefused`: the source run refuses, every later run pays."""


class PayoutRefused(perennial.Error, code='PAYOUT_REFUSED'):
    ref: str


@dataclass(frozen=True)
class PayoutIn:
    ref: str


@dataclass(frozen=True)
class Paid:
    ref: str


def _starts_before(ref: str) -> int:
    return len([start for start in ledger.body_starts(environment.required_variable(ledger.DATABASE_URL_VARIABLE), 'pay_out') if start.key == ref])


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    pay_out: perennial.Task[PayoutIn, Paid, PayoutRefused]


@functools.cache
def program() -> Program:
    @perennial.task('txn03_pay_out', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT)
    async def pay_out(attempt: perennial.AsyncAttempt, value: PayoutIn) -> perennial.TaskResult[Paid, PayoutRefused]:
        before = await asyncio.to_thread(_starts_before, value.ref)
        await ledger.record_start_async('pay_out', value.ref, facts_of(attempt))
        await ledger.apply_effect_async('origin', f'{value.ref}:{before}:{attempt.origin!r}', facts_of(attempt))
        if before < REFUSED_STARTS:
            return perennial.Err(PayoutRefused(ref=value.ref))
        await ledger.apply_effect_async('payout', value.ref, facts_of(attempt))
        return perennial.Ok(Paid(ref=value.ref))

    return Program(definitions=perennial.Definitions(tasks=(pay_out,)), pay_out=pay_out)


def app_databases_of_env() -> tuple[perennial.AppDatabase, ...]:
    """The `payouts` app database when its URL is in `PERENNIAL_APP_DATABASE_URL`."""
    url = environment.optional_variable(APP_DATABASE_URL_VARIABLE)
    if not url:
        return ()
    return (perennial.AppDatabase(PAYOUTS_DATABASE, url=url, relay_wake=perennial.RelayWake.poll(POLL_EVERY)),)


def _worker() -> perennial.Worker:
    return perennial.Worker(
        'txn03-poll',
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=MAX_DRAIN_TIME),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == 'app_poll':
        created = perennial.AsyncPerennial.create(
            program().definitions,
            database=perennial.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)),
            worker=_worker(),
            app_databases=app_databases_of_env(),
        )
        assert isinstance(created, perennial.Ok), created
        return created.value
    raise AttributeError(name)
