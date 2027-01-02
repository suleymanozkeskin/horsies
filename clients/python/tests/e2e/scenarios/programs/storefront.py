# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario TXN-02: the storefront on its own database, relayed by poll and by LISTEN.

The definitions: the durable function `checkout` runs the step `checkout_step` and returns `Done`; the durable
function `cart_session` waits for one `GoSignal` of its cart and returns its note; the task `email` records the
effect `email`. Every body writes its ledger effect under the cart id.

`program()` builds the definitions once. `app_poll` is the worker app whose relay of the `sales` app database polls
every 200 ms; `app_listen` is the worker app whose relay listens on the database URL; `app_listen_on_session_url` is the
worker app whose relay listens on the URL in `PERENNIAL_APP_DATABASE_SESSION_URL`. Each reads the app database URL from
`PERENNIAL_APP_DATABASE_URL` and the Perennial database URL from `DATABASE_URL`.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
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
from tests import environment

SALES_DATABASE: Final = 'sales'
SESSION_WINDOW: Final = timedelta(minutes=5)
"""The bound of the signal wait of a cart session: far above the scenario, so only its signal ends the wait."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
APP_DATABASE_URL_VARIABLE: Final = 'PERENNIAL_APP_DATABASE_URL'
SESSION_URL_VARIABLE: Final = 'PERENNIAL_APP_DATABASE_SESSION_URL'
POLL_EVERY: Final = timedelta(milliseconds=200)
"""The poll interval of the `app_poll` worker profile."""


@dataclass(frozen=True)
class CartRef:
    cart_id: str


@dataclass(frozen=True)
class Done:
    effect: str
    cart_id: str


@perennial.signal('txn02_go', buffer_limit=2, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class GoSignal(perennial.Signal):
    note: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    checkout: perennial.DurableFunction[CartRef, Done, Any]
    cart_session: perennial.DurableFunction[CartRef, str, Any]
    checkout_step: perennial.Task[CartRef, Done, Any]
    email: perennial.Task[CartRef, Done, Any]


@functools.cache
def program() -> Program:
    @perennial.task('txn02_checkout_step', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT)
    async def checkout_step(attempt: perennial.AsyncAttempt, value: CartRef) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('checkout_step', value.cart_id, facts_of(attempt))
        await ledger.apply_effect_async('checkout', value.cart_id, facts_of(attempt))
        return perennial.Ok(Done(effect='checkout', cart_id=value.cart_id))

    @perennial.task('txn02_email', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT)
    async def email(attempt: perennial.AsyncAttempt, value: CartRef) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('email', value.cart_id, facts_of(attempt))
        await ledger.apply_effect_async('email', value.cart_id, facts_of(attempt))
        return perennial.Ok(Done(effect='email', cart_id=value.cart_id))

    @perennial.durable_function(
        'txn02_checkout', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
    )
    async def checkout(ctx: perennial.AsyncWorkflowContext, value: CartRef) -> perennial.WorkflowResult[Done, Any]:
        match await ctx.run_step(checkout_step, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.durable_function(
        'txn02_cart_session',
        version=1,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        signals=(GoSignal,),
    )
    async def cart_session(ctx: perennial.AsyncWorkflowContext, value: CartRef) -> perennial.WorkflowResult[str, Any]:
        match await ctx.wait(GoSignal.arrival(match_key=value.cart_id), until=SESSION_WINDOW):
            case perennial.SignalReceived(payload=GoSignal(note=note)):
                return perennial.Ok(note)
            case perennial.TimeReached():
                raise RuntimeError(f'{value.cart_id}: no GoSignal within the bound')

    definitions = perennial.Definitions(tasks=(checkout_step, email), workflows=(checkout, cart_session))
    return Program(
        definitions=definitions,
        checkout=checkout,
        cart_session=cart_session,
        checkout_step=checkout_step,
        email=email,
    )


def app_databases_of_env(relay_wake: perennial.RelayWake) -> tuple[perennial.AppDatabase, ...]:
    """The `sales` app database when its URL is in `PERENNIAL_APP_DATABASE_URL`."""
    url = environment.optional_variable(APP_DATABASE_URL_VARIABLE)
    if not url:
        return ()
    return (perennial.AppDatabase(SALES_DATABASE, url=url, relay_wake=relay_wake),)


def _worker(name: str) -> perennial.Worker:
    return perennial.Worker(
        name,
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=MAX_DRAIN_TIME),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def _app(name: str, relay_wake: perennial.RelayWake) -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        program().definitions,
        database=perennial.Database(url=environment.required_variable('DATABASE_URL')),
        worker=_worker(name),
        app_databases=app_databases_of_env(relay_wake),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_poll':
            return _app('txn02-poll', perennial.RelayWake.poll(POLL_EVERY))
        case 'app_listen':
            return _app('txn02-listen', perennial.RelayWake.listen_on_database_url())
        case 'app_listen_on_session_url':
            session_url = environment.required_variable(SESSION_URL_VARIABLE)
            return _app('txn02-listen-session', perennial.RelayWake.listen_on_session_url(session_url))
        case _:
            raise AttributeError(name)
