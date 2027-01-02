# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-04: price watch.

Durable function `price_watch(sku)` records the time (`ctx.now`), an id (`ctx.new_id`) and a band (`ctx.record`; the
recorded function gives another band at each call and writes each call to the ledger), publishes `WATCH` 1, sends the
task `quote_feed` (it publishes `QUOTE` 1, 2, 3; 2 and 3 after the gate `quote_go_<n>`),
waits for each change of `QUOTE` (`ChangeOf.published`, with the token of the one before), starts the durable `peer`
(a 2 s sleep) and waits for its state and then its end, runs the inline step `persist` with the recorded values (it
stands at the gate `persist`; a lost try is repeated by the body), and publishes `WATCH` 2.

A run of `price_watch` with `oversize=True` publishes a value over the cluster's stored-value limit instead.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.price_watch:app_<mode>`).
"""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Final
from uuid import UUID

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    CLAIM_LEASE,
    GATED_BODY_TIMEOUT,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    Mode,
    facts_of,
    worker_app,
)

BAND_BASE: Final = 100
"""The band of a sku is `BAND_BASE`, plus the length of the sku, plus the number of the call that computed it."""
QUOTE_COUNT: Final = 3
PEER_SLEEP: Final = timedelta(seconds=2)
WAIT_WINDOW: Final = timedelta(minutes=10)
"""The until bound of every change wait: far above the scenario's run time, so only a change ends a wait."""
PERSIST_GATE: Final = 'persist'
INLINE_GATED_TIMEOUT: Final = timedelta(seconds=45)
"""The timeout of the inline step that waits at a gate: below the 60 s wake-up time limit (a configuration rule), far
above the seconds that the harness takes to place a kill."""
PERSIST_TRIES: Final = 2
"""The tries of `persist` that the body makes: the scenario kills one worker, which loses one try."""
STORED_VALUE_LIMIT_BYTES: Final = 64 * 1024
"""The stored-value limit that the workers register for the cluster."""
OVERSIZE_CHARS: Final = STORED_VALUE_LIMIT_BYTES + 1_024
"""Characters (one byte each) of the published value of the oversize run: over the limit."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
ISOLATED_PROCESSES: Final = 3
SEATS_PER_SHARED_PROCESS: Final = 6

WATCH: Final = perennial.PublishedValue('dur04_watch', int)
QUOTE: Final = perennial.PublishedValue('dur04_quote', int)
BULK: Final = perennial.PublishedValue('dur04_bulk', str)


def quote_gate(number: int) -> str:
    """The gate that the feed waits at before it publishes quote `number` (2 and 3)."""
    return f'quote_go_{number}'


@dataclass(frozen=True)
class WatchIn:
    sku: str
    oversize: bool


@dataclass(frozen=True)
class QuoteIn:
    sku: str


@dataclass(frozen=True)
class QuotesDone:
    sku: str


@dataclass(frozen=True)
class PeerIn:
    sku: str


@dataclass(frozen=True)
class PeerOut:
    sku: str


@dataclass(frozen=True)
class PersistIn:
    sku: str
    t0: datetime
    ref: UUID
    band: int


@dataclass(frozen=True)
class Persisted:
    sku: str


@dataclass(frozen=True)
class Watch:
    sku: str
    t0: datetime
    ref: UUID
    band: int
    quotes: tuple[int, ...]
    peer: PeerOut


def args_key(value: PersistIn) -> str:
    """The ledger key that names the values one try of `persist` received."""
    return f'{value.t0.isoformat()}|{value.ref}|{value.band}'


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    price_watch: perennial.DurableFunction[WatchIn, Watch, Any]
    peer: perennial.DurableFunction[PeerIn, PeerOut, Any]
    quote_feed: perennial.Task[QuoteIn, QuotesDone, Any]
    persist: perennial.Task[PersistIn, Persisted, Any]


RECORDED_CALL: Final = ledger.AttemptFacts(operation_key='recorded-function', attempt=0, fencing_token=0)
"""The ledger facts of a call of the recorded function: it runs in the durable body, not in an attempt."""


def compute_band(sku: str) -> int:
    """The recorded function of the band. The ledger row counts its calls, and the band carries the number of its call:
    a replay that calls it again, instead of reading the record, changes both. (The write is the test's instrument: the
    recorded function of an app does no I/O.)"""
    return BAND_BASE + len(sku) + ledger.record_counted_start('band', sku, RECORDED_CALL)


def _persist(facts: ledger.AttemptFacts, value: PersistIn) -> perennial.TaskResult[Persisted]:
    ledger.record_start('persist_args', args_key(value), facts)
    ledger.record_start('persist', value.sku, facts)
    closed = ledger.wait_gate(PERSIST_GATE)
    if closed is not None:
        raise RuntimeError(f'persist {value.sku}: the gate {closed.gate} was never opened')
    ledger.apply_effect('persist', value.sku, facts)
    return perennial.Ok(Persisted(sku=value.sku))


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    shared = perennial.Execution.SHARED

    @perennial.task('dur04_quote_feed', execution=execution, timeout=GATED_BODY_TIMEOUT, published=(QUOTE,))
    async def quote_feed(attempt: perennial.AsyncAttempt, value: QuoteIn) -> perennial.TaskResult[QuotesDone]:
        for number in range(1, QUOTE_COUNT + 1):
            if number > 1:
                closed = await ledger.wait_gate_async(quote_gate(number))
                if closed is not None:
                    raise RuntimeError(f'quote_feed {value.sku}: the gate {closed.gate} was never opened')
            await attempt.publish(QUOTE, number)
            await ledger.record_start_async('quotes', f'{value.sku}-{number}', facts_of(attempt))
            await ledger.apply_effect_async('quotes', f'{value.sku}-{number}', facts_of(attempt))
        return perennial.Ok(QuotesDone(sku=value.sku))

    @perennial.task('dur04_persist', execution=shared, timeout=INLINE_GATED_TIMEOUT)
    async def persist(attempt: perennial.AsyncAttempt, value: PersistIn) -> perennial.TaskResult[Persisted]:
        return await asyncio.to_thread(_persist, facts_of(attempt), value)

    @perennial.durable_function('dur04_peer', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def peer(ctx: perennial.AsyncWorkflowContext, value: PeerIn) -> perennial.WorkflowResult[PeerOut]:
        await ctx.sleep(PEER_SLEEP)
        return perennial.Ok(PeerOut(sku=value.sku))

    @perennial.durable_function(
        'dur04_price_watch', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        published=(WATCH, BULK), other_targets=(quote_feed, peer),
    )
    async def price_watch(ctx: perennial.AsyncWorkflowContext, value: WatchIn) -> perennial.WorkflowResult[Watch]:
        t0 = await ctx.now()
        ref = await ctx.new_id()
        match await ctx.record(lambda: compute_band(value.sku)):
            case perennial.Ok(band):
                pass
            case perennial.Err() as refused:
                raise AssertionError(f'record refused: {refused}')
        await ctx.publish(WATCH, 1)
        if value.oversize:
            await ctx.publish(BULK, 'x' * OVERSIZE_CHARS)
            return perennial.Ok(Watch(sku=value.sku, t0=t0, ref=ref, band=band, quotes=(), peer=PeerOut(sku=value.sku)))
        match await ctx.send(quote_feed, QuoteIn(sku=value.sku)):
            case perennial.Sent(feed):
                pass
            case other_send:
                raise AssertionError(f'send refused: {other_send}')
        quotes: list[int] = []
        token: perennial.ChangeToken | None = None
        for _ in range(QUOTE_COUNT):
            match await ctx.wait(perennial.ChangeOf.published(feed, QUOTE, after=token), until=WAIT_WINDOW):
                case perennial.Seen(quote, seen_token):
                    quotes.append(quote)
                    token = seen_token
                case other_change:
                    raise AssertionError(f'quote change wait gave {other_change}')
        match await ctx.start(peer, PeerIn(sku=value.sku)):
            case perennial.Started(peer_run):
                pass
            case other_start:
                raise AssertionError(f'start refused: {other_start}')
        match await ctx.wait(perennial.ChangeOf.state(peer_run), until=WAIT_WINDOW):
            case perennial.Seen():
                pass
            case other_state:
                raise AssertionError(f'state wait gave {other_state}')
        match await ctx.wait(perennial.ChangeOf.end(peer_run), until=WAIT_WINDOW):
            case perennial.Completed(peer_out):
                pass
            case perennial.NotCompleted() as peer_failed:
                return peer_failed
            case other_end:
                raise AssertionError(f'end wait gave {other_end}')
        persist_input = PersistIn(sku=value.sku, t0=t0, ref=ref, band=band)
        outcome = await ctx.run_inline_step(persist, persist_input)
        for _ in range(PERSIST_TRIES - 1):
            match outcome:
                case perennial.Completed():
                    break
                case perennial.NotCompleted():
                    outcome = await ctx.run_inline_step(persist, persist_input)
        match outcome:
            case perennial.Completed():
                pass
            case perennial.NotCompleted() as persist_failed:
                return persist_failed
        await ctx.publish(WATCH, 2)
        return perennial.Ok(Watch(sku=value.sku, t0=t0, ref=ref, band=band, quotes=tuple(quotes), peer=peer_out))

    definitions = perennial.Definitions(
        tasks=(quote_feed, persist),
        workflows=(price_watch, peer),
        cluster=perennial.Cluster(stored_value_limit=perennial.StoredValueLimit.at_most_bytes(STORED_VALUE_LIMIT_BYTES)),
    )
    return Program(
        mode=mode, definitions=definitions, price_watch=price_watch, peer=peer, quote_feed=quote_feed, persist=persist
    )


def _worker(name: str) -> perennial.Worker:
    return perennial.Worker(
        name,
        isolated=perennial.IsolatedProcesses(count=ISOLATED_PROCESSES),
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=MAX_DRAIN_TIME),
        shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=MAX_DRAIN_TIME),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    return worker_app(program(mode).definitions, _worker(f'dur04-{mode.value}'))


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode. Modes: isolated, shared_async."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
