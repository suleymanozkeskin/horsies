# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario MIX-02: the nightly ledger graph across the three seat kinds.

The graph `close_books` (wake-ups on isolated seats) has three nodes that start together and each stand at their gate:
`extract` (isolated child), `transform` (shared async seat) and `load` (a `def` body on a thread seat). `reconcile`
(isolated) waits for all three and reads their values. The first attempt of `transform` blocks the shared event loop
when the input asks for it (the blocked-loop event).
"""

from __future__ import annotations

import functools
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    GATED_BODY_TIMEOUT,
    LOSS_CODES,
    RETRY_DELAY,
    facts_of,
    mixed_worker,
    worker_app,
)

EXTRACT_GATE: Final = 'extract'
TRANSFORM_GATE: Final = 'transform'
LOAD_GATE: Final = 'load'
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
"""The deadline of the definition: far above the scenario's run time; the deadline event starts its run with a shorter
one."""
ROWS_EXTRACTED: Final = 120
ROWS_DROPPED: Final = 8
ROWS_LOADED_PER_ROW: Final = 1


@dataclass(frozen=True)
class Books:
    period: str
    block_seconds: float
    """Seconds that the first attempt of `transform` blocks the event loop; 0.0 for no block."""


@dataclass(frozen=True)
class ExtractIn:
    period: str


@dataclass(frozen=True)
class Extracted:
    period: str
    rows: int


@dataclass(frozen=True)
class TransformIn:
    period: str
    block_seconds: float


@dataclass(frozen=True)
class Transformed:
    period: str
    rows_dropped: int


@dataclass(frozen=True)
class LoadIn:
    period: str


@dataclass(frozen=True)
class Loaded:
    period: str
    per_row: int


@dataclass(frozen=True)
class ReconcileIn:
    period: str
    extracted: Extracted
    transformed: Transformed
    loaded: Loaded


@dataclass(frozen=True)
class Closed:
    period: str
    rows_kept: int


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    close_books: perennial.Graph[Books, Closed]
    extract_ledger: perennial.Task[ExtractIn, Extracted, None]
    transform_entries: perennial.Task[TransformIn, Transformed, None]
    load_warehouse: perennial.Task[LoadIn, Loaded, None]
    reconcile_books: perennial.Task[ReconcileIn, Closed, None]


@functools.cache
def program() -> Program:
    gated_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    transform_retry = perennial.Retry.fixed(
        max_attempts=2, delay=RETRY_DELAY, on=(perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP, *LOSS_CODES)
    )

    @perennial.task('mix02_extract_ledger', execution=perennial.Execution.ISOLATED, timeout=GATED_BODY_TIMEOUT, retry=gated_retry)
    async def extract_ledger(attempt: perennial.AsyncAttempt, value: ExtractIn) -> perennial.TaskResult[Extracted]:
        await ledger.record_start_async('extract', value.period, facts_of(attempt))
        closed = await ledger.wait_gate_async(EXTRACT_GATE)
        if closed is not None:
            raise RuntimeError(f'extract {value.period}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('extract', value.period, facts_of(attempt))
        return perennial.Ok(Extracted(period=value.period, rows=ROWS_EXTRACTED))

    @perennial.task(
        'mix02_transform_entries', execution=perennial.Execution.SHARED, timeout=GATED_BODY_TIMEOUT, retry=transform_retry
    )
    async def transform_entries(attempt: perennial.AsyncAttempt, value: TransformIn) -> perennial.TaskResult[Transformed]:
        await ledger.record_start_async('transform', value.period, facts_of(attempt))
        if attempt.number == 1 and value.block_seconds > 0:
            time.sleep(value.block_seconds)  # blocks the event loop of the shared child on purpose  # noqa: ASYNC251 -- the program under test blocks the loop on purpose
        closed = await ledger.wait_gate_async(TRANSFORM_GATE)
        if closed is not None:
            raise RuntimeError(f'transform {value.period}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('transform', value.period, facts_of(attempt))
        return perennial.Ok(Transformed(period=value.period, rows_dropped=ROWS_DROPPED))

    @perennial.task('mix02_load_warehouse', execution=perennial.Execution.SHARED, timeout=GATED_BODY_TIMEOUT, retry=gated_retry)
    def load_warehouse(attempt: perennial.Attempt, value: LoadIn) -> perennial.TaskResult[Loaded]:
        ledger.record_start('load', value.period, facts_of(attempt))
        closed = ledger.wait_gate(LOAD_GATE)
        if closed is not None:
            raise RuntimeError(f'load {value.period}: the gate {closed.gate} was never opened')
        ledger.apply_effect('load', value.period, facts_of(attempt))
        return perennial.Ok(Loaded(period=value.period, per_row=ROWS_LOADED_PER_ROW))

    @perennial.task('mix02_reconcile_books', execution=perennial.Execution.ISOLATED, timeout=BODY_TIMEOUT)
    async def reconcile_books(attempt: perennial.AsyncAttempt, value: ReconcileIn) -> perennial.TaskResult[Closed]:
        await ledger.record_start_async('reconcile', value.period, facts_of(attempt))
        await ledger.apply_effect_async('reconcile', value.period, facts_of(attempt))
        kept = (value.extracted.rows - value.transformed.rows_dropped) * value.loaded.per_row
        return perennial.Ok(Closed(period=value.period, rows_kept=kept))

    @perennial.graph(
        'mix02_close_books', version=1, execution=perennial.Execution.ISOLATED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Books(period='check', block_seconds=0.0),),
    )
    def close_books(g: perennial.GraphBuilder, books: Books) -> perennial.GraphEnd[Closed]:
        extract = g.task('extract', extract_ledger, ExtractIn(period=books.period))
        transform = g.task(
            'transform', transform_entries, TransformIn(period=books.period, block_seconds=books.block_seconds)
        )
        load = g.task('load', load_warehouse, LoadIn(period=books.period))
        reconcile = g.task(
            'reconcile', reconcile_books,
            ReconcileIn(
                period=books.period, extracted=extract.value(), transformed=transform.value(), loaded=load.value()
            ),
            waits_for=perennial.AllOf(extract, transform, load),
        )
        return g.end(output=reconcile, completes_when=perennial.AllOf(reconcile))

    definitions = perennial.Definitions(
        tasks=(extract_ledger, transform_entries, load_warehouse, reconcile_books), workflows=(close_books,)
    )
    return Program(
        definitions=definitions, close_books=close_books, extract_ledger=extract_ledger,
        transform_entries=transform_entries, load_warehouse=load_warehouse, reconcile_books=reconcile_books,
    )


ISOLATED_PROCESSES: Final = 3
SEATS_PER_SHARED_PROCESS: Final = 4


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app`: the worker app of the program (locator `tests.e2e.scenarios.programs.books:app`)."""
    if name == 'app':
        worker = mixed_worker('mix02', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
        return worker_app(program().definitions, worker)
    raise AttributeError(name)
