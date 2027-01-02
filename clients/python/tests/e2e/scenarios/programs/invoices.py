# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario GRF-01: invoice graphs.

Three graphs of tasks, all built from their input:
- `invoice_dag`: a chain of three nodes (fetch, validate, enrich); a fan-out of four lines from enrich; a diamond
  (left and right from line_a into the join node merge, which reads both values); a three-level DAG (l1_x and l1_y
  into l2, and l2 and merge into l3); a node that raises (bad_tax) whose dependents post_tax and ledger_tax are
  skipped one after the other; a node that exhausts three attempts of its declared error (rate_lookup); and a node
  `review` that reads the value and the outcome of merge, the outcomes of the two failed nodes through `.ended()`,
  and the outcome of the skipped ledger_tax. The graph ends COMPLETED: its end join needs l3 and review only.
- `solo_graph`: one node.
- `failing_chain`: c1, then c2 that raises, then c3 and c4 that are skipped; its end join needs c4, so the run ends
  FAILED with EndJoinNotMet.

Every task body records its start and its effect in the ledger under `<invoice id>:<node>`. The node `fetch` waits at
the gate `invoice`, so a reader can see the graph open with its later nodes not yet started.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.invoices:app_<mode>`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial

import perennial.sets
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    GATED_BODY_TIMEOUT,
    RETRY_DELAY,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)

INVOICE_GATE: Final = 'invoice'
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
RATE_ATTEMPTS: Final = 3
"""The attempts of rate_lookup: the retry budget that the scenario exhausts (the spec of the catalog entry)."""
ISOLATED_PROCESSES: Final = 4
SEATS_PER_SHARED_PROCESS: Final = 8

RATE_BUSY: Final = 'RATE_BUSY'


class RateBusy(perennial.Error, code=RATE_BUSY):
    invoice_id: str


@dataclass(frozen=True)
class InvoiceIn:
    invoice_id: str


@dataclass(frozen=True)
class ScalarIn:
    """A node with one upstream value (`parent`, bound from a node or given as the literal 0)."""

    invoice_id: str
    label: str
    base: int
    parent: int
    gated: bool


@dataclass(frozen=True)
class PairIn:
    """A node with two upstream values, each bound with `.value()` from its own node."""

    invoice_id: str
    label: str
    base: int
    left: int
    right: int


@dataclass(frozen=True)
class ManyIn:
    """A node with a list of upstream values, bound with `values_of`."""

    invoice_id: str
    label: str
    base: int
    upstream: tuple[int, ...]


@dataclass(frozen=True)
class ReviewIn:
    invoice_id: str
    merge_value: int
    merge_outcome: perennial.sets.NodeOutcome[int, RateBusy]
    failed: tuple[perennial.sets.NodeOutcome[int, RateBusy], ...]
    tax_chain: perennial.sets.NodeOutcome[int, RateBusy]


@dataclass(frozen=True)
class ReviewReport:
    invoice_id: str
    merge_value: int
    merge_completed: bool
    failed: tuple[str, ...]
    tax_chain: str


def end_label(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The code of a node outcome as the review reports it."""
    match outcome:
        case perennial.Completed():
            return 'COMPLETED'
        case RateBusy():
            return RATE_BUSY
        case perennial.NotCompleted(reason=reason):
            return str(reason.code)
        case _:
            return f'UNEXPECTED {type(outcome).__name__}'


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    invoice_dag: perennial.Graph[InvoiceIn, ReviewReport]
    solo_graph: perennial.Graph[InvoiceIn, int]
    failing_chain: perennial.Graph[InvoiceIn, int]
    chain_step: perennial.Task[ScalarIn, int, Any]
    pair_step: perennial.Task[PairIn, int, Any]
    many_step: perennial.Task[ManyIn, int, Any]
    tax_raiser: perennial.Task[ScalarIn, int, Any]
    rate_lookup: perennial.Task[ScalarIn, int, Any]
    review_task: perennial.Task[ReviewIn, ReviewReport, Any]


def key_of(invoice_id: str, label: str) -> str:
    return f'{invoice_id}:{label}'


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    rate_retry = perennial.Retry.fixed(max_attempts=RATE_ATTEMPTS, delay=RETRY_DELAY, on=(RateBusy,))

    @perennial.task('grf01_chain_step', execution=execution, timeout=GATED_BODY_TIMEOUT)
    async def chain_step(attempt: perennial.AsyncAttempt, value: ScalarIn) -> perennial.TaskResult[int, RateBusy]:
        key = key_of(value.invoice_id, value.label)
        await ledger.record_start_async('node', key, facts_of(attempt))
        if value.gated:
            closed = await ledger.wait_gate_async(INVOICE_GATE)
            if closed is not None:
                raise RuntimeError(f'node {key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('node', key, facts_of(attempt))
        return perennial.Ok(value.base + value.parent)

    @perennial.task('grf01_pair_step', execution=execution, timeout=BODY_TIMEOUT)
    async def pair_step(attempt: perennial.AsyncAttempt, value: PairIn) -> perennial.TaskResult[int, RateBusy]:
        key = key_of(value.invoice_id, value.label)
        await ledger.record_start_async('node', key, facts_of(attempt))
        await ledger.apply_effect_async('node', key, facts_of(attempt))
        return perennial.Ok(value.base + value.left + value.right)

    @perennial.task('grf01_many_step', execution=execution, timeout=BODY_TIMEOUT)
    async def many_step(attempt: perennial.AsyncAttempt, value: ManyIn) -> perennial.TaskResult[int, RateBusy]:
        key = key_of(value.invoice_id, value.label)
        await ledger.record_start_async('node', key, facts_of(attempt))
        await ledger.apply_effect_async('node', key, facts_of(attempt))
        return perennial.Ok(value.base + sum(value.upstream))

    @perennial.task('grf01_tax_raiser', execution=execution, timeout=BODY_TIMEOUT)
    async def tax_raiser(attempt: perennial.AsyncAttempt, value: ScalarIn) -> perennial.TaskResult[int, RateBusy]:
        await ledger.record_start_async('node', key_of(value.invoice_id, value.label), facts_of(attempt))
        raise RuntimeError(f'tax service refused {value.invoice_id}')

    @perennial.task('grf01_rate_lookup', execution=execution, timeout=BODY_TIMEOUT, retry=rate_retry)
    async def rate_lookup(attempt: perennial.AsyncAttempt, value: ScalarIn) -> perennial.TaskResult[int, RateBusy]:
        await ledger.record_start_async('node', key_of(value.invoice_id, value.label), facts_of(attempt))
        return perennial.Err(RateBusy(invoice_id=value.invoice_id))

    @perennial.task('grf01_review', execution=execution, timeout=BODY_TIMEOUT)
    async def review_task(attempt: perennial.AsyncAttempt, value: ReviewIn) -> perennial.TaskResult[ReviewReport, RateBusy]:
        key = key_of(value.invoice_id, 'review')
        await ledger.record_start_async('node', key, facts_of(attempt))
        await ledger.apply_effect_async('node', key, facts_of(attempt))
        return perennial.Ok(
            ReviewReport(
                invoice_id=value.invoice_id,
                merge_value=value.merge_value,
                merge_completed=isinstance(value.merge_outcome, perennial.Completed),
                failed=tuple(end_label(o) for o in value.failed),
                tax_chain=end_label(value.tax_chain),
            )
        )

    def scalar(
        value: InvoiceIn, label: str, base: int, parent: int, *, gated: bool = False
    ) -> ScalarIn:
        return ScalarIn(invoice_id=value.invoice_id, label=label, base=base, parent=parent, gated=gated)

    @perennial.graph(
        'grf01_invoice_dag', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(InvoiceIn(invoice_id='check'),),
    )
    def invoice_dag(g: perennial.GraphBuilder, value: InvoiceIn) -> perennial.GraphEnd[ReviewReport]:
        inv = value.invoice_id
        # A chain of three.
        fetch = g.task('fetch', chain_step, scalar(value, 'fetch', 1, 0, gated=True))
        validate = g.task('validate', chain_step, scalar(value, 'validate', 10, fetch.value()), waits_for=perennial.AllOf(fetch))
        enrich = g.task('enrich', chain_step, scalar(value, 'enrich', 100, validate.value()), waits_for=perennial.AllOf(validate))
        # A fan-out of four from the end of the chain.
        line_a, line_b, line_c, line_d = (
            g.task(f'line_{name}', chain_step, scalar(value, f'line_{name}', base, enrich.value()), waits_for=perennial.AllOf(enrich))
            for name, base in (('a', 1000), ('b', 2000), ('c', 3000), ('d', 4000))
        )
        # A diamond: left and right from line_a, joined by merge, which reads both values.
        left = g.task('left', chain_step, scalar(value, 'left', 5, line_a.value()), waits_for=perennial.AllOf(line_a))
        right = g.task('right', chain_step, scalar(value, 'right', 6, line_a.value()), waits_for=perennial.AllOf(line_a))
        merge = g.task(
            'merge', pair_step, PairIn(invoice_id=inv, label='merge', base=7, left=left.value(), right=right.value()),
            waits_for=perennial.AllOf(left, right),
        )
        # A three-level DAG: l1_x and l1_y into l2; l2 and merge into l3.
        l1_x = g.task('l1_x', chain_step, scalar(value, 'l1_x', 20, line_b.value()), waits_for=perennial.AllOf(line_b))
        l1_y = g.task('l1_y', chain_step, scalar(value, 'l1_y', 30, line_c.value()), waits_for=perennial.AllOf(line_c))
        l2 = g.task(
            'l2', many_step, ManyIn(invoice_id=inv, label='l2', base=40, upstream=perennial.values_of([l1_x, l1_y])),
            waits_for=perennial.AllOf(l1_x, l1_y),
        )
        l3 = g.task(
            'l3', pair_step, PairIn(invoice_id=inv, label='l3', base=50, left=l2.value(), right=merge.value()),
            waits_for=perennial.AllOf(l2, merge),
        )
        # A node that raises, and two nodes after it that are skipped one after the other.
        bad_tax = g.task('bad_tax', tax_raiser, scalar(value, 'bad_tax', 0, line_d.value()), waits_for=perennial.AllOf(line_d))
        post_tax = g.task('post_tax', chain_step, scalar(value, 'post_tax', 0, bad_tax.value()), waits_for=perennial.AllOf(bad_tax))
        ledger_tax = g.task(
            'ledger_tax', chain_step, scalar(value, 'ledger_tax', 0, post_tax.value()), waits_for=perennial.AllOf(post_tax)
        )
        # A node that exhausts the attempts of its declared error.
        rate = g.task('rate_lookup', rate_lookup, scalar(value, 'rate_lookup', 0, enrich.value()), waits_for=perennial.AllOf(enrich))
        # The review reads a value and an outcome of one parent, and the outcomes of the failed and skipped nodes.
        review = g.task(
            'review', review_task,
            ReviewIn(
                invoice_id=inv, merge_value=merge.value(), merge_outcome=merge.outcome(),
                failed=perennial.outcomes_of([bad_tax, rate]), tax_chain=ledger_tax.outcome(),
            ),
            waits_for=perennial.AllOf(merge, bad_tax.ended(), rate.ended(), ledger_tax.ended()),
        )
        return g.end(output=review, completes_when=perennial.AllOf(l3, review))

    @perennial.graph(
        'grf01_solo_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(InvoiceIn(invoice_id='check'),),
    )
    def solo_graph(g: perennial.GraphBuilder, value: InvoiceIn) -> perennial.GraphEnd[int]:
        solo = g.task('solo', chain_step, scalar(value, 'solo', 7, 35))
        return g.end(output=solo, completes_when=perennial.AllOf(solo))

    @perennial.graph(
        'grf01_failing_chain', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(InvoiceIn(invoice_id='check'),),
    )
    def failing_chain(g: perennial.GraphBuilder, value: InvoiceIn) -> perennial.GraphEnd[int]:
        c1 = g.task('c1', chain_step, scalar(value, 'c1', 1, 0))
        c2 = g.task('c2', tax_raiser, scalar(value, 'c2', 0, c1.value()), waits_for=perennial.AllOf(c1))
        c3 = g.task('c3', chain_step, scalar(value, 'c3', 0, c2.value()), waits_for=perennial.AllOf(c2))
        c4 = g.task('c4', chain_step, scalar(value, 'c4', 0, c3.value()), waits_for=perennial.AllOf(c3))
        return g.end(output=c4, completes_when=perennial.AllOf(c4))

    definitions = perennial.Definitions(
        tasks=(chain_step, pair_step, many_step, tax_raiser, rate_lookup, review_task),
        workflows=(invoice_dag, solo_graph, failing_chain),
    )
    return Program(
        mode=mode, definitions=definitions, invoice_dag=invoice_dag, solo_graph=solo_graph, failing_chain=failing_chain,
        chain_step=chain_step, pair_step=pair_step, many_step=many_step, tax_raiser=tax_raiser, rate_lookup=rate_lookup,
        review_task=review_task,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'grf01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app. Modes: isolated, shared_async."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
