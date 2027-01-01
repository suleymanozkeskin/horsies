"""The transactions that each call makes on a live worker, counted exactly on the wire.

Each case names one kind of transaction of one call, and the least number that the promises of Perennial need for it. The
count is the difference between a run with 11 units and a run with 1 unit, divided by 10, so the start and the end of
the run are not in it. No case uses a time.

A claim takes every due entry that a seat is free for, so entries that become due together share one claim. The budget
of a claim round is therefore the most that a unit makes, and the count of every other kind is exact. The claim loop
also asks for everything once in each poll interval, by the clock: the budget of a window has room for these rounds.

A case with a `gap` is a known cost above its budget: a strict expected failure. The change that removes the cost makes
the case pass, the strict mark then fails the run, and the change removes the mark.

The feed order of a busy worker is started by a clock and has no exact count for each unit, so no case names it. A
notice drain follows each commit that owes a notice, and two commits close together can share one: its budget is an upper
bound too: one for each commit that owes a notice to a listener. A drain is no part of the
budget of the commits of the work: it does not wait for the disk. Of those commits only the claim does not wait either. Each feed order owes a notice of its own, and the clock starts one drain in each poll interval.
"""

from __future__ import annotations

import asyncio
import json
import pathlib
from collections.abc import Iterator
from dataclasses import dataclass
from enum import Enum
from typing import Any, Final

import pytest
from _pytest.mark.structures import ParameterSet

from tests.e2e.statement_costs.counting_proxy import statement_name
from tests.e2e.statement_costs.measure import SHORT, main

FEW: Final = 1
MANY: Final = 11
STEP_END_STATEMENT: Final = 'WITH iso AS MATERIALIZED (SELECT '
"""The begin of the statement that ends an inline step and commits by itself, with no BEGIN and no COMMIT around it
(`folded_end_success_sql` of the core). It is a write, so it is no read of the engine."""


class Kind(Enum):
    """A kind of transaction, recognised by its process and its statements."""

    CLAIM_ROUND = 'a claim statement of the worker'
    ATTEMPT_BEGIN = 'the begin of an attempt'
    ATTEMPT_END = 'the end of an attempt'
    WAKE_UP_BEGIN = 'the begin of a wake-up'
    ENGINE_COMMIT = 'a transaction of the engine that commits'
    STOP_CHECK = 'a transaction of the engine that writes nothing and rolls back'
    SIGNAL_READ = 'a read of one received signal'
    SINGLE_READ = 'another read of the engine in a transaction of its own'
    FEED_ORDER = 'a transaction that puts the feed in order'
    NOTICE_DRAIN = 'a transaction that sends the owed notices'
    STEP_COMMIT = 'a commit of the work itself: a claim, a begin, an end or a commit of the engine'

    def matches(self, process: str, statements: list[str]) -> bool:
        first, last = statements[0], statements[-1]
        text = ' '.join(statements)
        engine = process == 'child'
        alone = engine and len(statements) == 1
        match self:
            case Kind.CLAIM_ROUND:
                return process == 'parent' and first.startswith('WITH w AS MATERIALIZED ( SELECT worker_id')
            case Kind.ATTEMPT_BEGIN:
                return process == 'parent' and 'UPDATE perennial.perennial_attempt_queue e SET state = 3' in text
            case Kind.ATTEMPT_END:
                return process == 'parent' and 'FROM perennial.perennial_end_task_run_batch' in text
            case Kind.WAKE_UP_BEGIN:
                return process == 'parent' and first.startswith('SELECT begin_status, began_at, run_state')
            case Kind.ENGINE_COMMIT:
                # The commit of a transaction that owes permits is one message: the return of the permits, and COMMIT.
                of_one_statement = alone and first.startswith(STEP_END_STATEMENT)
                return engine and (last == 'COMMIT' or last.endswith('; COMMIT') or of_one_statement)
            case Kind.STOP_CHECK:
                return engine and last == 'ROLLBACK'
            case Kind.SIGNAL_READ:
                return alone and first.startswith('SELECT s.payload, s.match_key_text')
            case Kind.SINGLE_READ:
                others = (Kind.SIGNAL_READ, Kind.NOTICE_DRAIN, Kind.ENGINE_COMMIT)
                return alone and not any(other.matches(process, statements) for other in others)
            case Kind.STEP_COMMIT:
                parts = (Kind.CLAIM_ROUND, Kind.ATTEMPT_BEGIN, Kind.ATTEMPT_END, Kind.WAKE_UP_BEGIN, Kind.ENGINE_COMMIT)
                return any(part.matches(process, statements) for part in parts)
            case Kind.NOTICE_DRAIN:
                return 'perennial.perennial_send_owed_notices(' in first
            case Kind.FEED_ORDER:
                return process == 'parent' and 'perennial.perennial_feed_sequence(' in text


@dataclass(frozen=True)
class Case:
    """At most what one unit of `operation` needs: `budget` transactions of `kind`, because `reason`."""

    operation: str
    kind: Kind
    budget: int
    reason: str
    gap: str | None = None

    @property
    def name(self) -> str:
        return f'{self.operation}-{self.kind.name.lower()}'


CLAIM_GAP: Final = (
    'the loop claims again for a run that it forgot, for each seat budget, and for a doorbell that rang during its claim'
)
CLAIM_POLL_SECONDS: Final = 5.0
"""The interval at which the claim loop runs every claim turn (`CLAIM_POLL_INTERVAL` of the core)."""
CLAIMS_OF_A_FULL_ROUND: Final = 4
"""The attempts and the wake-ups, for each of the two seat budgets of the measured worker."""
READ_GAP: Final = 'a read has a transaction of its own: the look before a wake-up lingers'

CASES: Final = (
    Case('tasks', Kind.CLAIM_ROUND, 1, 'one task becomes due once'),
    Case('tasks', Kind.ATTEMPT_BEGIN, 1, 'an attempt begins before its body runs'),
    Case('tasks', Kind.ATTEMPT_END, 1, 'an attempt ends once'),
    Case('queued_steps', Kind.CLAIM_ROUND, 1, 'the step becomes due once, and its run keeps its claim'),
    Case('queued_steps', Kind.ATTEMPT_BEGIN, 1, 'an attempt begins before its body runs'),
    Case('queued_steps', Kind.ATTEMPT_END, 1, 'an attempt ends once'),
    Case(
        'queued_steps', Kind.ENGINE_COMMIT, 1, 'the record of an end and the start of the next step commit together',
    ),
    Case(
        'queued_steps', Kind.STOP_CHECK, 1,
        'the engine reads the end of the awaited step, and writes it in the transaction that starts the next step',
    ),
    Case('queued_steps', Kind.SINGLE_READ, 0, 'the transaction of the step can read what it needs', READ_GAP),
    Case('inline_steps', Kind.ENGINE_COMMIT, 2, 'the begin commits before the body, the end after it'),
    Case('inline_steps', Kind.STOP_CHECK, 0, 'the begin of a step checks the run under its lock'),
    Case('inline_steps', Kind.SINGLE_READ, 0, 'the transaction of the step reads what it needs'),
    Case('database_steps', Kind.ENGINE_COMMIT, 1, 'the work of the body and its record commit together'),
    Case('database_steps', Kind.STOP_CHECK, 0, 'the transaction of the step checks the run before the body'),
    Case('database_steps', Kind.SINGLE_READ, 0, 'the transaction of the step reads what it needs'),
    Case('records', Kind.ENGINE_COMMIT, 1, 'a value is recorded once'),
    Case('records', Kind.STOP_CHECK, 0, 'the record of the value checks the run under its lock'),
    Case('records', Kind.SINGLE_READ, 0, 'the transaction of the value reads what it needs'),
    Case('sends', Kind.STOP_CHECK, 0, 'the recorded send checks the run under its lock'),
    Case('one_run', Kind.CLAIM_ROUND, 1, 'a new run becomes due once'),
    Case('one_run', Kind.WAKE_UP_BEGIN, 1, 'a run that waits for nothing has one wake-up'),
    Case('one_run', Kind.SINGLE_READ, 0, 'the first transaction of the wake-up reads what the engine needs'),
    Case('children', Kind.CLAIM_ROUND, 1, 'the child becomes due once, and its parent keeps its claim'),
    Case('children', Kind.WAKE_UP_BEGIN, 1, 'the wake-up of the parent goes on when its child ends in the linger time'),
    Case('children', Kind.STOP_CHECK, 0, 'the start of a child checks the run under its lock'),
    Case('children', Kind.SINGLE_READ, 0, 'the transactions of the two runs can read what they need', READ_GAP),
    Case('chain', Kind.CLAIM_ROUND, 2, 'the task of a node becomes due once, and its end makes the graph due once', CLAIM_GAP),
    Case('chain', Kind.ATTEMPT_BEGIN, 1, 'an attempt begins before its body runs'),
    Case('chain', Kind.ATTEMPT_END, 1, 'an attempt ends once'),
    Case('chain', Kind.WAKE_UP_BEGIN, 1, 'the end of a node makes one wake-up, which starts the next node'),
    Case('chain', Kind.SINGLE_READ, 0, 'the slice of the graph can read what it needs', READ_GAP),
    Case(
        'queued_steps', Kind.STEP_COMMIT, 4,
        'the claim, the begin and the end of the attempt, and the record of the end with the start of the next step',
    ),
    Case('tasks', Kind.NOTICE_DRAIN, 1, 'the end of the attempt owes the notice of its waiter'),
    Case('queued_steps', Kind.NOTICE_DRAIN, 2, 'the start of the step and the end of its attempt each owe a notice'),
    Case('children', Kind.NOTICE_DRAIN, 2, 'the start of the child and its end each owe a notice'),
    Case('signals', Kind.NOTICE_DRAIN, 1, 'the reply owes the notice of its waiter, and the caller sends the notice of its signal'),
    Case('signals', Kind.CLAIM_ROUND, 0, 'the run keeps its claim while it waits for a signal'),
    Case('signals', Kind.WAKE_UP_BEGIN, 0, 'a signal in the linger time goes on in the same wake-up'),
    Case('signals', Kind.SIGNAL_READ, 0, 'the load of the record reads every received signal of the segment'),
)
OPERATIONS: Final = frozenset(case.operation for case in CASES) | {'idle'}


@pytest.fixture(scope='module')
def reports(tmp_path_factory: pytest.TempPathFactory) -> Iterator[pathlib.Path]:
    """One live worker measures every operation once; the cases read its reports."""
    folder = tmp_path_factory.mktemp('statement-costs') / 'reports'
    try:
        asyncio.run(main(folder, 0, set(OPERATIONS), SHORT))
    except AssertionError as failed:
        # No AssertionError: a marked case must not take a failed measurement for its known gap.
        raise RuntimeError(f'the measurement did not end: {failed}') from failed
    yield folder


def report_of(reports: pathlib.Path, operation: str, units: int) -> dict[str, Any]:  # SAFETY: a JSON report
    """The report that `Measure.window` wrote for `units` units of `operation`."""
    return json.loads((reports / f'{operation}-{units}.json').read_text(encoding='utf-8'))


def transactions(reports: pathlib.Path, operation: str, units: int, kind: Kind) -> int:
    """How many transactions of `kind` the worker made in one window."""
    shapes = report_of(reports, operation, units)['worker']['shapes']
    return sum(shape['count'] for shape in shapes if kind.matches(shape['process'], shape['statements']))


def by_the_clock(reports: pathlib.Path, operation: str, units: int, kind: Kind) -> int:
    """The most transactions of `kind` in one window that no unit made: the full rounds of the claim loop with their
    drains, and the drains of the feed orders. It is above zero for each kind whose budget is an upper bound, and zero
    for each kind that has an exact count."""
    rounds = int(report_of(reports, operation, units)['window_seconds'] // CLAIM_POLL_SECONDS) + 1
    match kind:
        case Kind.CLAIM_ROUND | Kind.STEP_COMMIT:
            return rounds * CLAIMS_OF_A_FULL_ROUND
        case Kind.NOTICE_DRAIN:
            return rounds + transactions(reports, operation, units, Kind.FEED_ORDER)
        case (
            Kind.ATTEMPT_BEGIN
            | Kind.ATTEMPT_END
            | Kind.WAKE_UP_BEGIN
            | Kind.ENGINE_COMMIT
            | Kind.STOP_CHECK
            | Kind.SIGNAL_READ
            | Kind.SINGLE_READ
            | Kind.FEED_ORDER
        ):
            return 0


def _marked(case: Case) -> ParameterSet:
    marks = () if case.gap is None else (pytest.mark.xfail(strict=True, raises=AssertionError, reason=case.gap),)
    return pytest.param(case, id=case.name, marks=marks)


@pytest.mark.parametrize(
    ('statement', 'kind'),
    [
        (STEP_END_STATEMENT + "(current_setting('transaction_isolation') = 'read committed') AS ok)", Kind.ENGINE_COMMIT),
        ('SELECT r.state FROM perennial.perennial_workflow_runs_LEAF r WHERE r.id = $1', Kind.SINGLE_READ),
        ('SELECT count(*) FROM perennial.perennial_send_owed_notices($1)', Kind.NOTICE_DRAIN),
    ],
)
def test_a_statement_alone_in_its_transaction_has_one_kind(statement: str, kind: Kind) -> None:
    alone = (Kind.ENGINE_COMMIT, Kind.STOP_CHECK, Kind.SIGNAL_READ, Kind.SINGLE_READ, Kind.NOTICE_DRAIN)
    assert [one for one in alone if one.matches('child', [statement])] == [kind]


def test_the_kind_of_a_statement_does_not_depend_on_how_far_its_words_stand_in_it() -> None:
    begin = 'UPDATE perennial.perennial_attempt_queue e SET state = 3 WHERE e.task_run_id = ANY($1)'
    locked_first = f'WITH locked AS MATERIALIZED ( {"SELECT q.task_run_id FROM the_entries q " * 50}) {begin}'
    assert Kind.ATTEMPT_BEGIN.matches('parent', [statement_name(begin)])
    assert Kind.ATTEMPT_BEGIN.matches('parent', [statement_name(locked_first)])


@pytest.mark.e2e
@pytest.mark.parametrize('case', [_marked(case) for case in CASES])
def test_a_call_makes_no_more_transactions_than_its_promises_need(reports: pathlib.Path, case: Case) -> None:
    few = transactions(reports, case.operation, FEW, case.kind)
    many = transactions(reports, case.operation, MANY, case.kind)
    if case.budget > 0 and many == 0:
        # No AssertionError: a marked case must not take a changed statement text for its known gap.
        pytest.fail(f'no transaction of {case.operation} is recognised as {case.kind.value}: did its statement change?')
    counted, allowed = many - few, case.budget * (MANY - FEW)
    of_the_clock = by_the_clock(reports, case.operation, MANY, case.kind)
    within = counted <= allowed + of_the_clock if of_the_clock > 0 else counted == allowed
    assert within, (
        f'{case.kind.value}: {counted / (MANY - FEW)} for each unit of {case.operation}; '
        f'the budget is {case.budget}, because {case.reason}'
    )


@pytest.mark.e2e
def test_an_idle_worker_does_not_order_an_empty_feed(reports: pathlib.Path) -> None:
    assert transactions(reports, 'idle', FEW, Kind.FEED_ORDER) == 0
