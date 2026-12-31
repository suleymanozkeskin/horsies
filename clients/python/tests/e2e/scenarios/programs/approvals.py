# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-03: expense approval, a graph with signal-wait nodes.

Graph `expense_approval(Expense)`: the task `submit` (it stands at the gate `submit:<expense>`); the signal-wait node
`manager` (`ManagerApproval` with the expense id as match key, until `MANAGER_WINDOW`); the sleep node `cool_off`
(`COOL_OFF`); the task `pay` (it reads the value of `manager`); the signal-wait node `finance` (`FinanceApproval`, until
`FINANCE_WINDOW`: no one sends it, so it fails with `SIGNAL_WAIT_TIMED_OUT`); the task `book` (it waits for `finance`,
so it is skipped); the task `audit` (it runs once `manager` completed and `finance` ended, whatever its outcome). The end rule completes when
`pay`, `audit` and the end of `book` hold.

Graph `sleep_then_observe(RaceDone)`: the sleep node `nap` (`NAP`), then the task `observe`.

`program(mode)` builds the definitions on one seat mode; `app_<mode>` is the worker app (isolated or shared async);
`one_seat_app` is a worker with one shared async seat, for the wake-ups of the graphs and for the tasks.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
MANAGER_WINDOW: Final = timedelta(seconds=60)
"""The until bound of the manager wait: far above the scenario; the buffered approval ends it at once."""
FINANCE_WINDOW: Final = timedelta(seconds=3)
COOL_OFF: Final = timedelta(seconds=2)
NAP: Final = timedelta(seconds=5)
"""The sleep of the node `nap`: long enough for one send, one claim and one short body on a loaded machine. Measured with
three test files at a time: that body begins 4.8 s before the sleep ends."""


@perennial.signal('sig03_manager_approval', buffer_limit=2, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class ManagerApproval(perennial.Signal):
    approver: str


@perennial.signal('sig03_finance_approval', buffer_limit=1)
@dataclass(frozen=True)
class FinanceApproval(perennial.Signal):
    approver: str


@perennial.signal('sig03_race_signal', buffer_limit=1, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class RaceSignal(perennial.Signal):
    label: str


@dataclass(frozen=True)
class Expense:
    expense_id: str


@dataclass(frozen=True)
class Payment:
    expense_id: str
    approver: str


@dataclass(frozen=True)
class AuditIn:
    expense_id: str


@dataclass(frozen=True)
class Audited:
    expense_id: str


@dataclass(frozen=True)
class PayIn:
    expense_id: str
    approval: ManagerApproval


@dataclass(frozen=True)
class RaceIn:
    label: str
    timeout_ms: int


@dataclass(frozen=True)
class RaceDone:
    label: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    expense_approval: perennial.Graph[Expense, Payment]
    signal_race: perennial.Graph[RaceIn, RaceDone]
    sleep_then_observe: perennial.Graph[RaceDone, RaceDone]
    submit: perennial.Task[Label, Done, Any]
    pay: perennial.Task[PayIn, Payment, Any]
    book: perennial.Task[Expense, Done, Any]
    audit: perennial.Task[AuditIn, Audited, Any]
    race_observe: perennial.Task[RaceDone, RaceDone, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    submit = gated_task('sig03_submit', 'submit', mode)

    @perennial.task('sig03_pay', execution=execution, timeout=BODY_TIMEOUT)
    async def pay(attempt: perennial.AsyncAttempt, value: PayIn) -> perennial.TaskResult[Payment]:
        await ledger.record_start_async('pay', value.expense_id, facts_of(attempt))
        await ledger.apply_effect_async('pay', value.expense_id, facts_of(attempt))
        return perennial.Ok(Payment(expense_id=value.expense_id, approver=value.approval.approver))

    @perennial.task('sig03_book', execution=execution, timeout=BODY_TIMEOUT)
    async def book(attempt: perennial.AsyncAttempt, value: Expense) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('book', value.expense_id, facts_of(attempt))
        await ledger.apply_effect_async('book', value.expense_id, facts_of(attempt))
        return perennial.Ok(Done(stage='book', label=value.expense_id))

    @perennial.task('sig03_audit', execution=execution, timeout=BODY_TIMEOUT)
    async def audit(attempt: perennial.AsyncAttempt, value: AuditIn) -> perennial.TaskResult[Audited]:
        await ledger.record_start_async('audit', value.expense_id, facts_of(attempt))
        await ledger.apply_effect_async('audit', value.expense_id, facts_of(attempt))
        return perennial.Ok(Audited(expense_id=value.expense_id))

    @perennial.task('sig03_race_observe', execution=execution, timeout=BODY_TIMEOUT)
    async def race_observe(attempt: perennial.AsyncAttempt, value: RaceDone) -> perennial.TaskResult[RaceDone]:
        await ledger.record_start_async('race_observe', value.label, facts_of(attempt))
        await ledger.apply_effect_async('race_observe', value.label, facts_of(attempt))
        return perennial.Ok(value)

    @perennial.graph(
        'sig03_signal_race', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(RaceIn(label='check', timeout_ms=1000),), signals=(RaceSignal,),
    )
    def signal_race(g: perennial.GraphBuilder, value: RaceIn) -> perennial.GraphEnd[RaceDone]:
        wait = g.signal_wait(
            'wait', RaceSignal, until=timedelta(milliseconds=value.timeout_ms), match_key=value.label,
        )
        observe = g.task(
            'observe', race_observe, RaceDone(label=value.label),
            waits_for=perennial.AllOf(wait.ended()),
        )
        return g.end(output=observe, completes_when=perennial.AllOf(observe))

    @perennial.graph(
        'sig03_expense_approval', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Expense(expense_id='check'),), signals=(ManagerApproval, FinanceApproval),
    )
    def expense_approval(g: perennial.GraphBuilder, value: Expense) -> perennial.GraphEnd[Payment]:
        submitted = g.task('submit', submit, Label(label=value.expense_id))
        manager = g.signal_wait(
            'manager', ManagerApproval, until=MANAGER_WINDOW, match_key=value.expense_id,
            waits_for=perennial.AllOf(submitted),
        )
        cool_off = g.sleep('cool_off', COOL_OFF, waits_for=perennial.AllOf(manager))
        paid = g.task(
            'pay', pay, PayIn(expense_id=value.expense_id, approval=manager.value()),
            waits_for=perennial.AllOf(manager, cool_off),
        )
        finance = g.signal_wait('finance', FinanceApproval, until=FINANCE_WINDOW, waits_for=perennial.AllOf(submitted))
        booked = g.task('book', book, value, waits_for=perennial.AllOf(finance))
        audited = g.task(
            'audit', audit,
            AuditIn(expense_id=value.expense_id),
            waits_for=perennial.AllOf(manager, finance.ended()),
        )
        return g.end(output=paid, completes_when=perennial.AllOf(paid, audited, booked.ended()))

    @perennial.graph(
        'sig03_sleep_then_observe', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(RaceDone(label='check'),),
    )
    def sleep_then_observe(g: perennial.GraphBuilder, value: RaceDone) -> perennial.GraphEnd[RaceDone]:
        nap = g.sleep('nap', NAP)
        observe = g.task('observe', race_observe, value, waits_for=perennial.AllOf(nap))
        return g.end(output=observe, completes_when=perennial.AllOf(observe))

    definitions = perennial.Definitions(
        tasks=(submit, pay, book, audit, race_observe), workflows=(expense_approval, signal_race, sleep_then_observe),
    )
    return Program(
        mode=mode, definitions=definitions, expense_approval=expense_approval, signal_race=signal_race,
        sleep_then_observe=sleep_then_observe, submit=submit, pay=pay, book=book, audit=audit, race_observe=race_observe,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'sig03-{mode.value}', isolated=6, shared_seats=8)
    return worker_app(program(mode).definitions, worker)


def _one_seat_app() -> perennial.AsyncPerennial:
    worker = mixed_worker('sig03-one-seat', isolated=1, shared_seats=1)
    return worker_app(program(Mode.SHARED_ASYNC).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == 'one_seat_app':
        return _one_seat_app()
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
