# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-04: account settlement.

Durable `settle_accounts` starts eight children and waits for all of them (`wait_all_list`), then records how each one
ended in one step:
- `settle_account` (a durable function) for five accounts: a1 runs a step at the gate `settle:a1` and completes (the
  step is retried on the process-loss codes); a2 returns the declared error AccountFrozen; a3 runs a step whose body
  raises on every attempt (two attempts, retried on UNHANDLED_EXCEPTION) and returns the failed outcome of the step;
  a4 waits for a Hold signal that never comes (the operator cancels it); a5 does the same under a child deadline.
- `ledger_check` (a graph) for three ledgers: its one node stands at the gate `ledger:<label>`; the operator fails l1
  and cancels l2; l3 has a child deadline.
The bodies at gates end at the first stop request, so a stop of the operator or of a deadline ends them.

`program(mode)` builds the definitions on one seat mode (a `def` durable body on a thread seat); `app_<mode>` is the
worker app (locator `tests.e2e.scenarios.programs.settlement:app_<mode>`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.helpers_e import effect_core, sync_task
from tests.e2e.scenarios.programs.common import LOSS_CODES, RETRY_DELAY, Mode, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

HOLD_WINDOW: Final = timedelta(minutes=5)
"""The wait of a child that holds for an operator: far above the run time of the scenario."""
CHILD_DEADLINE: Final = timedelta(seconds=4)
"""The deadline of a5 and l3: shorter than the recovery after a kill, so each ends by its deadline."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SEATS_PER_SHARED_PROCESS: Final = 8
ISOLATED_PROCESSES: Final = 4
BATCH_ID: Final = 'batch1'
ACCOUNTS: Final = ('a1', 'a2', 'a3', 'a4', 'a5')
LEDGERS: Final = ('l1', 'l2', 'l3')
FROZEN_REASON: Final = 'chargeback'


@dataclass(frozen=True)
class Accounts:
    batch_id: str


@dataclass(frozen=True)
class AccountIn:
    name: str
    kind: str


@dataclass(frozen=True)
class Settled:
    name: str


@dataclass(frozen=True)
class Settlement:
    """How each child ended, in the order of the children: (child, end text)."""

    batch_id: str
    ends: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class Recorded:
    batch_id: str


class AccountFrozen(horsies.Error, code='ACCOUNT_FROZEN'):
    name: str
    reason: str


@horsies.signal('cmp04_hold', buffer_limit=1)
@dataclass(frozen=True)
class Hold(horsies.Signal[Never]):
    reason: str


def describe(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The end text of one child: the end kind and its exact code (a declared error shows its own code and reason)."""
    match outcome:
        case horsies.Completed():
            return 'COMPLETED'
        case AccountFrozen(reason=reason):
            return f'DECLARED ACCOUNT_FROZEN {reason}'
        case horsies.NotCompleted(horsies.BuiltInFailure() as reason):
            return f'FAILED {reason.code.value}'
        case horsies.NotCompleted(horsies.FailedOutcomeReturned() as returned):
            return f'FAILED {returned.code.value}'
        case horsies.NotCompleted(horsies.Cancelled() as reason):
            return f'CANCELLED {reason.code.value}'
        case horsies.NotCompleted(horsies.DeadlinePassed() as reason):
            return f'DEADLINE_PASSED {reason.code.value}'
        case _:
            return f'OTHER {outcome!r}'


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    settle_accounts: horsies.DurableFunction[Accounts, Settlement, Never]
    settle_account: horsies.DurableFunction[AccountIn, Settled, AccountFrozen]
    ledger_check: horsies.Graph[Label, Done]
    settle_step: Any
    flaky_step: Any
    ledger_step: Any
    record_settlement: Any


def _flaky_core(facts: ledger.AttemptFacts, value: Label) -> horsies.TaskResult[Done]:
    ledger.record_start('flaky', value.label, facts)
    raise RuntimeError(f'flaky {value.label}: raises on every attempt, on purpose')


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    loss_retry = horsies.Retry.fixed(max_attempts=3, delay=RETRY_DELAY, on=LOSS_CODES)
    exception_retry = horsies.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(horsies.BuiltInCode.UNHANDLED_EXCEPTION,))
    settle_step = gated_task('cmp04_settle', 'settle', mode, retry=loss_retry)
    ledger_step = gated_task('cmp04_ledger', 'ledger', mode, retry=loss_retry)
    flaky_step = sync_task(
        'cmp04_flaky', mode, _flaky_core, input_type=Label, ok_type=Done, retry=exception_retry
    )
    record_settlement = sync_task(
        'cmp04_record_settlement', mode,
        effect_core('settlement', lambda v: v.batch_id, lambda v: Recorded(batch_id=v.batch_id)),
        input_type=Settlement, ok_type=Recorded,
    )

    @horsies.graph(
        'cmp04_ledger_check', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, check_inputs=(Label(label='check'),)
    )
    def ledger_check(g: horsies.GraphBuilder, value: Label) -> horsies.GraphEnd[Done]:
        check = g.task('check', ledger_step, value)
        return g.end(output=check, completes_when=horsies.AllOf(check))

    if mode.blocking:

        @horsies.durable_function(
            'cmp04_settle_account', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Hold,)
        )
        def settle_account(ctx: horsies.WorkflowContext, value: AccountIn) -> horsies.WorkflowResult[Settled, AccountFrozen]:
            label = Label(label=value.name)
            match value.kind:
                case 'complete':
                    match ctx.run_step(settle_step, label):
                        case horsies.Completed():
                            return horsies.Ok(Settled(name=value.name))
                        case horsies.NotCompleted() as failure:
                            return failure
                case 'frozen':
                    return horsies.Err(AccountFrozen(name=value.name, reason=FROZEN_REASON))
                case 'exhaust':
                    match ctx.run_step(flaky_step, label):
                        case horsies.Completed():
                            return horsies.Ok(Settled(name=value.name))
                        case horsies.NotCompleted() as failure:
                            return failure
                case _:
                    match ctx.wait(Hold.arrival(), until=HOLD_WINDOW):
                        case horsies.SignalReceived():
                            return horsies.Ok(Settled(name=value.name))
                        case horsies.TimeReached():
                            return horsies.Ok(Settled(name=f'{value.name} expired'))

        @horsies.durable_function('cmp04_settle_accounts', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
        def settle_accounts(ctx: horsies.WorkflowContext, value: Accounts) -> horsies.WorkflowResult[Settlement]:
            cancel = horsies.ChildAtParentEnd.CANCEL
            a1 = ctx.start_child(settle_account, AccountIn(name='a1', kind='complete'), when_parent_ends=cancel)
            a2 = ctx.start_child(settle_account, AccountIn(name='a2', kind='frozen'), when_parent_ends=cancel)
            a3 = ctx.start_child(settle_account, AccountIn(name='a3', kind='exhaust'), when_parent_ends=cancel)
            a4 = ctx.start_child(settle_account, AccountIn(name='a4', kind='hold'), when_parent_ends=cancel)
            a5 = ctx.start_child(
                settle_account, AccountIn(name='a5', kind='hold'), when_parent_ends=cancel, deadline=CHILD_DEADLINE
            )
            l1 = ctx.start_child(ledger_check, Label(label='l1'), when_parent_ends=cancel)
            l2 = ctx.start_child(ledger_check, Label(label='l2'), when_parent_ends=cancel)
            l3 = ctx.start_child(ledger_check, Label(label='l3'), when_parent_ends=cancel, deadline=CHILD_DEADLINE)
            ended = ctx.wait_all_list([a1, a2, a3, a4, a5, l1, l2, l3])
            settlement = Settlement(
                batch_id=value.batch_id,
                ends=tuple((name, describe(o)) for name, o in zip((*ACCOUNTS, *LEDGERS), ended, strict=True)),
            )
            match ctx.run_step(record_settlement, settlement):
                case horsies.Completed():
                    return horsies.Ok(settlement)
                case horsies.NotCompleted() as failure:
                    return failure

    else:

        @horsies.durable_function(
            'cmp04_settle_account', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Hold,)
        )
        async def settle_account(
            ctx: horsies.AsyncWorkflowContext, value: AccountIn
        ) -> horsies.WorkflowResult[Settled, AccountFrozen]:
            label = Label(label=value.name)
            match value.kind:
                case 'complete':
                    match await ctx.run_step(settle_step, label):
                        case horsies.Completed():
                            return horsies.Ok(Settled(name=value.name))
                        case horsies.NotCompleted() as failure:
                            return failure
                case 'frozen':
                    return horsies.Err(AccountFrozen(name=value.name, reason=FROZEN_REASON))
                case 'exhaust':
                    match await ctx.run_step(flaky_step, label):
                        case horsies.Completed():
                            return horsies.Ok(Settled(name=value.name))
                        case horsies.NotCompleted() as failure:
                            return failure
                case _:
                    match await ctx.wait(Hold.arrival(), until=HOLD_WINDOW):
                        case horsies.SignalReceived():
                            return horsies.Ok(Settled(name=value.name))
                        case horsies.TimeReached():
                            return horsies.Ok(Settled(name=f'{value.name} expired'))

        @horsies.durable_function('cmp04_settle_accounts', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
        async def settle_accounts(ctx: horsies.AsyncWorkflowContext, value: Accounts) -> horsies.WorkflowResult[Settlement]:
            cancel = horsies.ChildAtParentEnd.CANCEL
            a1 = await ctx.start_child(settle_account, AccountIn(name='a1', kind='complete'), when_parent_ends=cancel)
            a2 = await ctx.start_child(settle_account, AccountIn(name='a2', kind='frozen'), when_parent_ends=cancel)
            a3 = await ctx.start_child(settle_account, AccountIn(name='a3', kind='exhaust'), when_parent_ends=cancel)
            a4 = await ctx.start_child(settle_account, AccountIn(name='a4', kind='hold'), when_parent_ends=cancel)
            a5 = await ctx.start_child(
                settle_account, AccountIn(name='a5', kind='hold'), when_parent_ends=cancel, deadline=CHILD_DEADLINE
            )
            l1 = await ctx.start_child(ledger_check, Label(label='l1'), when_parent_ends=cancel)
            l2 = await ctx.start_child(ledger_check, Label(label='l2'), when_parent_ends=cancel)
            l3 = await ctx.start_child(ledger_check, Label(label='l3'), when_parent_ends=cancel, deadline=CHILD_DEADLINE)
            ended = await ctx.wait_all_list([a1, a2, a3, a4, a5, l1, l2, l3])
            settlement = Settlement(
                batch_id=value.batch_id,
                ends=tuple((name, describe(o)) for name, o in zip((*ACCOUNTS, *LEDGERS), ended, strict=True)),
            )
            match await ctx.run_step(record_settlement, settlement):
                case horsies.Completed():
                    return horsies.Ok(settlement)
                case horsies.NotCompleted() as failure:
                    return failure

    definitions = horsies.Definitions(
        tasks=(settle_step, flaky_step, ledger_step, record_settlement),
        workflows=(settle_accounts, settle_account, ledger_check),
    )
    return Program(
        mode=mode, definitions=definitions, settle_accounts=settle_accounts, settle_account=settle_account,
        ledger_check=ledger_check, settle_step=settle_step, flaky_step=flaky_step, ledger_step=ledger_step,
        record_settlement=record_settlement,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'cmp04-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
