# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario VER-01: a loan application and a deploy that patches it.

Two builds of one program; the worker reads the build number from the environment variable `PERENNIAL_E2E_VER01_BUILD`
when its module loads, and the test process builds either with `program(build)`:
- build 1: durable `loan_application` version 1: `run_step credit_check`, wait for an `Approval`, `run_step disburse`;
- build 2: the same name and version, with `Patch('fraud_check')` declared: when `patch_applies` holds, a second check
  (kind `fraud`) runs between the credit check and the wait.
Both checks are one task, `ver01_check`: the registry keeps the set of tasks that a version waits on as part of its
identity (`VERSION_DEFINITION_CONFLICT` on `wait_edges` for another set), so a patch of one version can add a call of a
task that the version already names, not a call of a new task.

`app_<mode>` is the worker app (isolated, shared_async); its build is the one the environment variable names.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.helpers_e import effect_core, sync_task
from tests.e2e.scenarios.programs.common import Mode, mixed_worker, worker_app

BUILD_VARIABLE: Final = 'PERENNIAL_E2E_VER01_BUILD'
UNPATCHED_BUILD: Final = 1
PATCHED_BUILD: Final = 2
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
APPROVAL_WINDOW: Final = timedelta(minutes=10)
"""The until bound of the approval wait: far above the scenario; only a missing approval reaches it."""
ISOLATED_PROCESSES: Final = 3
SEATS_PER_SHARED_PROCESS: Final = 6
FRAUD_PATCH: Final = perennial.Patch('ver01_fraud_check')
CREDIT: Final = 'credit'
FRAUD: Final = 'fraud'


@perennial.signal('ver01_approval', buffer_limit=2, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Approval(perennial.Signal):
    approver: str


@dataclass(frozen=True)
class Loan:
    loan_id: str


@dataclass(frozen=True)
class Check:
    loan_id: str
    kind: str


@dataclass(frozen=True)
class Checked:
    loan_id: str
    kind: str


@dataclass(frozen=True)
class Disbursed:
    loan_id: str
    approver: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    build: int
    definitions: perennial.Definitions
    loan_application: perennial.DurableFunction[Loan, Disbursed, Any]
    check: Any
    disburse: Any


@functools.cache
def program(mode: Mode, build: int) -> Program:
    assert not mode.blocking, 'VER-01 runs on async bodies (isolated and shared_async)'
    assert build in (UNPATCHED_BUILD, PATCHED_BUILD), build
    execution = mode.execution
    def check_core(facts: ledger.AttemptFacts, value: Check) -> perennial.TaskResult[Checked]:
        ledger.record_start(value.kind, value.loan_id, facts)
        ledger.apply_effect(value.kind, value.loan_id, facts)
        return perennial.Ok(Checked(loan_id=value.loan_id, kind=value.kind))

    check = sync_task('ver01_check', mode, check_core, input_type=Check, ok_type=Checked)
    disburse = sync_task(
        'ver01_disburse', mode,
        effect_core('disburse', lambda v: v.loan_id, lambda v: Disbursed(loan_id=v.loan_id, approver='approved')),
        input_type=Loan, ok_type=Disbursed,
    )
    async def approval_then_disburse(ctx: perennial.AsyncWorkflowContext, value: Loan) -> perennial.WorkflowResult[Disbursed]:
        """The part of the run that both builds share: the approval wait and the disbursement."""
        match await ctx.wait(Approval.arrival(match_key=value.loan_id), until=APPROVAL_WINDOW):
            case perennial.SignalReceived(payload=Approval(approver=approver)):
                pass
            case perennial.TimeReached():
                raise RuntimeError(f'loan {value.loan_id}: no approval within the window')
        match await ctx.run_step(disburse, value):
            case perennial.Completed(done):
                return perennial.Ok(Disbursed(loan_id=done.loan_id, approver=approver))
            case perennial.NotCompleted() as failure:
                return failure

    settings: dict[str, Any] = {  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        'version': 1, 'execution': execution, 'deadline': perennial.RunDeadline.after(WORKFLOW_DEADLINE), 'signals': (Approval,),
    }
    if build == UNPATCHED_BUILD:

        @perennial.durable_function('ver01_loan_application', **settings)
        async def loan_application(ctx: perennial.AsyncWorkflowContext, value: Loan) -> perennial.WorkflowResult[Disbursed]:
            match await ctx.run_step(check, Check(loan_id=value.loan_id, kind=CREDIT)):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            return await approval_then_disburse(ctx, value)

    else:

        @perennial.durable_function('ver01_loan_application', patches=(FRAUD_PATCH,), **settings)
        async def loan_application(ctx: perennial.AsyncWorkflowContext, value: Loan) -> perennial.WorkflowResult[Disbursed]:
            match await ctx.run_step(check, Check(loan_id=value.loan_id, kind=CREDIT)):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            if await ctx.patch_applies(FRAUD_PATCH):
                match await ctx.run_step(check, Check(loan_id=value.loan_id, kind=FRAUD)):
                    case perennial.Completed():
                        pass
                    case perennial.NotCompleted() as failure:
                        return failure
            return await approval_then_disburse(ctx, value)

    definitions = perennial.Definitions(tasks=(check, disburse), workflows=(loan_application,))
    return Program(
        mode=mode, build=build, definitions=definitions, loan_application=loan_application, check=check,
        disburse=disburse,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'ver01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode, int(environment.required_variable(BUILD_VARIABLE))).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async), of the build that the environment names."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
