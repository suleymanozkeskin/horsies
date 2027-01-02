# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario LIM-05: a graph node whose whole input is the value of an upstream node, with a run limit keyed by a field
of that input.

One run limit `lim05_tenant` (`WhenFull.WAIT`, one open run per key, key = the field `tenant`) names the task `work`.
`work` stands at the gate `work:<ref>` before its effect, so the harness frees one place at a time.

The graph `account_flow(AccountIn)` has two nodes: `resolve` (the task `resolve`) turns an account name into the input of
`work`, whose `tenant` is the tenant of the account (two accounts of one tenant give one tenant text); `work` takes the
whole value of `resolve` as its input (`resolve.value()`), so its limit key exists only after `resolve` has ended: the
core reads it from the real value of the upstream node. The account name and the tenant are different texts.

`app_shared_async` is the worker app (locator `tests.e2e.scenarios.programs.whole_key:app_shared_async`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, GATED_BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

TENANT_NAME: Final = 'lim05_tenant'
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 8

TENANT_OF_ACCOUNT: Final = {'acme-east': 'acme', 'acme-west': 'acme', 'globex-hq': 'globex'}
"""The tenant of each account of the scenario: the key text is a fact of the upstream value, never of the graph input."""

TENANT: Final = perennial.RunLimit(TENANT_NAME, initial_max_open=1, when_full=perennial.WhenFull.WAIT)


def work_gate(ref: str) -> str:
    """The gate that the run of `work` for `ref` waits at."""
    return f'work:{ref}'


@dataclass(frozen=True)
class AccountIn:
    account: str
    ref: str


@dataclass(frozen=True)
class WorkIn:
    tenant: str
    ref: str


@dataclass(frozen=True)
class Worked:
    ref: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    resolve: perennial.Task[AccountIn, WorkIn, Any]
    work: perennial.Task[WorkIn, Worked, Any]
    account_flow: perennial.Graph[AccountIn, Worked]


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    @perennial.task('lim05_resolve', execution=execution, timeout=BODY_TIMEOUT)
    async def resolve(attempt: perennial.AsyncAttempt, value: AccountIn) -> perennial.TaskResult[WorkIn]:
        await ledger.record_start_async('resolve', value.ref, facts_of(attempt))
        await ledger.apply_effect_async('resolve', value.ref, facts_of(attempt))
        return perennial.Ok(WorkIn(tenant=TENANT_OF_ACCOUNT[value.account], ref=value.ref))

    @perennial.task(
        'lim05_work', execution=execution, timeout=GATED_BODY_TIMEOUT,
        run_limit=TENANT.per_key(field='tenant'),
    )
    async def work(attempt: perennial.AsyncAttempt, value: WorkIn) -> perennial.TaskResult[Worked]:
        await ledger.record_start_async('work', value.ref, facts_of(attempt))
        closed = await ledger.wait_gate_async(work_gate(value.ref))
        if closed is not None:
            raise RuntimeError(f'work {value.ref}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('work', value.ref, facts_of(attempt))
        return perennial.Ok(Worked(ref=value.ref))

    @perennial.graph(
        'lim05_account_flow', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(AccountIn(account='acme-east', ref='check'),),
    )
    def account_flow(g: perennial.GraphBuilder, value: AccountIn) -> perennial.GraphEnd[Worked]:
        resolved = g.task('resolve', resolve, value)
        keyed = g.task('work', work, resolved.value(), waits_for=perennial.AllOf(resolved))
        return g.end(output=keyed, completes_when=perennial.AllOf(keyed))

    return Program(
        definitions=perennial.Definitions(tasks=(resolve, work), workflows=(account_flow,)),
        resolve=resolve, work=work, account_flow=account_flow,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == 'app_shared_async':
        worker = mixed_worker('lim05', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
        return worker_app(program().definitions, worker)
    raise AttributeError(name)
