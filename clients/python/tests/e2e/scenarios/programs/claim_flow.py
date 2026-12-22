# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario VER-02: a claims flow and four deploys of it.

Four builds of one durable function (`claim_flow`, version 1); the worker reads the build number from the environment
variable `HORSIES_E2E_VER02_BUILD` when its module loads, and the test process builds any of them with
`program(mode, build)`:
- build 1: `intake`, `assess`, `review`, wait for a `Decision`, `pay`;
- build 2: `review` before `assess` (a reorder of steps 2 and 3), the rest as build 1;
- build 3: the order of build 1 again (the fix);
- build 4: the order of build 1, with another input for `assess` (a changed step input).
All builds name the same four tasks, so they have the same wait edges (the registry keeps that set per version).
`intake` runs on its own queue so that the scenario can hold one run in front of it.

`app_<mode>` is the worker app (isolated, shared_async); its build is the one the environment variable names.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app
from tests import environment

BUILD_VARIABLE: Final = 'HORSIES_E2E_VER02_BUILD'
FIRST_BUILD: Final = 1
REORDERED_BUILD: Final = 2
FIXED_BUILD: Final = 3
CHANGED_INPUT_BUILD: Final = 4
EARLY_RETURN_BUILD: Final = 5
OUTPUT_CHANGED_BUILD: Final = 6
BUILDS: Final = (
    FIRST_BUILD, REORDERED_BUILD, FIXED_BUILD, CHANGED_INPUT_BUILD, EARLY_RETURN_BUILD, OUTPUT_CHANGED_BUILD
)
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
DECISION_WINDOW: Final = timedelta(minutes=10)
"""The until bound of the decision wait: far above the scenario; only a missing decision reaches it."""
ISOLATED_PROCESSES: Final = 3
SEATS_PER_SHARED_PROCESS: Final = 6
INTAKE_QUEUE_NAME: Final = 'ver02_intake'
INTAKE_QUEUE: Final = horsies.Queue(INTAKE_QUEUE_NAME, priority=5)
ASSESSMENT_RULES: Final = 'rules-1'
CHANGED_ASSESSMENT_RULES: Final = 'rules-2'


@horsies.signal('ver02_decision', buffer_limit=2)
@dataclass(frozen=True)
class Decision(horsies.Signal):
    adjuster: str


@dataclass(frozen=True)
class Claim:
    claim_id: str


@dataclass(frozen=True)
class Assessment:
    claim_id: str
    rules: str


@dataclass(frozen=True)
class Done:
    claim_id: str


@dataclass(frozen=True)
class ChangedDone:
    claim_id: str
    extra: int


@dataclass(frozen=True)
class Paid:
    claim_id: str
    adjuster: str


@dataclass(frozen=True)
class PayIn:
    claim_id: str
    adjuster: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    build: int
    definitions: horsies.Definitions
    claim_flow: horsies.DurableFunction[Claim, Paid, Any]
    intake: Any
    assess: Any
    review: Any
    pay: Any


@functools.cache
def program(mode: Mode, build: int) -> Program:
    assert not mode.blocking, 'VER-02 runs on async bodies (isolated and shared_async)'
    assert build in BUILDS, build
    execution = mode.execution

    @horsies.task('ver02_intake', execution=execution, timeout=BODY_TIMEOUT, queue=INTAKE_QUEUE)
    async def intake(attempt: horsies.AsyncAttempt, value: Claim) -> horsies.TaskResult[Done]:
        await ledger.record_start_async('intake', value.claim_id, facts_of(attempt))
        await ledger.apply_effect_async('intake', value.claim_id, facts_of(attempt))
        return horsies.Ok(Done(claim_id=value.claim_id))

    if build == OUTPUT_CHANGED_BUILD:

        @horsies.task('ver02_assess', execution=execution, timeout=BODY_TIMEOUT)
        async def assess(attempt: horsies.AsyncAttempt, value: Assessment) -> horsies.TaskResult[ChangedDone]:
            await ledger.record_start_async('assess', value.claim_id, facts_of(attempt))
            await ledger.apply_effect_async('assess', value.claim_id, facts_of(attempt))
            return horsies.Ok(ChangedDone(claim_id=value.claim_id, extra=1))

    else:

        @horsies.task('ver02_assess', execution=execution, timeout=BODY_TIMEOUT)
        async def assess(attempt: horsies.AsyncAttempt, value: Assessment) -> horsies.TaskResult[Done]:
            await ledger.record_start_async('assess', value.claim_id, facts_of(attempt))
            await ledger.apply_effect_async('assess', value.claim_id, facts_of(attempt))
            return horsies.Ok(Done(claim_id=value.claim_id))

    @horsies.task('ver02_review', execution=execution, timeout=BODY_TIMEOUT)
    async def review(attempt: horsies.AsyncAttempt, value: Claim) -> horsies.TaskResult[Done]:
        await ledger.record_start_async('review', value.claim_id, facts_of(attempt))
        await ledger.apply_effect_async('review', value.claim_id, facts_of(attempt))
        return horsies.Ok(Done(claim_id=value.claim_id))

    @horsies.task('ver02_pay', execution=execution, timeout=BODY_TIMEOUT)
    async def pay(attempt: horsies.AsyncAttempt, value: PayIn) -> horsies.TaskResult[Paid]:
        await ledger.record_start_async('pay', value.claim_id, facts_of(attempt))
        await ledger.apply_effect_async('pay', value.claim_id, facts_of(attempt))
        return horsies.Ok(Paid(claim_id=value.claim_id, adjuster=value.adjuster))

    rules = CHANGED_ASSESSMENT_RULES if build == CHANGED_INPUT_BUILD else ASSESSMENT_RULES

    @horsies.durable_function(
        'ver02_claim_flow', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Decision,)
    )
    async def claim_flow(ctx: horsies.AsyncWorkflowContext, value: Claim) -> horsies.WorkflowResult[Paid]:
        assessment = Assessment(claim_id=value.claim_id, rules=rules)
        first = await ctx.run_step(intake, value)
        if build == EARLY_RETURN_BUILD:
            if isinstance(first, horsies.NotCompleted):
                return first
            return horsies.Ok(Paid(claim_id=value.claim_id, adjuster='returned-early'))
        if build == REORDERED_BUILD:
            second, third = await ctx.run_step(review, value), await ctx.run_step(assess, assessment)
        else:
            second, third = await ctx.run_step(assess, assessment), await ctx.run_step(review, value)
        for step in (first, second, third):
            if isinstance(step, horsies.NotCompleted):
                return step
        match await ctx.wait_first(Decision.arrival(match_key=value.claim_id), until=DECISION_WINDOW):
            case horsies.First(horsies.SignalReceived(payload=Decision(adjuster=adjuster))):
                pass
            case horsies.TimeReached():
                raise RuntimeError(f'claim {value.claim_id}: no decision within the window')
        match await ctx.run_step(pay, PayIn(claim_id=value.claim_id, adjuster=adjuster)):
            case horsies.Completed(paid):
                return horsies.Ok(paid)
            case horsies.NotCompleted() as failure:
                return failure

    definitions = horsies.Definitions(tasks=(intake, assess, review, pay), workflows=(claim_flow,))
    return Program(
        mode=mode, build=build, definitions=definitions, claim_flow=claim_flow, intake=intake, assess=assess, review=review, pay=pay,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'ver02-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode, int(environment.required_variable(BUILD_VARIABLE))).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async), of the build that the environment names."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
