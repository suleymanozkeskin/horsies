# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario VER-02: a claims flow and four deploys of it.

Four builds of one durable function (`claim_flow`, version 1); the worker reads the build number from the environment
variable `PERENNIAL_E2E_VER02_BUILD` when its module loads, and the test process builds any of them with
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

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app
from tests import environment

BUILD_VARIABLE: Final = 'PERENNIAL_E2E_VER02_BUILD'
FIRST_BUILD: Final = 1
REORDERED_BUILD: Final = 2
FIXED_BUILD: Final = 3
CHANGED_INPUT_BUILD: Final = 4
EARLY_RETURN_BUILD: Final = 5
OUTPUT_CHANGED_BUILD: Final = 6
COMPATIBLE_OUTPUT_BUILD: Final = 7
BAD_STEP_INPUT_BUILD: Final = 8
"""Registers only the task `intake`, with an input type that does not read a stored `Claim`: it runs the attempt, and
no wake-up of `claim_flow`."""
BAD_RUN_INPUT_BUILD: Final = 9
"""Declares `claim_flow` with an input type that does not read a stored `Claim`."""
BUILDS: Final = (
    FIRST_BUILD, REORDERED_BUILD, FIXED_BUILD, CHANGED_INPUT_BUILD, EARLY_RETURN_BUILD, OUTPUT_CHANGED_BUILD,
    COMPATIBLE_OUTPUT_BUILD, BAD_STEP_INPUT_BUILD, BAD_RUN_INPUT_BUILD,
)
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
DECISION_WINDOW: Final = timedelta(minutes=10)
"""The until bound of the decision wait: far above the scenario; only a missing decision reaches it."""
ISOLATED_PROCESSES: Final = 3
SEATS_PER_SHARED_PROCESS: Final = 6
INTAKE_QUEUE_NAME: Final = 'ver02_intake'
INTAKE_QUEUE: Final = perennial.Queue(INTAKE_QUEUE_NAME, priority=5)
ASSESSMENT_RULES: Final = 'rules-1'
CHANGED_ASSESSMENT_RULES: Final = 'rules-2'


@perennial.signal('ver02_decision', buffer_limit=2, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Decision(perennial.Signal):
    adjuster: str


@dataclass(frozen=True)
class Claim:
    claim_id: str


@dataclass(frozen=True)
class IntClaim:
    claim_id: int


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
class CompatibleDone:
    claim_id: str
    note: str = 'default-note'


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
    definitions: perennial.Definitions
    claim_flow: perennial.DurableFunction[Claim, Paid, Any]
    intake: Any
    assess: Any
    review: Any
    pay: Any


@functools.cache
def program(mode: Mode, build: int) -> Program:
    assert not mode.blocking, 'VER-02 runs on async bodies (isolated and shared_async)'
    assert build in BUILDS, build
    execution = mode.execution

    if build == BAD_STEP_INPUT_BUILD:

        @perennial.task('ver02_intake', execution=execution, timeout=BODY_TIMEOUT, queue=INTAKE_QUEUE)
        async def intake_bad(attempt: perennial.AsyncAttempt, value: IntClaim) -> perennial.TaskResult[Done]:
            await ledger.record_start_async('intake', str(value.claim_id), facts_of(attempt))
            await ledger.apply_effect_async('intake', str(value.claim_id), facts_of(attempt))
            return perennial.Ok(Done(claim_id=str(value.claim_id)))

        intake: Any = intake_bad
    else:

        @perennial.task('ver02_intake', execution=execution, timeout=BODY_TIMEOUT, queue=INTAKE_QUEUE)
        async def intake_ok(attempt: perennial.AsyncAttempt, value: Claim) -> perennial.TaskResult[Done]:
            await ledger.record_start_async('intake', value.claim_id, facts_of(attempt))
            await ledger.apply_effect_async('intake', value.claim_id, facts_of(attempt))
            return perennial.Ok(Done(claim_id=value.claim_id))

        intake = intake_ok

    assess: Any  # SAFETY: the builds declare `ver02_assess` with different output types
    if build == OUTPUT_CHANGED_BUILD:

        @perennial.task('ver02_assess', execution=execution, timeout=BODY_TIMEOUT)
        async def assess_changed(attempt: perennial.AsyncAttempt, value: Assessment) -> perennial.TaskResult[ChangedDone]:
            await ledger.record_start_async('assess', value.claim_id, facts_of(attempt))
            await ledger.apply_effect_async('assess', value.claim_id, facts_of(attempt))
            return perennial.Ok(ChangedDone(claim_id=value.claim_id, extra=1))

        assess = assess_changed

    elif build == COMPATIBLE_OUTPUT_BUILD:

        @perennial.task('ver02_assess', execution=execution, timeout=BODY_TIMEOUT)
        async def assess_compatible(attempt: perennial.AsyncAttempt, value: Assessment) -> perennial.TaskResult[CompatibleDone]:
            await ledger.record_start_async('assess', value.claim_id, facts_of(attempt))
            await ledger.apply_effect_async('assess', value.claim_id, facts_of(attempt))
            return perennial.Ok(CompatibleDone(claim_id=value.claim_id))

        assess = assess_compatible

    else:

        @perennial.task('ver02_assess', execution=execution, timeout=BODY_TIMEOUT)
        async def assess_done(attempt: perennial.AsyncAttempt, value: Assessment) -> perennial.TaskResult[Done]:
            await ledger.record_start_async('assess', value.claim_id, facts_of(attempt))
            await ledger.apply_effect_async('assess', value.claim_id, facts_of(attempt))
            return perennial.Ok(Done(claim_id=value.claim_id))

        assess = assess_done

    @perennial.task('ver02_review', execution=execution, timeout=BODY_TIMEOUT)
    async def review(attempt: perennial.AsyncAttempt, value: Claim) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('review', value.claim_id, facts_of(attempt))
        await ledger.apply_effect_async('review', value.claim_id, facts_of(attempt))
        return perennial.Ok(Done(claim_id=value.claim_id))

    @perennial.task('ver02_pay', execution=execution, timeout=BODY_TIMEOUT)
    async def pay(attempt: perennial.AsyncAttempt, value: PayIn) -> perennial.TaskResult[Paid]:
        await ledger.record_start_async('pay', value.claim_id, facts_of(attempt))
        await ledger.apply_effect_async('pay', value.claim_id, facts_of(attempt))
        return perennial.Ok(Paid(claim_id=value.claim_id, adjuster=value.adjuster))

    @perennial.task('ver02_assess_note', execution=execution, timeout=BODY_TIMEOUT)
    async def assess_note(attempt: perennial.AsyncAttempt, value: Assessment) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('assess_note', value.claim_id, facts_of(attempt))
        await ledger.apply_effect_async('assess_note', f'{value.claim_id}|{value.rules}', facts_of(attempt))
        return perennial.Ok(Done(claim_id=value.claim_id))

    rules = CHANGED_ASSESSMENT_RULES if build == CHANGED_INPUT_BUILD else ASSESSMENT_RULES

    @perennial.durable_function(
        'ver02_claim_flow', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Decision,)
    )
    async def claim_flow(ctx: perennial.AsyncWorkflowContext, value: Claim) -> perennial.WorkflowResult[Paid]:
        assessment = Assessment(claim_id=value.claim_id, rules=rules)
        first = await ctx.run_step(intake, value)
        if build == EARLY_RETURN_BUILD:
            if isinstance(first, perennial.NotCompleted):
                return first
            return perennial.Ok(Paid(claim_id=value.claim_id, adjuster='returned-early'))
        if build == REORDERED_BUILD:
            second, third = await ctx.run_step(review, value), await ctx.run_step(assess, assessment)
        else:
            second, third = await ctx.run_step(assess, assessment), await ctx.run_step(review, value)
        for step in (first, second, third):
            if isinstance(step, perennial.NotCompleted):
                return step
        match await ctx.wait(Decision.arrival(match_key=value.claim_id), until=DECISION_WINDOW):
            case perennial.SignalReceived(payload=Decision(adjuster=adjuster)):
                pass
            case perennial.TimeReached():
                raise RuntimeError(f'claim {value.claim_id}: no decision within the window')
        if isinstance(second, perennial.Completed) and isinstance(second.value, CompatibleDone):
            note_res = await ctx.run_step(assess_note, Assessment(claim_id=value.claim_id, rules=second.value.note))
            if isinstance(note_res, perennial.NotCompleted):
                return note_res
        match await ctx.run_step(pay, PayIn(claim_id=value.claim_id, adjuster=adjuster)):
            case perennial.Completed(paid):
                return perennial.Ok(paid)
            case perennial.NotCompleted() as failure:
                return failure

    definitions = perennial.Definitions(
        tasks=(intake, assess, review, pay, assess_note), workflows=(claim_flow,)
    )
    if build == BAD_RUN_INPUT_BUILD:

        @perennial.durable_function(
            'ver02_claim_flow', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Decision,)
        )
        async def claim_flow_int_input(ctx: perennial.AsyncWorkflowContext, value: IntClaim) -> perennial.WorkflowResult[Paid]:
            # The calls name the five tasks, so this build declares the same wait edges as the others.
            if value.claim_id < 0:
                claim = Claim(claim_id=str(value.claim_id))
                assessment = Assessment(claim_id=claim.claim_id, rules=ASSESSMENT_RULES)
                _ = await ctx.run_step(intake, claim)
                _ = await ctx.run_step(assess, assessment)
                _ = await ctx.run_step(review, claim)
                _ = await ctx.run_step(assess_note, assessment)
                _ = await ctx.run_step(pay, PayIn(claim_id=claim.claim_id, adjuster=''))
            raise RuntimeError(f'claim {value.claim_id}: this body must not run on a stored string claim id')

        definitions = perennial.Definitions(
            tasks=(intake, assess, review, pay, assess_note), workflows=(claim_flow_int_input,)
        )
    if build == BAD_STEP_INPUT_BUILD:
        definitions = perennial.Definitions(tasks=(intake,))
    return Program(
        mode=mode, build=build, definitions=definitions, claim_flow=claim_flow,
        intake=intake, assess=assess, review=review, pay=pay,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'ver02-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode, int(environment.required_variable(BUILD_VARIABLE))).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async), of the build that the environment names."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
