# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The palette tasks and their bodies (design 1.2, 2.1).

A task body reads its script entry (`script[min(attempt, len) - 1]`), writes the ledger and returns a value made only
from its path. The ledger row of a start carries the run id of the attempt and the digest of the bound inputs.
A database step has no attempt number: it counts its own starts in the ledger.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
from tests.e2e.generated.bounds import RUN_LIMIT_PLACES
from tests.e2e.generated.live_hold import PlantedBug, body_timeout, hold_async, hold_blocking, planted_bug
from tests.e2e.generated.interpreter_support import HookLog, HookRecord
from tests.e2e.generated.palette_plan import ModePlan, Placement
from tests.e2e.generated.palette_spec import (
    DATABASE_TASKS,
    EXPONENTIAL_RETRY_SECONDS_MAXIMUM,
    EXPONENTIAL_TASK,
    FAST_RETRY_SECONDS,
    RETRY_SPECS,
    BOTH_TRIGGERS,
    DECLARED_ONLY,
    LOSS_ONLY,
    RetrySpec,
    PaletteTask,
)
from tests.e2e.generated.palette_types import GenError, WorkIn, WorkOut
from tests.e2e.generated.views import digest_of_bound
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import LOSS_CODES, facts_of

DB_ROWS_TABLE: Final = 'public.e2e_db_rows'
"""The table of the database steps. In the public schema: the test runtime puts the engine in a schema of its own."""
DB_ROWS_SCHEMA: Final = 'CREATE TABLE IF NOT EXISTS public.e2e_db_rows (id bigserial PRIMARY KEY, key text NOT NULL)'
DB_ROW_INSERT: Final = f'INSERT INTO {DB_ROWS_TABLE} (key) VALUES ($1)'
DB_STEP_FACTS: Final = ledger.AttemptFacts(operation_key='dbstep', attempt=0, fencing_token=0)
"""A database step has no attempt facts in its body: its ledger row carries these fixed ones."""
FANOUT_PLACES: Final = 4
"""Places of the per-creating-run limit of `gen_task_fanout` (design 1.2, catalog `x:fanout_limit_kill_exact_count`)."""
FAST_RETRY_DELAY: Final = timedelta(seconds=FAST_RETRY_SECONDS)
"""The floor of a retry delay (`Retry.fixed`): a `delay_units` of 0 in the spec."""
EXPONENTIAL_MAX_DELAY: Final = timedelta(seconds=EXPONENTIAL_RETRY_SECONDS_MAXIMUM)
"""Design 1.2: `gen_task_exponential` has base 1 s and max 4 s."""
TIME_UNIT: Final = timedelta(hours=1)


class ScriptedRaise(Exception):
    """A scripted `raises` entry: the attempt ends with an unhandled exception."""


def scripted_result(value: WorkIn, number: int) -> perennial.Ok[WorkOut] | perennial.Err[GenError]:
    """The result that attempt `number` returns, from the script of the work. A `raises` entry raises."""
    assert value.script, f'{value.path}: an empty script'
    step = value.script[min(number, len(value.script)) - 1]
    match step.behaviour:
        case 'ok':
            return perennial.Ok(WorkOut(path=value.path))
        case 'declared':
            assert step.error_code is not None, f'{value.path}: a declared entry without a code'
            return perennial.Err(GenError(error_code=step.error_code, path=value.path, trail=()))
        case 'raises':
            raise ScriptedRaise(f'{value.path}: scripted raise on attempt {number}')


def _digest(value: WorkIn) -> str | None:
    return digest_of_bound(value.bind, value.values, value.outcomes)


async def async_body(attempt: perennial.AsyncAttempt, value: WorkIn) -> perennial.TaskResult[WorkOut, GenError]:
    facts = facts_of(attempt)
    await ledger.record_start_async(
        value.step_kind, value.path, facts, task_run_id=str(attempt.run_id), input_digest=_digest(value)
    )
    await hold_async('before_effect', value.path)
    result = scripted_result(value, attempt.number)
    if isinstance(result, perennial.Ok):
        await ledger.apply_effect_async(value.step_kind, value.path, facts)
        await hold_async('after_effect', value.path)
    return result


def blocking_body(attempt: perennial.Attempt, value: WorkIn) -> perennial.TaskResult[WorkOut, GenError]:
    facts = facts_of(attempt)
    ledger.record_start(value.step_kind, value.path, facts, task_run_id=str(attempt.run_id), input_digest=_digest(value))
    hold_blocking('before_effect', value.path)
    result = scripted_result(value, attempt.number)
    if isinstance(result, perennial.Ok):
        ledger.apply_effect(value.step_kind, value.path, facts)
        hold_blocking('after_effect', value.path)
    return result


async def async_database_body(
    tx: perennial.AsyncCallerTransaction, value: WorkIn
) -> perennial.DatabaseStepResult[WorkOut, GenError]:
    number = await ledger.record_counted_start_async('database', value.path, DB_STEP_FACTS)
    await tx.connection.execute(DB_ROW_INSERT, (value.path,))
    return scripted_result(value, number)


def blocking_database_body(
    tx: perennial.CallerTransaction, value: WorkIn
) -> perennial.DatabaseStepResult[WorkOut, GenError]:
    number = ledger.record_counted_start('database', value.path, DB_STEP_FACTS)
    tx.connection.execute(DB_ROW_INSERT, (value.path,))
    return scripted_result(value, number)


def retry_of(name: PaletteTask) -> perennial.Retry:
    """The retry policy of a palette task, built from `RETRY_SPECS` (jitter 0, so every delay is exact)."""
    spec = RETRY_SPECS[name]
    if spec.max_attempts == 1:
        return perennial.Retry.none()
    on = _retry_on(spec)
    if planted_bug() is PlantedBug.NO_LOSS_RETRY and spec.retry_on & LOSS_ONLY:
        return perennial.Retry.none()
    delay = TIME_UNIT * spec.delay_units if spec.delay_units else FAST_RETRY_DELAY
    if name == EXPONENTIAL_TASK:
        return perennial.Retry.exponential(
            max_attempts=spec.max_attempts, base=FAST_RETRY_DELAY, max_delay=EXPONENTIAL_MAX_DELAY, jitter_pct=0, on=on
        )
    return perennial.Retry.fixed(max_attempts=spec.max_attempts, delay=delay, on=on)


def _retry_on(spec: RetrySpec) -> tuple[type[perennial.Error] | perennial.BuiltInCode, ...]:
    if spec.retry_on == DECLARED_ONLY:
        return (GenError,)
    if spec.retry_on == LOSS_ONLY:
        return LOSS_CODES
    assert spec.retry_on == BOTH_TRIGGERS, f'unknown trigger set {spec.retry_on}'
    return (GenError, *LOSS_CODES)


FANOUT_LIMIT: Final = perennial.RunLimit('gen_fanout_places', initial_max_open=FANOUT_PLACES, when_full=perennial.WhenFull.WAIT)
REFUSE_LIMIT: Final = perennial.RunLimit(
    'gen_refuse_place', initial_max_open=RUN_LIMIT_PLACES, when_full=perennial.WhenFull.REFUSE
)
WAIT_LIMIT: Final = perennial.RunLimit('gen_wait_place', initial_max_open=RUN_LIMIT_PLACES, when_full=perennial.WhenFull.WAIT)


def run_limit_of(name: PaletteTask) -> perennial.RunLimit | perennial.KeyedRunLimit | None:
    """The run limit that a palette task names (design 1.2)."""
    match name:
        case 'gen_task_fanout':
            return FANOUT_LIMIT.per_creating_run()
        case 'gen_task_refuse':
            return REFUSE_LIMIT
        case 'gen_task_wait':
            return WAIT_LIMIT
        case (
            'gen_task_none'
            | 'gen_task_declared'
            | 'gen_task_loss'
            | 'gen_task_exponential'
            | 'gen_task_slow'
            | 'gen_db_step'
            | 'gen_db_step_retry'
            | 'gen_hook_task'
        ):
            return None


def define_task(name: PaletteTask, placement: Placement) -> perennial.Task[WorkIn, WorkOut, GenError]:
    """One queued palette task. The body form follows the placement."""
    decorator = perennial.task(
        name,
        execution=placement.execution,
        timeout=body_timeout(),
        retry=retry_of(name),
        run_limit=run_limit_of(name),
    )
    if placement.blocking:

        @decorator
        def blocking_task(attempt: perennial.Attempt, value: WorkIn) -> perennial.TaskResult[WorkOut, GenError]:
            return blocking_body(attempt, value)

        return blocking_task

    @decorator
    async def async_task(attempt: perennial.AsyncAttempt, value: WorkIn) -> perennial.TaskResult[WorkOut, GenError]:
        return await async_body(attempt, value)

    return async_task


def define_database_task(name: PaletteTask, placement: Placement) -> perennial.DatabaseStepTask[WorkIn, WorkOut, GenError]:
    """One database step task. The body form follows the placement; a database step has no execution word."""
    assert name in DATABASE_TASKS, f'{name} is not a database step'
    decorator = perennial.database_step_task(name, timeout=body_timeout(), retry=retry_of(name))
    if placement.blocking:

        @decorator
        def blocking_step(tx: perennial.CallerTransaction, value: WorkIn) -> perennial.DatabaseStepResult[WorkOut, GenError]:
            return blocking_database_body(tx, value)

        return blocking_step

    @decorator
    async def async_step(tx: perennial.AsyncCallerTransaction, value: WorkIn) -> perennial.DatabaseStepResult[WorkOut, GenError]:
        return await async_database_body(tx, value)

    return async_step


@dataclass(frozen=True, slots=True)
class TaskSet:
    """Every task of one palette, by the name of the palette spec. The interpreters call them as `tasks.<name>`, so the
    body scan of `perennial check` finds each call by its name."""

    gen_task_none: perennial.Task[WorkIn, WorkOut, GenError]
    gen_task_declared: perennial.Task[WorkIn, WorkOut, GenError]
    gen_task_loss: perennial.Task[WorkIn, WorkOut, GenError]
    gen_task_exponential: perennial.Task[WorkIn, WorkOut, GenError]
    gen_task_slow: perennial.Task[WorkIn, WorkOut, GenError]
    gen_task_fanout: perennial.Task[WorkIn, WorkOut, GenError]
    gen_task_refuse: perennial.Task[WorkIn, WorkOut, GenError]
    gen_task_wait: perennial.Task[WorkIn, WorkOut, GenError]
    gen_db_step: perennial.DatabaseStepTask[WorkIn, WorkOut, GenError]
    gen_db_step_retry: perennial.DatabaseStepTask[WorkIn, WorkOut, GenError]
    gen_hook_task: perennial.Task[perennial.StepEndHookInput[WorkIn, WorkOut, GenError], WorkOut, GenError]


def define_hook_task(placement: Placement, hook_log: HookLog) -> perennial.Task[perennial.StepEndHookInput[WorkIn, WorkOut, GenError], WorkOut, GenError]:
    """The one end hook task (R56): a step end hook records its start and effect under `<subject>.hook`."""
    decorator = perennial.task('gen_hook_task', execution=placement.execution, timeout=body_timeout(), retry=perennial.Retry.none())
    if placement.blocking:

        @decorator
        def blocking_hook(attempt: perennial.Attempt, value: perennial.StepEndHookInput[WorkIn, WorkOut, GenError]) -> perennial.TaskResult[WorkOut, GenError]:
            subject = value.input.path
            path = f'{subject}.hook'
            hook_log.append(HookRecord(path, subject, perennial.TaskRunRef.of_id(attempt.run_id)))
            facts = facts_of(attempt)
            ledger.record_start('hook', path, facts, task_run_id=str(attempt.run_id), input_digest=None)
            ledger.apply_effect('hook', path, facts)
            return perennial.Ok(WorkOut(path=path))

        return blocking_hook

    @decorator
    async def async_hook(attempt: perennial.AsyncAttempt, value: perennial.StepEndHookInput[WorkIn, WorkOut, GenError]) -> perennial.TaskResult[WorkOut, GenError]:
        subject = value.input.path
        path = f'{subject}.hook'
        hook_log.append(HookRecord(path, subject, perennial.TaskRunRef.of_id(attempt.run_id)))
        facts = facts_of(attempt)
        await ledger.record_start_async('hook', path, facts, task_run_id=str(attempt.run_id), input_digest=None)
        await ledger.apply_effect_async('hook', path, facts)
        return perennial.Ok(WorkOut(path=path))

    return async_hook


def build_tasks(plan: ModePlan, hook_log: HookLog) -> TaskSet:
    """The tasks of a mode plan."""
    return TaskSet(
        gen_task_none=define_task('gen_task_none', plan.tasks['gen_task_none']),
        gen_task_declared=define_task('gen_task_declared', plan.tasks['gen_task_declared']),
        gen_task_loss=define_task('gen_task_loss', plan.tasks['gen_task_loss']),
        gen_task_exponential=define_task('gen_task_exponential', plan.tasks['gen_task_exponential']),
        gen_task_slow=define_task('gen_task_slow', plan.tasks['gen_task_slow']),
        gen_task_fanout=define_task('gen_task_fanout', plan.tasks['gen_task_fanout']),
        gen_task_refuse=define_task('gen_task_refuse', plan.tasks['gen_task_refuse']),
        gen_task_wait=define_task('gen_task_wait', plan.tasks['gen_task_wait']),
        gen_db_step=define_database_task('gen_db_step', plan.tasks['gen_db_step']),
        gen_db_step_retry=define_database_task('gen_db_step_retry', plan.tasks['gen_db_step_retry']),
        gen_hook_task=define_hook_task(plan.tasks['gen_hook_task'], hook_log),
    )
