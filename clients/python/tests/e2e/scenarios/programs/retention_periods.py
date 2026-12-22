"""Scenario RET-01: one record for each retention period under a running worker.

The task `ret01p_default` names no retention, so it takes the default of its definitions. The task
`ret01p_month_task` and the workflow `ret01p_month_flow` keep 30 days. The task `ret01p_forever` keeps its record
forever. The tasks of 2 and 25 days are short of the default and of the month: when the range of one of them is
dropped, a drop pass ran at a time at which the longer record is inside its period.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never

import horsies
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, mixed_worker, worker_app

WORKFLOW_DEADLINE: Final = timedelta(days=60)
BEFORE_DEFAULT: Final = horsies.Retention.days(2)
MONTH: Final = horsies.Retention.days(30)
BEFORE_MONTH: Final = horsies.Retention.days(25)
FOREVER: Final = horsies.Retention.forever()


@dataclass(frozen=True)
class PeriodIn:
    label: str


@dataclass(frozen=True)
class PeriodOut:
    label: str


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    default_task: horsies.Task[PeriodIn, PeriodOut, Never]
    two_day_task: horsies.Task[PeriodIn, PeriodOut, Never]
    month_task: horsies.Task[PeriodIn, PeriodOut, Never]
    twenty_five_day_task: horsies.Task[PeriodIn, PeriodOut, Never]
    forever_task: horsies.Task[PeriodIn, PeriodOut, Never]
    month_flow: horsies.DurableFunction[PeriodIn, PeriodOut, Never]


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    async def task_body(attempt: horsies.AsyncAttempt, value: PeriodIn) -> horsies.TaskResult[PeriodOut]:
        _ = attempt
        return horsies.Ok(PeriodOut(label=value.label))

    async def flow_body(ctx: horsies.AsyncWorkflowContext, value: PeriodIn) -> horsies.WorkflowResult[PeriodOut]:
        _ = ctx
        return horsies.Ok(PeriodOut(label=value.label))

    task_body.__annotations__ = {
        'attempt': horsies.AsyncAttempt,
        'value': PeriodIn,
        'return': horsies.TaskResult[PeriodOut],
    }
    flow_body.__annotations__ = {
        'ctx': horsies.AsyncWorkflowContext,
        'value': PeriodIn,
        'return': horsies.WorkflowResult[PeriodOut],
    }
    default_task = horsies.task('ret01p_default', execution=execution, timeout=BODY_TIMEOUT)(task_body)
    two_day_task = horsies.task(
        'ret01p_two_day', execution=execution, timeout=BODY_TIMEOUT, retention=BEFORE_DEFAULT
    )(task_body)
    month_task = horsies.task('ret01p_month_task', execution=execution, timeout=BODY_TIMEOUT, retention=MONTH)(
        task_body
    )
    twenty_five_day_task = horsies.task(
        'ret01p_twenty_five_day', execution=execution, timeout=BODY_TIMEOUT, retention=BEFORE_MONTH
    )(task_body)
    forever_task = horsies.task('ret01p_forever', execution=execution, timeout=BODY_TIMEOUT, retention=FOREVER)(
        task_body
    )
    month_flow = horsies.durable_function(
        'ret01p_month_flow', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, retention=MONTH
    )(flow_body)

    definitions = horsies.Definitions(
        tasks=(default_task, two_day_task, month_task, twenty_five_day_task, forever_task), workflows=(month_flow,)
    )
    return Program(
        definitions=definitions,
        default_task=default_task,
        two_day_task=two_day_task,
        month_task=month_task,
        twenty_five_day_task=twenty_five_day_task,
        forever_task=forever_task,
        month_flow=month_flow,
    )


def _app() -> horsies.AsyncHorsies:
    return worker_app(program().definitions, mixed_worker('ret01p-worker', isolated=1, shared_seats=4))


def __getattr__(name: str) -> horsies.AsyncHorsies:
    match name:
        case 'app_shared_async':
            return _app()
        case _:
            raise AttributeError(name)
