"""Scenario REF-01: deployment refusals that depend on what live workers registered.

`app_subset` is a worker of a build that registers only `ref01_known_task`, `ref01_known_flow` version 1, the queue
`ref01_queue` and the run limit `ref01_limit`. `app_conflict` is a worker whose `ref01_known_flow` version 1 has
another deadline, so registration refuses `VERSION_DEFINITION_CONFLICT` and writes nothing.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never
from zoneinfo import ZoneInfo

import horsies
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, mixed_worker, worker_app

UTC: Final = ZoneInfo('UTC')
QUEUE: Final = horsies.Queue('ref01_queue', priority=5)
ABSENT_QUEUE: Final = horsies.Queue('ref01_absent_queue', priority=5)
LIMIT: Final = horsies.RunLimit('ref01_limit', initial_max_open=2, when_full=horsies.WhenFull.REFUSE)
ABSENT_LIMIT: Final = 'ref01_absent_limit'
ABSENT_SCHEDULE: Final = 'ref01_absent_schedule'
ABSENT_TASK_NAME: Final = 'ref01_absent_task'
KNOWN_WORKFLOW_NAME: Final = 'ref01_known_flow'
ABSENT_WORKFLOW_NAME: Final = 'ref01_absent_flow'
WORKFLOW_DEADLINE: Final = timedelta(minutes=5)
CONFLICT_DEADLINE: Final = timedelta(minutes=7)
REGISTERED_RETENTION: Final = horsies.Retention.days(7)
ABSENT_RETENTION: Final = horsies.Retention.days(9)
PATTERN: Final = horsies.SchedulePattern.interval(timedelta(seconds=60))


@dataclass(frozen=True)
class RefIn:
    label: str


@dataclass(frozen=True)
class RefOut:
    label: str


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    known_task: horsies.Task[RefIn, RefOut, Never]
    absent_task: horsies.Task[RefIn, RefOut, Never]
    known_flow: horsies.DurableFunction[RefIn, RefOut, Any]
    absent_flow: horsies.DurableFunction[RefIn, RefOut, Any]


def _task(name: str) -> horsies.Task[RefIn, RefOut, Never]:
    async def body(attempt: horsies.AsyncAttempt, value: RefIn) -> horsies.TaskResult[RefOut]:
        _ = attempt
        return horsies.Ok(RefOut(label=value.label))

    body.__annotations__ = {'attempt': horsies.AsyncAttempt, 'value': RefIn, 'return': horsies.TaskResult[RefOut]}
    return horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        timeout=BODY_TIMEOUT,
        queue=QUEUE,
        retention=REGISTERED_RETENTION,
        run_limit=LIMIT,
    )(body)


def _flow(name: str, deadline: timedelta) -> horsies.DurableFunction[RefIn, RefOut, Any]:
    async def body(ctx: horsies.AsyncWorkflowContext, value: RefIn) -> horsies.WorkflowResult[RefOut]:
        _ = ctx
        return horsies.Ok(RefOut(label=value.label))

    body.__annotations__ = {
        'ctx': horsies.AsyncWorkflowContext,
        'value': RefIn,
        'return': horsies.WorkflowResult[RefOut],
    }
    return horsies.durable_function(
        name,
        version=1,
        execution=horsies.Execution.SHARED,
        deadline=deadline,
        retention=REGISTERED_RETENTION,
    )(body)


def program() -> Program:
    known_task = _task('ref01_known_task')
    absent_task = _task(ABSENT_TASK_NAME)
    known_flow = _flow(KNOWN_WORKFLOW_NAME, WORKFLOW_DEADLINE)
    absent_flow = _flow(ABSENT_WORKFLOW_NAME, WORKFLOW_DEADLINE)
    definitions = horsies.Definitions(tasks=(known_task, absent_task), workflows=(known_flow, absent_flow))
    return Program(
        definitions=definitions,
        known_task=known_task,
        absent_task=absent_task,
        known_flow=known_flow,
        absent_flow=absent_flow,
    )


def _app(definitions: horsies.Definitions) -> horsies.AsyncHorsies:
    return worker_app(definitions, mixed_worker('ref01-worker', isolated=1, shared_seats=2))


def _subset_app() -> horsies.AsyncHorsies:
    prog = program()
    return _app(horsies.Definitions(tasks=(prog.known_task,), workflows=(prog.known_flow,)))


def _conflict_app() -> horsies.AsyncHorsies:
    conflict = _flow(KNOWN_WORKFLOW_NAME, CONFLICT_DEADLINE)
    return _app(horsies.Definitions(workflows=(conflict,)))


def __getattr__(name: str) -> horsies.AsyncHorsies:
    match name:
        case 'app_subset':
            return _subset_app()
        case 'app_conflict':
            return _conflict_app()
        case _:
            raise AttributeError(name)
