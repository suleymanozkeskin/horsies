# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario OBS-02: two builds of a permit program, and the app that a deploy check loads.

- build 1: durable `permit_review` version 1 (steps: task `lookup`, wait for the signal `Verdict`, task `file_permit`),
  and the task `isolated_report` that runs on an isolated seat. `app` of this build has no worker.
- build 2: only the durable `notice_board` and the task `note`. It drops `permit_review`, the signal `Verdict` and the
  tasks `lookup` and `file_permit`. `app` of this build has no worker.
- build 3: `permit_review` as in build 1 without `isolated_report`, served by a worker with shared async children only
  (a worker whose definitions need an isolated child is refused at `create`). `app` of this build is a worker app.
- another service: version 2 of `permit_review` that declares the signal `Verdict` with no match key
  (`other_service_definitions`). It has no worker and no app module.

`app` is the app of the build that `HORSIES_E2E_OBS02_BUILD` names, on the database `HORSIES_E2E_OBS02_URL`: the module
that `horsies check <locator> --live` loads, and the worker app of build 3 (`horsies worker <locator>`). A URL that the
configuration refuses makes the module raise, as an app module of a user does.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from collections.abc import Callable
from typing import Any, Final, Never, Protocol

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    facts_of,
    mixed_worker,
    worker_app,
)
from tests import environment

BUILD_VARIABLE: Final = 'HORSIES_E2E_OBS02_BUILD'
URL_VARIABLE: Final = 'HORSIES_E2E_OBS02_URL'
PERMIT_BUILD: Final = 1
NOTICE_BUILD: Final = 2
SHARED_WORKER_BUILD: Final = 3
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
VERDICT_WINDOW: Final = timedelta(minutes=10)
"""The until bound of the verdict wait: far above the scenario; only a missing verdict reaches it."""
PERMIT_WORKFLOW: Final = 'obs02_permit_review'
VERDICT_SIGNAL: Final = 'obs02_verdict'
SHARED_SEATS: Final = 6


@horsies.signal(VERDICT_SIGNAL, buffer_limit=2, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Verdict(horsies.Signal):
    officer: str


@horsies.signal(VERDICT_SIGNAL, buffer_limit=2)
@dataclass(frozen=True)
class VerdictWithNoKey(horsies.Signal):
    """The signal as another service declares it: the same name, and no match key."""

    officer: str


@dataclass(frozen=True)
class Permit:
    permit_id: str


@dataclass(frozen=True)
class Stamped:
    permit_id: str


@dataclass(frozen=True)
class Filed:
    permit_id: str
    officer: str


@dataclass(frozen=True)
class FileIn:
    permit_id: str
    officer: str


@dataclass(frozen=True)
class Program:
    build: int
    definitions: horsies.Definitions
    permit_review: horsies.DurableFunction[Permit, Filed, Any] | None
    isolated_report: Any | None
    lookup: Any | None
    file_permit: Any | None


class _OfPermit(Protocol):
    """An input of a task of this program: it names its permit."""

    @property
    def permit_id(self) -> str: ...


def _task[In: _OfPermit, T](
    name: str, effect: str, input_type: type[In], output_type: type[T], result_of: Callable[[In], T], execution: horsies.Execution
) -> horsies.Task[In, T, Never]:
    async def body(attempt: horsies.AsyncAttempt, value: In) -> horsies.TaskResult[T]:
        await ledger.record_start_async(effect, value.permit_id, facts_of(attempt))
        await ledger.apply_effect_async(effect, value.permit_id, facts_of(attempt))
        return horsies.Ok(result_of(value))

    body.__annotations__ = {'attempt': horsies.AsyncAttempt, 'value': input_type, 'return': horsies.TaskResult[output_type]}
    return horsies.task(name, execution=execution, timeout=BODY_TIMEOUT)(body)


@functools.cache
def program(build: int) -> Program:
    assert build in (PERMIT_BUILD, NOTICE_BUILD, SHARED_WORKER_BUILD), build
    shared = horsies.Execution.SHARED
    if build == NOTICE_BUILD:
        note = _task('obs02_note', 'note', Permit, Stamped, lambda v: Stamped(permit_id=v.permit_id), shared)

        @horsies.durable_function('obs02_notice_board', version=1, execution=shared, deadline=WORKFLOW_DEADLINE)
        async def notice_board(ctx: horsies.AsyncWorkflowContext, value: Permit) -> horsies.WorkflowResult[Stamped]:
            match await ctx.run_step(note, value):
                case horsies.Completed(done):
                    return horsies.Ok(done)
                case horsies.NotCompleted() as failure:
                    return failure

        return Program(
            build=build, definitions=horsies.Definitions(tasks=(note,), workflows=(notice_board,)), permit_review=None,
            isolated_report=None, lookup=None, file_permit=None,
        )
    lookup = _task('obs02_lookup', 'lookup', Permit, Stamped, lambda v: Stamped(permit_id=v.permit_id), shared)
    file_permit = _task(
        'obs02_file_permit', 'file', FileIn, Filed, lambda v: Filed(permit_id=v.permit_id, officer=v.officer), shared
    )
    isolated_report = _task(
        'obs02_isolated_report', 'report', Permit, Stamped, lambda v: Stamped(permit_id=v.permit_id),
        horsies.Execution.ISOLATED,
    )

    @horsies.durable_function(
        PERMIT_WORKFLOW, version=1, execution=shared, deadline=WORKFLOW_DEADLINE, signals=(Verdict,)
    )
    async def permit_review(ctx: horsies.AsyncWorkflowContext, value: Permit) -> horsies.WorkflowResult[Filed]:
        match await ctx.run_step(lookup, value):
            case horsies.NotCompleted() as failure:
                return failure
            case horsies.Completed():
                pass
        match await ctx.wait_first(Verdict.arrival(match_key=value.permit_id), until=VERDICT_WINDOW):
            case horsies.First(horsies.SignalReceived(payload=Verdict(officer=officer))):
                pass
            case horsies.TimeReached():
                raise RuntimeError(f'permit {value.permit_id}: no verdict within the window')
        match await ctx.run_step(file_permit, FileIn(permit_id=value.permit_id, officer=officer)):
            case horsies.Completed(filed):
                return horsies.Ok(filed)
            case horsies.NotCompleted() as failure:
                return failure

    tasks = (lookup, file_permit, isolated_report) if build == PERMIT_BUILD else (lookup, file_permit)
    definitions = horsies.Definitions(tasks=tasks, workflows=(permit_review,))
    return Program(
        build=build, definitions=definitions, permit_review=permit_review,
        isolated_report=isolated_report if build == PERMIT_BUILD else None, lookup=lookup, file_permit=file_permit,
    )


def other_service_definitions() -> horsies.Definitions:
    """The definitions of a service that declares the verdict signal with another match key rule."""

    @horsies.durable_function(
        PERMIT_WORKFLOW, version=2, execution=horsies.Execution.SHARED, deadline=WORKFLOW_DEADLINE, signals=(VerdictWithNoKey,)
    )
    async def permit_review(ctx: horsies.AsyncWorkflowContext, value: Permit) -> horsies.WorkflowResult[Filed]:
        match await ctx.wait_first(VerdictWithNoKey.arrival(), until=VERDICT_WINDOW):
            case horsies.First(horsies.SignalReceived(payload=VerdictWithNoKey(officer=officer))):
                return horsies.Ok(Filed(permit_id=value.permit_id, officer=officer))
            case horsies.TimeReached():
                raise RuntimeError(f'permit {value.permit_id}: no verdict within the window')

    return horsies.Definitions(workflows=(permit_review,))


def shared_async_worker(name: str) -> horsies.Worker:
    """A worker with shared async children only: it serves no isolated route."""
    return horsies.Worker(
        name,
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=SHARED_SEATS, max_drain_time=MAX_DRAIN_TIME),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def _app() -> horsies.AsyncHorsies:
    build = int(environment.required_variable(BUILD_VARIABLE))
    created = horsies.AsyncHorsies.create(
        program(build).definitions,
        database=horsies.Database(url=environment.required_variable(URL_VARIABLE)),
        worker=shared_async_worker('obs02') if build == SHARED_WORKER_BUILD else None,
    )
    match created:
        case horsies.Ok(app):
            return app
        case horsies.Err(horsies.InvalidConfig() as invalid):
            causes = '; '.join(f'{problem.code.value} {problem.subject.text}: {problem.detail}' for problem in invalid.problems)
            raise RuntimeError(f'the app of OBS-02 is refused: {causes}')


def _registrar_app() -> horsies.AsyncHorsies:
    """The worker app of build 1 with an isolated child: it registers `isolated_report` (a task that no worker has
    registered cannot be sent), and the scenario stops it at once."""
    worker = mixed_worker('obs02-registrar', isolated=1, shared_seats=SHARED_SEATS)
    return worker_app(program(PERMIT_BUILD).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app`: the app of the build that the environment names; `registrar_app`: the registrar worker app."""
    if name == 'app':
        return _app()
    if name == 'registrar_app':
        return _registrar_app()
    raise AttributeError(name)
