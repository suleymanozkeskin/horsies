"""Scenario OBS-01: programs on a worker with a metrics endpoint on `PERENNIAL_METRICS_PORT`.

The shared_async plan of the CMP-01 programme runs on one worker with `Telemetry(metrics=...)`, and the test
scrapes its `/metrics` endpoint and compares the series with the database history.

The durable function `obs01_receiver` takes the letter with the match key of its input and ends. A letter with another
match key stays with the run to its end. The task `obs01_receiver_ended` starts when the run ends.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, mixed_worker
from tests.e2e.scenarios.programs.fulfilment import (
    ISOLATED_PROCESSES,
    SEATS_PER_SHARED_PROCESS,
    Program,
    uniform,
)
from tests.e2e.scenarios.programs.fulfilment import program as cmp01_program

METRICS_PORT_VARIABLE: Final = 'PERENNIAL_METRICS_PORT'
PLAN: Final = uniform(Mode.SHARED_ASYNC)
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
LETTER_WINDOW: Final = timedelta(minutes=5)
"""The bound of the wait for a letter: far above the run time of the scenario, so only a letter ends the wait."""


@functools.cache
def program() -> Program:
    return cmp01_program(PLAN)


@perennial.signal('obs01_letter', buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Letter(perennial.Signal):
    text: str


@dataclass(frozen=True)
class ReceiverIn:
    awaited: str
    """The match key of the letter that the run takes."""


@dataclass(frozen=True)
class ReceiverOut:
    text: str


@dataclass(frozen=True)
class ReceiverProgram:
    definitions: perennial.Definitions
    receiver: perennial.DurableFunction[ReceiverIn, ReceiverOut, None]


@functools.cache
def receiver_program() -> ReceiverProgram:
    execution = Mode.ISOLATED.execution

    @perennial.task('obs01_receiver_ended', execution=execution, timeout=BODY_TIMEOUT)
    async def receiver_ended(
        attempt: perennial.AsyncAttempt, value: perennial.RunEndHookInput[ReceiverIn, ReceiverOut, Any]
    ) -> perennial.TaskResult[ReceiverOut]:
        _ = attempt
        return perennial.Ok(ReceiverOut(text=value.input.awaited))

    @perennial.durable_function(
        'obs01_receiver', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Letter,),
        end_hooks=(perennial.EndHook.task(receiver_ended),),
    )
    async def receiver(ctx: perennial.AsyncWorkflowContext, value: ReceiverIn) -> perennial.WorkflowResult[ReceiverOut]:
        match await ctx.wait(Letter.arrival(match_key=value.awaited), until=LETTER_WINDOW):
            case perennial.SignalReceived(payload=Letter(text=text)):
                return perennial.Ok(ReceiverOut(text=text))
            case other:
                raise RuntimeError(f'obs01_receiver: the wait for {value.awaited} gave {other}')

    return ReceiverProgram(
        definitions=perennial.Definitions(tasks=(receiver_ended,), workflows=(receiver,)), receiver=receiver
    )


def _app(definitions: perennial.Definitions, worker: perennial.Worker) -> perennial.AsyncPerennial:
    port_text = environment.optional_variable(METRICS_PORT_VARIABLE)
    created = perennial.AsyncPerennial.create(
        definitions,
        database=perennial.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)),
        worker=worker,
        telemetry=perennial.Telemetry(metrics=None if port_text is None else perennial.MetricsEndpoint(port=int(port_text))),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_shared_async':
            worker = mixed_worker(
                f'cmp01-metrics-{PLAN.label}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS
            )
            return _app(program().definitions, worker)
        case 'app_isolated':
            return _app(receiver_program().definitions, mixed_worker('obs01-receiver', isolated=2, shared_seats=1))
        case _:
            raise AttributeError(name)
