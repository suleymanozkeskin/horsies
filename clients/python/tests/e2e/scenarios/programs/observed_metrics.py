"""Scenario OBS-01: the CMP-01 programme with a worker metrics endpoint on `HORSIES_METRICS_PORT`.

The shared_async plan of the CMP-01 programme runs on one worker with `Telemetry(metrics_port=...)`, and the test
scrapes its `/metrics` endpoint and compares the series with the database history.
"""

from __future__ import annotations

import functools
from typing import Final

import horsies
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import Mode, mixed_worker
from tests.e2e.scenarios.programs.fulfilment import (
    ISOLATED_PROCESSES,
    SEATS_PER_SHARED_PROCESS,
    Program,
    uniform,
)
from tests.e2e.scenarios.programs.fulfilment import program as cmp01_program

METRICS_PORT_VARIABLE: Final = 'HORSIES_METRICS_PORT'
PLAN: Final = uniform(Mode.SHARED_ASYNC)


@functools.cache
def program() -> Program:
    return cmp01_program(PLAN)


def _app() -> horsies.AsyncHorsies:
    port_text = environment.optional_variable(METRICS_PORT_VARIABLE)
    created = horsies.AsyncHorsies.create(
        program().definitions,
        database=horsies.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)),
        worker=mixed_worker(
            f'cmp01-metrics-{PLAN.label}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS
        ),
        telemetry=horsies.Telemetry(metrics_port=None if port_text is None else int(port_text)),
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def __getattr__(name: str) -> horsies.AsyncHorsies:
    match name:
        case 'app_shared_async':
            return _app()
        case _:
            raise AttributeError(name)
