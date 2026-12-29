# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario OBS-03: the CMP-01 programme with OTLP trace export to a local collector stand-in.

The worker reads its collector endpoint from `PERENNIAL_OTLP_ENDPOINT` (set by the scenario harness) and passes it in
`Telemetry(otlp_trace_endpoint=...)`. The shared_async plan of the CMP-01 programme runs on one worker.
"""

from __future__ import annotations

import functools
from typing import Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import Mode, mixed_worker
from tests.e2e.scenarios.programs.fulfilment import (
    ISOLATED_PROCESSES,
    SEATS_PER_SHARED_PROCESS,
    Program,
    uniform,
)
from tests.e2e.scenarios.programs.fulfilment import program as cmp01_program
from tests import environment

OTLP_ENDPOINT_VARIABLE: Final = 'PERENNIAL_OTLP_ENDPOINT'
PLAN: Final = uniform(Mode.SHARED_ASYNC)


@functools.cache
def program() -> Program:
    return cmp01_program(PLAN)


def _app() -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        program().definitions,
        database=perennial.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)),
        worker=mixed_worker(
            f'cmp01-observed-{PLAN.label}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS
        ),
        telemetry=perennial.Telemetry(otlp_trace_endpoint=environment.optional_variable(OTLP_ENDPOINT_VARIABLE)),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == 'app_shared_async':
        return _app()
    raise AttributeError(name)
