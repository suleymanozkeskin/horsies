# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Runs one case on the test runtime in a database of its own and gives its observation (design 3.3).

The runner creates the database, the ledger and the table of the database steps, creates the test runtime, drives the case,
observes it, closes the runtime and drops the database. It measures the time of each part.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass

import horsies
import psycopg
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e.generated.case import Case
from tests.e2e.generated.driver import Driven, EngineFailure, GridViolation, drive
from tests.e2e.generated.observe import observe
from tests.e2e.generated.palette import palette
from tests.e2e.generated.tasks import DB_ROWS_SCHEMA
from tests.e2e.generated.views import JsonObject
from tests.e2e.scenarios import ledger

DATABASE_URL_VARIABLE = ledger.DATABASE_URL_VARIABLE
"""The variable that names the database in the process: the bodies of the test runtime read it (`ledger`)."""


@dataclass(frozen=True, slots=True)
class CaseTimes:
    """Seconds of each part of one case: database and runtime creation, the drive, the observation, the clean-up."""

    create: float
    drive: float
    observe: float
    close: float

    @property
    def total(self) -> float:
        return self.create + self.drive + self.observe + self.close


@dataclass(frozen=True, slots=True)
class CaseObserved:
    """A driven and observed case."""

    observation: JsonObject
    driven: Driven
    times: CaseTimes


@dataclass(frozen=True, slots=True)
class CaseNotObserved:
    """A case that left the grid or met a refusal of the engine: a harness failure, not an observation. `times`: the parts
    that ran."""

    failure: GridViolation | EngineFailure
    seed: str
    times: CaseTimes


async def _close(runtime: horsies.TestRuntime) -> None:
    """Closes the runtime of a case. A case can arm a crash point that its work never reaches, or replace one: the driver
    reports each point as armed and as fired, so the defect of the close about it is no failure of the case."""
    try:
        await runtime.close()
    except horsies.HorsiesDefect as defect:
        if 'armed a fault that never happened' not in defect.cause:
            raise


async def run_case(case: Case) -> CaseObserved | CaseNotObserved:
    """Runs `case` in a fresh database. The process variable `DATABASE_URL` names that database while the case runs."""
    pal = palette(case.mode)
    pal.read_log.clear()
    pal.send_log.clear()
    pal.start_log.clear()
    pal.hook_log.clear()
    started = time.monotonic()
    admin_url, name, url = create_temp_database()
    try:
        ledger.install(url)
        with psycopg.connect(url, autocommit=True) as connection:
            connection.execute(DB_ROWS_SCHEMA)
        os.environ[DATABASE_URL_VARIABLE] = url
        created = await horsies.TestRuntime.create(pal.definitions, url=url)
        if not isinstance(created, horsies.Ok):
            raise AssertionError(f'seed {case.seed}: the test runtime was refused: {created.error!r}')
        runtime = created.value
        created_at = time.monotonic()
        try:
            driven = await drive(case, pal, runtime)
            driven_at = time.monotonic()
            if not isinstance(driven, Driven):
                return CaseNotObserved(driven, case.seed, CaseTimes(created_at - started, driven_at - created_at, 0.0, 0.0))
            observation = await observe(case, pal, runtime.app, url, driven)
            observed_at = time.monotonic()
            if isinstance(observation, EngineFailure):
                return CaseNotObserved(
                    observation, case.seed, CaseTimes(created_at - started, driven_at - created_at, observed_at - driven_at, 0.0)
                )
        finally:
            closing = time.monotonic()
            await _close(runtime)
        closed_at = time.monotonic()
        times = CaseTimes(created_at - started, driven_at - created_at, observed_at - driven_at, closed_at - closing)
        return CaseObserved(observation, driven, times)
    finally:
        drop_temp_database(admin_url, name)
