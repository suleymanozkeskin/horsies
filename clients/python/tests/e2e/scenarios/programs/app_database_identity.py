"""Scenario OBS-02: a worker from one app database URL, which a separate app database may name."""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never

import perennial
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, mixed_worker

APP_DATABASE_NAME: Final = 'identity'
APP_DATABASE_URL_VARIABLE: Final = 'PERENNIAL_E2E_APP_DATABASE_URL'
POLL_EVERY: Final = timedelta(milliseconds=100)


@dataclass(frozen=True)
class IdIn:
    label: str


@dataclass(frozen=True)
class IdOut:
    label: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    ping: perennial.Task[IdIn, IdOut, Never]


@functools.cache
def program() -> Program:
    @perennial.task('obs02_identity_ping', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT)
    async def ping(attempt: perennial.AsyncAttempt, value: IdIn) -> perennial.TaskResult[IdOut]:
        _ = attempt
        return perennial.Ok(IdOut(label=value.label))

    return Program(definitions=perennial.Definitions(tasks=(ping,)), ping=ping)


def app_database(url: str) -> perennial.AppDatabase:
    return perennial.AppDatabase(APP_DATABASE_NAME, url=url, relay_wake=perennial.RelayWake.poll(POLL_EVERY))


def _app() -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        program().definitions,
        database=perennial.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)),
        worker=mixed_worker('obs02-identity', isolated=1, shared_seats=2),
        app_databases=(app_database(environment.required_variable(APP_DATABASE_URL_VARIABLE)),),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app':
            return _app()
        case _:
            raise AttributeError(name)
