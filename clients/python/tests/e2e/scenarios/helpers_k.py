# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Shared reads of the worker-entry scenarios WRK-01 and WRK-02.

A file of its own: it changes none of the shared helpers. The process-fact table records what each task body saw of
its own process: pid, parent pid, `sys.flags.dev_mode` and `sys.warnoptions`.
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from typing import Final

import psycopg
import psutil
from perennial.core.worker.preload_main import PRELOAD_PROCESS_NAME
from tests import environment

PROCESS_SCHEMA: Final = """
CREATE TABLE IF NOT EXISTS e2e_process_facts (
    id bigserial PRIMARY KEY,
    body text NOT NULL,
    key text NOT NULL,
    pid integer NOT NULL,
    ppid integer NOT NULL,
    dev_mode boolean NOT NULL,
    warnoptions text[] NOT NULL
);
"""
"""One row per task-body start of WRK-01."""

_INSERT_FACT: Final = (
    'INSERT INTO e2e_process_facts (body, key, pid, ppid, dev_mode, warnoptions) VALUES (%s, %s, %s, %s, %s, %s)'
)


@dataclass(frozen=True)
class ProcessFact:
    """What one task body saw of its own process."""

    body: str
    key: str
    pid: int
    ppid: int
    dev_mode: bool
    warnoptions: tuple[str, ...]


def _url() -> str:
    url = environment.optional_variable('DATABASE_URL')
    if url is None:
        raise RuntimeError('helpers_k: DATABASE_URL is not set in this process (the harness sets it)')
    return url


def install_process_table(url: str) -> None:
    """Create the process-fact table in the scenario database."""
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute(PROCESS_SCHEMA)


def record_process(body: str, key: str) -> None:
    """Record the process facts of this body. Call only from a task body."""
    with psycopg.connect(_url(), autocommit=True) as connection:
        connection.execute(
            _INSERT_FACT,
            (body, key, os.getpid(), os.getppid(), bool(sys.flags.dev_mode), list(sys.warnoptions)),
        )


async def record_process_async(body: str, key: str) -> None:
    """Record the process facts of this async body. Call only from a task body."""
    async with await psycopg.AsyncConnection.connect(_url(), autocommit=True) as connection:
        await connection.execute(
            _INSERT_FACT,
            (body, key, os.getpid(), os.getppid(), bool(sys.flags.dev_mode), list(sys.warnoptions)),
        )


def process_facts(url: str, body: str | None = None) -> list[ProcessFact]:
    """Every recorded process fact, oldest first (optionally for one body name)."""
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            'SELECT body, key, pid, ppid, dev_mode, warnoptions FROM e2e_process_facts'
            ' WHERE %s::text IS NULL OR body = %s ORDER BY id',
            (body, body),
        ).fetchall()
    return [ProcessFact(r[0], r[1], r[2], r[3], bool(r[4]), tuple(r[5])) for r in rows]


def direct_child_pids(worker_pid: int) -> set[int]:
    """The pids of the child processes of `worker_pid` that take work now: its direct children without the preload process,
    which a worker on Linux has."""
    try:
        return {
            child.pid
            for child in psutil.Process(worker_pid).children(recursive=False)
            if child.name() != PRELOAD_PROCESS_NAME
        }
    except psutil.NoSuchProcess:
        return set()


@dataclass(frozen=True)
class _ProcessAlive:
    pass


@dataclass(frozen=True)
class _ProcessZombie:
    pass


@dataclass(frozen=True)
class _ProcessGone:
    cause: str


def _process_state(pid: int) -> _ProcessAlive | _ProcessZombie | _ProcessGone:
    try:
        status = psutil.Process(pid).status()
    except psutil.NoSuchProcess as missing:
        return _ProcessGone(cause=str(missing))
    return _ProcessZombie() if status == psutil.STATUS_ZOMBIE else _ProcessAlive()


def process_alive(pid: int) -> bool:
    """True while `pid` exists and is not a zombie."""
    return isinstance(_process_state(pid), _ProcessAlive)
