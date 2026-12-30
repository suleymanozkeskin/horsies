"""A database that another release installed is refused, and nothing in it changes. With live processes of both releases.

    python run.py --released <python of 0.9.0> --this <python of this build> --server <URL> [--pg-dump <command>]

Each python is the interpreter of an environment with the wheel of its release. `--this` needs psycopg too, and it is the one that
runs this program. `--server` is the URL of a PostgreSQL server; each case creates a database of its own there, and drops it when
the case holds. `--pg-dump` is a pg_dump that is not older than the server, with its arguments (default: `pg_dump`).

For each of the two cases, one release installs the database, works on it and stops. A worker and an app of the other release must
be refused with the code of the case. A dump of the whole database before and after must be the same, byte for byte, and the
release that installed the database must read the same ends and go on.

Exit codes: 0 both cases hold, 1 a case does not (its first wrong fact is printed, and its database stays), 2 a wrong call.
It stops only the processes that it started.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import shlex
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Generator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final
from urllib.parse import urlsplit, urlunsplit

import psycopg

HERE: Final = Path(__file__).resolve().parent
BOUND_S: Final = 90.0
"""The longest wait for one fact: the start of a worker, its stop, and one command of the app take seconds."""
DEPLOYMENT_PROBLEM: Final = 3
"""The exit code of a worker that is refused at its start."""


class Failed(Exception):
    """A fact that does not hold."""


@dataclass(frozen=True, slots=True)
class Release:
    name: str
    python: str


@dataclass(frozen=True, slots=True)
class Case:
    """`installs` installs the database and works on it; `refused` must be refused there with `code`."""

    installs: Release
    refused: Release
    code: str


@dataclass(frozen=True, slots=True)
class Process:
    """A process with its output in a file, so that a full pipe never stops it."""

    process: subprocess.Popen[bytes]
    log: Path

    def said(self) -> str:
        return self.log.read_text(encoding='utf-8', errors='replace')

    def ended(self, what: str) -> int:
        try:
            return self.process.wait(timeout=BOUND_S)
        except subprocess.TimeoutExpired as cause:
            raise Failed(f'{what} did not end within {BOUND_S} s:\n{self.said()[-2000:]}') from cause


@dataclass(frozen=True, slots=True)
class Stage:
    """The database of a case, and the processes that the case started."""

    url: str
    folder: Path
    database: psycopg.Connection[tuple[Any, ...]]
    pg_dump: list[str]
    started: list[Process] = field(default_factory=list[Process])

    def begin(self, release: Release, command: list[str]) -> Process:
        log = self.folder / f'{len(self.started)}-{release.name}.log'
        environment = os.environ | {'TWO_RELEASES_DATABASE_URL': self.url, 'PYTHONPATH': str(HERE)}
        with log.open('wb') as output:
            process = Process(
                subprocess.Popen(
                    command, cwd=HERE, env=environment, stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
                    start_new_session=True,
                ),
                log,
            )
        self.started.append(process)
        return process

    def worker(self, release: Release) -> Process:
        return self.begin(release, [str(Path(release.python).parent / 'perennial'), 'worker', 'small_app:app'])

    def app(self, release: Release, *words: str) -> Any:
        """Runs one command of the app to its end, and gives the JSON value of its last line."""
        what = f'`{words[0]}` of the app of {release.name}'
        asked = self.begin(release, [release.python, 'small_app.py', *words])
        if asked.ended(what) != 0:
            raise Failed(f'{what} failed:\n{asked.said()[-3000:]}')
        return json.loads(asked.said().strip().splitlines()[-1])

    def live_worker(self, release: Release) -> Process:
        worker = self.worker(release)
        end = time.monotonic() + BOUND_S
        while not self.is_registered(worker):
            if worker.process.poll() is not None or time.monotonic() > end:
                raise Failed(f'the worker of {release.name} does not come up:\n{worker.said()[-3000:]}')
            time.sleep(0.1)
        return worker

    def is_registered(self, worker: Process) -> bool:
        installed = self.database.execute("SELECT to_regclass('perennial.perennial_workers') IS NOT NULL").fetchone()
        if installed != (True,):
            return False
        found = self.database.execute('SELECT 1 FROM perennial.perennial_workers WHERE pid = %s', (worker.process.pid,))
        return found.fetchone() is not None

    def stop(self, release: Release, worker: Process) -> None:
        worker.process.send_signal(signal.SIGTERM)
        hold(worker.ended(f'the worker of {release.name}') == 0, f'the worker of {release.name} stops with exit code 0')

    def dump(self) -> bytes:
        """The whole database as SQL, without the two lines that hold a random key of each dump."""
        done = subprocess.run([*self.pg_dump, f'--dbname={self.url}'], capture_output=True, check=False, timeout=BOUND_S)
        if done.returncode != 0:
            raise Failed(f'pg_dump failed: {done.stderr.decode(errors="replace")[-1000:]}')
        return b''.join(line for line in done.stdout.splitlines(keepends=True) if not line.startswith((b'\\restrict ', b'\\unrestrict ')))


def hold(fact: bool, what: str) -> None:
    if not fact:
        raise Failed(what)
    print(f'  ok: {what}', flush=True)


def check(stage: Stage, case: Case) -> None:
    """Every fact of one case, in order."""
    installs, refused = case.installs, case.refused
    first = stage.live_worker(installs)
    ended: list[list[str]] = stage.app(installs, 'work')
    hold(all(end.startswith('Completed') for _, _, end in ended), f'{installs.name} installs the database, and a task, a durable run and a graph end')
    runs = [word for kind, run, _ in ended for word in (kind, run)]
    read = stage.app(installs, 'read', *runs)
    stage.stop(installs, first)

    before = stage.dump()
    worker = stage.worker(refused)
    code = worker.ended(f'the worker of {refused.name}')
    hold(code == DEPLOYMENT_PROBLEM and case.code in worker.said(), f'the worker of {refused.name} is refused: exit code {code}, {case.code}')
    for words in (['send'], ['read', *runs[:2]]):
        answer = str(stage.app(refused, *words))
        hold(case.code in answer, f'`{words[0]}` of the app of {refused.name} is refused: {answer[:160]}')
    hold(stage.dump() == before, f'the dump is the same as before ({len(before)} bytes)')

    second = stage.live_worker(installs)
    hold(stage.app(installs, 'read', *runs) == read, f'{installs.name} reads its runs as before')
    hold(all(end.startswith('Completed') for _, _, end in stage.app(installs, 'work')), f'{installs.name} goes on')
    stage.stop(installs, second)
    hold(stage.dump() != before, 'the dump after that work differs, so the comparison sees work')


@contextlib.contextmanager
def stage_of(server: str, number: int, pg_dump: list[str]) -> Generator[Stage]:
    """A new database. It is dropped when the case holds, and stays for a look when it does not."""
    database = f'perennial_two_releases_{os.getpid()}_{number}'
    url = urlunsplit(urlsplit(server)._replace(path=f'/{database}'))
    with psycopg.connect(server, autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE {database}'.encode())
    with tempfile.TemporaryDirectory() as folder, psycopg.connect(url, autocommit=True) as connection:
        stage = Stage(url, Path(folder), connection, pg_dump)
        try:
            yield stage
        except Failed:
            for process in stage.started:
                print(f'--- {process.log.name}\n{process.said()[-1500:]}', file=sys.stderr)
            print(f'the database {database} stays', file=sys.stderr)
            raise
        finally:
            for process in stage.started:
                if process.process.poll() is None:
                    os.killpg(process.process.pid, signal.SIGKILL)
                    process.process.wait()
    with psycopg.connect(server, autocommit=True) as admin:
        admin.execute(f'DROP DATABASE {database} WITH (FORCE)'.encode())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--released', metavar='PYTHON', required=True)
    parser.add_argument('--this', metavar='PYTHON', required=True)
    parser.add_argument('--server', metavar='URL', required=True)
    parser.add_argument('--pg-dump', metavar='COMMAND', default='pg_dump')
    given = parser.parse_args()
    released, this = Release('0.9.0', given.released), Release('this build', given.this)
    cases = (
        Case(installs=released, refused=this, code='DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH'),
        Case(installs=this, refused=released, code='DATABASE_SCHEMA_NOT_OWN_CHAIN'),
    )
    red = 0
    for number, case in enumerate(cases):
        print(f'{case.refused.name} on a database that {case.installs.name} installed', flush=True)
        try:
            with stage_of(given.server, number, shlex.split(given.pg_dump)) as stage:
                check(stage, case)
        except Failed as fact:
            print(f'  FAILED: {fact}', flush=True)
            red += 1
    print(f'{len(cases) - red} of {len(cases)} cases hold')
    return 1 if red else 0


if __name__ == '__main__':
    raise SystemExit(main())
