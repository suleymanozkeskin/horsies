"""The upgrade of a database that the released 0.9.0 installed and used, with live processes of both builds.

    python run.py --old <python of 0.9.0> --new <python of this build> --server <URL> [--case <name> ...] [--list]

Each python is the interpreter of an environment with the wheel of its build and psycopg. `--server` is the URL of a PostgreSQL server;
each case creates a database of its own there and drops it at the end. The cases run one after the other, and each one runs alone too.

It prints a line for each fact that holds. Exit codes: 0 every case holds, 1 a case does not (its first wrong fact is printed, and
its database stays), 2 a wrong call. It stops only the processes that it started.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final
from urllib.parse import urlsplit, urlunsplit

import psycopg

HERE: Final = Path(__file__).resolve().parent
BOUND_S: Final = 60.0
"""The longest wait for one fact. A worker is up in seconds, and a killed one is declared dead in about 10 s."""
OLD, NEW = 'old', 'new'
BLOCKED: Final = 'SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS'
NEWER: Final = 'DATABASE_SCHEMA_NEWER_THAN_CLIENT'
OLDER: Final = 'DATABASE_SCHEMA_OLDER_THAN_CLIENT'
LOST: Final = 'ATTEMPT_LOST_WITH_WORKER'
STATE_OF_WORKER: Final = """
    SELECT CASE WHEN dead_at IS NOT NULL THEN 'dead' WHEN stopped_at IS NOT NULL THEN 'stopped' ELSE 'live' END
    FROM perennial.perennial_workers WHERE pid = %s ORDER BY worker_id DESC LIMIT 1
"""


class Failed(Exception):
    """A fact of the upgrade that does not hold."""


def hold(fact: bool, what: str) -> None:
    if not fact:
        raise Failed(what)
    print(f'  ok: {what}', flush=True)


def wait(what: str, look: Callable[[], bool], bound_s: float = BOUND_S) -> None:
    end = time.monotonic() + bound_s
    while not look():
        if time.monotonic() > end:
            raise Failed(f'{what}: not within {bound_s} s')
        time.sleep(0.1)
    print(f'  ok: {what}', flush=True)


@dataclass(slots=True)
class Process:
    """A worker or an app with its output in a file, so that a full pipe never stops it."""

    process: subprocess.Popen[bytes]
    log: Path

    def said(self) -> str:
        return self.log.read_text(encoding='utf-8', errors='replace')

    def ended(self, what: str, bound_s: float = BOUND_S) -> int:
        try:
            return self.process.wait(timeout=bound_s)
        except subprocess.TimeoutExpired as cause:
            raise Failed(f'{what} did not end within {bound_s} s:\n{self.said()[-2000:]}') from cause


@dataclass(slots=True)
class Stage:
    """One case: its database, and the processes that it started."""

    pythons: dict[str, str]
    url: str
    folder: Path
    database: psycopg.Connection[tuple[Any, ...]]
    started: list[Process] = field(default_factory=list[Process])

    def begin(self, build: str, command: list[str], **more: str) -> Process:
        log = self.folder / f'{len(self.started)}-{build}.log'
        environment = os.environ | {'UPGRADE_DATABASE_URL': self.url, 'PYTHONPATH': str(HERE), **more}
        with log.open('wb') as output:
            process = Process(
                subprocess.Popen(command, cwd=HERE, env=environment, stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT, start_new_session=True), log,
            )
        self.started.append(process)
        return process

    def worker(self, build: str, name: str, *, hold_bodies: bool = False) -> Process:
        program = str(Path(self.pythons[build]).parent / 'perennial')
        return self.begin(build, [program, 'worker', 'upgrade_app:app'], UPGRADE_WORKER_NAME=name, UPGRADE_HOLD='1' if hold_bodies else '0')

    def live_worker(self, build: str, name: str, *, hold_bodies: bool = False) -> Process:
        worker = self.worker(build, name, hold_bodies=hold_bodies)
        wait(f'the {build} worker {name} is live', lambda: self.state_of(worker) == 'live')
        return worker

    def app(self, build: str, *words: str) -> Any:
        """Runs one command of the app to its end, and gives the JSON value of its last line."""
        asked = self.begin(build, [self.pythons[build], 'upgrade_app.py', *words])
        if asked.ended(f'{words[0]} of the {build} app', 2 * BOUND_S) != 0:
            raise Failed(f'{words[0]} of the {build} app failed:\n{asked.said()[-3000:]}')
        return json.loads(asked.said().strip().splitlines()[-1])

    def one(self, query: str, *values: object) -> Any:
        row = self.database.execute(query.encode(), values).fetchone()
        return None if row is None else row[0]

    def state_of(self, worker: Process) -> str | None:
        if self.one("SELECT to_regclass('perennial.perennial_workers')") is None:
            return None
        return self.one(STATE_OF_WORKER, worker.process.pid)

    def versions(self) -> list[int]:
        return [int(row[0]) for row in self.database.execute('SELECT version FROM perennial.perennial_migrations ORDER BY 1').fetchall()]

    def drain(self, worker: Process, what: str) -> None:
        worker.process.send_signal(signal.SIGTERM)
        hold(worker.ended(what) == 0, f'{what} stops at SIGTERM with exit code 0')

    def kill(self, worker: Process) -> None:
        """The worker and its children, as when their host dies."""
        with contextlib.suppress(ProcessLookupError):
            os.killpg(worker.process.pid, signal.SIGKILL)
        worker.process.wait()

    def refused(self, build: str, code: str, what: str) -> None:
        worker = self.worker(build, f'refused-{len(self.started)}')
        hold(worker.ended(what) != 0 and code in worker.said(), f'{what}: {code}')


def bodies(stage: Stage, value: int) -> list[int]:
    return [int(row[0]) for row in stage.database.execute('SELECT attempt FROM public.upgrade_bodies WHERE value = %s ORDER BY attempt', (value,)).fetchall()]


def flat(runs: dict[str, tuple[str, int]], names: list[str]) -> list[str]:
    """`<kind> <id>` of each named run, for the command line of the app."""
    return [word for name in names for word in (runs[name][0], name)]


# --- The cases ------------------------------------------------------------------------------------------------------------------


def the_work_of_0_9_0_goes_on(stage: Stage) -> None:
    """Ended runs read the same, and the open runs of 0.9.0 end right under this build, also two inline steps that a kill left open."""
    first = stage.live_worker(OLD, 'first', hold_bodies=True)
    hold(stage.versions() == [1], '0.9.0 installs version 1')
    done_plan = ['double', '1', 'steps', '2', 'pair', '3']
    done = dict(zip(stage.app(OLD, 'start', *done_plan), done_plan[::2], strict=True))
    done_words = [word for run, kind in done.items() for word in (kind, run)]
    ends_before = stage.app(OLD, 'wait', *done_words)
    hold(all('Completed' in end for end in ends_before), 'a task, a durable run and a graph end under 0.9.0')
    read_before = stage.app(OLD, 'read', *done_words)

    retried, once, waits, sleeps = stage.app(OLD, 'start', 'inline', '10', 'inline_once', '20', 'waits', '30', 'sleeps', '40')
    wait('both inline bodies run', lambda: bodies(stage, 10) == [1] and bodies(stage, 20) == [1])
    # Another 0.9.0 worker declares the killed one dead. It stops before its recovery touches the work of the dead one.
    second = stage.live_worker(OLD, 'second')
    stage.kill(first)
    wait('the second worker declares the killed one dead', lambda: stage.state_of(first) == 'dead')
    stage.drain(second, 'the second worker')
    hold(bodies(stage, 10) == [1] and bodies(stage, 20) == [1], 'no inline body ran again under 0.9.0')
    (queued,) = stage.app(OLD, 'start', 'double', '50')

    hold(stage.app(NEW, 'probe') == OLDER, f'an app of this build is refused before the migration: {OLDER}')
    stage.live_worker(NEW, 'new')
    hold(stage.versions()[0] == 1 and len(stage.versions()) > 1, f'the first worker of this build installs its chain: {stage.versions()}')
    hold(stage.app(NEW, 'read', *done_words) == read_before, 'the ended runs read the same as under 0.9.0')
    hold(stage.app(NEW, 'wait', *done_words) == ends_before, 'the ends of the ended runs are the same')

    hold('Sent' in stage.app(NEW, 'signal', waits, '30'), 'this build sends a signal to a run of 0.9.0')
    ends = stage.app(NEW, 'wait', 'inline', retried, 'inline_once', once, 'waits', waits, 'sleeps', sleeps, 'double', queued)
    for end, wanted, what in zip(
        ends, ("'COMPLETED 12'", f"'{LOST}'", '1030', '40', '100'),
        ('the inline step with a retry ran again', 'the inline step without a retry is lost with its worker', 'the run that waited got its signal',
         'the run that slept woke up', 'the task that nobody had claimed ran'), strict=True,
    ):
        hold('Completed' in end and wanted in end, f'{what}: {end[:110]}')
    hold(bodies(stage, 10) == [1, 2] and bodies(stage, 20) == [1], 'the retried body ran twice, and the other one once')
    hold(stage.one('SELECT count(*) FROM perennial.perennial_workflow_runs WHERE quarantined_at IS NOT NULL') == 0, 'no run is quarantined')
    after = stage.app(NEW, 'start', 'steps', '60', 'pair', '70')
    hold(all('Completed' in end for end in stage.app(NEW, 'wait', 'steps', after[0], 'pair', after[1])), 'new runs end under this build')


def a_live_0_9_0_worker_blocks_the_migration(stage: Stage) -> None:
    old = stage.live_worker(OLD, 'old')
    stage.refused(NEW, BLOCKED, 'a worker of this build beside a live 0.9.0 worker')
    hold(stage.versions() == [1] and stage.state_of(old) == 'live', 'the database did not change, and the 0.9.0 worker lives')
    (run,) = stage.app(OLD, 'start', 'steps', '1')
    hold('Completed' in stage.app(OLD, 'wait', 'steps', run)[0], '0.9.0 goes on')
    stage.drain(old, 'the 0.9.0 worker')
    stage.live_worker(NEW, 'new')
    stage.refused(OLD, NEWER, 'a 0.9.0 worker after the migration')


def the_killed_last_0_9_0_worker_does_not_block_for_ever(stage: Stage) -> None:
    """Nobody else is left to declare it dead, as when the only host of 0.9.0 dies."""
    old = stage.live_worker(OLD, 'old')
    stage.kill(old)

    def starts() -> bool:
        worker = stage.worker(NEW, f'new-{len(stage.started)}')
        end = time.monotonic() + BOUND_S
        while time.monotonic() < end:
            if stage.state_of(worker) == 'live':
                return True
            if worker.process.poll() is not None:
                hold(BLOCKED in worker.said(), f'a worker of this build is refused: {BLOCKED}')
                time.sleep(3.0)
                return False
            time.sleep(0.1)
        raise Failed('the worker of this build neither starts nor ends')

    wait('a worker of this build starts after the death of the last 0.9.0 worker', starts)


def an_open_0_9_0_app_is_refused_at_a_later_call(stage: Stage) -> None:
    old = stage.live_worker(OLD, 'old')
    app = stage.begin(OLD, [stage.pythons[OLD], 'upgrade_app.py', 'send-until-refused'])
    wait('the 0.9.0 app sends', lambda: 'SENT' in app.said())
    stage.drain(old, 'the 0.9.0 worker')
    stage.live_worker(NEW, 'new')
    hold(app.ended('the 0.9.0 app') == 0 and app.said().strip().endswith(f'"{NEWER}"'), f'the open 0.9.0 app is refused later: {NEWER}')


def a_0_9_0_worker_that_starts_during_the_migration_is_refused(stage: Stage) -> None:
    stage.drain(stage.live_worker(OLD, 'first'), 'the first 0.9.0 worker')
    # The migration records its version at its end. This lock holds it there, with its other locks taken.
    with psycopg.connect(stage.url) as blocker:
        blocker.execute('LOCK TABLE perennial.perennial_migrations IN SHARE MODE')
        new = stage.worker(NEW, 'new')
        wait('the migration waits before its end', lambda: bool(stage.one(
            "SELECT count(*) FROM pg_locks WHERE relation = 'perennial.perennial_migrations'::regclass AND NOT granted",
        )))
        late = stage.worker(OLD, 'late')
        time.sleep(3.0)
        hold(late.process.poll() is None and stage.state_of(late) is None, 'the late 0.9.0 worker waits and is not registered')
        blocker.rollback()
    wait('the worker of this build is live', lambda: stage.state_of(new) == 'live')
    hold(late.ended('the late 0.9.0 worker') != 0 and NEWER in late.said(), f'the late 0.9.0 worker is refused: {NEWER}')
    hold(stage.state_of(late) is None, 'the late 0.9.0 worker never registered')


CASES: Final[dict[str, Callable[[Stage], None]]] = {case.__name__: case for case in (
    the_work_of_0_9_0_goes_on, a_live_0_9_0_worker_blocks_the_migration, the_killed_last_0_9_0_worker_does_not_block_for_ever,
    an_open_0_9_0_app_is_refused_at_a_later_call, a_0_9_0_worker_that_starts_during_the_migration_is_refused,
)}


@contextlib.contextmanager
def stage_of(name: str, server: str, pythons: dict[str, str]) -> Iterator[Stage]:
    """A new database for the case. It is dropped when the case holds, and stays for a look when it does not."""
    database = f'perennial_upgrade_{os.getpid()}_{list(CASES).index(name)}'
    url = urlunsplit(urlsplit(server)._replace(path=f'/{database}'))
    with psycopg.connect(server, autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE {database}'.encode())
    with tempfile.TemporaryDirectory() as folder, psycopg.connect(url, autocommit=True) as connection:
        connection.execute('CREATE TABLE public.upgrade_bodies (value int NOT NULL, attempt int NOT NULL)')
        stage = Stage(pythons, url, Path(folder), connection)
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
                    stage.kill(process)
    with psycopg.connect(server, autocommit=True) as admin:
        admin.execute(f'DROP DATABASE {database} WITH (FORCE)'.encode())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--old', metavar='PYTHON')
    parser.add_argument('--new', metavar='PYTHON')
    parser.add_argument('--server', metavar='URL')
    parser.add_argument('--case', action='append', choices=list(CASES), default=[])
    parser.add_argument('--list', action='store_true')
    given = parser.parse_args()
    if given.list:
        print('\n'.join(CASES))
        return 0
    if not (given.old and given.new and given.server):
        parser.error('--old, --new and --server are needed')
    red: list[str] = []
    for name in given.case or CASES:
        print(name, flush=True)
        try:
            with stage_of(name, given.server, {OLD: given.old, NEW: given.new}) as stage:
                CASES[name](stage)
        except Failed as fact:
            print(f'  FAILED: {fact}', flush=True)
            red.append(name)
    print(f'{len(given.case or CASES) - len(red)} of {len(given.case or CASES)} cases hold' + (f'; not: {", ".join(red)}' if red else ''))
    return 1 if red else 0


if __name__ == '__main__':
    raise SystemExit(main())
