# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Count the database work of each operation with one live worker, and write one JSON file for each window.

Run from `clients/python`, with the variables of the test database set:

    .venv/bin/python -m tests.e2e.statement_costs.measure <output folder> <workers beside the first> [operation ...]

Each window has one operation with one number of units. The worker is idle at both edges. The idle window at the start
gives the transactions that a worker makes with no work, per second.
"""

from __future__ import annotations

import asyncio
import json
import pathlib
import sys
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final
from urllib.parse import urlsplit, urlunsplit

import psycopg

import horsies
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e.scenarios.harness import Workers, open_app, serving_worker_id, when_range_open
from tests.e2e.statement_costs import programs
from tests.e2e.statement_costs.counting_proxy import CountingProxy, SeenTransaction

WAL_WORK_SQL: Final = pathlib.Path(__file__).resolve().parents[5] / 'core/src/sql_tests/workflow_measures/wal_work.sql'
QUIET_SECONDS: Final = 1.5
"""How long a window stays open after the end of its work: the last notices and the feed order come after the end."""
IDLE_SECONDS: Final = 20.0
END_BOUND: Final = timedelta(minutes=10)
UNITS: Final = (1, 11, 101)
LONG_UNITS: Final = (1, 11, 101, 401)
READS: Final = 10
BATCH_BOUND_SECONDS: Final = 60.0

ROWS_SQL: Final = """
    SELECT regexp_replace(relname::text, '_c[0-9]+_[0-9]+', ''), sum(n_tup_ins), sum(n_tup_upd), sum(n_tup_hot_upd),
           sum(n_tup_del), sum(coalesce(seq_tup_read, 0)), sum(coalesce(idx_tup_fetch, 0))
    FROM pg_stat_user_tables WHERE schemaname = 'horsies' GROUP BY 1"""


def through(url: str, port: int) -> str:
    """The database URL with the address of a proxy."""
    parts = urlsplit(url)
    user = parts.netloc.rpartition('@')[0]
    return urlunsplit(parts._replace(netloc=f'{user}@127.0.0.1:{port}'))


@dataclass(frozen=True)
class WalRemoved:
    """The WAL of a window cannot be read: the server removed a segment of it."""

    detail: str


class Counters:
    """The WAL position and the row counters of the measured database, read on a connection beside the proxies."""

    def __init__(self, url: str) -> None:
        self.connection = psycopg.connect(url, autocommit=True)
        # SAFETY: the file is a constant of the repository
        self.connection.execute(WAL_WORK_SQL.read_text(encoding='utf-8').encode())

    def position(self) -> str:
        row = self.connection.execute('SELECT pg_current_wal_lsn()::text').fetchone()
        assert row is not None
        return str(row[0])

    def rows(self) -> dict[str, list[int]]:
        found = self.connection.execute(ROWS_SQL).fetchall()
        return {str(name): [int(value) for value in values] for name, *values in found}

    def wal(self, start: str, end: str) -> dict[str, int] | WalRemoved:
        """The WAL work between two positions, or WalRemoved when other databases of the server wrote so much meanwhile
        that the server removed a segment of the window."""
        try:
            row = self.connection.execute(
                'SELECT records, bytes_no_fpi, fpi_bytes, commits, btree_entries '
                'FROM bench_wal_work(%s::pg_lsn, %s::pg_lsn)',
                (start, end),
            ).fetchone()
        except psycopg.errors.UndefinedFile as removed:
            return WalRemoved(detail=str(removed))
        assert row is not None
        return dict(zip(('records', 'bytes', 'page_image_bytes', 'commits', 'index_entries'), map(int, row), strict=True))


def summary(transactions: list[SeenTransaction]) -> dict[str, Any]:
    """The transactions of each process, grouped by their list of statements."""
    shapes: Counter[tuple[str, tuple[str, ...], int]] = Counter(
        (seen.process, seen.statements, seen.round_trips) for seen in transactions
    )
    return {
        'transactions': len(transactions),
        'statements': sum(len(seen.statements) for seen in transactions),
        'round_trips': sum(seen.round_trips for seen in transactions),
        'shapes': [
            {'process': process, 'count': count, 'round_trips': trips, 'statements': list(statements)}
            for (process, statements, trips), count in shapes.most_common()
        ],
    }


class Measure:
    """One database, one worker and one caller, each behind a proxy of its own."""

    def __init__(self, app: horsies.AsyncHorsies, counters: Counters, proxies: dict[str, CountingProxy], out: pathlib.Path) -> None:
        self.app = app
        self.counters = counters
        self.proxies = proxies
        self.out = out

    async def window(self, name: str, units: int, work: Callable[[], Awaitable[None]]) -> None:
        await asyncio.sleep(QUIET_SECONDS)
        rows, position, began = self.counters.rows(), self.counters.position(), time.monotonic()
        await work()
        worked = time.monotonic() - began
        await asyncio.sleep(QUIET_SECONDS)
        ended, last = time.monotonic(), self.counters.position()
        # A session reports its row counters at most once per second while it works.
        await asyncio.sleep(QUIET_SECONDS)
        after = self.counters.rows()
        wal = self.counters.wal(position, last)
        match wal:
            case WalRemoved(detail=detail):
                wal_report, wal_text = {'removed': detail}, 'removed'
            case dict():
                wal_report, wal_text = wal, str(wal['bytes'])
        report: dict[str, Any] = {
            'operation': name, 'units': units, 'work_seconds': worked, 'window_seconds': ended - began,
            'wal': wal_report,
            'rows': {
                table: [new - old for new, old in zip(values, rows.get(table, [0] * len(values)), strict=True)]
                for table, values in after.items() if values != rows.get(table)
            },
        }
        for group, proxy in self.proxies.items():
            seen = proxy.recording
            report[group] = summary([one for one in seen.transactions if began <= one.ended_at < ended])
            report[group]['notices'] = dict(
                Counter(f'{process} {channel}' for at, process, channel in seen.notices if began <= at < ended)
            )
            report[group]['prepares'] = sum(1 for at, _process in seen.prepares if began <= at < ended)
        (self.out / f'{name}-{units}.json').write_text(json.dumps(report, indent=1), encoding='utf-8')
        worker, caller = report['worker'], report['caller']
        print(
            f'{name:16} units={units:5} {worked:7.2f}s worker tx={worker["transactions"]:6} st={worker["statements"]:6} '
            f'caller tx={caller["transactions"]:5} st={caller["statements"]:5} '
            f'notices={sum(worker["notices"].values()):5} wal={wal_text:>9}', flush=True,
        )

    async def run(self, workflow: Any, units: int) -> None:  # SAFETY: every program takes Units and gives an int
        started = await self.app.start(workflow, programs.Units(count=units))
        assert isinstance(started, horsies.Started), started
        ended = await self.app.wait(started.run, max_wait=END_BOUND)
        assert isinstance(ended, horsies.Completed), ended

    async def tasks(self, units: int) -> None:
        for number in range(units):
            sent = await self.app.send(programs.echo, number)
            assert isinstance(sent, horsies.Sent), sent
            ended = await self.app.wait(sent.run, max_wait=END_BOUND)
            assert isinstance(ended, horsies.Completed), ended

    def ended_task_runs(self) -> int:
        """The task runs that ended, read beside the proxies, so that no wait of a caller is in the counts."""
        row = self.counters.connection.execute('SELECT count(*) FROM horsies.horsies_task_run_ends').fetchone()
        assert row is not None
        return int(row[0])

    async def task_batch(self, units: int) -> None:
        """One batch of `units` tasks: the seats are full while it runs."""
        before = self.ended_task_runs()
        sent = await self.app.send_batch(programs.echo, [horsies.SendItem(number) for number in range(units)])
        assert not isinstance(sent, horsies.NotSent), sent
        async with asyncio.timeout(BATCH_BOUND_SECONDS):
            while self.ended_task_runs() < before + units:
                await asyncio.sleep(0.05)

    async def keyed_tasks(self, units: int) -> None:
        before = self.ended_task_runs()
        for number in range(units):
            key = horsies.Once.forever(f'{units}-{number}-{time.monotonic_ns()}')
            sent = await self.app.send_keyed(programs.echo, number, key=key)
            assert not isinstance(sent, horsies.NotSent), sent
        async with asyncio.timeout(BATCH_BOUND_SECONDS):
            while self.ended_task_runs() < before + units:
                await asyncio.sleep(0.05)

    async def commands(self, units: int) -> None:
        """Start `units` runs that wait for a signal, then pause, resume and cancel them: one window for each."""
        runs: list[Any] = []  # SAFETY: the typed refs of one program

        async def start() -> None:
            for _ in range(units):
                started = await self.app.start(programs.signals, programs.Units(count=1))
                assert isinstance(started, horsies.Started), started
                runs.append(started.run)
            await asyncio.sleep(QUIET_SECONDS)

        async def each(command: Callable[[Any], Awaitable[object]]) -> None:
            for run in runs:
                answer = await command(run)
                assert not isinstance(answer, (horsies.Err, horsies.TransientError)), answer
            await asyncio.sleep(QUIET_SECONDS)

        await self.window('start_waiting', units, start)
        await self.window('pause', units, lambda: each(lambda run: self.app.pause(run, reason='measure')))
        await self.window('resume', units, lambda: each(lambda run: self.app.resume(run, reason='measure')))
        stop = horsies.RunningSteps.STOP_RUNNING_STEPS
        await self.window(
            'cancel', units, lambda: each(lambda run: self.app.cancel(run, running_steps=stop, reason='measure'))
        )

    async def reads(self, steps: int) -> None:
        """Ten calls of each read of a run with `steps` recorded values; the units of a window are the steps."""
        started = await self.app.start(programs.records, programs.Units(count=steps))
        assert isinstance(started, horsies.Started), started
        await self.app.wait(started.run, max_wait=END_BOUND)
        run = started.run
        calls: dict[str, Callable[[], Awaitable[object]]] = {
            'read_state': lambda: self.app.state(run),
            'read_steps': lambda: self.app.steps(run, page_size=10),
            'read_history': lambda: self.app.history(run, page_size=10),
        }
        for name, call in calls.items():
            async def ten(call: Callable[[], Awaitable[object]] = call) -> None:
                for _ in range(READS):
                    await call()

            await self.window(name, steps, ten)

    async def list_runs(self, more: int) -> None:
        """Ten first pages of the active workflow runs, after `more` workflow runs more that ended; none is active, so
        the units are the ended runs that the read must not look at."""
        for _ in range(more):
            await self.app.start(programs.nothing, programs.Units(count=0))
        await asyncio.sleep(QUIET_SECONDS)
        active = horsies.RunFilter.workflow_runs(state=horsies.WorkflowRunStateCode.ACTIVE)
        every = horsies.RunFilter.workflow_runs()
        for name, wanted in {'list_active_runs': active, 'list_runs': every}.items():
            async def ten(wanted: horsies.RunFilter = wanted) -> None:
                for _ in range(READS):
                    await self.app.ops.list_runs(wanted, page_size=10)

            await self.window(name, more, ten)

    async def signals(self, units: int) -> None:
        started = await self.app.start(programs.signals, programs.Units(count=units))
        assert isinstance(started, horsies.Started), started
        for number in range(units):
            sent = await self.app.signal(started.run, programs.Ping(number=number))
            assert isinstance(sent, horsies.Signaled), sent
            answer = await self.app.wait_reply(sent.sent, max_wait=END_BOUND)
            assert isinstance(answer, horsies.Replied), answer
        ended = await self.app.wait(started.run, max_wait=END_BOUND)
        assert isinstance(ended, horsies.Completed), ended


async def measure(measured: Measure, wanted: set[str]) -> None:
    app = measured.app
    first = await when_range_open(lambda: app.send(programs.echo, 0))
    assert isinstance(first, horsies.Sent), first
    await app.wait(first.run, max_wait=END_BOUND)
    await when_range_open(lambda: app.start(programs.nothing, programs.Units(count=0)))
    durable: dict[str, tuple[Any, tuple[int, ...]]] = {  # SAFETY: as in `run`
        'nothing': (programs.nothing, (1,)),
        'queued_steps': (programs.queued_steps, LONG_UNITS),
        'inline_steps': (programs.inline_steps, LONG_UNITS),
        'database_steps': (programs.database_steps, LONG_UNITS),
        'records': (programs.records, LONG_UNITS),
        'sends': (programs.sends, UNITS),
        'fan_out': (programs.fan_out, UNITS),
        'children': (programs.children, UNITS),
        'sleeps': (programs.sleeps, (1, 4)),
        'chain': (programs.chain, UNITS),
        'wide': (programs.wide, UNITS),
    }
    # Each program runs once before its windows, so that every connection has prepared its statements.
    if not wanted or 'idle' in wanted:
        await measured.window('idle', 1, lambda: asyncio.sleep(IDLE_SECONDS))
    if not wanted or 'tasks' in wanted:
        await measured.tasks(20)
        for units in UNITS:
            await measured.window('tasks', units, lambda units=units: measured.tasks(units))
    for name, (workflow, sizes) in durable.items():
        if wanted and name not in wanted:
            continue
        await measured.run(workflow, 5)
        for units in sizes:
            await measured.window(name, units, lambda workflow=workflow, units=units: measured.run(workflow, units))
    if not wanted or 'task_batch' in wanted:
        await measured.task_batch(20)
        for units in (1, 101, 1_000):
            await measured.window('task_batch', units, lambda units=units: measured.task_batch(units))
    if not wanted or 'keyed_tasks' in wanted:
        await measured.keyed_tasks(5)
        for units in UNITS:
            await measured.window('keyed_tasks', units, lambda units=units: measured.keyed_tasks(units))
    if not wanted or 'commands' in wanted:
        for units in (1, 11):
            await measured.commands(units)
    if not wanted or 'reads' in wanted:
        for steps in (10, 100, 1_000):
            await measured.reads(steps)
    if not wanted or 'list_runs' in wanted:
        for more in (10, 400):
            await measured.list_runs(more)
    if not wanted or 'signals' in wanted:
        await measured.signals(5)
        for units in UNITS:
            await measured.window('signals', units, lambda units=units: measured.signals(units))


async def main(out: pathlib.Path, others: int, wanted: set[str]) -> None:
    out.mkdir(parents=True)
    admin_url, name, url = create_temp_database()
    print(f'database {name}, output {out}', flush=True)
    server = urlsplit(url)
    proxies = {group: CountingProxy(server.hostname or '127.0.0.1', server.port or 5432) for group in ('worker', 'caller', 'beside')}
    for proxy in proxies.values():
        await proxy.open()
    workers = Workers(through(url, proxies['worker'].port), out, extra_env={})
    try:
        worker = workers.start('tests.e2e.statement_costs.programs:app', name='worker')
        proxies['worker'].main_pid = worker.pid
        # The other workers have a proxy of their own: their transactions are the price of each worker more.
        beside = [
            workers.start('tests.e2e.statement_costs.programs:app', name=f'beside{number}',
                          env={'DATABASE_URL': through(url, proxies['beside'].port)})
            for number in range(others)
        ]
        async with open_app(programs.DEFINITIONS, through(url, proxies['caller'].port)) as app:
            for one in (worker, *beside):
                await serving_worker_id(app, one.pid)
            await measure(Measure(app, Counters(url), proxies, out), wanted)
    except BaseException:
        print(workers.tails(), flush=True)
        raise
    finally:
        problems = await asyncio.to_thread(workers.close)
        for proxy in proxies.values():
            proxy.close()
        drop_temp_database(admin_url, name)
        print(f'stopped, problems: {problems}', flush=True)


if __name__ == '__main__':
    asyncio.run(main(pathlib.Path(sys.argv[1]), int(sys.argv[2]), set(sys.argv[3:])))
