"""Count the database work of each operation with one live worker, and write one JSON file for each window.

Run from `clients/python`, with the variables of the test database set:

    .venv/bin/python -m tests.e2e.statement_costs.measure <output folder> <workers beside the first> <full|short> [operation ...]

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

import perennial
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e.scenarios.harness import Workers, serving_worker_id, when_range_open
from tests.e2e.statement_costs import programs
from tests.e2e.statement_costs.counting_proxy import CountingProxy, SeenTransaction
from tests.transaction_support import unkeyed_calls

WAL_WORK_SQL: Final = pathlib.Path(__file__).resolve().parents[5] / 'core/sql-tests/src/sql_tests/workflow_measures/wal_work.sql'
QUIET_SECONDS: Final = 1.5
"""The quiet time of a measurement: a session reports its row counters at most once per second while it works."""
END_BOUND: Final = timedelta(seconds=90)
READS: Final = 10
STARTS_AT_ONCE: Final = 20
BATCH_BOUND_SECONDS: Final = 60.0
LIST_BOUND_SECONDS: Final = 150.0
LOST_TASK_SECONDS: Final = 25.0
LOST_TASKS: Final = 12
LONG_IDLE_SECONDS: Final = 95.0
"""Above three beats of the default liveness (30 s), so that each periodic pass of a worker runs in the window."""


@dataclass(frozen=True)
class Sizes:
    """The numbers of units of the windows, the length of the idle window, and how long each window stays open after
    the end of its work: a transaction that follows the end (the claim turn of a freed seat, a drain) belongs to it."""

    units: tuple[int, ...]
    long_units: tuple[int, ...]
    idle_seconds: float
    quiet_seconds: float


FULL: Final = Sizes(units=(1, 11, 101), long_units=(1, 11, 101, 401), idle_seconds=20.0, quiet_seconds=QUIET_SECONDS)
"""The sizes of a measurement: large enough to show a cost that grows with the history of a run."""
SHORT: Final = Sizes(units=(1, 11), long_units=(1, 11), idle_seconds=2.0, quiet_seconds=0.5)
"""The sizes of the exact counts, and of a WAL measurement on a busy server, which keeps its WAL for some seconds."""
# SAFETY: the keys are the words of the command line
SIZES: Final[dict[str, Sizes]] = {'full': FULL, 'short': SHORT}

ROWS_SQL: Final = """
    SELECT regexp_replace(relname::text, '_c[0-9]+_[0-9]+', ''), sum(n_tup_ins), sum(n_tup_upd), sum(n_tup_hot_upd),
           sum(n_tup_del), sum(coalesce(seq_tup_read, 0)), sum(coalesce(idx_tup_fetch, 0))
    FROM pg_stat_user_tables WHERE schemaname = 'perennial' GROUP BY 1"""


def through(url: str, port: int) -> str:
    """The database URL with the address of a proxy."""
    parts = urlsplit(url)
    user = parts.netloc.rpartition('@')[0]
    return urlunsplit(parts._replace(netloc=f'{user}@127.0.0.1:{port}'))


@dataclass(frozen=True)
class WalRemoved:
    """The WAL of a window cannot be read: the server removed a segment of it."""

    detail: str


type Program = perennial.DurableFunction[programs.Units, int, Any] | perennial.Graph[programs.Units, int]
"""A measured program: it takes the number of its units and gives an int."""
type RunRef = perennial.DurableRunRef[programs.Units, int, Any]


class Counters:
    """The WAL position and the row counters of the measured database, read on a connection beside the proxies."""

    def __init__(self, url: str) -> None:
        self.connection = psycopg.connect(url, autocommit=True)
        # SAFETY: the file is a constant of the repository
        self.connection.execute(WAL_WORK_SQL.read_text(encoding='utf-8').encode())

    def position(self) -> str:
        """A WAL position: every record written before the call is flushed, and the window between two positions is never
        empty, also when the measured programs wrote nothing."""
        self.connection.execute('SELECT bench_wal_mark()')
        row = self.connection.execute('SELECT pg_current_wal_flush_lsn()::text').fetchone()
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


def summary(transactions: list[SeenTransaction]) -> dict[str, Any]:  # SAFETY: a part of the JSON report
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

    def __init__(self, app: perennial.AsyncPerennial, counters: Counters, proxies: dict[str, CountingProxy], out: pathlib.Path,
                 quiet_seconds: float) -> None:
        self.app = app
        self.counters = counters
        self.proxies = proxies
        self.out = out
        self.quiet_seconds = quiet_seconds

    async def window(
        self, name: str, units: int, work: Callable[[], Awaitable[None]], *, may_break: bool = False
    ) -> None:
        """Count the work between two quiet moments. `may_break`: the work kills a process, so its connections break and
        the last transaction of that process can be missing."""
        await asyncio.sleep(self.quiet_seconds)
        rows, position, began = self.counters.rows(), self.counters.position(), time.monotonic()
        await work()
        worked = time.monotonic() - began
        await asyncio.sleep(self.quiet_seconds)
        ended, last = time.monotonic(), self.counters.position()
        # A session reports its row counters at most once per second while it works.
        await asyncio.sleep(self.quiet_seconds)
        after = self.counters.rows()
        wal = self.counters.wal(position, last)
        match wal:
            case WalRemoved(detail=detail):
                wal_report, wal_text = {'removed': detail}, 'removed'
            case dict():
                wal_report, wal_text = wal, str(wal['bytes'])
        report: dict[str, Any] = {  # SAFETY: the JSON report of one window
            'operation': name, 'units': units, 'work_seconds': worked, 'window_seconds': ended - began,
            'wal': wal_report,
            'rows': {
                table: [new - old for new, old in zip(values, rows.get(table, [0] * len(values)), strict=True)]
                for table, values in after.items() if values != rows.get(table)
            },
        }
        for group, proxy in self.proxies.items():
            seen = proxy.recording
            broken = [process for at, process in seen.broken if began <= at < ended]
            unknown = [one for one in seen.transactions if one.process == 'unknown' and began <= one.ended_at < ended]
            assert unknown == [], f'{group}: {len(unknown)} transactions of {name} have no known process'
            assert may_break or broken == [], f'{group}: connections broke during {name}, so its counts are not complete: {broken}'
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

    async def run(self, workflow: Program, units: int) -> None:
        value = programs.Units(count=units)
        if isinstance(workflow, perennial.Graph):
            graph = await self.app.start(workflow, value)
            assert isinstance(graph, perennial.Started), graph
            graph_end = await self.app.wait(graph.run, max_wait=END_BOUND)
            assert isinstance(graph_end, perennial.Completed), graph_end
        else:
            started = await self.app.start(workflow, value)
            assert isinstance(started, perennial.Started), started
            ended = await self.app.wait(started.run, max_wait=END_BOUND)
            assert isinstance(ended, perennial.Completed), ended

    async def tasks(self, units: int) -> None:
        for number in range(units):
            sent = await self.app.send(programs.echo, number)
            assert isinstance(sent, perennial.Sent), sent
            ended = await self.app.wait(sent.run, max_wait=END_BOUND)
            assert isinstance(ended, perennial.Completed), ended

    def ended_task_runs(self) -> int:
        """The task runs that ended, read beside the proxies, so that no wait of a caller is in the counts."""
        row = self.counters.connection.execute('SELECT count(*) FROM perennial.perennial_task_run_ends').fetchone()
        assert row is not None
        return int(row[0])

    def open_wake_ups(self) -> int:
        """The workflow runs that did not end, read beside the proxies."""
        row = self.counters.connection.execute('SELECT count(*) FROM perennial.perennial_wake_up_queue').fetchone()
        assert row is not None
        return int(row[0])

    async def task_batch(self, units: int) -> None:
        """One batch of `units` tasks: the seats are full while it runs."""
        before = self.ended_task_runs()
        sent = await self.app.send_batch(programs.echo, [perennial.SendItem(number) for number in range(units)])
        assert not isinstance(sent, perennial.NotSent), sent
        async with asyncio.timeout(BATCH_BOUND_SECONDS):
            while self.ended_task_runs() < before + units:
                await asyncio.sleep(0.05)

    async def keyed_tasks(self, units: int) -> None:
        before = self.ended_task_runs()
        for number in range(units):
            key = perennial.Once.forever(f'{units}-{number}-{time.monotonic_ns()}')
            sent = await self.app.send_keyed(programs.echo, number, key=key)
            assert not isinstance(sent, perennial.NotSent), sent
        async with asyncio.timeout(BATCH_BOUND_SECONDS):
            while self.ended_task_runs() < before + units:
                await asyncio.sleep(0.05)

    async def in_transaction(self, units: int, url: str, database: str | None) -> None:
        """`units` transactions of the caller with one send in each: into the Perennial database, or into the outbox of
        `database`. `url` goes through the proxy of the caller, so the statements of the transaction are counted."""
        before = self.ended_task_runs()
        async with await psycopg.AsyncConnection.connect(url) as connection:
            for number in range(units):
                async with connection.transaction():
                    tx = self.app.transaction(connection, database=database)
                    sent = await unkeyed_calls(tx).send(programs.echo, number)
                    assert not isinstance(sent, perennial.NotSent), sent
        async with asyncio.timeout(BATCH_BOUND_SECONDS):
            while self.ended_task_runs() < before + units:
                await asyncio.sleep(0.05)

    async def starts(self, workflow: Program, units: int) -> None:
        for _ in range(units):
            await self.run(workflow, 0)

    def plan(self, starts_with: str) -> list[str]:
        """The generic plan of the last statement of the caller that starts so, before and after ANALYZE."""
        texts = [text for text in self.proxies['caller'].recording.texts if text.startswith(starts_with)]
        plans: list[str] = []
        for step in ('before ANALYZE', 'after ANALYZE'):
            if step == 'after ANALYZE':
                self.counters.connection.execute('ANALYZE')
            # SAFETY: the text is a statement of the product, explained and not run
            rows = self.counters.connection.execute(f'EXPLAIN (GENERIC_PLAN) {texts[-1]}'.encode(), prepare=False)
            plans.extend([step, *(str(row[0]) for row in rows.fetchall())])
        return plans

    async def lost_worker(self, units: int, kill: Callable[[], None]) -> None:
        """Two workers share `units` tasks and the first is killed; the worker beside it takes over the lost ones. The
        rows of the superseded attempts tell how many were lost."""
        before = self.ended_task_runs()
        for _ in range(units):
            sent = await self.app.send(programs.slow, LOST_TASK_SECONDS)
            assert isinstance(sent, perennial.Sent), sent
        await asyncio.sleep(QUIET_SECONDS)
        kill()
        async with asyncio.timeout(BATCH_BOUND_SECONDS):
            while self.ended_task_runs() < before + units:
                await asyncio.sleep(0.05)

    async def commands(self, units: int) -> None:
        """Start `units` runs that wait for a signal, then pause, resume and cancel them: one window for each."""
        runs: list[RunRef] = []

        async def start() -> None:
            for _ in range(units):
                started = await self.app.start(programs.signals, programs.Units(count=1))
                assert isinstance(started, perennial.Started), started
                runs.append(started.run)
            await asyncio.sleep(QUIET_SECONDS)

        async def each(command: Callable[[RunRef], Awaitable[object]]) -> None:
            for run in runs:
                answer = await command(run)
                assert not isinstance(answer, (perennial.Err, perennial.TransientError)), answer
            await asyncio.sleep(QUIET_SECONDS)

        await self.window('start_waiting', units, start)
        await self.window('pause', units, lambda: each(lambda run: self.app.pause(run, reason='measure')))
        await self.window('resume', units, lambda: each(lambda run: self.app.resume(run, reason='measure')))
        stop = perennial.RunningSteps.STOP_RUNNING_STEPS
        await self.window(
            'cancel', units, lambda: each(lambda run: self.app.cancel(run, running_steps=stop, reason='measure'))
        )

    async def reads(self, steps: int) -> None:
        """Ten calls of each read of a run with `steps` recorded values; the units of a window are the steps."""
        started = await self.app.start(programs.records, programs.Units(count=steps))
        assert isinstance(started, perennial.Started), started
        await self.app.wait(started.run, max_wait=END_BOUND)
        run = started.run
        # SAFETY: the keys name the windows; each call answers a read of its own type, which the measure does not use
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
        (self.out / f'plan-read_steps-{steps}.txt').write_text('\n'.join(self.plan('SELECT s.workflow_run_id, s.step_seq')))

    async def list_runs(self, more: int) -> None:
        """Ten first pages of the active workflow runs, after `more` workflow runs more that ended; none is active, so
        the units are the ended runs that the read must not look at."""
        for _ in range(0, more, STARTS_AT_ONCE):
            await asyncio.gather(
                *(self.app.start(programs.nothing, programs.Units(count=0)) for _ in range(min(more, STARTS_AT_ONCE)))
            )
        async with asyncio.timeout(LIST_BOUND_SECONDS):
            while self.open_wake_ups() > 0:
                await asyncio.sleep(0.2)
        await asyncio.sleep(QUIET_SECONDS)
        active = perennial.RunFilter.open_workflow_runs(states=frozenset({perennial.WorkflowRunStateCode.ACTIVE}))
        ended = perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED)
        for name, wanted in {'list_active_runs': active, 'list_ended_runs': ended}.items():
            async def ten(wanted: perennial.RunFilter = wanted) -> None:
                for _ in range(READS):
                    await self.app.ops.list_runs(wanted, page_size=10)

            await self.window(name, more, ten)

    async def signals(self, units: int) -> None:
        started = await self.app.start(programs.signals, programs.Units(count=units))
        assert isinstance(started, perennial.Started), started
        for number in range(units):
            sent = await self.app.signal(started.run, programs.Ping(number=number))
            assert isinstance(sent, perennial.Signaled), sent
            answer = await self.app.wait_reply(sent.sent, max_wait=END_BOUND)
            assert isinstance(answer, perennial.Replied), answer
        ended = await self.app.wait(started.run, max_wait=END_BOUND)
        assert isinstance(ended, perennial.Completed), ended


async def measure(
    measured: Measure, wanted: set[str], perennial_url: str, app_url: str | None, sizes: Sizes
) -> None:
    app = measured.app
    first = await when_range_open(lambda: app.send(programs.echo, 0))
    assert isinstance(first, perennial.Sent), first
    await app.wait(first.run, max_wait=END_BOUND)
    await when_range_open(lambda: app.start(programs.nothing, programs.Units(count=0)))
    durable: dict[str, tuple[Program, tuple[int, ...]]] = {
        'nothing': (programs.nothing, (1,)),
        'queued_steps': (programs.queued_steps, sizes.long_units),
        'inline_steps': (programs.inline_steps, sizes.long_units),
        'database_steps': (programs.database_steps, sizes.long_units),
        'records': (programs.records, sizes.long_units),
        'sends': (programs.sends, sizes.units),
        'fan_out': (programs.fan_out, sizes.units),
        'children': (programs.children, sizes.units),
        'sleeps': (programs.sleeps, (1, 4)),
        'chain': (programs.chain, sizes.units),
        'stops': (programs.stops, (1, 11)),
        'first_waits': (programs.first_waits, sizes.units),
        'wide': (programs.wide, sizes.units),
    }
    # Each program runs once before its windows, so that every connection has prepared its statements.
    if not wanted or 'idle' in wanted:
        await measured.window('idle', 1, lambda: asyncio.sleep(sizes.idle_seconds))
    if 'long_idle' in wanted:
        await measured.window('long_idle', 1, lambda: asyncio.sleep(LONG_IDLE_SECONDS))
    if not wanted or 'tasks' in wanted:
        await measured.tasks(20)
        for units in sizes.units:
            await measured.window('tasks', units, lambda units=units: measured.tasks(units))
    for name, (workflow, counts) in durable.items():
        if wanted and name not in wanted:
            continue
        await measured.run(workflow, 5)
        for units in counts:
            await measured.window(name, units, lambda workflow=workflow, units=units: measured.run(workflow, units))
    if not wanted or 'task_batch' in wanted:
        await measured.task_batch(20)
        for units in (1, 101, 1_000):
            await measured.window('task_batch', units, lambda units=units: measured.task_batch(units))
    if not wanted or 'keyed_tasks' in wanted:
        await measured.keyed_tasks(5)
        for units in sizes.units:
            await measured.window('keyed_tasks', units, lambda units=units: measured.keyed_tasks(units))
    if not wanted or 'commands' in wanted:
        for units in (1, 11):
            await measured.commands(units)
    if not wanted or 'reads' in wanted:
        for steps in (10, 1_000):
            await measured.reads(steps)
    if not wanted or 'list_runs' in wanted:
        for more in (10, 3_000):
            await measured.list_runs(more)
    for name, workflow in {'one_run': programs.nothing, 'hooked_run': programs.hooked}.items():
        if not wanted or name in wanted:
            await measured.starts(workflow, 3)
            for units in sizes.units:
                await measured.window(
                    name, units, lambda workflow=workflow, units=units: measured.starts(workflow, units)
                )
    if 'caller_transaction' in wanted:
        await measured.in_transaction(3, perennial_url, None)
        for units in (1, 11, 51):
            await measured.window(
                'caller_transaction', units, lambda units=units: measured.in_transaction(units, perennial_url, None)
            )
    if 'outbox' in wanted:
        assert app_url is not None, 'the outbox has an app database'
        outbox_url = app_url
        await measured.in_transaction(3, outbox_url, programs.OUTBOX_DATABASE)
        for units in (1, 11, 51):
            await measured.window(
                'outbox', units,
                lambda units=units: measured.in_transaction(units, outbox_url, programs.OUTBOX_DATABASE),
            )
    if not wanted or 'signals' in wanted:
        await measured.signals(5)
        for units in sizes.units:
            await measured.window('signals', units, lambda units=units: measured.signals(units))


def _caller(definitions: perennial.Definitions, url: str, app_url: str | None) -> perennial.AsyncPerennial:
    databases = () if app_url is None else (programs.outbox_database(app_url),)
    created = perennial.AsyncPerennial.create(
        definitions, database=perennial.Database(url=url), app_databases=databases
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


async def _install_outbox(workers: Workers, app: perennial.AsyncPerennial) -> None:
    """A first worker installs Perennial, so that the outbox exists before the worker that relays it starts."""
    first = workers.start('tests.e2e.statement_costs.programs:app', name='setup')
    await serving_worker_id(app, first.pid)
    await asyncio.to_thread(first.terminate)
    installed = await app.ops.install_outbox(programs.OUTBOX_DATABASE)
    assert isinstance(installed, perennial.OutboxInstalled), installed


async def main(out: pathlib.Path, others: int, wanted: set[str], sizes: Sizes = FULL) -> None:
    out.mkdir(parents=True)
    admin_url, name, url = create_temp_database()
    app_database = create_temp_database() if 'outbox' in wanted else None
    app_url = None if app_database is None else app_database[2]
    print(f'database {name}, output {out}', flush=True)
    server = urlsplit(url)
    proxies = {
        group: CountingProxy(server.hostname or '127.0.0.1', server.port or 5432) for group in ('worker', 'caller', 'beside')
    }
    for proxy in proxies.values():
        await proxy.open()
    # The worker reaches the app database through its proxy too: a relay works in both databases.
    environment = {} if app_url is None else {programs.OUTBOX_URL_VARIABLE: through(app_url, proxies['worker'].port)}
    workers = Workers(through(url, proxies['worker'].port), out, extra_env=environment)
    kind = 'app_short_life' if 'lost_worker' in wanted else 'app_scheduled' if 'schedule' in wanted else 'app' if app_url is None else 'app_outbox'
    locator = f'tests.e2e.statement_costs.programs:{kind}'
    definitions = programs.SCHEDULED_DEFINITIONS if 'schedule' in wanted else programs.DEFINITIONS
    try:
        async with _caller(definitions, through(url, proxies['caller'].port), app_url) as app:
            if app_url is not None:
                await _install_outbox(workers, app)
            worker = workers.start(locator, name='worker')
            proxies['worker'].main_pid = worker.pid
            # The other workers have a proxy of their own: their transactions are the price of each worker more.
            beside = [
                workers.start(locator, name=f'beside{number}', env={'DATABASE_URL': through(url, proxies['beside'].port)})
                for number in range(others)
            ]
            for one in (worker, *beside):
                await serving_worker_id(app, one.pid)
            port = proxies['caller'].port
            counted_app_url = None if app_url is None else through(app_url, port)
            measured = Measure(app, Counters(url), proxies, out, sizes.quiet_seconds)
            if 'lost_worker' in wanted:
                await measured.window(
                    'lost_worker', LOST_TASKS, lambda: measured.lost_worker(LOST_TASKS, worker.kill_tree), may_break=True
                )
                return
            await measure(measured, wanted, through(url, port), counted_app_url, sizes)
    except BaseException:
        print(workers.tails(), flush=True)
        raise
    finally:
        problems = await asyncio.to_thread(workers.close)
        for proxy in proxies.values():
            proxy.close()
        drop_temp_database(admin_url, name)
        if app_database is not None:
            drop_temp_database(app_database[0], app_database[1])
        print(f'stopped, problems: {problems}', flush=True)


if __name__ == '__main__':
    asyncio.run(main(pathlib.Path(sys.argv[1]), int(sys.argv[2]), set(sys.argv[4:]), SIZES[sys.argv[3]]))
