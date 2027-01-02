"""The long-run command: many callers and four workers under faults for a bounded time, then one checker over the
whole history.

Usage (from clients/python, with the repository root on PYTHONPATH for the fault proxy):

    python -m tests.e2e.history.long_run.driver --seed N --faulted-seconds S --max-runs R --callers C --observers O
        --workers W --out FOLDER

It needs `PERENNIAL_TEST_DATABASE_URL` and `PERENNIAL_TEST_DATABASE_PREFIX` (the test database server, as every e2e
scenario). It makes a database of its own and drops it by its exact name at the end.

Phases: start the proxies and the workers; the faulted phase (callers, observers, the injector, the watch that replaces
ended workers); the settle (no fault; until no run of the database is open, at most `bounds.settle_bound()`); stop the
workers; read every run and the ledger; write the closing record; run the checker. The history is `FOLDER/history.jsonl`,
the slices of the findings `FOLDER/slices/`, the logs of the workers `FOLDER/workers/`, the summary `FOLDER/summary.txt`.

Exit 0: the checker found nothing; 1: it printed findings; 2: the run could not start (a usage error, or the run would
take too many connections of the shared server).
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections import Counter
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Final

import psycopg

import perennial
from faults.tier1.harness.statement_reply_reset import SEND_MARKER, SIGNAL_MARKER, START_MARKER, StatementReplyResetProxy
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e.history.findings import CheckReport
from tests.e2e.history.form import (
    CallAccepted,
    CallerApp,
    FaultKind,
    CallRefused,
    CallUnknown,
    FaultFired,
    FaultNotFired,
    HistoryClosed,
    Record,
    RunsBound,
    Source,
    WorkerLeftChildren,
    parse_history_text,
)
from tests.e2e.history.check import write_slices
from tests.e2e.history.long_run import bounds
from tests.e2e.history.long_run.callers import Caller, Shared, caller_states
from tests.e2e.history.long_run.database_urls import proxy_url
from tests.e2e.history.long_run.fleet import Fleet, start_proxy
from tests.e2e.history.long_run.injector import inject
from tests.e2e.history.long_run.observers import observe
from tests.e2e.history.long_run.program import POLICIES, WORKER_LOCATORS, Program, program
from tests.e2e.history.long_run.reads import end_reads
from tests.e2e.history.long_run.recorder import HistoryWriter, now_ns
from tests.e2e.history.predicates import check_history
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import IDLE_IN_TRANSACTION_SESSION_TIMEOUT, Workers

SETTLE_POLL: Final = timedelta(seconds=2)
"""The pause between two reads of the open runs in the settle. Engine tuning: it sets how soon the settle ends."""

WATCH_PAUSE_S: Final = 0.5
"""The pause of the watch that replaces ended workers. Engine tuning: it sets how soon a replacement starts."""

PROGRESS_EVERY: Final = timedelta(seconds=60)
"""How often the driver prints a progress line in the faulted phase."""

CALLER_MARKERS: Final = (SEND_MARKER, START_MARKER, SIGNAL_MARKER)


@dataclass(frozen=True, slots=True)
class Apps:
    """The apps of the driver: the direct one (observers, the live-worker reads, the end reads) and the two caller apps."""

    direct: perennial.AsyncPerennial
    repairing: perennial.AsyncPerennial
    surfacing: perennial.AsyncPerennial


def _create(definitions: perennial.Definitions, url: str, pool: int, give_up_after: timedelta | None) -> perennial.AsyncPerennial:
    database = perennial.Database(url=url, pool_size=pool)
    created = (
        perennial.AsyncPerennial.create(definitions, database=database)
        if give_up_after is None
        else perennial.AsyncPerennial.create(definitions, database=database, give_up_after=give_up_after)
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def connections_fit(direct_url: str, choice: bounds.RunChoice) -> str | None:
    """None when the run fits its share of the server's connections; else why it does not."""
    with psycopg.connect(direct_url, autocommit=True) as connection:
        row = connection.execute('SHOW max_connections').fetchone()
    assert row is not None, 'SHOW max_connections gave no row'
    allowed = int(row[0]) // bounds.CONNECTIONS_SHARE
    planned = choice.workers * bounds.CONNECTIONS_PER_WORKER + 3 * bounds.CALLER_POOL + choice.observers
    if planned > allowed:
        return f'the run plans {planned} connections; its share of max_connections {row[0]} is {allowed}'
    return None


def parse_arguments(argv: list[str]) -> tuple[bounds.RunChoice, Path]:
    parser = argparse.ArgumentParser(description='A long run under faults, then the history checker.')
    for name in ('--seed', '--faulted-seconds', '--max-runs', '--callers', '--observers', '--workers'):
        parser.add_argument(name, type=int, required=True)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument(
        '--fault-kinds', type=str, default=','.join(kind.value for kind in FaultKind),
        help='the fault kinds to draw from, separated by commas (default: every kind)',
    )
    args = parser.parse_args(argv)
    names = [name for name in args.fault_kinds.split(',') if name]
    unknown = sorted(set(names) - {kind.value for kind in FaultKind})
    if unknown or not names:
        parser.error(f'--fault-kinds names {unknown or "no kind"}; the kinds are {[kind.value for kind in FaultKind]}')
    if not 1 <= args.workers <= len(WORKER_LOCATORS):
        parser.error(f'--workers is 1 to {len(WORKER_LOCATORS)}: the program has that many worker slots')
    if args.callers < 1 or args.observers < 0 or args.max_runs < 1 or args.faulted_seconds < 1:
        parser.error('--callers, --max-runs and --faulted-seconds are at least 1; --observers is at least 0')
    choice = bounds.RunChoice(
        args.seed, timedelta(seconds=args.faulted_seconds), args.max_runs, args.callers, args.observers, args.workers,
        frozenset(FaultKind(name) for name in names),
    )
    return choice, args.out


async def faulted_phase(
    choice: bounds.RunChoice, prog: Program, apps: Apps, fleet: Fleet,
    caller_proxies: dict[CallerApp, StatementReplyResetProxy], writer: HistoryWriter, shared: Shared, direct_url: str,
) -> int:
    """Runs the callers, the observers and the injector until the faulted phase ends; gives the fired faults."""
    stop_at = now_ns() + int(choice.faulted_phase.total_seconds() * 1e9)
    callers = [
        Caller(apps.repairing if state.number % 2 == 0 else apps.surfacing, prog, writer, shared).run(state, stop_at, choice.max_runs)
        for state in caller_states(choice.seed, choice.callers)
    ]
    observers = [observe(apps.direct, writer, shared, number, choice.seed, stop_at) for number in range(choice.observers)]
    async with asyncio.TaskGroup() as group:
        _ = group.create_task(_progress(writer, shared, stop_at))
        injector = group.create_task(inject(fleet, caller_proxies, writer, direct_url, choice.seed, choice.fault_kinds, stop_at))
        for task in (*callers, *observers):
            _ = group.create_task(task)
    return injector.result()


async def _progress(writer: HistoryWriter, shared: Shared, stop_at: int) -> None:
    """Prints a progress line every `PROGRESS_EVERY` until the faulted phase ends."""
    while (left_s := (stop_at - now_ns()) / 1e9) > 0:
        await asyncio.sleep(min(PROGRESS_EVERY.total_seconds(), left_s))
        print(f'progress: {writer.written} records, {shared.next_op - 1} ops, {shared.made_runs} runs counted', flush=True)


async def settle(app: perennial.AsyncPerennial) -> bool:
    """Waits until no task run and no workflow run of the database is open, at most `bounds.settle_bound()`; gives
    whether that happened."""
    deadline = now_ns() + int(bounds.settle_bound().total_seconds() * 1e9)
    while now_ns() < deadline:
        tasks = await app.ops.list_runs(perennial.RunFilter.open_task_runs(), page_size=1)
        flows = await app.ops.list_runs(perennial.RunFilter.open_workflow_runs(), page_size=1)
        if isinstance(tasks, perennial.Found) and isinstance(flows, perennial.Found) and not tasks.value.items and not flows.value.items:
            return True
        await asyncio.sleep(SETTLE_POLL.total_seconds())
    return False


def summary_lines(report: CheckReport, records: tuple[Record, ...], settled: bool, fired: int, problems: list[str]) -> list[str]:
    """The summary of a long run: what the history holds, and what the checker found."""
    answers: Counter[str] = Counter()
    faults: Counter[str] = Counter()
    for record in records:
        match record.detail:
            case CallAccepted(answer=answer) | CallRefused(answer=answer) | CallUnknown(answer=answer):
                answers[answer.value] += 1
            case FaultFired(kind=kind, target=target, proof=proof):
                faults[f'{kind.value} fired'] += 1
                if kind in (FaultKind.LOSE_CALLER_REPLY, FaultKind.LOSE_WORKER_REPLY):
                    faults[f'{kind.value} fired on {target}: {proof.split(";")[0]}'] += 1
            case FaultNotFired(kind=kind):
                faults[f'{kind.value} not fired'] += 1
            case _:
                pass
    kinds = Counter(type(record.detail).__name__ for record in records)
    found = Counter(finding.predicate for finding in report.findings)
    return [
        f'records {len(records)}, settled {settled}, faults fired {fired}, problems of the worker harness: {problems or "none"}',
        'answers: ' + ', '.join(f'{name} {count}' for name, count in sorted(answers.items())),
        *(f'faults: {name}: {count}' for name, count in sorted(faults.items())),
        'records by kind: ' + ', '.join(f'{name} {count}' for name, count in sorted(kinds.items())),
        *(f'subjects {count.predicate}: {count.subjects}' for count in report.subjects),
        f'findings {len(report.findings)}: ' + ', '.join(f'{name} {count}' for name, count in sorted(found.items())),
    ]


async def _with_workers(
    choice: bounds.RunChoice, prog: Program, writer: HistoryWriter, workers: Workers, url: str,
    caller_proxies: dict[CallerApp, StatementReplyResetProxy],
) -> tuple[int, bool, Shared, list[Record]]:
    """The faulted phase, the settle, the stop of the workers and the end reads; gives the fired faults, whether the runs
    settled, what the callers shared, and the records of the end reads."""
    shared = Shared()
    direct = _create(prog.definitions, url, bounds.CALLER_POOL, None)
    async with direct:
        fleet = Fleet(workers, direct, writer, url, WORKER_LOCATORS[:choice.workers])
        stop = asyncio.Event()
        watch: asyncio.Task[None] | None = None
        try:
            for slot in fleet.slots:
                await fleet.start(slot)
            watch = asyncio.create_task(fleet.watch(stop, WATCH_PAUSE_S))
            repairing_url = proxy_url(url, caller_proxies[CallerApp.REPAIRING].port)
            surfacing_url = proxy_url(url, caller_proxies[CallerApp.SURFACING].port)
            async with _create(prog.definitions, repairing_url, bounds.CALLER_POOL, None) as repairing, \
                    _create(prog.definitions, surfacing_url, bounds.CALLER_POOL, timedelta(0)) as surfacing:
                fired = await faulted_phase(choice, prog, Apps(direct, repairing, surfacing), fleet, caller_proxies, writer, shared, url)
            _no_more_faults(caller_proxies, fleet)
            print(f'faulted phase ended: {fired} faults fired; settle for at most {bounds.settle_bound()}', flush=True)
            settled = await settle(direct)
            stop.set()
            await watch
            watch = None
            await fleet.stop_all()
            records = await end_reads(direct, url, prog, writer.scenario)
        finally:
            stop.set()
            if watch is not None:
                watch.cancel()
                _ = await asyncio.gather(watch, return_exceptions=True)
            fleet.close_proxies()
    return fired, settled, shared, records


def _no_more_faults(caller_proxies: dict[CallerApp, StatementReplyResetProxy], fleet: Fleet) -> None:
    """Disarms every proxy and ends every hold: the settle has no fault."""
    for proxy in caller_proxies.values():
        proxy.disarm()
    for slot in fleet.slots:
        slot.proxy.disarm()
        slot.proxy.release()


def left_children(workers: Workers) -> list[WorkerLeftChildren]:
    """Each ended worker process whose child processes still run after the bound of the harness for their exit."""
    left: list[WorkerLeftChildren] = []
    for worker in workers.started:
        if not worker.alive():
            pids = worker.leaked_children()
            if pids:
                left.append(WorkerLeftChildren(worker.name, tuple(pids)))
    return left


async def run(choice: bounds.RunChoice, out: Path, url: str) -> int:
    """One long run on the database `url`; gives the exit code of the command."""
    refused = connections_fit(url, choice)
    if refused is not None:
        print(f'long run: {refused}', file=sys.stderr)
        return 2
    ledger.install(url)
    prog = program()
    (out / 'workers').mkdir(parents=True, exist_ok=True)
    history = out / 'history.jsonl'
    writer = HistoryWriter(history, f'long-run:seed-{choice.seed}')
    for policy in POLICIES:
        writer.setting(Source.LONG_RUN_PROGRAM, policy)
    caller_proxies = {kind: start_proxy(url, CALLER_MARKERS) for kind in CallerApp}
    workers = Workers(url, out / 'workers', extra_env={})
    try:
        fired, settled, shared, records = await _with_workers(choice, prog, writer, workers, url, caller_proxies)
        left = left_children(workers)
    finally:
        problems = workers.close()
        for proxy in caller_proxies.values():
            proxy.close()
    for item in left:
        writer.setting(Source.LONG_RUN_WORKERS, item)
    writer.records(records)
    runs_bound = RunsBound.REACHED if shared.made_runs >= choice.max_runs else RunsBound.NOT_REACHED
    writer.setting(Source.LONG_RUN_PROGRAM, HistoryClosed(shared.next_op - 1, fired, runs_bound, now_ns()))
    writer.close()
    return judge(history, out, settled, fired, problems)


def judge(history: Path, out: Path, settled: bool, fired: int, problems: list[str]) -> int:
    """Runs the checker on the history of the run, prints its findings and the summary, and writes the slices."""
    parsed, bad = parse_history_text(history.read_text(encoding='utf-8'))
    assert not bad, f'the driver wrote lines that the form does not read: {bad[:3]}'
    records = tuple(parsed)
    report = check_history(records)
    for line in report.lines():
        print(line)
    if report.findings:
        for path in write_slices(report, records, out / 'slices'):
            print(f'slice: {path}')
    lines = summary_lines(report, records, settled, fired, problems)
    (out / 'summary.txt').write_text('\n'.join(lines) + '\n', encoding='utf-8')
    print('\n'.join(lines))
    return 0 if report.clean else 1


def main(argv: list[str]) -> int:
    choice, out = parse_arguments(argv)
    admin_url, name, url = create_temp_database(idle_in_transaction_timeout=IDLE_IN_TRANSACTION_SESSION_TIMEOUT)
    try:
        return asyncio.run(run(choice, out, url))
    finally:
        drop_temp_database(admin_url, name)


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
