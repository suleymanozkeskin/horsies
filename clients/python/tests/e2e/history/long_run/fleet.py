"""The workers of a long run: a slot for each, with the fault proxy of its engine connections.

A slot keeps its proxy for the whole run; its worker process changes. A worker that a fault kills, or that ends by
itself (a self-stop with exit code 5 after a hold), is replaced at once by a new process in its slot, as FLT-10
replaces its killed workers. Every start, kill and exit is a record of the history (`WorkerStarted`, `WorkerKilled`,
`WorkerExited`). The kill is the one of `scenarios.harness.WorkerProcess.kill_tree`: SIGKILL of the worker parent alone;
its children stop by the parent-death watch of the product.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from urllib.parse import urlsplit

import psutil

import perennial
from faults.tier1.harness.statement_reply_reset import (
    BEGIN_OF_ATTEMPTS_MARKER,
    END_OF_ATTEMPTS_MARKER,
    StatementReplyResetProxy,
)
from tests.e2e.history.form import Source, WorkerExited, WorkerKilled, WorkerStarted
from tests.e2e.history.long_run.database_urls import POSTGRES_PORT, proxy_url
from tests.e2e.history.long_run.program import ENGINE_URL_VARIABLE
from tests.e2e.history.long_run.recorder import HistoryWriter, now_ns
from tests.e2e.scenarios.harness import WORKER_MARK_VARIABLE, WorkerProcess, Workers, live_worker_id

WORKER_MARKERS = (BEGIN_OF_ATTEMPTS_MARKER, END_OF_ATTEMPTS_MARKER)

BOOT_ATTEMPTS = 3
"""The worker processes that a slot starts at most for one start. Engine tuning: a fault can end a boot; a slot whose
boots all end stops the run with the log of the last one (a defect of the program or of the host, not a finding)."""

BOOT_POLL_S = 0.2
"""How often a start looks whether its process ended before it was live, and a child kill whether the child ended."""

CHILD_GONE_WAIT_S = 5.0
"""How long a child kill waits for the killed child to leave the process table (or to be a zombie)."""
"""The statements of a worker whose committed answer a fault may drop: the begin and the end of attempts."""


def start_proxy(direct_url: str, markers: tuple[bytes, ...]) -> StatementReplyResetProxy:
    parts = urlsplit(direct_url)
    assert parts.hostname is not None, f'the test database URL names no host: {direct_url}'
    proxy = StatementReplyResetProxy(parts.hostname, parts.port or POSTGRES_PORT, markers=markers)
    proxy.start()
    return proxy


@dataclass(frozen=True, slots=True)
class Left:
    """The process is not in the process table any more, or this user may not read it."""

    cause: str


def _mark_of(process: psutil.Process) -> str | Left:
    """The worker mark in the environment of `process`, or why it cannot be read."""
    try:
        return process.environ().get(WORKER_MARK_VARIABLE, '')
    except (psutil.NoSuchProcess, psutil.AccessDenied) as error:
        return Left(str(error))


def _children_of(pid: int) -> list[psutil.Process] | Left:
    """The child processes of `pid`, or why there are none to read (the process ended)."""
    try:
        return psutil.Process(pid).children(recursive=True)
    except psutil.NoSuchProcess as error:
        return Left(str(error))


def _marked_children(pid: int, mark: str, holding: set[int]) -> list[psutil.Process]:
    """The child processes of the worker `pid` that carry its mark and hold a started body (`holding`); none when the
    worker ended."""
    match _children_of(pid):
        case Left():
            return []
        case children:
            return [child for child in children if child.pid in holding and _mark_of(child) == mark]


def _killed(child: psutil.Process) -> Left | None:
    """SIGKILL to `child` through its handle, which refuses a pid that another process took since; a `Left` when the
    child had ended."""
    try:
        child.kill()
    except psutil.NoSuchProcess as error:
        return Left(str(error))
    return None


def _status_of(child: psutil.Process) -> str | Left:
    """The state of `child` in the process table, or `Left` when it is not there any more."""
    try:
        return child.status()
    except psutil.NoSuchProcess as error:
        return Left(str(error))


def _gone(child: psutil.Process) -> bool:
    """Whether `child` left the process table or is a zombie (it ended, and its parent has not reaped it yet)."""
    status = _status_of(child)
    return isinstance(status, Left) or status == psutil.STATUS_ZOMBIE


@dataclass(frozen=True, slots=True)
class LiveWorker:
    """A worker process of a slot and the id that the engine gave it."""

    process: WorkerProcess
    worker_id: str


@dataclass(slots=True)
class Slot:
    """One worker slot: its name, its locator, its proxy, its worker (None before the first start), its replacements."""

    name: str
    locator: str
    proxy: StatementReplyResetProxy
    live: LiveWorker | None = None
    replacements: int = 0


class Fleet:
    """The slots of a long run. Its lock keeps a kill and the watch of exits from acting on one worker at once."""

    __slots__ = ('_app', '_direct_url', '_lock', '_workers', '_writer', 'slots')

    def __init__(
        self, workers: Workers, app: perennial.AsyncPerennial, writer: HistoryWriter, direct_url: str,
        locators: tuple[tuple[str, str], ...],
    ) -> None:
        self._workers = workers
        self._app = app
        self._writer = writer
        self._direct_url = direct_url
        self._lock = asyncio.Lock()
        self.slots = [Slot(name, locator, start_proxy(direct_url, WORKER_MARKERS)) for name, locator in locators]

    async def start(self, slot: Slot) -> None:
        """Starts a worker in `slot` and waits until the engine lists it as live. A process that ends before it is live
        (a fault can cut its boot) is recorded and started again, `BOOT_ATTEMPTS` times at most."""
        env = {ENGINE_URL_VARIABLE: proxy_url(self._direct_url, slot.proxy.port)}
        ended: list[str] = []
        for _ in range(BOOT_ATTEMPTS):
            name = slot.name if slot.replacements == 0 else f'{slot.name}r{slot.replacements}'
            worker = self._workers.start(slot.locator, name=name, env=env)
            live = asyncio.create_task(live_worker_id(self._app, worker.pid))
            while not live.done() and worker.alive():
                _ = await asyncio.wait({live}, timeout=BOOT_POLL_S)
            if live.done():
                worker_id = live.result().to_text()
                slot.live = LiveWorker(worker, worker_id)
                self._writer.setting(Source.LONG_RUN_WORKERS, WorkerStarted(name, worker.pid, worker_id, now_ns()))
                return
            live.cancel()
            code = worker.process.returncode
            assert code is not None, f'{name}: not alive and no exit code'
            self._writer.setting(Source.LONG_RUN_WORKERS, WorkerExited(name, worker.pid, code, now_ns()))
            slot.replacements += 1
            ended.append(f'{name} exit {code}: {worker.log_tail()[-1000:]}')
        raise AssertionError(f'{slot.name}: {BOOT_ATTEMPTS} worker processes ended before they were live: {ended}')

    async def kill(self, slot: Slot, fault_id: int) -> int | None:
        """Kills the worker of `slot` and starts its replacement; gives the exit code, or None when no worker ran."""
        async with self._lock:
            if slot.live is None or not slot.live.process.alive():
                return None
            worker = slot.live.process
            await asyncio.to_thread(worker.kill_tree)
            code = worker.process.returncode
            assert code is not None, f'{worker.name}: no exit code after the kill'
            self._writer.setting(Source.LONG_RUN_WORKERS, WorkerKilled(worker.name, worker.pid, fault_id, code, now_ns()))
            slot.replacements += 1
            await self.start(slot)
            return code

    async def kill_child(self, slot: Slot, holding: set[int]) -> str | None:
        """Kills one child of the worker of `slot` that holds a started body; gives the proof, or None when no child of
        it holds one (or the chosen child ended first). It holds the lock, so the worker is not replaced meanwhile."""
        async with self._lock:
            live = slot.live
            if live is None or not live.process.alive():
                return None
            children = await asyncio.to_thread(_marked_children, live.process.pid, live.process.mark, holding)
            if not children or _killed(children[0]) is not None:
                return None
            child = children[0]
            for _ in range(int(CHILD_GONE_WAIT_S / BOOT_POLL_S)):
                if _gone(child):
                    return f'child pid {child.pid} of {live.process.name} killed while it held a started body'
                await asyncio.sleep(BOOT_POLL_S)
            raise AssertionError(f'child pid {child.pid}: still runs {CHILD_GONE_WAIT_S} s after SIGKILL')

    def close_proxies(self) -> None:
        """Ends every hold and closes the proxy of every slot (on any way out of a run)."""
        for slot in self.slots:
            slot.proxy.disarm()
            slot.proxy.release()
            slot.proxy.close()

    async def replace_ended(self) -> None:
        """Records each worker that ended by itself and starts its replacement."""
        async with self._lock:
            for slot in self.slots:
                if slot.live is None or slot.live.process.alive():
                    continue
                worker = slot.live.process
                code = worker.process.returncode
                assert code is not None, f'{worker.name}: ended with no exit code'
                self._writer.setting(Source.LONG_RUN_WORKERS, WorkerExited(worker.name, worker.pid, code, now_ns()))
                slot.replacements += 1
                await self.start(slot)

    async def watch(self, stop: asyncio.Event, pause_s: float) -> None:
        while not stop.is_set():
            await self.replace_ended()
            await asyncio.sleep(pause_s)

    async def stop_all(self) -> None:
        """Stops every worker with SIGTERM (a drain) and records its exit. The proxies stay open for `close_proxies`."""
        async with self._lock:
            for slot in self.slots:
                if slot.live is not None:
                    worker = slot.live.process
                    code = await asyncio.to_thread(worker.terminate)
                    self._writer.setting(Source.LONG_RUN_WORKERS, WorkerExited(worker.name, worker.pid, code, now_ns()))
