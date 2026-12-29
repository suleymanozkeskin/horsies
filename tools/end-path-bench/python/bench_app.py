"""The Python app of the end-path lab bench (``tools/end-path-bench``).

One worker of this app runs one cell of the bench: one execution class
(``BENCH_MODE``: ``async``, ``thread`` or ``isolated``) and one set of
returned values (``BENCH_VALUES``). The child builds the values in its start
hook, so a big task body returns in O(1). The child writes what it measures
to ``$BENCH_OUT/child-<pid>.jsonl``:

- ``ready``: the values are built (``v_kb``: the RSS that the build added).
- ``mark``: a point of the async end path (``end_path_enter``,
  ``walk_start``, ``walk_end``, ``end_path_leave``).
- ``win``: one line per 100 ms: the longest gap of a 10 ms ticker
  (``gap_ms``), the longest piece of the encode (``slice_ms``) and the count
  of pieces, the longest step of the end path between two turns
  (``step_ms``: the piece, the progress report and the loop turn), the
  longest cyclic garbage collection (``gc_ms``), the RSS, the peak RSS since
  the first return and the CPU time.
- ``return``: a big task returns its value (the RSS and CPU time then).
- ``short``: a short task starts (its deadline is 1,000 ms later).

The ticker runs on the event loop in a shared async child, and on its own
thread in the other children (there it measures how long the GIL is held).
A slice is one piece of ``perennial.core.pieces`` (``in_turns`` / ``at_once``):
the bench wraps those functions in the child; the product keeps no record of
it.

- ``python bench_app.py send <plan.json>`` sends the tasks of a plan and
  writes their ids to ``$BENCH_OUT/sent.json``. An ``in_str_*`` item builds
  its text input of ``size`` bytes in the sender (the input arm of the size
  sweep).
- ``python bench_app.py worker [--profile <mode>]`` runs the worker (JSON
  logs) and writes ``TaskRunEndedEvent`` and ``ChildProcessIncidentEvent``
  notices to ``$BENCH_OUT/events.jsonl``.
- ``python bench_app.py install`` installs the schema of an empty database.
"""

import asyncio
import base64
import gc
import json
import logging
import os
import random
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Final, Literal, Never, cast

from pydantic import BaseModel, Field

from perennial import (
    AsyncAttempt,
    AsyncPerennial,
    Attempt,
    ChildProcessIncidentEvent,
    ChildProcessStart,
    Database,
    Definitions,
    Err,
    Execution,
    FeedEvent,
    Found,
    IsolatedProcesses,
    LogFormat,
    Ok,
    RunEndKind,
    Sent,
    SharedAsyncProcesses,
    SharedThreadProcesses,
    StopRequested,
    Task,
    TaskResult,
    TaskRunEndedEvent,
    TaskRunId,
    Telemetry,
    Worker,
    task,
)

OUT: Final = os.environ.get('BENCH_OUT', '/out')
MODE: Final = os.environ.get('BENCH_MODE', 'async')
WORKER_NAME: Final = 'end-path-bench'
SEATS: Final = 16
TICK_S: Final = 0.010
WINDOW_S: Final = 0.100
BIG_TIMEOUT: Final = timedelta(seconds=60)
ISOLATED_TIMEOUT: Final = timedelta(seconds=2)
ISOLATED_SLEEP_S: Final = 1.700
SHORT_TIMEOUT: Final = timedelta(seconds=1)
SHORT_SLEEP_S: Final = 5.0
THREAD_SHORT_SLEEP_S: Final = 1.1
KEEPER_TIMEOUT: Final = timedelta(seconds=600)
KEEPER_POLL_S: Final = 0.05
KEEP_VALUES: Final = os.environ.get('BENCH_KEEP_VALUES') == '1'


class Row(BaseModel):
    id: int
    name: str
    score: float


class RowAt(BaseModel):
    id: int
    name: str
    at: datetime


class Wrapper(BaseModel):
    at: datetime
    rows: list[Row]


class RowsPage(BaseModel):
    kind: Literal['rows']
    rows: list[Row]


class EmptyPage(BaseModel):
    kind: Literal['empty']


Tagged = Annotated[RowsPage | EmptyPage, Field(discriminator='kind')]


class BigInput(BaseModel):
    return_at: float
    slot: int


class SeqInput(BaseModel):
    seq: int


AT: Final = datetime(2026, 12, 3, 12, 0, 0, tzinfo=UTC)


def build_incomp(body_bytes: int) -> str:
    """Deterministic incompressible ASCII text of ``body_bytes`` bytes (base64
    alphabet, no JSON escapes)."""
    raw_bytes = ((body_bytes + 3) // 4) * 3
    encoded = base64.b64encode(random.Random(0x5EED_CAFE).randbytes(raw_bytes)).decode('ascii')
    return encoded[:body_bytes]


def build_value(kind: str, size: int) -> Any:
    """The value of ``kind``: ``size`` bytes of JSON text (``str``, ``wide``,
    ``incomp``) or ``size`` items."""
    match kind:
        case 'str':
            return 'x' * (size - 2)
        case 'wide':
            # One character outside the BMP makes CPython store 4 bytes per code point.
            return 'x' * max(0, size - 6) + '\U0001f680'
        case 'incomp':
            return build_incomp(max(0, size - 2))
        case 'rows':
            return [Row.model_construct(id=i, name=f'n{i}', score=i * 0.5) for i in range(size)]
        case 'rows_at':
            return [
                RowAt.model_construct(id=i, name=f'n{i}', at=AT + timedelta(seconds=i))
                for i in range(size)
            ]
        case 'wrapper':
            return Wrapper.model_construct(at=AT, rows=build_value('rows', size))
        case 'tagged':
            return RowsPage.model_construct(kind='rows', rows=build_value('rows', size))
        case 'ints':
            return [i % 1000 for i in range(size)]
        case 'dict':
            return {f'k{i}': i for i in range(size)}
        case _:
            raise ValueError(f'unknown value kind {kind!r}')


OK_TYPES: Final[dict[str, Any]] = {
    'str': str,
    'wide': str,
    'incomp': str,
    'rows': list[Row],
    'rows_at': list[RowAt],
    'wrapper': Wrapper,
    'tagged': Tagged,
    'ints': list[int],
    'dict': dict[str, int],
}


class Probe:
    """What the child measures; one per process."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.gap_s = 0.0
        self.slice_s = 0.0
        self.slices = 0
        self.gc_s = 0.0
        self.gc_started = 0.0
        self.step_s = 0.0
        self.returned = False
        self.path = os.path.join(OUT, f'child-{os.getpid()}.jsonl')

    def write(self, line: dict[str, Any]) -> None:
        with open(self.path, 'a', encoding='utf-8') as out:
            out.write(json.dumps(line) + '\n')

    def gap(self, seconds: float) -> None:
        with self.lock:
            self.gap_s = max(self.gap_s, seconds)

    def slice(self, seconds: float) -> None:
        with self.lock:
            self.slice_s = max(self.slice_s, seconds)
            self.slices += 1

    def collected(self, phase: str, _info: dict[str, int]) -> None:
        """A ``gc.callbacks`` hook: the longest collection of the window."""
        match phase:
            case 'start':
                self.gc_started = time.perf_counter()
            case 'stop':
                with self.lock:
                    self.gc_s = max(self.gc_s, time.perf_counter() - self.gc_started)
            case _:
                pass

    def step(self, seconds: float) -> None:
        with self.lock:
            self.step_s = max(self.step_s, seconds)

    def take(self) -> tuple[float, float, int, float, float]:
        with self.lock:
            taken = (self.gap_s, self.slice_s, self.slices, self.gc_s, self.step_s)
            self.gap_s, self.slice_s, self.slices, self.gc_s, self.step_s = 0.0, 0.0, 0, 0.0, 0.0
        return taken


child_probe: Probe | None = None
VALUES: dict[str, Any] = {}
USES_LEFT: dict[str, int] = {}
VALUES_LOCK = threading.Lock()
TICKERS: list[asyncio.Task[None]] = []


def memory_kb() -> tuple[int, int]:
    """VmRSS and VmHWM of this process, in KiB."""
    rss = hwm = 0
    with open('/proc/self/status', encoding='ascii') as status:
        for line in status:
            if line.startswith('VmRSS:'):
                rss = int(line.split()[1])
            elif line.startswith('VmHWM:'):
                hwm = int(line.split()[1])
    return rss, hwm


def cpu_s() -> float:
    """User and system CPU time of this process, in seconds."""
    with open('/proc/self/stat', encoding='ascii') as stat:
        fields = stat.read().rsplit(')', 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf('SC_CLK_TCK')


def reset_peak() -> None:
    """Set VmHWM to the RSS of now (Linux ``clear_refs`` value 5)."""
    with open('/proc/self/clear_refs', 'w', encoding='ascii') as refs:
        refs.write('5')


def first_child_of_container() -> bool:
    """True in the first task child of this worker container only, so a
    replacement child does not build the values again."""
    try:
        fd = os.open(os.path.join(OUT, 'values-built'), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        return False
    os.close(fd)
    return True


def ticker_thread(probe: Probe) -> None:
    last = time.perf_counter()
    while True:
        time.sleep(TICK_S)
        now = time.perf_counter()
        probe.gap(now - last)
        last = now


async def ticker_loop(probe: Probe) -> None:
    last = time.perf_counter()
    while True:
        await asyncio.sleep(TICK_S)
        now = time.perf_counter()
        probe.gap(now - last)
        last = now


def window_writer(probe: Probe) -> None:
    while True:
        time.sleep(WINDOW_S)
        gap, slice_s, slices, gc_s, step_s = probe.take()
        rss, hwm = memory_kb()
        probe.write({
            'ev': 'win',
            't': time.time(),
            'gap_ms': gap * 1000,
            'slice_ms': slice_s * 1000,
            'slices': slices,
            'gc_ms': gc_s * 1000,
            'step_ms': step_s * 1000,
            'rss_kb': rss,
            'hwm_kb': hwm,
            'cpu_s': cpu_s(),
        })


def wrap_slices(probe: Probe) -> None:
    """Time each piece of ``perennial.core.pieces`` driven by ``compile`` for
    task end encoding (``returned is not None``)."""
    from perennial.core import compile as compile_mod
    from perennial.core import pieces as pieces_mod

    tell_progress: Callable[[Any], None] = pieces_mod._tell_progress  # pyright: ignore[reportPrivateUsage]

    def timed_at_once(pieces: Any, returned: Any) -> Any:
        if returned is None:
            return pieces_mod.at_once(pieces, None)
        probe.write({'ev': 'mark', 'at': 'end_path_enter', 't': time.time()})
        probe.write({'ev': 'mark', 'at': 'walk_start', 't': time.time()})
        try:
            while True:
                step_start = time.perf_counter()
                try:
                    next(pieces)
                except StopIteration as end:
                    elapsed = time.perf_counter() - step_start
                    probe.slice(elapsed)
                    probe.step(elapsed)
                    probe.write({'ev': 'mark', 'at': 'walk_end', 't': time.time()})
                    return end.value
                slice_elapsed = time.perf_counter() - step_start
                probe.slice(slice_elapsed)
                tell_progress(returned)
                probe.step(time.perf_counter() - step_start)
        finally:
            probe.write({'ev': 'mark', 'at': 'end_path_leave', 't': time.time()})

    async def timed_in_turns(pieces: Any, returned: Any) -> Any:
        if returned is None:
            return await pieces_mod.in_turns(pieces, None)
        probe.write({'ev': 'mark', 'at': 'end_path_enter', 't': time.time()})
        probe.write({'ev': 'mark', 'at': 'walk_start', 't': time.time()})
        try:
            while True:
                step_start = time.perf_counter()
                try:
                    next(pieces)
                except StopIteration as end:
                    elapsed = time.perf_counter() - step_start
                    probe.slice(elapsed)
                    probe.step(elapsed)
                    probe.write({'ev': 'mark', 'at': 'walk_end', 't': time.time()})
                    return end.value
                slice_elapsed = time.perf_counter() - step_start
                probe.slice(slice_elapsed)
                tell_progress(returned)
                probe.step(time.perf_counter() - step_start)
                await asyncio.sleep(0)
        finally:
            probe.write({'ev': 'mark', 'at': 'end_path_leave', 't': time.time()})

    compile_mod.at_once = timed_at_once
    compile_mod.in_turns = timed_in_turns


def _start_child_common() -> Probe:
    global child_probe
    probe = Probe()
    child_probe = probe
    wrap_slices(probe)
    gc.callbacks.append(probe.collected)
    rss_before, _ = memory_kb()
    started = time.perf_counter()
    v_kb_by_kind: dict[str, int] = {}
    if first_child_of_container():
        for spec in json.loads(os.environ.get('BENCH_VALUES', '[]')):
            kind_before, _ = memory_kb()
            VALUES[spec['kind']] = build_value(spec['kind'], spec['size'])
            USES_LEFT[spec['kind']] = spec['count']
            v_kb_by_kind[spec['kind']] = memory_kb()[0] - kind_before
    rss_after, _ = memory_kb()
    probe.write({
        'ev': 'ready',
        't': time.time(),
        'pid': os.getpid(),
        'mode': MODE,
        'build_s': time.perf_counter() - started,
        'v_kb': rss_after - rss_before,
        'v_kb_by_kind': v_kb_by_kind,
    })
    threading.Thread(target=window_writer, args=(probe,), daemon=True, name='bench-window').start()
    return probe


async def start_async_child() -> None:
    """Start hook for shared async children: builds values and starts the 10 ms loop ticker."""
    probe = _start_child_common()
    TICKERS.append(asyncio.get_running_loop().create_task(ticker_loop(probe)))


def start_sync_child() -> None:
    """Start hook for shared thread and isolated children: builds values and starts the ticker thread."""
    probe = _start_child_common()
    threading.Thread(target=ticker_thread, args=(probe,), daemon=True, name='bench-tick').start()


def note_return(run_id: TaskRunId, kind: str) -> None:
    probe = child_probe
    assert probe is not None, 'child start hook runs first'
    with probe.lock:
        first = not probe.returned
        probe.returned = True
    if first:
        reset_peak()
    rss, _ = memory_kb()
    probe.write({
        'ev': 'return',
        't': time.time(),
        'task_id': run_id.to_text(),
        'kind': kind,
        'rss_kb': rss,
        'cpu_s': cpu_s(),
        'first': first,
    })


def note_short(run_id: TaskRunId) -> None:
    probe = child_probe
    assert probe is not None, 'child start hook runs first'
    probe.write({'ev': 'short', 't': time.time(), 'task_id': run_id.to_text()})


def value_of(kind: str) -> Any:
    """The value of ``kind``. The last big task of the kind takes it out, so
    the child holds it only until the end of that task, as a body that
    builds its value would. With ``BENCH_KEEP_VALUES=1`` the child keeps
    every value: the end path then never drops the last reference."""
    with VALUES_LOCK:
        USES_LEFT[kind] -= 1
        if USES_LEFT[kind] == 0 and not KEEP_VALUES:
            return VALUES.pop(kind)
        return VALUES[kind]


def _make_async_big(kind: str, ok_type: Any) -> Task[BigInput, Any, Never]:
    async def body(attempt: AsyncAttempt, inp: BigInput) -> Any:
        await asyncio.sleep(max(0.0, inp.return_at - time.time()))
        value = value_of(kind)
        note_return(attempt.run_id, kind)
        return Ok(value)

    body.__name__ = f'big_{kind}_async'
    body.__annotations__ = {'attempt': AsyncAttempt, 'inp': BigInput, 'return': TaskResult[ok_type, Never]}
    return cast('Task[BigInput, Any, Never]', task(f'big_{kind}_async', execution=Execution.SHARED, timeout=BIG_TIMEOUT)(body))


def _make_thread_big(kind: str, ok_type: Any) -> Task[BigInput, Any, Never]:
    def body(attempt: Attempt, inp: BigInput) -> Any:
        time.sleep(max(0.0, inp.return_at - time.time()))
        value = value_of(kind)
        note_return(attempt.run_id, kind)
        return Ok(value)

    body.__name__ = f'big_{kind}_thread'
    body.__annotations__ = {'attempt': Attempt, 'inp': BigInput, 'return': TaskResult[ok_type, Never]}
    return cast('Task[BigInput, Any, Never]', task(f'big_{kind}_thread', execution=Execution.SHARED, timeout=BIG_TIMEOUT)(body))


def _make_isolated_big(kind: str, ok_type: Any) -> Task[BigInput, Any, Never]:
    def body(attempt: Attempt, inp: BigInput) -> Any:
        _ = inp.return_at
        time.sleep(ISOLATED_SLEEP_S)
        value = value_of(kind)
        note_return(attempt.run_id, kind)
        return Ok(value)

    body.__name__ = f'big_{kind}_isolated'
    body.__annotations__ = {'attempt': Attempt, 'inp': BigInput, 'return': TaskResult[ok_type, Never]}
    return cast(
        'Task[BigInput, Any, Never]',
        task(f'big_{kind}_isolated', execution=Execution.ISOLATED, timeout=ISOLATED_TIMEOUT)(body),
    )


@task('in_str_async', execution=Execution.SHARED, timeout=BIG_TIMEOUT)
async def in_str_async(attempt: AsyncAttempt, text: str) -> TaskResult[int, Never]:
    """The input arm: a large text input; returns its length."""
    note_return(attempt.run_id, 'in_str')
    return Ok(len(text))


@task('in_str_thread', execution=Execution.SHARED, timeout=BIG_TIMEOUT)
def in_str_thread(attempt: Attempt, text: str) -> TaskResult[int, Never]:
    note_return(attempt.run_id, 'in_str')
    return Ok(len(text))


@task('in_str_isolated', execution=Execution.ISOLATED, timeout=BIG_TIMEOUT)
def in_str_isolated(attempt: Attempt, text: str) -> TaskResult[int, Never]:
    note_return(attempt.run_id, 'in_str')
    return Ok(len(text))


@task('short_async', execution=Execution.SHARED, timeout=SHORT_TIMEOUT)
async def short_async(attempt: AsyncAttempt, inp: SeqInput) -> TaskResult[int, Never]:
    """Sleeps past its deadline; returns StopRequested when the deadline cancels it."""
    note_short(attempt.run_id)
    started = time.monotonic()
    while time.monotonic() - started < SHORT_SLEEP_S:
        stop = attempt.stop_request()
        if isinstance(stop, StopRequested):
            return stop
        await asyncio.sleep(0.001)
    return Ok(inp.seq)


@task('short_thread', execution=Execution.SHARED, timeout=SHORT_TIMEOUT)
def short_thread(attempt: Attempt, inp: SeqInput) -> TaskResult[int, Never]:
    """Returns 100 ms after its deadline (a thread cannot be stopped)."""
    note_short(attempt.run_id)
    time.sleep(THREAD_SHORT_SLEEP_S)
    return Ok(inp.seq)


@task('keeper_thread', execution=Execution.SHARED, timeout=KEEPER_TIMEOUT)
def keeper_thread(_attempt: Attempt, inp: SeqInput) -> TaskResult[int, Never]:
    """Holds a run with time left in a shared thread child until the driver
    writes ``$BENCH_OUT/keeper-release``: a closed thread child whose runs
    are all past their deadline is killed, and the keeper keeps that kill
    out of the cell."""
    release = os.path.join(OUT, 'keeper-release')
    while not os.path.exists(release):
        time.sleep(KEEPER_POLL_S)
    return Ok(inp.seq)


ASYNC_TASKS: dict[str, Task[Any, Any, Never]] = {
    **{f'big_{kind}_async': _make_async_big(kind, ok_type) for kind, ok_type in OK_TYPES.items()},
    'in_str_async': in_str_async,
    'short_async': short_async,
}
THREAD_TASKS: dict[str, Task[Any, Any, Never]] = {
    **{f'big_{kind}_thread': _make_thread_big(kind, ok_type) for kind, ok_type in OK_TYPES.items()},
    'in_str_thread': in_str_thread,
    'short_thread': short_thread,
    'keeper_thread': keeper_thread,
}
ISOLATED_TASKS: dict[str, Task[Any, Any, Never]] = {
    **{f'big_{kind}_isolated': _make_isolated_big(kind, ok_type) for kind, ok_type in OK_TYPES.items()},
    'in_str_isolated': in_str_isolated,
}
TASKS_BY_MODE: Final[dict[str, dict[str, Task[Any, Any, Never]]]] = {
    'async': ASYNC_TASKS,
    'thread': THREAD_TASKS,
    'isolated': ISOLATED_TASKS,
}
ALL_TASKS: Final[dict[str, Task[Any, Any, Never]]] = {**ASYNC_TASKS, **THREAD_TASKS, **ISOLATED_TASKS}


def database_url() -> str:
    return os.environ.get('BENCH_DB_URL', 'postgresql://postgres@end-path-bench-pg:5432/bench_py')


def definitions_for(mode: str) -> Definitions:
    return Definitions(tasks=tuple(TASKS_BY_MODE[mode].values()))


def worker_settings(mode: str) -> Worker:
    match mode:
        case 'thread':
            return Worker(
                WORKER_NAME,
                shared_thread=SharedThreadProcesses(
                    count=1, seats_per_process=SEATS, max_drain_time=timedelta(seconds=30)
                ),
                child_process_start=ChildProcessStart(start_sync_child, max_duration=timedelta(seconds=10)),
            )
        case 'isolated':
            return Worker(
                WORKER_NAME,
                isolated=IsolatedProcesses(count=1),
                child_process_start=ChildProcessStart(start_sync_child, max_duration=timedelta(seconds=10)),
            )
        case _:
            return Worker(
                WORKER_NAME,
                shared_async=SharedAsyncProcesses(
                    count=1, seats_per_process=SEATS, max_drain_time=timedelta(seconds=30)
                ),
                child_process_start=ChildProcessStart(start_async_child, max_duration=timedelta(seconds=10)),
            )


def build_app(mode: str, *, with_worker: bool) -> AsyncPerennial:
    logging.getLogger('perennial').setLevel(logging.INFO)
    created = AsyncPerennial.create(
        definitions_for(mode),
        database=Database(url=database_url()),
        worker=worker_settings(mode) if with_worker else None,
        telemetry=Telemetry(logs=LogFormat.JSON),
    )
    match created:
        case Ok(value=app):
            return app
        case Err(error=invalid):
            raise RuntimeError(f'AsyncPerennial.create refused: {invalid}')


def append_event(line: dict[str, Any]) -> None:
    with open(os.path.join(OUT, 'events.jsonl'), 'a', encoding='utf-8') as out:
        out.write(json.dumps(line) + '\n')


def install_notice_handler(app: AsyncPerennial) -> None:
    def on_notice(event: FeedEvent) -> None:
        match event:
            case TaskRunEndedEvent(run_id=run_id, end=end, cause=cause):
                decided = end in (RunEndKind.DEADLINE_PASSED, RunEndKind.CANCELLED)
                end_text = 'DecidedByWorker' if decided else f'{end.value} {cause!r}'
                append_event({'ev': 'ended', 'task_id': run_id.to_text(), 'at': time.time(), 'end': end_text})
            case ChildProcessIncidentEvent(execution=execution, exit_kind=exit_kind, exit_value=exit_value):
                append_event({
                    'ev': 'replaced',
                    'at': time.time(),
                    'reason': f'{execution.value} {exit_kind.value} {exit_value!r}',
                })
            case _:
                pass

    app.ops.on_notice(on_notice)


async def send_plan(plan_path: str) -> int:
    """Send each item of the plan at its time; write the task ids."""
    with open(plan_path, encoding='utf-8') as plan_file:
        plan = json.load(plan_file)
    app = build_app(MODE, with_worker=False)
    try:
        sent: list[dict[str, Any]] = []
        for item in plan:
            delay = max(0.0, item['at'] - time.time())
            if delay > 0:
                await asyncio.sleep(delay)
            task_name: str = item['task']
            raw_args: dict[str, Any] = item['args']
            payload: Any
            if task_name.startswith('in_str_'):
                payload = build_value('str', int(raw_args['size']))
            elif task_name.startswith('big_'):
                payload = BigInput(return_at=float(raw_args['return_at']), slot=int(raw_args['slot']))
            else:
                payload = SeqInput(seq=int(raw_args['seq']))
            outcome = await app.send(ALL_TASKS[task_name], payload)
            match outcome:
                case Sent(run=run_ref):
                    sent.append({
                        'task_id': run_ref.id.to_text(),
                        'role': item['role'],
                        'task': task_name,
                        'sent_at': time.time(),
                    })
                case other:
                    print(f'bench: send of {task_name} failed: {other}', file=sys.stderr)
                    return 1
        with open(os.path.join(OUT, 'sent.json'), 'w', encoding='utf-8') as out:
            json.dump(sent, out)
        return 0
    finally:
        await app.close()


async def run_worker(mode: str) -> int:
    app = build_app(mode, with_worker=True)
    install_notice_handler(app)
    try:
        served = await app.serve()
        match served:
            case Ok(value=stopped):
                print(f'worker stopped: {stopped.cause.value}')
                return 0
            case Err(error=reason):
                print(f'worker not served: {reason}', file=sys.stderr)
                return 1
    finally:
        await app.close()


async def install_schema() -> int:
    """Installs the schema of an empty database: spawns a worker process so it
    installs the migration chain on serve, waits for registration, then drains
    it cleanly."""
    with tempfile.TemporaryDirectory(prefix='perennial-bench-install-') as install_out:
        env = {**os.environ, 'BENCH_OUT': install_out, 'BENCH_VALUES': '[]'}
        proc = subprocess.Popen(
            [sys.executable, os.path.abspath(__file__), 'worker', '--profile', MODE],
            env=env,
        )
        driver = build_app(MODE, with_worker=False)
        try:
            deadline = time.monotonic() + 60.0
            worker_id = None
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    print(f'bench: install worker exited early with code {proc.returncode}', file=sys.stderr)
                    return 1
                health = await driver.ops.health()
                if isinstance(health, Found) and health.value.workers:
                    worker_id = health.value.workers[0].id
                    break
                await asyncio.sleep(0.05)
            if worker_id is None:
                proc.terminate()
                proc.wait(timeout=10)
                print('bench: the worker did not register within 60 s', file=sys.stderr)
                return 1
            await driver.ops.drain_worker(worker_id, reason='schema installed')
            code = proc.wait(timeout=60)
            return 0 if code == 0 else 1
        finally:
            await driver.close()
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=10)


def main() -> int:
    match sys.argv[1:]:
        case ['send', plan_path]:
            return asyncio.run(send_plan(plan_path))
        case ['install']:
            return asyncio.run(install_schema())
        case ['worker']:
            return asyncio.run(run_worker(MODE))
        case ['worker', '--profile', profile]:
            return asyncio.run(run_worker(profile))
        case _:
            print('usage: python bench_app.py worker [--profile <mode>] | send <plan.json> | install', file=sys.stderr)
            return 2


if __name__ == '__main__':
    sys.exit(main())
