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
  (``gap_ms``), the longest slice of the encode (``slice_ms``) and the count
  of slices, the longest step of the end path between two turns
  (``step_ms``: the slice, the stop check, the progress report and the
  drops), the longest cyclic garbage collection (``gc_ms``), the RSS, the
  peak RSS since the first return and the CPU time.
- ``return``: a big task returns its value (the RSS and CPU time then).
- ``short``: a short task starts (its deadline is 1,000 ms later).

The ticker runs on the event loop in a shared async child, and on its own
thread in the other children (there it measures how long the GIL is held).
A slice is one call of ``advance_one_pass_walk``: the bench wraps that call;
the product keeps no record of it.

``python -m bench_app send <plan.json>`` sends the tasks of a plan and writes
their ids to ``$BENCH_OUT/sent.json``. An ``in_str_*`` item builds its text
input of ``size`` bytes in the sender (the input arm of the size sweep). The handler child writes the
``AttemptEnded`` and ``ChildReplaced`` events to ``$BENCH_OUT/events.jsonl``.
"""

import asyncio
import gc
import json
import os
import sys
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Final, Literal, cast

from pydantic import BaseModel, Field, SecretStr

from horsies import (
    AppConfig,
    Err,
    Execution,
    Horsies,
    IsolatedChildren,
    JsonLogs,
    Ok,
    OutageTolerance,
    PostgresConfig,
    Result,
    SharedAsyncChildren,
    SharedThreadChildren,
    TaskError,
    TaskRuntime,
    WorkerProfile,
)
from horsies.telemetry import AttemptEnded, ChildReplaced

OUT: Final = os.environ.get('BENCH_OUT', '/out')
MODE: Final = os.environ.get('BENCH_MODE', 'async')
SEATS: Final = 16
TICK_S: Final = 0.010
WINDOW_S: Final = 0.100
BIG_TIMEOUT_MS: Final = 60_000
ISOLATED_TIMEOUT_MS: Final = 2_000
ISOLATED_RETURN_BEFORE_DEADLINE_S: Final = 0.300
SHORT_TIMEOUT_MS: Final = 1_000
SHORT_SLEEP_S: Final = 5.0
THREAD_SHORT_SLEEP_S: Final = 1.1
KEEPER_TIMEOUT_MS: Final = 600_000
KEEPER_POLL_S: Final = 0.05
CHILD_SHARED_SEATS: Final = SEATS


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

AT: Final = datetime(2026, 12, 3, 12, 0, 0, tzinfo=UTC)


def build_value(kind: str, size: int) -> Any:
    """The value of ``kind``: ``size`` bytes of JSON text (``str``) or
    ``size`` items."""
    match kind:
        case 'str':
            return 'x' * (size - 2)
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

    def collected(self, phase: str, info: dict[str, int]) -> None:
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
            'ev': 'win', 't': time.time(), 'gap_ms': gap * 1000, 'slice_ms': slice_s * 1000,
            'slices': slices, 'gc_ms': gc_s * 1000, 'step_ms': step_s * 1000, 'rss_kb': rss, 'hwm_kb': hwm,
            'cpu_s': cpu_s(),
        })


def wrap_slices(probe: Probe) -> None:
    """Time each slice of the encode: one call of ``advance_one_pass_walk``,
    which ``_walk_slices`` looks up at each call."""
    from horsies.core.worker import end_path

    original: Callable[[Any], Any] = end_path.advance_one_pass_walk

    def timed(walk: Any) -> Any:
        start = time.perf_counter()
        try:
            return original(walk)
        finally:
            probe.slice(time.perf_counter() - start)

    end_path.advance_one_pass_walk = timed

    walk_slices: Callable[..., Any] = end_path._walk_slices  # pyright: ignore[reportPrivateUsage] - the bench times a private step

    def timed_walk_slices(*args: Any) -> Any:
        """``_walk_slices`` with the time of each step between two yields:
        the stop check, the slice, the progress report and the drops."""
        inner = walk_slices(*args)
        probe.write({'ev': 'mark', 'at': 'walk_start', 't': time.time()})
        while True:
            start = time.perf_counter()
            try:
                next(inner)
            except StopIteration as ended:
                probe.step(time.perf_counter() - start)
                probe.write({'ev': 'mark', 'at': 'walk_end', 't': time.time()})
                return ended.value
            probe.step(time.perf_counter() - start)
            yield

    end_path._walk_slices = timed_walk_slices  # pyright: ignore[reportPrivateUsage]

    from horsies.core.worker import shared_runner

    in_slices: Callable[..., Any] = shared_runner.encoded_body_end_in_slices

    async def marked_in_slices(*args: Any) -> Any:
        """The async end path with a mark at its entry and at its exit: the
        time from the return of the body to the entry is the check of the
        returned value; the time after the exit is the send and the drop."""
        probe.write({'ev': 'mark', 'at': 'end_path_enter', 't': time.time()})
        try:
            return await in_slices(*args)
        finally:
            probe.write({'ev': 'mark', 'at': 'end_path_leave', 't': time.time()})

    shared_runner.encoded_body_end_in_slices = marked_in_slices


def database_url() -> str:
    return os.environ.get('BENCH_DB_URL', 'postgresql://postgres@end-path-bench-pg:5432/bench_py')


app = Horsies(AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=PostgresConfig(database_url=SecretStr(database_url())),
    log_format=JsonLogs(),
    worker_profiles={
        'async': WorkerProfile(shared_async=SharedAsyncChildren(count=1, seats=CHILD_SHARED_SEATS)),
        'thread': WorkerProfile(shared_thread=SharedThreadChildren(count=1, seats=CHILD_SHARED_SEATS)),
        'isolated': WorkerProfile(isolated=IsolatedChildren(count=1)),
    },
))


@app.on_child_start
def start_child() -> None:
    """Build the values, start the window writer and, outside a shared async
    child, the ticker thread."""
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
        'ev': 'ready', 't': time.time(), 'pid': os.getpid(), 'mode': MODE,
        'build_s': time.perf_counter() - started, 'v_kb': rss_after - rss_before,
        'v_kb_by_kind': v_kb_by_kind,
    })
    threading.Thread(target=window_writer, args=(probe,), daemon=True, name='bench-window').start()
    if MODE != 'async':
        threading.Thread(target=ticker_thread, args=(probe,), daemon=True, name='bench-tick').start()


@app.on_shared_async_child_start
async def start_loop_ticker() -> None:
    """The 10 ms ticker on the event loop of a shared async child."""
    assert child_probe is not None, 'on_child_start runs first'
    TICKERS.append(asyncio.get_running_loop().create_task(ticker_loop(child_probe)))


def note_return(runtime: TaskRuntime, kind: str) -> None:
    probe = child_probe
    assert probe is not None, 'on_child_start runs first'
    with probe.lock:
        first = not probe.returned
        probe.returned = True
    if first:
        reset_peak()
    rss, _ = memory_kb()
    probe.write({
        'ev': 'return', 't': time.time(), 'task_id': str(runtime.task_id), 'kind': kind,
        'rss_kb': rss, 'cpu_s': cpu_s(), 'first': first,
    })


KEEP_VALUES: Final = os.environ.get('BENCH_KEEP_VALUES') == '1'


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


def async_big(kind: str) -> Callable[..., Any]:
    async def body(runtime: TaskRuntime, *, return_at: float, slot: int) -> Result[OK_TYPES[kind], TaskError]:  # type: ignore[valid-type]
        await asyncio.sleep(max(0.0, return_at - time.time()))
        value = value_of(kind)
        note_return(runtime, kind)
        return Ok(value)

    body.__name__ = f'big_{kind}_async'
    return cast('Callable[..., Any]', body)


def thread_big(kind: str) -> Callable[..., Any]:
    def body(runtime: TaskRuntime, *, return_at: float, slot: int) -> Result[OK_TYPES[kind], TaskError]:  # type: ignore[valid-type]
        time.sleep(max(0.0, return_at - time.time()))
        value = value_of(kind)
        note_return(runtime, kind)
        return Ok(value)

    body.__name__ = f'big_{kind}_thread'
    return cast('Callable[..., Any]', body)


def isolated_big(kind: str) -> Callable[..., Any]:
    def body(runtime: TaskRuntime, *, return_at: float, slot: int) -> Result[OK_TYPES[kind], TaskError]:  # type: ignore[valid-type]
        time.sleep(ISOLATED_TIMEOUT_MS / 1000 - ISOLATED_RETURN_BEFORE_DEADLINE_S)
        value = value_of(kind)
        note_return(runtime, kind)
        return Ok(value)

    body.__name__ = f'big_{kind}_isolated'
    return cast('Callable[..., Any]', body)


TASKS: dict[str, Any] = {}
for _kind in OK_TYPES:
    TASKS[f'big_{_kind}_async'] = app.task(
        name=f'big_{_kind}_async', execution=Execution.SHARED_ASYNC, timeout_ms=BIG_TIMEOUT_MS,
    )(async_big(_kind))
    TASKS[f'big_{_kind}_thread'] = app.task(
        name=f'big_{_kind}_thread', execution=Execution.SHARED_THREAD, timeout_ms=BIG_TIMEOUT_MS,
    )(thread_big(_kind))
    TASKS[f'big_{_kind}_isolated'] = app.task(
        name=f'big_{_kind}_isolated', execution=Execution.ISOLATED, timeout_ms=ISOLATED_TIMEOUT_MS,
    )(isolated_big(_kind))


@app.task(name='in_str_async', execution=Execution.SHARED_ASYNC, timeout_ms=BIG_TIMEOUT_MS)
async def in_str_async(runtime: TaskRuntime, *, text: str) -> Result[int, TaskError]:
    """The input arm: a large text input; returns its length."""
    note_return(runtime, 'in_str')
    return Ok(len(text))


@app.task(name='in_str_thread', execution=Execution.SHARED_THREAD, timeout_ms=BIG_TIMEOUT_MS)
def in_str_thread(runtime: TaskRuntime, *, text: str) -> Result[int, TaskError]:
    note_return(runtime, 'in_str')
    return Ok(len(text))


@app.task(name='in_str_isolated', execution=Execution.ISOLATED, timeout_ms=BIG_TIMEOUT_MS)
def in_str_isolated(runtime: TaskRuntime, *, text: str) -> Result[int, TaskError]:
    note_return(runtime, 'in_str')
    return Ok(len(text))


def note_short(runtime: TaskRuntime) -> None:
    probe = child_probe
    assert probe is not None, 'on_child_start runs first'
    probe.write({'ev': 'short', 't': time.time(), 'task_id': str(runtime.task_id)})


@app.task(name='short_async', execution=Execution.SHARED_ASYNC, timeout_ms=SHORT_TIMEOUT_MS)
async def short_async(runtime: TaskRuntime, *, seq: int) -> Result[int, TaskError]:
    """Sleeps past its deadline; the deadline cancels it."""
    note_short(runtime)
    await asyncio.sleep(SHORT_SLEEP_S)
    return Ok(seq)


@app.task(name='short_thread', execution=Execution.SHARED_THREAD, timeout_ms=SHORT_TIMEOUT_MS)
def short_thread(runtime: TaskRuntime, *, seq: int) -> Result[int, TaskError]:
    """Returns 100 ms after its deadline (a thread cannot be stopped)."""
    note_short(runtime)
    time.sleep(THREAD_SHORT_SLEEP_S)
    return Ok(seq)


@app.task(name='keeper_thread', execution=Execution.SHARED_THREAD, timeout_ms=KEEPER_TIMEOUT_MS)
def keeper_thread(runtime: TaskRuntime, *, seq: int) -> Result[int, TaskError]:
    """Holds a run with time left in a shared thread child until the driver
    writes ``$BENCH_OUT/keeper-release``: a closed thread child whose runs
    are all past their deadline is killed, and the keeper keeps that kill
    out of the cell."""
    release = os.path.join(OUT, 'keeper-release')
    while not os.path.exists(release):
        time.sleep(KEEPER_POLL_S)
    return Ok(seq)


def append_event(line: dict[str, Any]) -> None:
    with open(os.path.join(OUT, 'events.jsonl'), 'a', encoding='utf-8') as out:
        out.write(json.dumps(line) + '\n')


@app.on_event(AttemptEnded)
def record_end(event: AttemptEnded) -> None:
    append_event({
        'ev': 'ended', 'task_id': str(event.task_id), 'task_name': event.task_name,
        'at': event.at.timestamp(), 'end': repr(event.end)[:300],
    })


@app.on_event(ChildReplaced)
def record_replaced(event: ChildReplaced) -> None:
    append_event({
        'ev': 'replaced', 'at': event.at.timestamp(), 'reason': event.reason,
        'pid': event.child_pid,
    })


def send_plan(plan_path: str) -> int:
    """Send each item of the plan at its time; write the task ids."""
    with open(plan_path, encoding='utf-8') as plan_file:
        plan = json.load(plan_file)
    installed = app.install_schema()
    match installed:
        case Err(err_value=error):
            print(f'schema install failed: {error}', file=sys.stderr)
            return 1
        case Ok():
            pass
    sent: list[dict[str, Any]] = []
    for item in plan:
        time.sleep(max(0.0, item['at'] - time.time()))
        args: dict[str, Any] = item['args']
        if item['task'].startswith('in_str_'):
            args = {'text': build_value('str', args['size'])}
        result: Result[Any, Any] = TASKS[item['task']].send(**args)
        match result:
            case Ok(ok_value=handle):
                sent.append({'task_id': str(handle.task_id), 'role': item['role'], 'task': item['task'], 'sent_at': time.time()})
            case Err(err_value=error):
                print(f'send of {item["task"]} failed: {error}', file=sys.stderr)
                return 1
    with open(os.path.join(OUT, 'sent.json'), 'w', encoding='utf-8') as out:
        json.dump(sent, out)
    return 0


TASKS['short_async'] = short_async
TASKS['short_thread'] = short_thread
TASKS['keeper_thread'] = keeper_thread
TASKS['in_str_async'] = in_str_async
TASKS['in_str_thread'] = in_str_thread
TASKS['in_str_isolated'] = in_str_isolated

if __name__ == '__main__':
    match sys.argv[1:]:
        case ['send', plan_path]:
            sys.exit(send_plan(plan_path))
        case ['install']:
            match app.install_schema():
                case Ok():
                    sys.exit(0)
                case Err(err_value=error):
                    print(f'schema install failed: {error}', file=sys.stderr)
                    sys.exit(1)
        case _:
            print('usage: python -m bench_app send <plan.json> | install', file=sys.stderr)
            sys.exit(2)
