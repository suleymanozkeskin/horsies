"""The parent memory sampler of fault row L49: ``VmRSS`` and the glibc bytes in use of the worker parent.

The L49 worker app starts it in the worker parent only. The sampler thread appends JSON lines to the
log of its worker container:

- one start line: ``{"kind": "start", "pid", "ts_wall", "heap_counter": "mallinfo2"}``, or
  ``"heap_counter": "unavailable"`` with ``"cause"`` when the C library has no ``mallinfo2``
  (a C library other than glibc, or glibc before 2.33);
- one sample line every ``L49_PARENT_MEMORY_SAMPLE_INTERVAL_S``: ``{"kind": "sample", "pid",
  "ts_wall", "vmrss_bytes"}``, with ``"heap_in_use_bytes"`` (``uordblks + hblkhd`` of
  ``mallinfo2()``) when the counter is ``mallinfo2``;
- one stop line ``{"kind": "stopped", "pid", "ts_wall", "cause"}`` when the own ``VmRSS`` cannot
  be read, or after ``L49_PARENT_MEMORY_SAMPLE_LIMIT`` samples.

Takes its interval and sample limit from the L49 profile; uses no ``perennial`` API.
"""

from __future__ import annotations

import ctypes
import json
import os
import sys
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Final, TextIO, cast

from faults.tier2.app.l49_profile import (
    L49_PARENT_MEMORY_SAMPLE_INTERVAL_S,
    L49_PARENT_MEMORY_SAMPLE_LIMIT,
    L49_PARENT_MEMORY_SAMPLER_ENV,
)

# The fields of ``struct mallinfo2`` (glibc 2.33 and later), each a ``size_t``, in order.
MALLINFO2_FIELDS: Final[tuple[str, ...]] = (
    'arena',
    'ordblks',
    'smblks',
    'hblks',
    'hblkhd',
    'usmblks',
    'fsmblks',
    'uordblks',
    'fordblks',
    'keepcost',
)
# The process RSS line of ``/proc/<pid>/status``: ``VmRSS:  123456 kB``.
PROC_STATUS_VMRSS_KEY: Final = 'VmRSS:'
PROC_STATUS_KIB_UNIT: Final = 'kB'
BYTES_PER_KIB: Final = 1_024
OWN_PROC_STATUS: Final = Path('/proc/self/status')

LINE_KIND_START: Final = 'start'
LINE_KIND_SAMPLE: Final = 'sample'
LINE_KIND_STOPPED: Final = 'stopped'
HEAP_COUNTER_MALLINFO2: Final = 'mallinfo2'
HEAP_COUNTER_UNAVAILABLE: Final = 'unavailable'
# Perennial sets this variable to "1" in every child process (task, handler and preload children)
# before the child imports the app (perennial.core.worker.child_runner.import_app_for_child).
PERENNIAL_CHILD_PROCESS_ENV: Final = 'PERENNIAL_CHILD_PROCESS'
ENV_FLAG_ON: Final = '1'


def samples_parent_memory(environ: Mapping[str, str]) -> bool:
    """True in the worker parent of an L49 worker service: the service sets the sampler variable,
    and no Perennial child marked the process. The harness and the producer set neither. Pure."""
    return environ.get(L49_PARENT_MEMORY_SAMPLER_ENV) == ENV_FLAG_ON and environ.get(PERENNIAL_CHILD_PROCESS_ENV) != ENV_FLAG_ON


class MallInfo2(ctypes.Structure):
    """``struct mallinfo2`` of glibc."""

    _fields_ = [(name, ctypes.c_size_t) for name in MALLINFO2_FIELDS]


@dataclass(frozen=True, slots=True)
class Mallinfo2Counter:
    """``mallinfo2`` of the C library of this process."""

    function: Callable[[], MallInfo2]

    def heap_in_use_bytes(self) -> int:
        """The bytes that ``malloc`` has handed out and not freed: ``uordblks + hblkhd``.

        ``uordblks`` sums the blocks in use in every arena (the main arena and the arena of each
        thread); ``hblkhd`` is the bytes of the blocks that ``malloc`` serves from mappings of
        their own.
        """
        info = self.function()
        return int(info.uordblks) + int(info.hblkhd)


@dataclass(frozen=True, slots=True)
class Mallinfo2Unavailable:
    """The C library of this process has no ``mallinfo2``."""

    cause: str


HeapCounter = Mallinfo2Counter | Mallinfo2Unavailable


def load_mallinfo2() -> HeapCounter:
    """Look ``mallinfo2`` up in the symbols of this process (the C library among them)."""
    try:
        process_symbols = ctypes.CDLL(None)
        function = process_symbols.mallinfo2
    except (OSError, AttributeError) as exc:
        return Mallinfo2Unavailable(cause=f'{type(exc).__name__}: {exc}')
    function.restype = MallInfo2
    function.argtypes = []
    return Mallinfo2Counter(function=cast(Callable[[], MallInfo2], function))


@dataclass(frozen=True, slots=True)
class VmRssRead:
    """The ``VmRSS`` of a process in bytes."""

    rss_bytes: int


@dataclass(frozen=True, slots=True)
class VmRssReadFailed:
    """The status text has no ``VmRSS`` line (a kernel thread, a zombie), or the line has another shape,
    or the status file could not be read."""

    cause: str


VmRssReading = VmRssRead | VmRssReadFailed


def parse_proc_status_vmrss(text: str) -> VmRssReading:
    """Parse the ``VmRSS`` line of a ``/proc/<pid>/status`` text into bytes. Pure."""
    for line in text.splitlines():
        if not line.startswith(PROC_STATUS_VMRSS_KEY):
            continue
        fields = line[len(PROC_STATUS_VMRSS_KEY):].split()
        if len(fields) != 2 or fields[1] != PROC_STATUS_KIB_UNIT or not fields[0].isdigit():
            return VmRssReadFailed(cause=f'VmRSS line not "<n> kB": {line!r}')
        return VmRssRead(rss_bytes=int(fields[0]) * BYTES_PER_KIB)
    return VmRssReadFailed(cause='no VmRSS line in the status text')


def read_own_vmrss() -> VmRssReading:
    """The ``VmRSS`` of this process from ``/proc/self/status``."""
    try:
        text = OWN_PROC_STATUS.read_text(encoding='utf-8')
    except (OSError, UnicodeDecodeError) as exc:
        return VmRssReadFailed(cause=f'{OWN_PROC_STATUS}: {type(exc).__name__}: {exc}')
    return parse_proc_status_vmrss(text)


def start_line(*, pid: int, ts_wall: float, counter: HeapCounter) -> dict[str, object]:
    """The first line that one sampler start writes. Pure."""
    match counter:
        case Mallinfo2Counter():
            return {'kind': LINE_KIND_START, 'pid': pid, 'ts_wall': ts_wall, 'heap_counter': HEAP_COUNTER_MALLINFO2}
        case Mallinfo2Unavailable(cause=cause):
            return {
                'kind': LINE_KIND_START,
                'pid': pid,
                'ts_wall': ts_wall,
                'heap_counter': HEAP_COUNTER_UNAVAILABLE,
                'cause': cause,
            }


def sample_line(*, pid: int, ts_wall: float, vmrss_bytes: int, counter: HeapCounter) -> dict[str, object]:
    """One sample line; the heap reading is taken here, when the counter is ``mallinfo2``."""
    line: dict[str, object] = {'kind': LINE_KIND_SAMPLE, 'pid': pid, 'ts_wall': ts_wall, 'vmrss_bytes': vmrss_bytes}
    match counter:
        case Mallinfo2Counter():
            line['heap_in_use_bytes'] = counter.heap_in_use_bytes()
        case Mallinfo2Unavailable():
            pass
    return line


def stopped_line(*, pid: int, ts_wall: float, cause: str) -> dict[str, object]:
    """The last line of a sampler that stops. Pure."""
    return {'kind': LINE_KIND_STOPPED, 'pid': pid, 'ts_wall': ts_wall, 'cause': cause}


def _write_line(log: TextIO, line: dict[str, object]) -> None:
    log.write(json.dumps(line, sort_keys=True) + '\n')
    log.flush()


def run_parent_memory_sampler(log: TextIO, *, counter: HeapCounter, interval_s: float, sample_limit: int) -> None:
    """Write the start line, then one sample line every ``interval_s``, at most ``sample_limit`` samples.

    Stops with a stop line when the own ``VmRSS`` cannot be read or the limit is reached. An
    ``OSError`` of a write ends the sampler (the caller reports it).
    """
    pid = os.getpid()
    _write_line(log, start_line(pid=pid, ts_wall=time.time(), counter=counter))
    for _ in range(sample_limit):
        ts_wall = time.time()
        match read_own_vmrss():
            case VmRssRead(rss_bytes=rss_bytes):
                _write_line(log, sample_line(pid=pid, ts_wall=ts_wall, vmrss_bytes=rss_bytes, counter=counter))
            case VmRssReadFailed(cause=cause):
                _write_line(log, stopped_line(pid=pid, ts_wall=ts_wall, cause=cause))
                return
        time.sleep(interval_s)
    _write_line(log, stopped_line(pid=pid, ts_wall=time.time(), cause=f'sample limit {sample_limit} reached'))


def _sampler_thread_main(path: Path) -> None:
    """The thread target: open the log and run the sampler; an ``OSError`` stops it with a line on stderr."""
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('a', encoding='utf-8') as log:
            run_parent_memory_sampler(
                log,
                counter=load_mallinfo2(),
                interval_s=L49_PARENT_MEMORY_SAMPLE_INTERVAL_S,
                sample_limit=L49_PARENT_MEMORY_SAMPLE_LIMIT,
            )
    except OSError as exc:
        sys.stderr.write(f'L49 parent memory sampler stopped: {path}: {type(exc).__name__}: {exc}\n')


_START_LOCK: Final = threading.Lock()
_STARTED: Final = threading.Event()


def start_parent_memory_sampler(path: Path) -> None:
    """Start the sampler thread (a daemon) that appends to ``path``, once per process."""
    with _START_LOCK:
        if _STARTED.is_set():
            return
        _STARTED.set()
    threading.Thread(target=_sampler_thread_main, args=(path,), name='l49-parent-memory', daemon=True).start()
