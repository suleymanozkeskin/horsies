"""Observation helpers of fault row L49: span-ended and attempt-ended event reads, per-worker scrape
tracking, lifecycle, the parent memory log of each worker, the record of each held end that was not
stored once, and the cut ends of ``L49-past-span``.

Every function here is pure except ``read_span_ended_events``, ``read_attempt_ended_events`` and
``read_parent_memory_log`` (one file read each), and ``release_waves_when_held`` (it runs what its caller gives).
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Final, cast

from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier2.app.l49_parent_memory import (
    HEAP_COUNTER_MALLINFO2,
    HEAP_COUNTER_UNAVAILABLE,
    LINE_KIND_SAMPLE,
    LINE_KIND_START,
    LINE_KIND_STOPPED,
)
from faults.tier2.harness.verdicts import (
    ChildRssSlope,
    HeapInUseNotCounted,
    L49Bounds,
    L49CutEnd,
    L49CutEndRow,
    L49CutEnds,
    L49CutEndsRead,
    L49CutWindow,
    L49SpanEndedEvent,
    L49SpanEventsNotRead,
    L49SpanStartsNotRead,
    L49Drain,
    L49FinalSample,
    L49FinalSampleMissing,
    L49OutageNotSampled,
    L49OutageSamples,
    L49ParentMemory,
    ParentMemoryAtPoint,
    ParentMemoryNotSampled,
    ParentMemoryPoint,
    ParentMemoryPointNotSampled,
    ParentMemoryPoints,
    ParentMemorySource,
    RssSlope,
    RssSlopeNotComputable,
    WorkerLifecycle,
    l49_cut_end_outcome,
    l49_cut_end_place,
)
from faults.tier2.harness.wire_tap import L49WorkerMetricsSnapshot, compute_ols_slope


class SpanEndLastSend(str, Enum):
    """What the sends of an end left when its span ended (``AttemptRecordEndWriteSpanEnded.last_send``)."""

    ROW_UNCHANGED = 'ROW_UNCHANGED'
    COMMIT_UNKNOWN = 'COMMIT_UNKNOWN'


@dataclass(frozen=True, slots=True)
class SpanEndedEvent:
    """One span-ended event that the worker app wrote for a tracked task."""

    task_id: str
    last_send: SpanEndLastSend
    worker_host: str


@dataclass(frozen=True, slots=True)
class SpanEventsRead:
    """The events of the tracked tasks in the complete lines, in file order; ``partial_tail`` when
    the last line has no newline yet."""

    events: tuple[SpanEndedEvent, ...]
    partial_tail: bool

    @property
    def task_ids(self) -> frozenset[str]:
        return frozenset(event.task_id for event in self.events)


@dataclass(frozen=True, slots=True)
class SpanEventsReadFailed:
    """The event file is missing, unreadable, or holds a line that is not one event object."""

    cause: str


SpanEventsReadResult = SpanEventsRead | SpanEventsReadFailed


def _span_ended_event(fields: dict[str, object], task_id: str) -> SpanEndedEvent | None:
    """The event of a tracked task; ``None`` when ``last_send`` or ``worker_host`` has another shape. Pure."""
    last_send = fields.get('last_send')
    worker_host = fields.get('worker_host')
    if not isinstance(worker_host, str) or last_send not in {member.value for member in SpanEndLastSend}:
        return None
    return SpanEndedEvent(task_id=task_id, last_send=SpanEndLastSend(last_send), worker_host=worker_host)


def parse_span_ended_events(text: str, task_ids: frozenset[str]) -> SpanEventsReadResult:
    """Parse the JSON-lines event file and keep the events of the ids in ``task_ids``. Pure.

    Every complete line must be one JSON object with a string ``task_id``; the line of a tracked
    task must also carry a ``last_send`` of ``SpanEndLastSend`` and a string ``worker_host``. The
    text after the last newline is a line still being written: it is reported, not parsed.
    """
    *complete, tail = text.split('\n')
    matched: list[SpanEndedEvent] = []
    for number, line in enumerate(complete, start=1):
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            return SpanEventsReadFailed(cause=f'line {number}: {exc}')
        fields = cast(dict[str, object], obj) if isinstance(obj, dict) else None
        task_id = fields.get('task_id') if fields is not None else None
        if fields is None or not isinstance(task_id, str):
            return SpanEventsReadFailed(cause=f'line {number}: not an object with a string task_id')
        if task_id not in task_ids:
            continue
        event = _span_ended_event(fields, task_id)
        if event is None:
            return SpanEventsReadFailed(
                cause=f'line {number}: task {task_id} has no last_send of {[m.value for m in SpanEndLastSend]} '
                'or no string worker_host',
            )
        matched.append(event)
    return SpanEventsRead(events=tuple(matched), partial_tail=bool(tail.strip()))


def read_span_ended_events(path: Path, task_ids: frozenset[str]) -> SpanEventsReadResult:
    """Read and parse the event file. A missing file is a failure: the harness creates it at setup."""
    try:
        text = path.read_text(encoding='utf-8')
    except (OSError, UnicodeDecodeError) as exc:
        return SpanEventsReadFailed(cause=f'{path}: {type(exc).__name__}: {exc}')
    return parse_span_ended_events(text, task_ids)


@dataclass(slots=True)
class SpanEventsPoller:
    """Polls the event file; a partial last line is accepted for one poll, not for two in a row."""

    path: Path
    task_ids: frozenset[str]
    _partial_last_poll: bool = False

    def poll(self) -> SpanEventsReadResult:
        result = read_span_ended_events(self.path, self.task_ids)
        match result:
            case SpanEventsRead(partial_tail=partial_tail):
                if partial_tail and self._partial_last_poll:
                    return SpanEventsReadFailed(cause=f'{self.path}: partial last line on two polls in a row')
                self._partial_last_poll = partial_tail
            case SpanEventsReadFailed():
                pass
        return result

    def final(self) -> SpanEventsReadResult:
        """The final read: it must be complete."""
        result = read_span_ended_events(self.path, self.task_ids)
        match result:
            case SpanEventsRead(partial_tail=partial_tail):
                if partial_tail:
                    return SpanEventsReadFailed(cause=f'{self.path}: partial last line at the final read')
                return result
            case SpanEventsReadFailed():
                return result


@dataclass(frozen=True, slots=True)
class AttemptEndedEvent:
    """One ``AttemptEnded`` event that the worker app wrote for a tracked task; ``at_wall`` is
    ``AttemptEnded.at`` in seconds since the Unix epoch."""

    task_id: str
    at_wall: float


@dataclass(frozen=True, slots=True)
class AttemptEndedRead:
    """The events of the tracked tasks in the complete lines, in file order; ``partial_tail`` when
    the last line has no newline yet."""

    events: tuple[AttemptEndedEvent, ...]
    partial_tail: bool


@dataclass(frozen=True, slots=True)
class AttemptEndedReadFailed:
    """The event file is missing, unreadable, or holds a line that is not one event object."""

    cause: str


AttemptEndedReadResult = AttemptEndedRead | AttemptEndedReadFailed


def parse_attempt_ended_events(text: str, task_ids: frozenset[str]) -> AttemptEndedReadResult:
    """Parse the JSON-lines ``AttemptEnded`` file and keep the events of the ids in ``task_ids``. Pure.

    Every complete line must be one JSON object with a string ``task_id``; the line of a tracked
    task must also carry a number ``at_wall``. The text after the last newline is a line still
    being written: it is reported, not parsed.
    """
    *complete, tail = text.split('\n')
    matched: list[AttemptEndedEvent] = []
    for number, line in enumerate(complete, start=1):
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            return AttemptEndedReadFailed(cause=f'line {number}: {exc}')
        fields = cast(dict[str, object], obj) if isinstance(obj, dict) else None
        task_id = fields.get('task_id') if fields is not None else None
        if fields is None or not isinstance(task_id, str):
            return AttemptEndedReadFailed(cause=f'line {number}: not an object with a string task_id')
        if task_id not in task_ids:
            continue
        at_wall = fields.get('at_wall')
        if isinstance(at_wall, bool) or not isinstance(at_wall, (int, float)):
            return AttemptEndedReadFailed(cause=f'line {number}: task {task_id} has no number at_wall')
        matched.append(AttemptEndedEvent(task_id=task_id, at_wall=float(at_wall)))
    return AttemptEndedRead(events=tuple(matched), partial_tail=bool(tail.strip()))


def read_attempt_ended_events(path: Path, task_ids: frozenset[str]) -> AttemptEndedReadResult:
    """Read and parse the ``AttemptEnded`` file. A missing file is a failure: the harness creates it at setup."""
    try:
        text = path.read_text(encoding='utf-8')
    except (OSError, UnicodeDecodeError) as exc:
        return AttemptEndedReadFailed(cause=f'{path}: {type(exc).__name__}: {exc}')
    return parse_attempt_ended_events(text, task_ids)


@dataclass(frozen=True, slots=True)
class CutEndsAllRead:
    """Every cut end has an ``AttemptEnded`` event: its worker read the end."""


@dataclass(frozen=True, slots=True)
class CutEndsNotYetRead:
    """The cut ends with no ``AttemptEnded`` event yet, in the order given."""

    task_ids: tuple[str, ...]


def cut_ends_read_state(read: AttemptEndedRead, task_ids: Sequence[str]) -> CutEndsAllRead | CutEndsNotYetRead:
    """Whether every id in ``task_ids`` has an ``AttemptEnded`` event in the complete lines of ``read``. Pure."""
    seen = {event.task_id for event in read.events}
    not_read = tuple(task_id for task_id in task_ids if task_id not in seen)
    if not_read:
        return CutEndsNotYetRead(task_ids=not_read)
    return CutEndsAllRead()


def worker_lifecycle(
    started: ContainerState,
    ended: ContainerState,
    *,
    oom_killed: bool,
) -> WorkerLifecycle:
    """Classify one worker container from its inspect at start and at the end. Pure."""
    if ended.running and ended.started_at == started.started_at and ended.restart_count == 0:
        return WorkerLifecycle.STAYED_UP
    if oom_killed:
        return WorkerLifecycle.OOM_KILLED
    return WorkerLifecycle.EXITED_OR_RESTARTED


# PID 1 of a worker container is docker-init (``init: true``); the worker parent is never it.
INIT_PID: Final = 1


@dataclass(frozen=True, slots=True)
class WorkerParentPid:
    """The one parent PID that every started task of a worker reported."""

    pid: int


@dataclass(frozen=True, slots=True)
class WorkerParentPidNotProven:
    """The started tasks of a worker reported no parent PID, several, or the init process."""

    reported: tuple[int, ...]


def worker_parent_pid(reported_parent_pids: Sequence[int]) -> WorkerParentPid | WorkerParentPidNotProven:
    """The worker parent PID from the parent PIDs that its started tasks reported. Pure.

    Every child of a worker is a direct child of its parent process, so the reports must agree on
    one PID other than ``INIT_PID``.
    """
    distinct = tuple(sorted(set(reported_parent_pids)))
    if len(distinct) != 1 or distinct[0] <= INIT_PID:
        return WorkerParentPidNotProven(reported=distinct)
    return WorkerParentPid(pid=distinct[0])


@dataclass(slots=True)
class WorkerSampleTracker:
    """Accumulates the scrapes of one worker in a short-outage variant.

    ``record_outage`` takes the scrapes from the fault start to the repoint, ``record_flush`` the
    scrapes from the repoint to the end of the flush window. ``None`` is a failed scrape.
    """

    service: str
    baseline: L49WorkerMetricsSnapshot
    count: int = 0
    failures: int = 0
    peak_held_ends: int = 0
    peak_held_bytes: int = 0
    rss_points: list[tuple[int, int]] = field(default_factory=list[tuple[int, int]])
    drained: bool = False
    last_flush_scrape_ok: bool = False

    def _record_scrape(self, snap: L49WorkerMetricsSnapshot | None) -> None:
        if snap is None:
            self.failures += 1
            return
        self.count += 1
        self.rss_points.append((snap.held_ends, snap.children_rss_bytes))
        self.peak_held_ends = max(self.peak_held_ends, snap.held_ends)
        self.peak_held_bytes = max(self.peak_held_bytes, snap.held_bytes)

    def record_outage(self, snap: L49WorkerMetricsSnapshot | None) -> None:
        self._record_scrape(snap)

    def record_flush(self, snap: L49WorkerMetricsSnapshot | None) -> None:
        self._record_scrape(snap)
        self.last_flush_scrape_ok = snap is not None
        if snap is not None and snap.held_ends == 0 and snap.held_bytes == 0:
            self.drained = True

    def child_rss_slope(self) -> ChildRssSlope:
        slope = compute_ols_slope(
            [float(h) for h, _ in self.rss_points],
            [float(c) for _, c in self.rss_points],
        )
        if slope is None:
            return RssSlopeNotComputable(samples=len(self.rss_points))
        return RssSlope(bytes_per_end=round(slope, 2))

    def drain(self) -> L49Drain:
        if self.drained:
            return L49Drain.DRAINED_WITHIN_SPAN
        if self.last_flush_scrape_ok:
            return L49Drain.HELD_AT_SPAN_END
        return L49Drain.NOT_SAMPLED_AT_SPAN_END

    def outage(self) -> L49OutageSamples | L49OutageNotSampled:
        if self.count == 0:
            return L49OutageNotSampled(scrape_failures=self.failures)
        return L49OutageSamples(
            count=self.count,
            peak_held_ends=self.peak_held_ends,
            peak_held_bytes=self.peak_held_bytes,
            child_rss_slope=self.child_rss_slope(),
            drain=self.drain(),
        )


async def release_waves_when_held(
    waves_of_worker: Mapping[str, tuple[tuple[str, ...], ...]],
    *,
    release: Callable[[str], None],
    sample_held_ends: Callable[[], Awaitable[Mapping[str, int]]],
    until_mono: float,
    poll_s: float,
) -> None:
    """Release the waves of every worker, each wave when every worker holds all ends of the waves before it.

    ``waves_of_worker`` gives the gate names of each worker, with the same number of waves for each. ``sample_held_ends``
    gives the held ends of each worker that answered. After ``until_mono`` the other waves are released without a wait,
    and the fill claim of the verdict reports the ends that were not held.
    """
    released = dict.fromkeys(waves_of_worker, 0)
    await sample_held_ends()
    for wave_of_worker in zip(*waves_of_worker.values(), strict=True):
        for worker, gate_names in zip(waves_of_worker, wave_of_worker, strict=True):
            for gate_name in gate_names:
                release(gate_name)
            released[worker] += len(gate_names)
        while time.monotonic() < until_mono:
            held = await sample_held_ends()
            if all(held.get(worker, 0) >= count for worker, count in released.items()):
                break
            await asyncio.sleep(poll_s)


@dataclass(frozen=True, slots=True)
class MemoryReading:
    """One reading of the worker parent: the wall time of its sample and its bytes."""

    ts_wall: float
    value_bytes: int


@dataclass(frozen=True, slots=True)
class HeapInUseReadings:
    """The glibc bytes in use of each sample: the sampler counted them with ``mallinfo2``."""

    readings: tuple[MemoryReading, ...]


@dataclass(frozen=True, slots=True)
class SamplerRunning:
    """The sampler wrote no stop line in the read."""


@dataclass(frozen=True, slots=True)
class SamplerStopped:
    """The sampler stopped: its own ``VmRSS`` could not be read, or it reached its sample limit."""

    cause: str


@dataclass(frozen=True, slots=True)
class ParentMemoryLog:
    """The readings of one worker parent since the start mark of the sub-case, in wall-time order."""

    pid: int
    vmrss: tuple[MemoryReading, ...]
    heap_in_use: HeapInUseReadings | HeapInUseNotCounted
    sampler: SamplerRunning | SamplerStopped


@dataclass(frozen=True, slots=True)
class ParentMemoryLogReadFailed:
    """The log is missing or unreadable, holds a line of another shape, or holds no sampler start of
    the worker parent since the start mark."""

    cause: str


ParentMemoryLogRead = ParentMemoryLog | ParentMemoryLogReadFailed


@dataclass(frozen=True, slots=True)
class _LogLine:
    kind: str
    ts_wall: float
    fields: dict[str, object]


def _log_line(line: str) -> _LogLine | str:
    """One complete line: an object with a string ``kind``, an integer ``pid`` and a number
    ``ts_wall``; else the cause. ``pid`` is returned in ``fields``. Pure."""
    try:
        obj = json.loads(line)
    except json.JSONDecodeError as exc:
        return f'not JSON: {exc}'
    fields = cast(dict[str, object], obj) if isinstance(obj, dict) else None
    if fields is None:
        return 'not an object'
    kind = fields.get('kind')
    pid = fields.get('pid')
    ts_wall = fields.get('ts_wall')
    if not isinstance(kind, str) or not isinstance(pid, int) or not isinstance(ts_wall, (int, float)):
        return 'no string kind, integer pid and number ts_wall'
    return _LogLine(kind=kind, ts_wall=float(ts_wall), fields=fields)


def _start_counter(fields: dict[str, object]) -> HeapInUseReadings | HeapInUseNotCounted | str:
    """The heap counter of a start line: readings to fill, not counted, or the cause of a bad line. Pure."""
    match fields.get('heap_counter'), fields.get('cause'):
        case (str() as counter, _) if counter == HEAP_COUNTER_MALLINFO2:
            return HeapInUseReadings(readings=())
        case (str() as counter, str() as cause) if counter == HEAP_COUNTER_UNAVAILABLE:
            return HeapInUseNotCounted(cause=cause)
        case _:
            return f'start line without a heap_counter of {[HEAP_COUNTER_MALLINFO2, HEAP_COUNTER_UNAVAILABLE]}'


def parse_parent_memory_log(text: str, *, pid: int, since_wall: float) -> ParentMemoryLogRead:
    """Parse the memory log of one worker container; keep the lines of ``pid`` from ``since_wall`` on. Pure.

    Every complete line must be an object with a string ``kind``, an integer ``pid`` and a number
    ``ts_wall``. The kept lines must start with one start line; a sample line carries an integer
    ``vmrss_bytes``, and an integer ``heap_in_use_bytes`` exactly when the start line names
    ``mallinfo2``. The text after the last newline is a line still being written: it is not read.
    """
    *complete, _tail = text.split('\n')
    counter: HeapInUseReadings | HeapInUseNotCounted | None = None
    vmrss: list[MemoryReading] = []
    heap: list[MemoryReading] = []
    sampler: SamplerRunning | SamplerStopped = SamplerRunning()
    for number, raw in enumerate(complete, start=1):
        if not raw.strip():
            continue
        line = _log_line(raw)
        if isinstance(line, str):
            return ParentMemoryLogReadFailed(cause=f'line {number}: {line}')
        if line.fields['pid'] != pid or line.ts_wall < since_wall:
            continue
        match line.kind, counter:
            case (kind, None) if kind == LINE_KIND_START:
                start = _start_counter(line.fields)
                if isinstance(start, str):
                    return ParentMemoryLogReadFailed(cause=f'line {number}: {start}')
                counter = start
            case (kind, _) if kind == LINE_KIND_START:
                return ParentMemoryLogReadFailed(cause=f'line {number}: a second sampler start of pid {pid}')
            case (_, None):
                return ParentMemoryLogReadFailed(cause=f'line {number}: a {line.kind} line before the start line')
            case (kind, _) if kind == LINE_KIND_STOPPED:
                sampler = SamplerStopped(cause=str(line.fields.get('cause')))
            case (kind, HeapInUseReadings()) if kind == LINE_KIND_SAMPLE:
                rss = line.fields.get('vmrss_bytes')
                in_use = line.fields.get('heap_in_use_bytes')
                if not isinstance(rss, int) or not isinstance(in_use, int):
                    return ParentMemoryLogReadFailed(cause=f'line {number}: sample without integer vmrss_bytes and heap_in_use_bytes')
                vmrss.append(MemoryReading(ts_wall=line.ts_wall, value_bytes=rss))
                heap.append(MemoryReading(ts_wall=line.ts_wall, value_bytes=in_use))
            case (kind, HeapInUseNotCounted()) if kind == LINE_KIND_SAMPLE:
                rss = line.fields.get('vmrss_bytes')
                if not isinstance(rss, int) or 'heap_in_use_bytes' in line.fields:
                    return ParentMemoryLogReadFailed(cause=f'line {number}: sample without integer vmrss_bytes, or with heap bytes the start line did not count')
                vmrss.append(MemoryReading(ts_wall=line.ts_wall, value_bytes=rss))
            case _:
                return ParentMemoryLogReadFailed(cause=f'line {number}: unknown kind {line.kind!r}')
    match counter:
        case None:
            return ParentMemoryLogReadFailed(cause=f'no sampler start of pid {pid} since {since_wall}')
        case HeapInUseReadings():
            heap_in_use: HeapInUseReadings | HeapInUseNotCounted = HeapInUseReadings(
                readings=tuple(sorted(heap, key=_by_wall_time)),
            )
        case HeapInUseNotCounted():
            heap_in_use = counter
    return ParentMemoryLog(
        pid=pid,
        vmrss=tuple(sorted(vmrss, key=_by_wall_time)),
        heap_in_use=heap_in_use,
        sampler=sampler,
    )


def _by_wall_time(reading: MemoryReading) -> float:
    return reading.ts_wall


def read_parent_memory_log(path: Path, *, pid: int, since_wall: float) -> ParentMemoryLogRead:
    """Read and parse the memory log of one worker container."""
    try:
        text = path.read_text(encoding='utf-8')
    except (OSError, UnicodeDecodeError) as exc:
        return ParentMemoryLogReadFailed(cause=f'{path}: {type(exc).__name__}: {exc}')
    return parse_parent_memory_log(text, pid=pid, since_wall=since_wall)


@dataclass(frozen=True, slots=True)
class L49WindowMarks:
    """The wall times (``time.time()``; the containers share the clock of the host) that cut the parent
    memory readings of one short-outage sub-case into its points.

    ``baseline_wall``: every seat busy, no end held. ``repoint_wall``: just before the worker
    proxies are repointed. ``flush_end_wall``: the end of the flush window. ``post_drain_wall``:
    every held end and every remaining task completed.
    """

    baseline_wall: float
    repoint_wall: float
    flush_end_wall: float
    post_drain_wall: float


def _point(reading: MemoryReading, baseline_bytes: int) -> ParentMemoryPoint:
    return ParentMemoryPoint(value_bytes=reading.value_bytes, growth_bytes=reading.value_bytes - baseline_bytes)


def memory_points(readings: Sequence[MemoryReading], marks: L49WindowMarks) -> ParentMemoryPoints | ParentMemoryNotSampled:
    """The baseline and the named points of one series of readings in wall-time order. Pure.

    Baseline: the last reading at or before ``baseline_wall``. Holding: the last reading after the
    baseline mark and before ``repoint_wall``. Flush peak: the largest reading from ``repoint_wall``
    to ``flush_end_wall``. Post drain: the first reading at or after ``post_drain_wall``.
    """
    before_baseline = [r for r in readings if r.ts_wall <= marks.baseline_wall]
    if not before_baseline:
        return ParentMemoryNotSampled(cause='no reading of the worker parent before the baseline mark')
    baseline_bytes = before_baseline[-1].value_bytes
    holding = [r for r in readings if marks.baseline_wall < r.ts_wall < marks.repoint_wall]
    flush = [r for r in readings if marks.repoint_wall <= r.ts_wall <= marks.flush_end_wall]
    after_drain = [r for r in readings if r.ts_wall >= marks.post_drain_wall]
    holding_point: ParentMemoryAtPoint = (
        _point(holding[-1], baseline_bytes) if holding else ParentMemoryPointNotSampled()
    )
    flush_point: ParentMemoryAtPoint = (
        _point(max(flush, key=_by_value), baseline_bytes) if flush else ParentMemoryPointNotSampled()
    )
    post_drain_point: ParentMemoryAtPoint = (
        _point(after_drain[0], baseline_bytes) if after_drain else ParentMemoryPointNotSampled()
    )
    return ParentMemoryPoints(
        baseline_bytes=baseline_bytes,
        holding=holding_point,
        flush_peak=flush_point,
        post_drain=post_drain_point,
    )


def _by_value(reading: MemoryReading) -> int:
    return reading.value_bytes


def claimed_parent_memory(
    log: ParentMemoryLogRead,
    source: ParentMemorySource,
    marks: L49WindowMarks,
) -> L49ParentMemory:
    """The parent memory that the claims of the profile read: ``VmRSS`` or the glibc bytes in use. Pure."""
    match log:
        case ParentMemoryLogReadFailed(cause=cause):
            return ParentMemoryNotSampled(cause=cause)
        case ParentMemoryLog(vmrss=vmrss, heap_in_use=heap_in_use):
            match source:
                case ParentMemorySource.PROC_STATUS_VMRSS:
                    return memory_points(vmrss, marks)
                case ParentMemorySource.GLIBC_HEAP_IN_USE:
                    match heap_in_use:
                        case HeapInUseReadings(readings=readings):
                            return memory_points(readings, marks)
                        case HeapInUseNotCounted():
                            return heap_in_use


def _points_diag(points: ParentMemoryPoints | ParentMemoryNotSampled | HeapInUseNotCounted) -> dict[str, object]:
    match points:
        case ParentMemoryPoints(baseline_bytes=baseline_bytes):
            return {
                'baseline_bytes': baseline_bytes,
                **{
                    name: (point.growth_bytes if isinstance(point, ParentMemoryPoint) else 'not_sampled')
                    for name, point in (
                        ('holding_growth', points.holding),
                        ('flush_peak_growth', points.flush_peak),
                        ('post_drain_growth', points.post_drain),
                    )
                },
            }
        case ParentMemoryNotSampled(cause=cause):
            return {'not_sampled': cause}
        case HeapInUseNotCounted(cause=cause):
            return {'not_counted': cause}


def parent_memory_diag(log: ParentMemoryLogRead, marks: L49WindowMarks) -> dict[str, object]:
    """The ``report.json`` entry of one worker's parent memory: both series at every point. Pure."""
    match log:
        case ParentMemoryLogReadFailed(cause=cause):
            return {'read': 'failed', 'cause': cause}
        case ParentMemoryLog(pid=pid, vmrss=vmrss, heap_in_use=heap_in_use, sampler=sampler):
            match heap_in_use:
                case HeapInUseReadings(readings=readings):
                    heap_diag = _points_diag(memory_points(readings, marks))
                case HeapInUseNotCounted():
                    heap_diag = _points_diag(heap_in_use)
            match sampler:
                case SamplerRunning():
                    sampler_diag = 'running'
                case SamplerStopped(cause=stop_cause):
                    sampler_diag = f'stopped: {stop_cause}'
            return {
                'read': 'ok',
                'pid': pid,
                'samples': len(vmrss),
                'sampler': sampler_diag,
                'vmrss': _points_diag(memory_points(vmrss, marks)),
                'glibc_heap_in_use': heap_diag,
            }


def final_sample(
    baseline: L49WorkerMetricsSnapshot,
    snap: L49WorkerMetricsSnapshot | None,
    *,
    scrape_failures: int,
) -> L49FinalSample | L49FinalSampleMissing:
    """The final scrape of one worker as deltas from its baseline. Pure."""
    if snap is None:
        return L49FinalSampleMissing(scrape_failures=scrape_failures)
    return L49FinalSample(
        held_ends=snap.held_ends,
        held_bytes=snap.held_bytes,
        unheld_ends_delta=snap.unheld_ends_total - baseline.unheld_ends_total,
        span_ended_delta=snap.span_ended_total - baseline.span_ended_total,
        queue_full_delta=snap.queue_full_total - baseline.queue_full_total,
    )


@dataclass(frozen=True, slots=True)
class RecordedBy:
    """``recorded_by.kind`` of the phase record of the last attempt (``worker``, ``recovery``, ``cancel``)."""

    kind: str


@dataclass(frozen=True, slots=True)
class RecordedByNotCaptured:
    """The last attempt has no captured phase record, or the task has no attempt."""


AttemptRecorder = RecordedBy | RecordedByNotCaptured


def attempt_recorder(kind: str | None) -> AttemptRecorder:
    """The recorder of an attempt from ``attempt_recorded_by_kind`` (``None``: not captured). Pure."""
    if kind is None:
        return RecordedByNotCaptured()
    return RecordedBy(kind=kind)


@dataclass(frozen=True, slots=True)
class HeldEndRead:
    """The final read of one held end of a short-outage variant or of ``L49-past-span``.

    ``status`` and ``error_code`` are the task row as read. ``stored_once``: the row is
    ``COMPLETED`` with one attempt and the exact result.
    """

    task_id: str
    service: str
    status: str
    error_code: str | None
    attempts: int
    recorded_by: AttemptRecorder
    stored_once: bool


@dataclass(frozen=True, slots=True)
class NoSpanEndedEvent:
    """The worker app wrote no span-ended event for the end."""


@dataclass(frozen=True, slots=True)
class LostHeldEnd:
    """A held end that was not stored once, or that its worker gave up at its span end."""

    read: HeldEndRead
    span_end: SpanEndedEvent | NoSpanEndedEvent


def lost_held_ends(reads: Sequence[HeldEndRead], events: Sequence[SpanEndedEvent]) -> tuple[LostHeldEnd, ...]:
    """The lost held ends in the order of ``reads``, each with the last span-ended event of its task. Pure."""
    last_event: Mapping[str, SpanEndedEvent] = {event.task_id: event for event in events}
    return tuple(
        LostHeldEnd(read=read, span_end=last_event.get(read.task_id, NoSpanEndedEvent()))
        for read in reads
        if not read.stored_once or read.task_id in last_event
    )


# The ``last_send`` value of the report entry of an end with no span-ended event.
NO_SPAN_ENDED_EVENT: Final = 'no_span_ended_event'
# The ``recorded_by`` value of the report entry of an attempt with no captured phase record.
RECORDED_BY_NOT_CAPTURED: Final = 'not_captured'


def lost_held_end_entry(lost: LostHeldEnd) -> dict[str, object]:
    """The ``report.json`` entry of one lost held end. Pure."""
    match lost.read.recorded_by:
        case RecordedBy(kind=kind):
            recorded_by = kind
        case RecordedByNotCaptured():
            recorded_by = RECORDED_BY_NOT_CAPTURED
    match lost.span_end:
        case SpanEndedEvent(last_send=last_send, worker_host=worker_host):
            last_send_entry = last_send.value
            event_host: str | None = worker_host
        case NoSpanEndedEvent():
            last_send_entry = NO_SPAN_ENDED_EVENT
            event_host = None
    return {
        'task_id': lost.read.task_id,
        'service': lost.read.service,
        'final_status': lost.read.status,
        'error_code': lost.read.error_code,
        'attempts': lost.read.attempts,
        'recorded_by': recorded_by,
        'stored_once': lost.read.stored_once,
        'last_send': last_send_entry,
        'span_ended_event_host': event_host,
    }


# ``recorded_by.kind`` of the phase record of an attempt that the worker or recovery recorded.
RECORDED_BY_WORKER: Final = 'worker'
RECORDED_BY_RECOVERY: Final = 'recovery'
# The final task row of a cut end that recovery recorded as lost with its worker.
RECOVERED_STATUS: Final = 'FAILED'
RECOVERED_ERROR_CODE: Final = 'ATTEMPT_LOST_WITH_WORKER'


def cut_end_row(read: HeldEndRead) -> L49CutEndRow:
    """Classify the final row of one cut end. Pure."""
    match read.recorded_by:
        case RecordedBy(kind=kind) if kind == RECORDED_BY_WORKER and read.stored_once:
            return L49CutEndRow.STORED_ONCE_BY_WORKER
        case RecordedBy(kind=kind) if (
            kind == RECORDED_BY_RECOVERY
            and read.status == RECOVERED_STATUS
            and read.error_code == RECOVERED_ERROR_CODE
            and read.attempts == 1
        ):
            return L49CutEndRow.RECOVERED_WORKER_CRASHED
        case RecordedBy() | RecordedByNotCaptured():
            return L49CutEndRow.OTHER


def _span_event(task_id: str, last_events: Mapping[str, SpanEndedEvent]) -> L49SpanEndedEvent:
    if task_id not in last_events:
        return L49SpanEndedEvent.NOT_EMITTED
    match last_events[task_id].last_send:
        case SpanEndLastSend.ROW_UNCHANGED:
            return L49SpanEndedEvent.ROW_UNCHANGED
        case SpanEndLastSend.COMMIT_UNKNOWN:
            return L49SpanEndedEvent.COMMIT_UNKNOWN


def cut_ends(
    reads: Sequence[HeldEndRead],
    span_events: SpanEventsReadResult,
    attempt_ended: AttemptEndedReadResult,
) -> L49CutEndsRead:
    """The cut ends of ``L49-past-span`` in the order of ``reads``, from the final reads. Pure.

    Both event files must be read completely. The span start of a cut end is its earliest
    ``AttemptEnded`` event: a later attempt of the task ends after it. A cut end with no
    ``AttemptEnded`` event is a read failure, never a guess. The span-ended event of a cut end is
    the last one of its task.
    """
    match span_events:
        case SpanEventsReadFailed(cause=cause):
            return L49SpanEventsNotRead(cause=cause)
        case SpanEventsRead(partial_tail=True):
            return L49SpanEventsNotRead(cause='span-ended events: partial last line at the final read')
        case SpanEventsRead(events=events):
            last_events: dict[str, SpanEndedEvent] = {event.task_id: event for event in events}
    match attempt_ended:
        case AttemptEndedReadFailed(cause=cause):
            return L49SpanStartsNotRead(cause=cause)
        case AttemptEndedRead(partial_tail=True):
            return L49SpanStartsNotRead(cause='AttemptEnded events: partial last line at the final read')
        case AttemptEndedRead(events=ended):
            span_starts: dict[str, float] = {}
            for event in ended:
                span_starts[event.task_id] = min(event.at_wall, span_starts.get(event.task_id, event.at_wall))
    missing = [read.task_id for read in reads if read.task_id not in span_starts]
    if missing:
        return L49SpanStartsNotRead(cause=f'no AttemptEnded event of {len(missing)} cut ends: {missing}')
    return L49CutEnds(
        ends=tuple(
            L49CutEnd(
                task_id=read.task_id,
                service=read.service,
                span_start_wall=span_starts[read.task_id],
                span_event=_span_event(read.task_id, last_events),
                row=cut_end_row(read),
            )
            for read in reads
        ),
    )


def cut_end_entries(
    ends: Sequence[L49CutEnd],
    reads: Sequence[HeldEndRead],
    window: L49CutWindow,
    bounds: L49Bounds,
) -> list[dict[str, object]]:
    """The ``report.json`` entries of the cut ends: the facts, the place and the outcome of each. Pure.

    ``ends`` come from ``cut_ends`` over ``reads``: one end per read, in the same order.
    """
    entries: list[dict[str, object]] = []
    for end, read in zip(ends, reads, strict=True):
        assert end.task_id == read.task_id, f'cut end {end.task_id} paired with read {read.task_id}'
        match read.recorded_by:
            case RecordedBy(kind=kind):
                recorded_by = kind
            case RecordedByNotCaptured():
                recorded_by = RECORDED_BY_NOT_CAPTURED
        entries.append(
            {
                'task_id': end.task_id,
                'service': end.service,
                'span_start_wall': end.span_start_wall,
                'span_end_wall': end.span_start_wall + bounds.held_span_s,
                'place': l49_cut_end_place(end, window, bounds).value,
                'span_event': end.span_event.value,
                'row': end.row.value,
                'outcome': l49_cut_end_outcome(end).value,
                'final_status': read.status,
                'error_code': read.error_code,
                'attempts': read.attempts,
                'recorded_by': recorded_by,
            },
        )
    return entries
