"""Observation helpers of fault row L49: span-ended event reads, per-worker scrape tracking, lifecycle,
and the record of each held end that was not stored once.

Every function here is pure except ``read_span_ended_events`` (one file read).
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Final, cast

from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier2.harness.verdicts import (
    ChildRssSlope,
    L49Drain,
    L49FinalSample,
    L49FinalSampleMissing,
    L49OutageNotSampled,
    L49OutageSamples,
    ParentRssAtPoint,
    ParentRssPoint,
    ParentRssPointNotSampled,
    RssSlope,
    RssSlopeNotComputable,
    WorkerLifecycle,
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


# A process RSS line of ``/proc/<pid>/status``: ``VmRSS:  123456 kB``.
PROC_STATUS_VMRSS_KEY: Final = 'VmRSS:'
PROC_STATUS_KIB_UNIT: Final = 'kB'
BYTES_PER_KIB: Final = 1_024
# PID 1 of a worker container is docker-init (``init: true``); the worker parent is never it.
INIT_PID: Final = 1


@dataclass(frozen=True, slots=True)
class ParentRssRead:
    """One reading of the parent process RSS of a worker."""

    rss_bytes: int


@dataclass(frozen=True, slots=True)
class ParentRssReadFailed:
    """The reading failed: the scrape (gauge source), or the exec or the parse (``VmRSS`` source)."""

    cause: str


ParentRssReading = ParentRssRead | ParentRssReadFailed


def parent_rss_from_gauge(snap: L49WorkerMetricsSnapshot | None) -> ParentRssReading:
    """The parent RSS gauge of one scrape; a failed scrape is a failed reading. Pure."""
    if snap is None:
        return ParentRssReadFailed(cause='metrics scrape failed')
    return ParentRssRead(rss_bytes=snap.parent_rss_bytes)


def parse_proc_status_vmrss(text: str) -> ParentRssReading:
    """Parse the ``VmRSS`` line of a ``/proc/<pid>/status`` text into bytes. Pure.

    A text without the line (a kernel thread, a zombie), or a line in another shape, is a failed
    reading.
    """
    for line in text.splitlines():
        if not line.startswith(PROC_STATUS_VMRSS_KEY):
            continue
        fields = line[len(PROC_STATUS_VMRSS_KEY):].split()
        if len(fields) != 2 or fields[1] != PROC_STATUS_KIB_UNIT or not fields[0].isdigit():
            return ParentRssReadFailed(cause=f'VmRSS line not "<n> kB": {line!r}')
        return ParentRssRead(rss_bytes=int(fields[0]) * BYTES_PER_KIB)
    return ParentRssReadFailed(cause='no VmRSS line in /proc/<pid>/status')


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
    """Accumulates the scrapes and the parent RSS readings of one worker in a short-outage variant.

    ``record_outage`` takes the samples from the fault start to the repoint, ``record_flush`` the
    samples from the repoint to the end of the flush window. ``None`` is a failed scrape.
    ``parent_rss_baseline_bytes`` comes from the same source as the readings.
    """

    service: str
    baseline: L49WorkerMetricsSnapshot
    parent_rss_baseline_bytes: int
    count: int = 0
    failures: int = 0
    peak_held_ends: int = 0
    peak_held_bytes: int = 0
    rss_points: list[tuple[int, int]] = field(default_factory=list[tuple[int, int]])
    outage_parent_rss: list[int] = field(default_factory=list[int])
    flush_parent_rss: list[int] = field(default_factory=list[int])
    outage_parent_rss_failures: int = 0
    flush_parent_rss_failures: int = 0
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

    def record_outage(self, snap: L49WorkerMetricsSnapshot | None, parent_rss: ParentRssReading) -> None:
        self._record_scrape(snap)
        match parent_rss:
            case ParentRssRead(rss_bytes=rss_bytes):
                self.outage_parent_rss.append(rss_bytes)
            case ParentRssReadFailed():
                self.outage_parent_rss_failures += 1

    def record_flush(self, snap: L49WorkerMetricsSnapshot | None, parent_rss: ParentRssReading) -> None:
        self._record_scrape(snap)
        match parent_rss:
            case ParentRssRead(rss_bytes=rss_bytes):
                self.flush_parent_rss.append(rss_bytes)
            case ParentRssReadFailed():
                self.flush_parent_rss_failures += 1
        self.last_flush_scrape_ok = snap is not None
        if snap is not None and snap.held_ends == 0 and snap.held_bytes == 0:
            self.drained = True

    def _parent_rss_point(self, rss_bytes: int) -> ParentRssPoint:
        return ParentRssPoint(rss_bytes=rss_bytes, growth_bytes=rss_bytes - self.parent_rss_baseline_bytes)

    def parent_rss_holding(self) -> ParentRssAtPoint:
        """The last parent RSS reading before the repoint."""
        if not self.outage_parent_rss:
            return ParentRssPointNotSampled(read_failures=self.outage_parent_rss_failures)
        return self._parent_rss_point(self.outage_parent_rss[-1])

    def parent_rss_flush_peak(self) -> ParentRssAtPoint:
        """The peak parent RSS reading from the repoint to the end of the flush window."""
        if not self.flush_parent_rss:
            return ParentRssPointNotSampled(read_failures=self.flush_parent_rss_failures)
        return self._parent_rss_point(max(self.flush_parent_rss))

    def parent_rss_growth(self) -> int:
        """The peak of every parent RSS reading over the baseline; 0 when no reading is above it."""
        peak = max([self.parent_rss_baseline_bytes, *self.outage_parent_rss, *self.flush_parent_rss])
        return peak - self.parent_rss_baseline_bytes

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
            parent_rss_growth_bytes=self.parent_rss_growth(),
            parent_rss_holding=self.parent_rss_holding(),
            parent_rss_flush_peak=self.parent_rss_flush_peak(),
            child_rss_slope=self.child_rss_slope(),
            drain=self.drain(),
        )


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
    """The final read of one held end of a short-outage variant.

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
