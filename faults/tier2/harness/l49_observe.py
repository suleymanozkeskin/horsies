"""Observation helpers of fault row L49: span-ended event reads, per-worker scrape tracking, lifecycle.

Every function here is pure except ``read_span_ended_events`` (one file read).
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import cast

from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier2.harness.verdicts import (
    ChildRssSlope,
    L49Drain,
    L49FinalSample,
    L49FinalSampleMissing,
    L49OutageNotSampled,
    L49OutageSamples,
    RssSlope,
    RssSlopeNotComputable,
    WorkerLifecycle,
)
from faults.tier2.harness.wire_tap import L49WorkerMetricsSnapshot, compute_ols_slope


@dataclass(frozen=True, slots=True)
class SpanEventsRead:
    """The task ids of the complete event lines; ``partial_tail`` when the last line has no newline yet."""

    task_ids: frozenset[str]
    partial_tail: bool


@dataclass(frozen=True, slots=True)
class SpanEventsReadFailed:
    """The event file is missing, unreadable, or holds a line that is not one event object."""

    cause: str


SpanEventsReadResult = SpanEventsRead | SpanEventsReadFailed


def parse_span_ended_events(text: str, task_ids: frozenset[str]) -> SpanEventsReadResult:
    """Parse the JSON-lines event file and keep the ids in ``task_ids``. Pure.

    Every complete line must be one JSON object with a string ``task_id``. The text after the
    last newline is a line still being written: it is reported, not parsed.
    """
    *complete, tail = text.split('\n')
    matched: set[str] = set()
    for number, line in enumerate(complete, start=1):
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            return SpanEventsReadFailed(cause=f'line {number}: {exc}')
        task_id = cast(dict[str, object], obj).get('task_id') if isinstance(obj, dict) else None
        if not isinstance(task_id, str):
            return SpanEventsReadFailed(cause=f'line {number}: not an object with a string task_id')
        if task_id in task_ids:
            matched.add(task_id)
    return SpanEventsRead(task_ids=frozenset(matched), partial_tail=bool(tail.strip()))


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
    peak_parent_rss: int = 0
    rss_points: list[tuple[int, int]] = field(default_factory=list[tuple[int, int]])
    drained: bool = False
    last_flush_scrape_ok: bool = False

    def __post_init__(self) -> None:
        self.peak_parent_rss = self.baseline.parent_rss_bytes

    def record_outage(self, snap: L49WorkerMetricsSnapshot | None) -> None:
        if snap is None:
            self.failures += 1
            return
        self.count += 1
        self.rss_points.append((snap.held_ends, snap.children_rss_bytes))
        self.peak_held_ends = max(self.peak_held_ends, snap.held_ends)
        self.peak_held_bytes = max(self.peak_held_bytes, snap.held_bytes)
        self.peak_parent_rss = max(self.peak_parent_rss, snap.parent_rss_bytes)

    def record_flush(self, snap: L49WorkerMetricsSnapshot | None) -> None:
        self.record_outage(snap)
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
            parent_rss_growth_bytes=max(0, self.peak_parent_rss - self.baseline.parent_rss_bytes),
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
