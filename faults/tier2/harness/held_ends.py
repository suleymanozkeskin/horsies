"""Held ends of the Tier 2 worker processes: ``perennial_finalize_held_ends`` read on the
``worker`` and the ``reaper`` container and summed.

Both containers run ``perennial worker`` on the ``default`` queue (``faults/tier2/compose.yaml``),
so either can claim a held run and hold its end. One sample holds a read of each container. A
sample is a failed read, never a partial or a doubled sum, when:
- either ``/metrics`` read fails: no answer, a non-200 answer, or an answer that does not give
  the held ends of one worker process (``parse_endpoint_held_ends``);
- both answers name one worker id: the two URLs reach one process.
"""

from __future__ import annotations

import asyncio
import http.client
import math
import re
import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final, Literal, TypedDict, assert_never

from faults.tier1.harness.metrics import WorkerMetricsClient

HELD_ENDS_GAUGE: Final = 'perennial_end_path_held_ends'
LEGACY_HELD_ENDS_GAUGE: Final = 'perennial_finalize_held_ends'
WORKER_INFO_GAUGE: Final = 'perennial_worker_info'
# The longest line text that a refusal cause quotes.
REFUSED_LINE_QUOTE_CHARS: Final = 120

# RuntimeError: WorkerMetricsClient.get_metrics_text raises it for a non-200 HTTP answer.
HELD_ENDS_SCRAPE_ERRORS: Final[tuple[type[BaseException], ...]] = (
    OSError,
    http.client.HTTPException,
    TimeoutError,
    ValueError,
    RuntimeError,
)

_HELD_ENDS_DECLARATION: Final = f'# TYPE {HELD_ENDS_GAUGE} gauge'
_LEGACY_HELD_ENDS_DECLARATION: Final = f'# TYPE {LEGACY_HELD_ENDS_GAUGE} gauge'
_UNLABELED_HELD_ENDS_RE: Final = re.compile(
    rf'^(?:{HELD_ENDS_GAUGE}|{LEGACY_HELD_ENDS_GAUGE})\s+(\S+)(?:\s+-?\d+)?$',
)
_LABELED_SAMPLE_RE: Final = re.compile(r'^[a-zA-Z_:][a-zA-Z0-9_:]*\{(.*)\}\s+\S+(?:\s+-?\d+)?$')
_LABEL_PAIR_RE: Final = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')

HeldEndsEndpoint = Literal['worker', 'reaper']


@dataclass(frozen=True, slots=True)
class EndpointHeldEnds:
    """The held ends of one worker process and the worker id that its ``/metrics`` answer names."""

    worker_id: str
    held_ends: int


@dataclass(frozen=True, slots=True)
class ExpositionRefused:
    """A ``/metrics`` answer that gives no held-ends read of one worker process, and why."""

    cause: str


def _sample_lines(lines: Sequence[str], metric: str) -> list[str]:
    """The sample lines of ``metric``: its name, then a label set or a blank. Pure."""
    return [
        line
        for line in lines
        if line.startswith(metric) and line[len(metric) : len(metric) + 1] in ('{', ' ', '\t')
    ]


def _worker_id_of_line(line: str) -> str | ExpositionRefused:
    """The ``worker_id`` or ``profile`` label of one ``perennial_worker_info`` sample line. Pure."""
    labeled = _LABELED_SAMPLE_RE.match(line)
    if labeled is None:
        return ExpositionRefused(
            cause=f'unreadable {WORKER_INFO_GAUGE} line {line[:REFUSED_LINE_QUOTE_CHARS]!r}',
        )
    labels = dict(_LABEL_PAIR_RE.findall(labeled.group(1)))
    worker_id = labels.get('worker_id', '') or labels.get('profile', '')
    if not worker_id:
        return ExpositionRefused(cause=f'{WORKER_INFO_GAUGE} has no worker_id or profile label')
    return worker_id


def _single_worker_id(lines: Sequence[str]) -> str | ExpositionRefused:
    """The one worker id that the answer names in ``perennial_worker_info``. Pure."""
    worker_ids: list[str] = []
    for line in _sample_lines(lines, WORKER_INFO_GAUGE):
        worker_id = _worker_id_of_line(line)
        if isinstance(worker_id, ExpositionRefused):
            return worker_id
        worker_ids.append(worker_id)
    match worker_ids:
        case [worker_id]:
            return worker_id
        case []:
            return ExpositionRefused(cause=f'no {WORKER_INFO_GAUGE} series: not a Perennial worker answer')
        case _:
            return ExpositionRefused(cause=f'{len(worker_ids)} {WORKER_INFO_GAUGE} series')


def _held_ends_of_line(line: str) -> int | ExpositionRefused:
    """The value of the one ``perennial_finalize_held_ends`` sample line. Pure."""
    unlabeled = _UNLABELED_HELD_ENDS_RE.match(line)
    if unlabeled is None:
        return ExpositionRefused(
            cause=f'unreadable {HELD_ENDS_GAUGE} line {line[:REFUSED_LINE_QUOTE_CHARS]!r}',
        )
    raw = unlabeled.group(1)
    try:
        value = float(raw)
    except ValueError:
        return ExpositionRefused(cause=f'{HELD_ENDS_GAUGE} value {raw!r} is not a number')
    if not math.isfinite(value) or value < 0 or not value.is_integer():
        return ExpositionRefused(cause=f'{HELD_ENDS_GAUGE} value {raw!r} is not a count')
    return int(value)


def parse_endpoint_held_ends(text: str) -> EndpointHeldEnds | ExpositionRefused:
    """The held ends and the worker id of one worker ``/metrics`` answer. Pure.

    Refuses an answer that does not name exactly one worker id in ``perennial_worker_info``, does
    not declare the ``perennial_finalize_held_ends`` gauge, or has more than one held-ends sample,
    a labeled one, or one whose value is not a finite non-negative whole number.

    A declared gauge with no sample reads 0: the endpoint serves before the worker builds its
    held-ends ledger, the ledger sets the gauge when it is built, and a worker holds no end
    before its ledger exists.
    """
    lines = [line.strip() for line in text.splitlines()]
    worker_id = _single_worker_id(lines)
    if isinstance(worker_id, ExpositionRefused):
        return worker_id
    if _HELD_ENDS_DECLARATION in lines:
        gauge = HELD_ENDS_GAUGE
    elif _LEGACY_HELD_ENDS_DECLARATION in lines:
        gauge = LEGACY_HELD_ENDS_GAUGE
    else:
        return ExpositionRefused(cause=f'{HELD_ENDS_GAUGE} is not declared')
    held_lines = _sample_lines(lines, gauge)
    match held_lines:
        case []:
            held: int | ExpositionRefused = 0
        case [line]:
            held = _held_ends_of_line(line)
        case _:
            held = ExpositionRefused(cause=f'{len(held_lines)} {HELD_ENDS_GAUGE} samples')
    if isinstance(held, ExpositionRefused):
        return held
    return EndpointHeldEnds(worker_id=worker_id, held_ends=held)


@dataclass(frozen=True, slots=True)
class HeldEndsSample:
    """One read of ``perennial_finalize_held_ends`` on ``worker`` and on ``reaper``.

    ``started_s`` is seconds after the row's fault start on the runner monotonic clock, taken
    before the first read. The two reads come from two different worker processes.
    """

    started_s: float
    worker_held_ends: int
    reaper_held_ends: int

    @property
    def total(self) -> int:
        """The held ends summed across both containers. Pure."""
        return self.worker_held_ends + self.reaper_held_ends


@dataclass(frozen=True, slots=True)
class HeldEndsScrapeFailed:
    """A held-ends read of ``endpoint`` that gave no sample, and why."""

    endpoint: HeldEndsEndpoint
    cause: str


def describe_scrape_failure(failure: HeldEndsScrapeFailed) -> str:
    """One-line record text of a failed read. Pure."""
    return f'{failure.endpoint}: {failure.cause}'


def _read_held_ends(
    client: WorkerMetricsClient,
    *,
    endpoint: HeldEndsEndpoint,
) -> EndpointHeldEnds | HeldEndsScrapeFailed:
    """The held ends of the worker process behind ``client``, or why the read failed. I/O."""
    try:
        text = client.get_metrics_text()
    except HELD_ENDS_SCRAPE_ERRORS as exc:
        return HeldEndsScrapeFailed(endpoint=endpoint, cause=f'{type(exc).__name__}: {exc}')
    match parse_endpoint_held_ends(text):
        case EndpointHeldEnds() as read:
            return read
        case ExpositionRefused(cause=cause):
            return HeldEndsScrapeFailed(endpoint=endpoint, cause=f'ExpositionRefused: {cause}')
        case _ as unreachable:
            assert_never(unreachable)


def scrape_held_ends_sample(
    worker_client: WorkerMetricsClient,
    reaper_client: WorkerMetricsClient,
    *,
    started_s: float,
) -> HeldEndsSample | HeldEndsScrapeFailed:
    """Read the held ends of the ``worker`` and the ``reaper`` container. I/O.

    Both containers run ``perennial worker`` on the held runs' queue, so either may claim a run
    and hold its end. Returns ``HeldEndsScrapeFailed``, never a partial sum, when either read
    fails, and never a doubled sum when both answers name one worker id. Does not retry.
    """
    worker = _read_held_ends(worker_client, endpoint='worker')
    if isinstance(worker, HeldEndsScrapeFailed):
        return worker
    reaper = _read_held_ends(reaper_client, endpoint='reaper')
    if isinstance(reaper, HeldEndsScrapeFailed):
        return reaper
    if reaper.worker_id == worker.worker_id:
        return HeldEndsScrapeFailed(
            endpoint='reaper',
            cause=f'SameWorker: the worker and the reaper endpoint both answer as worker {worker.worker_id}',
        )
    return HeldEndsSample(
        started_s=started_s,
        worker_held_ends=worker.held_ends,
        reaper_held_ends=reaper.held_ends,
    )


@dataclass(frozen=True, slots=True)
class HeldEndsWaitResult:
    """The samples and the failed reads of one outage wait, each in time order."""

    samples: tuple[HeldEndsSample, ...]
    failures: tuple[HeldEndsScrapeFailed, ...]


@dataclass(frozen=True, slots=True)
class HeldEndsWaitNotRun:
    """The row ended before its outage wait read the held ends."""


async def wait_held_ends_count(
    worker_client: WorkerMetricsClient,
    reaper_client: WorkerMetricsClient,
    *,
    outage_start_mono: float,
    expected: int,
    timeout_s: float,
    poll_s: float,
) -> HeldEndsWaitResult:
    """Poll both ``/metrics`` endpoints until one sample's summed held ends reach ``expected``
    or ``timeout_s`` elapses. I/O.

    Reads at least once. A failed read is kept as a failure, never as a partial sum. The
    samples and failures are bounded by ``timeout_s / poll_s + 1`` reads.
    """
    deadline = time.monotonic() + timeout_s
    samples: list[HeldEndsSample] = []
    failures: list[HeldEndsScrapeFailed] = []
    while True:
        sample = await asyncio.to_thread(
            scrape_held_ends_sample,
            worker_client,
            reaper_client,
            started_s=round(time.monotonic() - outage_start_mono, 3),
        )
        match sample:
            case HeldEndsSample():
                samples.append(sample)
                if sample.total >= expected:
                    return HeldEndsWaitResult(samples=tuple(samples), failures=tuple(failures))
            case HeldEndsScrapeFailed():
                failures.append(sample)
            case _ as unreachable:
                assert_never(unreachable)
        if time.monotonic() >= deadline:
            return HeldEndsWaitResult(samples=tuple(samples), failures=tuple(failures))
        await asyncio.sleep(poll_s)


def describe_held_end_sample(sample: HeldEndsSample) -> str:
    """One-line proof text of a ``(worker, reaper)`` held-ends sample. Pure."""
    return (
        f'{sample.total}(worker={sample.worker_held_ends},reaper={sample.reaper_held_ends})'
        f'@{sample.started_s:g}s'
    )


def held_end_changes(samples: Sequence[HeldEndsSample]) -> list[tuple[float, int, int]]:
    """``(started_s, worker, reaper)`` of the first sample and of each sample whose pair of
    values differs from the previous sample. Pure."""
    changes: list[tuple[float, int, int]] = []
    previous: tuple[int, int] | None = None
    for sample in samples:
        pair = (sample.worker_held_ends, sample.reaper_held_ends)
        if pair != previous:
            changes.append((sample.started_s, *pair))
            previous = pair
    return changes


class HeldEndsWaitRecord(TypedDict):
    """The report fields of one outage wait."""

    held_end_samples: int
    held_end_changes: list[tuple[float, int, int]]
    held_end_scrape_failures: int
    last_held_end_scrape_failure: str | None


def held_ends_wait_record(wait: HeldEndsWaitResult | HeldEndsWaitNotRun) -> HeldEndsWaitRecord:
    """The report fields of ``wait``: sample count, value changes, failed reads, and the cause
    of the last failed read (``None`` when none failed). A wait that did not run read nothing;
    its outcome (``summarize_held_ends_during_outage``) names it. Pure."""
    match wait:
        case HeldEndsWaitNotRun():
            samples: tuple[HeldEndsSample, ...] = ()
            failures: tuple[HeldEndsScrapeFailed, ...] = ()
        case HeldEndsWaitResult():
            samples = wait.samples
            failures = wait.failures
        case _ as unreachable:
            assert_never(unreachable)
    return HeldEndsWaitRecord(
        held_end_samples=len(samples),
        held_end_changes=held_end_changes(samples),
        held_end_scrape_failures=len(failures),
        last_held_end_scrape_failure=describe_scrape_failure(failures[-1]) if failures else None,
    )


@dataclass(frozen=True, slots=True)
class HeldEndsNotSampled:
    """The outage wait ran and no read gave a sample."""

    failed_scrapes: int


@dataclass(frozen=True, slots=True)
class HeldEndsBelowExpected:
    """The peak ``(worker, reaper)`` sample stayed below ``expected``."""

    peak: HeldEndsSample
    expected: int
    samples: int
    failed_scrapes: int


@dataclass(frozen=True, slots=True)
class HeldEndsReached:
    """A ``(worker, reaper)`` sample reached at least ``expected`` held ends."""

    peak: HeldEndsSample
    expected: int
    samples: int
    failed_scrapes: int


HeldEndsDuringOutage = (
    HeldEndsWaitNotRun
    | HeldEndsNotSampled
    | HeldEndsBelowExpected
    | HeldEndsReached
)


def _fold_outage_samples(
    samples: Sequence[HeldEndsSample],
    *,
    failed_scrapes: int,
    expected: int,
) -> HeldEndsNotSampled | HeldEndsBelowExpected | HeldEndsReached:
    """Fold the samples of a wait that ran by their peak summed total. Pure."""
    if not samples:
        return HeldEndsNotSampled(failed_scrapes=failed_scrapes)
    peak = max(samples, key=lambda sample: sample.total)
    if peak.total < expected:
        return HeldEndsBelowExpected(
            peak=peak,
            expected=expected,
            samples=len(samples),
            failed_scrapes=failed_scrapes,
        )
    return HeldEndsReached(
        peak=peak,
        expected=expected,
        samples=len(samples),
        failed_scrapes=failed_scrapes,
    )


def summarize_held_ends_during_outage(
    wait: HeldEndsWaitResult | HeldEndsWaitNotRun,
    *,
    expected: int,
) -> HeldEndsDuringOutage:
    """Fold one outage wait into one closed held-ends outcome. Pure.

    Returns ``wait`` itself when it did not run, ``HeldEndsNotSampled`` when no read gave a
    sample, ``HeldEndsBelowExpected`` when the peak summed total stayed below ``expected``,
    else ``HeldEndsReached``.
    """
    match wait:
        case HeldEndsWaitNotRun():
            return wait
        case HeldEndsWaitResult():
            return _fold_outage_samples(
                wait.samples,
                failed_scrapes=len(wait.failures),
                expected=expected,
            )
        case _ as unreachable:
            assert_never(unreachable)


def held_ends_proven(outcome: HeldEndsDuringOutage) -> bool:
    """Whether ``outcome`` proves the expected held ends were observed. Pure."""
    match outcome:
        case HeldEndsReached():
            return True
        case HeldEndsBelowExpected():
            return False
        case HeldEndsNotSampled():
            return False
        case HeldEndsWaitNotRun():
            return False
        case _ as unreachable:
            assert_never(unreachable)


def describe_held_ends_during_outage(outcome: HeldEndsDuringOutage) -> str:
    """One-line proof text of an outage held-ends outcome. Pure."""
    match outcome:
        case HeldEndsWaitNotRun():
            return 'wait_not_run'
        case HeldEndsNotSampled():
            return f'not_sampled(failed={outcome.failed_scrapes})'
        case HeldEndsBelowExpected():
            return (
                f'below_expected({describe_held_end_sample(outcome.peak)}'
                f'<{outcome.expected},samples={outcome.samples},failed={outcome.failed_scrapes})'
            )
        case HeldEndsReached():
            return (
                f'reached({describe_held_end_sample(outcome.peak)}'
                f'>={outcome.expected},samples={outcome.samples})'
            )
        case _ as unreachable:
            assert_never(unreachable)
