"""Shared worker + reaper ``horsies_finalize_held_ends`` sample, scrape, and fold helpers.

In the Tier 2 Compose topology (``faults/tier2/compose.yaml``), both ``worker`` and ``reaper``
run ``horsies worker`` on the ``default`` queue, so either container can claim a held run and
hold its end. Every sample reads both ``/metrics`` endpoints; a failed read of either is
returned as a failed sample, never as a partial sum.
"""

from __future__ import annotations

import asyncio
import http.client
import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final, assert_never

from faults.tier1.harness.metrics import WorkerMetricsClient, parse_held_ends

# RuntimeError: WorkerMetricsClient.get_metrics_text raises it for a non-200 HTTP answer.
HELD_ENDS_SCRAPE_ERRORS: Final[tuple[type[BaseException], ...]] = (
    OSError,
    http.client.HTTPException,
    TimeoutError,
    ValueError,
    RuntimeError,
)


@dataclass(frozen=True, slots=True)
class HeldEndsSample:
    """One read of ``horsies_finalize_held_ends`` on ``worker`` and ``reaper``.

    ``started_s`` is seconds after the row's outage start on the runner monotonic clock.
    A sample holds both reads; a failed read of either container produces ``HeldEndsScrapeFailed``
    instead of a partial sum.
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
    """A ``/metrics`` read of one container that did not answer 200 or did not parse."""

    endpoint: str
    cause: str


def _read_held_ends(client: WorkerMetricsClient, *, endpoint: str) -> int | HeldEndsScrapeFailed:
    """Read ``horsies_finalize_held_ends`` of one container, or return its read failure. I/O."""
    try:
        return parse_held_ends(client.get_metrics_text())
    except HELD_ENDS_SCRAPE_ERRORS as exc:
        return HeldEndsScrapeFailed(endpoint=endpoint, cause=f'{type(exc).__name__}: {exc}')


def scrape_held_ends_sample(
    worker_client: WorkerMetricsClient,
    reaper_client: WorkerMetricsClient,
    *,
    started_s: float,
) -> HeldEndsSample | HeldEndsScrapeFailed:
    """Read the held ends of the ``worker`` and ``reaper`` containers. I/O.

    Both containers run ``horsies worker`` on the held runs' queue, so either may claim a run
    and hold its end. A failed read of either container returns ``HeldEndsScrapeFailed``, never
    a partial sum.
    """
    worker = _read_held_ends(worker_client, endpoint='worker')
    if isinstance(worker, HeldEndsScrapeFailed):
        return worker
    reaper = _read_held_ends(reaper_client, endpoint='reaper')
    if isinstance(reaper, HeldEndsScrapeFailed):
        return reaper
    return HeldEndsSample(
        started_s=started_s,
        worker_held_ends=worker,
        reaper_held_ends=reaper,
    )


@dataclass(frozen=True, slots=True)
class HeldEndsWaitResult:
    """Collected ``(worker, reaper)`` samples and scrape failures from one outage wait."""

    samples: tuple[HeldEndsSample, ...]
    failed_scrapes: int
    last_failure: str | None


async def wait_held_ends_count(
    worker_client: WorkerMetricsClient,
    reaper_client: WorkerMetricsClient,
    *,
    outage_start_mono: float,
    expected: int,
    timeout_s: float,
    poll_s: float,
) -> HeldEndsWaitResult:
    """Poll both ``worker`` and ``reaper`` ``/metrics`` until their summed held ends reach
    ``expected`` or ``timeout_s`` elapses. A failed read of either endpoint counts as a failed
    scrape, never as a partial sum. I/O."""
    deadline = time.monotonic() + timeout_s
    samples: list[HeldEndsSample] = []
    failed_scrapes = 0
    last_failure: str | None = None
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
                    return HeldEndsWaitResult(
                        samples=tuple(samples),
                        failed_scrapes=failed_scrapes,
                        last_failure=last_failure,
                    )
            case HeldEndsScrapeFailed():
                failed_scrapes += 1
                last_failure = f'{sample.endpoint}: {sample.cause}'
            case _ as unreachable:
                assert_never(unreachable)
        if time.monotonic() >= deadline:
            return HeldEndsWaitResult(
                samples=tuple(samples),
                failed_scrapes=failed_scrapes,
                last_failure=last_failure,
            )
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


@dataclass(frozen=True, slots=True)
class HeldEndsNotSampled:
    """No valid ``(worker, reaper)`` sample succeeded during the outage wait."""

    failed_scrapes: int


@dataclass(frozen=True, slots=True)
class HeldEndsBelowExpected:
    """The peak valid ``(worker, reaper)`` sample stayed below ``expected``."""

    peak: HeldEndsSample
    expected: int
    samples: int
    failed_scrapes: int


@dataclass(frozen=True, slots=True)
class HeldEndsReached:
    """A valid ``(worker, reaper)`` sample reached at least ``expected`` held ends."""

    peak: HeldEndsSample
    expected: int
    samples: int
    failed_scrapes: int


HeldEndsDuringOutage = (
    HeldEndsNotSampled
    | HeldEndsBelowExpected
    | HeldEndsReached
)


def summarize_held_ends_during_outage(
    samples: Sequence[HeldEndsSample],
    *,
    failed_scrapes: int,
    expected: int,
) -> HeldEndsDuringOutage:
    """Fold outage samples into one closed held-ends outcome. Pure.

    ``samples`` are valid ``(worker, reaper)`` reads in time order. Returns
    ``HeldEndsNotSampled`` when no valid sample succeeded, ``HeldEndsBelowExpected`` when the
    peak summed total stayed below ``expected``, else ``HeldEndsReached``.
    """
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


def held_ends_proven(outcome: HeldEndsDuringOutage) -> bool:
    """Whether ``outcome`` proves the expected held ends were observed. Pure."""
    match outcome:
        case HeldEndsReached():
            return True
        case HeldEndsBelowExpected():
            return False
        case HeldEndsNotSampled():
            return False
        case _ as unreachable:
            assert_never(unreachable)


def describe_held_ends_during_outage(outcome: HeldEndsDuringOutage) -> str:
    """One-line proof text of an outage held-ends outcome. Pure."""
    match outcome:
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
