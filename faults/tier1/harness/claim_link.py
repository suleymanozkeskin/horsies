"""Claim-link proof for the L3-start row.

The row injects ``reset_peer`` with toxicity below 1.0. The toxic is drawn once per connection and
resets the connection at its first server reply. The claim pass that a burst wakes may run on a
connection that drew the toxic. Its reply is then lost after the claim committed, the claimed rows
stay claimed until their lease ends, and the attempt cannot reach a start statement.

The row proves the claim link first: it waits until one claim pass returned a result under the
toxic. A pass that returned a result ran on a connection without the toxic. The burst is sent
only after that proof.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import Enum
from typing import Final

from faults.tier1.app.config import (
    CLAIM_RETRY_INITIAL_MS,
    CLAIM_RETRY_JITTER_MAX_FACTOR,
    CLAIM_RETRY_MAX_MS,
)
from faults.tier1.harness.metrics import parse_claim_passes

CLAIM_LINK_FAILED_PASS_RETRIES: Final = 4
CLAIM_LINK_MARGIN_S: Final = 1.0
CLAIM_LINK_MIN_GROWTH: Final = 1


@dataclass(frozen=True, slots=True)
class ClaimPassCounts:
    """Claim passes of the worker by result, from ``perennial_worker_claim_passes_total``."""

    claimed: int
    empty: int
    failed: int

    @property
    def settled(self) -> int:
        """Passes that returned a result: their reply reached the worker."""
        return self.claimed + self.empty


@dataclass(frozen=True, slots=True)
class ScrapeFailed:
    """The metrics endpoint gave no usable text. Read again at the next poll."""

    cause: str


ClaimPassRead = ClaimPassCounts | ScrapeFailed


def claim_pass_counts_from_text(text: str) -> ClaimPassCounts:
    """Parse the claim pass counters from worker ``/metrics`` text. Pure."""
    by_result = parse_claim_passes(text)
    return ClaimPassCounts(
        claimed=by_result['claimed'],
        empty=by_result['empty'],
        failed=by_result['failed'],
    )


def claim_retry_delays_at_maximum_s(*, retries: int) -> tuple[float, ...]:
    """The first ``retries`` claim retry delays at their upper jitter bound, in seconds. Pure."""
    delays: list[float] = []
    for attempt in range(retries):
        base_ms = min(CLAIM_RETRY_MAX_MS, CLAIM_RETRY_INITIAL_MS * (2**attempt))
        delays.append(base_ms * CLAIM_RETRY_JITTER_MAX_FACTOR / 1000.0)
    return tuple(delays)


def claim_link_proof_bound_s(*, notify_poll_interval_ms: int) -> float:
    """Longest wait for one claim pass result: poll interval, 4 retry delays at maximum, margin. Pure."""
    return (
        notify_poll_interval_ms / 1000.0
        + sum(claim_retry_delays_at_maximum_s(retries=CLAIM_LINK_FAILED_PASS_RETRIES))
        + CLAIM_LINK_MARGIN_S
    )


class ClaimLinkResult(Enum):
    PROVEN = 'claim_link_proven'
    UNPROVEN = 'claim_link_unproven'


@dataclass(frozen=True, slots=True)
class ClaimLinkOutcome:
    """The end of one claim-link wait."""

    result: ClaimLinkResult
    wait_s: float
    failed_passes: int
    scrape_failures: int


async def wait_for_claim_link(
    *,
    read_counts: Callable[[], Awaitable[ClaimPassRead]],
    baseline: ClaimPassCounts,
    bound_s: float,
    poll_s: float,
    now: Callable[[], float],
    sleep: Callable[[float], Awaitable[None]],
) -> ClaimLinkOutcome:
    """Poll until settled claim passes grow by ``CLAIM_LINK_MIN_GROWTH`` over ``baseline``.

    Reads once more at the bound before it gives up. Reads no database and sends no task.
    A failed scrape counts as no growth; the next poll reads again. Always returns
    after ``bound_s`` plus one read.
    """
    started = now()
    failed_passes = 0
    scrape_failures = 0
    while True:
        read = await read_counts()
        match read:
            case ClaimPassCounts() as counts:
                failed_passes = counts.failed - baseline.failed
                if counts.settled - baseline.settled >= CLAIM_LINK_MIN_GROWTH:
                    return ClaimLinkOutcome(
                        result=ClaimLinkResult.PROVEN,
                        wait_s=round(now() - started, 3),
                        failed_passes=failed_passes,
                        scrape_failures=scrape_failures,
                    )
            case ScrapeFailed():
                scrape_failures += 1
        if now() - started >= bound_s:
            return ClaimLinkOutcome(
                result=ClaimLinkResult.UNPROVEN,
                wait_s=round(now() - started, 3),
                failed_passes=failed_passes,
                scrape_failures=scrape_failures,
            )
        await sleep(poll_s)


@dataclass(frozen=True, slots=True)
class ClaimLinkUnprovenAttempt:
    """An attempt that sent no burst: no claim pass returned a result within the bound."""

    attempt: int
    wait_s: float
    failed_passes: int
    scrape_failures: int

    def as_metrics(self) -> dict[str, object]:
        return {
            'attempt': self.attempt,
            'result': ClaimLinkResult.UNPROVEN.value,
            'proof_wait_s': self.wait_s,
            'failed_passes_before_proof': self.failed_passes,
            'scrape_failures': self.scrape_failures,
            'burst_sent': False,
        }


@dataclass(frozen=True, slots=True)
class BurstAttempt:
    """An attempt that proved the claim link and sent the burst."""

    attempt: int
    wait_s: float
    failed_passes: int
    scrape_failures: int
    orphaned_claimed_at_window_end: int
    released_from_running: int
    released_from_claimed: int

    def as_metrics(self) -> dict[str, object]:
        return {
            'attempt': self.attempt,
            'result': ClaimLinkResult.PROVEN.value,
            'proof_wait_s': self.wait_s,
            'failed_passes_before_proof': self.failed_passes,
            'scrape_failures': self.scrape_failures,
            'burst_sent': True,
            'orphaned_claimed_at_window_end': self.orphaned_claimed_at_window_end,
            'released_from_running': self.released_from_running,
            'released_from_claimed': self.released_from_claimed,
        }


AttemptEntry = ClaimLinkUnprovenAttempt | BurstAttempt
