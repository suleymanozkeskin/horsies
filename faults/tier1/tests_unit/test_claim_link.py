"""Unit tests of the claim-link wait of the L3-start row and its mirrored retry bounds."""

from __future__ import annotations

import asyncio
import re
from pathlib import Path

import pytest

from faults.tier1.app.config import (
    CLAIM_RETRY_INITIAL_MS,
    CLAIM_RETRY_JITTER_MAX_FACTOR,
    CLAIM_RETRY_MAX_MS,
    DEFAULT_BOUNDS_TIMING,
    FAST_TIMING,
)
from faults.tier1.harness.claim_link import (
    BurstAttempt,
    ClaimLinkOutcome,
    ClaimLinkResult,
    ClaimLinkUnprovenAttempt,
    ClaimPassCounts,
    ClaimPassRead,
    ScrapeFailed,
    claim_link_proof_bound_s,
    claim_pass_counts_from_text,
    claim_retry_delays_at_maximum_s,
    wait_for_claim_link,
)

CORE_SRC = Path(__file__).resolve().parents[3] / 'core' / 'src'
BASELINE = ClaimPassCounts(claimed=3, empty=10, failed=1)


class _Clock:
    """A manual clock: ``sleep`` advances it, a read costs nothing."""

    def __init__(self) -> None:
        self.t = 0.0

    def now(self) -> float:
        return self.t

    async def sleep(self, seconds: float) -> None:
        self.t += seconds


def _run_wait(reads: list[ClaimPassRead], *, bound_s: float, poll_s: float = 0.1) -> ClaimLinkOutcome:
    clock = _Clock()
    remaining = list(reads)

    async def read_counts() -> ClaimPassRead:
        return remaining.pop(0) if len(remaining) > 1 else remaining[0]

    return asyncio.run(
        wait_for_claim_link(
            read_counts=read_counts,
            baseline=BASELINE,
            bound_s=bound_s,
            poll_s=poll_s,
            now=clock.now,
            sleep=clock.sleep,
        ),
    )


def test_claim_retry_defaults_pinned_to_core() -> None:
    backoff_rs = (CORE_SRC / 'worker' / 'backoff.rs').read_text(encoding='utf-8')
    first = re.search(
        r'START_RETRY_FIRST_WAIT:\s*Duration\s*=\s*Duration::from_millis\(([\d_]+)\);',
        backoff_rs,
    )
    longest = re.search(
        r'START_RETRY_LONGEST_WAIT:\s*Duration\s*=\s*Duration::from_secs\(([\d_]+)\);',
        backoff_rs,
    )
    share = re.search(r'START_RETRY_JITTER_SHARE:\s*f64\s*=\s*([\d.]+);', backoff_rs)
    assert first is not None and int(first.group(1).replace('_', '')) == CLAIM_RETRY_INITIAL_MS
    assert longest is not None and int(longest.group(1)) * 1_000 == CLAIM_RETRY_MAX_MS
    assert share is not None and 1.0 + float(share.group(1)) == pytest.approx(CLAIM_RETRY_JITTER_MAX_FACTOR)
    assert (
        'let factor = 1.0 - START_RETRY_JITTER_SHARE + 2.0 * START_RETRY_JITTER_SHARE * fraction.get();'
        in backoff_rs
    )
    assert 'doubled.mul_f64(factor).max(START_RETRY_WAIT_FLOOR)' in backoff_rs


def test_fault_profiles_keep_the_claim_retry_defaults() -> None:
    config_py = (Path(__file__).resolve().parents[1] / 'app' / 'config.py').read_text(
        encoding='utf-8',
    )
    assert 'database_retry' not in config_py


def test_retry_delays_at_maximum_double_from_the_initial_delay() -> None:
    assert claim_retry_delays_at_maximum_s(retries=4) == pytest.approx((0.625, 1.25, 2.5, 5.0))


def test_proof_bound_is_poll_interval_plus_four_retry_delays_plus_margin() -> None:
    assert claim_link_proof_bound_s(notify_poll_interval_ms=5_000) == pytest.approx(15.375)
    assert claim_link_proof_bound_s(notify_poll_interval_ms=1_000) == pytest.approx(11.375)
    assert claim_link_proof_bound_s(
        notify_poll_interval_ms=DEFAULT_BOUNDS_TIMING.notify_poll_interval_ms,
    ) == pytest.approx(15.375)
    assert claim_link_proof_bound_s(
        notify_poll_interval_ms=FAST_TIMING.notify_poll_interval_ms,
    ) == pytest.approx(11.375)


def test_claim_pass_counts_parse_result_labels() -> None:
    text = (
        'perennial_worker_claim_passes_total{result="claimed"} 4\n'
        'perennial_worker_claim_passes_total{result="empty"} 11\n'
        'perennial_worker_claim_passes_total{result="failed"} 2\n'
    )
    counts = claim_pass_counts_from_text(text)
    assert counts == ClaimPassCounts(claimed=4, empty=11, failed=2)
    assert counts.settled == 15


def test_wait_is_proven_when_settled_passes_grow_by_one() -> None:
    outcome = _run_wait(
        [
            ClaimPassCounts(claimed=3, empty=10, failed=1),
            ClaimPassCounts(claimed=3, empty=11, failed=1),
        ],
        bound_s=15.0,
    )
    assert outcome.result is ClaimLinkResult.PROVEN
    assert outcome.wait_s == pytest.approx(0.1)
    assert outcome.failed_passes == 0


def test_failed_passes_do_not_prove_the_link_and_are_counted() -> None:
    outcome = _run_wait(
        [
            ClaimPassCounts(claimed=3, empty=10, failed=2),
            ClaimPassCounts(claimed=3, empty=10, failed=3),
            ClaimPassCounts(claimed=4, empty=10, failed=3),
        ],
        bound_s=15.0,
    )
    assert outcome.result is ClaimLinkResult.PROVEN
    assert outcome.failed_passes == 2


def test_wait_is_unproven_when_the_bound_passes_first() -> None:
    outcome = _run_wait([ClaimPassCounts(claimed=3, empty=10, failed=5)], bound_s=1.0, poll_s=0.25)
    assert outcome.result is ClaimLinkResult.UNPROVEN
    assert outcome.wait_s == pytest.approx(1.0)
    assert outcome.failed_passes == 4


def test_wait_reads_once_more_at_the_bound() -> None:
    outcome = _run_wait(
        [
            ClaimPassCounts(claimed=3, empty=10, failed=1),
            ClaimPassCounts(claimed=3, empty=10, failed=1),
            ClaimPassCounts(claimed=3, empty=11, failed=1),
        ],
        bound_s=0.2,
    )
    assert outcome.result is ClaimLinkResult.PROVEN


def test_failed_scrapes_count_as_no_growth() -> None:
    outcome = _run_wait([ScrapeFailed(cause='timeout')], bound_s=0.5)
    assert outcome.result is ClaimLinkResult.UNPROVEN
    assert outcome.scrape_failures >= 1
    recovered = _run_wait(
        [ScrapeFailed(cause='timeout'), ClaimPassCounts(claimed=4, empty=10, failed=1)],
        bound_s=5.0,
    )
    assert recovered.result is ClaimLinkResult.PROVEN
    assert recovered.scrape_failures == 1


def test_attempt_entries_name_the_waste_cause_and_the_release_counts() -> None:
    unproven = ClaimLinkUnprovenAttempt(attempt=2, wait_s=15.4, failed_passes=4, scrape_failures=0)
    assert unproven.as_metrics() == {
        'attempt': 2,
        'result': 'claim_link_unproven',
        'proof_wait_s': 15.4,
        'failed_passes_before_proof': 4,
        'scrape_failures': 0,
        'burst_sent': False,
    }
    burst = BurstAttempt(
        attempt=1,
        wait_s=0.3,
        failed_passes=1,
        scrape_failures=0,
        orphaned_claimed_at_window_end=0,
        released_from_running=2,
        released_from_claimed=1,
    )
    assert burst.as_metrics() == {
        'attempt': 1,
        'result': 'claim_link_proven',
        'proof_wait_s': 0.3,
        'failed_passes_before_proof': 1,
        'scrape_failures': 0,
        'burst_sent': True,
        'orphaned_claimed_at_window_end': 0,
        'released_from_running': 2,
        'released_from_claimed': 1,
    }
