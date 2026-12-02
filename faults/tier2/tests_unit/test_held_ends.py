"""Unit tests for shared worker + reaper held-ends scraping, folding, and outage wait."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

from faults.tier1.harness.metrics import WorkerMetricsClient
from faults.tier2.harness.held_ends import (
    HeldEndsBelowExpected,
    HeldEndsNotSampled,
    HeldEndsReached,
    HeldEndsSample,
    HeldEndsScrapeFailed,
    describe_held_end_sample,
    describe_held_ends_during_outage,
    held_end_changes,
    held_ends_proven,
    scrape_held_ends_sample,
    summarize_held_ends_during_outage,
    wait_held_ends_count,
)


class _SequenceMetricsClient(WorkerMetricsClient):
    """Test metrics client returning answers or raising exceptions in sequence."""

    def __init__(self, answers: Sequence[str | Exception]) -> None:
        super().__init__('http://fake:9100', timeout_s=1.0)
        self._answers = list(answers)
        self._index = 0

    def get_metrics_text(self) -> str:
        item = self._answers[min(self._index, len(self._answers) - 1)]
        self._index += 1
        match item:
            case str():
                return item
            case Exception():
                raise item


def _held_ends_text(count: int) -> str:
    return (
        '# HELP horsies_finalize_held_ends The ends that the worker holds.\n'
        '# TYPE horsies_finalize_held_ends gauge\n'
        f'horsies_finalize_held_ends {count}\n'
    )


def test_scrape_held_ends_sample_sums_worker_and_reaper() -> None:
    reaper_only = scrape_held_ends_sample(
        _SequenceMetricsClient([_held_ends_text(0)]),
        _SequenceMetricsClient([_held_ends_text(3)]),
        started_s=1.25,
    )
    assert isinstance(reaper_only, HeldEndsSample)
    assert reaper_only == HeldEndsSample(started_s=1.25, worker_held_ends=0, reaper_held_ends=3)
    assert reaper_only.total == 3

    split = scrape_held_ends_sample(
        _SequenceMetricsClient([_held_ends_text(1)]),
        _SequenceMetricsClient([_held_ends_text(2)]),
        started_s=2.5,
    )
    assert isinstance(split, HeldEndsSample)
    assert split == HeldEndsSample(started_s=2.5, worker_held_ends=1, reaper_held_ends=2)
    assert split.total == 3


def test_scrape_held_ends_sample_failed_read_is_no_partial_sum() -> None:
    reaper_down = scrape_held_ends_sample(
        _SequenceMetricsClient([_held_ends_text(3)]),
        _SequenceMetricsClient([OSError('connection refused')]),
        started_s=1.5,
    )
    assert reaper_down == HeldEndsScrapeFailed(
        endpoint='reaper',
        cause='OSError: connection refused',
    )

    worker_non_200 = scrape_held_ends_sample(
        _SequenceMetricsClient([RuntimeError('GET http://worker:9100/metrics returned HTTP 503')]),
        _SequenceMetricsClient([_held_ends_text(3)]),
        started_s=1.5,
    )
    assert isinstance(worker_non_200, HeldEndsScrapeFailed)
    assert worker_non_200.endpoint == 'worker'
    assert 'RuntimeError:' in worker_non_200.cause

    reaper_bad_value = scrape_held_ends_sample(
        _SequenceMetricsClient([_held_ends_text(2)]),
        _SequenceMetricsClient([ValueError('malformed gauge')]),
        started_s=1.5,
    )
    assert reaper_bad_value == HeldEndsScrapeFailed(
        endpoint='reaper',
        cause='ValueError: malformed gauge',
    )


def test_summarize_held_ends_during_outage_counts_reaper_and_fails_closed() -> None:
    not_sampled = summarize_held_ends_during_outage((), failed_scrapes=4, expected=3)
    assert not_sampled == HeldEndsNotSampled(failed_scrapes=4)
    assert not held_ends_proven(not_sampled)
    assert describe_held_ends_during_outage(not_sampled) == 'not_sampled(failed=4)'

    below = summarize_held_ends_during_outage(
        [
            HeldEndsSample(started_s=0.1, worker_held_ends=0, reaper_held_ends=1),
            HeldEndsSample(started_s=0.3, worker_held_ends=1, reaper_held_ends=1),
        ],
        failed_scrapes=1,
        expected=3,
    )
    assert below == HeldEndsBelowExpected(
        peak=HeldEndsSample(started_s=0.3, worker_held_ends=1, reaper_held_ends=1),
        expected=3,
        samples=2,
        failed_scrapes=1,
    )
    assert not held_ends_proven(below)
    assert (
        describe_held_ends_during_outage(below)
        == 'below_expected(2(worker=1,reaper=1)@0.3s<3,samples=2,failed=1)'
    )

    reached_via_reaper = summarize_held_ends_during_outage(
        [
            HeldEndsSample(started_s=0.1, worker_held_ends=0, reaper_held_ends=0),
            HeldEndsSample(started_s=0.4, worker_held_ends=0, reaper_held_ends=3),
        ],
        failed_scrapes=0,
        expected=3,
    )
    assert isinstance(reached_via_reaper, HeldEndsReached)
    assert reached_via_reaper == HeldEndsReached(
        peak=HeldEndsSample(started_s=0.4, worker_held_ends=0, reaper_held_ends=3),
        expected=3,
        samples=2,
        failed_scrapes=0,
    )
    assert held_ends_proven(reached_via_reaper)
    assert (
        describe_held_ends_during_outage(reached_via_reaper)
        == 'reached(3(worker=0,reaper=3)@0.4s>=3,samples=2)'
    )
    assert describe_held_end_sample(reached_via_reaper.peak) == '3(worker=0,reaper=3)@0.4s'


def test_held_end_changes_keeps_first_and_transitions_only() -> None:
    samples = [
        HeldEndsSample(started_s=0.1, worker_held_ends=0, reaper_held_ends=0),
        HeldEndsSample(started_s=0.2, worker_held_ends=0, reaper_held_ends=0),
        HeldEndsSample(started_s=0.3, worker_held_ends=1, reaper_held_ends=1),
        HeldEndsSample(started_s=0.4, worker_held_ends=1, reaper_held_ends=1),
        HeldEndsSample(started_s=0.5, worker_held_ends=1, reaper_held_ends=2),
    ]
    assert held_end_changes(samples) == [
        (0.1, 0, 0),
        (0.3, 1, 1),
        (0.5, 1, 2),
    ]
    assert held_end_changes(()) == []


def test_wait_held_ends_count_includes_reaper_and_rejects_partial_reads() -> None:
    async def _run() -> None:
        # Poll 1: reaper fails -> counted as failure, NOT accepted as partial sum even though worker=3.
        # Poll 2: worker=0, reaper=3 -> valid sample with summed total 3 reaches expected.
        worker = _SequenceMetricsClient([_held_ends_text(3), _held_ends_text(0)])
        reaper = _SequenceMetricsClient([OSError('transient'), _held_ends_text(3)])
        wait = await wait_held_ends_count(
            worker,
            reaper,
            outage_start_mono=0.0,
            expected=3,
            timeout_s=2.0,
            poll_s=0.02,
        )
        assert wait.failed_scrapes == 1
        assert wait.last_failure == 'reaper: OSError: transient'
        assert len(wait.samples) == 1
        assert wait.samples[0].worker_held_ends == 0
        assert wait.samples[0].reaper_held_ends == 3
        outcome = summarize_held_ends_during_outage(
            wait.samples,
            failed_scrapes=wait.failed_scrapes,
            expected=3,
        )
        assert isinstance(outcome, HeldEndsReached)
        assert outcome.peak.total == 3

        # If reaper stays down the entire wait, worker=3 alone is NEVER accepted as a partial sum.
        worker_only = _SequenceMetricsClient([_held_ends_text(3)])
        reaper_down = _SequenceMetricsClient([OSError('connection refused')])
        failed_wait = await wait_held_ends_count(
            worker_only,
            reaper_down,
            outage_start_mono=0.0,
            expected=3,
            timeout_s=0.12,
            poll_s=0.02,
        )
        assert failed_wait.samples == ()
        assert failed_wait.failed_scrapes >= 1
        assert failed_wait.last_failure == 'reaper: OSError: connection refused'
        failed_outcome = summarize_held_ends_during_outage(
            failed_wait.samples,
            failed_scrapes=failed_wait.failed_scrapes,
            expected=3,
        )
        assert isinstance(failed_outcome, HeldEndsNotSampled)
        assert not held_ends_proven(failed_outcome)

    asyncio.run(_run())
