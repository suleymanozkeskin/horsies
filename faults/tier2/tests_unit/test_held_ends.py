"""Unit tests for the worker + reaper held-ends read, its sample, outage wait and fold."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

import pytest

from faults.tier1.harness.metrics import WorkerMetricsClient
from faults.tier2.harness.held_ends import (
    EndpointHeldEnds,
    ExpositionRefused,
    HeldEndsBelowExpected,
    HeldEndsNotSampled,
    HeldEndsReached,
    HeldEndsSample,
    HeldEndsScrapeFailed,
    HeldEndsWaitNotRun,
    HeldEndsWaitRecord,
    HeldEndsWaitResult,
    describe_held_end_sample,
    describe_held_ends_during_outage,
    held_end_changes,
    held_ends_proven,
    held_ends_wait_record,
    parse_endpoint_held_ends,
    scrape_held_ends_sample,
    summarize_held_ends_during_outage,
    wait_held_ends_count,
)

WORKER_ID = '6f1c2b8e-worker'
REAPER_ID = '9a4d7e21-reaper'
HELD_ENDS_DECLARATION = (
    '# HELP perennial_end_path_held_ends The ends that the worker holds.\n'
    '# TYPE perennial_end_path_held_ends gauge\n'
)


class _SequenceMetricsClient(WorkerMetricsClient):
    """Test metrics client returning answers or raising exceptions in sequence; the last repeats."""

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


def _info_line(worker_id: str) -> str:
    return (
        '# HELP perennial_worker_info Always 1.\n'
        '# TYPE perennial_worker_info gauge\n'
        f'perennial_worker_info{{version="0.8.2",profile="fault-worker",worker_id="{worker_id}"}} 1\n'
    )


def _held_ends_text(count: int, *, worker_id: str) -> str:
    return f'{HELD_ENDS_DECLARATION}perennial_end_path_held_ends {count}\n{_info_line(worker_id)}'


def _sample(started_s: float, *, worker: int, reaper: int) -> HeldEndsSample:
    return HeldEndsSample(started_s=started_s, worker_held_ends=worker, reaper_held_ends=reaper)


def test_parse_endpoint_held_ends_reads_count_and_worker_id() -> None:
    assert parse_endpoint_held_ends(_held_ends_text(3, worker_id=WORKER_ID)) == EndpointHeldEnds(
        worker_id=WORKER_ID,
        held_ends=3,
    )
    # The core renders a gauge value with a fraction part; a whole value is a count.
    text = f'{HELD_ENDS_DECLARATION}perennial_end_path_held_ends 2.0\n{_info_line(WORKER_ID)}'
    assert parse_endpoint_held_ends(text) == EndpointHeldEnds(worker_id=WORKER_ID, held_ends=2)


def test_parse_endpoint_held_ends_declared_gauge_without_sample_reads_zero() -> None:
    # The endpoint serves before the worker builds its held-ends ledger, which sets the gauge.
    text = f'{HELD_ENDS_DECLARATION}{_info_line(REAPER_ID)}'
    assert parse_endpoint_held_ends(text) == EndpointHeldEnds(worker_id=REAPER_ID, held_ends=0)


@pytest.mark.parametrize(
    ('case_name', 'text', 'cause_part'),
    [
        ('empty_answer', '', 'no perennial_worker_info series'),
        (
            'no_worker_info',
            f'{HELD_ENDS_DECLARATION}perennial_end_path_held_ends 3\n',
            'no perennial_worker_info series',
        ),
        (
            'two_worker_ids',
            f'{_held_ends_text(3, worker_id=WORKER_ID)}'
            f'perennial_worker_info{{version="0.8.2",profile="p",worker_id="{REAPER_ID}"}} 1\n',
            '2 perennial_worker_info series',
        ),
        (
            'worker_info_without_worker_id',
            f'{HELD_ENDS_DECLARATION}perennial_worker_info{{version="0.9.0"}} 1\n',
            'has no worker_id or profile label',
        ),
        (
            'gauge_not_declared',
            f'perennial_end_path_held_ends 3\n{_info_line(WORKER_ID)}',
            'perennial_end_path_held_ends is not declared',
        ),
        (
            'labeled_sample',
            f'{HELD_ENDS_DECLARATION}perennial_end_path_held_ends{{queue="default"}} 3\n{_info_line(WORKER_ID)}',
            'unreadable perennial_end_path_held_ends line',
        ),
        (
            'two_samples',
            f'{HELD_ENDS_DECLARATION}perennial_end_path_held_ends 1\nperennial_end_path_held_ends 2\n'
            f'{_info_line(WORKER_ID)}',
            '2 perennial_end_path_held_ends samples',
        ),
        (
            'infinite_value',
            f'{HELD_ENDS_DECLARATION}perennial_end_path_held_ends +Inf\n{_info_line(WORKER_ID)}',
            "value '+Inf' is not a count",
        ),
        (
            'negative_value',
            f'{HELD_ENDS_DECLARATION}perennial_end_path_held_ends -1\n{_info_line(WORKER_ID)}',
            "value '-1' is not a count",
        ),
        (
            'fractional_value',
            f'{HELD_ENDS_DECLARATION}perennial_end_path_held_ends 1.5\n{_info_line(WORKER_ID)}',
            "value '1.5' is not a count",
        ),
        (
            'not_a_number',
            f'{HELD_ENDS_DECLARATION}perennial_end_path_held_ends three\n{_info_line(WORKER_ID)}',
            "value 'three' is not a number",
        ),
    ],
)
def test_parse_endpoint_held_ends_refuses_an_answer_without_one_read(
    case_name: str,
    text: str,
    cause_part: str,
) -> None:
    refused = parse_endpoint_held_ends(text)
    assert isinstance(refused, ExpositionRefused), case_name
    assert cause_part in refused.cause, (case_name, refused.cause)


def test_scrape_held_ends_sample_sums_worker_and_reaper() -> None:
    reaper_only = scrape_held_ends_sample(
        _SequenceMetricsClient([_held_ends_text(0, worker_id=WORKER_ID)]),
        _SequenceMetricsClient([_held_ends_text(3, worker_id=REAPER_ID)]),
        started_s=1.25,
    )
    assert reaper_only == _sample(1.25, worker=0, reaper=3)
    assert isinstance(reaper_only, HeldEndsSample)
    assert reaper_only.total == 3

    split = scrape_held_ends_sample(
        _SequenceMetricsClient([_held_ends_text(1, worker_id=WORKER_ID)]),
        _SequenceMetricsClient([_held_ends_text(2, worker_id=REAPER_ID)]),
        started_s=2.5,
    )
    assert split == _sample(2.5, worker=1, reaper=2)
    assert isinstance(split, HeldEndsSample)
    assert split.total == 3


def test_scrape_held_ends_sample_failed_read_is_no_partial_sum() -> None:
    reaper_down = scrape_held_ends_sample(
        _SequenceMetricsClient([_held_ends_text(3, worker_id=WORKER_ID)]),
        _SequenceMetricsClient([OSError('connection refused')]),
        started_s=1.5,
    )
    assert reaper_down == HeldEndsScrapeFailed(endpoint='reaper', cause='OSError: connection refused')

    worker_non_200 = scrape_held_ends_sample(
        _SequenceMetricsClient([RuntimeError('GET http://worker:9100/metrics returned HTTP 503')]),
        _SequenceMetricsClient([_held_ends_text(3, worker_id=REAPER_ID)]),
        started_s=1.5,
    )
    assert isinstance(worker_non_200, HeldEndsScrapeFailed)
    assert worker_non_200.endpoint == 'worker'
    assert worker_non_200.cause.startswith('RuntimeError:')

    # A 200 answer without the gauge is a failed read, not 0 held ends.
    reaper_undeclared = scrape_held_ends_sample(
        _SequenceMetricsClient([_held_ends_text(3, worker_id=WORKER_ID)]),
        _SequenceMetricsClient([_info_line(REAPER_ID)]),
        started_s=1.5,
    )
    assert reaper_undeclared == HeldEndsScrapeFailed(
        endpoint='reaper',
        cause='ExpositionRefused: perennial_end_path_held_ends is not declared',
    )


def test_scrape_held_ends_sample_same_worker_id_is_a_failed_read() -> None:
    # Both URLs reach one process: its held ends must not count twice.
    same_worker = scrape_held_ends_sample(
        _SequenceMetricsClient([_held_ends_text(2, worker_id=WORKER_ID)]),
        _SequenceMetricsClient([_held_ends_text(2, worker_id=WORKER_ID)]),
        started_s=3.0,
    )
    assert isinstance(same_worker, HeldEndsScrapeFailed)
    assert same_worker.endpoint == 'reaper'
    assert same_worker.cause.startswith('SameWorker:')
    assert WORKER_ID in same_worker.cause


def test_summarize_held_ends_during_outage_one_outcome_per_wait() -> None:
    not_run = summarize_held_ends_during_outage(HeldEndsWaitNotRun(), expected=3)
    assert not_run == HeldEndsWaitNotRun()
    assert not held_ends_proven(not_run)
    assert describe_held_ends_during_outage(not_run) == 'wait_not_run'

    failure = HeldEndsScrapeFailed(endpoint='reaper', cause='OSError: down')
    not_sampled = summarize_held_ends_during_outage(
        HeldEndsWaitResult(samples=(), failures=(failure,) * 4),
        expected=3,
    )
    assert not_sampled == HeldEndsNotSampled(failed_scrapes=4)
    assert not held_ends_proven(not_sampled)
    assert describe_held_ends_during_outage(not_sampled) == 'not_sampled(failed=4)'

    below = summarize_held_ends_during_outage(
        HeldEndsWaitResult(
            samples=(_sample(0.1, worker=0, reaper=1), _sample(0.3, worker=1, reaper=1)),
            failures=(failure,),
        ),
        expected=3,
    )
    assert below == HeldEndsBelowExpected(
        peak=_sample(0.3, worker=1, reaper=1),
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
        HeldEndsWaitResult(
            samples=(_sample(0.1, worker=0, reaper=0), _sample(0.4, worker=0, reaper=3)),
            failures=(),
        ),
        expected=3,
    )
    assert reached_via_reaper == HeldEndsReached(
        peak=_sample(0.4, worker=0, reaper=3),
        expected=3,
        samples=2,
        failed_scrapes=0,
    )
    assert held_ends_proven(reached_via_reaper)
    assert (
        describe_held_ends_during_outage(reached_via_reaper)
        == 'reached(3(worker=0,reaper=3)@0.4s>=3,samples=2)'
    )
    assert describe_held_end_sample(_sample(0.4, worker=0, reaper=3)) == '3(worker=0,reaper=3)@0.4s'


def test_held_end_changes_keeps_first_and_transitions_only() -> None:
    samples = [
        _sample(0.1, worker=0, reaper=0),
        _sample(0.2, worker=0, reaper=0),
        _sample(0.3, worker=1, reaper=1),
        _sample(0.4, worker=1, reaper=1),
        _sample(0.5, worker=1, reaper=2),
    ]
    assert held_end_changes(samples) == [
        (0.1, 0, 0),
        (0.3, 1, 1),
        (0.5, 1, 2),
    ]
    assert held_end_changes(()) == []


def test_held_ends_wait_record_of_a_wait_and_of_no_wait() -> None:
    assert held_ends_wait_record(HeldEndsWaitNotRun()) == HeldEndsWaitRecord(
        held_end_samples=0,
        held_end_changes=[],
        held_end_scrape_failures=0,
        last_held_end_scrape_failure=None,
    )
    wait = HeldEndsWaitResult(
        samples=(_sample(0.2, worker=0, reaper=0), _sample(0.6, worker=0, reaper=3)),
        failures=(
            HeldEndsScrapeFailed(endpoint='worker', cause='TimeoutError: timed out'),
            HeldEndsScrapeFailed(endpoint='reaper', cause='OSError: reset'),
        ),
    )
    assert held_ends_wait_record(wait) == HeldEndsWaitRecord(
        held_end_samples=2,
        held_end_changes=[(0.2, 0, 0), (0.6, 0, 3)],
        held_end_scrape_failures=2,
        last_held_end_scrape_failure='reaper: OSError: reset',
    )


def test_wait_held_ends_count_includes_reaper_and_rejects_partial_reads() -> None:
    async def _run() -> None:
        # Poll 1: the reaper read fails, so worker=3 is no sample (no partial sum).
        # Poll 2: worker=0, reaper=3 sums to 3 and ends the wait.
        worker = _SequenceMetricsClient(
            [_held_ends_text(3, worker_id=WORKER_ID), _held_ends_text(0, worker_id=WORKER_ID)],
        )
        reaper = _SequenceMetricsClient(
            [OSError('transient'), _held_ends_text(3, worker_id=REAPER_ID)],
        )
        wait = await wait_held_ends_count(
            worker,
            reaper,
            outage_start_mono=0.0,
            expected=3,
            timeout_s=2.0,
            poll_s=0.02,
        )
        assert wait.failures == (HeldEndsScrapeFailed(endpoint='reaper', cause='OSError: transient'),)
        assert [(s.worker_held_ends, s.reaper_held_ends) for s in wait.samples] == [(0, 3)]
        assert isinstance(summarize_held_ends_during_outage(wait, expected=3), HeldEndsReached)

        # The reaper stays down for the whole wait: worker=3 alone is never a sample.
        failed_wait = await wait_held_ends_count(
            _SequenceMetricsClient([_held_ends_text(3, worker_id=WORKER_ID)]),
            _SequenceMetricsClient([OSError('connection refused')]),
            outage_start_mono=0.0,
            expected=3,
            timeout_s=0.12,
            poll_s=0.02,
        )
        assert failed_wait.samples == ()
        assert len(failed_wait.failures) >= 1
        assert {failure.endpoint for failure in failed_wait.failures} == {'reaper'}
        failed_outcome = summarize_held_ends_during_outage(failed_wait, expected=3)
        assert isinstance(failed_outcome, HeldEndsNotSampled)
        assert not held_ends_proven(failed_outcome)

    asyncio.run(_run())
