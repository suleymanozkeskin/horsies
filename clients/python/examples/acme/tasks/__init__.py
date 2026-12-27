# clients/python/examples/acme/tasks/__init__.py
"""Acme Clothing's task modules.

A task takes `(attempt, input)` and returns `Ok(value)` or `Err(error)` with a
declared error of `domain`. The tasks that write the order, stock, payment,
shipment and return rows of an order run in isolated child processes. The
other tasks run on the thread seats of a shared child process.

This module holds what the task modules share: timeouts, retry policies, and
the store failure conversion.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import Final

from perennial import PROCESS_LOSS_CODES, BuiltInCode, Err, Error, Ok, Retry

from .. import store, tuning
from ..domain import StoreUnavailable

SHARED_TASK_TIMEOUT: Final[timedelta] = timedelta(seconds=30)
ISOLATED_TASK_TIMEOUT: Final[timedelta] = timedelta(seconds=30)


def _tuned_retry(
    intervals: Sequence[int],
    on: tuple[type[Error] | BuiltInCode, ...],
) -> Retry:
    """Exponential retry from the first tuned interval up to the last one."""
    return Retry.exponential(
        max_attempts=len(intervals) + 1,
        base=timedelta(seconds=intervals[0]),
        max_delay=timedelta(seconds=intervals[-1]),
        jitter_pct=0,
        on=on,
    )


def _doubling_retry(
    base_seconds: int,
    max_retries: int,
    on: tuple[type[Error] | BuiltInCode, ...],
) -> Retry:
    """`max_retries` retries, each delay twice the delay before it."""
    return Retry.exponential(
        max_attempts=max_retries + 1,
        base=timedelta(seconds=base_seconds),
        max_delay=timedelta(seconds=base_seconds * 2 ** (max_retries - 1)),
        jitter_pct=0,
        on=on,
    )


CRASH_RETRY: Final[Retry] = _tuned_retry(
    tuning.CRASH_RETRY_INTERVALS_SECONDS,
    on=PROCESS_LOSS_CODES,
)
"""For a task that lost its process through no fault of its own."""


def tuned_retry_on(intervals: Sequence[int], *errors: type[Error] | BuiltInCode) -> Retry:
    """A tuned retry on `errors` and on a lost process."""
    return _tuned_retry(intervals, on=(*errors, *PROCESS_LOSS_CODES))


def doubling_retry_on(
    base_seconds: int,
    max_retries: int,
    *errors: type[Error] | BuiltInCode,
) -> Retry:
    """A doubling retry on `errors` and on a lost process."""
    return _doubling_retry(base_seconds, max_retries, on=(*errors, *PROCESS_LOSS_CODES))


def store_failure(error: store.StoreError) -> Err[StoreUnavailable]:
    """A database failure as the declared error of a task."""
    return Err(StoreUnavailable(operation=error.operation, detail=error.message))


def compensate_failed_order(order_id: str) -> None:
    """Fail the order and release its reservations.

    A store failure is printed and not returned: the task already has its own
    error, and the nightly stocktake clears what stays reserved.
    """
    match store.fail_order_and_release_reservations(order_id):
        case Ok(_):
            pass
        case Err(error):
            print(
                f'order {order_id} was not compensated: {error.operation}: {error.message}',
                flush=True,
            )
