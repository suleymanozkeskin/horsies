"""Each state of a worker row on the wire reads as its own `WorkerStateCode`; a state that the wire does not name fails loudly."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

import perennial
from perennial._catalog import wire_ops as wo
from perennial.core.wire_reads import _worker_state_code  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it

_AT = datetime(2026, 12, 18, tzinfo=timezone.utc)


def test_each_wire_state_of_a_worker_reads_as_its_own_code() -> None:
    assert _worker_state_code(wo.ReadHealthAnsWorkersWorkersItemReportedWorkerStateLive()) is perennial.WorkerStateCode.LIVE
    assert (
        _worker_state_code(wo.ReadHealthAnsWorkersWorkersItemReportedWorkerStateDrainRequested(requested_at=_AT))
        is perennial.WorkerStateCode.DRAIN_REQUESTED
    )
    assert (
        _worker_state_code(wo.ReadHealthAnsWorkersWorkersItemReportedWorkerStateStopped(stopped_at=_AT))
        is perennial.WorkerStateCode.STOPPED
    )
    assert (
        _worker_state_code(wo.ReadHealthAnsWorkersWorkersItemNotYetReportedWorkerStateStopped(stopped_at=_AT))
        is perennial.WorkerStateCode.STOPPED
    )
    assert (
        _worker_state_code(wo.ReadHealthAnsWorkersWorkersItemReportedWorkerStateDeclaredDead(dead_at=_AT))
        is perennial.WorkerStateCode.DECLARED_DEAD
    )


def test_a_worker_state_that_the_wire_does_not_name_fails_loudly() -> None:
    unknown: Any = object()
    with pytest.raises(AssertionError):
        _worker_state_code(unknown)
