"""Each drain clock of a child process on the wire reads as its own `DrainClock`; a clock that the wire does not name fails loudly."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

import perennial
from perennial._catalog import wire_ops as wo
# SAFETY: the test pins the private drain clock helper; no public name exposes it
from perennial.core.wire_reads import _drain_clock  # pyright: ignore[reportPrivateUsage]

_STARTED = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
_DEADLINE = datetime(2026, 12, 20, 12, 5, tzinfo=timezone.utc)


def test_a_child_process_without_a_drain_clock_reads_as_no_drain_clock() -> None:
    wire = wo.ReadHealthAnsWorkersWorkersItemReportedWorkerSnapshotChildProcessesItemDrainNoDrainClock()
    assert _drain_clock(wire) == perennial.NoDrainClock()


def test_a_running_drain_clock_reads_with_its_start_and_its_deadline() -> None:
    wire = wo.ReadHealthAnsWorkersWorkersItemReportedWorkerSnapshotChildProcessesItemDrainRunning(
        started_at=_STARTED, deadline=_DEADLINE
    )
    assert _drain_clock(wire) == perennial.DrainClockRunning(started_at=_STARTED, deadline=_DEADLINE)


def test_a_drain_clock_that_the_wire_does_not_name_fails_loudly() -> None:
    unknown: Any = object()
    with pytest.raises(AssertionError):
        _drain_clock(unknown)


def test_a_child_process_fact_carries_its_drain_clock() -> None:
    fact = perennial.ChildProcessFacts(
        pid=7,
        execution=perennial.ExecutionKind.ISOLATED,
        state='DRAINING',
        occupants=1,
        stuck=1,
        drain=perennial.DrainClockRunning(started_at=_STARTED, deadline=_DEADLINE),
    )
    assert fact.drain == perennial.DrainClockRunning(started_at=_STARTED, deadline=_DEADLINE)
