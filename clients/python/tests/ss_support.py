# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Helpers of the second-set behaviour tests: ids that no run has, and the reads that those tests repeat."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import perennial


def uuid7_born_at(born: datetime) -> uuid.UUID:
    """A version-7 uuid whose time part is `born` and whose other bits are random: an id that no run has."""
    millis = int(born.astimezone(timezone.utc).timestamp() * 1000)
    raw = bytearray(millis.to_bytes(6, 'big') + uuid.uuid4().bytes[:10])
    raw[6] = (raw[6] & 0x0F) | 0x70
    raw[8] = (raw[8] & 0x3F) | 0x80
    return uuid.UUID(bytes=bytes(raw))


def unknown_workflow_run_ref(born: datetime | None = None) -> perennial.GraphRunRef[perennial.EncodedValue, perennial.EncodedValue]:
    """A graph run ref of an id that no run has. The default time is two days ago: the id range is closed."""
    from datetime import timedelta

    when = born if born is not None else datetime.now(timezone.utc) - timedelta(days=2)
    return perennial.GraphRunRef.of_id(perennial.WorkflowRunId._from_uuid(uuid7_born_at(when)))


def unknown_task_run_ref(
    born: datetime,
) -> perennial.TaskRunRef[perennial.EncodedValue, perennial.EncodedValue, perennial.EncodedError]:
    """A task run ref of an id that no run has, made at `born`."""
    return perennial.TaskRunRef.of_id(perennial.TaskRunId._from_uuid(uuid7_born_at(born)))


def uuid_of(run: perennial.AnyRunRef | perennial.TaskRunId | perennial.WorkflowRunId) -> uuid.UUID:
    """The uuid of a run ref or of a run id (a test reads its rows in the test database with it)."""
    run_id = run if isinstance(run, perennial.TaskRunId | perennial.WorkflowRunId) else run.id
    value = run_id._uuid
    assert isinstance(value, uuid.UUID), value
    return value
