# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Helpers of the second-set behaviour tests: ids that no run has, and the reads that those tests repeat."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import horsies


def uuid7_born_at(born: datetime) -> uuid.UUID:
    """A version-7 uuid whose time part is `born` and whose other bits are random: an id that no run has."""
    millis = int(born.astimezone(timezone.utc).timestamp() * 1000)
    raw = bytearray(millis.to_bytes(6, 'big') + uuid.uuid4().bytes[:10])
    raw[6] = (raw[6] & 0x0F) | 0x70
    raw[8] = (raw[8] & 0x3F) | 0x80
    return uuid.UUID(bytes=bytes(raw))


def unknown_workflow_run_ref(born: datetime | None = None) -> horsies.GraphRunRef[horsies.EncodedValue, horsies.EncodedValue]:
    """A graph run ref of an id that no run has. The default time is two days ago: the id range is closed."""
    from datetime import timedelta

    when = born if born is not None else datetime.now(timezone.utc) - timedelta(days=2)
    return horsies.GraphRunRef.of_id(horsies.WorkflowRunId._from_uuid(uuid7_born_at(when)))


def unknown_task_run_ref(
    born: datetime,
) -> horsies.TaskRunRef[horsies.EncodedValue, horsies.EncodedValue, horsies.EncodedError]:
    """A task run ref of an id that no run has, made at `born`."""
    return horsies.TaskRunRef.of_id(horsies.TaskRunId._from_uuid(uuid7_born_at(born)))


def uuid_of(run: horsies.AnyRunRef | horsies.TaskRunId | horsies.WorkflowRunId) -> uuid.UUID:
    """The uuid of a run ref or of a run id (a test reads its rows in the test database with it)."""
    run_id = run if isinstance(run, horsies.TaskRunId | horsies.WorkflowRunId) else run.id
    value = run_id._uuid
    assert isinstance(value, uuid.UUID), value
    return value
