"""A send that the release line refused is its own send class.

The core maps a refusal of the write fence (``HR001``, ``55H02``), a
function that an advance dropped, and the check at the first operation to
``DatabaseReleaseLineNewer``, ``DatabaseReleaseLineSuperseded``,
``DatabaseReleaseLineNotYetAdvanced`` or, when the stored line records a
failed migration of the advance, ``DatabaseReleaseLineMigrationFailed``;
the send maps each to its ``TaskSend`` class with the task id and payload of
the send.
"""

from __future__ import annotations

from datetime import datetime, timezone
from uuid import UUID

import pytest

from horsies import (
    DatabaseReleaseLineMigrationFailed,
    DatabaseReleaseLineNewer,
    DatabaseReleaseLineNotYetAdvanced,
    DatabaseReleaseLineSuperseded,
    TaskSendErrorCode,
    TaskSendPayload,
    TaskSendReleaseLineMigrationFailed,
    TaskSendReleaseLineNewer,
    TaskSendReleaseLineNotYetAdvanced,
    TaskSendReleaseLineSuperseded,
)
from horsies.core.task_decorator import (
    _map_broker_err,  # pyright: ignore[reportPrivateUsage]
)

pytestmark = [pytest.mark.unit]

TASK_ID = UUID('0198c0de-0000-7000-8000-000000000042')


def _payload() -> TaskSendPayload:
    return TaskSendPayload(
        task_name='report',
        queue='default',
        priority=100,
        input_json=None,
        sent_at=datetime(2026, 12, 1, tzinfo=timezone.utc),
        good_until=None,
        enqueue_delay_seconds=None,
        task_options=None,
    )


def test_a_database_past_this_build_is_release_line_newer() -> None:
    payload = _payload()
    refused = DatabaseReleaseLineNewer(
        message='the database advanced',
        stored='release line 3',
        own_line=2,
    )

    sent = _map_broker_err(refused, TASK_ID, payload)

    assert sent == TaskSendReleaseLineNewer(
        task_id=TASK_ID,
        payload=payload,
        message='the database advanced',
        stored='release line 3',
        own_line=2,
    )
    assert isinstance(sent, TaskSendReleaseLineNewer)
    assert sent.stored == 'release line 3'
    assert sent.code is TaskSendErrorCode.RELEASE_LINE_NEWER
    assert sent.retryable is False


def test_an_advance_away_from_this_build_is_release_line_superseded() -> None:
    payload = _payload()
    refused = DatabaseReleaseLineSuperseded(
        message='an advance is migrating',
        own_line=2,
        to_line=3,
    )

    sent = _map_broker_err(refused, TASK_ID, payload)

    assert sent == TaskSendReleaseLineSuperseded(
        task_id=TASK_ID,
        payload=payload,
        message='an advance is migrating',
        own_line=2,
        to_line=3,
    )
    assert isinstance(sent, TaskSendReleaseLineSuperseded)
    assert sent.to_line == 3
    assert sent.code is TaskSendErrorCode.RELEASE_LINE_SUPERSEDED
    assert sent.retryable is False


def test_a_line_not_admitted_yet_is_release_line_not_yet_advanced() -> None:
    payload = _payload()
    refused = DatabaseReleaseLineNotYetAdvanced(
        message='not admitted yet',
        stored='release line 2, settled',
        own_line=3,
    )

    sent = _map_broker_err(refused, TASK_ID, payload)

    assert sent == TaskSendReleaseLineNotYetAdvanced(
        task_id=TASK_ID,
        payload=payload,
        message='not admitted yet',
        stored='release line 2, settled',
        own_line=3,
    )
    assert sent.code is TaskSendErrorCode.RELEASE_LINE_NOT_YET_ADVANCED
    assert sent.retryable is True


def test_a_recorded_migration_failure_is_release_line_migration_failed() -> None:
    payload = _payload()
    refused = DatabaseReleaseLineMigrationFailed(
        message='migration 1031 refused',
        from_line=2,
        to_line=3,
        own_line=3,
        version=1031,
        sqlstate='23505',
        failure='duplicate key value',
        failed_at='2026-12-02 08:30:00 UTC',
    )

    sent = _map_broker_err(refused, TASK_ID, payload)

    assert sent == TaskSendReleaseLineMigrationFailed(
        task_id=TASK_ID,
        payload=payload,
        message='migration 1031 refused',
        from_line=2,
        to_line=3,
        own_line=3,
        version=1031,
        sqlstate='23505',
        failure='duplicate key value',
        failed_at='2026-12-02 08:30:00 UTC',
    )
    assert sent.code is TaskSendErrorCode.RELEASE_LINE_MIGRATION_FAILED
    assert sent.retryable is False
