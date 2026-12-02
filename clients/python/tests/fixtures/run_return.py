"""The end of a run of the version-4 child, for tests that call
``_run_task_entry``.

``envelope_of`` and ``stop_reason_of`` read the end of a run. ``wire_of``
gives the version-1 wire tuple of that end, for tests that hand it to the
finalize of the Python worker parent (``task_finished_handle``); the core
worker reads the version-2 end itself.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Final, assert_never

from horsies import _core as core
from horsies.core.worker.run_return import (
    CoreStoppedBeforeStart,
    NotInWorkflow,
    ResultEnvelope,
    RunCancelled,
    RunReturn,
    SetRunning,
    StartedRunning,
    StopReason,
    StoppedBeforeRunning,
)

STARTED_AT: Final = datetime(2026, 11, 17, 10, 0, 1, 250000, tzinfo=UTC)
"""The time of the start write of the runs of the tests."""

STARTED: Final = StartedRunning(STARTED_AT, NotInWorkflow())
"""The start of the runs of the tests: a task that no workflow node links."""


def set_running(result: ResultEnvelope) -> SetRunning:
    """The return of a run that set its row RUNNING at ``STARTED_AT`` and
    ended with ``result``."""
    return SetRunning(result, STARTED_AT)

type WireResult = tuple[bool, str, str | None]
"""The version-1 wire tuple: whether a result envelope was produced, the
envelope, and the reason of a stop."""


def text_of_envelope(text: str | core.EncodedText) -> str:
    """The text of an envelope that the core holds in blocks, or as it is."""
    match text:
        case str():
            return text
        case core.EncodedText():
            return text.decoded_text()
        case _ as unreachable:
            assert_never(unreachable)


def envelope_of(returned: RunReturn) -> str:
    """The result envelope of a run that set its row RUNNING. A stop before
    running fails the test."""
    match returned:
        case SetRunning(result=ResultEnvelope(text=text)):
            return text_of_envelope(text)
        case StoppedBeforeRunning(reason=reason):
            raise AssertionError(f'the run stopped before running: {reason}')
        case CoreStoppedBeforeStart(stopped=stopped):
            raise AssertionError(f'the core of the child stopped before the run: {stopped}')
        case RunCancelled(body=body):
            raise AssertionError(f'an operator cancelled the run: {body.value}')
        case _ as unreachable:
            assert_never(unreachable)


def stop_reason_of(returned: RunReturn) -> StopReason:
    """The reason of a run that stopped before running. A start that the
    stopped core of the child refused goes out as ``OWNERSHIP_UNCONFIRMED``,
    as ``child_frames._run_end`` sends it. A run that set its row RUNNING
    fails the test."""
    match returned:
        case StoppedBeforeRunning(reason=reason):
            return reason
        case CoreStoppedBeforeStart():
            return 'OWNERSHIP_UNCONFIRMED'
        case SetRunning() | RunCancelled():
            raise AssertionError('the run set its row RUNNING')
        case _ as unreachable:
            assert_never(unreachable)


def _version_one_reason(reason: StopReason) -> str:
    match reason:
        case 'NODE_NOT_LINKED':
            return 'WORKFLOW_CHECK_FAILED'
        case (
            'CLAIM_LOST'
            | 'OWNERSHIP_UNCONFIRMED'
            | 'WORKFLOW_STOPPED'
            | 'TASK_EXPIRED'
            | 'ORPHAN_CANCELLED'
            | 'START_REFUSED'
        ):
            return reason
        case _ as unreachable:
            assert_never(unreachable)


def wire_of(returned: RunReturn) -> WireResult:
    """The version-1 wire tuple of the end of a run, as the Python parent's
    finalize reads it: ``(True, envelope, None)`` after the RUNNING update,
    ``(False, '', reason)`` for a stop before it."""
    match returned:
        case SetRunning(result=ResultEnvelope(text=text)):
            return (True, text_of_envelope(text), None)
        case StoppedBeforeRunning(reason=reason):
            return (False, '', _version_one_reason(reason))
        case CoreStoppedBeforeStart():
            return (False, '', _version_one_reason('OWNERSHIP_UNCONFIRMED'))
        case RunCancelled(body=body):
            raise AssertionError(
                f'an operator cancelled the run ({body.value}); version 1 has no such end',
            )
        case _ as unreachable:
            assert_never(unreachable)
