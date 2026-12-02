"""The command ``horsies upgrade``: advance the release line of the app's
database to the line of this build.

- Run it once per contract change, before the workers of the new build start
  (for example as a pre-upgrade job). Workers of the older line drain and exit
  with code 82; the command waits for them, runs the migrations and settles.
- The run is the core operation ``PostgresBroker::upgrade`` on a core handle
  of its own; the text of its report is the core's, which the Rust CLI prints
  too.
- ``SIGINT`` and ``SIGTERM`` cancel the run at its next safe point; the report
  names what stays, and a rerun continues.
- ``horsies upgrade --withdraw`` withdraws an advance request that no running
  ``horsies upgrade`` holds, at once (the core operation
  ``PostgresBroker::withdraw_advance``): the database stays at its settled
  line, and the workers of that line start again. It never withdraws a held
  request, nor one whose migrations started. Without it, a worker of the older
  line that restarts with backoff withdraws a request that no run has held for
  the abandonment grace (10 minutes).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import assert_never

from horsies._core import (
    CoreCallTimedOut,
    CoreError,
    RuntimeStartFailed,
    TooManyPendingCalls,
    UpgradeDone,
    UpgradeRefused,
)
from horsies.core.installation import close_handle, observe_only_handle
from horsies.core.models.broker import PostgresConfig
from horsies.core.types.core_failure import CoreCallRefusal, call_refusal_or_raise

type UpgradeEnd = UpgradeDone | UpgradeRefused | CoreCallRefusal
"""The end of one run: the database is at this build's line
(``UpgradeDone``), the run did not settle it (``UpgradeRefused``, whose text
names what stays), or the core could not run the call (``CoreCallRefusal``)."""


@dataclass(frozen=True, slots=True)
class UpgradeExit:
    """The text of a run, where it goes, and the exit status."""

    text: str
    to_stderr: bool
    status: int


def upgrade_database(database: PostgresConfig) -> UpgradeEnd:
    """Run ``horsies upgrade`` on ``database`` on a core handle of its own,
    which it closes at the end.

    Raises:
        ForkedAfterCoreStart, CoreStopped: a state of the process
            (``call_refusal_or_raise``).
    """
    handle = observe_only_handle(database)
    try:
        return handle.upgrade()
    except CoreError as exc:
        return call_refusal_or_raise(exc)
    finally:
        close_handle(handle, 'upgrade')


def withdraw_advance(database: PostgresConfig) -> UpgradeEnd:
    """Run ``horsies upgrade --withdraw`` on ``database`` on a core handle of
    its own, which it closes at the end: ``UpgradeDone`` (outcome
    ``WITHDRAWN``) or ``UpgradeRefused`` with the core's report.

    Raises:
        ForkedAfterCoreStart, CoreStopped: a state of the process
            (``call_refusal_or_raise``).
    """
    handle = observe_only_handle(database)
    try:
        return handle.withdraw_advance()
    except CoreError as exc:
        return call_refusal_or_raise(exc)
    finally:
        close_handle(handle, 'upgrade --withdraw')


def upgrade_exit(end: UpgradeEnd) -> UpgradeExit:
    """The text, the stream and the exit status of ``end``. Pure."""
    match end:
        case UpgradeDone(text=text):
            return UpgradeExit(text=text, to_stderr=False, status=0)
        case UpgradeRefused(text=text):
            return UpgradeExit(text=text, to_stderr=True, status=1)
        case TooManyPendingCalls() | CoreCallTimedOut() | RuntimeStartFailed():
            return UpgradeExit(
                text=f'horsies upgrade: CORE_CALL_REFUSED: {end}',
                to_stderr=True,
                status=1,
            )
        case _ as unreachable:
            assert_never(unreachable)


def left_exit() -> UpgradeExit:
    """The text and the exit status of a run that a second signal left: the
    process ends, and with it the run and its session. Pure."""
    return UpgradeExit(
        text=(
            'horsies upgrade: LEFT: a second signal left the run, which ends with this '
            'process; run horsies upgrade again: a rerun continues from the stored state'
        ),
        to_stderr=True,
        status=1,
    )
