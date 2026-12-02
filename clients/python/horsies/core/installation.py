"""The installation id of the app's database: the line of ``check --live``
and the command ``horsies installation reset``.

- Two databases restored from one dump share the installation id. The
  operator resets the id of the copy, before any process of the copy
  starts.
- The reset names the id that the database stores now (``check --live``
  prints it). A database that stores another id is not changed, so a repeat
  of the same command changes nothing.
- The reset runs on a core handle of its own with the schema mode
  ``OBSERVE_ONLY``: no schema step, no client family check. It writes only
  the installation row.
- A running process keeps the id it read until a send in a caller's
  transaction finds the new id (the handle then reads its id again), or
  until it restarts.

The Rust client prints the same texts (``horsies::cli``).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import assert_never

from horsies._catalog.manifest import dump_producer_manifest
from horsies._core import (
    CoreCallTimedOut,
    CoreError,
    CoreHandle,
    InstallationCurrentDiffers,
    InstallationNotRecorded,
    InstallationQueryFailed,
    InstallationRecorded,
    InstallationReset,
    InstallationResetOutcomeUnknown,
    NoInstallationTable,
    RuntimeStartFailed,
    TooManyPendingCalls,
)
from horsies.core.logging import get_logger
from horsies.core.manifest import to_producer_manifest
from horsies.core.models.app_database import NO_APP_DATABASES
from horsies.core.models.broker import PostgresConfig
from horsies.core.types.core_failure import CoreCallRefusal, call_refusal_or_raise

type RecordedInstallation = (
    InstallationRecorded | InstallationNotRecorded | NoInstallationTable
)
"""What a database records as its installation id: the id, no row
(``InstallationNotRecorded``), or no installation table
(``NoInstallationTable``: the schema is not installed, or it is older than
this build)."""

type ResetOutcome = (
    InstallationReset
    | InstallationCurrentDiffers
    | InstallationNotRecorded
    | NoInstallationTable
    | InstallationQueryFailed
    | InstallationResetOutcomeUnknown
    | CoreCallRefusal
)
"""The answer of one reset: a new id, another stored id, no row, no table,
a connect or statement with no answer (``InstallationQueryFailed``: nothing
was written), a statement that was sent and whose answer is lost
(``InstallationResetOutcomeUnknown``: the new id may have been committed), or
a core that could not run the call (``CoreCallRefusal``; the reset may have
run when the call timed out)."""

_NO_ROW_TEXT = 'not recorded (horsies_installation holds no row)'

_NO_TABLE_TEXT = (
    'none (no horsies_installation table: the schema is not installed, '
    'or it is older than this build)'
)

def read_again_line(current: uuid.UUID) -> str:
    """The line after a reset of ``current`` whose outcome is not known. Pure."""
    return (
        '  the reset may have been written; run check --live: if it prints an id '
        f'other than {current}, the reset happened'
    )


@dataclass(frozen=True, slots=True)
class ResetDone:
    """The database stores a new id: the text for stdout, exit status 0."""

    text: str


@dataclass(frozen=True, slots=True)
class ResetRefused:
    """Nothing was changed, or the outcome is not known: the text for
    stderr, exit status 1."""

    text: str


def observe_only_handle(database: PostgresConfig) -> CoreHandle:
    """A producer core handle of ``database`` with the schema mode
    ``OBSERVE_ONLY``: no schema step, whatever the schema mode of the app.
    Starts nothing: the first call connects."""
    return CoreHandle(
        dump_producer_manifest(
            to_producer_manifest(
                database,
                schema='OBSERVE_ONLY',
                app_databases=NO_APP_DATABASES,
            ),
        ),
        pool_profile='PRODUCER',
    )


def installation_line(installation: RecordedInstallation) -> str:
    """The line ``installation id: <value>`` of the success text of
    ``check --live``. Pure."""
    match installation:
        case InstallationRecorded(installation_id=installation_id):
            value = str(installation_id)
        case InstallationNotRecorded():
            value = _NO_ROW_TEXT
        case NoInstallationTable():
            value = _NO_TABLE_TEXT
        case _ as unreachable:
            assert_never(unreachable)
    return f'  installation id: {value}'


def reset_installation(database: PostgresConfig, current: uuid.UUID) -> ResetOutcome:
    """Reset the installation id of ``database`` from ``current`` on a core
    handle of its own, which it closes at the end. Writes only the
    installation row.

    Raises:
        ForkedAfterCoreStart, CoreStopped: a state of the process
            (``call_refusal_or_raise``).
    """
    handle = observe_only_handle(database)
    try:
        return handle.reset_installation(current)
    except CoreError as exc:
        return call_refusal_or_raise(exc)
    finally:
        close_handle(handle, 'installation reset')


def close_handle(handle: CoreHandle, command: str) -> None:
    """Close ``handle``, the core handle of the CLI command ``command``. A
    core that cannot run the close is logged: the command's answer stands.
    Raises ``ForkedAfterCoreStart`` and ``CoreStopped``."""
    try:
        _ = handle.close()
    except CoreError as exc:
        get_logger('cli').warning(
            'the core handle of the %s did not close: %s',
            command,
            call_refusal_or_raise(exc),
        )


def reset_report(current: uuid.UUID, outcome: ResetOutcome) -> ResetDone | ResetRefused:
    """The text and the exit status of a reset of ``current``. Pure."""
    match outcome:
        case InstallationReset(previous=previous, current=new):
            return ResetDone(
                f'installation id reset: {previous} -> {new}\n'
                "  a process that read the installation id keeps it until a send in a caller's "
                'transaction finds the new id'
            )
        case InstallationCurrentDiffers(stored=stored):
            return ResetRefused(
                f'error: the database stores the installation id {stored}, '
                f'not {current}; nothing was changed'
            )
        case InstallationNotRecorded():
            return ResetRefused(
                'error: horsies_installation holds no row; nothing was changed'
            )
        case NoInstallationTable():
            return ResetRefused(
                'error: no horsies_installation table: the schema is not installed, '
                'or it is older than this build; nothing was changed'
            )
        case InstallationQueryFailed(message=message):
            return ResetRefused(
                f'error: the installation id reset failed: {message}; '
                'nothing was changed'
            )
        case InstallationResetOutcomeUnknown(message=message):
            return ResetRefused(_outcome_unknown_text(current, message))
        case TooManyPendingCalls() | RuntimeStartFailed():
            return ResetRefused(
                f'error: the installation id reset did not run: {outcome}; '
                'nothing was changed'
            )
        case CoreCallTimedOut():
            return ResetRefused(_outcome_unknown_text(current, str(outcome)))
        case _ as unreachable:
            assert_never(unreachable)


def _outcome_unknown_text(current: uuid.UUID, cause: str) -> str:
    """The refusal text of a reset with an unknown outcome. Pure."""
    return (
        f'error: the installation id reset has an unknown outcome: {cause}\n'
        f'{read_again_line(current)}'
    )
