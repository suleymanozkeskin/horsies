"""Horsies app and tasks of the release-line rows (L14, L29, L30, L32-L35).

- Each release-line row runs on a database of its own. A worker of a row
  runs ``horsies worker faults.tier1.app.release_line_app:app`` with the row's
  ``FAULT_DB_URL`` and ``FAULT_SESSION_DB_URL``; ``horsies upgrade`` runs on
  the same module. The runner builds its producer app for a row with
  ``build_release_line_app`` and ``register_release_line_tasks``.
- The same module runs in every build of a run (the build under test and the
  fault harness build variants of ``core/src/fault_harness_build.rs``), so the
  task signatures are one wire contract across the release lines.
- The task bodies are module-level functions: a worker child imports this
  module and finds them by task name.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Final

from horsies import Execution, Horsies, Ok, Result, TaskError
from horsies.core.task_decorator import TaskFunction

from faults.tier1.app.config import build_app_config

WORK_TASK_NAME: Final = 'fault_rl_work'
RESULT_PREFIX: Final = 'rl_ok:'
MAX_HOLD_MS: Final = 600_000


def expected_work_result(label: str) -> str:
    """The value that ``fault_rl_work`` returns for ``label``. Pure."""
    return f'{RESULT_PREFIX}{label}'


def _work_body(*, label: str, hold_ms: int) -> Result[str, TaskError]:
    """Hold for ``hold_ms`` (at most ``MAX_HOLD_MS``), then return the label."""
    time.sleep(min(max(hold_ms, 0), MAX_HOLD_MS) / 1_000.0)
    return Ok(expected_work_result(label))


@dataclass(frozen=True, slots=True)
class ReleaseLineTasks:
    """The tasks of the release-line rows on one app."""

    work: TaskFunction[..., str, str]


def register_release_line_tasks(app: Horsies) -> ReleaseLineTasks:
    """Register the release-line tasks on ``app``."""
    work = app.task(name=WORK_TASK_NAME, execution=Execution.ISOLATED)(_work_body)
    return ReleaseLineTasks(work=work)


def build_release_line_app(
    *,
    db_url: str | None = None,
    session_db_url: str | None = None,
    pool_size: int = 5,
    max_overflow: int = 5,
) -> Horsies:
    """An app on ``db_url`` (default: ``FAULT_DB_URL``) with the profile of
    ``FAULT_PROFILE``. It does not connect."""
    return Horsies(
        build_app_config(
            db_url=db_url,
            session_db_url=session_db_url,
            pool_size=pool_size,
            max_overflow=max_overflow,
        ),
    )


app = build_release_line_app()
tasks = register_release_line_tasks(app)
