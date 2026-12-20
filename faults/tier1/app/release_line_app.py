"""Redesigned Horsies app and task of the release-line row fixtures."""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies

from faults.tier1.app.config import build_app_config

WORK_TASK_NAME: Final = 'fault_rl_work'
RESULT_PREFIX: Final = 'rl_ok:'
MAX_HOLD_MS: Final = 600_000


def expected_work_result(label: str) -> str:
    """The value that ``fault_rl_work`` returns for ``label``. Pure."""
    return f'{RESULT_PREFIX}{label}'


@horsies.task(
    WORK_TASK_NAME,
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(minutes=10),
)
def fault_rl_work(attempt: horsies.Attempt, payload: dict[str, Any]) -> horsies.TaskResult[str]:
    """Hold for ``payload['hold_ms']`` and return the prefixed label."""
    _ = attempt
    label = str(payload.get('label', ''))
    raw_hold_ms = payload.get('hold_ms', 0)
    hold_ms = int(raw_hold_ms) if isinstance(raw_hold_ms, (int, float)) and not isinstance(raw_hold_ms, bool) else 0
    time.sleep(min(max(hold_ms, 0), MAX_HOLD_MS) / 1_000.0)
    return horsies.Ok(expected_work_result(label))


@dataclass(frozen=True, slots=True)
class ReleaseLineTasks:
    """The tasks of the release-line rows on one app."""

    work: horsies.Task[dict[str, Any], str, Any]


definitions = horsies.Definitions(tasks=(fault_rl_work,), workflows=())


def register_release_line_tasks(app: horsies.AsyncHorsies) -> ReleaseLineTasks:
    """Return the release-line task definitions already registered on ``app``."""
    _ = app
    return ReleaseLineTasks(work=fault_rl_work)


def build_release_line_app(
    *,
    db_url: str | None = None,
    session_db_url: str | None = None,
    pool_size: int = 5,
    max_overflow: int = 5,
) -> horsies.AsyncHorsies:
    """Build a redesigned app on ``db_url`` (default: ``FAULT_DB_URL``) without connecting."""
    cfg = build_app_config(
        db_url=db_url,
        session_db_url=session_db_url,
        pool_size=pool_size,
        max_overflow=max_overflow,
    )
    created = horsies.AsyncHorsies.create(
        definitions,
        database=cfg.database,
        telemetry=cfg.telemetry,
    )
    if not isinstance(created, horsies.Ok):
        raise RuntimeError(f'release-line app create refused: {created.error}')
    return created.value


app = build_release_line_app()
tasks = ReleaseLineTasks(work=fault_rl_work)
