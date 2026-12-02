"""The verifier of a release-line row: run as a child process with the build
of the database's line, because a build of another line is refused by the
database (``python -m faults.tier1.harness.release_line_verify <request> <report>``).

It waits (bounded) until every task of the request is terminal, runs the
shared invariants 1-4 and 6 (``check_all_invariants``; invariant 5, the exit
codes, runs in the runner), reads each task through ``horsies.monitoring``,
and lists every task of the row's task name. It writes one JSON report
(``VerifyReport``) and exits 0; an operational error is written as the
report's ``error`` and exits 1.
"""

from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path
from typing import Final
from uuid import UUID

from horsies import Horsies, Ok, Succeeded, is_ok
from horsies.monitoring import TaskDetail

from faults.tier1.app.release_line_app import build_release_line_app, register_release_line_tasks
from faults.tier1.harness.invariants import check_all_invariants
from faults.tier1.harness.public_api import (
    TERMINAL_TASK_STATUSES,
    list_task_ids_by_name,
    read_task_detail,
    task_attempt_started_epoch,
    task_terminal_epoch,
)
from faults.tier1.harness.release_line import VerifiedTask, VerifyReport, VerifyRequest

TERMINAL_POLL_S: Final = 0.5


def _verified(task_id: str, detail: TaskDetail | None) -> VerifiedTask:
    if detail is None:
        return VerifiedTask(
            task_id=task_id,
            found=False,
            status=None,
            error_code=None,
            attempts=0,
            first_started_at=None,
            terminal_at=None,
            result_value=None,
        )
    return VerifiedTask(
        task_id=task_id,
        found=True,
        status=detail.task_row.status,
        error_code=detail.task_row.error_code,
        attempts=len(detail.attempts),
        first_started_at=task_attempt_started_epoch(detail, attempt=1),
        terminal_at=task_terminal_epoch(detail),
        result_value=None,
    )


async def _wait_terminal(app: Horsies, task_ids: tuple[str, ...], timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    pending = set(task_ids)
    while pending and time.monotonic() < deadline:
        for task_id in sorted(pending):
            detail = await read_task_detail(app, UUID(task_id))
            if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                pending.discard(task_id)
        if pending:
            await asyncio.sleep(TERMINAL_POLL_S)


async def _result_value(app: Horsies, task_id: str) -> str | None:
    """The stored result of a completed task as text (public ``get_result_async``)."""
    read = await app.get_result_async(UUID(task_id), wait_ms=0)
    match read:
        case Ok(ok_value=Succeeded(value=value)):
            return str(value)
        case _:
            return None


async def _verify(request: VerifyRequest) -> VerifyReport:
    app = build_release_line_app(db_url=request.db_url, session_db_url=request.db_url)
    _ = register_release_line_tasks(app)
    try:
        install = await app.install_schema_async()
        if not is_ok(install):
            return VerifyReport(
                invariant_violations=(),
                tasks=(),
                listed_task_ids=(),
                error=f'install_schema_async refused: {install.err_value!r}',
            )
        await _wait_terminal(app, request.task_ids, request.wait_terminal_s)
        report = await check_all_invariants(
            app,
            request.db_url,
            expected_task_ids=list(request.task_ids),
        )
        tasks: list[VerifiedTask] = []
        for task_id in request.task_ids:
            detail = await read_task_detail(app, UUID(task_id))
            verified = _verified(task_id, detail)
            if verified.status == 'COMPLETED':
                verified = VerifiedTask(
                    task_id=verified.task_id,
                    found=verified.found,
                    status=verified.status,
                    error_code=verified.error_code,
                    attempts=verified.attempts,
                    first_started_at=verified.first_started_at,
                    terminal_at=verified.terminal_at,
                    result_value=await _result_value(app, task_id),
                )
            tasks.append(verified)
        listed = await list_task_ids_by_name(app, task_name=request.task_name)
        return VerifyReport(
            invariant_violations=tuple(report.violations),
            tasks=tuple(tasks),
            listed_task_ids=tuple(listed),
            error=None,
        )
    finally:
        await app.get_broker().close_async()


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print('usage: release_line_verify <request.json> <report.json>', file=sys.stderr)
        return 2
    request = VerifyRequest.from_json(Path(argv[1]).read_text(encoding='utf-8'))
    try:
        report = asyncio.run(_verify(request))
    except Exception as exc:  # an operational error of the verifier: reported, not raised
        report = VerifyReport(
            invariant_violations=(),
            tasks=(),
            listed_task_ids=(),
            error=f'{type(exc).__name__}: {exc}',
        )
    Path(argv[2]).write_text(report.to_json(), encoding='utf-8')
    return 0 if report.error is None else 1


if __name__ == '__main__':
    sys.exit(main(sys.argv))
