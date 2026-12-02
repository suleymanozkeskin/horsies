"""The verifier of a release-line row: run as a child process with the build
of the database's line, because a build of another line is refused by the
database (``python -m faults.tier1.harness.release_line_verify <request> <report>``).

It waits (bounded) until every task of the request is terminal, runs the
shared invariants 1-4 and 6 (``check_all_invariants``; invariant 5, the exit
codes, runs in the runner), reads each task through ``horsies.monitoring``
(its attempts and the claim of its last attempt) and lists every task of the
row's task name with its claiming worker. It writes one JSON report
(``VerifyReport``):

- exit 0: the report holds the reads;
- exit 1: an operational error (a database or monitoring read failed, a
  timeout, an I/O error), written as the report's ``error``;
- exit ``VERIFIER_DEFECT_EXIT_CODE`` with no report: any other exception, a
  defect of the harness; ``run_verifier`` raises it as one.
"""

from __future__ import annotations

import asyncio
import sys
import time
import traceback
from pathlib import Path
from typing import Final, assert_never
from uuid import UUID

import psycopg

from horsies import Horsies, Ok, Succeeded, is_ok
from horsies.monitoring import (
    AttemptPhasesCapturedInfo,
    AttemptPhasesNotCapturedInfo,
    TaskDetail,
)

from faults.tier1.app.release_line_app import build_release_line_app, register_release_line_tasks
from faults.tier1.harness.invariants import HarnessCheckError, check_all_invariants
from faults.tier1.harness.public_api import (
    TERMINAL_TASK_STATUSES,
    MonitoringReadError,
    list_task_summaries_by_name,
    read_task_detail,
    task_attempt_started_epoch,
    task_terminal_epoch,
)
from faults.tier1.harness.release_line import (
    VERIFIER_DEFECT_EXIT_CODE,
    VerifiedTask,
    VerifyReport,
    VerifyRequest,
)

TERMINAL_POLL_S: Final = 0.5
USAGE_EXIT_CODE: Final = 2
OPERATIONAL_ERROR_EXIT_CODE: Final = 1
# The operational errors of the verifier: written as the report's error.
_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    psycopg.Error,
    OSError,
    TimeoutError,
    MonitoringReadError,
    HarnessCheckError,
)


def _last_claimed_at(detail: TaskDetail) -> float | None:
    """The claim of the task's last attempt (PostgreSQL clock); ``None`` when
    it has no attempt or its phases were not captured."""
    if not detail.attempts:
        return None
    last = max(detail.attempts, key=lambda attempt: attempt.attempt)
    match last.phases:
        case AttemptPhasesCapturedInfo(claimed_at=claimed_at):
            return claimed_at.timestamp()
        case AttemptPhasesNotCapturedInfo():
            return None
        case _ as unreachable:
            assert_never(unreachable)


def _verified(
    task_id: str,
    detail: TaskDetail | None,
    *,
    result_value: str | None,
    worker_id: str | None,
) -> VerifiedTask:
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
            claimed_at=None,
            worker_id=worker_id,
        )
    return VerifiedTask(
        task_id=task_id,
        found=True,
        status=detail.task_row.status,
        error_code=detail.task_row.error_code,
        attempts=len(detail.attempts),
        first_started_at=task_attempt_started_epoch(detail, attempt=1),
        terminal_at=task_terminal_epoch(detail),
        result_value=result_value,
        claimed_at=_last_claimed_at(detail),
        worker_id=worker_id,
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
        summaries = await list_task_summaries_by_name(app, task_name=request.task_name)
        claimers = {str(row.task_id): row.worker_id for row in summaries}
        tasks: list[VerifiedTask] = []
        for task_id in request.task_ids:
            detail = await read_task_detail(app, UUID(task_id))
            completed = detail is not None and detail.task_row.status == 'COMPLETED'
            tasks.append(
                _verified(
                    task_id,
                    detail,
                    result_value=await _result_value(app, task_id) if completed else None,
                    worker_id=claimers.get(task_id),
                ),
            )
        return VerifyReport(
            invariant_violations=tuple(report.violations),
            tasks=tuple(tasks),
            listed_task_ids=tuple(sorted(claimers)),
            error=None,
        )
    finally:
        await app.get_broker().close_async()


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print('usage: release_line_verify <request.json> <report.json>', file=sys.stderr)
        return USAGE_EXIT_CODE
    request = VerifyRequest.from_json(Path(argv[1]).read_text(encoding='utf-8'))
    try:
        report = asyncio.run(_verify(request))
    except _OPERATIONAL_ERRORS as exc:
        report = VerifyReport(
            invariant_violations=(),
            tasks=(),
            listed_task_ids=(),
            error=f'{type(exc).__name__}: {exc}',
        )
    except Exception:  # a defect of the verifier's own logic: no report, its own exit code
        traceback.print_exc()
        return VERIFIER_DEFECT_EXIT_CODE
    Path(argv[2]).write_text(report.to_json(), encoding='utf-8')
    return 0 if report.error is None else OPERATIONAL_ERROR_EXIT_CODE


if __name__ == '__main__':
    sys.exit(main(sys.argv))
