"""The generate_report task, its queue and its declared error."""

from datetime import timedelta

import perennial
from perennial import (
    PROCESS_LOSS_CODES,
    AsyncAttempt,
    Err,
    Execution,
    Ok,
    Queue,
    Retention,
    Retry,
    TaskResult,
)

from .clients import report_store
from .domain import ReportInput, ReportReady

REPORTS = Queue("reports", priority=1)


class SourceUnavailable(perennial.Error, code="SOURCE_UNAVAILABLE"):
    source_code: str


@perennial.task(
    "generate_report",
    execution=Execution.SHARED,
    timeout=timedelta(minutes=2),
    queue=REPORTS,
    retry=Retry.exponential(
        max_attempts=4,
        base=timedelta(seconds=2),
        max_delay=timedelta(seconds=30),
        jitter_pct=20,
        on=(SourceUnavailable, *PROCESS_LOSS_CODES),
    ),
    retention=Retention.days(7),
    cancel_grace=timedelta(seconds=2),
)
async def generate_report(attempt: AsyncAttempt, input: ReportInput) -> TaskResult[ReportReady, SourceUnavailable]:
    outcome = await report_store.build_report(
        report_id=input.report_id,
        report_format=input.report_format,
        idempotency_key=attempt.operation_key,
    )
    if outcome.source_unavailable:
        return Err(SourceUnavailable(source_code=outcome.source_code))
    return Ok(ReportReady(download_url=outcome.download_url))
