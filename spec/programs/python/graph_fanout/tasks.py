"""Tasks run by the nodes of process_batch: process_file and summarize."""

from datetime import timedelta

import perennial
from perennial import (
    PROCESS_LOSS_CODES,
    AsyncAttempt,
    Completed,
    Err,
    Execution,
    NodeNotEnded,
    NotCompleted,
    Ok,
    Retention,
    Retry,
    TaskResult,
)

from .clients import file_processor
from .domain import BatchSummary, ProcessFileInput
from .shared import FILES, FileCorrupt, SummarizeInput


@perennial.task(
    "process_file",
    execution=Execution.SHARED,
    timeout=timedelta(minutes=1),
    queue=FILES,
    retry=Retry.fixed(max_attempts=2, delay=timedelta(seconds=5), on=PROCESS_LOSS_CODES),
    retention=Retention.days(14),
    cancel_grace=timedelta(seconds=2),
)
async def process_file(attempt: AsyncAttempt, input: ProcessFileInput) -> TaskResult[int, FileCorrupt]:
    outcome = await file_processor.process(file_name=input.file_name)
    if outcome.corrupt:
        return Err(FileCorrupt(file_name=input.file_name, reason=outcome.reason))
    return Ok(outcome.byte_count)


@perennial.task(
    "summarize",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=FILES,
    retry=Retry.fixed(max_attempts=2, delay=timedelta(seconds=5), on=PROCESS_LOSS_CODES),
    retention=Retention.days(30),
    cancel_grace=timedelta(seconds=1),
)
async def summarize(attempt: AsyncAttempt, input: SummarizeInput) -> TaskResult[BatchSummary]:
    good_files = 0
    corrupt_files = 0
    unfinished_files = 0
    total_bytes = 0
    for outcome in input.outcomes:
        match outcome:
            case Completed(byte_count):
                good_files += 1
                total_bytes += byte_count
            case FileCorrupt():
                corrupt_files += 1
            case NotCompleted() | NodeNotEnded():  # a system failure, a cancel, a deadline, a skipped node or a node that had not ended
                unfinished_files += 1
    return Ok(
        BatchSummary(
            good_files=good_files,
            corrupt_files=corrupt_files,
            unfinished_files=unfinished_files,
            total_bytes=total_bytes,
        )
    )
