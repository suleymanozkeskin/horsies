"""Caller for graph_fanout: start process_batch with a file list, wait at most 60 s, print summary or failure."""

import asyncio
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Cancelled,
    Completed,
    DeadlinePassed,
    EndJoinNotMet,
    Err,
    FailedOutcomeReturned,
    GraphRunRef,
    MaybeStarted,
    NotCompleted,
    NotRead,
    NotStarted,
    Ok,
    Reason,
    Started,
    StillOpen,
    BuiltInFailure,
)
from perennial.sets import RepeatStartOutcome, StartOutcome

from .app import build_caller_app
from .domain import BatchInput, BatchSummary
from .workflow import process_batch

WAIT_LIMIT = timedelta(seconds=60)

type BatchRun = GraphRunRef[BatchInput, BatchSummary]


def reason_text(reason: Reason) -> str:
    return f"{reason.code}, retry {reason.retry}: {reason.detail}"


def run_of_start(outcome: StartOutcome[BatchRun] | RepeatStartOutcome[BatchRun], step: str) -> BatchRun:
    """The run that a start names, or the exit that says why it names none. `step` is "start" or "repair"."""
    match outcome:
        case Started(run):
            return run
        case NotStarted(reason):
            raise SystemExit(f"{step} refused ({reason_text(reason)})")
        case MaybeStarted() as maybe:
            raise SystemExit(f"{step} reply lost ({maybe.reason.code}): run {maybe.run.id.to_text()} may exist")


async def start_batch(app: AsyncPerennial, batch: BatchInput) -> BatchRun:
    """Starts the batch. A lost reply of a start with no key is repaired once with `repeat`: the same run id."""
    first = await app.start(process_batch, batch)
    match first:
        case MaybeStarted() as lost:
            return run_of_start(await app.repeat(lost), "repair")
        case _:
            return run_of_start(first, "start")


async def run_batch(app: AsyncPerennial, batch: BatchInput) -> None:
    run = await start_batch(app, batch)
    match await app.wait(run, max_wait=WAIT_LIMIT):
        case Completed(summary):
            print(
                f"batch summary: good={summary.good_files}, corrupt={summary.corrupt_files}, "
                f"unfinished={summary.unfinished_files}, total_bytes={summary.total_bytes}"
            )
        case NotCompleted(BuiltInFailure(code=code, detail=detail)):
            raise SystemExit(f"batch failed ({code}): {detail}")
        case NotCompleted(Cancelled(code=code)):
            raise SystemExit(f"batch cancelled: {code}")
        case NotCompleted(DeadlinePassed(code=code)):
            raise SystemExit(f"batch deadline passed: {code}")
        case NotCompleted(FailedOutcomeReturned(code=code)):
            raise SystemExit(f"batch failed: the body returned a failed outcome ({code})")
        case NotCompleted(EndJoinNotMet(not_completed=not_completed, total=total)):
            raise SystemExit(f"batch end join not met ({total} nodes): {', '.join(not_completed)}")
        case StillOpen(state):
            raise SystemExit(f"batch wait timed out for {run.id.to_text()}; state={state}")
        case NotRead(reason):
            raise SystemExit(f"batch wait refused ({reason_text(reason)})")


async def main() -> None:
    batch = BatchInput(file_names=("2026-12-01.csv", "2026-12-02.csv", "2026-12-03.csv"))
    match build_caller_app():
        case Ok(app):
            async with app:
                await run_batch(app, batch)
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


if __name__ == "__main__":
    asyncio.run(main())
