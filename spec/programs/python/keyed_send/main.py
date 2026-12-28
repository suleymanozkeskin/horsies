"""Keyed send with one-shot lost-reply repair and bounded wait."""

import asyncio
from datetime import timedelta

from perennial import (
    AlreadySent,
    AsyncPerennial,
    BuiltInFailure,
    Cancelled,
    Completed,
    DeadlinePassed,
    Err,
    FailedOutcomeReturned,
    KeyConflict,
    MaybeKeyedSent,
    NotCompleted,
    NotRead,
    NotSent,
    Ok,
    Once,
    Sent,
    StillOpen,
    TaskRunRef,
)
from perennial.sets import KeyedSendOutcome

from .app import build_sender_app
from .domain import ReportFormat, ReportInput, ReportReady
from .tasks import SourceUnavailable, generate_report

WAIT_LIMIT = timedelta(seconds=30)

type ReportRun = TaskRunRef[ReportInput, ReportReady, SourceUnavailable]


def run_of_send(outcome: KeyedSendOutcome[ReportRun], key_text: str, step: str) -> ReportRun:
    """The run that a keyed send names, or the exit that says why it names none. `step` is "send" or "repair"."""
    match outcome:
        case AlreadySent(run):
            print(f"{step}: replayed existing run {run.id.to_text()} for key {key_text}")
            return run
        case Sent(run):
            return run
        case KeyConflict(first_run):
            raise SystemExit(f"{step}: key conflict for {key_text}: already used by run {first_run.id.to_text()}")
        case NotSent(reason):
            raise SystemExit(f"{step} refused ({reason.code}, retry {reason.retry}): {reason.detail}")
        case MaybeKeyedSent() as maybe:
            raise SystemExit(f"{step} reply lost ({maybe.reason.code}): run {maybe.run.id.to_text()} may exist")


async def send_report(app: AsyncPerennial, request: ReportInput) -> ReportRun:
    """Sends with the key `report-<id>`. A lost reply is repaired once: a keyed write is repaired by the same call."""
    key_text = f"report-{request.report_id}"
    key = Once(key_text, keep=timedelta(days=1))
    first = await app.send_keyed(generate_report, request, key=key)
    match first:
        case MaybeKeyedSent():
            repair = await app.send_keyed(generate_report, request, key=key)
            return run_of_send(repair, key_text, "repair")
        case _:
            return run_of_send(first, key_text, "send")


async def wait_for_report(app: AsyncPerennial, run: ReportRun) -> None:
    match await app.wait(run, max_wait=WAIT_LIMIT):
        case Completed(report):
            print(f"report ready: {report.download_url}")
        case SourceUnavailable(source_code=source_code):
            raise SystemExit(f"report failed: SOURCE_UNAVAILABLE ({source_code})")
        case NotCompleted(BuiltInFailure(code=code, detail=detail)):
            raise SystemExit(f"report failed ({code}): {detail}")
        case StillOpen(state):
            raise SystemExit(f"wait timed out for {run.id.to_text()}; state={state}")
        case NotCompleted(Cancelled(code=code)):
            raise SystemExit(f"report cancelled: {code}")
        case NotCompleted(DeadlinePassed(code=code)):
            raise SystemExit(f"report deadline passed: {code}")
        case NotCompleted(FailedOutcomeReturned(code=code)):
            raise SystemExit(f"report failed: the body returned a failed outcome ({code})")
        case NotRead(reason):
            raise SystemExit(f"wait refused ({reason.code}, retry {reason.retry}): {reason.detail}")


async def request_report(app: AsyncPerennial, request: ReportInput) -> None:
    run = await send_report(app, request)
    await wait_for_report(app, run)


async def main() -> None:
    request = ReportInput(report_id="q4-2026", report_format=ReportFormat.PDF)
    match build_sender_app():
        case Ok(app):
            async with app:
                await request_report(app, request)
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


if __name__ == "__main__":
    asyncio.run(main())
