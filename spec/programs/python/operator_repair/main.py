"""Operator tool: inspect quarantined runs of one workflow name and unblock or move them."""

import asyncio
import sys

from perennial import (
    AsyncPerennial,
    DurableRunRef,
    EncodedWorkflowRunRef,
    Err,
    Found,
    GraphRunRef,
    NotRead,
    Ok,
    Quarantine,
    QuarantineReason,
    RunEnded,
    RunFilter,
    RunForm,
    RunSummary,
    WorkflowRunId,
    WorkflowRunOpen,
    WorkflowRunPaused,
    WorkflowRunQuarantined,
    WorkflowRunQuarantinedWhilePaused,
    WorkflowRunState,
    WorkflowRunSummary,
)

from .app import build_operator_app
from .commands import move_run_to_v2, unblock_run
from .domain import RepairAction, RunRepairReport


def current_quarantine(status: WorkflowRunState) -> Quarantine | None:
    """The quarantine of a workflow run in a quarantined state; None when the run is not quarantined."""
    match status:
        case WorkflowRunQuarantined(quarantine=quarantine) | WorkflowRunQuarantinedWhilePaused(quarantine=quarantine):
            return quarantine
        case WorkflowRunOpen() | WorkflowRunPaused() | RunEnded():
            return None

MAX_RUNS = 100


async def list_quarantined_for_workflow(app: AsyncPerennial, workflow_name: str) -> list[RunSummary]:
    """At most MAX_RUNS runs of all versions of the workflow, from one page."""
    match await app.ops.database_time():
        case Found(snapshot_time):
            pass
        case NotRead(reason):
            raise SystemExit(f"database time not read ({reason.code}, retry {reason.retry}): {reason.detail}")

    run_filter = RunFilter.quarantined_workflow_runs(workflow=workflow_name, before=snapshot_time)
    match await app.ops.list_runs(run_filter, page_size=MAX_RUNS):
        case Found(page):
            return list(page.items)
        case NotRead(reason):
            raise SystemExit(f"list_runs refused ({reason.code}, retry {reason.retry}): {reason.detail}")


async def repair_run(app: AsyncPerennial, run: EncodedWorkflowRunRef, quarantine: Quarantine) -> RunRepairReport:
    """The repair that the quarantine reason calls for. Any other reason is left alone."""
    run_text = run.id.to_text()
    match quarantine.reason:
        case QuarantineReason.WORKFLOW_CODE_RAISED:
            return await unblock_run(app, run, quarantine.id)
        case QuarantineReason.STEP_INPUT_CHANGED:
            match run:
                case DurableRunRef():
                    return await move_run_to_v2(app, run)
                case GraphRunRef():
                    # A graph run has no version move: its type takes none.
                    return RunRepairReport(run_text, RepairAction.LEFT_ALONE, "a graph run has no version move")
        case other_reason:
            # The other quarantine reasons are one case on purpose; the spec leaves them alone.
            print(f"leaving {run_text} alone: {other_reason}")
            return RunRepairReport(run_text, RepairAction.LEFT_ALONE, f"left alone ({other_reason})")


async def repair_workflow(app: AsyncPerennial, workflow_name: str) -> None:
    reports: list[RunRepairReport] = []
    for summary in await list_quarantined_for_workflow(app, workflow_name):
        # The list names the form of each run, so the tool makes the ref of that form from the id alone.
        run: EncodedWorkflowRunRef
        match (summary.form, summary.run_id):
            case (RunForm.DURABLE_FUNCTION, WorkflowRunId() as run_id):
                run = DurableRunRef.of_id(run_id)
            case (RunForm.GRAPH, WorkflowRunId() as run_id):
                run = GraphRunRef.of_id(run_id)
            case _:
                continue

        quarantine = current_quarantine(summary.state) if isinstance(summary, WorkflowRunSummary) else None
        if quarantine is None:
            print(f"run={run_id.to_text()} state={summary.state} quarantine=none")
            reports.append(RunRepairReport(run_id.to_text(), RepairAction.SKIPPED, "no quarantine record"))
            continue

        print(
            f"run={run_id.to_text()} state={summary.state} "
            f"quarantine_id={quarantine.id.to_text()} reason={quarantine.reason}"
        )
        reports.append(await repair_run(app, run, quarantine))

    for report in reports:
        print(f"{report.run_id}: {report.action.value} ({report.detail})")


async def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("usage: operator_repair <workflow_name>")
    workflow_name = sys.argv[1]
    match build_operator_app():
        case Ok(app):
            async with app:
                await repair_workflow(app, workflow_name)
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


if __name__ == "__main__":
    asyncio.run(main())
