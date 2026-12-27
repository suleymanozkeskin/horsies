from perennial import (
    AsyncPerennial,
    EndHookOf,
    Err,
    Found,
    NotRead,
    Ok,
    RerunOf,
    RunEnded,
    ScheduledFire,
    SentByCaller,
    SentByRun,
    TaskRunId,
    TaskRunRef,
    WorkflowRunId,
    WorkflowRunOpen,
    WorkflowRunPaused,
    WorkflowRunQuarantined,
    WorkflowRunQuarantinedWhilePaused,
    WorkflowRunState,
)

from .domain import LogRecordLink
from .inspector import resolve_workflow_run


def workflow_state_label(status: WorkflowRunState) -> str:
    """The state of a workflow run as text, for a reply or a log line."""
    match status:
        case WorkflowRunOpen(code=code) | WorkflowRunQuarantined(code=code):
            return code.value
        case WorkflowRunPaused():
            return "PAUSED"
        case WorkflowRunQuarantinedWhilePaused():
            return "QUARANTINED_WHILE_PAUSED"
        case RunEnded(end=end):
            return f"ENDED ({end.value})"


async def _link_workflow_run(app: AsyncPerennial, raw_id: str, wf_id: WorkflowRunId) -> LogRecordLink:
    match await resolve_workflow_run(app, wf_id):
        case Ok((_, wf_state)):
            origin = wf_state.origin
        case Err(refusal):
            return LogRecordLink(
                log_id=raw_id,
                workflow_run_id=wf_id.to_text(),
                step_number=None,
                task_run_id=None,
                note=f"state lookup refused: {refusal.code}",
            )
    match origin:
        case SentByRun(run_id=parent_run, step=step_no):
            match parent_run:
                case WorkflowRunId() as parent_id:
                    return LogRecordLink(
                        log_id=raw_id,
                        workflow_run_id=parent_id.to_text(),
                        step_number=step_no,
                        task_run_id=None,
                        note=f"child workflow {wf_id.to_text()} of parent step {step_no}",
                    )
                case TaskRunId() as parent_task_id:
                    return LogRecordLink(
                        log_id=raw_id,
                        workflow_run_id=wf_id.to_text(),
                        step_number=step_no,
                        task_run_id=parent_task_id.to_text(),
                        note="workflow started by task run",
                    )
        case EndHookOf(run_id=parent_id, step=step_no):
            return LogRecordLink(
                log_id=raw_id,
                workflow_run_id=parent_id.to_text(),
                step_number=step_no,
                task_run_id=None,
                note=f"end-hook workflow {wf_id.to_text()}",
            )
        case SentByCaller() | ScheduledFire() | RerunOf():
            return LogRecordLink(
                log_id=raw_id,
                workflow_run_id=wf_id.to_text(),
                step_number=None,
                task_run_id=None,
                note=f"root workflow run ({workflow_state_label(wf_state.state)})",
            )


async def _link_task_run(app: AsyncPerennial, raw_id: str, task_id: TaskRunId) -> LogRecordLink:
    match await app.state(TaskRunRef.of_id(task_id)):
        case Found(task_state):
            pass
        case NotRead(reason):
            return LogRecordLink(
                log_id=raw_id,
                workflow_run_id=None,
                step_number=None,
                task_run_id=task_id.to_text(),
                note=f"task state refused: {reason.code.value}",
            )
    match task_state.origin:
        case SentByRun(run_id=parent_run, step=step_no):
            match parent_run:
                case WorkflowRunId() as parent_wf_id:
                    return LogRecordLink(
                        log_id=raw_id,
                        workflow_run_id=parent_wf_id.to_text(),
                        step_number=step_no,
                        task_run_id=task_id.to_text(),
                        note=f"task {task_state.task_name} ran step {step_no}",
                    )
                case TaskRunId() as parent_task_id:
                    return LogRecordLink(
                        log_id=raw_id,
                        workflow_run_id=None,
                        step_number=step_no,
                        task_run_id=task_id.to_text(),
                        note=f"sent by task {parent_task_id.to_text()}",
                    )
        case EndHookOf(run_id=parent_wf_id, step=step_no):
            return LogRecordLink(
                log_id=raw_id,
                workflow_run_id=parent_wf_id.to_text(),
                step_number=step_no,
                task_run_id=task_id.to_text(),
                note=f"end-hook task {task_state.task_name}",
            )
        case RerunOf(source=source_id):
            return LogRecordLink(
                log_id=raw_id,
                workflow_run_id=None,
                step_number=None,
                task_run_id=task_id.to_text(),
                note=f"rerun of {source_id.to_text()}",
            )
        case SentByCaller() | ScheduledFire():
            return LogRecordLink(
                log_id=raw_id,
                workflow_run_id=None,
                step_number=None,
                task_run_id=task_id.to_text(),
                note=f"standalone task {task_state.task_name}",
            )


async def locate_from_log_line(app: AsyncPerennial, raw_id: str) -> LogRecordLink:
    match WorkflowRunId.parse(raw_id):
        case Ok(wf_id):
            return await _link_workflow_run(app, raw_id, wf_id)
        case Err():
            pass  # not a workflow run id: try a task run id
    match TaskRunId.parse(raw_id):
        case Ok(task_id):
            return await _link_task_run(app, raw_id, task_id)
        case Err(error):
            return LogRecordLink(
                log_id=raw_id,
                workflow_run_id=None,
                step_number=None,
                task_run_id=None,
                note=f"unrecognized id ({error.code.value}): {error.detail}",
            )
