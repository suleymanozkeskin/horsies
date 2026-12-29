from dataclasses import dataclass
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    AttemptCancelled,
    AttemptCompleted,
    AttemptEnded,
    AttemptEndedByEngine,
    AttemptFailed,
    AttemptOpen,
    AttemptReleasedAtDrain,
    Completed,
    DeployCode,
    DeployError,
    DurableRunRef,
    EncodedError,
    EncodedValue,
    ErrorDataErased,
    Found,
    GraphRunRef,
    NotCompleted,
    NotRead,
    PageCursor,
    RunEndKind,
    StepEnded,
    StepHasNoRun,
    StepHasRun,
    StepOpen,
    StepKeptRunning,
    StepSkipped,
    StillOpen,
    TaskRunId,
    TaskRunRef,
    ValueErased,
    WorkflowRunId,
)

from .domain import FailedStepReport

TASK_OUTCOME_WAIT = timedelta(milliseconds=100)

# A workflow run of the form it has: `app.workflow_run(id)` finds it (see `resolve_workflow_run` in inspector.py).
type EncodedWorkflowRef = DurableRunRef[EncodedValue, EncodedValue, EncodedError] | GraphRunRef[
    EncodedValue, EncodedValue
]


def error_data_text(data: EncodedValue | ErrorDataErased | None) -> str:
    """The text of the data of a declared error: its encoded text, or why there is none."""
    match data:
        case EncodedValue(text=text):
            return text
        case ErrorDataErased():
            return "data erased by retention"
        case None:
            return "no data"


@dataclass(frozen=True)
class LastAttemptView:
    worker_id: str | None
    code: str
    detail: str


@dataclass(frozen=True)
class TaskEndView:
    """What the end of the task run says; `code` and `detail` are `None` when the run completed."""

    code: str | None
    detail: str
    readable: bool


async def _read_task_name(app: AsyncPerennial, task_ref: TaskRunRef[EncodedValue, EncodedValue, EncodedError]) -> str | None:
    match await app.state(task_ref):
        case Found(task_state):
            return task_state.task_name
        case NotRead():
            return None


async def _read_last_attempt(
    app: AsyncPerennial, task_ref: TaskRunRef[EncodedValue, EncodedValue, EncodedError]
) -> LastAttemptView:
    match await app.attempts(task_ref):
        case Found(attempts) if attempts:
            last = attempts[-1]
            worker_id = last.worker.to_text()
            match last:
                case AttemptOpen():
                    return LastAttemptView(worker_id, "IN_PROGRESS", "")
                case AttemptReleasedAtDrain(number=number, released_at=released_at):
                    # The worker drained and gave the run back: the body began and did not end. A worker claims
                    # attempt `number` again, so a ticket shows it as waiting, not as failed.
                    return LastAttemptView(
                        worker_id, "RELEASED_AT_DRAIN", f"attempt {number} released at {released_at.isoformat()}"
                    )
                case AttemptEnded(end=attempt_end):
                    match attempt_end:
                        case AttemptFailed(error=enc_err):
                            return LastAttemptView(worker_id, enc_err.code, error_data_text(enc_err.data))
                        case AttemptEndedByEngine(code=built_in, ended_by=ended_by):
                            return LastAttemptView(worker_id, built_in.value, f"ended by {ended_by.value}")
                        case AttemptCancelled(cause=cause):
                            return LastAttemptView(worker_id, "CANCELLED", cause.value)
                        case AttemptCompleted():
                            return LastAttemptView(worker_id, "COMPLETED", "")
        case Found() | NotRead():
            return LastAttemptView(None, "UNKNOWN", "")


async def _read_task_end(
    app: AsyncPerennial, task_ref: TaskRunRef[EncodedValue, EncodedValue, EncodedError]
) -> TaskEndView:
    match await app.wait(task_ref, max_wait=TASK_OUTCOME_WAIT):
        case Completed():
            return TaskEndView(code=None, detail="", readable=True)
        case EncodedError(code=code, data=data):
            return TaskEndView(code=code, detail=error_data_text(data), readable=True)
        case NotCompleted(reason):
            return TaskEndView(code=reason.code.value, detail=reason.detail or reason.code.value, readable=True)
        case StillOpen(state=state):
            return TaskEndView(code=f"STILL_{state.value}", detail="", readable=True)
        case NotRead(ValueErased()):
            return TaskEndView(code="VALUE_NOT_READABLE", detail="stored value was erased", readable=False)
        case NotRead(DeployError() as err):
            if err.code in (
                DeployCode.RUN_VALUE_UNREADABLE,
                DeployCode.RUN_ERROR_CODE_UNKNOWN,
                DeployCode.VALUE_CODEC_REFUSED,
            ):
                return TaskEndView(
                    code="VALUE_NOT_READABLE", detail=f"{err.code.value}: {err.detail}", readable=False
                )
            return TaskEndView(code=err.code.value, detail=err.detail, readable=True)
        case NotRead(reason):
            return TaskEndView(code=reason.code.value, detail=reason.detail, readable=True)


async def inspect_step_task(
    app: AsyncPerennial,
    *,
    step_number: int,
    node_id: str | None,
    step_kind: str,
    task_id: TaskRunId,
) -> FailedStepReport:
    task_ref = TaskRunRef.of_id(task_id)
    task_name = await _read_task_name(app, task_ref)
    attempt = await _read_last_attempt(app, task_ref)
    end = await _read_task_end(app, task_ref)
    # The end of the run is the later fact; a run that completed keeps the code of its last attempt.
    return FailedStepReport(
        step_number=step_number,
        node_id=node_id,
        step_kind=step_kind,
        task_run_id=task_id.to_text(),
        task_name=task_name,
        worker_id=attempt.worker_id,
        error_code=attempt.code if end.code is None else end.code,
        error_detail=attempt.detail if end.code is None else end.detail,
        error_readable=end.readable,
    )


def _report_of_non_task_step(
    *, number: int, node: str | None, kind: str, run: WorkflowRunId | None, code: str
) -> FailedStepReport:
    """A step with no task run: a child workflow run (`run` is its id), or a step that did not complete (`code` says how)."""
    if run is None:
        return FailedStepReport(
            step_number=number,
            node_id=node,
            step_kind=kind,
            task_run_id=None,
            task_name=None,
            worker_id=None,
            error_code=code,
            error_detail="non-task step did not complete",
            error_readable=True,
        )
    return FailedStepReport(
        step_number=number,
        node_id=node,
        step_kind=kind,
        task_run_id=run.to_text(),
        task_name=None,
        worker_id=None,
        error_code=f"CHILD_{code}",
        error_detail="inspect child workflow run id for nested steps",
        error_readable=True,
    )


async def inspect_failed_steps(
    app: AsyncPerennial,
    wf_ref: EncodedWorkflowRef,
) -> tuple[FailedStepReport, ...]:
    failed: list[FailedStepReport] = []
    cursor: PageCursor | None = None
    while True:
        match await app.steps(wf_ref, page_size=100, after=cursor):
            case Found(page):
                for step in page.items:
                    match step:
                        case StepOpen():
                            continue
                        case StepSkipped():
                            failed.append(
                                _report_of_non_task_step(
                                    number=step.number,
                                    node=step.node,
                                    kind=step.kind.value,
                                    run=None,
                                    code=step.state.value,
                                )
                            )
                        case StepKeptRunning():
                            failed.append(
                                _report_of_non_task_step(
                                    number=step.number,
                                    node=step.node,
                                    kind=step.kind.value,
                                    run=step.child,
                                    code=step.state.value,
                                )
                            )
                        case StepEnded() if step.end is RunEndKind.COMPLETED:
                            continue
                        case StepEnded():
                            match step.run:
                                case StepHasRun(run_id=made):
                                    match made:
                                        case TaskRunId():
                                            failed.append(
                                                await inspect_step_task(
                                                    app,
                                                    step_number=step.number,
                                                    node_id=step.node,
                                                    step_kind=step.kind.value,
                                                    task_id=made,
                                                )
                                            )
                                        case WorkflowRunId():
                                            failed.append(
                                                _report_of_non_task_step(
                                                    number=step.number,
                                                    node=step.node,
                                                    kind=step.kind.value,
                                                    run=made,
                                                    code=step.end.value,
                                                )
                                            )
                                case StepHasNoRun():
                                    failed.append(
                                        _report_of_non_task_step(
                                            number=step.number,
                                            node=step.node,
                                            kind=step.kind.value,
                                            run=None,
                                            code=step.end.value,
                                        )
                                    )
                if page.next_page is None:
                    return tuple(failed)
                cursor = page.next_page
            case NotRead():
                return tuple(failed)  # includes a graph that is not built yet
