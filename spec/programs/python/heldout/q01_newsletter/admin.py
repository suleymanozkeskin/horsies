from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Completed,
    Err,
    Found,
    NotCompleted,
    NotRead,
    Ok,
    PageCursor,
    NOT_COMPLETED_ENDS,
    RunFilter,
    StillOpen,
    TaskRunId,
    WorkflowRunId,
)

from .domain import (
    AdminDelivered,
    AdminEmailView,
    AdminNotSent,
    AdminStillSending,
)
from .tasks import (
    MailAddressBouncedError,
    MailProviderDownError,
    send_welcome_email,
)

STATUS_WAIT = timedelta(milliseconds=100)


async def read_welcome_email_status(app: AsyncPerennial, run_id_text: str) -> AdminEmailView:
    match TaskRunId.parse(run_id_text):
        case Ok(run_id):
            return await _read_status_by_id(app, run_id)
        case Err(error):
            return AdminNotSent(run_id=run_id_text, reason=error.code.value, detail=error.detail)


async def _read_status_by_id(app: AsyncPerennial, run_id: TaskRunId) -> AdminEmailView:
    ref = send_welcome_email.ref(run_id)
    id_text = run_id.to_text()
    match await app.wait(ref, max_wait=STATUS_WAIT):
        case Completed(receipt):
            return AdminDelivered(
                run_id=id_text,
                message_id=receipt.message_id,
                delivered_at_iso=receipt.delivered_at_iso,
            )
        case MailProviderDownError(detail=detail):
            return AdminNotSent(run_id=id_text, reason="MAIL_PROVIDER_DOWN", detail=detail)
        case MailAddressBouncedError(address=addr, smtp_reason=smtp_reason):
            return AdminNotSent(
                run_id=id_text,
                reason="MAIL_ADDRESS_BOUNCED",
                detail=f"{addr}: {smtp_reason}",
            )
        case NotCompleted(reason):
            return AdminNotSent(run_id=id_text, reason=reason.code.value, detail=reason.detail or reason.code.value)
        case StillOpen(state=state):
            return AdminStillSending(run_id=id_text, state=state.value)
        case NotRead(reason):
            return AdminNotSent(run_id=id_text, reason=reason.code.value, detail=reason.detail)


async def list_unsent_welcome_emails(app: AsyncPerennial) -> list[AdminNotSent]:
    unsent: list[AdminNotSent] = []
    cursor: PageCursor | None = None
    run_filter = RunFilter.ended_task_runs(ends=NOT_COMPLETED_ENDS, task=send_welcome_email)
    while True:
        match await app.ops.list_runs(run_filter, page_size=100, after=cursor):
            case Found(page):
                for summary in page.items:
                    match summary.run_id:
                        case TaskRunId() as task_id:
                            match await _read_status_by_id(app, task_id):
                                case AdminNotSent() as item:
                                    unsent.append(item)
                                case AdminDelivered() | AdminStillSending():
                                    pass
                        case WorkflowRunId():
                            pass
                if page.next_page is None:
                    return unsent
                cursor = page.next_page
            case NotRead(reason):
                unsent.append(AdminNotSent(run_id="list", reason=reason.code.value, detail=reason.detail))
                return unsent
