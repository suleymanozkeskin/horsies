from datetime import timedelta

import perennial
from perennial import (
    PROCESS_LOSS_CODES,
    AsyncAttempt,
    Definitions,
    Err,
    Execution,
    Ok,
    Queue,
    Retention,
    Retry,
    TaskResult,
)

from .clients import MailAddressBounced, MailDelivered, MailProviderDown, get_mail_client
from .domain import EmailReceipt, WelcomeEmailInput

EMAIL_QUEUE = Queue("newsletter_emails", priority=50)


class MailProviderDownError(perennial.Error, code="MAIL_PROVIDER_DOWN"):
    retry_after_seconds: int
    detail: str


class MailAddressBouncedError(perennial.Error, code="MAIL_ADDRESS_BOUNCED"):
    address: str
    smtp_reason: str


type WelcomeEmailError = MailProviderDownError | MailAddressBouncedError

EMAIL_RETRY = Retry.exponential(
    max_attempts=8,
    base=timedelta(seconds=30),
    max_delay=timedelta(minutes=15),
    jitter_pct=20,
    on=(MailProviderDownError, *PROCESS_LOSS_CODES),
)


@perennial.task(
    "send_welcome_email",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=EMAIL_QUEUE,
    retry=EMAIL_RETRY,
    retention=Retention.days(30),
    cancel_grace=timedelta(seconds=15),
)
async def send_welcome_email(
    attempt: AsyncAttempt,
    inp: WelcomeEmailInput,
) -> TaskResult[EmailReceipt, WelcomeEmailError]:
    client = get_mail_client()
    result = await client.send_welcome(
        to_email=inp.subscriber_email,
        subscriber_name=inp.subscriber_name,
        idempotency_key=attempt.operation_key,
    )
    match result:
        case MailDelivered(message_id=msg_id, delivered_at_iso=sent_at):
            return Ok(EmailReceipt(message_id=msg_id, delivered_at_iso=sent_at))
        case MailProviderDown(retry_after_seconds=wait_s, detail=detail):
            return Err(MailProviderDownError(retry_after_seconds=wait_s, detail=detail))
        case MailAddressBounced(address=addr, smtp_reason=reason):
            return Err(MailAddressBouncedError(address=addr, smtp_reason=reason))


DEFINITIONS = Definitions(tasks=(send_welcome_email,))
