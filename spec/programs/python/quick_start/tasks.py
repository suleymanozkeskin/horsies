"""The send_welcome_email task and its queue."""

from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Execution, Ok, Queue, Retention, Retry, TaskResult

from .clients import mailer
from .domain import WelcomeEmailInput

EMAILS = Queue("emails", priority=1)


@perennial.task(
    "send_welcome_email",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=15),
    queue=EMAILS,
    retry=Retry.none(),
    retention=Retention.days(7),
    cancel_grace=timedelta(seconds=2),
)
async def send_welcome_email(attempt: AsyncAttempt, input: WelcomeEmailInput) -> TaskResult[str]:
    message_id = await mailer.send(
        to=input.email,
        subject=f"Welcome, {input.user_name}",
        body=f"Hello {input.user_name}, welcome aboard!",
    )
    return Ok(message_id)
