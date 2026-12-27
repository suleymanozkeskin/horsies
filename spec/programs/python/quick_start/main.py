"""Entry point for quick_start: open the app, send once, wait at most 10 s, print the message id."""

import asyncio
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Cancelled,
    Completed,
    DeadlinePassed,
    Err,
    FailedOutcomeReturned,
    MaybeSent,
    NotCompleted,
    NotRead,
    NotSent,
    Ok,
    Sent,
    StillOpen,
    BuiltInFailure,
)

from .app import build_app
from .domain import WelcomeEmailInput
from .tasks import send_welcome_email

WAIT_LIMIT = timedelta(seconds=10)


async def send_and_wait(app: AsyncPerennial) -> None:
    email = WelcomeEmailInput(user_name="Ada Lovelace", email="ada@example.test")
    match await app.send(send_welcome_email, email):
        case Sent(run):
            pass
        case NotSent(reason):
            raise SystemExit(f"send refused ({reason.code}, retry {reason.retry}): {reason.detail}")
        case MaybeSent() as maybe:
            # The spec asks for an exit message here, so this program does not repair with `app.repeat`.
            raise SystemExit(
                f"send outcome unknown ({maybe.reason.code}): run {maybe.run.id.to_text()} may exist"
            )

    match await app.wait(run, max_wait=WAIT_LIMIT):
        case Completed(message_id):
            print(f"welcome email sent: {message_id}")
        case NotCompleted(BuiltInFailure(code=code, detail=detail)):
            raise SystemExit(f"welcome email failed ({code}): {detail}")
        case NotCompleted(Cancelled(code=code)):
            raise SystemExit(f"welcome email cancelled: {code}")
        case NotCompleted(DeadlinePassed(code=code)):
            raise SystemExit(f"welcome email deadline passed: {code}")
        case NotCompleted(FailedOutcomeReturned(code=code)):
            raise SystemExit(f"welcome email failed: the body returned a failed outcome ({code})")
        case StillOpen(state):
            raise SystemExit(f"wait timed out for {run.id.to_text()}; state={state}")
        case NotRead(reason):
            raise SystemExit(f"wait refused ({reason.code}, retry {reason.retry}): {reason.detail}")


async def main() -> None:
    match build_app():
        case Ok(app):
            async with app:
                await send_and_wait(app)
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


if __name__ == "__main__":
    asyncio.run(main())
