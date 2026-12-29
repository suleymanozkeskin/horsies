from datetime import timedelta

from perennial import (
    AlreadySent,
    AsyncPerennial,
    Database,
    Err,
    InvalidConfig,
    KeyConflict,
    MaybeKeyedSent,
    NotSent,
    Ok,
    Once,
    Reason,
    RetryCondition,
    Sent,
)

from .domain import (
    InvalidAddress,
    SignupOutcome,
    SignupQueued,
    SignupRefused,
    SignupRetryLater,
    ValidatedAddress,
    WelcomeEmailInput,
    validate_signup_email,
)
from .tasks import DEFINITIONS, send_welcome_email

# A lost reply of a keyed send is repaired by the same call again. The call is made at most this many times.
MAX_SEND_CALLS = 2


def create_app(database_url: str) -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    return AsyncPerennial.create(DEFINITIONS, database=Database(url=database_url))


def answer_for_not_sent(reason: Reason) -> SignupRefused | SignupRetryLater:
    """The answer to a send that wrote nothing. It follows what must change before a second try can work."""
    match reason.retry:
        case RetryCondition.AFTER_CALL_CHANGE:
            return SignupRefused(reason=f"refused: {reason.code}: {reason.detail}")
        case RetryCondition.NEVER | RetryCondition.AFTER_DEPLOYMENT_CHANGE:
            return SignupRefused(reason=f"deployment error: {reason.code}")
        case (
            RetryCondition.LATER
            | RetryCondition.AFTER_TARGET_STATE_CHANGE
            | RetryCondition.SAME_CALL_AGAIN
            | RetryCondition.SAME_CALL_READS_THE_STATE
            | RetryCondition.ONLY_AS_REPEAT
            | RetryCondition.RECONCILE_BY_IDS
            | RetryCondition.AFTER_CALLER_TRANSACTION_RESTART
        ):
            return SignupRetryLater(reason=reason.detail or reason.code.value)


async def signup_subscriber(
    app: AsyncPerennial,
    raw_email: str,
    subscriber_name: str,
) -> SignupOutcome:
    checked = validate_signup_email(raw_email)
    match checked:
        case InvalidAddress(reason=reason):
            return SignupRefused(reason=f"invalid email address: {reason}")
        case ValidatedAddress(normalized=email):
            pass

    payload = WelcomeEmailInput(subscriber_email=email, subscriber_name=subscriber_name)
    key = Once(f"welcome:{email}", keep=timedelta(days=30))
    for _ in range(MAX_SEND_CALLS):
        match await app.send_keyed(send_welcome_email, payload, key=key):
            case Sent(run=ref):
                return SignupQueued(run_id=ref.id.to_text(), already_signed_up=False)
            case AlreadySent(run=ref):
                return SignupQueued(run_id=ref.id.to_text(), already_signed_up=True)
            case KeyConflict(run=existing):
                return SignupQueued(run_id=existing.id.to_text(), already_signed_up=True)
            case NotSent(reason):
                return answer_for_not_sent(reason)
            case MaybeKeyedSent():
                continue  # the key makes the same call again safe
    return SignupRetryLater(reason="the reply of the send was lost twice; retry signup")
