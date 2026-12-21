from dataclasses import dataclass


@dataclass(frozen=True)
class WelcomeEmailInput:
    subscriber_email: str
    subscriber_name: str


@dataclass(frozen=True)
class EmailReceipt:
    message_id: str
    delivered_at_iso: str


@dataclass(frozen=True)
class ValidatedAddress:
    normalized: str


@dataclass(frozen=True)
class InvalidAddress:
    raw: str
    reason: str


type EmailCheck = ValidatedAddress | InvalidAddress


def validate_signup_email(raw: str) -> EmailCheck:
    cleaned = raw.strip().lower()
    if not cleaned or " " in cleaned or cleaned.count("@") != 1:
        return InvalidAddress(raw=raw, reason="must contain exactly one '@' and no spaces")
    local, domain = cleaned.split("@", 1)
    if not local or "." not in domain or domain.startswith(".") or domain.endswith("."):
        return InvalidAddress(raw=raw, reason="invalid local part or domain")
    return ValidatedAddress(normalized=cleaned)


@dataclass(frozen=True)
class SignupQueued:
    run_id: str
    already_signed_up: bool


@dataclass(frozen=True)
class SignupRefused:
    reason: str


@dataclass(frozen=True)
class SignupRetryLater:
    reason: str


type SignupOutcome = SignupQueued | SignupRefused | SignupRetryLater


@dataclass(frozen=True)
class AdminDelivered:
    run_id: str
    message_id: str
    delivered_at_iso: str


@dataclass(frozen=True)
class AdminStillSending:
    run_id: str
    state: str


@dataclass(frozen=True)
class AdminNotSent:
    run_id: str
    reason: str
    detail: str


type AdminEmailView = AdminDelivered | AdminStillSending | AdminNotSent
