from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class MailDelivered:
    message_id: str
    delivered_at_iso: str


@dataclass(frozen=True)
class MailProviderDown:
    retry_after_seconds: int
    detail: str


@dataclass(frozen=True)
class MailAddressBounced:
    address: str
    smtp_reason: str


type MailSendOutcome = MailDelivered | MailProviderDown | MailAddressBounced


class MailClient(Protocol):
    async def send_welcome(
        self,
        *,
        to_email: str,
        subscriber_name: str,
        idempotency_key: str,
    ) -> MailSendOutcome: ...


_mail_client: MailClient | None = None


def configure_mail_client(client: MailClient) -> None:
    global _mail_client
    _mail_client = client


def get_mail_client() -> MailClient:
    if _mail_client is None:
        raise RuntimeError("mail client not configured")
    return _mail_client
