from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class TransferCompleted:
    transfer_id: str


@dataclass(frozen=True)
class BankUnavailable:
    detail: str


@dataclass(frozen=True)
class AccountInvalid:
    detail: str


type TransferOutcome = TransferCompleted | BankUnavailable | AccountInvalid


class PayoutClient(Protocol):
    async def pay_employee(
        self,
        *,
        expense_id: str,
        employee_id: str,
        amount_cents: int,
        currency: str,
        idempotency_key: str,
    ) -> TransferOutcome: ...


@dataclass(frozen=True)
class NoticeSent:
    message_id: str


@dataclass(frozen=True)
class NoticeProviderDown:
    detail: str


type NoticeOutcome = NoticeSent | NoticeProviderDown


class NotificationClient(Protocol):
    async def notify_employee(
        self,
        *,
        expense_id: str,
        employee_id: str,
        message: str,
        idempotency_key: str,
    ) -> NoticeOutcome: ...


_payout_client: PayoutClient | None = None
_notice_client: NotificationClient | None = None


def configure_clients(payout: PayoutClient, notice: NotificationClient) -> None:
    global _payout_client, _notice_client
    _payout_client = payout
    _notice_client = notice


def get_payout_client() -> PayoutClient:
    if _payout_client is None:
        raise RuntimeError("payout client not configured")
    return _payout_client


def get_notice_client() -> NotificationClient:
    if _notice_client is None:
        raise RuntimeError("notice client not configured")
    return _notice_client
