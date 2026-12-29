from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class HoldAuthorized:
    hold_id: str


@dataclass(frozen=True)
class HoldReleasedOk:
    release_ref: str


@dataclass(frozen=True)
class ChargeCapturedOk:
    charge_id: str
    amount_cents: int


@dataclass(frozen=True)
class CardProcessorDown:
    detail: str


@dataclass(frozen=True)
class CardDeclined:
    reason: str


type PlaceHoldOutcome = HoldAuthorized | CardProcessorDown | CardDeclined
type ReleaseHoldOutcome = HoldReleasedOk | CardProcessorDown
type ChargeOutcome = ChargeCapturedOk | CardProcessorDown | CardDeclined


class CardGateway(Protocol):
    async def place_hold(
        self,
        *,
        rental_id: str,
        card_token: str,
        deposit_cents: int,
        reference_id: str,
        idempotency_key: str,
    ) -> PlaceHoldOutcome: ...

    async def release_hold(
        self,
        *,
        rental_id: str,
        hold_id: str,
        idempotency_key: str,
    ) -> ReleaseHoldOutcome: ...

    async def charge_card(
        self,
        *,
        rental_id: str,
        hold_id: str,
        amount_cents: int,
        idempotency_key: str,
    ) -> ChargeOutcome: ...


_card_gateway: CardGateway | None = None


def configure_card_gateway(gateway: CardGateway) -> None:
    global _card_gateway
    _card_gateway = gateway


def get_card_gateway() -> CardGateway:
    if _card_gateway is None:
        raise RuntimeError("card gateway not configured")
    return _card_gateway
