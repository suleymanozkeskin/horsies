from collections.abc import Awaitable
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class TicketIssued:
    confirmation_code: str


@dataclass(frozen=True)
class TicketInventorySoldOut:
    seat_section: str


@dataclass(frozen=True)
class TicketBackendDown:
    detail: str


type TicketIssueOutcome = TicketIssued | TicketInventorySoldOut | TicketBackendDown


@dataclass(frozen=True)
class SeatAllocated:
    seat_code: str


@dataclass(frozen=True)
class StaleLeaderRejected:
    sent_token: int
    current_leader_token: int


@dataclass(frozen=True)
class SeatStoreUnavailable:
    detail: str


type SeatWriteOutcome = SeatAllocated | StaleLeaderRejected | SeatStoreUnavailable


@dataclass(frozen=True)
class ReleaseEmailsQueued:
    batch_id: str


@dataclass(frozen=True)
class ReleaseMailUnavailable:
    detail: str


type ReleaseEmailOutcome = ReleaseEmailsQueued | ReleaseMailUnavailable


class AppDbTransaction(Protocol):
    def execute(self, query: str, *params: object) -> Awaitable[object]: ...

    async def commit(self) -> None: ...

    async def rollback(self) -> None: ...


class TicketingBackend(Protocol):
    async def issue_ticket(
        self,
        *,
        event_id: str,
        sale_id: str,
        buyer_email: str,
        seat_section: str,
        quantity: int,
        idempotency_key: str,
    ) -> TicketIssueOutcome: ...

    async def write_seat_allocation(
        self,
        *,
        event_id: str,
        release_wave_id: str,
        seat_code: str,
        fencing_token: int,
    ) -> SeatWriteOutcome: ...

    async def send_release_emails(
        self,
        *,
        event_id: str,
        release_wave_id: str,
        idempotency_key: str,
    ) -> ReleaseEmailOutcome: ...


class InMemorySeatStore:
    def __init__(self) -> None:
        self._last_token_by_wave: dict[tuple[str, str], int] = {}
        self.accepted_tokens: list[int] = []

    def write_seat(
        self,
        *,
        event_id: str,
        release_wave_id: str,
        seat_code: str,
        fencing_token: int,
    ) -> SeatWriteOutcome:
        key = (event_id, release_wave_id)
        last = self._last_token_by_wave.get(key, 0)
        if fencing_token < last:
            return StaleLeaderRejected(sent_token=fencing_token, current_leader_token=last)
        self._last_token_by_wave[key] = fencing_token
        self.accepted_tokens.append(fencing_token)
        return SeatAllocated(seat_code=seat_code)


_backend: TicketingBackend | None = None


def configure_ticketing_backend(backend: TicketingBackend) -> None:
    global _backend
    _backend = backend


def get_ticketing_backend() -> TicketingBackend:
    if _backend is None:
        raise RuntimeError("ticketing backend not configured")
    return _backend


async def write_seat_allocation(
    *,
    event_id: str,
    release_wave_id: str,
    seat_code: str,
    fencing_token: int,
) -> SeatWriteOutcome:
    return await get_ticketing_backend().write_seat_allocation(
        event_id=event_id,
        release_wave_id=release_wave_id,
        seat_code=seat_code,
        fencing_token=fencing_token,
    )
