from typing import Protocol

from .domain import FeedGapAlert, QuarantineTicket


class CheckpointStore(Protocol):
    async def load_position(self) -> str | None: ...

    async def save_position(self, position_text: str) -> None: ...


class TicketingClient(Protocol):
    async def open_quarantine_ticket(self, ticket: QuarantineTicket) -> str: ...

    async def open_gap_alert(self, alert: FeedGapAlert) -> str: ...
