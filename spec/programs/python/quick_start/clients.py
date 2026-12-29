"""Outside mailer client for quick_start. Declared, not implemented. No Perennial name."""

from typing import Protocol


class MailerClient(Protocol):
    async def send(self, *, to: str, subject: str, body: str) -> str:
        """Sends one email and returns the provider's message id."""
        ...


mailer: MailerClient
