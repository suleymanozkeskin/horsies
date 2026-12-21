"""Plain domain types for quick_start. No horsies name."""

from dataclasses import dataclass


@dataclass(frozen=True)
class WelcomeEmailInput:
    user_name: str
    email: str
