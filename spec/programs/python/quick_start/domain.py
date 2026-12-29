"""Plain domain types for quick_start. No Perennial name."""

from dataclasses import dataclass


@dataclass(frozen=True)
class WelcomeEmailInput:
    user_name: str
    email: str
