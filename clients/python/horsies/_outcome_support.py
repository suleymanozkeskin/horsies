"""The "looked at" ledger of a body, and the metaclass of the failed outcomes.

A body (a task attempt or a workflow wake-up) makes calls that give failed outcomes (`Not...`, `Maybe...`). The body
must look at each one: a class pattern, an `isinstance`, or `ignore(...)`. The ledger lists the failed outcomes that a
call gave while a body ran. `FailedOutcomeKind` is the metaclass of every failed outcome class: its `isinstance`
check, which every class pattern of a `match` runs, marks the outcome as looked at.
"""

from __future__ import annotations

from contextvars import ContextVar, Token
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class OpenFailedOutcome:
    """A failed outcome that no code of the body has looked at yet."""

    outcome: object
    call: str


@dataclass(slots=True)
class LookedAtLedger:
    """The failed outcomes of one body, by the identity of the outcome object."""

    _open: dict[int, OpenFailedOutcome] = field(default_factory=lambda: {})

    def track(self, outcome: object, call: str) -> None:
        self._open[id(outcome)] = OpenFailedOutcome(outcome=outcome, call=call)

    def mark_looked_at(self, outcome: object) -> None:
        _ = self._open.pop(id(outcome), None)

    def not_looked_at(self) -> tuple[OpenFailedOutcome, ...]:
        return tuple(self._open.values())


_ACTIVE_LEDGER: ContextVar[LookedAtLedger | None] = ContextVar('horsies_looked_at_ledger', default=None)


def begin_ledger() -> tuple[LookedAtLedger, Token[LookedAtLedger | None]]:
    """Starts the ledger of one body in the current context. Give the token to `end_ledger`."""
    ledger = LookedAtLedger()
    return ledger, _ACTIVE_LEDGER.set(ledger)


def end_ledger(token: Token[LookedAtLedger | None]) -> None:
    _ACTIVE_LEDGER.reset(token)


def track_failed_outcome[O](outcome: O, call: str) -> O:
    """Lists `outcome` as not looked at when a body ledger is active; gives `outcome` back unchanged."""
    ledger = _ACTIVE_LEDGER.get()
    if ledger is not None:
        ledger.track(outcome, call)
    return outcome


def record_looked_at(outcome: object) -> None:
    """Marks `outcome` as looked at in the active ledger; does nothing outside a body."""
    ledger = _ACTIVE_LEDGER.get()
    if ledger is not None:
        ledger.mark_looked_at(outcome)


class FailedOutcomeKind(type):
    """Metaclass of the failed outcome classes: `isinstance(outcome, Cls)` marks the outcome as looked at."""

    def __instancecheck__(cls, instance: object) -> bool:
        matched = super().__instancecheck__(instance)
        if matched:
            record_looked_at(instance)
        return matched
