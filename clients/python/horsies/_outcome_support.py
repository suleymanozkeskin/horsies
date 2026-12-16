"""The "looked at" ledger of a body, and the metaclass of the failed outcomes.

A body (a task attempt or a workflow wake-up) makes calls that give failed outcomes (`Not...`, `Maybe...`). The body
must look at each one: a class pattern, an `isinstance`, or `ignore(...)`. The ledger lists the failed outcomes that a
call gave while a body ran. `FailedOutcomeKind` is the metaclass of every failed outcome class: its `isinstance`
check, which every class pattern of a `match` runs, marks the outcome as looked at.
"""

from __future__ import annotations

from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from typing import cast as typing_cast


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


def is_failed_outcome(value: object) -> bool:
    """True when `value` is an object of a failed outcome class (`Not...`, `Maybe...`); the check does not mark it."""
    return isinstance(type(value), FailedOutcomeKind)


def track_if_failed[O](value: O, call: str) -> O:
    """Lists the failed outcomes in `value` as not looked at: `value` itself, the member of a wait answer
    (`First(...)` to `Eighth(...)`) or the members of a tuple. Gives `value` back unchanged."""
    if is_failed_outcome(value):
        return track_failed_outcome(value, call)
    if isinstance(value, tuple):
        for member in typing_cast('tuple[object, ...]', value):
            _ = track_if_failed(member, call)
        return typing_cast('O', value)
    inner = getattr(value, 'value', None)
    if inner is not None and type(value).__name__ in _NUMBERED_ANSWERS:
        _ = track_if_failed(inner, call)
    return value


_NUMBERED_ANSWERS: frozenset[str] = frozenset(
    {'First', 'Second', 'Third', 'Fourth', 'Fifth', 'Sixth', 'Seventh', 'Eighth'}
)


@dataclass(frozen=True, slots=True)
class UnhandledFailedOutcome:
    """The body ended with failed outcomes that no code of it looked at. `calls` names the calls, in order."""

    calls: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class FailedOutcomeReturned:
    """The body returned a failed outcome (`Not...` or `Maybe...`) of one of its calls."""

    outcome_type: str


@dataclass(frozen=True, slots=True)
class BodyEndClean:
    """The body ended with no failed outcome left unlooked at and returned none."""


type BodyEnd = UnhandledFailedOutcome | FailedOutcomeReturned | BodyEndClean


def judge_body_end(returned: object, ledger: LookedAtLedger) -> BodyEnd:
    """What the end of a body means for its run: failed outcomes that nobody looked at come first, then a returned
    failed outcome. A returned failed outcome counts as looked at (it is the answer of the body).

    The core codes of the two failures (`UNHANDLED_FAILED_OUTCOME`, `FAILED_OUTCOME_RETURNED`) come with a core
    package; the callers mark that place.
    """
    open_calls = tuple(entry.call for entry in ledger.not_looked_at() if entry.outcome is not returned)
    if open_calls:
        return UnhandledFailedOutcome(calls=open_calls)
    if is_failed_outcome(returned):
        return FailedOutcomeReturned(outcome_type=type(returned).__name__)
    return BodyEndClean()
