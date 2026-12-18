"""The "looked at" ledger of a body, and the metaclass of the failed outcomes.

A body (a task attempt or a workflow wake-up) makes calls that give failed outcomes (`Not...`, `Maybe...`). The body
must look at each one: a class pattern, an `isinstance`, or `ignore(...)`. The ledger lists the failed outcomes that a
call gave while a body ran. `FailedOutcomeKind` is the metaclass of every failed outcome class: its `isinstance`
check, which every class pattern of a `match` runs, marks the outcome as looked at.
"""

from __future__ import annotations

import dataclasses
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from typing import Any
from typing import cast as typing_cast

from horsies._reasons import HorsiesDefect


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

    def call_of(self, outcome: object) -> str | None:
        """The call that gave `outcome`, while the outcome is not looked at; `None` when it is not listed."""
        entry = self._open.get(id(outcome))
        return None if entry is None else entry.call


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


class LookedAtKind(type):
    """Metaclass of the classes whose instances a body must look at: the failed outcome classes and the declared
    errors. `isinstance(value, Cls)` marks the value as looked at.

    Python answers `isinstance(x, Cls)` with `True` at once, without calling `__instancecheck__`, when `type(x)` is
    exactly `Cls`. So an instance is made of a hidden subclass of `Cls` that has the name and the fields of `Cls`
    (`_looked_at_subclass`): its `isinstance` check always reaches `__instancecheck__`. Use
    `is_instance_of_class_without_marking` to ask for the class without marking.
    """

    def hidden_subclass_keywords(cls) -> dict[str, object]:
        """Class keywords that the hidden subclass is made with (none, unless the base class asks for some)."""
        return {}

    def __call__[Instance](cls: type[Instance], *args: Any, **kwargs: Any) -> Instance:
        kind = typing_cast('LookedAtKind', cls)
        return typing_cast('Instance', type.__call__(_looked_at_subclass(kind), *args, **kwargs))

    def __instancecheck__(cls, instance: object) -> bool:
        matched = super().__instancecheck__(instance)
        if matched:
            record_looked_at(instance)
        return matched


class FailedOutcomeKind(LookedAtKind):
    """Metaclass of the failed outcome classes that name a certain failure (`Not...`, `NotCompleted`, `NotRead`)."""


class MaybeOutcomeKind(FailedOutcomeKind):
    """Metaclass of the `Maybe...` outcome classes: the write may have happened. A body that never looks at an
    instance ends with `UNHANDLED_MAYBE_OUTCOME`, not with `UNHANDLED_FAILED_OUTCOME`."""


_SUBCLASS_ATTRIBUTE = '_looked_at_subclass'


def _looked_at_subclass(cls: 'LookedAtKind') -> 'LookedAtKind':
    """The hidden subclass of `cls` that instances are made of; made once per class."""
    if cls.__dict__.get('_is_looked_at_subclass', False):
        return cls
    existing = cls.__dict__.get(_SUBCLASS_ATTRIBUTE)
    if existing is not None:
        return typing_cast('LookedAtKind', existing)
    made = type.__new__(
        type(cls),
        cls.__name__,
        (cls,),
        {
            '__slots__': (),
            '__module__': cls.__module__,
            '__qualname__': cls.__qualname__,
            '_is_looked_at_subclass': True,
            **_value_methods_of_hidden_subclass(cls),
        },
        **cls.hidden_subclass_keywords(),
    )
    type.__setattr__(cls, _SUBCLASS_ATTRIBUTE, made)
    return made


def _restore_looked_at_instance(public_class: 'LookedAtKind', state: tuple[tuple[str, object], ...]) -> object:
    """Makes an instance of the hidden subclass of `public_class` with the given field values (unpickle, copy)."""
    restored = object.__new__(_looked_at_subclass(public_class))
    for name, value in state:
        object.__setattr__(restored, name, value)
    return restored


def _value_methods_of_hidden_subclass(public_class: 'LookedAtKind') -> dict[str, Any]:
    """Equality, hash and copy methods of the hidden subclass: it is the public class to every reader.

    An instance of the hidden subclass equals an instance of `public_class` (or of the hidden subclass) with the same
    field values, in both directions, and has the same hash. A comparison is not a look. `copy` and `pickle` give an
    instance of the hidden subclass again (pickle names the public class).
    """
    field_names = tuple(f.name for f in dataclasses.fields(typing_cast('Any', public_class)))

    def is_value_of_public_class(other: object) -> bool:
        other_class: type = type(other)
        public: type = public_class
        return other_class is public or (
            other_class.__dict__.get('_is_looked_at_subclass', False) and other_class.__bases__ == (public,)
        )

    def equal(self: object, other: object) -> bool:
        if not is_value_of_public_class(other):
            return NotImplemented
        # kein-slop: ignore[no-dynamic-getattr] -- the names are the dataclass fields of the public class
        return all(getattr(self, name) == getattr(other, name) for name in field_names)

    def hashed(self: object) -> int:
        # kein-slop: ignore[no-dynamic-getattr] -- the names are the dataclass fields of the public class
        return hash(tuple(getattr(self, name) for name in field_names))

    def reduced(self: object) -> tuple[object, ...]:
        # kein-slop: ignore[no-dynamic-getattr] -- the names are the dataclass fields of the public class
        return (_restore_looked_at_instance, (public_class, tuple((name, getattr(self, name)) for name in field_names)))

    return {'__eq__': equal, '__hash__': hashed, '__reduce__': reduced}


def is_instance_of_class_without_marking(value: object, cls: type) -> bool:
    """True when `value` is an instance of `cls` (or of a subclass); the outcome is not marked as looked at."""
    return cls in type(value).__mro__


def is_failed_outcome(value: object) -> bool:
    """True when `value` is an object of a failed outcome class (`Not...`, `Maybe...`) or a declared error; the check does not mark it."""
    return isinstance(type(value), LookedAtKind)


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
    """The body ended with a failed outcome that no code of it looked at. `call` is the call that gave it and
    `outcome_type` the class of the outcome. When several were never looked at, the first one is named (the core
    names one call)."""

    call: str
    outcome_type: str


@dataclass(frozen=True, slots=True)
class UnhandledMaybeOutcome:
    """The body ended with a Maybe outcome that no code of it looked at. `call` is the call that gave it and
    `outcome_type` the class of the outcome. When several were never looked at, the first one is named."""

    call: str
    outcome_type: str


@dataclass(frozen=True, slots=True)
class FailedOutcomeReturned:
    """The body returned a failed outcome (`Not...` or `Maybe...`) of one of its calls: `call` gave it, `outcome_type`
    is its class and `reason_code` the code of its reason (the code of a declared error for a declared error)."""

    call: str
    outcome_type: str
    reason_code: str


@dataclass(frozen=True, slots=True)
class BodyEndClean:
    """The body ended with no failed outcome left unlooked at and returned none."""


type BodyEnd = UnhandledMaybeOutcome | UnhandledFailedOutcome | FailedOutcomeReturned | BodyEndClean


def reason_code_of_failed_outcome(outcome: object) -> str:
    """The code of the reason of a failed outcome, or the code of a declared error."""
    from horsies._class_markers import error_code_of
    from horsies._errors import _DeclaredErrorKind  # pyright: ignore[reportPrivateUsage]

    if isinstance(type(outcome), _DeclaredErrorKind):
        code = error_code_of(type(outcome))
        if code is None:
            raise HorsiesDefect('outcome', f'{type(outcome).__name__} has no error code mark')
        return code
    reason: Any = typing_cast('Any', outcome).reason
    return str(reason.code.value)


def is_maybe_outcome(value: object) -> bool:
    """True when `value` is an object of a `Maybe...` outcome class; the check does not mark it."""
    return isinstance(type(value), MaybeOutcomeKind)


def judge_body_end(returned: object, ledger: LookedAtLedger) -> BodyEnd:
    """What the end of a body means for its run. A Maybe outcome that nobody looked at comes first (the write may
    have happened, and no retry takes this end), then a certain failure that nobody looked at, then a returned failed
    outcome. The first one of each kind is named. A returned failed outcome counts as looked at (it is the answer of
    the body). The core gives the end codes (`UNHANDLED_MAYBE_OUTCOME`, `UNHANDLED_FAILED_OUTCOME`,
    `FAILED_OUTCOME_RETURNED`) and their messages."""
    open_outcomes = [entry for entry in ledger.not_looked_at() if entry.outcome is not returned]
    open_maybes = [entry for entry in open_outcomes if is_maybe_outcome(entry.outcome)]
    if open_maybes:
        first_maybe = open_maybes[0]
        return UnhandledMaybeOutcome(call=first_maybe.call, outcome_type=type(first_maybe.outcome).__name__)
    if open_outcomes:
        first = open_outcomes[0]
        return UnhandledFailedOutcome(call=first.call, outcome_type=type(first.outcome).__name__)
    if is_failed_outcome(returned):
        return FailedOutcomeReturned(
            call=ledger.call_of(returned) or type(returned).__name__,
            outcome_type=type(returned).__name__,
            reason_code=reason_code_of_failed_outcome(returned),
        )
    return BodyEndClean()
