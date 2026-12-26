"""The "looked at" ledger of a body, and the metaclass of the failed outcomes.

A body (a task attempt or a workflow wake-up) makes calls that give failed outcomes (`Not...`, `Maybe...`). The body
must look at each one: a class pattern, an `isinstance`, a read of one of its fields, or `ignore(...)`. The ledger lists
the failed outcomes that a call gave while a body ran. `FailedOutcomeKind` is the metaclass of every failed outcome class:
its `isinstance` check, which every class pattern of a `match` runs, marks the outcome as looked at, and so does each field
of its instances. A text of the outcome, a comparison and a copy do not.
"""

from __future__ import annotations

import dataclasses
import functools
import inspect
import sys
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from collections.abc import Callable, Mapping
from typing import Any, Final, Never, Protocol, TypedDict
from typing import cast as typing_cast

from horsies._class_markers import error_code_of
from horsies._reasons import HorsiesDefect


@dataclass(frozen=True, slots=True)
class OpenFailedOutcome:
    """A failed outcome that no code of the body has looked at yet."""

    # SAFETY: the ledger holds a failed outcome of any class; it only keeps it and compares it by identity.
    outcome: object
    call: str


@dataclass(slots=True)
class LookedAtLedger:
    """The failed outcomes of one body, by the identity of the outcome object."""

    _open: dict[int, OpenFailedOutcome] = field(default_factory=lambda: {})
    _given_by: dict[int, OpenFailedOutcome] = field(default_factory=lambda: {})

    # SAFETY: a failed outcome has any class; the ledger only keys it by identity.
    def track(self, outcome: object, call: str) -> None:
        entry = OpenFailedOutcome(outcome=outcome, call=call)
        self._open[id(outcome)] = entry
        self._given_by[id(outcome)] = entry  # holds the outcome, so its id stays its own

    # SAFETY: a failed outcome has any class; the ledger only keys it by identity.
    def mark_looked_at(self, outcome: object) -> None:
        _ = self._open.pop(id(outcome), None)

    def has_open(self) -> bool:
        return bool(self._open)

    def not_looked_at(self) -> tuple[OpenFailedOutcome, ...]:
        return tuple(self._open.values())

    # SAFETY: a failed outcome has any class; the ledger only keys it by identity.
    def call_of(self, outcome: object) -> str | None:
        """The call that gave `outcome`, also after the outcome was looked at; `None` when it is not listed."""
        entry = self._given_by.get(id(outcome))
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


# SAFETY: the value of any `isinstance` check can be a failed outcome; the ledger only keys it by identity.
def record_looked_at(outcome: object) -> None:
    """Marks `outcome` as looked at in the active ledger; does nothing outside a body."""
    ledger = _ACTIVE_LEDGER.get()
    if ledger is not None:
        ledger.mark_looked_at(outcome)


def _without_marking[**Given, Answer](method: Callable[Given, Answer]) -> Callable[Given, Answer]:
    """`method` of an outcome, whose reads of fields are no look of the body: a text, a comparison or a copy."""

    @functools.wraps(method)
    def call(*args: Given.args, **kwargs: Given.kwargs) -> Answer:
        token = _ACTIVE_LEDGER.set(None)
        try:
            return method(*args, **kwargs)
        finally:
            _ACTIVE_LEDGER.reset(token)

    return call


class _StoredField(Protocol):
    """Where the public class keeps a field of its instances: a slot of the class (a member descriptor)."""

    # SAFETY: a field of an outcome or of a declared error has any type; the descriptor passes it on.
    def __get__(self, instance: object, owner: type | None = None, /) -> object: ...

    # SAFETY: a field of an outcome or of a declared error has any type; the descriptor passes it on.
    def __set__(self, instance: object, value: object, /) -> None: ...


class _FieldOfTheInstanceDict:
    """A field of a class with no slots: it stands in the `__dict__` of the instance."""

    __slots__ = ('_name',)

    def __init__(self, name: str) -> None:
        self._name = name

    # SAFETY: a field of a declared error has any type; the descriptor passes it on.
    def __get__(self, instance: object, owner: type | None = None, /) -> object:
        fields = vars(instance)
        if self._name not in fields:
            raise AttributeError(f'{type(instance).__name__!r} object has no attribute {self._name!r}')
        return fields[self._name]

    # SAFETY: a field of a declared error has any type; the descriptor passes it on.
    def __set__(self, instance: object, value: object, /) -> None:
        vars(instance).update({self._name: value})


class _MarkingField:
    """A field of the hidden subclass: a read marks the outcome as looked at. A body that asks for the good case first and
    then uses the fields of the rest has handled the failure, and a type checker accepts it. A write is the one of the
    constructor and of a restore: a user write meets the frozen `__setattr__` first."""

    __slots__ = ('_stored',)

    def __init__(self, stored: _StoredField) -> None:
        self._stored = stored

    # SAFETY: a field of an outcome or of a declared error has any type; the descriptor passes it on.
    def __get__(self, instance: object, owner: type | None = None, /) -> object:
        if instance is None:
            return self
        record_looked_at(instance)
        return self._stored.__get__(instance, owner)

    # SAFETY: a field of an outcome or of a declared error has any type; the descriptor passes it on.
    def __set__(self, instance: object, value: object, /) -> None:
        self._stored.__set__(instance, value)


class _MarkingCode:
    """The code of a declared error on the hidden subclass: a read of `error.code` marks the error as looked at, as a read
    of a field does. On the class it is the code itself. A write is refused, as the frozen class refuses it."""

    __slots__ = ('_code',)

    def __init__(self, code: str) -> None:
        self._code = code

    # SAFETY: the instance is a declared error of any class; the ledger keys it by identity.
    def __get__(self, instance: object | None, owner: type | None = None, /) -> str:
        if instance is not None:
            record_looked_at(instance)
        return self._code

    def __set__(self, instance: object, value: object, /) -> Never:
        _ = value
        raise dataclasses.FrozenInstanceError(f'cannot assign to the field code of {type(instance).__name__}')


def _marking_code(keywords: HiddenSubclassKeywords, fields: Mapping[str, _MarkingField]) -> dict[str, _MarkingCode]:
    """The marking code of a declared error; none for a failed outcome, whose reason tells its code, and none for an error
    with a data field of that name, which the check refuses (`ERROR_DATA_MEMBER_RESERVED`)."""
    code = keywords.get('code')
    return {} if code is None or 'code' in fields else {'code': _MarkingCode(code)}


def _marking_fields(public_class: 'LookedAtKind') -> dict[str, _MarkingField]:
    """One marking field for each field of the public class."""
    # SAFETY: every class with a `LookedAtKind` metaclass is a dataclass (outcomes and declared errors are).
    names = tuple(f.name for f in dataclasses.fields(typing_cast('Any', public_class)))
    marking: dict[str, _MarkingField] = {}
    for name in names:
        kept = inspect.getattr_static(public_class, name, None)
        marking[name] = _MarkingField(kept if inspect.ismemberdescriptor(kept) else _FieldOfTheInstanceDict(name))
    return marking


def _texts_without_marking(public_class: 'LookedAtKind') -> dict[str, Callable[..., str]]:
    """The text methods of the public class, as methods that do not mark. A declared error can have its own ones."""
    texts: dict[str, Callable[..., str]] = {'__repr__': _without_marking(public_class.__repr__)}
    if public_class.__str__ is not object.__str__:
        texts['__str__'] = _without_marking(public_class.__str__)
    if public_class.__format__ is not object.__format__:
        texts['__format__'] = _without_marking(public_class.__format__)
    return texts


class HiddenSubclassKeywords(TypedDict, total=False):
    """The class keywords of a hidden subclass: the error code of a declared error; none for a failed outcome."""

    code: str


class LookedAtKind(type):
    """Metaclass of the classes whose instances a body must look at: the failed outcome classes and the declared
    errors. `isinstance(value, Cls)` and a read of a field of the value mark it as looked at.

    Python answers `isinstance(x, Cls)` with `True` at once, without calling `__instancecheck__`, when `type(x)` is
    exactly `Cls`. So an instance is made of a hidden subclass of `Cls` that has the name and the fields of `Cls`
    (`_looked_at_subclass`): its `isinstance` check always reaches `__instancecheck__`. Use
    `is_instance_of_class_without_marking` to ask for the class without marking.
    """

    def hidden_subclass_keywords(cls) -> HiddenSubclassKeywords:
        """Class keywords that the hidden subclass is made with (none, unless the base class asks for some)."""
        return {}

    def __call__[Instance](cls: type[Instance], *args: Any, **kwargs: Any) -> Instance:
        # SAFETY: `__call__` is defined on the metaclass `LookedAtKind`, so `cls` is an instance of it.
        kind = typing_cast('LookedAtKind', cls)
        # SAFETY: `type.__call__` of a subclass of `cls` makes an instance of that subclass, which is an `Instance`.
        return typing_cast('Instance', type.__call__(_looked_at_subclass(kind), *args, **kwargs))

    # SAFETY: `isinstance` accepts a value of any class; the check only asks the class and keys the ledger by identity.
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
        # SAFETY: the only writer of this attribute is `_looked_at_subclass`, which stores the `LookedAtKind` it made.
        return typing_cast('LookedAtKind', existing)
    keywords, marking = cls.hidden_subclass_keywords(), _marking_fields(cls)
    made = type.__new__(
        type(cls),
        cls.__name__,
        (cls,),
        {
            '__slots__': (),
            '__module__': cls.__module__,
            '__qualname__': cls.__qualname__,
            '_is_looked_at_subclass': True,
            **marking,
            **_marking_code(keywords, marking),
            **_texts_without_marking(cls),
            **_value_methods_of_hidden_subclass(cls),
        },
        **keywords,
    )
    type.__setattr__(cls, _SUBCLASS_ATTRIBUTE, made)
    return made


def _restore_looked_at_instance(public_class: 'LookedAtKind', state: tuple[tuple[str, object], ...]) -> object:
    """Makes an instance of the hidden subclass of `public_class` with the given field values (unpickle, copy)."""
    restored = object.__new__(_looked_at_subclass(public_class))
    for name, value in state:
        object.__setattr__(restored, name, value)
    return restored


class _HiddenValueMethods(TypedDict):
    __eq__: Callable[[object, object], bool]
    __hash__: Callable[[object], int]
    __reduce__: Callable[[object], tuple[object, ...]]


def _value_methods_of_hidden_subclass(public_class: 'LookedAtKind') -> _HiddenValueMethods:
    """Equality, hash and copy methods of the hidden subclass: it is the public class to every reader.

    An instance of the hidden subclass equals an instance of `public_class` (or of the hidden subclass) with the same
    field values, in both directions, and has the same hash. A comparison is not a look. `copy` and `pickle` give an
    instance of the hidden subclass again (pickle names the public class).
    """
    # SAFETY: every class with a `LookedAtKind` metaclass is a dataclass (outcomes and declared errors are).
    field_names = tuple(f.name for f in dataclasses.fields(typing_cast('Any', public_class)))

    # SAFETY: `==` compares with a value of any class; the check answers false for a foreign class.
    def is_value_of_public_class(other: object) -> bool:
        other_class: type = type(other)
        public: type = public_class
        return other_class is public or (
            other_class.__dict__.get('_is_looked_at_subclass', False) and other_class.__bases__ == (public,)
        )

    # SAFETY: `==` runs on the hidden subclass instance against a value of any class.
    def equal(self: object, other: object) -> bool:
        if not is_value_of_public_class(other):
            return NotImplemented
        # kein-slop: ignore[no-dynamic-getattr] -- the names are the dataclass fields of the public class
        return all(getattr(self, name) == getattr(other, name) for name in field_names)

    # SAFETY: `hash` runs on the hidden subclass instance, which has every dataclass field.
    def hashed(self: object) -> int:
        # kein-slop: ignore[no-dynamic-getattr] -- the names are the dataclass fields of the public class
        return hash(tuple(getattr(self, name) for name in field_names))

    # SAFETY: `pickle` runs on the hidden subclass instance, which has every dataclass field.
    def reduced(self: object) -> tuple[object, ...]:
        # kein-slop: ignore[no-dynamic-getattr] -- the names are the dataclass fields of the public class
        return (_restore_looked_at_instance, (public_class, tuple((name, getattr(self, name)) for name in field_names)))

    return {
        '__eq__': _without_marking(equal),
        '__hash__': _without_marking(hashed),
        '__reduce__': _without_marking(reduced),
    }


# SAFETY: the value has any class; the function reads only `type(value).__mro__`.
def is_instance_of_class_without_marking(value: object, cls: type) -> bool:
    """True when `value` is an instance of `cls` (or of a subclass); the outcome is not marked as looked at."""
    return cls in type(value).__mro__


# SAFETY: the value has any class; the function reads only `type(value)`.
def is_failed_outcome(value: object) -> bool:
    """True when `value` is an object of a failed outcome class (`Not...`, `Maybe...`) or a declared error; the check does not mark it."""
    return isinstance(type(value), LookedAtKind)


def track_if_failed[O](value: O, call: str) -> O:
    """Lists the failed outcomes in `value` as not looked at: `value` itself, the member of a wait answer
    (`First(member, answer)`, `FirstOfList(index, answer)`) or the members of a tuple. Gives `value` back unchanged."""
    if is_failed_outcome(value):
        return track_failed_outcome(value, call)
    if isinstance(value, tuple):
        # SAFETY: `isinstance(value, tuple)` above holds; the members have any class.
        for member in typing_cast('tuple[object, ...]', value):
            _ = track_if_failed(member, call)
        # SAFETY: `value` is the argument itself (narrowed by `isinstance(value, tuple)`); its static type is `O`.
        return typing_cast('O', value)
    if type(value).__name__ in _FIRST_ANSWERS:
        inner = getattr(value, 'answer', None)
        if inner is not None:
            _ = track_if_failed(inner, call)
    return value


# SAFETY: the caller of `ignore` discards an outcome of any class; the function only compares it by identity and reads its class.
def discard_outcome(value: object) -> None:
    """Marks as looked at every failed outcome that `track_if_failed` lists for `value`: `value` itself, the member of
    a wait answer (`First(member, answer)`, `FirstOfList(index, answer)`) or the members of a tuple."""
    record_looked_at(value)
    if isinstance(value, tuple):
        # SAFETY: `isinstance(value, tuple)` above holds; the members have any class.
        for member in typing_cast('tuple[object, ...]', value):
            discard_outcome(member)
        return
    if type(value).__name__ in _FIRST_ANSWERS:
        inner = getattr(value, 'answer', None)
        if inner is not None:
            discard_outcome(inner)


_FIRST_ANSWERS: Final[frozenset[str]] = frozenset({'First', 'FirstOfList'})
"""The classes of the answers of `wait_first` and `wait_first_list`. By name: `_outcomes` imports this module when it loads."""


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


class _ReasonCodeValue(Protocol):
    @property
    def value(self) -> str: ...


class _ReasonWithCode(Protocol):
    @property
    def code(self) -> _ReasonCodeValue: ...


class _FailedOutcomeWithReason(Protocol):
    @property
    def reason(self) -> _ReasonWithCode: ...


# SAFETY: the caller passes a value that `is_failed_outcome` accepted; the function reads its class and `reason`.
def reason_code_of_failed_outcome(outcome: object) -> str:
    """The code of the reason of a failed outcome, or the code of a declared error."""
    errors_mod = sys.modules.get('horsies._errors')
    declared_error_kind = None if errors_mod is None else getattr(errors_mod, '_DeclaredErrorKind', None)
    if isinstance(declared_error_kind, type) and isinstance(type(outcome), declared_error_kind):
        code = error_code_of(type(outcome))
        if code is None:
            raise HorsiesDefect('outcome', f'{type(outcome).__name__} has no error code mark')
        return code
    # SAFETY: a failed outcome that is not a declared error is a `Not...` or `Maybe...` outcome; each has a `reason`.
    reason: _ReasonWithCode = typing_cast('_FailedOutcomeWithReason', outcome).reason
    return str(reason.code.value)


# SAFETY: the value has any class; the function reads only `type(value)`.
def is_maybe_outcome(value: object) -> bool:
    """True when `value` is an object of a `Maybe...` outcome class; the check does not mark it."""
    return isinstance(type(value), MaybeOutcomeKind)


# SAFETY: a body returns a value of any class; the function only asks whether it is an `Err`, whose error has any class too.
def _answers_of_the_body(returned: object) -> tuple[object, ...]:
    """What the body gives as its answer: the returned value, and the error inside a returned `Err`."""
    outcomes_mod = sys.modules.get('horsies._outcomes')
    err_cls = None if outcomes_mod is None else getattr(outcomes_mod, 'Err', None)
    if not (isinstance(err_cls, type) and isinstance(returned, err_cls)):
        return (returned,)
    # SAFETY: the isinstance above proves an `Err`; its error attribute has any class.
    return (returned, getattr(returned, 'error'))


# SAFETY: a body returns a value of any class; the function compares it by identity and reads its class.
def judge_body_end(returned: object, ledger: LookedAtLedger) -> BodyEnd:
    """What the end of a body means for its run. A Maybe outcome that nobody looked at comes first (the write may
    have happened, and no retry takes this end), then a certain failure that nobody looked at, then a returned failed
    outcome. The first one of each kind is named. A returned failed outcome, and a declared error that the body returns
    in an `Err`, count as looked at (they are the answer of the body). The core gives the end codes
    (`UNHANDLED_MAYBE_OUTCOME`, `UNHANDLED_FAILED_OUTCOME`, `FAILED_OUTCOME_RETURNED`) and their messages."""
    if ledger.has_open():
        answers = _answers_of_the_body(returned)
        open_outcomes = [
            entry for entry in ledger.not_looked_at() if all(entry.outcome is not answer for answer in answers)
        ]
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
