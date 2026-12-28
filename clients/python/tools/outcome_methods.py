"""Source text of the members of the outcome classes that carry behaviour (see gen_outcome_types.py)."""

from __future__ import annotations

EXTRA_FIELDS_OF_A_LOST_WRITE: tuple[str, ...] = (
    '_text: str | None = field(default=None, repr=False, compare=False)',
    '_decoder: Callable[[object], Any] | None = field(default=None, repr=False, compare=False)',
)

TYPE_PARAMETER_OF_A_LOST_WRITE: dict[str, str] = {
    'MaybeSent': 'R',
    'MaybeBatchSent': 'R',
    'MaybeStarted': 'R',
    'MaybeBatchStarted': 'R',
    'MaybeSignaled': 'S',
    'MaybeSignaledOrStarted': 'R, S',
    'MaybeRerun': 'R',
    'MaybeKeyedSent': 'R',
    'MaybeKeyedBatchSent': 'R',
    'MaybeKeyedStarted': 'R',
    'MaybeKeyedBatchStarted': 'R',
    'MaybeKeyedSignaled': 'S',
    'MaybeKeyedRerun': 'R',
}
"""The type parameters before the reason of each class of a write whose reply was lost, as the stub names them."""


def to_text_of(name: str) -> str:
    """The source of `to_text`. Only a lost reply has a text: an outcome that no call can tell (`OutcomeUnknowable`, from
    `app.repeat` and `app.held_answer`) has none, and a type checker refuses the call."""
    return f"""\
    def to_text(self: {name}[{TYPE_PARAMETER_OF_A_LOST_WRITE[name]}, LostReply]) -> str:
        if self._text is None:
            raise PerennialDefect('outcome.to_text', 'the core gave no text form for this lost call')
        return self._text"""

SENT_TYPE_MARKER = """\
    def _sent_type(self) -> S:
        raise PerennialDefect('_sent_type', 'a marker for the type checker; it has no value to give')"""

EXTRA_FIELDS: dict[str, tuple[str, ...]] = {
    name: EXTRA_FIELDS_OF_A_LOST_WRITE
    for name in TYPE_PARAMETER_OF_A_LOST_WRITE
}

PASSED_UP = """\
    def passed_up(self) -> Self:
        return self"""

METHODS: dict[tuple[str, str], str] = {
    ('Completed', 'passed_up'): PASSED_UP,
    ('NotCompleted', 'passed_up'): PASSED_UP,
    **{(name, 'to_text'): to_text_of(name) for name in EXTRA_FIELDS},
    ('MaybeSignaled', '_sent_type'): SENT_TYPE_MARKER,
    ('MaybeKeyedSignaled', '_sent_type'): SENT_TYPE_MARKER,
    ('MaybeSignaledOrStarted', '_sent_type'): SENT_TYPE_MARKER,
}

OK_ERR = '''\
@final
class Ok[T]:
    """The call worked. Also what a task or durable body returns on success."""

    __match_args__ = ('value',)
    __slots__ = ('_value',)
    _value: T

    def __init__(self, value: T) -> None:
        self._value = value

    @property
    def value(self) -> T:
        return self._value

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Ok):
            return False
        # SAFETY: the `isinstance` check above proved that `other` is an `Ok`; its payload type is unknown here.
        return bool(self._value == cast('Ok[object]', other)._value)

    def __hash__(self) -> int:
        return hash(('Ok', self._value))

    def __repr__(self) -> str:
        return f'Ok({self._value!r})'


@final
class Err[E]:
    """The call failed with `error` (a reason). Also what a body returns to end with a declared error."""

    __match_args__ = ('error',)
    __slots__ = ('_error',)
    _error: E

    def __init__(self, error: E) -> None:
        self._error = error

    @property
    def error(self) -> E:
        return self._error

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Err):
            return False
        # SAFETY: the `isinstance` check above proved that `other` is an `Err`; its payload type is unknown here.
        return bool(self._error == cast('Err[object]', other)._error)

    def __hash__(self) -> int:
        return hash(('Err', self._error))

    def __repr__(self) -> str:
        return f'Err({self._error!r})\''''

HELD_CALL = '''\
class HeldCall:
    """A call held in a caller transaction, of one verb (the base of the per-verb held calls; subclassed only by
    Perennial). After the commit Perennial applies it; `app.held_answer(call)` on a per-verb held call reads the
    answer of that verb. `to_text()` stores it; `HeldCall.parse(text)` reads it back as `AnyHeldCall`, whose
    variant a `match` narrows before `held_answer`."""

    __slots__ = ('_text', '_decoder')
    _text: str
    _decoder: HeldApply

    def __init__(self, text: str, decoder: HeldApply) -> None:
        self._text = text
        self._decoder = decoder

    @property
    def id(self) -> UUID:
        """The id of the held call. A `HeldCallRefusedEvent` of the call has the same id."""
        from perennial.core.held_calls import id_of_held_call_text

        return id_of_held_call_text(self._text)

    def to_text(self) -> str:
        return self._text

    @staticmethod
    def parse(text: str) -> Ok[AnyHeldCall] | Err[InvalidCall[ParseHeldCallInvalid]]:
        from perennial.core.held_calls import parse_held_call_text

        return parse_held_call_text(text)

    def __eq__(self, other: object) -> bool:
        # SAFETY: `type(other) is type(self)` proves that `other` is a `HeldCall` of the same class.
        return type(other) is type(self) and self._text == cast('HeldCall', other)._text

    def __hash__(self) -> int:
        return hash((type(self).__name__, self._text))

    def __repr__(self) -> str:
        return f'{type(self).__name__}({self._text!r})\''''

WHOLE_CLASSES: dict[str, str] = {'Ok': OK_ERR.split('\n\n\n@final\nclass Err')[0], 'HeldCall': HELD_CALL}
WHOLE_CLASSES['Err'] = '@final\nclass Err' + OK_ERR.split('\n\n\n@final\nclass Err')[1]

FUNCTIONS: dict[str, str] = {
    'parse_lost_call': '''\
def parse_lost_call(text: str) -> Ok[LostCall] | Err[InvalidCall[ParseInvalid]]:
    """Reads back the stored `to_text()` of any `Maybe...` outcome that `app.repeat` takes: the outcome of a call with a
    key is a `MaybeKeyed...`. Typed forms for one definition: `task.parse_lost_send`, `task.parse_lost_keyed_send`,
    `workflow.parse_lost_start`, `workflow.parse_lost_keyed_start`."""
    from perennial.core.lost_calls import parse_lost_call_text

    return parse_lost_call_text(text)''',
    'ignore': '''\
def ignore(outcome: AnyOutcome | Error) -> None:
    """The one deliberate discard of an outcome: it counts as looked at, so a failure there does not end the body.
    `_ = <perennial call>` is not a discard: Perennial cannot see it, and `perennial check` names the line
    (`OUTCOME_DISCARDED_WITHOUT_IGNORE`)."""
    discard_outcome(outcome)''',
}


REASON_BASE = '''\
class Reason:
    """Base of every reason (subclassed only by Perennial). `match reason.retry` answers "what must change before a
    second try can work" for every reason of every call."""

    __slots__ = ('_code', '_retry', '_subject', '_detail')

    def __init__(self, *, code: AnyCode, retry: RetryCondition, subject: ReasonSubject, detail: str | None) -> None:
        self._code = code
        self._retry = retry
        self._subject = subject
        self._detail = detail

    @property
    def code(self) -> AnyCode:
        return self._code

    @property
    def retry(self) -> RetryCondition:
        return self._retry

    @property
    def subject(self) -> ReasonSubject:
        return self._subject

    @property
    def detail(self) -> str | None:
        """Text for a log line. `None` when the core gave no message (a `BuiltInFailure` that carries none)."""
        return self._detail

    def _values(self) -> tuple[object, ...]:
        names: list[str] = []
        for klass in type(self).__mro__:
            # SAFETY: every class of this hierarchy declares `__slots__` as a tuple of attribute names (or none).
            names.extend(cast('tuple[str, ...]', getattr(klass, '__slots__', ())))
        # kein-slop: ignore[no-dynamic-getattr] -- the names are the `__slots__` of the class and its bases
        return tuple(getattr(self, name) for name in names)

    def __eq__(self, other: object) -> bool:
        # SAFETY: `type(other) is type(self)` proves that `other` is a `Reason` of the same class.
        return type(other) is type(self) and cast('Reason', other)._values() == self._values()

    def __hash__(self) -> int:
        return hash((type(self).__name__, self._code, self._detail))

    def __repr__(self) -> str:
        return f'{type(self).__name__}(code={self._code!r}, detail={self._detail!r})'
'''

REASON_WITH_DETAIL = '''\
class _ReasonWithDetail(Reason):
    """A reason whose `detail` is always text. Only `BuiltInFailure` can lack one (the core gave no message)."""

    __slots__ = ()

    @property
    def detail(self) -> str:
        detail = self._detail
        if detail is None:
            raise PerennialDefect('reason.detail', f'the reason {type(self).__name__} was built with no detail text')
        return detail
'''

RETRY_NEVER_NO_MESSAGE = '''\
class _RetryNeverNoMessage(Reason):
    __slots__ = ()

    def __init__(self, *, code: AnyCode, subject: ReasonSubject, detail: str | None) -> None:
        super().__init__(code=code, retry=RetryCondition.NEVER, subject=subject, detail=detail)

    @property
    def retry(self) -> Literal[RetryCondition.NEVER]:
        return RetryCondition.NEVER
'''

DEFECT = '''\
class PerennialDefect(Exception):
    """A defect of the code or an unrecoverable failure: it raises at once and is never a reason. Examples: a second
    `ctx.reply` to one signal, a value over its size limit in a progress write, the app called inside a worker child
    process, a blocking client on an event loop thread, corrupt stored bytes."""

    subject: str
    cause: str

    def __init__(self, subject: str, cause: str) -> None:
        self.subject = subject
        self.cause = cause
        super().__init__(f'{subject}: {cause}')
'''

RETRY_BASE_NAMES: dict[str, str] = {
    '_RetryAfterCallChange': 'AFTER_CALL_CHANGE',
    '_RetryNever': 'NEVER',
    '_RetryAfterDeploymentChange': 'AFTER_DEPLOYMENT_CHANGE',
    '_RetryLater': 'LATER',
    '_RetryAfterTargetStateChange': 'AFTER_TARGET_STATE_CHANGE',
    '_RetryReconcileByIds': 'RECONCILE_BY_IDS',
    '_RetryAfterCallerTransactionRestart': 'AFTER_CALLER_TRANSACTION_RESTART',
}


def _retry_base(name: str, member: str) -> str:
    return (
        f'class {name}(_ReasonWithDetail):\n'
        '    __slots__ = ()\n\n'
        '    def __init__(self, *, code: AnyCode, subject: ReasonSubject, detail: str) -> None:\n'
        f'        super().__init__(code=code, retry=RetryCondition.{member}, subject=subject, detail=detail)\n\n'
        '    @property\n'
        f'    def retry(self) -> Literal[RetryCondition.{member}]:\n'
        f'        return RetryCondition.{member}'
    )


WHOLE_CLASSES['Reason'] = REASON_BASE
WHOLE_CLASSES['_ReasonWithDetail'] = REASON_WITH_DETAIL.rstrip('\n')
WHOLE_CLASSES['_RetryNeverNoMessage'] = RETRY_NEVER_NO_MESSAGE.rstrip('\n')
WHOLE_CLASSES['PerennialDefect'] = DEFECT
for _name, _member in RETRY_BASE_NAMES.items():
    WHOLE_CLASSES[_name] = _retry_base(_name, _member)
