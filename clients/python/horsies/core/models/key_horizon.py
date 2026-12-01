"""The idempotency key horizon: how long a key holds its task after the end
of that task.

A horizon is declared at three levels:

- the app: `AppConfig.idempotency_key_horizon`, required;
- the task: `@app.task(..., idempotency_key_horizon=...)`, optional;
- the key: `IdempotencyKey(key, horizon=...)` in `with_options`, optional.

A send takes the key's horizon, else the task's, else the app's
(`resolve_key_horizon`). Each value is from 1 microsecond to 1825 days
(`check_key_horizon`), and at most the retention period of the send's class
(`horsies._core.key_horizon_refusal`; the core checks it again at the send).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Literal, final

from horsies._catalog.worker_manifest import (
    KEY_HORIZON_MICROS_MAX,
    KEY_HORIZON_MICROS_MIN,
)
from horsies.core.errors import ConfigurationError, HorsiesErrorCode

_ONE_MICROSECOND: Final = timedelta(microseconds=1)

KEY_HORIZON_MAX: Final = timedelta(microseconds=KEY_HORIZON_MICROS_MAX)
"""The longest key horizon: 1825 days, the longest retention period."""


def key_horizon_error(value: object, *, field: str) -> ConfigurationError | None:
    """The refusal of `value` as the key horizon of `field`, or `None` for a
    `timedelta` from 1 microsecond to 1825 days. Pure.

    Typed as `object`: this is a boundary, and a caller without a type
    checker can pass any value. The refusal has the code
    `KEY_HORIZON_INVALID`.
    """
    match value:
        case timedelta() as horizon:
            micros = horizon // _ONE_MICROSECOND
            if KEY_HORIZON_MICROS_MIN <= micros <= KEY_HORIZON_MICROS_MAX:
                return None
            return ConfigurationError(
                message=f'{field} is outside its bound',
                code=HorsiesErrorCode.KEY_HORIZON_INVALID,
                notes=[
                    f'got {horizon!r}',
                    f'a key horizon is from 1 microsecond to {KEY_HORIZON_MAX.days} days',
                ],
                help_text='declare how late a repeat of the send can arrive, for example timedelta(days=1)',
            )
        case _:
            return ConfigurationError(
                message=f'{field} is not a timedelta',
                code=HorsiesErrorCode.KEY_HORIZON_INVALID,
                notes=[f'got {type(value).__name__}'],
                help_text='declare the horizon as a timedelta, for example timedelta(days=1)',
            )


def check_key_horizon(value: object, *, field: str) -> timedelta:
    """`value` when it is a key horizon (`key_horizon_error`). Pure.

    Raises `ConfigurationError` (`KEY_HORIZON_INVALID`) otherwise.
    """
    match key_horizon_error(value, field=field):
        case None:
            assert isinstance(value, timedelta), 'key_horizon_error accepts a timedelta only'
            return value
        case ConfigurationError() as refused:
            raise refused


def key_horizon_micros(horizon: timedelta) -> int:
    """`horizon` in whole microseconds, the resolution of `timedelta`, so the
    count is exact. Pure.

    `horizon` passed `check_key_horizon`; a count outside the bounds is a
    defect and fails an assertion.
    """
    micros = horizon // _ONE_MICROSECOND
    assert KEY_HORIZON_MICROS_MIN <= micros <= KEY_HORIZON_MICROS_MAX, (
        f'a checked key horizon is from {KEY_HORIZON_MICROS_MIN} to '
        f'{KEY_HORIZON_MICROS_MAX} microseconds; got {micros}'
    )
    return micros


def resolve_key_horizon(
    app: timedelta,
    task: timedelta | None,
    key: timedelta | None,
) -> timedelta:
    """The horizon of a keyed send: the key's, else the task's, else the
    app's. `task` and `key` are `None` when that level declares none. Pure."""
    match key, task:
        case timedelta() as horizon, _:
            return horizon
        case None, timedelta() as horizon:
            return horizon
        case None, None:
            return app


@dataclass(frozen=True, slots=True)
class SendKey:
    """The idempotency key of one send and its resolved horizon in
    microseconds, as the broker takes it (`PostgresBroker.enqueue_async`).
    The broker checks that the key encodes as UTF-8, then hands both to the
    core (`horsies._core.SentKey`), which checks the rest."""

    key: str
    horizon_micros: int


@dataclass(frozen=True, slots=True)
class TaskKeyHorizon:
    """The key horizon of a registered task's keyed sends that name no
    horizon of their own: the task's (`source='task'`), else the app's
    (`source='app'`)."""

    horizon: timedelta
    source: Literal['task', 'app']


@final
class IdempotencyKey:
    """An idempotency key with its own key horizon, for one send:
    `with_options(idempotency_key=IdempotencyKey('receipt:42', horizon=timedelta(days=3)))`.

    `horizon` replaces the task's and the app's horizon for this send; with
    `None` the key takes them, as a plain `str` key does. The horizon is
    checked here: a value outside 1 microsecond to 1825 days raises
    `ConfigurationError` (`KEY_HORIZON_INVALID`). The send checks the key
    text and the cap: a horizon above the retention period of the send's
    class is `VALIDATION_FAILED`, and nothing is written.
    """

    __slots__ = ('_key', '_horizon')

    def __init__(self, key: str, *, horizon: timedelta | None = None) -> None:
        self._key: Final = key
        self._horizon: Final = (
            None if horizon is None
            else check_key_horizon(horizon, field='IdempotencyKey.horizon')
        )

    @property
    def key(self) -> str:
        """The key text."""
        return self._key

    @property
    def horizon(self) -> timedelta | None:
        """The key's horizon, or `None` when the key takes the task's or the
        app's."""
        return self._horizon

    def __repr__(self) -> str:
        return f'IdempotencyKey({self._key!r}, horizon={self._horizon!r})'

    def __eq__(self, other: object) -> bool:
        match other:
            case IdempotencyKey():
                return self._key == other._key and self._horizon == other._horizon
            case _:
                return NotImplemented

    def __hash__(self) -> int:
        return hash((self._key, self._horizon))
