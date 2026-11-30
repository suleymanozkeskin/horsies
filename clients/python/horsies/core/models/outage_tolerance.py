"""What the workers of an app do while the database is away
(`AppConfig.database_outage_tolerance`).

The app declares one of two values, with no default:

- `OutageTolerance.none()`: the worker holds no result through an outage.
- `OutageTolerance.tolerate(duration=..., held_results_budget=...)`: the
  worker rides through an outage of `duration` and holds finished results up
  to `held_results_budget` bytes.

A worker profile may replace the budget (`WorkerProfile.held_results_budget`).
Each value is built through its own check: a value outside its bound raises
`ConfigurationError` with the code `OUTAGE_TOLERANCE_INVALID`.
"""

from datetime import timedelta
from typing import Annotated, ClassVar, Final, Literal, Union

from pydantic import BaseModel, ConfigDict, Field, model_validator

from horsies._catalog.worker_manifest import (
    HELD_RESULTS_BUDGET_BYTES_MAX,
    OUTAGE_DURATION_MS_MAX,
)
from horsies.core.errors import ConfigurationError, HorsiesErrorCode

_BYTES_PER_KIBIBYTE: Final = 1024
_BYTES_PER_MEBIBYTE: Final = 1024 * _BYTES_PER_KIBIBYTE
_BYTES_PER_GIBIBYTE: Final = 1024 * _BYTES_PER_MEBIBYTE
_MICROSECONDS_PER_MILLISECOND: Final = 1000


def duration_not_positive(value_ms: int) -> ConfigurationError:
    """The refusal of an outage duration below one millisecond. Pure."""
    return ConfigurationError(
        message='the outage duration must be at least 1 ms',
        code=HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID,
        notes=[f'got {value_ms} ms'],
        help_text='use OutageTolerance.none() for no tolerance',
    )


def duration_not_whole_milliseconds(value: timedelta) -> ConfigurationError:
    """The refusal of an outage duration with a part below one millisecond.
    Pure."""
    return ConfigurationError(
        message='the outage duration must be a whole number of milliseconds',
        code=HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID,
        notes=[f'got {value!r}'],
        help_text='give whole milliseconds, for example timedelta(seconds=60)',
    )


def duration_above_maximum(value_ms: int) -> ConfigurationError:
    """The refusal of an outage duration above the longest fail-closed
    window. Pure."""
    return ConfigurationError(
        message='the outage duration is above the maximum',
        code=HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID,
        notes=[f'got {value_ms} ms', f'the maximum is {OUTAGE_DURATION_MS_MAX} ms'],
        help_text=(
            'the maximum is half of the largest running_stale_threshold_ms; '
            'declare a shorter duration'
        ),
    )


def budget_not_positive() -> ConfigurationError:
    """The refusal of a held results budget of zero bytes. Pure."""
    return ConfigurationError(
        message='the held results budget must be at least 1 byte',
        code=HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID,
        notes=['got 0 bytes'],
        help_text='use OutageTolerance.none() to hold no result',
    )


def budget_above_maximum(value_bytes: int) -> ConfigurationError:
    """The refusal of a held results budget above the largest budget. Pure."""
    return ConfigurationError(
        message='the held results budget is above the maximum',
        code=HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID,
        notes=[
            f'got {value_bytes} bytes',
            f'the maximum is {HELD_RESULTS_BUDGET_BYTES_MAX} bytes',
        ],
        help_text='check the unit: bytes, kibibytes, mebibytes or gibibytes',
    )


class ByteSize(BaseModel):
    """A count of whole bytes, built by `ByteSize.bytes`,
    `ByteSize.kibibytes`, `ByteSize.mebibytes` or `ByteSize.gibibytes`.

    Any count is a size; the budget checks bound it where it is used (`ToleratedOutage`, `WorkerProfile.held_results_budget`).
    """

    model_config: ClassVar[ConfigDict] = ConfigDict(extra='forbid', frozen=True)

    size_bytes: int = Field(..., description='The size in whole bytes')

    @classmethod
    def bytes(cls, count: int) -> 'ByteSize':
        """`count` bytes."""
        return cls(size_bytes=count)

    @classmethod
    def kibibytes(cls, count: int) -> 'ByteSize':
        """`count` kibibytes (1,024 bytes)."""
        return cls(size_bytes=count * _BYTES_PER_KIBIBYTE)

    @classmethod
    def mebibytes(cls, count: int) -> 'ByteSize':
        """`count` mebibytes (1,048,576 bytes)."""
        return cls(size_bytes=count * _BYTES_PER_MEBIBYTE)

    @classmethod
    def gibibytes(cls, count: int) -> 'ByteSize':
        """`count` gibibytes (1,073,741,824 bytes)."""
        return cls(size_bytes=count * _BYTES_PER_GIBIBYTE)


def check_held_results_budget(budget: ByteSize) -> ByteSize:
    """`budget` when it is from 1 byte to the largest budget. Pure.

    Raises `ConfigurationError` (`OUTAGE_TOLERANCE_INVALID`) for a budget
    of zero bytes or above the maximum.
    """
    if budget.size_bytes <= 0:
        raise budget_not_positive()
    if budget.size_bytes > HELD_RESULTS_BUDGET_BYTES_MAX:
        raise budget_above_maximum(budget.size_bytes)
    return budget


def check_outage_duration_ms(duration_ms: int) -> int:
    """`duration_ms` when it is from 1 ms to the longest outage duration.
    Pure.

    Raises `ConfigurationError` (`OUTAGE_TOLERANCE_INVALID`) for a duration
    below 1 ms or above the maximum.
    """
    if duration_ms <= 0:
        raise duration_not_positive(duration_ms)
    if duration_ms > OUTAGE_DURATION_MS_MAX:
        raise duration_above_maximum(duration_ms)
    return duration_ms


class NoOutageTolerance(BaseModel):
    """The worker holds no result through an outage, and no budget exists.
    Every derivation takes the outage duration as zero."""

    model_config: ClassVar[ConfigDict] = ConfigDict(extra='forbid', frozen=True)

    kind: Literal['none'] = 'none'


class ToleratedOutage(BaseModel):
    """The worker rides through an outage of `duration_ms` milliseconds and
    holds finished results up to `held_results_budget_bytes` bytes. Both
    values are required, and both are checked when the value is built."""

    model_config: ClassVar[ConfigDict] = ConfigDict(extra='forbid', frozen=True)

    kind: Literal['tolerate'] = 'tolerate'
    duration_ms: int
    held_results_budget_bytes: int

    @model_validator(mode='after')
    def check_values(self) -> 'ToleratedOutage':
        """Refuse a duration or a budget outside its bound."""
        check_outage_duration_ms(self.duration_ms)
        check_held_results_budget(ByteSize.bytes(self.held_results_budget_bytes))
        return self


OutageToleranceSetting = Annotated[
    Union[NoOutageTolerance, ToleratedOutage],
    Field(discriminator='kind'),
]
"""What the workers of the app do while the database is away."""


class OutageTolerance:
    """The constructors of `OutageToleranceSetting`:
    `OutageTolerance.none()` and `OutageTolerance.tolerate(...)`."""

    def __init__(self) -> None:
        raise TypeError(
            'OutageTolerance is not built: call OutageTolerance.none() or '
            'OutageTolerance.tolerate(duration=..., held_results_budget=...)'
        )

    @staticmethod
    def none() -> NoOutageTolerance:
        """No tolerance: the worker holds no result through an outage."""
        return NoOutageTolerance()

    @staticmethod
    def tolerate(
        *,
        duration: timedelta,
        held_results_budget: ByteSize,
    ) -> ToleratedOutage:
        """A tolerance of `duration` with `held_results_budget`; both are
        required.

        Raises `ConfigurationError` (`OUTAGE_TOLERANCE_INVALID`) for a
        duration that is not a whole number of milliseconds, below 1 ms or
        above the maximum, and for a budget of zero bytes or above the
        maximum. The duration is checked first.
        """
        if duration.microseconds % _MICROSECONDS_PER_MILLISECOND != 0:
            raise duration_not_whole_milliseconds(duration)
        duration_ms = (
            duration.days * 86_400_000
            + duration.seconds * 1000
            + duration.microseconds // _MICROSECONDS_PER_MILLISECOND
        )
        return ToleratedOutage(
            duration_ms=check_outage_duration_ms(duration_ms),
            held_results_budget_bytes=check_held_results_budget(
                held_results_budget,
            ).size_bytes,
        )
