"""The forms of a retry policy: the declared policy of a task for the check of the core, and the stored options of a
step's task."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

from datetime import timedelta
from functools import lru_cache
from typing import TYPE_CHECKING

import horsies._core as _core
from horsies._reasons import BuiltInCode, HorsiesDefect
from horsies._class_markers import error_code_of
from horsies.core.bridge_dict import BridgeDict

if TYPE_CHECKING:
    from horsies._definitions import Retry
    from horsies._errors import Error


def td_us(td: timedelta) -> int:
    return (td.days * 86_400 + td.seconds) * 1_000_000 + td.microseconds


def _fixed_delay(retry: Retry) -> timedelta:
    """The delay of a FIXED policy. `Retry.fixed` always sets it: a FIXED policy without one is a defect."""
    if retry._delay is None:
        raise HorsiesDefect('compile.retry', 'a FIXED retry policy has no delay; Retry.fixed always sets it')
    return retry._delay


def _exponential_base(retry: Retry) -> timedelta:
    """The base delay of an EXPONENTIAL policy. `Retry.exponential` always sets it: a policy without one is a defect."""
    if retry._base is None:
        raise HorsiesDefect('compile.retry', 'an EXPONENTIAL retry policy has no base delay; Retry.exponential always sets it')
    return retry._base


def _unknown_kind(kind: str) -> HorsiesDefect:
    return HorsiesDefect('compile.retry', f'a retry policy has the kind {kind!r}; it is NONE, FIXED or EXPONENTIAL')


def _retry_code_declaration(item: type[Error] | BuiltInCode | str) -> dict[str, str]:
    """One entry of `Retry.on` with its kind: a built-in code, or a code that the task declares (a declared error class
    or a code text; the check of the task refuses a text that the task does not declare). Another value, from an
    untyped caller, is a defect."""
    match item:
        case BuiltInCode():
            return {'kind': 'BUILT_IN', 'code': item.value}
        case str() | type():
            return {'kind': 'DECLARED', 'code': retry_entry_code(item)}
        case _:
            raise HorsiesDefect('Retry.on', f'an entry is {item!r}; it is a built-in code, a declared error class or a code text')


def retry_declaration(retry: Retry | None) -> BridgeDict | None:
    """The retry policy of a task as the client declares it, for the check of the core: each retry code with its kind,
    the attempts, the jitter and the waits in whole microseconds. Every number is as given: the check refuses a number
    outside its bound (`VALUE_OUT_OF_BOUND`) and builds the stored options. `None` for no retry. Pure."""
    if retry is None:
        return None
    backoff: BridgeDict
    match retry._kind:
        case 'NONE':
            return None
        case 'FIXED':
            backoff = {'kind': 'FIXED', 'intervals_micros': [td_us(_fixed_delay(retry))]}
        case 'EXPONENTIAL':
            max_delay = retry._max_delay
            backoff = {
                'kind': 'EXPONENTIAL',
                'base_micros': td_us(_exponential_base(retry)),
                'max_delay_micros': None if max_delay is None else td_us(max_delay),
            }
        case other:
            raise _unknown_kind(other)
    return {
        'codes': [_retry_code_declaration(item) for item in retry._on],
        'max_attempts': retry._max_attempts,
        'jitter_percent': retry._jitter_pct,
        'backoff': backoff,
    }


# SAFETY: `item` is an entry of `Retry.on` that an untyped caller may give as any value; the match takes a built-in code, a class and a text and refuses any other with `HorsiesDefect`.
def retry_entry_code(item: object) -> str:
    """The code text of one entry of `Retry.on`: a built-in code, a declared error class, or a code text (the check of
    the task then refuses a text that the task does not declare)."""
    match item:
        case BuiltInCode():
            return item.value
        case str():
            return item
        case type():
            code = error_code_of(item)
            return code if code is not None else item.__name__
        case _:
            raise HorsiesDefect('Retry.on', f'an entry is {item!r}; it is a built-in code, a declared error class or a code text')


def retry_code_strings(retry: Retry) -> list[str]:
    return [retry_entry_code(item) for item in retry._on]


@lru_cache(maxsize=256)
def _cached_stored_step_options_bytes(
    kind: str,
    max_attempts: int,
    base: timedelta | None,
    max_delay: timedelta | None,
    delay: timedelta | None,
    jitter_pct: int,
    on: tuple[object, ...],
    timeout: timedelta | None,
    retry_ref: Retry,
) -> bytes | None:
    _ = (kind, max_attempts, base, max_delay, delay, jitter_pct, on)
    declaration = retry_declaration(retry_ref)
    if declaration is None:
        return None
    text = _core.stored_step_options(declaration, None if timeout is None else td_us(timeout))
    return None if text is None else text.encode('utf-8')


def stored_step_options_bytes(retry: Retry | None, timeout: timedelta | None) -> bytes | None:
    """UTF-8 bytes of the stored `task_options` text for an inline or database step, cached by policy and timeout."""
    if retry is None or retry._kind == 'NONE':
        return None
    return _cached_stored_step_options_bytes(
        retry._kind,
        retry._max_attempts,
        retry._base,
        retry._max_delay,
        retry._delay,
        retry._jitter_pct,
        retry._on,
        timeout,
        retry,
    )


def stored_step_options(retry: Retry | None, timeout: timedelta | None) -> str | None:
    """The stored `task_options` text that the core writes for the retry of an inline or database step, from the
    typed retry declaration and timeout. `None` when the task has no retry policy. Pure."""
    encoded = stored_step_options_bytes(retry, timeout)
    return None if encoded is None else encoded.decode('utf-8')
