"""The forms of a retry policy: the declared policy of a task for the check of the core, and the stored options of a
step's task."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import json
from datetime import timedelta
from typing import TYPE_CHECKING

from horsies._reasons import BuiltInCode, HorsiesDefect
from horsies._class_markers import error_code_of
from horsies.core.bridge_dict import BridgeDict

if TYPE_CHECKING:
    from horsies._definitions import Retry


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


# SAFETY: `item` is an entry of `Retry.on` as an untyped caller gives it; the arms read each accepted form and refuse
# any other value as a defect, as `retry_entry_code` does.
def _retry_code_declaration(item: object) -> dict[str, str]:
    """One entry of `Retry.on` with its kind: a built-in code, or a code that the task declares (a declared error class
    or a code text; the check of the task refuses a text that the task does not declare)."""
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


def stored_step_options(retry: Retry | None, timeout: timedelta | None) -> str | None:
    """The stored `task_options` text that the core reads for the retry of an inline or database step: `retry_policy`
    and `timeout_micros` (the keys of a stored options text; the core reads only `retry_policy` here). `None` when the
    task has no retry policy: the step then has one attempt. The check of the core refused attempts outside 2 to 32,767
    before a step runs. Pure."""
    if retry is None:
        return None
    stored_policy: dict[str, object]
    match retry._kind:
        case 'NONE':
            return None
        case 'FIXED':
            stored_policy = {
                'max_retries': retry._max_attempts - 1,
                'intervals_micros': [td_us(_fixed_delay(retry))],
                'backoff_strategy': 'fixed',
                'jitter_percent': retry._jitter_pct,
                'retry_for': retry_code_strings(retry),
            }
        case 'EXPONENTIAL':
            stored_policy = {
                'max_retries': retry._max_attempts - 1,
                'intervals_micros': [td_us(_exponential_base(retry))],
                'backoff_strategy': 'exponential',
                'jitter_percent': retry._jitter_pct,
                'retry_for': retry_code_strings(retry),
            }
            if retry._max_delay is not None:
                stored_policy['max_delay_micros'] = td_us(retry._max_delay)
        case other:
            raise _unknown_kind(other)
    return json.dumps(
        {'retry_policy': stored_policy, 'good_until': None, 'timeout_micros': None if timeout is None else td_us(timeout)}
    )
