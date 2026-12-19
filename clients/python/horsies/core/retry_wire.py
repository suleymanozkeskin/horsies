"""The text forms of a retry policy: the manifest entry of a task and the stored options of a step's task."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import json
from datetime import timedelta
from typing import TYPE_CHECKING

from horsies._reasons import BuiltInCode, HorsiesDefect
from horsies._class_markers import error_code_of

if TYPE_CHECKING:
    from horsies._definitions import Retry


def td_us(td: timedelta) -> int:
    return (td.days * 86_400 + td.seconds) * 1_000_000 + td.microseconds


def retry_dict(retry: Retry | None) -> dict[str, object] | None:
    """The manifest entry of a retry policy: the attempts as declared (the core refuses a count outside 2 to 32,767 and
    stores one fewer retries). `None` for no retry."""
    if retry is None or retry._kind == 'NONE':
        return None
    codes = retry_code_strings(retry)
    if retry._kind == 'FIXED':
        if retry._delay is None:
            raise HorsiesDefect('compile.retry', 'a FIXED retry policy has no delay; Retry.fixed always sets it')
        delay_us = td_us(retry._delay)
        return {
            'kind': 'FIXED',
            'intervals_us': [delay_us],
            'max_attempts': retry._max_attempts,
            'jitter_pct': retry._jitter_pct,
            'retry_for': codes,
        }
    if retry._base is None:
        raise HorsiesDefect('compile.retry', 'an EXPONENTIAL retry policy has no base delay; Retry.exponential always sets it')
    base_us = td_us(retry._base)
    max_delay_us = td_us(retry._max_delay) if retry._max_delay is not None else None
    return {
        'kind': 'EXPONENTIAL',
        'base_us': base_us,
        'max_attempts': retry._max_attempts,
        'jitter_pct': retry._jitter_pct,
        'max_delay_us': max_delay_us,
        'retry_for': codes,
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


def _retries_of(policy: dict[str, object]) -> int:
    """The retries of a manifest policy: one fewer than its attempts. The check of the core refused a count outside 2 to
    32,767 before a step runs."""
    attempts = policy['max_attempts']
    if not isinstance(attempts, int):
        raise HorsiesDefect('stored_step_options', f'the manifest policy has the attempts {attempts!r}; it is an int')
    return attempts - 1


def stored_step_options(retry: Retry | None, timeout: timedelta | None) -> str | None:
    """The stored `task_options` text that the core reads for the retry of an inline or database step: `retry_policy`
    and `timeout_micros` (the keys of a stored options text; the core reads only `retry_policy` here). `None` when the
    task has no retry policy: the step then has one attempt. Pure."""
    policy = retry_dict(retry)
    if policy is None:
        return None
    match policy['kind']:
        case 'FIXED':
            stored_policy: dict[str, object] = {
                'max_retries': _retries_of(policy),
                'intervals_micros': policy['intervals_us'],
                'backoff_strategy': 'fixed',
                'jitter_percent': policy['jitter_pct'],
                'retry_for': policy['retry_for'],
            }
        case 'EXPONENTIAL':
            stored_policy = {
                'max_retries': _retries_of(policy),
                'intervals_micros': [policy['base_us']],
                'backoff_strategy': 'exponential',
                'jitter_percent': policy['jitter_pct'],
                'retry_for': policy['retry_for'],
            }
            if policy['max_delay_us'] is not None:
                stored_policy['max_delay_micros'] = policy['max_delay_us']
        case other:
            raise HorsiesDefect('stored_step_options', f'the manifest policy has the kind {other!r}; it is FIXED or EXPONENTIAL')
    return json.dumps(
        {'retry_policy': stored_policy, 'good_until': None, 'timeout_micros': None if timeout is None else td_us(timeout)}
    )
