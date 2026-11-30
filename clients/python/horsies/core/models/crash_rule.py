"""The crash rule of a task: what a worker crash (`WORKER_CRASHED`) does to
it, derived from its retry policy. `horsies check` prints one line per task.

- `WORKER_CRASHED` is not in `retry_for`, or the task has no retry policy:
  the task ends `FAILED`; its body started at most once.
- `WORKER_CRASHED` is in `retry_for`: a crash starts a new attempt, up to
  `max_retries + 1` attempts; the body can run more than once.

The Rust client prints the same lines (`CrashRule` of `horsies-core`).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final, assert_never

from horsies._catalog.task_codes import OperationalCode
from horsies.core.models.tasks import MAX_RETRY_ATTEMPTS
from horsies.core.codec.json_io import loads_json
from horsies.core.types.result import Err, Ok, Result, is_err

MAX_ATTEMPTS: Final = MAX_RETRY_ATTEMPTS + 1
"""The most attempts of a task: the first run and `MAX_RETRY_ATTEMPTS`
retries (the `attempt BETWEEN 1 AND 21` check of the attempt table)."""

_MIN_MAX_RETRIES: Final = 1


@dataclass(frozen=True)
class EndsFailed:
    """The task ends `FAILED` with `WORKER_CRASHED`; its body started at
    most once."""


@dataclass(frozen=True)
class RetriedUpTo:
    """A crash starts a new attempt, up to `attempts` attempts in all
    (2 to `MAX_ATTEMPTS`); the body can run more than once."""

    attempts: int


CrashRule = EndsFailed | RetriedUpTo


@dataclass(frozen=True)
class StoredOptionsUnreadable:
    """The stored task options do not hold a readable retry policy."""

    cause: str


def crash_rule_text(rule: CrashRule) -> str:
    """The line of `horsies check` after the task name. Pure."""
    match rule:
        case EndsFailed():
            return 'ends FAILED; the body ran at most once'
        case RetriedUpTo(attempts=attempts):
            return f'retried, at most {attempts} attempts; the body can run more than once'
        case _ as unreachable:
            assert_never(unreachable)


def crash_rule_of_stored_options(
    task_options_json: str | None,
) -> Result[CrashRule, StoredOptionsUnreadable]:
    """The crash rule of a task from its stored task options (`None`: a task
    with no options). Pure.

    Errors: `StoredOptionsUnreadable` when the text is not a JSON object,
    or its retry policy lists `WORKER_CRASHED` with a `max_retries` that is
    not an integer from 1 to `MAX_RETRY_ATTEMPTS`. `Horsies.check` refuses
    such options first.
    """
    if task_options_json is None:
        return Ok(EndsFailed())
    parsed = loads_json(task_options_json)
    if is_err(parsed):
        return Err(StoredOptionsUnreadable(f'task options are not JSON: {parsed.err_value}'))
    options = parsed.ok_value
    if not isinstance(options, dict):
        return Err(StoredOptionsUnreadable('task options are not a JSON object'))
    policy = options.get('retry_policy')
    if policy is None:
        return Ok(EndsFailed())
    if not isinstance(policy, dict):
        return Err(StoredOptionsUnreadable('retry_policy is not a JSON object'))
    retry_for = policy.get('retry_for')
    if not isinstance(retry_for, list):
        return Err(StoredOptionsUnreadable('retry_policy.retry_for is not a list'))
    if OperationalCode.WORKER_CRASHED.value not in retry_for:
        return Ok(EndsFailed())
    max_retries = policy.get('max_retries')
    if (
        isinstance(max_retries, bool)
        or not isinstance(max_retries, int)
        or not _MIN_MAX_RETRIES <= max_retries <= MAX_RETRY_ATTEMPTS
    ):
        return Err(
            StoredOptionsUnreadable(
                f'retry_policy.max_retries must be an integer from {_MIN_MAX_RETRIES} '
                f'to {MAX_RETRY_ATTEMPTS}, got {max_retries!r}'
            )
        )
    return Ok(RetriedUpTo(attempts=max_retries + 1))
