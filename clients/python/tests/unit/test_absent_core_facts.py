"""A fact that the core always gives, and that is missing, is a `HorsiesDefect` with its subject: no literal takes its place."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast

import pytest

from horsies._context import _ChangeMember
from horsies._definitions import EndHook, Retry
from horsies._reasons import HorsiesDefect
from horsies.core import codec
from horsies.core.caller_tx import _generic_rowcount  # pyright: ignore[reportPrivateUsage]
from horsies.core.compile import _retry_dict  # pyright: ignore[reportPrivateUsage]
from horsies.core.durable import (
    _declared_signal_name,  # pyright: ignore[reportPrivateUsage]
    _limit_key_digest_of,  # pyright: ignore[reportPrivateUsage]
    _published_value_name,  # pyright: ignore[reportPrivateUsage]
    workflow_hook_version,
)

_ENDED_AT = datetime(2026, 1, 1, tzinfo=timezone.utc)


class _UndecoratedSignal:
    pass


def test_a_signal_class_without_a_declared_name_is_a_defect_with_the_subject() -> None:
    with pytest.raises(HorsiesDefect) as raised:
        _declared_signal_name(_UndecoratedSignal, 'ctx.wait_first')
    assert raised.value.subject == 'ctx.wait_first'
    assert '_UndecoratedSignal' in raised.value.cause


def test_a_published_change_member_without_a_value_name_is_a_defect() -> None:
    member = _ChangeMember[Any](kind='PUBLISHED', is_workflow=True, run_uuid=cast('Any', SimpleNamespace()), published_name=None)
    with pytest.raises(HorsiesDefect) as raised:
        _published_value_name(member)
    assert 'published value name' in raised.value.cause


def test_a_published_change_member_gives_its_value_name() -> None:
    member = _ChangeMember[Any](kind='PUBLISHED', is_workflow=True, run_uuid=cast('Any', SimpleNamespace()), published_name='progress')
    assert _published_value_name(member) == 'progress'


def test_a_workflow_end_hook_whose_target_is_no_workflow_is_a_defect() -> None:
    hook = EndHook('WORKFLOW_VERSION', cast('Any', SimpleNamespace(name='t')), None)
    with pytest.raises(HorsiesDefect) as raised:
        workflow_hook_version(hook)
    assert raised.value.subject == 'end_hook'


def test_an_input_field_run_limit_without_a_key_function_is_a_defect() -> None:
    limit = SimpleNamespace(_scope='INPUT_FIELD', _key_fn=None, _limit=SimpleNamespace(_name='per_user'))
    with pytest.raises(HorsiesDefect) as raised:
        _limit_key_digest_of(cast('Any', limit), {'user': 'a'})
    assert 'per_user' in raised.value.cause


@pytest.mark.parametrize(
    ('end_kind', 'end_cause', 'outcome', 'missing'),
    [
        ('CANCELLED', {'kind': 'CANCEL'}, {}, 'code'),
        ('CANCELLED', {'kind': 'CANCEL', 'code': 'NOT_A_CAUSE'}, {}, 'NOT_A_CAUSE'),
        ('DEADLINE_PASSED', {'kind': 'DEADLINE'}, {}, 'code'),
        ('FAILED', {'kind': 'WORKFLOW_FAILURE', 'code': 'FAILED_BY_OPERATOR'}, {}, 'reason'),
        ('FAILED', {'kind': 'WORKFLOW_FAILURE', 'reason': 'x'}, {}, 'code'),
        ('FAILED', {'kind': 'STORED_ERROR'}, {'kind': 'ERROR'}, 'code'),
    ],
)
def test_a_hook_input_that_misses_a_fact_of_the_core_is_a_defect(
    end_kind: str, end_cause: dict[str, object], outcome: dict[str, object], missing: str
) -> None:
    with pytest.raises(HorsiesDefect) as raised:
        codec._decode_hook_end_value(  # pyright: ignore[reportPrivateUsage]
            end_kind_str=end_kind, end_cause=end_cause, outcome=outcome, ended_at=_ENDED_AT, out_tp=object, err_tp=object
        )
    assert raised.value.subject == 'hook input'
    assert missing in raised.value.cause


def test_a_retry_policy_that_misses_the_delay_of_its_kind_is_a_defect() -> None:
    with pytest.raises(HorsiesDefect):
        _retry_dict(Retry(kind='FIXED', max_attempts=2))
    with pytest.raises(HorsiesDefect):
        _retry_dict(Retry(kind='EXPONENTIAL', max_attempts=2, max_delay=timedelta(seconds=5)))


def test_a_driver_result_without_an_integer_row_count_is_a_defect() -> None:
    with pytest.raises(HorsiesDefect):
        _generic_rowcount(object())
    with pytest.raises(HorsiesDefect):
        _generic_rowcount(SimpleNamespace(rowcount='3'))


def test_a_driver_that_cannot_tell_its_row_count_gives_zero_rows() -> None:
    assert _generic_rowcount(SimpleNamespace(rowcount=-1)) == 0
    assert _generic_rowcount(SimpleNamespace(rowcount=4)) == 4
