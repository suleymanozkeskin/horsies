"""The end profiles of a task run, a step and a node list the code families that the core can end a run with."""

from __future__ import annotations

from typing import get_args

import pytest

from perennial._codes import BuiltInCode, NodeEndFailure, StepEndFailure, TaskRunEndFailure

CODES_OF_THE_TASK_FAMILIES = (
    BuiltInCode.WORKER_RESOLUTION_ERROR,
    BuiltInCode.RETURN_TEXT_NOT_JSON,
    BuiltInCode.RESULT_REFUSED_BY_VALUE_CODEC,
    BuiltInCode.RESULT_REFUSED_BY_DATABASE,
    BuiltInCode.TASK_CANCELLED,
    BuiltInCode.VALUE_TOO_LARGE_TO_RECORD,
    BuiltInCode.VALUE_TOO_LARGE_TO_PUBLISH,
)


@pytest.mark.parametrize("profile", [TaskRunEndFailure, StepEndFailure, NodeEndFailure])
def test_an_end_profile_lists_the_codes_of_the_task_families(profile: object) -> None:  # SAFETY: the parametrized cases are the `type` aliases of the end profiles
    listed = set(get_args(profile.__value__))  # type: ignore[attr-defined]  # SAFETY: a `type` alias keeps its union in `__value__`, which the checker does not declare for the alias object
    missing = [code for code in CODES_OF_THE_TASK_FAMILIES if code not in listed]
    assert missing == []


@pytest.mark.parametrize('name', ['WORKER_CRASHED', 'TASK_EXCEPTION', 'TASK_BLOCKED_LOOP', 'DATABASE_ERROR', 'WAIT_TIMEOUT'])
def test_a_code_that_nothing_writes_is_no_member(name: str) -> None:
    assert name not in BuiltInCode.__members__
