"""The end profiles of a task run, a step and a node list the code families that the core can end a run with."""

from __future__ import annotations

from typing import get_args

import pytest

from horsies._codes import BuiltInCode, NodeEndFailure, StepEndFailure, TaskRunEndFailure

CODES_OF_THE_TASK_FAMILIES = (
    BuiltInCode.WORKER_RESOLUTION_ERROR,
    BuiltInCode.WORKER_SERIALIZATION_ERROR,
    BuiltInCode.TASK_EXCEPTION,
    BuiltInCode.TASK_CANCELLED,
    BuiltInCode.VALUE_TOO_LARGE_TO_RECORD,
    BuiltInCode.VALUE_TOO_LARGE_TO_PUBLISH,
)


@pytest.mark.parametrize("profile", [TaskRunEndFailure, StepEndFailure, NodeEndFailure])
def test_an_end_profile_lists_the_codes_of_the_task_families(profile: object) -> None:
    listed = set(get_args(profile.__value__))  # type: ignore[attr-defined]
    missing = [code for code in CODES_OF_THE_TASK_FAMILIES if code not in listed]
    assert missing == []
