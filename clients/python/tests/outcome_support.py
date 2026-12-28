# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false
"""Readers of the end of a run for tests that pin the text of a system failure."""

from __future__ import annotations

from dataclasses import dataclass

import perennial

import perennial.sets


@dataclass(frozen=True)
class SystemFailureText:
    """The code and the text of a system failure that carries a text."""

    code: perennial.BuiltInCode | perennial.WorkflowFailureCause
    detail: str


def system_failure_text(ended: perennial.sets.TaskWaitOutcome[object, object]) -> SystemFailureText:
    """The system failure that ended a task run. The test fails (`AssertionError`) when the run ended in another way
    or when the failure carries no text."""
    assert isinstance(ended, perennial.NotCompleted) and isinstance(ended.reason, perennial.BuiltInFailure), ended
    failure: perennial.BuiltInFailure = ended.reason
    assert failure.detail is not None, ended
    return SystemFailureText(code=failure.code, detail=failure.detail)
