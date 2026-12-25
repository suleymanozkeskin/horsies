# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false
"""Readers of the end of a run for tests that pin the text of a system failure."""

from __future__ import annotations

from dataclasses import dataclass

import horsies

import horsies.sets


@dataclass(frozen=True)
class SystemFailureText:
    """The code and the text of a system failure that carries a text."""

    code: horsies.BuiltInCode | horsies.WorkflowFailureCause
    detail: str


def system_failure_text(ended: horsies.sets.TaskWaitOutcome[object, object]) -> SystemFailureText:
    """The system failure that ended a task run. The test fails (`AssertionError`) when the run ended in another way
    or when the failure carries no text."""
    assert isinstance(ended, horsies.NotCompleted) and isinstance(ended.reason, horsies.BuiltInFailure), ended
    failure: horsies.BuiltInFailure = ended.reason
    assert failure.detail is not None, ended
    return SystemFailureText(code=failure.code, detail=failure.detail)
