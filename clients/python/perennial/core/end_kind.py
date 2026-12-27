"""The end kind of a run or a step: read from the text that the core gave, or from the end itself."""

from __future__ import annotations

from perennial._errors import Error
from perennial._outcomes import Completed, NotCompleted
from perennial._reasons import (
    Cancelled,
    ChildStepKeptRunning,
    DeadlinePassed,
    EndJoinNotMet,
    FailedOutcomeReturned,
    PerennialDefect,
    BuiltInFailure,
)
from perennial._runs import RunEndKind, StepEndKind


def run_end_kind_of(text: str, subject: str) -> RunEndKind:
    """The end kind named by the core. A kind this client does not know is a defect of the client build: it raises
    `PerennialDefect` with the subject and the text."""
    try:
        return RunEndKind(text)
    except ValueError:
        raise PerennialDefect(subject, f'the core gave the end kind {text!r}, which this client does not know') from None


# SAFETY: `end` is the end of a run or a step: a `Completed`, a `NotCompleted`, or a declared error of any class.
def step_end_kind_of(end: object, subject: str) -> StepEndKind:
    """The end kind of the end `end`, as the core names it for an end hook. An end that no ended step has (a skipped node,
    a value of another class) is a defect."""
    match end:
        case Completed():
            return StepEndKind.COMPLETED
        case Error() | NotCompleted(reason=BuiltInFailure() | FailedOutcomeReturned() | EndJoinNotMet()):
            return StepEndKind.FAILED
        case NotCompleted(reason=Cancelled()):
            return StepEndKind.CANCELLED
        case NotCompleted(reason=DeadlinePassed()):
            return StepEndKind.DEADLINE_PASSED
        case NotCompleted(reason=ChildStepKeptRunning()):
            return StepEndKind.CHILD_KEPT_RUNNING
        case _:
            raise PerennialDefect(subject, f'{end!r} is the end of no step')
