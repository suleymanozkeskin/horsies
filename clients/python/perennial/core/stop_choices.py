"""What a stop does to work that runs: the choice of the caller as its wire text.

A caller without a type checker can give a text in place of the enum member. Such a value is a defect: it never counts as
one of the choices, because one of them stops work that runs.
"""

from __future__ import annotations

from typing import Literal, Never

from perennial._reasons import PerennialDefect
from perennial._runs import CancelScope, RunningSteps


def cancel_scope_text(scope: CancelScope, call: str) -> Literal['STOP_IF_RUNNING', 'ONLY_IF_NOT_RUNNING']:
    """The wire text of `scope`. Raises `PerennialDefect` with the subject `call` for a value that is no `CancelScope`."""
    match scope:
        case CancelScope.STOP_IF_RUNNING:
            return 'STOP_IF_RUNNING'
        case CancelScope.ONLY_IF_NOT_RUNNING:
            return 'ONLY_IF_NOT_RUNNING'
        case _:
            raise PerennialDefect(call, f'`scope` takes a `CancelScope`, and {_type_given(scope)}')


def running_steps_text(running_steps: RunningSteps, call: str) -> Literal['STOP_RUNNING_STEPS', 'LET_RUNNING_STEPS_FINISH']:
    """The wire text of `running_steps`. Raises `PerennialDefect` with the subject `call` for a value that is no `RunningSteps`."""
    match running_steps:
        case RunningSteps.STOP_RUNNING_STEPS:
            return 'STOP_RUNNING_STEPS'
        case RunningSteps.LET_RUNNING_STEPS_FINISH:
            return 'LET_RUNNING_STEPS_FINISH'
        case _:
            raise PerennialDefect(call, f'`running_steps` takes a `RunningSteps`, and {_type_given(running_steps)}')


def _type_given(value: Never) -> str:
    """The parameter is `Never`, so a new member of the enum with no arm of its own fails the type check."""
    return f'the call gave a value of the type `{type(value).__name__}`'
