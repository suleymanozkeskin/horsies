"""An object in the wrong list of `Definitions` is a defect: the check and the worker read each list by its classes, and
would pass over it."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

import perennial
from tests.task_support import WEEK


@perennial.task('listed_task', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=5), retention=WEEK)
async def _task(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@perennial.durable_function(
    'listed_flow', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)), retention=WEEK
)
async def _flow(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(value)


def _undecorated(value: int) -> int:
    return value


# Each value has a type that the checker refuses and that a program without a checker can give.
_WORKFLOW: Any = _flow
_TASK: Any = _task
_FUNCTION: Any = _undecorated


@pytest.mark.parametrize(
    ('lists', 'cause'),
    [
        ({'tasks': (_task, _WORKFLOW)}, r"tasks\[1\] is 'listed_flow', of the type DurableFunction"),
        ({'workflows': (_TASK,)}, r"workflows\[0\] is 'listed_task', of the type Task"),
        ({'tasks': (_FUNCTION,)}, r"tasks\[0\] is '_undecorated', of the type function"),
    ],
)
# SAFETY: the parameter list holds the keyword lists of `Definitions` with a wrong object in each; `Definitions` checks them
def test_an_object_that_its_list_does_not_take_is_a_defect_that_names_it(lists: dict[str, Any], cause: str) -> None:
    with pytest.raises(perennial.PerennialDefect, match=cause):
        perennial.Definitions(**lists)


def test_each_definition_in_its_own_list_is_taken() -> None:
    _ = perennial.Definitions(tasks=(_task,), workflows=(_flow,))
