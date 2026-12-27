"""The ends of runs and of steps in the recorded answers: the codes that each kind can have, and the facts that follow
from the cause of an end."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final, TypeAliasType, get_args


import perennial.sets
from tests.json_values import JsonObject, object_of, text_of

RETURNED_CODE: Final = 'FAILED_OUTCOME_RETURNED'
MESSAGE: Final = 'sample message'
"""The message of a returned failed outcome: the core stores one with every such end."""


def codes_of(code_set: TypeAliasType) -> frozenset[str]:
    """The texts of the codes in an exact set of the client."""
    return frozenset(str(code.value) for code in get_args(code_set.__value__))


@dataclass(frozen=True, slots=True)
class EndCodes:
    """The codes that the end of one kind of run or of step can have."""

    failures: frozenset[str]
    cancels: frozenset[str]
    deadlines: frozenset[str]

    def have_causes_of(self, part: JsonObject) -> bool:
        """Whether each cancel cause and each deadline cause that `part` names is one of these."""
        cancel, deadline = part.get('cancel_cause'), part.get('deadline_cause')
        return (cancel is None or cancel in self.cancels) and (deadline is None or deadline in self.deadlines)


TASK_ENDS: Final = EndCodes(
    failures=codes_of(perennial.sets.TaskRunEndFailure),
    cancels=codes_of(perennial.sets.TaskRunEndCancel),
    deadlines=codes_of(perennial.sets.TaskRunEndDeadline),
)
WORKFLOW_ENDS: Final = EndCodes(
    failures=codes_of(perennial.sets.WorkflowRunEndFailure),
    cancels=codes_of(perennial.sets.WorkflowRunEndCancel),
    deadlines=codes_of(perennial.sets.WorkflowRunEndDeadline),
)
CHILD_ENDS: Final = EndCodes(
    failures=codes_of(perennial.sets.ChildEndFailure),
    cancels=codes_of(perennial.sets.ChildEndCancel),
    deadlines=codes_of(perennial.sets.ChildEndDeadline),
)
NODE_ENDS: Final = EndCodes(
    failures=codes_of(perennial.sets.NodeEndFailure),
    cancels=codes_of(perennial.sets.NodeEndCancel),
    deadlines=codes_of(perennial.sets.NodeEndDeadline),
)
STEP_ENDS: Final = EndCodes(
    failures=codes_of(perennial.sets.StepEndFailure),
    cancels=codes_of(perennial.sets.StepEndCancel),
    deadlines=codes_of(perennial.sets.StepEndDeadline),
)


def settle_task_end(end: JsonObject) -> bool:
    """The kind of the end of a task run follows from its cause, and the code of the cause is one of a task run."""
    cause = object_of(end['cause'])
    match text_of(cause['kind']):
        case 'no_cause':
            end['outcome'] = 'COMPLETED'
            return end.get('result') is not None
        case 'cancel':
            end['outcome'] = 'CANCELLED'
            return text_of(cause['cause']) in TASK_ENDS.cancels
        case 'deadline':
            end['outcome'] = 'DEADLINE_PASSED'
            return text_of(cause['cause']) in TASK_ENDS.deadlines
        case 'stopped_at_stop_request':
            return False
        case 'built_in':
            end['outcome'] = 'FAILED'
            if cause['code'] == RETURNED_CODE:
                end['error_message'] = MESSAGE
            return text_of(cause['code']) in TASK_ENDS.failures | {RETURNED_CODE}
        case 'declared_error':
            end['outcome'] = 'FAILED'
            if object_of(cause['error'])['code'] == RETURNED_CODE:
                # The core reads the code of a returned failed outcome as a built-in code, not as a declared error.
                end.update(cause={'kind': 'built_in', 'code': RETURNED_CODE}, error_message=MESSAGE)
            return True
        case other:
            raise AssertionError(f'a task run has a cause of the unknown kind {other!r}')
