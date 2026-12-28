"""The mistakes of a graph builder that `perennial check` names with a code of its own."""

from __future__ import annotations

from enum import StrEnum

from perennial._reasons import PerennialDefect

class GraphBuildMistakeCode(StrEnum):
    """The mistakes of a graph builder that `perennial check` names with a code of its own."""

    NODE_OF_ANOTHER_BUILDER = 'NODE_OF_ANOTHER_BUILDER'
    NODE_VALUE_USED_OUTSIDE_INPUT = 'NODE_VALUE_USED_OUTSIDE_INPUT'

class GraphBuildMistake(PerennialDefect):
    """A mistake of a graph builder, with its code. A defect when it happens in a run; a check problem when it happens
    on a check input (the check reads `code`, never the text)."""

    code: GraphBuildMistakeCode
    detail: str

    def __init__(self, subject: str, code: GraphBuildMistakeCode, detail: str) -> None:
        self.code = code
        self.detail = detail
        super().__init__(subject, f'{code.value}: {detail}')
