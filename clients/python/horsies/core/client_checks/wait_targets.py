"""The problems of a body or a graph builder that has calls whose targets the scan cannot name.

A run may wait only for the definitions that its version lists: the targets that the scan names, and `waits_on`. A run that
reaches another definition is quarantined. So a function with a call that the scan cannot name declares `waits_on`.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Sequence
from typing import Final, Literal, assert_never

from horsies._catalog.catalog import CheckProblemCode
from horsies._sites import SourceSite
from horsies.core.client_checks.subject import HostProblem, HostSubject, host_problem

type TargetKind = Literal['TASK', 'WORKFLOW']
"""What a call that names a target names: a task, or a workflow (a child)."""


@dataclasses.dataclass(frozen=True, slots=True)
class NamedTarget:
    """A call whose target the scan names."""

    kind: TargetKind
    name: str
    site: SourceSite | None


@dataclasses.dataclass(frozen=True, slots=True)
class UnnamedTarget:
    """A call (`written`: `ctx.run_step(picked)`) whose target the scan cannot name."""

    kind: TargetKind
    written: str
    site: SourceSite | None


@dataclasses.dataclass(frozen=True, slots=True)
class HandlePassedOn:
    """The context or the builder goes to code that the scan cannot follow, so calls that it cannot see may exist."""

    handle: str
    site: SourceSite | None


@dataclasses.dataclass(frozen=True, slots=True)
class SourceNotRead:
    """The source cannot be read, so no call is known. `body_unreadable_problems` reports the cause."""

    site: SourceSite | None


type UnresolvedTargets = UnnamedTarget | HandlePassedOn | SourceNotRead
"""Something in a function that hides the target of a call from the scan."""

UNREADABLE_BODY: Final[str] = 'ALL'
"""The short word of an unreadable body, and of a context that goes to code that the scan cannot follow."""


def kind_word(unresolved: UnresolvedTargets) -> str:
    """The short word of an entry: the kind of the target that the scan cannot name, or `ALL`."""
    match unresolved:
        case UnnamedTarget(kind=kind):
            return kind
        case HandlePassedOn() | SourceNotRead():
            return UNREADABLE_BODY
        case _:
            assert_never(unresolved)


type FunctionWord = Literal['body', 'builder']
"""The word for the scanned function in a text: the body of a durable function, or the builder of a graph."""

_CALL_WORDS: Final[dict[FunctionWord, str]] = {'body': 'step or child', 'builder': 'node'}


def _finding_text(unresolved: UnnamedTarget | HandlePassedOn, function_word: FunctionWord) -> str:
    match unresolved:
        case UnnamedTarget(kind=kind, written=written):
            word = 'task' if kind == 'TASK' else 'workflow'
            return (
                f'the {function_word} calls {written}, and the check cannot name the {word}; waits_on must list each {word} '
                'that this call can have, or the run is quarantined'
            )
        case HandlePassedOn(handle=handle):
            return (
                f'the {function_word} gives `{handle}` to code that the check does not read; waits_on must list each task '
                'and workflow that this code can call, or the run is quarantined'
            )
        case _:
            assert_never(unresolved)


def wait_target_problems(
    subject: HostSubject,
    unresolved: Sequence[UnresolvedTargets],
    *,
    declares_waits_on: bool,
    function_word: FunctionWord,
    site: SourceSite | None,
) -> list[HostProblem]:
    """`WAIT_TARGETS_NOT_DECLARED`, one time, when something is unresolved and `waits_on` is empty. With a `waits_on`:
    `WAIT_TARGET_NOT_NAMED` for each call, because the check cannot compare it with the list. `site`: the definition."""
    if not unresolved:
        return []
    if not declares_waits_on:
        kinds = ', '.join(sorted({kind_word(entry) for entry in unresolved}))
        detail = (
            f'the {function_word} has unresolved {_CALL_WORDS[function_word]} targets ({kinds}) and declares no waits_on; '
            'name every target directly at its call site or list the possible targets in waits_on'
        )
        return [host_problem(CheckProblemCode.WAIT_TARGETS_NOT_DECLARED, subject, detail, unresolved[0].site or site)]
    return [
        host_problem(CheckProblemCode.WAIT_TARGET_NOT_NAMED, subject, _finding_text(entry, function_word), entry.site or site)
        for entry in unresolved
        if not isinstance(entry, SourceNotRead)
    ]
