"""The problems of a body or a graph builder that has calls whose targets the scan cannot name.

A run may wait only for the definitions that its version lists: the targets that the scan names, and `other_targets`. A run that
reaches another definition is quarantined. So a call whose target the scan cannot name lists its candidates in `among`, and
a function that gives its context or its builder to code that the scan cannot follow declares `other_targets`.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Sequence
from typing import Final, Literal, assert_never

from perennial._catalog.catalog import CheckProblemCode
from perennial._sites import SourceSite
from perennial.core.client_checks.subject import HostProblem, HostSubject, host_problem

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


def _unnamed_problem(subject: HostSubject, call: UnnamedTarget, function_word: FunctionWord, site: SourceSite | None) -> HostProblem:
    """A call that the scan sees and whose target it cannot name. `other_targets` does not replace the list of the call."""
    word = 'task' if call.kind == 'TASK' else 'workflow'
    detail = (
        f'the {function_word} calls {call.written}, and the check cannot name the {word}; '
        f'list each {word} that this call can start in its among=, by name'
    )
    return host_problem(CheckProblemCode.WAIT_TARGETS_NOT_DECLARED, subject, detail, call.site or site)


def wait_target_problems(
    subject: HostSubject,
    unresolved: Sequence[UnresolvedTargets],
    *,
    declares_other_targets: bool,
    function_word: FunctionWord,
    site: SourceSite | None,
) -> list[HostProblem]:
    """`WAIT_TARGETS_NOT_DECLARED` for each call whose target the scan cannot name, also beside an `other_targets`. For code that
    the scan cannot follow: the same code, one time, when `other_targets` is empty, and else the finding `WAIT_TARGET_NOT_NAMED`
    for each place. `site`: the definition."""
    problems = [
        _unnamed_problem(subject, entry, function_word, site) for entry in unresolved if isinstance(entry, UnnamedTarget)
    ]
    hidden = [entry for entry in unresolved if not isinstance(entry, UnnamedTarget)]
    if hidden and not declares_other_targets:
        detail = (
            f'the check cannot read each call of the {function_word}, and it declares no other_targets; '
            'list the possible targets in other_targets'
        )
        problems.append(host_problem(CheckProblemCode.WAIT_TARGETS_NOT_DECLARED, subject, detail, hidden[0].site or site))
        return problems
    problems.extend(
        host_problem(
            CheckProblemCode.WAIT_TARGET_NOT_NAMED,
            subject,
            f'the {function_word} gives `{entry.handle}` to code that the check does not read; other_targets must list each task '
            'and workflow that this code can call, or the run is quarantined',
            entry.site or site,
        )
        for entry in hidden
        if isinstance(entry, HandlePassedOn)
    )
    return problems
