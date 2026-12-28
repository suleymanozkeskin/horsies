"""The nesting walk of `CHILD_NESTING_CANNOT_END`: a graph whose check input starts child graphs with no wait and no bound
input, down a chain that comes back to a graph with the same input, or that is deeper than a run can nest."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Sequence

from perennial._catalog.defaults import CHILD_NESTING_WALK_DEPTH_MAXIMUM


@dataclasses.dataclass(frozen=True, slots=True)
class NestedGraphRun:
    """A graph run to follow: the graph version and its input. Two runs are the same when the JSON of their inputs is."""

    workflow_name: str
    version: int
    input_json: bytes
    input_value: object = dataclasses.field(compare=False)


@dataclasses.dataclass(frozen=True, slots=True)
class NestingEnds:
    """Every chain below the run ends."""

    levels: int
    """How many child starts the longest chain has."""


@dataclasses.dataclass(frozen=True, slots=True)
class NestingCannotEnd:
    """A chain below the run does not end inside the depth that a run can reach."""

    at: NestedGraphRun
    """The run that is on its own chain already, or the first start below that depth."""


type NestingWalk = NestingEnds | NestingCannotEnd

type ChildStartsOf = Callable[[NestedGraphRun], Sequence[NestedGraphRun]]
"""What the builder of a run starts at once as child workflows: its child nodes with no `waits_for` and no bound input.
Empty for a run that is no graph of the definitions, and for a builder that fails (its own check reports the failure)."""


def walk_child_nesting(root: NestedGraphRun, child_starts_of: ChildStartsOf) -> NestingWalk:
    """Follows the child starts of `root`. A start of `root` by `root` itself is not reported: the core answers
    `GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR` for it.

    Effects: calls `child_starts_of`, one time for each run, however many chains reach it, and once more for the runs of a
    chain that is too deep. Bounded by `CHILD_NESTING_WALK_DEPTH_MAXIMUM`.
    """
    levels_below: dict[NestedGraphRun, int] = {}
    on_chain: set[NestedGraphRun] = set()

    def follow(run: NestedGraphRun, depth: int) -> NestingWalk:
        on_chain.add(run)
        levels = 0
        for child in child_starts_of(run):
            if depth == 0 and child == run:
                continue
            if child in on_chain or depth + 1 > CHILD_NESTING_WALK_DEPTH_MAXIMUM:
                return NestingCannotEnd(child)
            known = levels_below.get(child)
            if known is None or depth + 1 + known > CHILD_NESTING_WALK_DEPTH_MAXIMUM:
                # A run that ended on a shorter chain is followed again when this chain is too long for it: the walk
                # then finds the start that is too deep.
                walked = follow(child, depth + 1)
                if isinstance(walked, NestingCannotEnd):
                    return walked
                known = walked.levels
            levels = max(levels, known + 1)
        on_chain.discard(run)
        levels_below[run] = levels
        return NestingEnds(levels)

    return follow(root, 0)
