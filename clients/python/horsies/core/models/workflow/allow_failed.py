"""Which failed dependencies a node tolerates.

``AllowFailed.NONE`` (the default): a failed dependency skips the node.
``AllowFailed.ALL``: the node runs when its dependencies are terminal, failed
ones included, and receives their ``Failed`` outcomes. ``AllowFailed.ONLY([a,
b])``: the node tolerates a failure of ``a`` or ``b`` only; a failure of
another dependency skips it. The spec refuses an ``ONLY`` with an empty list
(HRS-042), on a join other than ``'all'`` (HRS-040), or with a listed node
that is not in ``waits_for`` of the node (HRS-041).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from .nodes import AnyNode


@dataclass(frozen=True, slots=True)
class AllowFailedNone:
    """The node tolerates no failed dependency."""


@dataclass(frozen=True, slots=True)
class AllowFailedAll:
    """The node tolerates every failed dependency."""


@dataclass(frozen=True, slots=True, eq=False, repr=False)
class AllowFailedOnly:
    """The node tolerates a failure of the listed dependencies only.

    Equality and repr read the listed nodes by label (target name and node
    id), as the link fields of a node do, never by value.
    """

    nodes: tuple[AnyNode, ...]

    def labels(self) -> tuple[str, ...]:
        """The listed nodes as labels, in the given order. Pure."""
        from .nodes import node_label

        return tuple(node_label(node) for node in self.nodes)

    def __eq__(self, other: object) -> bool:
        match other:
            case AllowFailedOnly():
                return self.labels() == other.labels()
            case _:
                return NotImplemented

    __hash__ = None  # pyright: ignore[reportAssignmentType]

    def __repr__(self) -> str:
        return f'AllowFailedOnly(nodes={list(self.labels())!r})'


type AllowFailedDependencies = AllowFailedNone | AllowFailedAll | AllowFailedOnly
"""Which failed dependencies a node tolerates."""


class AllowFailed:
    """The tolerance values of ``allow_failed_dependencies=``."""

    NONE: Final = AllowFailedNone()
    """A failed dependency skips the node (the default)."""

    ALL: Final = AllowFailedAll()
    """The node runs with every failed dependency."""

    @staticmethod
    def ONLY(nodes: Sequence[AnyNode]) -> AllowFailedOnly:  # noqa: N802
        """The node runs with a failure of these dependencies only. Pure."""
        return AllowFailedOnly(nodes=tuple(nodes))
