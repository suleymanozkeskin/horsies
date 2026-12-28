# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The wire types of the palette: inputs, values, the declared error and the signals (design 1.2, 2.2).

Every field name is chosen so that no two value types share a field set: a union of value types then decodes to one
type only. No field is named `kind`, `value` or `node_id`: the decoder reads those keys of a JSON object as the keys of
an outcome.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final, Literal

import perennial

import perennial.sets
from tests.e2e.generated.palette_spec import SIGNAL_BUFFER_LIMITS

TIME_UNIT_HOURS: Final[int] = 1  # design 3.2: TIME_UNIT is one hour

Behaviour = Literal['ok', 'declared', 'raises']
StepKindText = Literal['queued', 'inline', 'database']
BoundKind = Literal['value', 'outcome']


class GenError(perennial.Error, code='GEN_ERROR'):
    """The declared error of every palette task and of a durable body that returns `ReturnErr` or fails a step.

    `trail`: the summary entries (canonical JSON texts) that the durable body had made when it ended with this error.
    The model does not look at it. It gives the observer what the body saw before its failure; a task or a graph
    leaves it empty.
    """

    error_code: str
    path: str
    trail: tuple[str, ...]


@perennial.signal('gen_note', buffer_limit=SIGNAL_BUFFER_LIMITS['GenNote'])
@dataclass(frozen=True)
class GenNote(perennial.Signal):
    text: str


@perennial.signal('gen_tight', buffer_limit=SIGNAL_BUFFER_LIMITS['GenTight'])
@dataclass(frozen=True)
class GenTight(perennial.Signal):
    word: str


@perennial.signal('gen_ask', buffer_limit=SIGNAL_BUFFER_LIMITS['GenAsk'])
@dataclass(frozen=True)
class GenAsk(perennial.Signal[str]):
    question: str


# The signals of the palette, as another program declares them: with a match key. A generated case sends and waits with a
# key and with none, and the engine keeps the two forms of one name apart.


@perennial.signal('gen_note', buffer_limit=SIGNAL_BUFFER_LIMITS['GenNote'], match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class KeyedGenNote(GenNote):
    """`GenNote` with a match key."""


@perennial.signal('gen_tight', buffer_limit=SIGNAL_BUFFER_LIMITS['GenTight'], match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class KeyedGenTight(GenTight):
    """`GenTight` with a match key."""


@perennial.signal('gen_ask', buffer_limit=SIGNAL_BUFFER_LIMITS['GenAsk'], match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class KeyedGenAsk(GenAsk):
    """`GenAsk` with a match key."""



@dataclass(frozen=True)
class ScriptStep:
    """One entry of a work script. `error_code` is set only for `declared`."""

    behaviour: Behaviour
    error_code: str | None


@dataclass(frozen=True)
class BoundSpec:
    """One bound input of a graph task node: the kind and the node that it names (in the order of the case text)."""

    bound: BoundKind
    node: str


@dataclass(frozen=True)
class WorkOut:
    """What a palette task returns."""

    path: str


@dataclass(frozen=True)
class GenPublished:
    """The value that a durable body publishes (`Publish`). The field name `text` is not a field of another value type."""

    text: str


GEN_PUBLISHED: Final = perennial.PublishedValue('gen_published', GenPublished)
"""The one published value of the palette. The durable definitions declare it (DEF-12, DEF-18)."""

GEN_PATCH: Final = perennial.Patch('gen_patch')
"""The one patch of the palette: `ctx.patch_applies(GEN_PATCH)` reads True."""


@dataclass(frozen=True)
class RunSummary:
    """What a durable body returns: `entries` are canonical JSON texts, one per statement that records one."""

    path: str
    entries: tuple[str, ...]


NodeValue = WorkOut | RunSummary | GenNote | GenTight
"""Every value that a graph node can hold: a task value, a durable child, a signal, or a graph child's output."""

AnyNodeOutcome = perennial.sets.NodeOutcome[NodeValue | None, GenError] | perennial.NotCompleted[perennial.EndJoinNotMet]


@dataclass(frozen=True)
class WorkIn:
    """The input of a palette task. A plain step has empty `bind`, `values` and `outcomes`; a graph task node has one
    entry of `bind` per bound input, and `values` and `outcomes` hold them in order."""

    path: str
    script: tuple[ScriptStep, ...]
    step_kind: StepKindText
    bind: tuple[BoundSpec, ...]
    values: tuple[NodeValue, ...]
    outcomes: tuple[AnyNodeOutcome, ...]


@dataclass(frozen=True)
class RunIn:
    """The input of a durable or graph run: the canonical text of its subtree (`case.canonical_json` of a `Run`)."""

    text: str
