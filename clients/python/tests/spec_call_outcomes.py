"""The outcomes and the reasons that the spec gives to each call, read from `spec/model/calls-*.toml`."""

from __future__ import annotations

import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

_MODEL: Final[Path] = Path(__file__).resolve().parents[3] / 'spec' / 'model'

_HELD_ANSWER: Final[str] = '@held_answer'
_DECLARED: Final[str] = '@declared'

LOST_REPLY_REASONS: Final[frozenset[str]] = frozenset({'OutcomeUnknown', 'OutcomeUnknownCallAgain'})
"""The two reasons that the spec names `LostReply`: one for each repair of a lost reply."""


@dataclass(frozen=True)
class CallOutcomes:
    """The outcomes of a call by class name, each with the class names of its reasons (none for an outcome that carries
    no reason). A declared error of the run is the outcome `DECLARED`."""

    reasons_of: Mapping[str, frozenset[str]]

    def allows(self, outcome: str, reason: str | None) -> bool:
        """Whether the call can give `outcome` with `reason` (`None`: an outcome that carries no reason)."""
        reasons = self.reasons_of.get(outcome)
        if reasons is None:
            return False
        return not reasons if reason is None else reason in reasons


# SAFETY: the parsed TOML of the spec: each outcome is a text or a table with `name` and `reasons`; a reason with `@` names a reason group of the same file.
def _call_outcomes(outcomes: Sequence[Any], groups: Mapping[str, Sequence[str]]) -> CallOutcomes:
    reasons_of: dict[str, frozenset[str]] = {}
    for outcome in outcomes:
        if isinstance(outcome, str):
            reasons_of['DECLARED' if outcome == _DECLARED else outcome] = frozenset()
            continue
        names: set[str] = set()
        for reason in outcome['reasons']:
            if reason.startswith('@'):
                names.update(groups[reason[1:]])
            elif reason == 'LostReply':
                names.update(LOST_REPLY_REASONS)
            else:
                names.add(reason)
        reasons_of[outcome['name']] = frozenset(names)
    return CallOutcomes(reasons_of)


def outcomes_of_calls() -> dict[str, CallOutcomes]:
    """The outcomes of every call by its id. A read of a held call has one entry per verb: `app.call_answer <verb>`."""
    found: dict[str, CallOutcomes] = {}
    held: dict[str, Sequence[Any]] = {}
    read_of_held: Sequence[Any] = ()
    for path in sorted(_MODEL.glob('calls-*.toml')):
        document = tomllib.loads(path.read_text(encoding='utf-8'))
        groups = document.get('reason_group', {})
        held.update({verb: entry['outcomes'] for verb, entry in document.get('held_answer', {}).items()})
        for call in document.get('call', []):
            outcomes = call.get('outcomes', [])
            if _HELD_ANSWER in outcomes:
                read_of_held = [outcome for outcome in outcomes if outcome != _HELD_ANSWER]
                continue
            found[call['id']] = _call_outcomes(outcomes, groups)
    for verb, outcomes in held.items():
        found[f'app.call_answer {verb}'] = _call_outcomes([*outcomes, *read_of_held], {})
    return found
