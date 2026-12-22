"""A record of answers of the core and of what each call makes of them.

The record of a family of wire calls holds, for each choice that the core can make in an answer, one answer that takes
the choice and the neutral outcome of each call that reads the answer. The Python and the TypeScript test read the same
record, so it proves two things: each client decodes every choice, and both give the same outcome.
"""

from __future__ import annotations

import asyncio
import base64
import json
import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from random import Random
from typing import Final, Protocol

from tests.json_values import Json, JsonObject, list_of, object_of, objects_of, parsed, text_of
from tests.wire_answer_samples import AnswerSample, AnswerShapes, Branch, CodeOf, NotACode, SampleValues

_TRIES: Final[int] = 160
"""Engine tuning: the random samples that the writer makes for one choice before it says that no call reads it. A
choice that needs more tries is reported as never made, which the test refuses, so nothing is lost."""

_OUTCOME_TRIES: Final[int] = 6_000
"""Engine tuning: the random samples that the writer makes for the outcomes of one operation that no answer gave yet. An
outcome that needs more tries is missing in the record, and the test names it."""

_GOOD_SAMPLES: Final[int] = 16
"""Engine tuning: the writer keeps the best of this many readable samples. More of them make the file shorter."""


@dataclass(frozen=True)
class OutcomeKinds:
    """The kind of an outcome and the kind of its reason (`None`: the outcome holds no reason)."""

    outcome: str
    reason: str | None


PLAIN_VALUE: Final = OutcomeKinds('VALUE', None)
"""The outcome of a call that gives a value and no outcome type: a time, an id, a list of answers, nothing."""


def kinds_of(outcome: Json) -> OutcomeKinds:
    """The kinds of a neutral outcome. An object has its `kind`, and a reason that is an object has one too: the reason of an
    end request is a text of the caller. An `Err` has its reason in `error`."""
    if not isinstance(outcome, dict):
        return PLAIN_VALUE
    kind = text_of(outcome['kind'])
    reason = outcome.get('error' if kind == 'ERR' else 'reason')
    return OutcomeKinds(kind, text_of(reason['kind']) if isinstance(reason, dict) else None)


@dataclass(frozen=True)
class RecordedAnswer:
    """One answer of `operation` and the neutral outcome of each call that reads it, by the name of the call."""

    operation: str
    sample: AnswerSample
    outcomes: Mapping[str, Json]


class AnswerFamily(Protocol):
    """The wire calls of one kind (the calls of the app, the calls of a durable body) and the client calls that read
    their answers."""

    @property
    def operations(self) -> tuple[str, ...]:
        """The wire calls, in the order of the record."""
        ...

    def answer_type(self, shapes: AnswerShapes, operation: str) -> int:
        """The index of the shape of the answer of `operation`."""
        ...

    def sample_values(self, operation: str) -> SampleValues:
        """The values that the members of an answer of `operation` can hold."""
        ...

    def settle(self, operation: str, sample: AnswerSample) -> bool:
        """Gives the members that depend on another member the value that the core gives them. `False`: the core never
        makes such an answer."""
        ...

    def outcomes_of(self, runner: asyncio.Runner, operation: str, sample: AnswerSample) -> dict[str, Json]:
        """The neutral outcome of each call that reads `sample`."""
        ...

    def wanted(self, operation: str) -> dict[str, set[OutcomeKinds]]:
        """The outcomes that an answer must still give to each call of `operation`: the outcomes of the spec without
        the ones that a refusal gives."""
        ...


type Choice = tuple[str, ...]
"""One thing that the recorded answers cover: `(operation, path, option)` for a choice of form, `(operation, path)` for a
place that holds a code, `(set <n>, code)` for a code of a closed set. One place is enough for each code of a set, and
one code for each place: a code has one decoder."""


def _choices_of_branch(operation: str, branch: Branch) -> tuple[Choice, ...]:
    match branch.code:
        case NotACode():
            return ((operation, branch.path, branch.option),)
        case CodeOf(code_set=code_set):
            return ((operation, branch.path), (f'set {code_set}', branch.option))


@dataclass(frozen=True)
class Choices:
    """The choices of the answers of one wire call."""

    shapes: AnswerShapes
    root: int
    by_place: Mapping[tuple[str, str], tuple[Choice, ...]]
    branches: tuple[Branch, ...]

    def taken_by(self, sample: AnswerSample) -> set[Choice]:
        taken = self.shapes.choices_of(self.root, sample.answer)
        return {choice for place in taken.items() for choice in self.by_place.get(place, ())}


def choices_of_operation(family: AnswerFamily, operation: str) -> Choices:
    shapes = AnswerShapes.load(family.sample_values(operation))
    root = family.answer_type(shapes, operation)
    branches = tuple(shapes.branches(root))
    by_place = {(branch.path, branch.option): _choices_of_branch(operation, branch) for branch in branches}
    return Choices(shapes, root, by_place, branches)


@dataclass(frozen=True)
class RecordWriter:
    """Makes the record of `family`. `report` gets one line for each wire call."""

    family: AnswerFamily
    runner: asyncio.Runner
    report: Callable[[str], None]

    def _best_sample(self, operation: str, choices: Choices, branch: Branch, open_: set[Choice]) -> RecordedAnswer | None:
        """The readable answer that takes `branch` and the most of the `open_` choices; `None` when no call reads one."""
        best: tuple[int, RecordedAnswer] | None = None
        good = 0
        wanted = set(_choices_of_branch(operation, branch)) & open_
        for attempt in range(_TRIES):
            sample = choices.shapes.sample(choices.root, branch.choices, Random(f'{operation}/{branch}/{attempt}'))
            if not self.family.settle(operation, sample):
                continue
            taken = choices.taken_by(sample)
            if not wanted <= taken:
                continue
            outcomes = self.family.outcomes_of(self.runner, operation, sample)
            if not outcomes:
                continue
            gain = len(taken & open_)
            if best is None or gain > best[0]:
                best = (gain, RecordedAnswer(operation, sample, outcomes))
            good += 1
            if good == _GOOD_SAMPLES:
                break
        return None if best is None else best[1]

    def _only_answer(self, operation: str, choices: Choices) -> Iterator[RecordedAnswer]:
        """The answer of an operation whose answer has one form with no choice: a time, an id, a count, nothing."""
        sample = choices.shapes.sample(choices.root, {}, Random(f'{operation}/only'))
        yield RecordedAnswer(operation, sample, self.family.outcomes_of(self.runner, operation, sample))

    def _answers_that_reach(
        self, operation: str, choices: Choices, wanted: dict[str, set[OutcomeKinds]]
    ) -> Iterator[RecordedAnswer]:
        """Answers that give the calls of `operation` the outcomes in `wanted`, by the name of the call. An outcome that
        no answer of the tries gives is left in `wanted`."""
        for attempt in range(_OUTCOME_TRIES):
            if not any(wanted.values()):
                return
            sample = choices.shapes.sample(choices.root, {}, Random(f'{operation}/outcomes/{attempt}'))
            if not self.family.settle(operation, sample):
                continue
            outcomes = self.family.outcomes_of(self.runner, operation, sample)
            reached = {call: kinds_of(outcome) for call, outcome in outcomes.items()}
            if any(kinds in wanted[call] for call, kinds in reached.items()):
                for call, kinds in reached.items():
                    wanted[call].discard(kinds)
                yield RecordedAnswer(operation, sample, outcomes)

    def record(self) -> tuple[list[RecordedAnswer], set[Choice]]:
        """Answers that take every choice and that give each call every wanted outcome, and the choices that no call
        reads."""
        recorded: list[RecordedAnswer] = []
        codes_done: set[Choice] = set()
        never: set[Choice] = set()
        for operation in self.family.operations:
            choices = choices_of_operation(self.family, operation)
            open_ = {choice for of_place in choices.by_place.values() for choice in of_place} - codes_done
            for branch in choices.branches:
                if open_.isdisjoint(_choices_of_branch(operation, branch)):
                    continue
                best = self._best_sample(operation, choices, branch, open_)
                if best is None:
                    never |= set(_choices_of_branch(operation, branch)) & open_
                    continue
                taken = choices.taken_by(best.sample)
                open_ -= taken
                codes_done |= {choice for choice in taken if choice[0].startswith('set ')}
                recorded.append(best)
            if not choices.branches:
                recorded.extend(self._only_answer(operation, choices))
            wanted = self.family.wanted(operation)
            for one in recorded:
                if one.operation == operation:
                    for call, outcome in one.outcomes.items():
                        wanted[call].discard(kinds_of(outcome))
            recorded.extend(self._answers_that_reach(operation, choices, wanted))
            self.report(f'{operation}: {len(choices.branches)} choices, {len(open_)} open')
        return recorded, never - choices_taken(self.family, recorded)


def choices_taken(family: AnswerFamily, recorded: Sequence[RecordedAnswer]) -> set[Choice]:
    """Every choice that some answer of `recorded` takes."""
    of_operation = {operation: choices_of_operation(family, operation) for operation in family.operations}
    return {choice for one in recorded for choice in of_operation[one.operation].taken_by(one.sample)}


def _text_of(choice: Choice) -> str:
    match choice:
        case (place, option) if place.startswith('set '):
            return f'{place} {option}'
        case (operation, *rest):
            return f'{operation} {" = ".join(rest)}'
        case _:
            raise AssertionError(f'a choice has two or three parts: {choice!r}')


@dataclass(frozen=True)
class UnreadChoices:
    """The choices that no recorded answer takes, held against the causes that a test states. `unexplained`: a choice
    with no cause. `unused`: a cause that explains no choice."""

    unexplained: tuple[str, ...]
    unused: tuple[str, ...]


NOTHING_OPEN: Final = UnreadChoices((), ())
"""Each choice is recorded or has a cause, and each cause explains a choice."""


def unread_choices(family: AnswerFamily, recorded: Sequence[RecordedAnswer], causes: Mapping[str, str]) -> UnreadChoices:
    """The choices of `family` that `recorded` does not take. A key of `causes` is a pattern of whole choices, and its
    value says why the core never makes them."""
    every: set[Choice] = set()
    for operation in family.operations:
        every |= {choice for of_place in choices_of_operation(family, operation).by_place.values() for choice in of_place}
    missing = sorted(_text_of(choice) for choice in every - choices_taken(family, recorded))
    return UnreadChoices(
        tuple(text for text in missing if not any(re.fullmatch(pattern, text) for pattern in causes)),
        tuple(pattern for pattern in causes if not any(re.fullmatch(pattern, text) for text in missing)),
    )


def compact(value: Json) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))


@dataclass(frozen=True)
class _SameOutcome:
    """An outcome with every call that gives it."""

    calls: list[str]
    outcome: Json


def _line_of(one: RecordedAnswer) -> str:
    grouped: list[_SameOutcome] = []
    for call, outcome in one.outcomes.items():
        same = next((entry for entry in grouped if entry.outcome == outcome), None)
        if same is None:
            grouped.append(_SameOutcome([call], outcome))
        else:
            same.calls.append(call)
    line: JsonObject = {
        'operation': one.operation,
        'answer': one.sample.answer,
        'values': base64.b64encode(one.sample.values).decode('ascii'),
        'outcomes': [{'calls': [*entry.calls], 'outcome': entry.outcome} for entry in grouped],
    }
    return compact(line)


def write_record(path: Path, recorded: list[RecordedAnswer]) -> None:
    _ = path.write_text(''.join(f'{_line_of(one)}\n' for one in recorded), encoding='utf-8')


def print_never_read(path: Path, recorded: int, never: set[Choice]) -> None:
    """Prints what a writer wrote, and the choices that no call reads."""
    print(f'{recorded} replies in {path.name} ({path.stat().st_size:,} bytes)')
    print(f'choices that no call reads ({len(never)}):')
    for choice in sorted(never):
        print(f'  {_text_of(choice)}')


def read_record(path: Path) -> list[RecordedAnswer]:
    """The recorded answers of the fixture at `path`."""
    return [_answer_of(object_of(parsed(text))) for text in path.read_text(encoding='utf-8').splitlines()]


def _answer_of(line: JsonObject) -> RecordedAnswer:
    """The answer of a line that `_line_of` wrote."""
    groups = objects_of(line['outcomes'])
    outcomes = {text_of(call): group['outcome'] for group in groups for call in list_of(group['calls'])}
    sample = AnswerSample(line['answer'], base64.b64decode(text_of(line['values'])))
    return RecordedAnswer(text_of(line['operation']), sample, outcomes)
