"""Samples of the answers that the core can write, made from the shapes that the core states.

The core writes the shape of each answer into `core/tests/fixtures/wire_answers/shapes.json` (its own test compares the
file with the current types). `AnswerShapes.branches` lists each choice that the core can make in an answer: a variant,
a code of a closed set, an optional member that is there or not, a list that is empty or not. `AnswerShapes.sample`
makes one answer that takes a given choice; every other choice comes from the given random source.
`AnswerShapes.choices_of` reads the choices of an answer back from its JSON.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from random import Random
from typing import Any, Final

FIXTURES: Final[Path] = Path(__file__).resolve().parents[3] / 'core' / 'tests' / 'fixtures' / 'wire_answers'

_PRESENT: Final[str] = 'present'
_ABSENT: Final[str] = 'absent'
_EMPTY: Final[str] = 'empty'
_ONE_ITEM: Final[str] = 'one item'

_FIRST_INSTANT_MICROS: Final[int] = 1_700_000_000_000_000
"""2023-11-14, in whole microseconds since the epoch."""


@dataclass(frozen=True)
class SampleValues:
    """The values of the members whose form a shape does not state, by the name of the member.

    `texts` lists the texts that a text member can hold (a name of a definition, a code of a declared error, a text form).
    `slots` lists the bytes that a value slot can hold. A member that neither names gets a plain text or the number 1.
    `documents` holds, for each document with a contract of its own (the event wire), its samples by name.
    `options` lists the only options of a member that an operation can give, where its shape allows more: a held call
    of a send never names the verb of a start.
    `same_fact` names the members that hold one fact, by the name of the fact: the run of a held call and the run of its
    answer have one id. A member that it does not name has an id or a time of its own.
    `ids_of_the_call` holds the ids that the call itself names, by the member that repeats one of them.
    """

    texts: Mapping[str, tuple[str, ...]]
    slots: Mapping[str, tuple[bytes, ...]]
    documents: Mapping[str, Mapping[str, object]]
    options: Mapping[str, tuple[str, ...]]
    same_fact: Mapping[str, str]
    ids_of_the_call: Mapping[str, uuid.UUID]


@dataclass(frozen=True)
class NotACode:
    """The option of a choice of form: a variant, a member that is there or not, a list that is empty or not."""


@dataclass(frozen=True)
class CodeOf:
    """The option is a code of the closed set that the shapes list at `code_set`."""

    code_set: int


@dataclass(frozen=True)
class Branch:
    """One choice that the core can make in an answer: the option taken at `path`, and the choices that lead to it."""

    path: str
    option: str
    choices: Mapping[str, str]
    code: NotACode | CodeOf = NotACode()

    def __str__(self) -> str:
        return f'{self.path} = {self.option}'


@dataclass(frozen=True)
class WireReplyBytes:
    """The two byte strings of an answered call."""

    meta: bytes
    values: bytes


# SAFETY: `answer` is the JSON of an answer in the form that its shape states: an object for most operations, a text for a feed position, a number for a time.
@dataclass(frozen=True)
class AnswerSample:
    """One answer of the core as JSON, and the bytes of its value slots."""

    answer: Any
    values: bytes

    def reply(self) -> WireReplyBytes:
        meta = json.dumps({'answer': self.answer}, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
        return WireReplyBytes(meta, self.values)


class _Choices:
    """The choices of one sample: the given ones, and a random one at every other place."""

    def __init__(self, given: Mapping[str, str], random: Random) -> None:
        self._given = given
        self._random = random

    def option(self, path: str, options: Sequence[str]) -> str:
        return self._given.get(path) or self._random.choice(options)


# SAFETY: the fixture is the parsed JSON of the core's own test; each entry of `types` has the members that its `type` names (`answer_fixtures.rs`).
class AnswerShapes:
    """The shapes of the answers, by operation and by context call."""

    def __init__(self, fixture: dict[str, Any], values: SampleValues) -> None:
        self._types: list[dict[str, Any]] = fixture['types']
        self._values = values
        self.operations: dict[str, dict[str, Any]] = {entry['name']: entry for entry in fixture['operations']}
        self.context_calls: dict[str, dict[str, Any]] = {entry['name']: entry for entry in fixture['context_calls']}
        self.context_unanswered: int = fixture['context_unanswered']

    @staticmethod
    def load(values: SampleValues) -> AnswerShapes:
        return AnswerShapes(json.loads((FIXTURES / 'shapes.json').read_text(encoding='utf-8')), values)

    def branches(self, root: int) -> Iterator[Branch]:
        """Each choice of the answer whose type is `root`, once per place where the core can make it."""
        yield from self._branches(root, 'answer', {})

    def _options(self, path: str, all_options: Sequence[str]) -> Sequence[str]:
        """The options of the member at `path` that the operation can give, out of the ones that its shape allows."""
        only = self._values.options.get(member_of(path))
        return all_options if only is None else [option for option in all_options if option in only]

    def _branches(self, index: int, path: str, taken: dict[str, str]) -> Iterator[Branch]:
        node = self._types[index]
        match node['type']:
            case 'bool':
                for option in ('false', 'true'):
                    yield Branch(path, option, {**taken, path: option})
            case 'choice':
                for option in self._options(path, node['texts']):
                    yield Branch(path, option, {**taken, path: option}, CodeOf(index))
            case 'document':
                for option in self._options(path, list(self._values.documents[node['name']])):
                    yield Branch(path, option, {**taken, path: option})
            case 'optional':
                yield Branch(path, _ABSENT, {**taken, path: _ABSENT})
                yield Branch(path, _PRESENT, {**taken, path: _PRESENT})
                yield from self._branches(node['inner'], f'{path}?', {**taken, path: _PRESENT})
            case 'list':
                yield Branch(path, _EMPTY, {**taken, path: _EMPTY})
                yield Branch(path, _ONE_ITEM, {**taken, path: _ONE_ITEM})
                yield from self._branches(node['item'], f'{path}[]', {**taken, path: _ONE_ITEM})
            case 'map':
                yield from self._branches(node['value'], f'{path}{{}}', taken)
            case 'record':
                yield from self._field_branches(node['fields'], path, taken)
            case 'tagged':
                possible = self._options(path, [variant['tag'] for variant in node['variants']])
                for variant in (variant for variant in node['variants'] if variant['tag'] in possible):
                    chosen = {**taken, path: variant['tag']}
                    yield Branch(path, variant['tag'], chosen)
                    yield from self._field_branches(variant['fields'], f'{path}<{variant["tag"]}>', chosen)
            case _:
                return

    def _field_branches(self, fields: list[dict[str, Any]], path: str, taken: dict[str, str]) -> Iterator[Branch]:
        for field in fields:
            yield from self._branches(field['type'], f'{path}.{field["name"]}', taken)

    def sample(self, root: int, choices: Mapping[str, str], random: Random) -> AnswerSample:
        """One answer of the type `root` that takes `choices`; `random` makes every other choice."""
        area = bytearray()
        return AnswerSample(self._sample(root, 'answer', _Choices(choices, random), random, area), bytes(area))

    def choices_of(self, root: int, answer: object) -> dict[str, str]:
        """The choice that `answer`, an answer of the type `root`, takes at each place: the option by its path."""
        found: dict[str, str] = {}
        self._read_choices(root, 'answer', answer, found)
        return found

    # SAFETY: `value` is the JSON of an answer that `sample` made of the same type, so each part has the form that its node names.
    def _read_choices(self, index: int, path: str, value: Any, found: dict[str, str]) -> None:
        node = self._types[index]
        match node['type']:
            case 'bool':
                found[path] = 'true' if value else 'false'
            case 'choice':
                found[path] = value
            case 'document':
                samples = self._values.documents[node['name']]
                found[path] = next(name for name, wire in samples.items() if wire == value)
            case 'optional':
                found[path] = _ABSENT if value is None else _PRESENT
                if value is not None:
                    self._read_choices(node['inner'], f'{path}?', value, found)
            case 'list':
                found[path] = _ONE_ITEM if value else _EMPTY
                for item in value:
                    self._read_choices(node['item'], f'{path}[]', item, found)
            case 'map':
                for item in value.values():
                    self._read_choices(node['value'], f'{path}{{}}', item, found)
            case 'record':
                self._read_field_choices(node['fields'], path, value, found)
            case 'tagged':
                tag = value[node['tag']]
                found[path] = tag
                variant = next(variant for variant in node['variants'] if variant['tag'] == tag)
                self._read_field_choices(variant['fields'], f'{path}<{tag}>', value, found)
            case _:
                return

    # SAFETY: as `_read_choices`: `value` is the JSON object of a record or of a variant.
    def _read_field_choices(self, fields: list[dict[str, Any]], path: str, value: Any, found: dict[str, str]) -> None:
        for field in fields:
            self._read_choices(field['type'], f'{path}.{field["name"]}', value.get(field['name']), found)

    def _sample(self, index: int, path: str, choices: _Choices, random: Random, area: bytearray) -> object:
        node = self._types[index]
        member = member_of(path)
        match node['type']:
            case 'bool':
                return choices.option(path, ('false', 'true')) == 'true'
            case 'text':
                return random.choice(self._values.texts.get(member, (f'sample {member}',)))[: node['max_bytes']]
            case 'integer':
                return min(max(random.choice((0, 1)), node['min']), node['max'])
            case 'decimal_text':
                return str(min(max(1, int(node['min'])), int(node['max'])))
            case 'uuid':
                named = self._values.ids_of_the_call.get(member)
                return str(named or sample_uuid(self._values.same_fact.get(member, path)))
            case 'epoch_micros':
                return sample_instant_micros(self._values.same_fact.get(member, path))
            case 'micros':
                return min(max(1_000_000, node['min']), node['max'])
            case 'slot':
                content = random.choice(self._values.slots.get(_owner_of_slot(path), (b'1',)))
                offset = len(area)
                area.extend(content)
                return {'offset': offset, 'length': len(content)}
            case 'document':
                samples = self._values.documents[node['name']]
                return samples[choices.option(path, self._options(path, list(samples)))]
            case 'choice':
                return choices.option(path, self._options(path, node['texts']))
            case 'optional':
                if choices.option(path, (_ABSENT, _PRESENT)) == _ABSENT:
                    return None
                return self._sample(node['inner'], f'{path}?', choices, random, area)
            case 'list':
                if choices.option(path, (_EMPTY, _ONE_ITEM)) == _EMPTY:
                    return []
                return [self._sample(node['item'], f'{path}[]', choices, random, area)]
            case 'map':
                return {'key': self._sample(node['value'], f'{path}{{}}', choices, random, area)}
            case 'record':
                return self._record(node['fields'], path, {}, choices, random, area)
            case 'tagged':
                tag = choices.option(path, self._options(path, [variant['tag'] for variant in node['variants']]))
                variant = next(variant for variant in node['variants'] if variant['tag'] == tag)
                return self._record(variant['fields'], f'{path}<{tag}>', {node['tag']: tag}, choices, random, area)
            case other:
                raise AssertionError(f'the fixture has the type {other!r}, which the sampler does not know')

    def _record(
        self,
        fields: list[dict[str, Any]],
        path: str,
        members: dict[str, object],
        choices: _Choices,
        random: Random,
        area: bytearray,
    ) -> dict[str, object]:
        for field in fields:
            value = self._sample(field['type'], f'{path}.{field["name"]}', choices, random, area)
            if value is not None or field['required']:
                members[field['name']] = value
        return members


def member_of(path: str) -> str:
    """The name of the member at `path`: `verb` for `answer<held>.call.verb`, `items` for `answer.items[]`."""
    return path.rstrip('?[]{}').rpartition('.')[2]


def _owner_of_slot(path: str) -> str:
    """The name of the member whose value the slot at `path` holds. A value that a codec can refuse is a union, and its
    slot is the member `value` of the variant `decoded`: `error_data` for `end.error_data?<decoded>.value`."""
    union, decoded, _ = path.rpartition('<decoded>.value')
    return member_of(union if decoded else path)


def event_samples() -> dict[str, object]:
    """Every event on the wire, by the name of its vector in `core/tests/fixtures/event_wire/vectors.json`."""
    vectors = json.loads((FIXTURES.parent / 'event_wire' / 'vectors.json').read_text(encoding='utf-8'))['vectors']
    return {vector['name']: vector['wire'] for vector in vectors}


def sample_uuid(fact: str) -> uuid.UUID:
    """A run id of its own for each fact of an answer, so that a decoder that reads the wrong member is seen."""
    digest = int.from_bytes(hashlib.sha256(fact.encode('utf-8')).digest()[:8], 'big')
    return uuid.UUID(int=(0x0192_F6B0_0000_7000_8000 << 48) | (digest & 0xFFFF_FFFF_FFFF))


def sample_instant_micros(fact: str) -> int:
    """An instant of its own for each fact of an answer, with a whole count of microseconds."""
    digest = int.from_bytes(hashlib.sha256(fact.encode('utf-8')).digest()[:4], 'big')
    return _FIRST_INSTANT_MICROS + digest
