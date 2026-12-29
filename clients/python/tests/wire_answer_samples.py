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
from typing import Final

from tests.json_values import Json, JsonObject, list_of, object_of, objects_of, parsed, text_of, whole_number_of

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
    documents: Mapping[str, Mapping[str, Json]]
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


@dataclass(frozen=True)
class AnswerSample:
    """One answer of the core as JSON, and the bytes of its value slots. The answer is an object for most operations, a
    text for a feed position, a number for a time."""

    answer: Json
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


# --- The types that a shape is made of. A number names another type by its index in the list of the fixture.


@dataclass(frozen=True)
class Field:
    """A member of a record or of a variant."""

    name: str
    type: int
    required: bool


@dataclass(frozen=True)
class Variant:
    """One form of a tagged answer. Its tag stands in the member that the type names."""

    tag: str
    fields: tuple[Field, ...]


@dataclass(frozen=True)
class BoolType:
    pass


@dataclass(frozen=True)
class TextType:
    max_bytes: int


@dataclass(frozen=True)
class IntegerType:
    min: int
    max: int


@dataclass(frozen=True)
class DecimalTextType:
    """A whole number that stands as a text."""

    min: int
    max: int


@dataclass(frozen=True)
class UuidType:
    pass


@dataclass(frozen=True)
class EpochMicrosType:
    pass


@dataclass(frozen=True)
class MicrosType:
    min: int
    max: int


@dataclass(frozen=True)
class SlotType:
    """A place in the bytes of the reply."""


@dataclass(frozen=True)
class DocumentType:
    """A document with a contract of its own."""

    name: str


@dataclass(frozen=True)
class ChoiceType:
    """One text of a closed set."""

    texts: tuple[str, ...]


@dataclass(frozen=True)
class OptionalType:
    inner: int


@dataclass(frozen=True)
class ListType:
    item: int


@dataclass(frozen=True)
class MapType:
    value: int


@dataclass(frozen=True)
class RecordType:
    fields: tuple[Field, ...]


@dataclass(frozen=True)
class TaggedType:
    tag: str
    variants: tuple[Variant, ...]

    def variant(self, tag: str) -> Variant:
        return next(variant for variant in self.variants if variant.tag == tag)


type AnswerType = (
    BoolType
    | TextType
    | IntegerType
    | DecimalTextType
    | UuidType
    | EpochMicrosType
    | MicrosType
    | SlotType
    | DocumentType
    | ChoiceType
    | OptionalType
    | ListType
    | MapType
    | RecordType
    | TaggedType
)


def _fields_of(part: Json) -> tuple[Field, ...]:
    return tuple(
        Field(text_of(field['name']), whole_number_of(field['type']), field['required'] is True) for field in objects_of(part)
    )


def _type_of(node: JsonObject) -> AnswerType:
    """The type that an entry of the fixture states (`answer_fixtures.rs` writes it)."""
    match text_of(node['type']):
        case 'bool':
            return BoolType()
        case 'text':
            return TextType(whole_number_of(node['max_bytes']))
        case 'integer':
            return IntegerType(whole_number_of(node['min']), whole_number_of(node['max']))
        case 'decimal_text':
            return DecimalTextType(int(text_of(node['min'])), int(text_of(node['max'])))
        case 'uuid':
            return UuidType()
        case 'epoch_micros':
            return EpochMicrosType()
        case 'micros':
            return MicrosType(whole_number_of(node['min']), whole_number_of(node['max']))
        case 'slot':
            return SlotType()
        case 'document':
            return DocumentType(text_of(node['name']))
        case 'choice':
            return ChoiceType(tuple(map(text_of, list_of(node['texts']))))
        case 'optional':
            return OptionalType(whole_number_of(node['inner']))
        case 'list':
            return ListType(whole_number_of(node['item']))
        case 'map':
            return MapType(whole_number_of(node['value']))
        case 'record':
            return RecordType(_fields_of(node['fields']))
        case 'tagged':
            variants = (Variant(text_of(one['tag']), _fields_of(one['fields'])) for one in objects_of(node['variants']))
            return TaggedType(text_of(node['tag']), tuple(variants))
        case other:
            raise AssertionError(f'the fixture has the type {other!r}, which the sampler does not know')


def _answer_types(calls: Json) -> dict[str, int]:
    """The index of the type of each answer, by the name of the call."""
    return {text_of(call['name']): whole_number_of(call['answer']) for call in objects_of(calls)}


class AnswerShapes:
    """The shapes of the answers, by operation and by context call."""

    def __init__(self, fixture: JsonObject, values: SampleValues) -> None:
        self._types: tuple[AnswerType, ...] = tuple(map(_type_of, objects_of(fixture['types'])))
        self._values = values
        self.answer_of_operation: Mapping[str, int] = _answer_types(fixture['operations'])
        self.answer_of_context_call: Mapping[str, int] = _answer_types(fixture['context_calls'])
        self.context_unanswered: int = whole_number_of(fixture['context_unanswered'])

    @staticmethod
    def load(values: SampleValues) -> AnswerShapes:
        return AnswerShapes(_shapes_fixture(), values)

    def branches(self, root: int) -> Iterator[Branch]:
        """Each choice of the answer whose type is `root`, once per place where the core can make it."""
        yield from self._branches(root, 'answer', {})

    def _options(self, path: str, all_options: Sequence[str]) -> Sequence[str]:
        """The options of the member at `path` that the operation can give, out of the ones that its shape allows."""
        only = self._values.options.get(member_of(path))
        return all_options if only is None else [option for option in all_options if option in only]

    def _branches(self, index: int, path: str, taken: dict[str, str]) -> Iterator[Branch]:
        match self._types[index]:
            case BoolType():
                for option in ('false', 'true'):
                    yield Branch(path, option, {**taken, path: option})
            case ChoiceType(texts=texts):
                for option in self._options(path, texts):
                    yield Branch(path, option, {**taken, path: option}, CodeOf(index))
            case DocumentType(name=name):
                for option in self._options(path, list(self._values.documents[name])):
                    yield Branch(path, option, {**taken, path: option})
            case OptionalType(inner=inner):
                yield Branch(path, _ABSENT, {**taken, path: _ABSENT})
                yield Branch(path, _PRESENT, {**taken, path: _PRESENT})
                yield from self._branches(inner, f'{path}?', {**taken, path: _PRESENT})
            case ListType(item=item):
                yield Branch(path, _EMPTY, {**taken, path: _EMPTY})
                yield Branch(path, _ONE_ITEM, {**taken, path: _ONE_ITEM})
                yield from self._branches(item, f'{path}[]', {**taken, path: _ONE_ITEM})
            case MapType(value=value):
                yield from self._branches(value, f'{path}{{}}', taken)
            case RecordType(fields=fields):
                yield from self._field_branches(fields, path, taken)
            case TaggedType(variants=variants):
                possible = self._options(path, [variant.tag for variant in variants])
                for variant in (variant for variant in variants if variant.tag in possible):
                    chosen = {**taken, path: variant.tag}
                    yield Branch(path, variant.tag, chosen)
                    yield from self._field_branches(variant.fields, f'{path}<{variant.tag}>', chosen)
            case (
                TextType() | IntegerType() | DecimalTextType() | UuidType() | EpochMicrosType() | MicrosType() | SlotType()
            ):
                return

    def _field_branches(self, fields: Sequence[Field], path: str, taken: dict[str, str]) -> Iterator[Branch]:
        for field in fields:
            yield from self._branches(field.type, f'{path}.{field.name}', taken)

    def sample(self, root: int, choices: Mapping[str, str], random: Random) -> AnswerSample:
        """One answer of the type `root` that takes `choices`; `random` makes every other choice."""
        area = bytearray()
        return AnswerSample(self._sample(root, 'answer', _Choices(choices, random), random, area), bytes(area))

    def choices_of(self, root: int, answer: Json) -> dict[str, str]:
        """The choice that `answer`, an answer of the type `root`, takes at each place: the option by its path."""
        found: dict[str, str] = {}
        self._read_choices(root, 'answer', answer, found)
        return found

    def _read_choices(self, index: int, path: str, value: Json, found: dict[str, str]) -> None:
        match self._types[index]:
            case BoolType():
                found[path] = 'true' if value else 'false'
            case ChoiceType():
                found[path] = text_of(value)
            case DocumentType(name=name):
                samples = self._values.documents[name]
                found[path] = next(name for name, wire in samples.items() if wire == value)
            case OptionalType(inner=inner):
                found[path] = _ABSENT if value is None else _PRESENT
                if value is not None:
                    self._read_choices(inner, f'{path}?', value, found)
            case ListType(item=item_type):
                found[path] = _ONE_ITEM if value else _EMPTY
                for item in list_of(value):
                    self._read_choices(item_type, f'{path}[]', item, found)
            case MapType(value=value_type):
                for item in object_of(value).values():
                    self._read_choices(value_type, f'{path}{{}}', item, found)
            case RecordType(fields=fields):
                self._read_field_choices(fields, path, object_of(value), found)
            case TaggedType() as tagged:
                members = object_of(value)
                tag = text_of(members[tagged.tag])
                found[path] = tag
                self._read_field_choices(tagged.variant(tag).fields, f'{path}<{tag}>', members, found)
            case (
                TextType() | IntegerType() | DecimalTextType() | UuidType() | EpochMicrosType() | MicrosType() | SlotType()
            ):
                return

    def _read_field_choices(self, fields: Sequence[Field], path: str, members: JsonObject, found: dict[str, str]) -> None:
        for field in fields:
            self._read_choices(field.type, f'{path}.{field.name}', members.get(field.name), found)

    def _sample(self, index: int, path: str, choices: _Choices, random: Random, area: bytearray) -> Json:
        member = member_of(path)
        match self._types[index]:
            case BoolType():
                return choices.option(path, ('false', 'true')) == 'true'
            case TextType(max_bytes=max_bytes):
                return random.choice(self._values.texts.get(member, (f'sample {member}',)))[:max_bytes]
            case IntegerType(min=lowest, max=highest):
                return min(max(random.choice((0, 1)), lowest), highest)
            case DecimalTextType(min=lowest, max=highest):
                return str(min(max(1, lowest), highest))
            case UuidType():
                named = self._values.ids_of_the_call.get(member)
                return str(named or sample_uuid(self._values.same_fact.get(member, path)))
            case EpochMicrosType():
                return sample_instant_micros(self._values.same_fact.get(member, path))
            case MicrosType(min=lowest, max=highest):
                return min(max(1_000_000, lowest), highest)
            case SlotType():
                content = random.choice(self._values.slots.get(_owner_of_slot(path), (b'1',)))
                offset = len(area)
                area.extend(content)
                return {'offset': offset, 'length': len(content)}
            case DocumentType(name=name):
                samples = self._values.documents[name]
                return samples[choices.option(path, self._options(path, list(samples)))]
            case ChoiceType(texts=texts):
                return choices.option(path, self._options(path, texts))
            case OptionalType(inner=inner):
                if choices.option(path, (_ABSENT, _PRESENT)) == _ABSENT:
                    return None
                return self._sample(inner, f'{path}?', choices, random, area)
            case ListType(item=item):
                if choices.option(path, (_EMPTY, _ONE_ITEM)) == _EMPTY:
                    return []
                return [self._sample(item, f'{path}[]', choices, random, area)]
            case MapType(value=value):
                return {'key': self._sample(value, f'{path}{{}}', choices, random, area)}
            case RecordType(fields=fields):
                return self._record(fields, path, {}, choices, random, area)
            case TaggedType() as tagged:
                tag = choices.option(path, self._options(path, [variant.tag for variant in tagged.variants]))
                fields = tagged.variant(tag).fields
                return self._record(fields, f'{path}<{tag}>', {tagged.tag: tag}, choices, random, area)

    def _record(
        self,
        fields: Sequence[Field],
        path: str,
        members: JsonObject,
        choices: _Choices,
        random: Random,
        area: bytearray,
    ) -> JsonObject:
        for field in fields:
            value = self._sample(field.type, f'{path}.{field.name}', choices, random, area)
            if value is not None or field.required:
                members[field.name] = value
        return members


def _shapes_fixture() -> JsonObject:
    """`shapes.json`, which `answer_fixtures.rs` writes."""
    return object_of(parsed((FIXTURES / 'shapes.json').read_text(encoding='utf-8')))


def core_texts() -> dict[str, str]:
    """A text of each member that holds an id, a token, a cursor or an installation, by the name of the member."""
    return {name: text_of(text) for name, text in object_of(_shapes_fixture()['texts']).items()}


def remedies() -> dict[str, str]:
    """The remedy of each check code."""
    return {code: text_of(text) for code, text in object_of(_shapes_fixture()['remedies']).items()}


def member_of(path: str) -> str:
    """The name of the member at `path`: `verb` for `answer<held>.call.verb`, `items` for `answer.items[]`."""
    return path.rstrip('?[]{}').rpartition('.')[2]


def _owner_of_slot(path: str) -> str:
    """The name of the member whose value the slot at `path` holds. A value that a codec can refuse is a union, and its
    slot is the member `value` of the variant `decoded`: `error_data` for `end.error_data?<decoded>.value`."""
    union, decoded, _ = path.rpartition('<decoded>.value')
    return member_of(union if decoded else path)


def event_samples() -> dict[str, Json]:
    """Every event on the wire, by the name of its vector in `core/tests/fixtures/event_wire/vectors.json`."""
    document = object_of(parsed((FIXTURES.parent / 'event_wire' / 'vectors.json').read_text(encoding='utf-8')))
    return {text_of(vector['name']): vector['wire'] for vector in objects_of(document['vectors'])}


def sample_uuid(fact: str) -> uuid.UUID:
    """A run id of its own for each fact of an answer, so that a decoder that reads the wrong member is seen."""
    digest = int.from_bytes(hashlib.sha256(fact.encode('utf-8')).digest()[:8], 'big')
    return uuid.UUID(int=(0x0192_F6B0_0000_7000_8000 << 48) | (digest & 0xFFFF_FFFF_FFFF))


def sample_instant_micros(fact: str) -> int:
    """An instant of its own for each fact of an answer, with a whole count of microseconds."""
    digest = int.from_bytes(hashlib.sha256(fact.encode('utf-8')).digest()[:4], 'big')
    return _FIRST_INSTANT_MICROS + digest
