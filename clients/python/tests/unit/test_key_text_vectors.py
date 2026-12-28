"""The golden key text vectors: every Python client encoder writes the same bytes and refuses a kind with no canonical key text."""

from __future__ import annotations

import enum
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Final

import pytest
from pydantic import BaseModel

import perennial
from perennial import EncodedValue
from perennial._outcomes import Err, Ok
from perennial.core.codec_failures import KeyKindNotCanonical, LimitKeyFieldMissing
from perennial.core.run_limit_key import limit_key_json

_FIXTURE: Final[Path] = Path(__file__).resolve().parents[4] / 'core' / 'tests' / 'fixtures' / 'key_text' / 'vectors.json'
_VECTORS: Final[list[dict[str, object]]] = json.loads(_FIXTURE.read_text(encoding='utf-8'))['vectors']  # SAFETY: a vector of the fixture is a JSON object: text keys, values of any JSON type that the tests read by key
_KEYED: Final = perennial.RunLimit('keyed', initial_max_open=1, when_full=perennial.WhenFull.WAIT).per_key(field='key')


@pytest.mark.parametrize('vector', [v for v in _VECTORS if not v.get('refused')], ids=lambda v: str(v['name']))
def test_a_canonical_key_text_is_written_byte_for_byte(vector: dict[str, object]) -> None:  # SAFETY: a vector of the fixture is a JSON object: text keys, values of any JSON type that the tests read by key
    result = limit_key_json(_KEYED, {'key': vector['value']}, 'test')
    assert isinstance(result, Ok), result
    assert result.value.decode('utf-8') == vector['key_text']


@pytest.mark.parametrize('vector', [v for v in _VECTORS if v.get('refused')], ids=lambda v: str(v['name']))
def test_a_key_kind_with_no_canonical_form_is_refused(vector: dict[str, object]) -> None:  # SAFETY: a vector of the fixture is a JSON object: text keys, values of any JSON type that the tests read by key
    result = limit_key_json(_KEYED, {'key': vector['value']}, 'test')
    assert isinstance(result, Err), result
    assert isinstance(result.error, KeyKindNotCanonical)


@dataclass(frozen=True)
class _DataclassInput:
    key: str
    other: int


class _ModelInput(BaseModel):
    key: str
    other: int


class _Region(enum.StrEnum):
    NORTH = 'north'


@pytest.mark.parametrize(
    'value',
    [
        pytest.param({'key': 'north', 'other': 1}, id='mapping'),
        pytest.param({'key': _Region.NORTH}, id='enum-member'),
        pytest.param(_DataclassInput(key='north', other=1), id='dataclass'),
        pytest.param(_ModelInput(key='north', other=1), id='pydantic-model'),
        pytest.param(EncodedValue('{"key":"north","other":1}', 25), id='encoded-value'),
    ],
)
def test_the_key_is_the_field_in_the_json_form_of_each_kind_of_input(value: object) -> None:  # SAFETY: the inputs of the cases have no common type
    result = limit_key_json(_KEYED, value, 'test')
    assert isinstance(result, Ok), result
    assert result.value == b'"north"'


@pytest.mark.parametrize('value', [{'other': 1}, EncodedValue('{"other":1}', 11), 'north', 7])
def test_an_input_without_the_key_field_is_refused_by_the_name_of_the_field(value: object) -> None:  # SAFETY: the inputs of the cases have no common type
    result = limit_key_json(_KEYED, value, 'test')
    assert isinstance(result, Err), result
    assert result.error == LimitKeyFieldMissing('key')
