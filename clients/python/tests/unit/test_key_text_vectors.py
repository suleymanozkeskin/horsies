"""The golden key text vectors: every Python client encoder writes the same bytes and refuses a kind with no canonical key text."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Final, cast

import pytest

from horsies._outcomes import Err, Ok
from horsies.core.codec_failures import KeyKindNotCanonical
from horsies.core.run_limit_key import limit_key_json

_FIXTURE: Final[Path] = Path(__file__).resolve().parents[4] / 'core' / 'tests' / 'fixtures' / 'key_text' / 'vectors.json'
_VECTORS: Final[list[dict[str, object]]] = json.loads(_FIXTURE.read_text(encoding='utf-8'))['vectors']  # SAFETY: a vector of the fixture is a JSON object: text keys, values of any JSON type that the tests read by key


def _limit_of(value: object) -> object:  # SAFETY: `value` is the key value of a vector, of any JSON type
    def _key_fn(_input: object) -> object:
        return value

    return SimpleNamespace(_key_fn=_key_fn, _limit=SimpleNamespace(_name='keyed'))


@pytest.mark.parametrize('vector', [v for v in _VECTORS if not v.get('refused')], ids=lambda v: str(v['name']))
def test_a_canonical_key_text_is_written_byte_for_byte(vector: dict[str, object]) -> None:  # SAFETY: a vector of the fixture is a JSON object: text keys, values of any JSON type that the tests read by key
    result = limit_key_json(cast('object', _limit_of(vector['value'])), None, 'test')  # type: ignore[arg-type]  # SAFETY: `_limit_of` gives a `SimpleNamespace` that stands in for a run limit; `limit_key_json` takes a `RunLimit`
    assert isinstance(result, Ok), result
    assert result.value.decode('utf-8') == vector['key_text']


@pytest.mark.parametrize('vector', [v for v in _VECTORS if v.get('refused')], ids=lambda v: str(v['name']))
def test_a_key_kind_with_no_canonical_form_is_refused(vector: dict[str, object]) -> None:  # SAFETY: a vector of the fixture is a JSON object: text keys, values of any JSON type that the tests read by key
    result = limit_key_json(cast('object', _limit_of(vector['value'])), None, 'test')  # type: ignore[arg-type]  # SAFETY: `_limit_of` gives a `SimpleNamespace` that stands in for a run limit; `limit_key_json` takes a `RunLimit`
    assert isinstance(result, Err), result
    assert isinstance(result.error, KeyKindNotCanonical)
