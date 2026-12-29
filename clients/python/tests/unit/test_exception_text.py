"""The text of a body's raised exception in a stored end: a pydantic refusal holds the model, the fields and the rules,
never the refused value."""

from __future__ import annotations

import pytest
from pydantic import BaseModel, ValidationError

from perennial.core.exception_text import exception_end_text, exception_message


class _Strict(BaseModel):
    count: int
    name: str


def _refusal() -> ValidationError:
    with pytest.raises(ValidationError) as caught:
        _Strict.model_validate({'count': 'secret-marker-77', 'name': 5})
    return caught.value


def test_a_validation_error_names_the_model_the_fields_and_the_rules_and_holds_no_refused_value() -> None:
    text = exception_end_text(_refusal())
    assert text.startswith('ValidationError: validation failed: count: ')
    assert '; name: ' in text
    assert 'secret-marker-77' not in text
    assert 'input_value' not in text


class _NoText(Exception):
    def __str__(self) -> str:
        raise RuntimeError('no text')


def test_an_exception_whose_text_cannot_be_made_keeps_its_type_in_the_end() -> None:
    assert exception_message(_NoText()) == '<exception __str__ failed: RuntimeError>'
    assert exception_end_text(_NoText()) == '_NoText: <exception __str__ failed: RuntimeError>'


def test_the_message_of_any_other_exception_is_its_own_text() -> None:
    assert exception_message(ValueError('bad value 7')) == 'bad value 7'
    assert exception_end_text(KeyError('k')) == "KeyError: 'k'"
