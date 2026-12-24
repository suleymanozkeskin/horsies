"""`TraceLink.parse`: the template of the trace link of the web UI, and the refusal of a text that is none."""

from __future__ import annotations

import pytest

import horsies

TEMPLATE = 'https://traces.example.com/t/{trace_id}'


def test_a_template_reads_back_as_the_same_link() -> None:
    parsed = horsies.TraceLink.parse(TEMPLATE)
    assert isinstance(parsed, horsies.Ok), parsed
    assert parsed.value.to_text() == TEMPLATE
    assert horsies.TraceLink.parse(parsed.value.to_text()) == parsed


@pytest.mark.parametrize(
    ('text', 'rule'),
    [
        ('', 'bytes'),
        ('https://traces.example.com/t', '0 times'),
        ('https://traces.example.com/{trace_id}/{trace_id}', '2 times'),
        ('ftp://traces.example.com/{trace_id}', 'https:// or http://'),
        ('https:///{trace_id}', 'no host'),
        ('https://traces.example.com/{trace_id}?q={x}', 'outside'),
        ('https://traces.example.com/a b/{trace_id}', '0x20'),
    ],
)
def test_a_text_that_is_no_template_is_an_invalid_call_that_names_its_rule(text: str, rule: str) -> None:
    refused = horsies.TraceLink.parse(text)
    assert isinstance(refused, horsies.Err), refused
    assert refused.error.code is horsies.InvalidCallCode.TEXT_FORM_MALFORMED
    assert refused.error.field == 'text'
    assert refused.error.retry is horsies.RetryCondition.AFTER_CALL_CHANGE
    assert rule in str(refused.error.detail), refused.error
