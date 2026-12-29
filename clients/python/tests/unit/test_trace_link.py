"""`TraceLink.parse`: the template of the trace link of the web UI, and the refusal of a text that is none."""

from __future__ import annotations

import pytest

import perennial

TEMPLATE = 'https://traces.example.com/t/{trace_id}'


def test_a_template_reads_back_as_the_same_link() -> None:
    parsed = perennial.TraceLink.parse(TEMPLATE)
    assert isinstance(parsed, perennial.Ok), parsed
    assert parsed.value.to_text() == TEMPLATE
    assert perennial.TraceLink.parse(parsed.value.to_text()) == parsed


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
    refused = perennial.TraceLink.parse(text)
    assert isinstance(refused, perennial.Err), refused
    assert refused.error.code is perennial.InvalidCallCode.TEXT_FORM_MALFORMED
    assert refused.error.field == 'text'
    assert refused.error.retry is perennial.RetryCondition.AFTER_CALL_CHANGE
    assert rule in str(refused.error.detail), refused.error
