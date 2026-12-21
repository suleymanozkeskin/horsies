"""The effect ledger applies the fencing token rule of the task body: a stale attempt is refused, a later retry repeats."""

from __future__ import annotations

import pytest

from tests.e2e.scenarios import ledger


def test_the_effect_ledger_refuses_a_stale_attempt_and_keeps_a_later_attempts_apply_as_a_repeat(
    db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv('DATABASE_URL', db_url)
    ledger.install(db_url)
    later = ledger.AttemptFacts(operation_key='chain-1', attempt=2, fencing_token=2)
    stale = ledger.AttemptFacts(operation_key='chain-1', attempt=1, fencing_token=1)
    retry = ledger.AttemptFacts(operation_key='chain-1', attempt=3, fencing_token=3)

    ledger.apply_effect('import', 'i1', later)
    ledger.apply_effect('import', 'i1', stale)
    assert ledger.effects(db_url) == [ledger.Effect('import', 'i1', 'chain-1', 2, 2)]
    assert ledger.repeats(db_url) == []
    assert ledger.refusals(db_url) == [ledger.Refusal('import', 'i1', 'chain-1', 1, 1)]

    ledger.apply_effect('import', 'i1', retry)
    assert ledger.effects(db_url) == [ledger.Effect('import', 'i1', 'chain-1', 2, 2)]
    assert ledger.repeats(db_url) == [ledger.Repeat('import', 'i1', 'chain-1', 3)]
    assert ledger.refusals(db_url) == [ledger.Refusal('import', 'i1', 'chain-1', 1, 1)]


@pytest.mark.asyncio
async def test_the_async_effect_ledger_refuses_a_stale_attempt(db_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv('DATABASE_URL', db_url)
    ledger.install(db_url)
    later = ledger.AttemptFacts(operation_key='chain-2', attempt=2, fencing_token=2)
    stale = ledger.AttemptFacts(operation_key='chain-2', attempt=1, fencing_token=1)

    await ledger.apply_effect_async('import', 'i2', later)
    await ledger.apply_effect_async('import', 'i2', stale)
    assert ledger.effects(db_url) == [ledger.Effect('import', 'i2', 'chain-2', 2, 2)]
    assert ledger.repeats(db_url) == []
    assert ledger.refusals(db_url) == [ledger.Refusal('import', 'i2', 'chain-2', 1, 1)]
