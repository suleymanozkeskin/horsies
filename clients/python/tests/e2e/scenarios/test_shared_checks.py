"""Planted-break proofs for the shared checks: a bad value fails the check and a good value passes."""

from __future__ import annotations

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger


def test_check_recorded_origin_fails_on_a_wrong_root_origin() -> None:
    good = f'G:0:{perennial.SentByCaller()!r}|{perennial.SentByCaller()!r}'
    inv.check_recorded_origin(
        good, origin=perennial.SentByCaller(), root_origin=perennial.SentByCaller(), subject='planted good'
    )
    wrong = f'G:0:{perennial.SentByCaller()!r}|RerunOf(source=tr_planted)'
    with pytest.raises(AssertionError, match='recorded origin'):
        inv.check_recorded_origin(
            wrong, origin=perennial.SentByCaller(), root_origin=perennial.SentByCaller(), subject='planted wrong'
        )


@pytest.mark.asyncio
async def test_check_refusals_fails_when_a_refused_write_is_missing(db_url: str) -> None:
    ledger.install(db_url)
    later = ledger.AttemptFacts(operation_key='shared-op', attempt=2, fencing_token=2)
    stale = ledger.AttemptFacts(operation_key='shared-op', attempt=1, fencing_token=1)
    await ledger.apply_effect_at(db_url, 'ship', 'A', later)
    await ledger.apply_effect_at(db_url, 'ship', 'A', stale)
    refused = inv.check_refusals(db_url, {('ship', 'A', 1)})
    assert [(r.effect, r.key, r.attempt) for r in refused] == [('ship', 'A', 1)]
    with pytest.raises(AssertionError, match='refused stale writes'):
        inv.check_refusals(db_url, {('ship', 'A', 2)})
