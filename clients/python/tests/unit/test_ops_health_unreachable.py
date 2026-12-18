"""`app.ops.health()` on a database that does not answer is a `NotRead` with the `TransientError`, as every other read."""

from __future__ import annotations

from datetime import timedelta

import horsies


def test_health_on_an_unreachable_database_is_a_not_read_with_the_transient_error() -> None:
    created = horsies.Horsies.create(
        horsies.Definitions(),
        database=horsies.Database(url='postgresql://postgres@127.0.0.1:1/never_answers'),
        give_up_after=timedelta(seconds=1),
    )
    assert isinstance(created, horsies.Ok), created
    with created.value as app:
        outcome = app.ops.health()
    assert isinstance(outcome, horsies.NotRead), outcome
    assert isinstance(outcome.reason, horsies.TransientError), outcome
