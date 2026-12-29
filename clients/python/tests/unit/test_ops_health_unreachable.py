"""`app.ops.health()` on a database that does not answer is a `NotRead` with the `TransientError`, as every other read."""

from __future__ import annotations

from datetime import timedelta

import perennial


def test_health_on_an_unreachable_database_is_a_not_read_with_the_transient_error() -> None:
    created = perennial.Perennial.create(
        perennial.Definitions(),
        database=perennial.Database(url='postgresql://postgres@127.0.0.1:1/never_answers'),
        give_up_after=timedelta(seconds=1),
    )
    assert isinstance(created, perennial.Ok), created
    with created.value as app:
        outcome = app.ops.health()
    assert isinstance(outcome, perennial.NotRead), outcome
    assert isinstance(outcome.reason, perennial.TransientError), outcome
