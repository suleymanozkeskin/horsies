"""The `scenario` fixture: a fresh database with the ledger, a folder for worker logs, and the live workers."""

from __future__ import annotations

import pathlib
from collections.abc import Iterator
from dataclasses import dataclass

import pytest

from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import IDLE_IN_TRANSACTION_SESSION_TIMEOUT, Workers
from tests.e2e.scenarios.topology import transactions_through_the_pool


@dataclass(frozen=True)
class Scenario:
    """The database and the workers of one scenario run."""

    url: str
    workers: Workers


@pytest.fixture
def scenario(tmp_path: pathlib.Path) -> Iterator[Scenario]:
    """pytest shows the printed worker log tails only when the test fails."""
    admin_url, name, url = create_temp_database(idle_in_transaction_timeout=IDLE_IN_TRANSACTION_SESSION_TIMEOUT)
    ledger.install(url)
    workers = Workers(url, tmp_path, extra_env={})
    try:
        yield Scenario(url=url, workers=workers)
    finally:
        problems = workers.close()
        print(workers.tails())
        through_the_pool = transactions_through_the_pool(url)
        drop_temp_database(admin_url, name)
    assert problems == [], problems
    assert through_the_pool is None or through_the_pool > 0, 'the pool carried no transaction of this scenario: its apps went around the pool'
