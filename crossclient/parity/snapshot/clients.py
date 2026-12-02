"""Python clients of a dual-run database, for the candidate side of an operation dual-run."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta

from pydantic import SecretStr

from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.types.result import Err, Ok
from crossclient.parity.snapshot.databases import DualRunDatabase


@asynccontextmanager
async def open_broker(database: DualRunDatabase) -> AsyncGenerator[PostgresBroker, None]:
    """The broker of an app on ``database``, whose baseline the app installed
    (``Horsies.install_schema_async``, on the handle of that broker); closed
    at exit.

    Raises ``AssertionError`` when the install fails or is refused.
    """
    app = Horsies(
        AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(database_url=SecretStr(database.url)),
        ),
    )
    broker = app.get_broker()
    try:
        match await app.install_schema_async():
            case Err(refused):
                raise AssertionError(f'the broker refused the dual-run database: {refused}')
            case Ok():
                pass
        yield broker
    finally:
        _ = await broker.close_async()


def install_as_a_client(database: DualRunDatabase) -> None:
    """The schema install that a client's broker runs before its first operation.

    The install ends with the coverage pass of the default retention config
    (``Horsies.install_schema_async``). A side that runs raw
    statements runs it first, when the other side runs its operation through
    a broker of ``open_broker``: both sides then start their operation from
    the state that the install leaves, and the pair compares the operation.

    Raises ``AssertionError`` when the broker refuses the schema.
    """

    async def install() -> None:
        async with open_broker(database):
            pass

    asyncio.run(install())
