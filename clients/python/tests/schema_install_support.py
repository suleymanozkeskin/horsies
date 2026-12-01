"""The app of a test that needs a broker with the schema installed.

The schema install is a call of the app (``Horsies.install_schema_async``). A
test that needs a broker of a given ``PostgresConfig`` builds an app on that
config with ``app_on``, takes ``app.get_broker()``, and installs through the
app: the install runs on the handle of that broker.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final

from horsies.core.app import Horsies
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance

TEST_KEY_HORIZON: Final = timedelta(days=1)
"""The idempotency key horizon of the app of a test."""


def app_on(config: PostgresConfig) -> Horsies:
    """A new app on ``config``, with no outage tolerance and the key horizon
    of a test. No I/O: the broker of ``app.get_broker()`` connects at its
    first call."""
    return Horsies(
        AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=TEST_KEY_HORIZON,
            database=config,
        ),
    )
