"""The schema install of a broker that a test builds with no app.

``Horsies.install_schema_async`` runs the schema step of the app's broker
(``PostgresBroker._install_schema_async``). A test that builds a
``PostgresBroker`` of its own runs the same step on that broker's handle.
"""

from __future__ import annotations

from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.brokers.result_types import DatabaseSchemaInstallError
from horsies.core.models.schema_install import SchemaInstall
from horsies.core.types.result import Result


async def install_schema_of(
    broker: PostgresBroker,
) -> Result[SchemaInstall, DatabaseSchemaInstallError]:
    """Run the schema step of the handle of ``broker`` now: the call that
    ``Horsies.install_schema_async`` makes on the app's broker. Writes in
    ``MIGRATE_AND_VALIDATE``. The answers are those of
    ``Horsies.install_schema_async``."""
    return await broker._install_schema_async()  # pyright: ignore[reportPrivateUsage]
