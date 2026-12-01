"""The app databases of an app: the databases whose transactions a send in
the caller's transaction joins (`send_in`, `send_in_async`).

`AppConfig.app_databases` names each one, and a send names its entry in
`AppTransaction(connection, database=...)`. An entry name is 1 to 63 bytes
of `[a-z][a-z0-9_]*`, and an app declares at most 64 entries; the core
checks both (`horsies._core.check_app_databases`).

`SameAsHorsiesDatabase()` is the one location: the app's tables and the
horsies tables are in one database.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final, assert_never

from horsies._catalog.manifest import (
    AppDatabaseManifest,
    AppDatabaseManifestSameAsHorsiesDatabase,
)
from horsies._core import (
    AppDatabasesAccepted,
    AppDatabasesRefusedRecord,
    check_app_databases,
)
from horsies.core.errors import ConfigurationError, HorsiesErrorCode


@dataclass(frozen=True, slots=True)
class SameAsHorsiesDatabase:
    """The app's tables are in the horsies database. A send in the caller's
    transaction runs its statement in that transaction, so the task and the
    caller's writes commit or roll back together."""


type AppDatabase = SameAsHorsiesDatabase
"""Where an app database is."""

NO_APP_DATABASES: Final[Mapping[str, AppDatabase]] = MappingProxyType({})
"""An app that declares no app database: every send in a caller's
transaction is `TaskSendInAppDatabaseNotDeclared`."""


def app_databases_error(
    app_databases: Mapping[str, AppDatabase],
) -> ConfigurationError | None:
    '''The refusal of `app_databases`, or `None` when the core accepts each
    name and the count. Pure. The refusal has the core's code of the rule
    (`CONFIG_INVALID_APP_DATABASES`).'''
    match check_app_databases(list(app_databases)):
        case AppDatabasesAccepted():
            return None
        case AppDatabasesRefusedRecord(message=message, code=code):
            return ConfigurationError(
                message="AppConfig.app_databases is not valid",
                code=HorsiesErrorCode(code),
                notes=[message, f"got the names {sorted(app_databases)}"],
                help_text=(
                    'name each app database with 1 to 63 bytes of [a-z][a-z0-9_]*, '
                    'for example "core", and declare at most 64'
                ),
            )
        case _ as unreachable:
            assert_never(unreachable)


def app_databases_manifest(
    app_databases: Mapping[str, AppDatabase],
) -> dict[str, AppDatabaseManifest]:
    '''The manifest form of `app_databases`, by name. Pure.'''
    return {
        name: _location_manifest(location)
        for name, location in app_databases.items()
    }


def _location_manifest(location: AppDatabase) -> AppDatabaseManifest:
    '''The manifest form of one location. Pure.'''
    match location:
        case SameAsHorsiesDatabase():
            return AppDatabaseManifestSameAsHorsiesDatabase()
        case _ as unreachable:
            assert_never(unreachable)
