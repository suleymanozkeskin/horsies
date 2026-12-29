# clients/python/examples/acme/settings.py
"""The database URL of the Acme Clothing showcase.

``ACME_DATABASE_URL`` in the environment names the database. It has no default: a
missing or a blank value stops the program at its start. The Perennial tables and the
``acme_*`` tables live in that one database, so give it a name of its own
(``acme_demo``).
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final
from urllib.parse import urlsplit, urlunsplit

ACME_URL_VARIABLE: Final[str] = 'ACME_DATABASE_URL'
ACME_DATABASE_NAME: Final[str] = 'acme_demo'
MAINTENANCE_DATABASE_NAME: Final[str] = 'postgres'
PSYCOPG_SCHEME: Final[str] = 'postgresql'


class SettingsError(RuntimeError):
    """A database URL could not be resolved into something usable."""


@dataclass(frozen=True, slots=True)
class DatabaseSettings:
    """Every connection string Acme Clothing needs, derived from one URL."""

    url: str
    """``postgresql://`` URL handed to :class:`perennial.Database`."""

    psycopg_dsn: str
    """Same target, plain libpq form, used by ``store`` for domain tables."""

    maintenance_dsn: str
    """The ``postgres`` database on the same server, used to create the demo one."""

    database_name: str
    """Database the showcase writes to."""


def _with_database_name(url: str, database_name: str) -> str:
    """Return ``url`` pointing at ``database_name`` on the same server."""
    parts = urlsplit(url)
    return urlunsplit((
        parts.scheme,
        parts.netloc,
        f'/{database_name}',
        parts.query,
        parts.fragment,
    ))


def _database_name_of(url: str) -> str:
    """Return the database name, rejecting URLs Perennial cannot use."""
    if not url.startswith(f'{PSYCOPG_SCHEME}://'):
        raise SettingsError(
            f'{ACME_URL_VARIABLE} must start with "{PSYCOPG_SCHEME}://". '
            'Perennial takes a postgresql:// URL that names no driver.',
        )
    database_name = urlsplit(url).path.lstrip('/')
    if not database_name:
        raise SettingsError(
            f'{ACME_URL_VARIABLE} has no database name. '
            f'Append "/{ACME_DATABASE_NAME}".',
        )
    return database_name


def resolve_database_settings(environment: Mapping[str, str]) -> DatabaseSettings:
    """Derive every connection string from ``ACME_DATABASE_URL`` of ``environment``."""
    url = environment.get(ACME_URL_VARIABLE, '').strip()
    if not url:
        raise SettingsError(
            f'{ACME_URL_VARIABLE} is not set or it is blank. Set it to the URL of the '
            f'showcase database: postgresql://USER:PASSWORD@HOST:5432/{ACME_DATABASE_NAME}',
        )
    database_name = _database_name_of(url)
    return DatabaseSettings(
        url=url,
        psycopg_dsn=url,
        maintenance_dsn=_with_database_name(url, MAINTENANCE_DATABASE_NAME),
        database_name=database_name,
    )


DATABASE: Final[DatabaseSettings] = resolve_database_settings(os.environ)
