"""The URLs of a long run: the direct URL of its database, and the URL of the same database through a fault proxy."""

from __future__ import annotations

from typing import Final
from urllib.parse import urlsplit, urlunsplit

POSTGRES_PORT: Final = 5432
"""The port of a PostgreSQL URL that names none (the default port of the server)."""


def proxy_url(direct_url: str, port: int) -> str:
    """The URL of the database through a proxy on this host at `port`, with no TLS (the proxy reads the messages). The
    user and the password of the direct URL stay; the query keeps every item but `sslmode`."""
    parts = urlsplit(direct_url)
    credentials = ''
    if parts.username is not None:
        secret = '' if parts.password is None else f':{parts.password}'
        credentials = f'{parts.username}{secret}@'
    kept = [item for item in parts.query.split('&') if item and not item.startswith('sslmode=')]
    query = '&'.join([*kept, 'sslmode=disable'])
    return urlunsplit((parts.scheme, f'{credentials}127.0.0.1:{port}', parts.path, query, ''))
