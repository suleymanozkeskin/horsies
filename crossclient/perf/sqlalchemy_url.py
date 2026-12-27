"""The SQLAlchemy URL of a database URL, for the engine that the harness opens.

The library opens no SQLAlchemy engine: every statement of a broker runs in
the core. The harness seeds and reads rows directly, on an engine of its own.
"""

from __future__ import annotations

from typing import Final

_SQLALCHEMY_SCHEME: Final = 'postgresql+psycopg'
_ACCEPTED_SCHEMES: Final = ('postgresql', 'postgres')


def sqlalchemy_url(url: str) -> str:
    """The SQLAlchemy URL that opens ``url`` with psycopg 3: the scheme
    becomes ``postgresql+psycopg`` and the rest is kept as it is.

    ``url`` uses ``postgresql://`` or ``postgres://``, as ``Database`` accepts
    it. Any other URL is a defect of the caller: ``AssertionError``.
    """
    scheme, separator, rest = url.partition('://')
    if not separator or scheme not in _ACCEPTED_SCHEMES or not rest:
        raise AssertionError(
            f'sqlalchemy_url got a database URL that Database refuses: {url!r}'
        )
    return f'{_SQLALCHEMY_SCHEME}://{rest}'
