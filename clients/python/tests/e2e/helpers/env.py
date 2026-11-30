"""One place that decides which database the e2e suite talks to.

Every caller reads ``HORSIES_TEST_DATABASE_URL`` (or the explicit variable
passed to ``e2e_database_url``) and fails closed when unset or blank: there is
no fallback to ``localhost:5432``, ``DB_PASSWORD``, ``DATABASE_URL``, or the
retired ``HORSES_E2E_DB_URL`` variable.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Final

from sqlalchemy.engine import make_url

TASK_MODULE_URL_ENV_NAME: Final = 'HORSIES_TEST_DATABASE_URL'
"""The variable that every e2e task module reads at import, in the test
process and in each scheduler or worker subprocess."""

DEFAULT_URL_ENV_NAMES: Final = (TASK_MODULE_URL_ENV_NAME,)
"""Variables consulted by ``e2e_database_url`` when none are named."""

CHECK_LIVE_URL_ENV_NAME: Final = 'HORSIES_E2E_CHECK_LIVE_DATABASE_URL'
"""The variable that ``tests.e2e.tasks.instance_check_live`` reads at import,
in place of ``TASK_MODULE_URL_ENV_NAME``: each ``horsies check --live``
process test gives its own database URL to the app. It has no default."""


def e2e_database_url(*env_names: str) -> str:
    """The e2e database URL from ``HORSIES_TEST_DATABASE_URL`` (or ``env_names``).

    Raises ``RuntimeError`` when unset or blank. Never falls back to
    ``localhost``, ``DB_PASSWORD``, ``DATABASE_URL``, or ``HORSES_E2E_DB_URL``.
    """
    return e2e_database_url_in(os.environ, *env_names)


def e2e_database_url_in(environment: Mapping[str, str], *env_names: str) -> str:
    """``e2e_database_url`` resolved from ``environment`` in place of this
    process's environment: the URL that a subprocess started with
    ``environment`` resolves."""
    names = env_names or DEFAULT_URL_ENV_NAMES
    for name in names:
        value = environment.get(name, '').strip()
        if value:
            return value
    expected = ', '.join(names)
    raise RuntimeError(
        f'{expected} is not set: set {expected} to a disposable PostgreSQL '
        'server URL; the e2e suite never falls back to localhost, DB_PASSWORD, '
        'DATABASE_URL, or HORSES_E2E_DB_URL'
    )


def database_url_mismatches(expected: str, observed: Mapping[str, str]) -> list[str]:
    """One line per source in `observed` whose URL differs from `expected`.

    Keys name the source (a module, a subprocess environment); values are
    the URL that source uses. Passwords are hidden in the lines.
    """
    return [
        f'{source}: {_shown(url)} (expected {_shown(expected)})'
        for source, url in sorted(observed.items())
        if url != expected
    ]


def _shown(url: str) -> str:
    return make_url(url).render_as_string(hide_password=True)
