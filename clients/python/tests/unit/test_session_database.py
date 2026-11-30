"""The server URL of the test runs (``tests/session_database.py``,
``tests/e2e/helpers/env.py``, ``tests/pgbouncer_utils.py``): every database
suite reads ``HORSIES_TEST_DATABASE_URL`` (plus pool-specific suffixes for
PgBouncer) and fails closed with no fallback to legacy variables, ``.env``,
``DB_PASSWORD``, or ``localhost``.
"""

from __future__ import annotations

import pytest

from tests.e2e.helpers.env import (
    TASK_MODULE_URL_ENV_NAME,
    e2e_database_url,
    e2e_database_url_in,
)
from tests.pgbouncer_utils import (
    DIRECT_URL_VARIABLE,
    PREPARED_URL_VARIABLE,
    SESSION_URL_VARIABLE,
    STATEMENT_URL_VARIABLE,
    TRANSACTION_URL_VARIABLE,
    PgbouncerUrls,
    require_pgbouncer_url,
)
from tests.session_database import (
    URL_VARIABLE,
    base_database_url,
    is_pytest_collect_only,
    suite_database_url,
)

pytestmark = [pytest.mark.unit]


def _clear_database_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        'HORSIES_TEST_DATABASE_URL',
        'HORSIES_TEST_DATABASE_URL_DIRECT',
        'HORSIES_TEST_DATABASE_URL_TRANSACTION',
        'HORSIES_TEST_DATABASE_URL_PREPARED',
        'HORSIES_TEST_DATABASE_URL_SESSION',
        'HORSIES_TEST_DATABASE_URL_STATEMENT',
        'HORSES_E2E_DB_URL',
        'DATABASE_URL',
        'DB_PASSWORD',
    ):
        monkeypatch.delenv(name, raising=False)


def test_base_database_url_uses_horsies_test_database_url_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_database_env(monkeypatch)
    monkeypatch.setenv('HORSIES_TEST_DATABASE_URL', 'postgresql://first@db-a:5433/one')
    monkeypatch.setenv('HORSES_E2E_DB_URL', 'postgresql://legacy@db-b:5434/two')
    monkeypatch.setenv('DATABASE_URL', 'postgresql://prod@db-c:5432/prod')
    monkeypatch.setenv('DB_PASSWORD', 'secret')

    assert URL_VARIABLE == 'HORSIES_TEST_DATABASE_URL'
    assert base_database_url() == 'postgresql://first@db-a:5433/one'


def test_base_database_url_fails_closed_and_ignores_legacy_variables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_database_env(monkeypatch)
    monkeypatch.setenv('HORSES_E2E_DB_URL', 'postgresql://legacy@db-b:5434/two')
    monkeypatch.setenv('DATABASE_URL', 'postgresql://prod@db-c:5432/prod')
    monkeypatch.setenv('HORSIES_TEST_DATABASE_URL_DIRECT', 'postgresql://direct@db-d:15432/four')
    monkeypatch.setenv('DB_PASSWORD', 'secret')

    with pytest.raises(RuntimeError, match='HORSIES_TEST_DATABASE_URL'):
        base_database_url()

    monkeypatch.setenv('HORSIES_TEST_DATABASE_URL', '   ')
    with pytest.raises(RuntimeError, match='HORSIES_TEST_DATABASE_URL'):
        base_database_url()


def test_e2e_database_url_requires_horsies_test_database_url_and_ignores_legacy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_database_env(monkeypatch)
    assert TASK_MODULE_URL_ENV_NAME == 'HORSIES_TEST_DATABASE_URL'

    legacy_env = {
        'HORSES_E2E_DB_URL': 'postgresql://legacy@db-b:5434/two',
        'DATABASE_URL': 'postgresql://prod@db-c:5432/prod',
        'DB_PASSWORD': 'secret',
    }
    with pytest.raises(RuntimeError, match='HORSIES_TEST_DATABASE_URL'):
        e2e_database_url_in(legacy_env)

    with pytest.raises(RuntimeError, match='HORSIES_TEST_DATABASE_URL'):
        e2e_database_url_in({**legacy_env, 'HORSIES_TEST_DATABASE_URL': '  '})

    monkeypatch.setenv('HORSES_E2E_DB_URL', 'postgresql://legacy@db-b:5434/two')
    monkeypatch.setenv('DB_PASSWORD', 'secret')
    with pytest.raises(RuntimeError, match='HORSIES_TEST_DATABASE_URL'):
        e2e_database_url()

    monkeypatch.setenv('HORSIES_TEST_DATABASE_URL', 'postgresql://disposable@db-e:5432/horsies')
    assert e2e_database_url() == 'postgresql://disposable@db-e:5432/horsies?connect_timeout=1'


def test_pgbouncer_urls_use_unified_names_and_ignore_legacy_direct_variable() -> None:
    assert DIRECT_URL_VARIABLE == 'HORSIES_TEST_DATABASE_URL'
    assert TRANSACTION_URL_VARIABLE == 'HORSIES_TEST_DATABASE_URL_TRANSACTION'

    legacy_env = {
        'HORSIES_TEST_DATABASE_URL_DIRECT': 'postgresql://direct@localhost:15432/horsies',
        'DATABASE_URL': 'postgresql://prod@localhost:5432/prod',
        'DB_PASSWORD': 'testpassword',
    }
    with pytest.raises(RuntimeError, match='HORSIES_TEST_DATABASE_URL'):
        require_pgbouncer_url(DIRECT_URL_VARIABLE, environ=legacy_env)

    with pytest.raises(RuntimeError, match='HORSIES_TEST_DATABASE_URL_TRANSACTION'):
        require_pgbouncer_url(TRANSACTION_URL_VARIABLE, environ=legacy_env)

    configured = {
        'HORSIES_TEST_DATABASE_URL': 'postgresql://pg@pg:15432/horsies',
        'HORSIES_TEST_DATABASE_URL_DIRECT': 'postgresql://legacy@pg:15432/legacy',
        'HORSIES_TEST_DATABASE_URL_TRANSACTION': 'postgresql://pg@pg:16432/horsies',
    }
    assert require_pgbouncer_url(DIRECT_URL_VARIABLE, environ=configured) == (
        'postgresql://pg@pg:15432/horsies'
    )
    assert require_pgbouncer_url(TRANSACTION_URL_VARIABLE, environ=configured) == (
        'postgresql://pg@pg:16432/horsies'
    )

    minimal = PgbouncerUrls(
        db_name='horsies_test_pgb_1',
        direct='postgresql://pg@pg:15432/horsies_test_pgb_1',
        transaction='postgresql://pg@pg:16432/horsies_test_pgb_1',
    )
    with pytest.raises(RuntimeError, match=PREPARED_URL_VARIABLE):
        _ = minimal.prepared
    with pytest.raises(RuntimeError, match=SESSION_URL_VARIABLE):
        _ = minimal.session
    with pytest.raises(RuntimeError, match=STATEMENT_URL_VARIABLE):
        _ = minimal.statement


def test_suite_database_url_skips_connection_under_collect_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import tests.session_database as sd

    assert is_pytest_collect_only(['tests/e2e', '--collect-only', '-q']) is True
    assert is_pytest_collect_only(['--co', 'tests/integration']) is True
    assert is_pytest_collect_only(['tests/e2e', '--', '--collect-only']) is False
    assert is_pytest_collect_only(['tests/e2e', '-q']) is False

    _clear_database_env(monkeypatch)
    monkeypatch.delenv('HORSIES_PGBOUNCER_TEST', raising=False)
    monkeypatch.setenv('HORSIES_TEST_DATABASE_URL', 'postgresql://offline@127.0.0.1:1/unused')
    monkeypatch.setattr(sd.sys, 'argv', ['pytest', '--collect-only', 'tests/e2e'])

    def _forbid_session_create() -> str:
        raise AssertionError('session_database_url must not run during --collect-only')

    monkeypatch.setattr(sd, 'session_database_url', _forbid_session_create)
    assert suite_database_url() == 'postgresql://offline@127.0.0.1:1/unused'
