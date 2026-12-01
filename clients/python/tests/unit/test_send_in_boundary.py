"""The parts of a send in the caller's transaction that need no database:
the connection checks, the SQLSTATE of a driver error, the app databases of
the config and of the manifest, and the answers of a command id text.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import psycopg
import pytest
from psycopg.pq import TransactionStatus
from pydantic import SecretStr
from sqlalchemy.exc import DBAPIError

from horsies import (
    MalformedSqlState,
    NoSqlState,
    SameAsHorsiesDatabase,
    ServerSqlState,
    TransactionNotUsableReason,
)
from horsies._catalog.manifest import AppDatabaseManifestSameAsHorsiesDatabase
from horsies.core.errors import ConfigurationError, HorsiesErrorCode, MultipleValidationErrors
from horsies.core.models.app import AppConfig
from horsies.core.models.app_database import app_databases_manifest
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.send_in.connection import (
    SqlAlchemyReading,
    driver_sql_state,
    psycopg_reason,
    sqlalchemy_reason,
)
from horsies.core.send_in.flow import _unclassified_sql_state  # pyright: ignore[reportPrivateUsage]

pytestmark = [pytest.mark.unit]

DB_URL: Final = 'postgresql://user@localhost:1/app'


class _Driver:
    """A DBAPI connection with an `autocommit` flag."""

    def __init__(self, autocommit: bool) -> None:
        self.autocommit = autocommit


class _NoFlag:
    """A DBAPI connection with no `autocommit` flag."""


def _reading(
    *,
    dialect: str = 'postgresql',
    in_transaction: bool = True,
    active: bool = True,
    dbapi: object = None,
) -> SqlAlchemyReading:
    return SqlAlchemyReading(
        dialect_name=dialect,
        in_transaction=in_transaction,
        transaction_active=active,
        dbapi_connection=_Driver(False) if dbapi is None else dbapi,
        driver_connection=None,
    )


class TestSqlAlchemyReasons:
    def test_an_open_transaction_outside_autocommit_holds_the_statement(self) -> None:
        assert sqlalchemy_reason(_reading()) is None

    @pytest.mark.parametrize(
        ('reading', 'reason'),
        [
            (_reading(dialect='sqlite'), TransactionNotUsableReason.NOT_POSTGRESQL),
            (_reading(dbapi=_Driver(True)), TransactionNotUsableReason.AUTOCOMMIT),
            (_reading(dbapi=_NoFlag()), TransactionNotUsableReason.AUTOCOMMIT_NOT_READABLE),
            (_reading(in_transaction=False), TransactionNotUsableReason.NO_OPEN_TRANSACTION),
            (_reading(active=False), TransactionNotUsableReason.FAILED_TRANSACTION),
        ],
    )
    def test_each_refused_state_has_its_reason(
        self, reading: SqlAlchemyReading, reason: TransactionNotUsableReason,
    ) -> None:
        assert sqlalchemy_reason(reading) is reason

    def test_a_detached_connection_is_not_connected(self) -> None:
        reading = SqlAlchemyReading(
            dialect_name='postgresql',
            in_transaction=True,
            transaction_active=True,
            dbapi_connection=None,
            driver_connection=None,
        )
        assert sqlalchemy_reason(reading) is TransactionNotUsableReason.NOT_CONNECTED


class TestPsycopgReasons:
    @pytest.mark.parametrize('autocommit', [True, False])
    def test_an_open_transaction_holds_the_statement_also_in_autocommit(
        self, autocommit: bool,
    ) -> None:
        assert psycopg_reason(False, autocommit, TransactionStatus.INTRANS) is None

    @pytest.mark.parametrize(
        ('closed', 'autocommit', 'status', 'reason'),
        [
            (True, False, TransactionStatus.INTRANS, TransactionNotUsableReason.NOT_CONNECTED),
            (False, False, TransactionStatus.UNKNOWN, TransactionNotUsableReason.NOT_CONNECTED),
            (False, False, TransactionStatus.INERROR, TransactionNotUsableReason.FAILED_TRANSACTION),
            (False, True, TransactionStatus.IDLE, TransactionNotUsableReason.AUTOCOMMIT),
            (False, False, TransactionStatus.IDLE, TransactionNotUsableReason.NO_OPEN_TRANSACTION),
            (False, False, TransactionStatus.ACTIVE, TransactionNotUsableReason.NO_OPEN_TRANSACTION),
        ],
    )
    def test_each_refused_state_has_its_reason(
        self,
        closed: bool,
        autocommit: bool,
        status: TransactionStatus,
        reason: TransactionNotUsableReason,
    ) -> None:
        assert psycopg_reason(closed, autocommit, status) is reason


class _OrigWithSqlState(Exception):
    sqlstate = '40001'


class _OrigWithPgCode(Exception):
    pgcode = '23505'


class TestDriverSqlState:
    def test_psycopg_gives_the_server_code(self) -> None:
        assert driver_sql_state(psycopg.errors.UndefinedFunction()) == '42883'

    def test_a_psycopg_error_without_a_server_reply_has_none(self) -> None:
        assert driver_sql_state(psycopg.OperationalError('connection lost')) is None

    def test_sqlalchemy_reads_sqlstate_then_pgcode_of_the_driver_error(self) -> None:
        with_sqlstate = DBAPIError('SELECT 1', None, _OrigWithSqlState())
        with_pgcode = DBAPIError('SELECT 1', None, _OrigWithPgCode())
        without = DBAPIError('SELECT 1', None, Exception('no code'))
        assert driver_sql_state(with_sqlstate) == '40001'
        assert driver_sql_state(with_pgcode) == '23505'
        assert driver_sql_state(without) is None

    def test_an_unclassified_code_keeps_its_shape(self) -> None:
        assert _unclassified_sql_state('40P01') == ServerSqlState(code='40P01')
        assert _unclassified_sql_state('4000') == MalformedSqlState(text='4000')
        assert _unclassified_sql_state('4000a') == MalformedSqlState(text='4000a')
        assert _unclassified_sql_state(None) == NoSqlState()


def _config(**app_databases: SameAsHorsiesDatabase) -> AppConfig:
    return AppConfig(
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=1),
        database=PostgresConfig(database_url=SecretStr(DB_URL)),
        app_databases=dict(app_databases),
    )


class TestAppDatabasesConfig:
    def test_no_entry_and_valid_entries_build(self) -> None:
        assert _config().app_databases == {}
        config = _config(core=SameAsHorsiesDatabase(), audit_2=SameAsHorsiesDatabase())
        assert set(config.app_databases) == {'core', 'audit_2'}

    @pytest.mark.parametrize('name', ['Core', '1core', 'core-db', 'a' * 64, ''])
    def test_a_name_outside_the_rule_is_refused_with_its_code(self, name: str) -> None:
        with pytest.raises((ConfigurationError, MultipleValidationErrors)) as raised:
            _ = AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(database_url=SecretStr(DB_URL)),
                app_databases={name: SameAsHorsiesDatabase()},
            )
        error = raised.value
        codes = (
            [item.code for item in error.report.refusals]
            if isinstance(error, MultipleValidationErrors)
            else [error.code]
        )
        assert HorsiesErrorCode.CONFIG_INVALID_APP_DATABASES in codes

    def test_more_than_64_entries_are_refused(self) -> None:
        with pytest.raises((ConfigurationError, MultipleValidationErrors)):
            _ = AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(database_url=SecretStr(DB_URL)),
                app_databases={f'db_{index}': SameAsHorsiesDatabase() for index in range(65)},
            )

    def test_the_manifest_holds_each_entry_by_name(self) -> None:
        assert app_databases_manifest({'core': SameAsHorsiesDatabase()}) == {
            'core': AppDatabaseManifestSameAsHorsiesDatabase(),
        }
        assert app_databases_manifest({}) == {}
