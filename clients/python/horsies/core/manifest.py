"""Resolve the Pydantic broker config into the core's producer manifest.

`to_producer_manifest` is the one place where the user config (Pydantic)
meets the core's input (the manifest generated from horsies-core). It maps
`PostgresConfig` field by field. The typed values of the database section
(the session database, `pool_recycle`, the TCP keepalive and user timeout
settings) follow the rules of `clients/python/horsies/core/manifest_database.py`, which the
worker manifest builder shares. The input that `PostgresConfig` does not
hold, the schema mode, is a parameter: the caller decides it.
`wire_schema_mode` gives the manifest text of a `SchemaMode`.
`install_coverage_of` gives the core the coverage request of the handle's
schema install from the app's `RetentionConfig`.

Pydantic refuses every user error first, so a manifest built here is one
that the core accepts. A refusal by the core is a defect of this function.
"""

from __future__ import annotations

from collections.abc import Mapping

from horsies._catalog.manifest import (
    MANIFEST_VERSION,
    DatabaseManifest,
    PoolRecycle,
    PoolRecycleAfterSeconds,
    PoolRecycleNever,
    ProducerManifest,
    SchemaMode,
    SendManifest,
    SessionDatabase,
    SessionDatabaseSameAsDatabaseUrl,
    SessionDatabaseSeparate,
    TcpKeepalivesConfig,
    TcpKeepalivesConfigOff,
    TcpKeepalivesConfigOn,
    TcpUserTimeoutConfig,
    TcpUserTimeoutConfigAfter,
    TcpUserTimeoutConfigSystemDefault,
)
from horsies.core.manifest_database import (
    core_database_url,
    pool_recycle_with,
    session_database_with,
    tcp_keepalives_with,
    tcp_user_timeout_with,
)
from horsies._core import InstallCoverage
from horsies.core.models.app_database import AppDatabase, app_databases_manifest
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.retention import RetentionConfig
from horsies.core.models.schema_mode import SchemaMode as PublicSchemaMode


def to_producer_manifest(
    config: PostgresConfig,
    *,
    schema: SchemaMode,
    app_databases: Mapping[str, AppDatabase],
) -> ProducerManifest:
    """The producer manifest of `config`, whose handle declares
    `app_databases` (`AppConfig.app_databases`; `NO_APP_DATABASES` for a
    handle that serves no send in a caller's transaction).

    Pure: no I/O. `schema` comes from the caller.
    """
    return ProducerManifest(
        manifest_version=MANIFEST_VERSION,
        database=_database_manifest(config),
        schema=schema,
        send=SendManifest(
            retain_rerun_input_default=config.retain_rerun_input_default,
        ),
        app_databases=app_databases_manifest(app_databases),
    )


def wire_schema_mode(mode: PublicSchemaMode) -> SchemaMode:
    """The manifest text of the schema mode `mode`. Pure."""
    match mode:
        case PublicSchemaMode.MIGRATE_AND_VALIDATE:
            return 'MIGRATE_AND_VALIDATE'
        case PublicSchemaMode.OBSERVE_ONLY:
            return 'OBSERVE_ONLY'
        case PublicSchemaMode.ASSUME_INITIALIZED:
            return 'ASSUME_INITIALIZED'


def install_coverage_of(retention: RetentionConfig) -> InstallCoverage:
    """The coverage request of the schema install of a broker whose app has
    `retention`: its two horizons and every period that a send can stamp,
    the request of the worker start's pass. The core install runs it gated,
    after the migrations, so the history leaves of the current UTC day and of
    the lookahead exist for each class with or without a worker.

    Pure: no I/O. `retention` passed its Pydantic validation, so the core
    accepts every value; a refusal (`ValueError`) is a defect of this
    function.
    """
    return InstallCoverage(
        history_horizon_days=retention.history_leaf_horizon_days,
        heartbeat_horizon_hours=retention.heartbeat_leaf_horizon_hours,
        declared_period_days=[int(days) for days in sorted(retention.sendable_periods())],
    )


def _database_manifest(config: PostgresConfig) -> DatabaseManifest:
    return DatabaseManifest(
        database_url=core_database_url(config.database_url.get_secret_value()),
        session_database=_session_database(config),
        pgbouncer_transaction_mode=config.pgbouncer_transaction_mode,
        pool_pre_ping=config.pool_pre_ping,
        pool_size=config.pool_size,
        max_overflow=config.max_overflow,
        pool_timeout_seconds=config.pool_timeout_seconds,
        pool_recycle=pool_recycle_of(config),
        echo=config.echo,
        tcp_keepalives=tcp_keepalives_of(config),
        tcp_user_timeout=tcp_user_timeout_of(config),
    )


def pool_recycle_of(config: PostgresConfig) -> PoolRecycle:
    """`pool_recycle_with` with the classes of the producer manifest."""
    return pool_recycle_with(
        config.pool_recycle,
        never=PoolRecycleNever,
        after_seconds=PoolRecycleAfterSeconds,
    )


def tcp_keepalives_of(config: PostgresConfig) -> TcpKeepalivesConfig:
    """`tcp_keepalives_with` with the classes of the producer manifest."""
    return tcp_keepalives_with(
        config.tcp_keepalives,
        off=TcpKeepalivesConfigOff,
        on=TcpKeepalivesConfigOn,
    )


def tcp_user_timeout_of(config: PostgresConfig) -> TcpUserTimeoutConfig:
    """`tcp_user_timeout_with` with the classes of the producer manifest."""
    return tcp_user_timeout_with(
        config.tcp_user_timeout,
        system_default=TcpUserTimeoutConfigSystemDefault,
        after=TcpUserTimeoutConfigAfter,
    )


def _session_database(config: PostgresConfig) -> SessionDatabase:
    return session_database_with(
        config.session_database,
        same_as_database_url=SessionDatabaseSameAsDatabaseUrl,
        separate=SessionDatabaseSeparate,
    )
