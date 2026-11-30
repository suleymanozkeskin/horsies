"""Fail-closed environment and safety checks for ``faults/run``.

Rules:
- Executing any database/fault proof requires an explicit opt-in:
  ``--i-understand-this-drops-databases`` or ``HORSIES_FAULTS_OPT_IN=1``.
- The disposable PostgreSQL server URL is read ONLY from
  ``HORSIES_TEST_DATABASE_URL`` and the transaction pooler ONLY from
  ``HORSIES_TEST_DATABASE_URL_TRANSACTION``.
- ``DATABASE_URL``, ``DB_PASSWORD``, ``HORSES_E2E_DB_URL``, ``.env`` files, and
  ``localhost`` defaults are NEVER read or synthesized.
- ``--resolve-only`` executes nothing and needs neither opt-in nor database URLs.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final

from faults.runner.model import Err, ManifestEntry, Ok, Outcome, Requirement, RunnerKind

OPT_IN_FLAG: Final = '--i-understand-this-drops-databases'
OPT_IN_ENV: Final = 'HORSIES_FAULTS_OPT_IN'
OPT_IN_TRUE_VALUE: Final = '1'

TEST_DB_URL_ENV: Final = 'HORSIES_TEST_DATABASE_URL'
PGBOUNCER_TX_URL_ENV: Final = 'HORSIES_TEST_DATABASE_URL_TRANSACTION'
PGBOUNCER_GATE_ENV: Final = 'HORSIES_PGBOUNCER_TEST'
NATIVE_ADDON_PATH_ENV: Final = 'HORSIES_NATIVE_ADDON_PATH'
PARITY_RUST_BIN_ENV: Final = 'HORSIES_PARITY_RUST_BIN'

FORBIDDEN_ENV_VARS: Final[tuple[str, ...]] = (
    'DATABASE_URL',
    'DB_PASSWORD',
    'HORSES_E2E_DB_URL',
    'HORSIES_TEST_DATABASE_URL_DIRECT',
    'HORSIES_STMT_PGBOUNCER_STATEMENT',
    'HORSIES_STMT_PGBOUNCER_TRANSACTION',
)


@dataclass(frozen=True, slots=True)
class MissingOptInError:
    message: str


@dataclass(frozen=True, slots=True)
class MissingDatabaseUrlError:
    variable: str
    message: str


@dataclass(frozen=True, slots=True)
class MissingPoolerUrlError:
    variable: str
    message: str


type SafetyError = MissingOptInError | MissingDatabaseUrlError | MissingPoolerUrlError


@dataclass(frozen=True, slots=True)
class SafetyConfig:
    """Validated runtime environment for executing proofs."""

    test_database_url: str | None
    pgbouncer_transaction_url: str | None


def _non_blank(env: Mapping[str, str], name: str) -> str | None:
    raw = env.get(name, '')
    stripped = raw.strip()
    return stripped if stripped else None


def validate_execution_safety(
    entries: Sequence[ManifestEntry],
    *,
    env: Mapping[str, str],
    opt_in_flag: bool,
    require_pooler_if_selected: bool,
) -> Outcome[SafetyConfig, SafetyError]:
    """Check opt-in and required database URLs before any database statement runs. Pure."""
    opt_in_env = env.get(OPT_IN_ENV, '').strip() == OPT_IN_TRUE_VALUE
    if not (opt_in_flag or opt_in_env):
        return Err(
            MissingOptInError(
                message=(
                    'Refusing to run suites that create and drop databases without explicit opt-in: '
                    f'pass {OPT_IN_FLAG} or set {OPT_IN_ENV}=1 against a dedicated disposable server'
                ),
            ),
        )

    runnable = [e for e in entries if e.runner is not RunnerKind.MISSING]
    needs_postgres = any(
        Requirement.POSTGRES_CREATEDB in e.requires or Requirement.PGBOUNCER in e.requires
        for e in runnable
    )
    needs_pooler = any(Requirement.PGBOUNCER in e.requires for e in runnable)

    db_url = _non_blank(env, TEST_DB_URL_ENV)
    if needs_postgres and db_url is None:
        return Err(
            MissingDatabaseUrlError(
                variable=TEST_DB_URL_ENV,
                message=(
                    f'{TEST_DB_URL_ENV} is not set or blank: selected proofs require a disposable '
                    f'PostgreSQL server with CREATEDB. {TEST_DB_URL_ENV} is the only accepted '
                    'variable (DATABASE_URL, DB_PASSWORD, .env files, and localhost fallbacks '
                    'are never used).'
                ),
            ),
        )

    pooler_url = _non_blank(env, PGBOUNCER_TX_URL_ENV)
    if require_pooler_if_selected and needs_pooler and pooler_url is None:
        return Err(
            MissingPoolerUrlError(
                variable=PGBOUNCER_TX_URL_ENV,
                message=(
                    f'{PGBOUNCER_TX_URL_ENV} is not set or blank: selected proofs require a '
                    'transaction-mode PgBouncer URL with no localhost fallback.'
                ),
            ),
        )

    return Ok(
        SafetyConfig(
            test_database_url=db_url,
            pgbouncer_transaction_url=pooler_url,
        ),
    )


def sanitized_subprocess_env(
    base_env: Mapping[str, str],
    safety: SafetyConfig,
) -> dict[str, str]:
    """Build a child-process environment stripped of forbidden fallback variables. Pure."""
    clean = {k: v for k, v in base_env.items() if k not in FORBIDDEN_ENV_VARS}
    if safety.test_database_url is not None:
        clean[TEST_DB_URL_ENV] = safety.test_database_url
    else:
        clean.pop(TEST_DB_URL_ENV, None)
    if safety.pgbouncer_transaction_url is not None:
        clean[PGBOUNCER_TX_URL_ENV] = safety.pgbouncer_transaction_url
        clean[PGBOUNCER_GATE_ENV] = '1'
    else:
        clean.pop(PGBOUNCER_TX_URL_ENV, None)
    return clean
