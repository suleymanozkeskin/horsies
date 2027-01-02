"""Fail-closed environment, disposability, and safety checks for ``faults/run``.

Rules:
- Executing any database/fault proof requires an explicit opt-in:
  ``--i-understand-this-drops-databases`` or ``PERENNIAL_FAULTS_OPT_IN=1``.
- The disposable PostgreSQL server URL is read ONLY from
  ``PERENNIAL_TEST_DATABASE_URL`` and the transaction pooler ONLY from
  ``PERENNIAL_TEST_DATABASE_URL_TRANSACTION``.
- Before any database statement runs, ``probe_server_disposability`` connects
  to ``PERENNIAL_TEST_DATABASE_URL``'s server and refuses (exit 2) when the
  server holds any database other than ``postgres``, ``template0``,
  ``template1``, and ``<prefix>*`` (default ``perennial_test_``, configurable
  only via ``PERENNIAL_TEST_DATABASE_PREFIX``).
- ``DATABASE_URL``, ``DB_PASSWORD``, ``HORSES_E2E_DB_URL``, ``.env`` files, and
  ``localhost`` defaults are NEVER read or synthesized.
- ``PERENNIAL_PGBOUNCER_TEST`` and ``PERENNIAL_TEST_DATABASE_URL_TRANSACTION`` are
  stripped from every child process unless that entry explicitly requires
  ``pgbouncer``.
- ``--resolve-only`` executes nothing and needs neither opt-in nor database URLs.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final
from urllib.parse import urlsplit, urlunsplit

from faults.runner.model import Err, ManifestEntry, Ok, Outcome, Requirement, RunnerKind

OPT_IN_FLAG: Final = '--i-understand-this-drops-databases'
OPT_IN_ENV: Final = 'PERENNIAL_FAULTS_OPT_IN'
OPT_IN_TRUE_VALUE: Final = '1'

TEST_DB_URL_ENV: Final = 'PERENNIAL_TEST_DATABASE_URL'
PGBOUNCER_TX_URL_ENV: Final = 'PERENNIAL_TEST_DATABASE_URL_TRANSACTION'
PGBOUNCER_GATE_ENV: Final = 'PERENNIAL_PGBOUNCER_TEST'
DATABASE_PREFIX_ENV: Final = 'PERENNIAL_TEST_DATABASE_PREFIX'
DEFAULT_DATABASE_PREFIX: Final = 'perennial_test_'
NATIVE_ADDON_PATH_ENV: Final = 'PERENNIAL_NATIVE_ADDON_PATH'

ALLOWED_SYSTEM_DATABASES: Final[frozenset[str]] = frozenset(
    {'postgres', 'template0', 'template1'},
)
_DATABASE_PREFIX_RE: Final = re.compile(r'^[a-z][a-z0-9_]{0,22}_$')
DISPOSABILITY_PROBE_TIMEOUT_S: Final = 15

FORBIDDEN_ENV_VARS: Final[tuple[str, ...]] = (
    'DATABASE_URL',
    'DB_PASSWORD',
    'HORSES_E2E_DB_URL',
    'PERENNIAL_TEST_DATABASE_URL_DIRECT',
    'PERENNIAL_STMT_PGBOUNCER_STATEMENT',
    'PERENNIAL_STMT_PGBOUNCER_TRANSACTION',
    PGBOUNCER_GATE_ENV,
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


@dataclass(frozen=True, slots=True)
class InvalidDatabasePrefixError:
    prefix: str
    message: str


@dataclass(frozen=True, slots=True)
class NonDisposableServerError:
    server_label: str
    unexpected_databases: tuple[str, ...]
    allowed_prefix: str
    message: str


@dataclass(frozen=True, slots=True)
class ServerDisposabilityProbeError:
    server_label: str
    message: str


type SafetyError = (
    MissingOptInError
    | MissingDatabaseUrlError
    | MissingPoolerUrlError
    | InvalidDatabasePrefixError
)
type DisposabilityError = NonDisposableServerError | ServerDisposabilityProbeError


@dataclass(frozen=True, slots=True)
class SafetyConfig:
    """Validated runtime environment for executing proofs."""

    test_database_url: str | None
    pgbouncer_transaction_url: str | None
    database_prefix: str = DEFAULT_DATABASE_PREFIX
    needs_postgres: bool = False


def _non_blank(env: Mapping[str, str], name: str) -> str | None:
    raw = env.get(name, '')
    stripped = raw.strip()
    return stripped if stripped else None


def resolve_database_prefix(
    env: Mapping[str, str],
) -> Outcome[str, InvalidDatabasePrefixError]:
    """Validate ``PERENNIAL_TEST_DATABASE_PREFIX`` (default ``perennial_test_``). Pure."""
    raw = env.get(DATABASE_PREFIX_ENV, '')
    if raw == '':
        return Ok(DEFAULT_DATABASE_PREFIX)
    if _DATABASE_PREFIX_RE.fullmatch(raw) is not None:
        return Ok(raw)
    return Err(
        InvalidDatabasePrefixError(
            prefix=raw,
            message=(
                f'{DATABASE_PREFIX_ENV}={raw!r} is invalid: expected a lowercase identifier '
                "of at most 24 bytes ending in '_' (pattern ^[a-z][a-z0-9_]{0,22}_$)"
            ),
        ),
    )


def validate_execution_safety(
    entries: Sequence[ManifestEntry],
    *,
    env: Mapping[str, str],
    opt_in_flag: bool,
    require_pooler_if_selected: bool,
) -> Outcome[SafetyConfig, SafetyError]:
    """Check opt-in, database prefix, and required URLs before any DB statement runs. Pure."""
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

    prefix_res = resolve_database_prefix(env)
    if isinstance(prefix_res, Err):
        return Err(prefix_res.error)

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
            database_prefix=prefix_res.value,
            needs_postgres=needs_postgres,
        ),
    )


def admin_postgres_url(database_url: str) -> tuple[str, str]:
    """Normalize a PostgreSQL URL to connect to the ``postgres`` DB, returning ``(url, redacted_host)``. Pure."""
    parsed = urlsplit(database_url)
    scheme = parsed.scheme
    if scheme.startswith('postgresql+'):
        scheme = 'postgresql'
    elif scheme.startswith('postgres+'):
        scheme = 'postgresql'
    elif scheme == 'postgres':
        scheme = 'postgresql'
    host = parsed.hostname or 'unknown-host'
    port = parsed.port or 5432
    server_label = f'{host}:{port}'
    admin_url = urlunsplit((scheme, parsed.netloc, '/postgres', parsed.query, ''))
    return admin_url, server_label


def evaluate_server_disposability(
    database_names: Sequence[str],
    *,
    allowed_prefix: str,
    server_label: str,
) -> Outcome[None, NonDisposableServerError]:
    """Refuse a server holding any database outside system databases and ``<allowed_prefix>*``. Pure."""
    unexpected = tuple(
        sorted(
            name
            for name in database_names
            if name not in ALLOWED_SYSTEM_DATABASES and not name.startswith(allowed_prefix)
        ),
    )
    if unexpected:
        return Err(
            NonDisposableServerError(
                server_label=server_label,
                unexpected_databases=unexpected,
                allowed_prefix=allowed_prefix,
                message=(
                    f'Refusing to run against non-disposable PostgreSQL server {server_label}: '
                    f'found unexpected database(s) {list(unexpected)}. Only postgres, template0, '
                    f'template1, and {allowed_prefix}* are permitted.'
                ),
            ),
        )
    return Ok(None)


def _query_server_databases_with_psycopg(admin_url: str) -> list[str]:
    import psycopg

    with psycopg.connect(admin_url, autocommit=True, connect_timeout=10) as conn:
        rows = conn.execute('SELECT datname FROM pg_database ORDER BY datname').fetchall()
        return [str(row[0]) for row in rows]


def _query_server_databases_via_venv_python(
    admin_url: str,
    *,
    venv_python: Path,
) -> Outcome[list[str], str]:
    snippet = (
        'import json, sys, psycopg; '
        'conn = psycopg.connect(sys.argv[1], autocommit=True, connect_timeout=10); '
        'rows = conn.execute("SELECT datname FROM pg_database ORDER BY datname").fetchall(); '
        'conn.close(); '
        'print(json.dumps([str(r[0]) for r in rows]))'
    )
    try:
        proc = subprocess.run(
            [str(venv_python), '-c', snippet, admin_url],
            capture_output=True,
            text=True,
            timeout=DISPOSABILITY_PROBE_TIMEOUT_S,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return Err(f'disposability probe subprocess failed: {exc}')
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        return Err(f'disposability probe failed (exit {proc.returncode}): {detail}')
    try:
        parsed = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        return Err(f'disposability probe returned invalid JSON: {exc}')
    if not isinstance(parsed, list) or not all(isinstance(item, str) for item in parsed):
        return Err('disposability probe returned unexpected payload shape')
    return Ok(parsed)


def _query_server_databases_via_psql(admin_url: str) -> Outcome[list[str], str]:
    psql = shutil.which('psql')
    if psql is None:
        return Err('psql is not installed')
    env = dict(os.environ)
    env['PGCONNECT_TIMEOUT'] = '10'
    try:
        proc = subprocess.run(
            [psql, admin_url, '-AtX', '-c', 'SELECT datname FROM pg_database ORDER BY datname'],
            env=env,
            capture_output=True,
            text=True,
            timeout=DISPOSABILITY_PROBE_TIMEOUT_S,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return Err(f'psql disposability probe failed: {exc}')
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        return Err(f'psql disposability probe failed (exit {proc.returncode}): {detail}')
    return Ok([line.strip() for line in proc.stdout.splitlines() if line.strip()])


def probe_server_disposability(
    test_database_url: str,
    *,
    allowed_prefix: str,
    repo_root: Path | None = None,
) -> Outcome[None, DisposabilityError]:
    """Connect to the target PostgreSQL server and verify it holds only disposable/system databases."""
    admin_url, server_label = admin_postgres_url(test_database_url)
    try:
        names = _query_server_databases_with_psycopg(admin_url)
    except ModuleNotFoundError:
        venv_python = (
            repo_root / 'clients' / 'python' / '.venv' / 'bin' / 'python'
            if repo_root is not None
            else None
        )
        if venv_python is not None and venv_python.is_file() and str(venv_python) != sys.executable:
            sub_res = _query_server_databases_via_venv_python(admin_url, venv_python=venv_python)
            if isinstance(sub_res, Err):
                return Err(
                    ServerDisposabilityProbeError(
                        server_label=server_label,
                        message=f'Server disposability probe failed for {server_label}: {sub_res.error}',
                    ),
                )
            names = sub_res.value
        else:
            psql_res = _query_server_databases_via_psql(admin_url)
            if isinstance(psql_res, Err):
                return Err(
                    ServerDisposabilityProbeError(
                        server_label=server_label,
                        message=(
                            f'Cannot run server disposability probe against {server_label}: '
                            f'psycopg is not installed and {psql_res.error}'
                        ),
                    ),
                )
            names = psql_res.value
    except Exception as exc:
        return Err(
            ServerDisposabilityProbeError(
                server_label=server_label,
                message=f'Cannot connect to {server_label} for server disposability probe: {exc}',
            ),
        )
    evaluated = evaluate_server_disposability(
        names,
        allowed_prefix=allowed_prefix,
        server_label=server_label,
    )
    if isinstance(evaluated, Err):
        return Err(evaluated.error)
    return evaluated


def sanitized_subprocess_env(
    base_env: Mapping[str, str],
    safety: SafetyConfig,
    *,
    enable_pgbouncer_gate: bool = False,
) -> dict[str, str]:
    """Build a child-process environment stripped of forbidden fallback and pooler-leak variables. Pure.

    ``PERENNIAL_PGBOUNCER_TEST`` and ``PERENNIAL_TEST_DATABASE_URL_TRANSACTION`` are
    always stripped unless ``enable_pgbouncer_gate`` is ``True`` (set strictly
    for entries that declare ``requires = ["pgbouncer"]``). This prevents
    Python's ``suite_database_url()`` from bypassing fresh ``perennial_test_*``
    session databases for non-PgBouncer suites.
    """
    clean = {k: v for k, v in base_env.items() if k not in FORBIDDEN_ENV_VARS}
    if safety.test_database_url is not None:
        clean[TEST_DB_URL_ENV] = safety.test_database_url
    else:
        clean.pop(TEST_DB_URL_ENV, None)

    clean.pop(PGBOUNCER_GATE_ENV, None)
    clean.pop(PGBOUNCER_TX_URL_ENV, None)
    if enable_pgbouncer_gate and safety.pgbouncer_transaction_url is not None:
        clean[PGBOUNCER_TX_URL_ENV] = safety.pgbouncer_transaction_url
        clean[PGBOUNCER_GATE_ENV] = '1'
    return clean
