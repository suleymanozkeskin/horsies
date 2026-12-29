"""The one tests module that reads the process environment."""

from __future__ import annotations

import os

_DEFAULT_DATABASE_PREFIX = 'perennial_py_'


def database_url_or_none() -> str | None:
    """Return `PERENNIAL_TEST_DATABASE_URL`, or None when it is not set or is empty."""
    raw_url = os.environ.get('PERENNIAL_TEST_DATABASE_URL')
    if not raw_url:
        return None
    return raw_url


def database_prefix() -> str:
    """Return `PERENNIAL_TEST_DATABASE_PREFIX`, or the default prefix when it is not set."""
    return os.environ.get('PERENNIAL_TEST_DATABASE_PREFIX', _DEFAULT_DATABASE_PREFIX)


def app_database_url() -> str:
    """Return `DATABASE_URL`, the database that a live-worker test app connects to; a missing variable raises `KeyError`."""
    return os.environ['DATABASE_URL']


def repair_fixed() -> bool:
    """Return True when `PERENNIAL_REPAIR_FIXED` is `1`: the repaired workflow body of the live repair test app."""
    return os.environ.get('PERENNIAL_REPAIR_FIXED') == '1'


def hook_marker_file() -> str | None:
    """Return `PERENNIAL_HOOK_MARKER_FILE`, or None when it is not set or is empty: no marker file."""
    marker = os.environ.get('PERENNIAL_HOOK_MARKER_FILE', '')
    if not marker:
        return None
    return marker


def notice_marker_file() -> str | None:
    """Return `PERENNIAL_NOTICE_MARKER_FILE`, or None when it is not set or is empty: no marker file."""
    marker = os.environ.get('PERENNIAL_NOTICE_MARKER_FILE', '')
    if not marker:
        return None
    return marker


def otlp_endpoint() -> str:
    """Return `PERENNIAL_OTLP_ENDPOINT`, the trace endpoint of the live tracing test app; a missing variable raises `KeyError`."""
    return os.environ['PERENNIAL_OTLP_ENDPOINT']


def required_variable(name: str) -> str:
    """Return the environment variable `name`; a missing variable raises `KeyError`, as `os.environ[name]` does."""
    return os.environ[name]


def optional_variable(name: str) -> str | None:
    """Return the environment variable `name`, or None when it is not set. An empty value stays an empty text."""
    return os.environ.get(name)


def history_capture_file() -> str | None:
    """Return `PERENNIAL_HISTORY_CAPTURE`, the capture file of the e2e history recorder, or None when none is set."""
    return optional_variable('PERENNIAL_HISTORY_CAPTURE')


def variable_or(name: str, default: str) -> str:
    """Return the environment variable `name`, or `default` when it is not set. An empty value stays an empty text."""
    return os.environ.get(name, default)
