"""The reads by which a Tier 2 row takes its workers as ready."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
import pytest

from faults.tier2.tests import test_partition_lifetimes as partition
from faults.tier2.tests.test_l8_clock_skew import CHILDREN_READY_LINE

REPO_ROOT = Path(__file__).resolve().parents[3]


def test_a_worker_row_read_before_the_schema_exists_is_not_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Cursor:
        def __enter__(self) -> _Cursor:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def execute(self, *args: object) -> None:
            raise psycopg.errors.UndefinedTable('relation "horsies.horsies_workers" does not exist')

    class _Connection(_Cursor):
        def cursor(self) -> _Cursor:
            return _Cursor()

    def _connect(*args: Any, **kwargs: Any) -> _Connection:
        return _Connection()

    monkeypatch.setattr(partition.psycopg, 'connect', _connect)
    since = datetime.now(timezone.utc)
    assert partition._worker_row_alive('postgresql://unused', hostname='h', since_utc=since) is False


def test_the_line_that_l8_waits_for_is_the_line_of_the_engine() -> None:
    engine = (REPO_ROOT / 'core/src/worker/executor/slots/start.rs').read_text(encoding='utf-8')
    assert f'"{CHILDREN_READY_LINE}: ' in engine
    l8 = (REPO_ROOT / 'faults/tier2/tests/test_l8_clock_skew.py').read_text(encoding='utf-8')
    assert "'FAULT_LOG_LEVEL': 'INFO'" in l8
