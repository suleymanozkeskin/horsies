"""The reads by which a Tier 2 row takes its workers as ready, and the times that a row takes from its workers."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
import pytest

from faults.tier2.app.instance import L8_HOLD_TIMEOUT_S
from faults.tier2.tests import test_l8_clock_skew as l8_row, test_partition_lifetimes as partition
from faults.tier2.tests.test_l8_clock_skew import CHILDREN_READY_LINE

REPO_ROOT = Path(__file__).resolve().parents[3]


def test_a_worker_row_read_before_the_schema_exists_is_not_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Cursor:
        def __enter__(self) -> _Cursor:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def execute(self, *args: object) -> None:
            raise psycopg.errors.UndefinedTable('relation "perennial.perennial_workers" does not exist')

    class _Connection(_Cursor):
        def cursor(self) -> _Cursor:
            return _Cursor()

    def _connect(*args: Any, **kwargs: Any) -> _Connection:
        return _Connection()

    monkeypatch.setattr(partition.psycopg, 'connect', _connect)
    since = datetime.now(timezone.utc)
    assert partition._worker_row_alive('postgresql://unused', hostname='h', since_utc=since) is False


def test_the_line_that_l8_waits_for_is_the_line_of_the_engine() -> None:
    engine = (REPO_ROOT / 'core/worker/src/worker/executor/slots/start.rs').read_text(encoding='utf-8')
    assert f'"{CHILDREN_READY_LINE}: ' in engine
    l8 = (REPO_ROOT / 'faults/tier2/tests/test_l8_clock_skew.py').read_text(encoding='utf-8')
    assert "'FAULT_LOG_LEVEL': 'INFO'" in l8


def test_the_hold_of_l8_passes_the_lease_of_its_workers_and_ends_before_its_time_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started: list[dict[str, str]] = []

    def _popen(*args: object, env: dict[str, str], **kwargs: object) -> None:
        started.append(env)

    monkeypatch.setattr(l8_row.subprocess, 'Popen', _popen)
    monkeypatch.setattr(l8_row, 'Path', lambda _folder: Path('/dev'))
    l8_row._spawn_worker(0, 'unused:app', 'null')
    # The times come from the profile that the workers really get, not from the profile of the runner.
    assert [env['FAULT_PROFILE'] for env in started] == [l8_row.WORKER_TIMING.name]
    assert l8_row.WORKER_TIMING.effective_claim_lease_s < l8_row.HOLD_SECONDS < L8_HOLD_TIMEOUT_S
