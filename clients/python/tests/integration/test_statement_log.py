"""The SQL statement log setting: `Database(log_statements=True)` logs each statement on the `perennial.sql` logger."""

from __future__ import annotations

import asyncio
import logging

import pytest

import perennial
from perennial.core.logging import refresh_core_log_levels


class _Capture(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_statement_log_setting_logs_sql_on_the_perennial_sql_logger(db_url: str) -> None:
    """A client with `log_statements=True` logs SQL on `perennial.sql`; the default setting logs none."""
    logger = logging.getLogger('perennial.sql')
    capture = _Capture()
    old_level = logger.level
    logger.addHandler(capture)
    logger.setLevel(logging.INFO)
    refresh_core_log_levels()
    try:
        runtime = await perennial.TestRuntime.create(perennial.Definitions(), url=db_url)
        assert isinstance(runtime, perennial.Ok), runtime
        async with runtime.value as rt:
            _ = rt
            loud = perennial.AsyncPerennial.create(
                perennial.Definitions(),
                database=perennial.Database(url=db_url, log_statements=True),
            )
            assert isinstance(loud, perennial.Ok), loud
            async with loud.value as app:
                found = await app.ops.database_time()
                assert isinstance(found, perennial.Found), found
            for _ in range(100):
                if capture.records:
                    break
                await asyncio.sleep(0.02)
            sql_records = [record for record in capture.records if record.name == 'perennial.sql']
            assert sql_records, capture.records
            assert any('SELECT' in record.getMessage().upper() for record in sql_records), [
                record.getMessage() for record in sql_records
            ]
            capture.records.clear()
            quiet = perennial.AsyncPerennial.create(
                perennial.Definitions(),
                database=perennial.Database(url=db_url),
            )
            assert isinstance(quiet, perennial.Ok), quiet
            async with quiet.value as app:
                found = await app.ops.database_time()
                assert isinstance(found, perennial.Found), found
            await asyncio.sleep(0.1)
            assert capture.records == []
    finally:
        logger.removeHandler(capture)
        logger.setLevel(old_level)
        refresh_core_log_levels()
