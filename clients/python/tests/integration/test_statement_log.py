"""The SQL statement log setting: `Database(log_statements=True)` logs each statement on the `horsies.sql` logger."""

from __future__ import annotations

import asyncio
import logging

import pytest

import horsies
from horsies.core.logging import refresh_core_log_levels


class _Capture(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_statement_log_setting_logs_sql_on_the_horsies_sql_logger(db_url: str) -> None:
    """A client with `log_statements=True` logs SQL on `horsies.sql`; the default setting logs none."""
    logger = logging.getLogger('horsies.sql')
    capture = _Capture()
    old_level = logger.level
    logger.addHandler(capture)
    logger.setLevel(logging.INFO)
    refresh_core_log_levels()
    try:
        runtime = await horsies.TestRuntime.create(horsies.Definitions(), url=db_url)
        assert isinstance(runtime, horsies.Ok), runtime
        async with runtime.value as rt:
            _ = rt
            loud = horsies.AsyncHorsies.create(
                horsies.Definitions(),
                database=horsies.Database(url=db_url, log_statements=True),
            )
            assert isinstance(loud, horsies.Ok), loud
            async with loud.value as app:
                found = await app.ops.database_time()
                assert isinstance(found, horsies.Found), found
            for _ in range(100):
                if capture.records:
                    break
                await asyncio.sleep(0.02)
            sql_records = [record for record in capture.records if record.name == 'horsies.sql']
            assert sql_records, capture.records
            assert any('SELECT' in record.getMessage().upper() for record in sql_records), [
                record.getMessage() for record in sql_records
            ]
            capture.records.clear()
            quiet = horsies.AsyncHorsies.create(
                horsies.Definitions(),
                database=horsies.Database(url=db_url),
            )
            assert isinstance(quiet, horsies.Ok), quiet
            async with quiet.value as app:
                found = await app.ops.database_time()
                assert isinstance(found, horsies.Found), found
            await asyncio.sleep(0.1)
            assert capture.records == []
    finally:
        logger.removeHandler(capture)
        logger.setLevel(old_level)
        refresh_core_log_levels()
